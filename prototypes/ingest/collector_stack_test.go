//go:build collectorstack

// The Collector example's tests against the stack that compose.yaml's
// collector profile starts, as prototypes/README.md says: the Collector,
// ClickHouse and Grafana. They fetch the passwords they read from the
// ClickHouse container, as cmd/clickhouse does, and the viewer's, which they
// sign in to Grafana with, from the grafana container. The collectorstack tag
// is the request to run them, so a stack that isn't running fails them rather
// than skipping: a skip would print the same "ok" as a pass.

package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/greenm0nk/telemetry/prototypes/paneltime"
	"github.com/greenm0nk/telemetry/prototypes/secrets"
	"github.com/greenm0nk/telemetry/prototypes/secrets/secretstest"
)

const (
	// collectorExportInterval is the test's export interval: short, so an
	// export comes while the command serves, as it would in a run.
	collectorExportInterval = "1s"
	// collectorClickHouse is ClickHouse's native interface in TLS, as
	// compose.yaml publishes it.
	collectorClickHouse = "127.0.0.1:9440"
	// collectorPort is the port the Collector's receiver listens on in its
	// container.
	collectorPort = 4318
	// collectorGrafana is the shared Grafana, by the one name it answers for.
	collectorGrafana = "http://localhost:3000"
	// grafanaViewer is the account the tests sign in to Grafana as, as
	// someone opening the dashboard does: the one grafana/sync-viewer.sh
	// makes.
	grafanaViewer = "viewer"
	// collectorWait bounds the wait for rows: the exporter's queue flushes a
	// batch 5 s after its first data point, and retries an insert that fails.
	collectorWait = 60 * time.Second
	// collectorPoll is how long the test waits between looks for rows.
	collectorPoll = 500 * time.Millisecond
	// collectorRequestTimeout bounds one request to the Collector or Grafana,
	// past the datasource's queryTimeout of 60 s.
	collectorRequestTimeout = 90 * time.Second
	// requestDuration is the request histogram's name, as the service sends
	// it and the exporter stores it.
	requestDuration = "http.server.request.duration"
)

// ClickHouse's server exception code for a user refused what it tried.
const codeAccessDenied int32 = 497

// newCollectorFetcher returns the fetcher the tests read their passwords
// with: from the containers of this checkout's Compose project, unless an
// override is set, which it logs by name.
func newCollectorFetcher() *secrets.Fetcher {
	return secrets.NewFetcher("docker", ".", os.LookupEnv, slog.New(slog.NewTextHandler(os.Stderr, nil)))
}

// fetchPassword returns s, as newCollectorFetcher's fetcher fetches it,
// failing the test if it can't.
func fetchPassword(t *testing.T, s secrets.Secret) string {
	t.Helper()
	value, err := newCollectorFetcher().Fetch(t.Context(), s)
	if err != nil {
		t.Fatalf("%v", err)
	}
	return value
}

// connectClickHouse connects to the stack's ClickHouse as user, with
// password, in the otel database, closed when the test ends.
func connectClickHouse(t *testing.T, user, password string) driver.Conn {
	t.Helper()
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{collectorClickHouse},
		Auth: clickhouse.Auth{Database: "otel", Username: user, Password: password},
		TLS:  secretstest.ClickHouseTLS(t, newCollectorFetcher()),
	})
	if err != nil {
		t.Fatalf("connect as %s: %v", user, err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close the connection as %s: %v", user, err)
		}
	})
	return conn
}

// otelReader connects as otel_reader, the Collector dashboard's user.
func otelReader(t *testing.T) driver.Conn {
	t.Helper()
	return connectClickHouse(t, "otel_reader", fetchPassword(t, secrets.ClickHouseOtelReader))
}

// storedHistogram is a row of otel_metrics_histogram, as the tests read it.
type storedHistogram struct {
	buckets []uint64
	bounds  []float64
	count   uint64
}

// histogramProblem returns what's wrong with h, or "": it must hold one
// bucket count more than its bounds, the last bucket above the last bound,
// as OTLP's data model requires, and its bucket counts must add up to its
// count, so no observation was lost or made up.
func histogramProblem(h storedHistogram) string {
	var sum uint64
	for _, c := range h.buckets {
		sum += c
	}
	if len(h.buckets) != len(h.bounds)+1 || sum != h.count {
		return fmt.Sprintf("%d bucket counts summing to %d for %d bounds and a count of %d, want one more bucket than bounds, summing to the count", len(h.buckets), sum, len(h.bounds), h.count)
	}
	return ""
}

// storedHistograms returns the rows of otel_metrics_histogram for the
// request histogram of service, on the events route, stamped at or after
// since, read as conn.
func storedHistograms(t *testing.T, conn driver.Conn, service string, since time.Time) []storedHistogram {
	t.Helper()
	rows, err := conn.Query(t.Context(), "SELECT BucketCounts, ExplicitBounds, Count FROM otel.otel_metrics_histogram "+
		"WHERE ServiceName = ? AND MetricName = ? AND Attributes['http.route'] = ? AND TimeUnix >= ?", service, requestDuration, eventsRoute, since)
	if err != nil {
		t.Fatalf("read otel_metrics_histogram: %v", err)
	}
	defer func() {
		if err := rows.Close(); err != nil {
			t.Errorf("close rows: %v", err)
		}
	}()
	var stored []storedHistogram
	for rows.Next() {
		var h storedHistogram
		if err := rows.Scan(&h.buckets, &h.bounds, &h.count); err != nil {
			t.Fatalf("scan a row of otel_metrics_histogram: %v", err)
		}
		stored = append(stored, h)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read otel_metrics_histogram: %v", err)
	}
	return stored
}

// await calls done every collectorPoll until it reports true, or fails the
// test after collectorWait, saying what's missing: the exporter's queue
// flushes a batch 5 s after its first data point, inserts each metric type's
// rows on its own, and retries an insert that fails.
func await(t *testing.T, missing string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(collectorWait)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("%s after %v: is compose.yaml's collector profile up?", missing, collectorWait)
		}
		time.Sleep(collectorPoll)
	}
}

// awaitHistograms returns storedHistograms' rows once there are any, as await
// waits for them.
func awaitHistograms(t *testing.T, conn driver.Conn, service string, since time.Time) []storedHistogram {
	t.Helper()
	var stored []storedHistogram
	await(t, fmt.Sprintf("otel_metrics_histogram holds no %s row of %s on %s since %v", requestDuration, service, eventsRoute, since), func() bool {
		stored = storedHistograms(t, conn, service, since)
		return len(stored) > 0
	})
	return stored
}

// shutdownErrors is the service's counter of the errors its runs ended with,
// which it sends at every export, so otel_metrics_sum holds a row of it for
// each export and kind.
const shutdownErrors = "ingest.shutdown.errors"

// sumRows returns how many rows of otel_metrics_sum hold metric for service,
// stamped at or after since, read as conn.
func sumRows(t *testing.T, conn driver.Conn, service, metric string, since time.Time) uint64 {
	t.Helper()
	var n uint64
	err := conn.QueryRow(t.Context(), "SELECT count() FROM otel.otel_metrics_sum WHERE ServiceName = ? AND MetricName = ? AND TimeUnix >= ?", service, metric, since).Scan(&n)
	if err != nil {
		t.Fatalf("read otel_metrics_sum: %v", err)
	}
	return n
}

// exponentialRows returns how many rows of otel_metrics_exponential_histogram
// hold service, stamped at or after since, read as conn.
func exponentialRows(t *testing.T, conn driver.Conn, service string, since time.Time) uint64 {
	t.Helper()
	var n uint64
	err := conn.QueryRow(t.Context(), "SELECT count() FROM otel.otel_metrics_exponential_histogram WHERE ServiceName = ? AND TimeUnix >= ?", service, since).Scan(&n)
	if err != nil {
		t.Fatalf("read otel_metrics_exponential_histogram: %v", err)
	}
	return n
}

// nextSecond waits for the next whole second and returns it. The exporter's
// DateTime columns keep a time to the second, so each row of a run that
// ended before the call, an earlier test's included, is stamped before it.
func nextSecond() time.Time {
	next := time.Now().Truncate(time.Second).Add(time.Second)
	time.Sleep(time.Until(next))
	return next
}

// The ingest command exports its ops metrics to the Collector with no token,
// and the Collector writes them into ClickHouse, with the service's
// histograms explicit, as the example's ops config sets them, or exponential,
// the service's default, which the Collector converts: otel_metrics_histogram
// holds the request histogram of the batch the command served, from this
// run, with the conventions' explicit bounds, a bucket count more than its
// bounds, summing to its count, and otel_metrics_exponential_histogram holds
// none of this run's rows; otel_metrics_sum holds this run's
// ingest.shutdown.errors, since the exporter inserts each metric type apart,
// so the histogram's rows don't show the sums were written; and every panel
// of the Collector dashboard answers with rows of this run through Grafana's
// query API, as someone signed in as viewer opens it, once a query with no
// session has got a 401. No export failed, but a periodic one the stop
// cancelled, as exportFailures decides. Each run reads only rows stamped from
// its own start, a whole second after the run before it ended, so neither
// format's run can pass on the other's rows.
func TestOpsMetricsReachClickHouseThroughTheCollector(t *testing.T) {
	for _, histograms := range []string{"explicit", "exponential"} {
		t.Run(histograms, func(t *testing.T) { requireRunReachesClickHouse(t, histograms) })
	}
}

// requireRunReachesClickHouse runs the ingest command exporting to the
// Collector with its histograms in the format histograms names, as the ops
// config's key does, and checks what
// TestOpsMetricsReachClickHouseThroughTheCollector says.
func requireRunReachesClickHouse(t *testing.T, histograms string) {
	clearResourceEnv(t)
	start := nextSecond()
	var logs bytes.Buffer
	config := opsConfigFile{Endpoint: collectorEndpoint, Interval: collectorExportInterval, Histograms: histograms}
	stop := runServingABatch(t, &logs, opsRun{config: writeOpsConfig(t, config)})
	reader := otelReader(t)
	for _, h := range awaitHistograms(t, reader, opsServiceName, start) {
		if problem := histogramProblem(h); problem != "" {
			t.Errorf("a stored %s row holds %s", requestDuration, problem)
		}
		if !slices.Equal(h.bounds, requestBounds()) {
			t.Errorf("a stored %s row has the bounds %v, want the conventions' explicit ones, %v", requestDuration, h.bounds, requestBounds())
		}
	}
	if n := exponentialRows(t, reader, opsServiceName, start); n != 0 {
		t.Errorf("otel_metrics_exponential_histogram holds %d rows of %s since %v, want none: the Collector converts them", n, opsServiceName, start)
	}
	await(t, fmt.Sprintf("otel_metrics_sum holds no %s row of %s since %v", shutdownErrors, opsServiceName, start), func() bool {
		return sumRows(t, reader, opsServiceName, shutdownErrors, start) > 0
	})
	requireEveryPanelAnswers(t, paneltime.TimeRange{From: start, To: time.Now().Add(time.Minute)})
	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if failures := exportFailures(logs.String()); len(failures) > 0 {
		t.Errorf("logs hold export failures %q, want none but a periodic export the stop cancelled, which the last export follows:\n%s", failures, logs.String())
	}
}

// collectorHTTPClient returns the client the tests send the Collector and
// Grafana their requests with: no proxy from the environment sees them.
func collectorHTTPClient() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	return &http.Client{Transport: transport, Timeout: collectorRequestTimeout}
}

// collectorPanels returns the Collector dashboard's panels, each with its
// queries as the dashboard holds them.
func collectorPanels(t *testing.T) []paneltime.Panel {
	t.Helper()
	dashboard, err := os.ReadFile(collectorDashboard)
	if err != nil {
		t.Fatalf("read %s: %v", collectorDashboard, err)
	}
	panels, err := paneltime.ParseDashboard(dashboard)
	if err != nil || len(panels) == 0 {
		t.Fatalf("read %s: %d panels, %v", collectorDashboard, len(panels), err)
	}
	return panels
}

// requireSignInNeeded fails the test unless Grafana answers a query with no
// session, from collectorHTTPClient, which holds none, with a 401, as it does
// each request from a caller with no password: with anonymous access on, it
// would take the query. answerStatus gives 0, and logs why, if no answer
// came.
func requireSignInNeeded(t *testing.T) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, collectorGrafana+"/api/ds/query", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("build the query: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if status := answerStatus(t, collectorHTTPClient(), req); status != http.StatusUnauthorized {
		t.Fatalf("a query with no session to Grafana at %s: status %d, want 401, so a caller with no password reads no datasource", collectorGrafana, status)
	}
}

// viewerGrafana returns a client of the shared Grafana signed in as
// grafanaViewer, with the password fetched from the grafana container, as
// someone opening the dashboard signs in, once requireSignInNeeded has seen
// Grafana refuse a query with no session.
func viewerGrafana(t *testing.T) *paneltime.Grafana {
	t.Helper()
	requireSignInNeeded(t)
	grafana, err := paneltime.NewGrafana(collectorHTTPClient(), collectorGrafana, grafanaViewer, fetchPassword(t, secrets.GrafanaViewer))
	if err != nil {
		t.Fatalf("NewGrafana: %v", err)
	}
	if err := grafana.SignIn(t.Context()); err != nil {
		t.Fatalf("%v; grafana/sync-viewer.sh sets the viewer file's password as Grafana starts, so after set-password.sh, restart grafana", err)
	}
	return grafana
}

// requireEveryPanelAnswers fails the test unless every panel of the
// Collector dashboard answers with rows through Grafana's query API over tr,
// signed in as viewer, asking each again every collectorPoll for up to
// collectorWait, since the exporter inserts each metric type's rows on its
// own.
func requireEveryPanelAnswers(t *testing.T, tr paneltime.TimeRange) {
	t.Helper()
	grafana := viewerGrafana(t)
	deadline := time.Now().Add(collectorWait)
	for _, panel := range collectorPanels(t) {
		if err := awaitPanelRows(t.Context(), grafana, panel, tr, deadline); err != nil {
			t.Errorf("through Grafana at %s: %v", collectorGrafana, err)
		}
	}
}

// awaitPanelRows asks grafana for panel's rows over tr every collectorPoll
// until it answers with some, and returns nil, or returns why not once
// deadline has passed.
func awaitPanelRows(ctx context.Context, grafana *paneltime.Grafana, panel paneltime.Panel, tr paneltime.TimeRange, deadline time.Time) error {
	for {
		rows, _, err := grafana.Query(ctx, panel, tr)
		if err == nil && rows > 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("panel %q answered %d rows, error %v, want rows", panel.Title, rows, err)
		}
		time.Sleep(collectorPoll)
	}
}

// exponentialFixture is an OTLP/JSON export of one exponential histogram data
// point of the request histogram, at scale 0, so bucket k holds observations
// in (2^k, 2^(k+1)], from the resource service %[1]s, started at %[2]d and
// stamped at %[3]d, in Unix nanoseconds. It holds 18 observations: one in
// the zero bucket; 1, 2, 3, 4 and 5 in the positive buckets -8 to -4, whose
// upper bounds are 2^-7 to 2^-3; one in bucket 4, up to 32 s, past every
// explicit bound; and one negative one, which no duration has, but the
// conversion must keep.
const exponentialFixture = `{"resourceMetrics": [{"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "%[1]s"}}]},
"scopeMetrics": [{"scope": {"name": "collectorstack"}, "metrics": [{"name": "http.server.request.duration", "unit": "s",
"exponentialHistogram": {"aggregationTemporality": 2, "dataPoints": [{"startTimeUnixNano": "%[2]d", "timeUnixNano": "%[3]d",
"attributes": [{"key": "http.route", "value": {"stringValue": "/v1/events"}}],
"count": "18", "sum": 34.5, "scale": 0, "zeroCount": "1", "zeroThreshold": 0,
"positive": {"offset": -8, "bucketCounts": ["1", "2", "3", "4", "5", "0", "0", "0", "0", "0", "0", "0", "1"]},
"negative": {"offset": 0, "bucketCounts": ["1"]}}]}}]}]}]}`

// convertedFixture is exponentialFixture's bucket counts as the transform's
// "upper" conversion gives them with requestBounds: each exponential bucket's
// count whole in the explicit bucket its upper bound falls in, the zero and
// the negative observations in the first, up to 5 ms, and the one up to 32 s
// in the last, above 10 s.
var convertedFixture = []uint64{2, 1, 2, 3, 4, 0, 5, 0, 0, 0, 0, 0, 0, 0, 1}

// An exponential histogram sent straight to the Collector, as a service on
// exponential buckets would send it, lands in otel_metrics_histogram,
// converted to the request histogram's explicit bounds with each count in
// the bucket convertedFixture says, a bucket count more than its bounds,
// summing to its count, its negative observation and its zero bucket kept;
// and nothing of it lands in otel_metrics_exponential_histogram.
func TestCollectorConvertsAnExponentialHistogram(t *testing.T) {
	service := "collectorstack-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	now := time.Now()
	body := fmt.Sprintf(exponentialFixture, service, now.Add(-time.Minute).UnixNano(), now.UnixNano())
	sendOTLPJSON(t, body)
	reader := otelReader(t)
	stored := awaitHistograms(t, reader, service, now.Truncate(time.Second))
	want := storedHistogram{buckets: convertedFixture, bounds: requestBounds(), count: 18}
	if len(stored) != 1 || !slices.Equal(stored[0].buckets, want.buckets) || !slices.Equal(stored[0].bounds, want.bounds) || stored[0].count != want.count {
		t.Errorf("the converted fixture is stored as %+v, want one row, %+v", stored, want)
	}
	for _, h := range stored {
		if problem := histogramProblem(h); problem != "" {
			t.Errorf("the converted fixture holds %s", problem)
		}
	}
	if n := exponentialRows(t, reader, service, now.Truncate(time.Second)); n != 0 {
		t.Errorf("otel_metrics_exponential_histogram holds %d rows of the fixture, want none: the Collector converts it", n)
	}
}

// The Collector sends its exports only to a ClickHouse whose certificate its
// CA signed: a throwaway Collector with the stack's own CA stores an export,
// and one with another CA's certificate in its place logs that the
// certificate is refused, and stores nothing.
func TestCollectorRefusesAClickHouseOfAnotherCA(t *testing.T) {
	reader := otelReader(t)
	since := time.Now().Truncate(time.Second)
	service := "collectorstack-ca-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	exportWithCA(t, fetchPassword(t, secrets.ClickHouseCA), service)
	awaitHistograms(t, reader, service, since)

	refused := service + "-refused"
	name := exportWithCA(t, secretstest.NewCA(t).PEM, refused)
	await(t, "the throwaway Collector's log names no certificate of an unknown authority", func() bool {
		return bytes.Contains(secretstest.RunDocker(t, "logs", name), []byte("certificate signed by unknown authority"))
	})
	if stored := storedHistograms(t, reader, refused, since); len(stored) != 0 {
		t.Errorf("a Collector that trusts another CA stored %d rows, want none", len(stored))
	}
}

// exportWithCA starts a throwaway Collector that trusts the CA whose
// certificate is ca, sends it exponentialFixture from service once it
// listens, and returns its container's name.
func exportWithCA(t *testing.T, ca, service string) string {
	t.Helper()
	collector := secretstest.StartClient(t, newCollectorFetcher(), secretstest.Client{Service: "collector", CA: ca, Port: collectorPort})
	now := time.Now()
	body := fmt.Sprintf(exponentialFixture, service, now.Add(-time.Minute).UnixNano(), now.UnixNano())
	await(t, "the throwaway Collector takes no export", func() bool {
		return postOTLPJSON(t, "http://127.0.0.1:"+collector.Port+"/v1/metrics", body) == nil
	})
	return collector.Name
}

// sendOTLPJSON posts body, an OTLP/JSON export, to the Collector's receiver,
// failing the test unless it answers 200.
func sendOTLPJSON(t *testing.T, body string) {
	t.Helper()
	if err := postOTLPJSON(t, collectorEndpoint, body); err != nil {
		t.Fatalf("send the export to %s: %v; is compose.yaml's collector profile up?", collectorEndpoint, err)
	}
}

// postOTLPJSON posts body, an OTLP/JSON export, to endpoint, a Collector's
// receiver, and returns an error unless it answers 200.
func postOTLPJSON(t *testing.T, endpoint, body string) error {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, endpoint, strings.NewReader(body))
	if err != nil {
		t.Fatalf("make the export: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := collectorHTTPClient().Do(req)
	if err != nil {
		return err
	}
	if err := resp.Body.Close(); err != nil {
		t.Errorf("close the answer: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("the Collector answered %d, want 200", resp.StatusCode)
	}
	return nil
}

// fixtureRequests is the request histogram's point for one status in an
// export of valuesFixture's run: its cumulative count, every request in one
// bucket of requestBounds', by the bucket's index.
type fixtureRequests struct {
	status, bucket int
	count          uint64
}

// fixtureExport is one export of valuesFixture's run: the service's state,
// and the request histogram's points, a status each.
type fixtureExport struct {
	state    ingestState
	requests []fixtureRequests
}

// valuesFixture is the run the values test sends the Collector, an export
// every fixtureInterval from its start: the 200s at every export, all in
// bucket 1, (5 ms, 10 ms], and the 500s, all in bucket 6, (100 ms, 250 ms],
// from the second export on, so their first point holds only the requests
// since the export before, though the run started two intervals before it; and
// the service ready, degraded, then aborted.
var valuesFixture = []fixtureExport{
	{stateReady, []fixtureRequests{{200, 1, 10}}},
	{stateDegraded, []fixtureRequests{{200, 1, 18}, {500, 6, 2}}},
	{stateAborted, []fixtureRequests{{200, 1, 20}, {500, 6, 8}}},
}

// restartFixture is a restart of valuesFixture's run, within the values
// test's range: started after valuesFixture's last export, as restartStart
// gives it, and exporting every fixtureInterval from then, its 200s, all in
// bucket 1, counted from 0 again, so its first export's count, 3, is
// under the 20 of valuesFixture's last, in a series of the same attributes
// but a later start.
var restartFixture = []fixtureExport{
	{stateReady, []fixtureRequests{{200, 1, 3}}},
	{stateReady, []fixtureRequests{{200, 1, 7}}},
}

// fixtureInterval is the time between a fixture's exports: not the service's
// default, so a panel that assumed the default would show another rate.
const fixtureInterval = time.Minute

// aSecond returns the rate the Request rate panel shows for n requests between
// two of a fixture's exports, or from its run's start to its first.
func aSecond(n float64) float64 {
	return n / fixtureInterval.Seconds()
}

// fixtureTries bounds how many random starts fixtureStart tries.
const fixtureTries = 10

// fixtureSeries is a series a panel of the Collector dashboard shows for a
// fixture's run: the panel, by its title, the series, by its field's name and
// labels, and its value at each of the run's exports, in order, or noPoint
// where it shows none.
type fixtureSeries struct {
	panel, field string
	labels       map[string]string
	want         []float64
}

// fixtureSeriesWanted returns the series the Collector dashboard's panels
// show for valuesFixture.
func fixtureSeriesWanted() []fixtureSeries {
	state := fixtureSeries{panel: "State", field: "state"}
	for _, e := range valuesFixture {
		// Coded by its place in the service's states, from 1, as the panel's
		// SQL codes it.
		state.want = append(state.want, float64(slices.Index(statesInOrder(), e.state.String())+1))
	}
	return []fixtureSeries{
		// Each status's increase since the export before, a second. The 500
		// has no point at the first export, where its series reads 0 or no
		// value.
		{"Request rate by status", "requests", map[string]string{"status": "200"}, []float64{aSecond(10), aSecond(8), aSecond(2)}},
		{"Request rate by status", "requests", map[string]string{"status": "500"}, []float64{0, aSecond(2), aSecond(6)}},
		// Exact, by straight-line interpolation within the bucket the median
		// falls in: the 5th of 10 requests, all in (5 ms, 10 ms]; the 5th of
		// 10, 8 of them in (5 ms, 10 ms]; and the 4th of 8, past the 2 in
		// (5 ms, 10 ms], the 2nd of the 6 in (100 ms, 250 ms].
		{"Latency of POST /v1/events", "seconds", map[string]string{"quantile": "p50"}, []float64{0.0075, 0.008125, 0.15}},
		{"Share of 5xx answers", "share_5xx", nil, []float64{0, 0.2, 0.75}},
		state,
	}
}

// edgeSeriesWanted returns the series the first three panels show for
// valuesFixture over edgeRange: no point at its first export, before the
// range, nor at its second, the first in the range, which only sets each
// series' starting count, since the run started before the range; then at
// its third, fixtureSeriesWanted's values, which count only the increase
// since the second.
func edgeSeriesWanted() []fixtureSeries {
	return []fixtureSeries{
		{"Request rate by status", "requests", map[string]string{"status": "200"}, []float64{noPoint, noPoint, aSecond(2)}},
		{"Request rate by status", "requests", map[string]string{"status": "500"}, []float64{noPoint, noPoint, aSecond(6)}},
		{"Latency of POST /v1/events", "seconds", map[string]string{"quantile": "p50"}, []float64{noPoint, noPoint, 0.15}},
		{"Share of 5xx answers", "share_5xx", nil, []float64{noPoint, noPoint, 0.75}},
	}
}

// restartSeriesWanted returns the series the requests panel shows for
// restartFixture's 200s, a second: its first export's count whole, from its own
// start, then the increase since it. The restart's series is its own, by its
// start, so the drop from valuesFixture's last count, 20, to its first, 3,
// shows nowhere, where a series of the attributes alone would count it as -17.
// With fixtureSeriesWanted's, these are every point the 200s have in the
// range, so none of them is negative.
func restartSeriesWanted() []fixtureSeries {
	return []fixtureSeries{
		{"Request rate by status", "requests", map[string]string{"status": "200"}, []float64{aSecond(3), aSecond(4)}},
	}
}

// exportTime returns when a fixture's export i, from 0, is stamped, in a run
// started at start: fixtureInterval apart, the first as long after the start.
func exportTime(start time.Time, i int) time.Time {
	return start.Add(time.Duration(i+1) * fixtureInterval)
}

// restartStart returns when restartFixture's run starts, after valuesFixture's
// run started at start: half an interval after that run's last export, as the
// service would start again after a stop.
func restartStart(start time.Time) time.Time {
	return exportTime(start, len(valuesFixture)-1).Add(fixtureInterval / 2)
}

// fixtureRange returns the time range the values test reads valuesFixture's
// run started at start over, with restartFixture's restart of it: from the
// run's start, so the panels count its first export from it, to an interval
// past the restart's last export. Each of the test's reads is within it, so
// fixtureStart's check that it holds no other rows covers them all.
func fixtureRange(start time.Time) paneltime.TimeRange {
	return paneltime.TimeRange{From: start, To: exportTime(restartStart(start), len(restartFixture))}
}

// edgeRange returns a time range that starts half an interval after the first
// export of valuesFixture's run started at start, so before its second, and
// ends with fixtureRange: the run started before the range, so each of its
// series' first point in it, at the second export, only sets the series'
// starting count.
func edgeRange(start time.Time) paneltime.TimeRange {
	return paneltime.TimeRange{From: exportTime(start, 0).Add(fixtureInterval / 2), To: fixtureRange(start).To}
}

// fixtureRows returns how many rows valuesFixture and restartFixture make
// together: one for each state's point and each status's, in each export.
func fixtureRows() uint64 {
	var n uint64
	for _, e := range slices.Concat(valuesFixture, restartFixture) {
		n += uint64(stateCount) + uint64(len(e.requests))
	}
	return n
}

// ingestRows returns how many rows of telemetry-ingest the two tables the
// Collector dashboard reads, otel_metrics_histogram and otel_metrics_gauge,
// hold stamped within tr, read as conn.
func ingestRows(t *testing.T, conn driver.Conn, tr paneltime.TimeRange) uint64 {
	t.Helper()
	var n uint64
	err := conn.QueryRow(t.Context(), "SELECT "+
		"(SELECT count() FROM otel.otel_metrics_histogram WHERE ServiceName = ? AND TimeUnix >= ? AND TimeUnix < ?) + "+
		"(SELECT count() FROM otel.otel_metrics_gauge WHERE ServiceName = ? AND TimeUnix >= ? AND TimeUnix < ?)",
		opsServiceName, tr.From, tr.To, opsServiceName, tr.From, tr.To).Scan(&n)
	if err != nil {
		t.Fatalf("read the rows of %s: %v", opsServiceName, err)
	}
	return n
}

// fixtureStart returns a start for valuesFixture's run: a random second of
// the day 20 days ago, within the tables' TTL of 30 days, so no live run's
// rows share its range, as fixtureRange gives it. It picks another while the
// range holds any of telemetry-ingest's rows, read as conn, as an earlier run
// of the test leaves, so the panels count only this run's.
func fixtureStart(t *testing.T, conn driver.Conn) time.Time {
	t.Helper()
	day := time.Now().UTC().Truncate(24*time.Hour).AddDate(0, 0, -20)
	for range fixtureTries {
		//nolint:gosec // G404: a second no run is likely to have used, not an unpredictable one.
		start := day.Add(rand.N(24 * time.Hour)).Truncate(time.Second)
		if ingestRows(t, conn, fixtureRange(start)) == 0 {
			return start
		}
	}
	t.Fatalf("each of %d random seconds of %s had rows of %s in the minutes after it", fixtureTries, day.Format(time.DateOnly), opsServiceName)
	return time.Time{}
}

// otlpString and otlpInt return an OTLP/JSON attribute, key, with value: a
// string, or an int, which OTLP/JSON writes as a string.
func otlpString(key, value string) map[string]any {
	return map[string]any{"key": key, "value": map[string]string{"stringValue": value}}
}

func otlpInt(key string, value int) map[string]any {
	return map[string]any{"key": key, "value": map[string]string{"intValue": strconv.Itoa(value)}}
}

// bucketCounts returns r's bucket counts, as OTLP/JSON writes them: one for
// each of requestBounds' buckets and one above, all 0 but r.bucket's.
func (r fixtureRequests) bucketCounts() []string {
	counts := make([]string, len(requestBounds())+1)
	for i := range counts {
		counts[i] = "0"
	}
	counts[r.bucket] = strconv.FormatUint(r.count, 10)
	return counts
}

// attributes returns r's attributes, as the service gives a request it served
// on the events route: the method, the route, the scheme and the status code,
// and error.type for a 5xx.
func (r fixtureRequests) attributes() []map[string]any {
	attrs := []map[string]any{otlpString("http.request.method", http.MethodPost), otlpString("http.route", eventsRoute),
		otlpString("url.scheme", "http"), otlpInt("http.response.status_code", r.status)}
	if r.status >= 500 {
		attrs = append(attrs, otlpString("error.type", strconv.Itoa(r.status)))
	}
	return attrs
}

// fixtureExportJSON returns e as an OTLP/JSON export of a run of the service
// telemetry-ingest started at start, stamped at at, as the service sends one
// with explicit histograms: ingest.state's points, 1 for e.state and 0 for
// each other state, as statemetrics.go observes them, and the request
// histogram's, cumulative, with requestBounds. Every point starts at start,
// as the SDK stamps each with its instrument's creation. It leaves out what
// the panels don't read: the other metrics, and the histogram's sum, min and
// max.
func fixtureExportJSON(t *testing.T, start, at time.Time, e fixtureExport) string {
	t.Helper()
	started, stamped := strconv.FormatInt(start.UnixNano(), 10), strconv.FormatInt(at.UnixNano(), 10)
	var states, requests []map[string]any
	for s := range stateCount {
		value := "0"
		if s == e.state {
			value = "1"
		}
		states = append(states, map[string]any{"startTimeUnixNano": started, "timeUnixNano": stamped,
			"asInt": value, "attributes": []map[string]any{otlpString("state", s.String())}})
	}
	for _, r := range e.requests {
		requests = append(requests, map[string]any{"startTimeUnixNano": started, "timeUnixNano": stamped,
			"count": strconv.FormatUint(r.count, 10), "bucketCounts": r.bucketCounts(), "explicitBounds": requestBounds(),
			"attributes": r.attributes()})
	}
	b, err := json.Marshal(map[string]any{"resourceMetrics": []any{map[string]any{
		"resource": map[string]any{"attributes": []any{otlpString("service.name", opsServiceName)}},
		"scopeMetrics": []any{map[string]any{"scope": map[string]string{"name": "collectorstack"}, "metrics": []any{
			map[string]any{"name": "ingest.state", "gauge": map[string]any{"dataPoints": states}},
			map[string]any{"name": requestDuration, "unit": "s", "histogram": map[string]any{"aggregationTemporality": 2, "dataPoints": requests}},
		}}},
	}}})
	if err != nil {
		t.Fatalf("encode an export of the fixture: %v", err)
	}
	return string(b)
}

// panelTitled returns the panel of panels called title, failing the test if
// there's none.
func panelTitled(t *testing.T, panels []paneltime.Panel, title string) paneltime.Panel {
	t.Helper()
	i := slices.IndexFunc(panels, func(p paneltime.Panel) bool { return p.Title == title })
	if i < 0 {
		t.Fatalf("the Collector dashboard has no panel %q", title)
	}
	return panels[i]
}

// seriesValues returns the values of the field called name, with labels, in
// frames, a panel's answer, by their time in Unix milliseconds, read from the
// time field of the frame that holds it, and whether a frame holds both.
func seriesValues(frames []paneltime.Frame, name string, labels map[string]string) (map[int64]any, bool) {
	for _, f := range frames {
		times := slices.IndexFunc(f.Fields, func(field paneltime.Field) bool { return field.Type == "time" })
		values := slices.IndexFunc(f.Fields, func(field paneltime.Field) bool {
			return field.Name == name && maps.Equal(field.Labels, labels)
		})
		if times < 0 || values < 0 {
			continue
		}
		byTime := make(map[int64]any, len(f.Fields[times].Values))
		for i, at := range f.Fields[times].Values {
			ms, ok := at.(float64)
			if ok && i < len(f.Fields[values].Values) {
				byTime[int64(ms)] = f.Fields[values].Values[i]
			}
		}
		return byTime, true
	}
	return nil, false
}

// near reports whether got, a value of a panel's answer, is want, within
// rounding: a number, or no value for 0, as Grafana fills a time a series
// has no row at when it makes a series a field.
func near(got any, want float64) bool {
	if got == nil {
		return want == 0
	}
	v, ok := got.(float64)
	return ok && math.Abs(v-want) <= 1e-9
}

// noPoint, as a series' wanted value at an export, wants no point there: no
// row at that time, which a panel's answer leaves out, or fills with no value
// when another of its series has a row then. NaN, since no panel's value is.
var noPoint = math.NaN()

// pointProblem returns what's wrong with got, a series' value at an export's
// time, which present says the series has, for want, or "": no point or no
// value for noPoint, which any value fails, 0 included; otherwise a value
// near want, as near decides.
func pointProblem(got any, present bool, want float64) string {
	if math.IsNaN(want) {
		if present && got != nil {
			return fmt.Sprintf("%v, want no point", got)
		}
		return ""
	}
	if !present || !near(got, want) {
		return fmt.Sprintf("%v, a time it has a row for: %t; want %v", got, present, want)
	}
	return ""
}

// requireSeries fails the test unless frames, a panel's answer, show s at
// each export of the run started at start, as pointProblem decides.
func requireSeries(t *testing.T, frames []paneltime.Frame, start time.Time, s fixtureSeries) {
	t.Helper()
	values, ok := seriesValues(frames, s.field, s.labels)
	if !ok {
		t.Errorf("panel %q shows no series %s %v: %+v", s.panel, s.field, s.labels, frames)
		return
	}
	for i, want := range s.want {
		got, present := values[exportTime(start, i).UnixMilli()]
		if problem := pointProblem(got, present, want); problem != "" {
			t.Errorf("panel %q shows %s %v at export %d as %s", s.panel, s.field, s.labels, i+1, problem)
		}
	}
}

// requirePanelsShow fails the test unless the Collector dashboard's panels,
// read through grafana over tr, show each of series at the exports of the
// run started at start.
func requirePanelsShow(t *testing.T, grafana *paneltime.Grafana, tr paneltime.TimeRange, start time.Time, series []fixtureSeries) {
	t.Helper()
	panels := collectorPanels(t)
	for _, s := range series {
		frames, err := grafana.Frames(t.Context(), panelTitled(t, panels, s.panel), tr)
		if err != nil {
			t.Fatalf("through Grafana at %s: %v", collectorGrafana, err)
		}
		requireSeries(t, frames, start, s)
	}
}

// sendFixtureRun sends the Collector each of exports, a run of the service
// started at start, stamped as exportTime says.
func sendFixtureRun(t *testing.T, start time.Time, exports []fixtureExport) {
	t.Helper()
	for i, e := range exports {
		sendOTLPJSON(t, fixtureExportJSON(t, start, exportTime(start, i), e))
	}
}

// The Collector dashboard's panels show the values fixtureSeriesWanted gives
// for valuesFixture, a run of the service on explicit histograms, sent to the
// Collector at a random second of the day 20 days ago that no other run's
// rows share, and read through Grafana's query API, as someone signed in as
// viewer opens the panels, once a query with no session has got a 401: each
// status's requests a second at each export, the 500's first point over the
// interval since the export before, not the two since its run started; the
// median latency; the share of 5xx answers; and the state. Read over
// edgeRange, which starts after the run's start, the first three panels show
// no point at the run's first export in the range, which only sets each
// series' starting count, as edgeSeriesWanted says. And restartFixture, a
// restart of the run within the range, with lower counts, shows on the
// requests panel as restartSeriesWanted says: its first export counted from
// its own start, then its increase, never a negative one.
func TestTheCollectorDashboardShowsEachExportsValues(t *testing.T) {
	reader := otelReader(t)
	start := fixtureStart(t, reader)
	tr := fixtureRange(start)
	sendFixtureRun(t, start, valuesFixture)
	sendFixtureRun(t, restartStart(start), restartFixture)
	want := fixtureRows()
	await(t, fmt.Sprintf("ClickHouse holds fewer than the fixtures' %d rows of %s from %v to %v", want, opsServiceName, tr.From, tr.To), func() bool {
		return ingestRows(t, reader, tr) >= want
	})
	grafana := viewerGrafana(t)
	requirePanelsShow(t, grafana, tr, start, fixtureSeriesWanted())
	requirePanelsShow(t, grafana, edgeRange(start), start, edgeSeriesWanted())
	requirePanelsShow(t, grafana, tr, restartStart(start), restartSeriesWanted())
}

// requireAccessDenied fails the test unless err is ClickHouse's refusal of
// what user tried, as an access it lacks.
func requireAccessDenied(t *testing.T, err error, user, what string) {
	t.Helper()
	ex, ok := errors.AsType[*clickhouse.Exception](err)
	if !ok || ex.Code != codeAccessDenied {
		t.Errorf("%s %s: %v, want a server exception with code %d", user, what, err, codeAccessDenied)
	}
}

// The Collector's user, otel_writer, which the other tests see insert, may
// neither read nor drop the otel tables; the dashboard's, otel_reader, reads
// them but not the ClickHouse prototype's events table, and inserts nothing.
func TestCollectorUsersAreLimitedToTheirGrants(t *testing.T) {
	writer := connectClickHouse(t, "otel_writer", fetchPassword(t, secrets.ClickHouseOtelWriter))
	var n uint64
	requireAccessDenied(t, writer.QueryRow(t.Context(), "SELECT count() FROM otel.otel_metrics_histogram").Scan(&n), "otel_writer", "reads otel_metrics_histogram")
	requireAccessDenied(t, writer.Exec(t.Context(), "DROP TABLE otel.otel_metrics_summary"), "otel_writer", "drops otel_metrics_summary")

	reader := otelReader(t)
	if err := reader.QueryRow(t.Context(), "SELECT count() FROM otel.otel_metrics_gauge").Scan(&n); err != nil {
		t.Errorf("otel_reader reads otel_metrics_gauge: %v", err)
	}
	requireAccessDenied(t, reader.QueryRow(t.Context(), "SELECT count() FROM telemetry.events").Scan(&n), "otel_reader", "reads telemetry.events")
	requireAccessDenied(t, reader.Exec(t.Context(), "INSERT INTO otel.otel_metrics_gauge (ServiceName) VALUES ('collectorstack')"), "otel_reader", "inserts into otel_metrics_gauge")
}

// collectorContainer returns the ID of the collector service's one running
// container in this checkout's Compose project, and the project's name.
func collectorContainer(t *testing.T) (id, project string) {
	t.Helper()
	project, err := newCollectorFetcher().Project()
	if err != nil {
		t.Fatalf("%v", err)
	}
	out := secretstest.RunDocker(t, "ps", "--quiet", "--no-trunc", "--filter", "label=com.docker.compose.project="+project,
		"--filter", "label=com.docker.compose.service=collector", "--filter", "label=com.docker.compose.oneoff=False")
	ids := strings.Fields(string(out))
	if len(ids) != 1 {
		t.Fatalf("the Compose project %s has %d running collector containers, want one: start compose.yaml's collector profile", project, len(ids))
	}
	return ids[0], project
}

// secretName matches a variable's name that says it holds a secret, as
// secrets.Fetcher's SecretVariables reads one in a container with a shell,
// which the Collector's image lacks.
var secretName = regexp.MustCompile(`^PGPASSWORD$|(_PASSWORD|_SECRET_KEY|_TOKEN|_CLIENT_SECRET|_SECRET_ACCESS_KEY|_API_KEY)$`)

// collectorEnvNames is a docker inspect template that prints the name of
// each variable of a container's environment, a line each, and no value.
const collectorEnvNames = `{{range .Config.Env}}{{index (split . "=") 0}}{{println}}{{end}}`

// containerMount is a mount of a running container, as docker inspect's
// Mounts holds it.
type containerMount struct {
	Type, Name, Destination string
	RW                      bool
}

// requestedMount is a mount Compose asked for through the Mount API, as
// docker inspect's HostConfig.Mounts holds it.
type requestedMount struct {
	Type, Source, Target string
	ReadOnly             bool
	VolumeOptions        *struct{ Subpath string }
}

// The Collector's container holds no variable named as a secret, checked by
// name through docker inspect, since its image has no shell to run the
// check in, and mounts only its config, read-only, and its own folder of the
// secrets volume, read-only, at /run/secrets.
func TestCollectorContainerHoldsOnlyItsOwnSecrets(t *testing.T) {
	id, project := collectorContainer(t)
	for name := range strings.Lines(string(secretstest.RunDocker(t, "inspect", "--format", collectorEnvNames, id))) {
		if name = strings.TrimSpace(name); secretName.MatchString(name) {
			t.Errorf("the collector container's environment holds %s, want no password, key or token: its password is a file in /run/secrets", name)
		}
	}
	var mounts []containerMount
	var requested []requestedMount
	out := secretstest.RunDocker(t, "inspect", "--format", `{{json .Mounts}}{{println}}{{json .HostConfig.Mounts}}`, id)
	dec := json.NewDecoder(bytes.NewReader(out))
	if err := errors.Join(dec.Decode(&mounts), dec.Decode(&requested)); err != nil {
		t.Fatalf("decode the collector container's mounts: %v", err)
	}
	want := []containerMount{
		{Type: "bind", Destination: "/etc/otelcol-contrib/config.yaml"},
		{Type: "volume", Name: project + "-secrets", Destination: "/run/secrets"},
	}
	slices.SortFunc(mounts, func(a, b containerMount) int { return strings.Compare(a.Destination, b.Destination) })
	if !slices.Equal(mounts, want) {
		t.Errorf("the collector container mounts %+v, want only %+v, each read-only", mounts, want)
	}
	if !slices.ContainsFunc(requested, func(m requestedMount) bool {
		return m.Type == "volume" && m.Target == "/run/secrets" && m.ReadOnly && m.VolumeOptions != nil && m.VolumeOptions.Subpath == "collector"
	}) {
		t.Errorf("the collector container's requested mounts %+v, want its own folder of the secrets volume, collector, read-only, at /run/secrets", requested)
	}
}

// The Collector's log, which Docker keeps, holds neither its own password,
// otel_writer's, nor otel_reader's, compared in the test's memory and never
// printed: its exporter puts its password in the DSN it connects with, which
// an error that quoted it would log. Run after the tests above, it reads the
// log of their exports.
func TestCollectorLogHoldsNoPassword(t *testing.T) {
	id, _ := collectorContainer(t)
	logs := string(secretstest.RunDocker(t, "logs", id))
	for _, s := range []secrets.Secret{secrets.ClickHouseOtelWriter, secrets.ClickHouseOtelReader} {
		if strings.Contains(logs, fetchPassword(t, s)) {
			t.Errorf("the collector container's log, of %d bytes, holds the password the variable %s names, want neither user's", len(logs), s)
		}
	}
}
