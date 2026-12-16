package ingest

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
)

// newTestOpsInstruments creates every ops metric, as the service does with
// the config's default histograms, exponential, with sink writes timed by
// now, and returns the instruments requests and sink writes are recorded in.
// reader collects them all.
func newTestOpsInstruments(t *testing.T, reader sdkmetric.Reader, now func() time.Time) opsInstruments {
	t.Helper()
	return newTestOpsInstrumentsAs(t, reader, now, exponentialHistograms)
}

// newTestOpsInstrumentsAs creates every ops metric as newTestOpsInstruments
// does, with the histograms in format, through the views the service gives
// them.
func newTestOpsInstrumentsAs(t *testing.T, reader sdkmetric.Reader, now func() time.Time, format histogramFormat) opsInstruments {
	t.Helper()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader), sdkmetric.WithView(histogramViews(format)...))
	instruments, err := newOpsInstruments(mp, now, defaultExportInterval)
	if err != nil {
		t.Fatalf("newOpsInstruments: %v", err)
	}
	return instruments
}

// histogramsSetting is a value of the ops config's histograms key, as a test
// writes it, and the format the service gives the histograms for it.
type histogramsSetting struct {
	value  string
	format histogramFormat
}

// name names the subtest that runs with s.
func (s histogramsSetting) name() string {
	if s.value == "" {
		return "exponential by default"
	}
	return s.value
}

// forEachHistogramsSetting runs test as a subtest for each histogram format:
// with the histograms key left out, for the default, exponential, and with
// explicit.
func forEachHistogramsSetting(t *testing.T, test func(t *testing.T, s histogramsSetting)) {
	t.Helper()
	for _, s := range []histogramsSetting{{"", exponentialHistograms}, {"explicit", explicitHistograms}} {
		t.Run(s.name(), func(t *testing.T) { test(t, s) })
	}
}

// collect returns the metrics reader holds, failing the test unless they're
// all of the ops metrics' one scope.
func collect(t *testing.T, reader *sdkmetric.ManualReader) []metricdata.Metrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	return opsScopeMetrics(t, &rm)
}

// opsScopeMetrics returns the metrics rm holds, failing the test unless
// they're all of the ops metrics' one scope.
func opsScopeMetrics(t *testing.T, rm *metricdata.ResourceMetrics) []metricdata.Metrics {
	t.Helper()
	if len(rm.ScopeMetrics) != 1 || rm.ScopeMetrics[0].Scope.Name != meterName {
		t.Fatalf("collected %+v, want the one scope %s", rm.ScopeMetrics, meterName)
	}
	return rm.ScopeMetrics[0].Metrics
}

// findMetric returns the metric of metrics called name, failing the test if
// there's none.
func findMetric(t *testing.T, metrics []metricdata.Metrics, name string) metricdata.Metrics {
	t.Helper()
	i := slices.IndexFunc(metrics, func(m metricdata.Metrics) bool { return m.Name == name })
	if i < 0 {
		t.Fatalf("collected no %s", name)
	}
	return metrics[i]
}

// point is a data point of any of the ops metrics, as the tests read it.
type point struct {
	attrs attribute.Set
	// value is a sum's or a gauge's value, or a histogram's count.
	value float64
	// series is how many series the point makes in Grafana Cloud, as it bills
	// them: one; for an explicit histogram, a bucket for each bound and one
	// for +Inf, a count and a sum; for an exponential one, exponentialSeries.
	series float64
}

// exponentialSeries is the most series an exponential histogram's set of
// attributes bills in Grafana Cloud, which bills a quarter of a series for
// each of its buckets that counts anything, its sum and count free: at most
// opsHistogramMaxSize buckets and the zero bucket. It's that bound, not what
// a test fills: one request a set fills one bucket.
const exponentialSeries = (opsHistogramMaxSize + 1) * 0.25

// readMetric returns the kind of instrument m comes from, as the semantic
// conventions name it, and its data points.
func readMetric(t *testing.T, m metricdata.Metrics) (string, []point) {
	t.Helper()
	switch data := m.Data.(type) {
	case metricdata.Histogram[float64]:
		return "histogram", histogramPoints(data.DataPoints)
	case metricdata.ExponentialHistogram[float64]:
		return "histogram", exponentialPoints(data.DataPoints)
	case metricdata.Sum[int64]:
		return sumKind(data.IsMonotonic), valuePoints(data.DataPoints)
	case metricdata.Sum[float64]:
		return sumKind(data.IsMonotonic), valuePoints(data.DataPoints)
	case metricdata.Gauge[int64]:
		return "gauge", valuePoints(data.DataPoints)
	case metricdata.Gauge[float64]:
		return "gauge", valuePoints(data.DataPoints)
	}
	t.Fatalf("metric %s holds a %T, which no ops metric makes", m.Name, m.Data)
	return "", nil
}

// sumKind names the instrument a sum comes from.
func sumKind(monotonic bool) string {
	if monotonic {
		return "counter"
	}
	return "updowncounter"
}

// valuePoints returns dps as points.
func valuePoints[N int64 | float64](dps []metricdata.DataPoint[N]) []point {
	points := make([]point, 0, len(dps))
	for _, dp := range dps {
		points = append(points, point{attrs: dp.Attributes, value: float64(dp.Value), series: 1})
	}
	return points
}

// histogramPoints returns dps as points.
func histogramPoints(dps []metricdata.HistogramDataPoint[float64]) []point {
	points := make([]point, 0, len(dps))
	for _, dp := range dps {
		points = append(points, point{attrs: dp.Attributes, value: float64(dp.Count), series: float64(len(dp.Bounds) + 3)})
	}
	return points
}

// exponentialPoints returns dps as points, each weighed at exponentialSeries.
func exponentialPoints(dps []metricdata.ExponentialHistogramDataPoint[float64]) []point {
	points := make([]point, 0, len(dps))
	for _, dp := range dps {
		points = append(points, point{attrs: dp.Attributes, value: float64(dp.Count), series: exponentialSeries})
	}
	return points
}

// durationPoint is a data point of a histogram in seconds, of either format,
// as the tests read it.
type durationPoint struct {
	attrs    attribute.Set
	count    uint64
	sum      float64
	min, max metricdata.Extrema[float64]
	// buckets are the point's buckets, in order, empty ones included.
	buckets []bucket
}

// bucket is one of a histogram's buckets: it counts count durations in
// (lower, upper].
type bucket struct {
	lower, upper float64
	count        uint64
}

// requestBounds returns the semantic conventions' 14 bucket bounds for
// http.server.request.duration.
func requestBounds() []float64 {
	return []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}
}

// collectDurations returns the data points of http.server.request.duration
// in what reader holds, failing the test unless it's as the semantic
// conventions define it, a histogram in seconds, and in format, as
// collectSeconds checks it, with requestBounds when explicit.
func collectDurations(t *testing.T, reader *sdkmetric.ManualReader, format histogramFormat) []durationPoint {
	t.Helper()
	return collectSeconds(t, reader, "http.server.request.duration", format, requestBounds())
}

// collectSeconds returns the data points of the histogram called name in what
// reader holds, failing the test unless it's in seconds and in format: an
// explicit histogram with the semantic conventions' bucket bounds,
// wantBounds, or an exponential one within the service's limits.
func collectSeconds(t *testing.T, reader *sdkmetric.ManualReader, name string, format histogramFormat, wantBounds []float64) []durationPoint {
	t.Helper()
	m := findMetric(t, collect(t, reader), name)
	if m.Unit != "s" {
		t.Errorf("%s in %q, want s", name, m.Unit)
	}
	switch format {
	case explicitHistograms:
		return explicitDurations(t, m, wantBounds)
	case exponentialHistograms:
		return exponentialDurations(t, m)
	}
	t.Fatalf("no histogram format %d", format)
	return nil
}

// explicitDurations returns m's data points, failing the test unless m is an
// explicit histogram whose every point has wantBounds.
func explicitDurations(t *testing.T, m metricdata.Metrics, wantBounds []float64) []durationPoint {
	t.Helper()
	hist, ok := m.Data.(metricdata.Histogram[float64])
	if !ok {
		t.Fatalf("%s is a %T, want an explicit float64 histogram", m.Name, m.Data)
	}
	points := make([]durationPoint, 0, len(hist.DataPoints))
	for _, dp := range hist.DataPoints {
		if !slices.Equal(dp.Bounds, wantBounds) {
			t.Errorf("bucket bounds %v, want the semantic conventions' %v", dp.Bounds, wantBounds)
		}
		points = append(points, durationPoint{attrs: dp.Attributes, count: dp.Count, sum: dp.Sum, min: dp.Min, max: dp.Max, buckets: explicitBuckets(dp)})
	}
	return points
}

// explicitBuckets returns dp's buckets: one up to each bound from the bound
// before it, the first from -Inf, then one above the last bound.
func explicitBuckets(dp metricdata.HistogramDataPoint[float64]) []bucket {
	buckets := make([]bucket, 0, len(dp.BucketCounts))
	for i, count := range dp.BucketCounts {
		b := bucket{lower: math.Inf(-1), upper: math.Inf(1), count: count}
		if i > 0 {
			b.lower = dp.Bounds[i-1]
		}
		if i < len(dp.Bounds) {
			b.upper = dp.Bounds[i]
		}
		buckets = append(buckets, b)
	}
	return buckets
}

// exponentialDurations returns m's data points, failing the test unless m is
// an exponential histogram whose every point keeps to opsHistogramMaxScale
// and opsHistogramMaxSize.
func exponentialDurations(t *testing.T, m metricdata.Metrics) []durationPoint {
	t.Helper()
	hist, ok := m.Data.(metricdata.ExponentialHistogram[float64])
	if !ok {
		t.Fatalf("%s is a %T, want an exponential float64 histogram", m.Name, m.Data)
	}
	points := make([]durationPoint, 0, len(hist.DataPoints))
	for _, dp := range hist.DataPoints {
		if dp.Scale > opsHistogramMaxScale || len(dp.PositiveBucket.Counts) > opsHistogramMaxSize {
			t.Errorf("%s at scale %d with %d buckets, want at most scale %d and %d buckets", m.Name, dp.Scale, len(dp.PositiveBucket.Counts), opsHistogramMaxScale, opsHistogramMaxSize)
		}
		points = append(points, durationPoint{attrs: dp.Attributes, count: dp.Count, sum: dp.Sum, min: dp.Min, max: dp.Max, buckets: exponentialBuckets(dp)})
	}
	return points
}

// exponentialBuckets returns dp's buckets: its zero bucket, then its positive
// ones, the one at index i, counted on from its offset, holding
// (2^(i·2^-scale), 2^((i+1)·2^-scale)]. A duration is never negative, so its
// negative buckets are left out.
func exponentialBuckets(dp metricdata.ExponentialHistogramDataPoint[float64]) []bucket {
	buckets := []bucket{{lower: -dp.ZeroThreshold, upper: dp.ZeroThreshold, count: dp.ZeroCount}}
	for i, count := range dp.PositiveBucket.Counts {
		index := int(dp.PositiveBucket.Offset) + i
		buckets = append(buckets, bucket{lower: exponentialBound(index, dp.Scale), upper: exponentialBound(index+1, dp.Scale), count: count})
	}
	return buckets
}

// exponentialBound returns the lower bound of a base-2 exponential
// histogram's bucket at index, at scale: 2^(index·2^-scale).
func exponentialBound(index int, scale int32) float64 {
	return math.Exp2(math.Ldexp(float64(index), -int(scale)))
}

// onlyFilledBucket returns the one bucket of p that counts anything, failing
// the test unless there's exactly one.
func onlyFilledBucket(t *testing.T, p durationPoint) bucket {
	t.Helper()
	filled := slices.DeleteFunc(slices.Clone(p.buckets), func(b bucket) bool { return b.count == 0 })
	if len(filled) != 1 {
		t.Fatalf("%d buckets count anything, %v, want 1", len(filled), filled)
	}
	return filled[0]
}

// countsByAttributes returns how many requests each set of attributes counts,
// keyed by the set as encoded.
func countsByAttributes(points []durationPoint) map[string]uint64 {
	counts := make(map[string]uint64, len(points))
	for _, p := range points {
		counts[p.attrs.Encoded(attribute.DefaultEncoder())] = p.count
	}
	return counts
}

// recordRequestTaking records, in requests' duration histogram, a POST to the
// events route, answered with a 200, that took seconds, with the attributes
// the service gives one.
func recordRequestTaking(requests requestMetrics, seconds float64) {
	r := httptest.NewRequest(http.MethodPost, eventsRoute, nil)
	// As ServeMux sets it on the request it's given.
	r.Pattern = eventsPattern
	requests.duration.Record(r.Context(), seconds, metric.WithAttributeSet(requestAttributes(r, http.StatusOK)))
}

// encoded returns attrs as a set, encoded as countsByAttributes keys it.
func encoded(attrs ...attribute.KeyValue) string {
	set := attribute.NewSet(attrs...)
	return set.Encoded(attribute.DefaultEncoder())
}

// methodIs is the http.request.method attribute for method, spelled out as the
// semantic conventions name it.
func methodIs(method string) attribute.KeyValue {
	return attribute.String("http.request.method", method)
}

// statusIs is the http.response.status_code attribute for status.
func statusIs(status int) attribute.KeyValue {
	return attribute.Int("http.response.status_code", status)
}

// eventsRouteMatched is the http.route attribute of a request that matched
// POST /v1/events.
func eventsRouteMatched() attribute.KeyValue {
	return attribute.String("http.route", "/v1/events")
}

// plainHTTP is the url.scheme attribute every request has: the service
// serves plain HTTP.
func plainHTTP() attribute.KeyValue {
	return attribute.String("url.scheme", "http")
}

// sendBatch sends batch as gzip JSON to url with method, naming host in the
// request's Host, and returns the answer's status. It doesn't follow a
// redirect, so the status is the first answer's.
func sendBatch(t *testing.T, method, url, host string, batch envelope.Batch) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, bytes.NewReader(gzipped(t, jsonOf(t, batch))))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Host = host
	req.Header.Set("Content-Encoding", "gzip")
	client := &http.Client{
		Timeout:       waitTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return answerStatus(t, client, req)
}

// allowedKeys returns the attribute keys the ops metrics give metric, all the
// semantic conventions' own but ingest.state's state and
// ingest.shutdown.errors' kind; a metric not listed has none.
func allowedKeys(metric string) []attribute.Key {
	switch metric {
	case "ingest.state":
		return []attribute.Key{"state"}
	case "ingest.shutdown.errors":
		return []attribute.Key{"kind"}
	case "http.server.request.duration":
		return []attribute.Key{"http.request.method", "http.route", "http.response.status_code", "error.type", "url.scheme"}
	case "db.client.operation.duration":
		return []attribute.Key{"db.system.name", "error.type"}
	case "process.cpu.time":
		return []attribute.Key{"cpu.mode"}
	}
	return nil
}

// requireNoClientData fails the test if a data point of metrics has an
// attribute with a key allowedKeys doesn't give its metric, or a value
// holding any of sent, which requests carried.
func requireNoClientData(t *testing.T, metrics []metricdata.Metrics, sent ...string) {
	t.Helper()
	for _, m := range metrics {
		_, points := readMetric(t, m)
		for _, p := range points {
			requireAllowedAttributes(t, m.Name, p.attrs, sent)
		}
	}
}

// requireAllowedAttributes fails the test if attrs, of a data point of
// metric, has a key allowedKeys doesn't give it, or a value holding any of
// sent.
func requireAllowedAttributes(t *testing.T, metric string, attrs attribute.Set, sent []string) {
	t.Helper()
	for _, kv := range attrs.ToSlice() {
		if !slices.Contains(allowedKeys(metric), kv.Key) {
			t.Errorf("attribute %s isn't one the ops metrics give %s", kv.Key, metric)
		}
		value := kv.Value.String()
		if slices.ContainsFunc(sent, func(s string) bool { return strings.Contains(value, s) }) {
			t.Errorf("attribute %s=%s of %s holds a value a request carried", kv.Key, value, metric)
		}
	}
}

// Each request's duration is recorded, in either histogram format, with its
// method, its route and its status, and nothing the client chose: not its
// host, its path, the body's event names or ids, a method the semantic
// conventions don't list, nor its own address. No other ops metric holds any
// of those either.
func TestServeRecordsRequestDurationsWithoutClientData(t *testing.T) {
	forEachHistogramsSetting(t, func(t *testing.T, s histogramsSetting) {
		requireRequestDurationsWithoutClientData(t, s.format)
	})
}

// requireRequestDurationsWithoutClientData serves requests of every kind,
// recording their durations in format, and fails the test unless each is
// recorded as TestServeRecordsRequestDurationsWithoutClientData says.
func requireRequestDurationsWithoutClientData(t *testing.T, format histogramFormat) {
	reader := sdkmetric.NewManualReader()
	instruments := newTestOpsInstrumentsAs(t, reader, time.Now, format)
	ln := listenLocal(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	served := make(chan serveOutcome, 1)
	go func() {
		totals, err := serve(ctx, ln, &memorySink{}, discardLogger(), serveOptions{shutdownWait: waitTimeout, instruments: instruments})
		served <- serveOutcome{totals, err}
	}()

	local, base := ln.Addr().String(), "http://"+ln.Addr().String()
	stored, broken := testBatch(testEvent("task_completed", 1)), testBatch(testEvent("Task_completed", 2))
	const rebound, unclean = "rebound.example", "/" + eventsRoute
	idPath := eventsRoute + "/" + stored.Events[0].ID
	for _, r := range []struct {
		method, path, host string
		batch              envelope.Batch
		want               int
	}{
		{http.MethodPost, eventsRoute, local, stored, http.StatusOK},
		{http.MethodPost, eventsRoute, local, stored, http.StatusOK}, // all duplicates
		{http.MethodPost, eventsRoute, local, broken, http.StatusBadRequest},
		{http.MethodPost, eventsRoute, rebound, stored, http.StatusMisdirectedRequest},
		{http.MethodPost, idPath, local, stored, http.StatusNotFound},
		{"BREW", eventsRoute, local, stored, http.StatusMethodNotAllowed},
		// ServeMux redirects to the cleaned path, naming the route's pattern,
		// but the route's handler doesn't run.
		{http.MethodPost, unclean, local, stored, http.StatusTemporaryRedirect},
	} {
		if got := sendBatch(t, r.method, base+r.path, r.host, r.batch); got != r.want {
			t.Errorf("%s %s with Host %s: status %d, want %d", r.method, r.path, r.host, got, r.want)
		}
	}
	cancel()
	if out := within(t, served, "serve to return"); out.err != nil {
		t.Fatalf("serve: %v", out.err)
	}

	// serve has returned, so every handler has, and its request is recorded.
	points := collectDurations(t, reader, format)
	post, scheme := methodIs(http.MethodPost), plainHTTP()
	want := map[string]uint64{
		encoded(post, scheme, eventsRouteMatched(), statusIs(http.StatusOK)):                 2,
		encoded(post, scheme, eventsRouteMatched(), statusIs(http.StatusBadRequest)):         1,
		encoded(post, scheme, eventsRouteMatched(), statusIs(http.StatusMisdirectedRequest)): 1,
		encoded(post, scheme, statusIs(http.StatusNotFound)):                                 1,
		encoded(methodIs("_OTHER"), scheme, statusIs(http.StatusMethodNotAllowed)):           1,
		encoded(post, scheme, statusIs(http.StatusTemporaryRedirect)):                        1,
	}
	if got := countsByAttributes(points); !maps.Equal(got, want) {
		t.Errorf("requests counted by attributes:\n got %v\nwant %v", got, want)
	}
	requireNoClientData(t, collect(t, reader), loopback, rebound, unclean, idPath, stored.Events[0].ID, stored.Events[0].Name,
		broken.Events[0].ID, broken.Events[0].Name, "BREW")
}

// A handler's panic is recorded, in either histogram format, as the 500 it's
// answered with, with the error.type the semantic conventions give a server
// error.
func TestNewServerRecordsAPanicAsA500(t *testing.T) {
	forEachHistogramsSetting(t, func(t *testing.T, s histogramsSetting) {
		reader := sdkmetric.NewManualReader()
		panicking := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("handler bug") })
		srv := httptest.NewUnstartedServer(nil)
		srv.Config = newServer(panicking, discardLogger(), newTestOpsInstrumentsAs(t, reader, time.Now, s.format).requests)
		srv.Start()
		defer srv.Close()

		status := sendBatch(t, http.MethodPost, srv.URL+eventsRoute, srv.Listener.Addr().String(), testBatch())
		// Close waits for the handler to return, so its request is recorded.
		srv.Close()

		if status != http.StatusInternalServerError {
			t.Errorf("POST to a panicking handler: status %d, want 500", status)
		}
		want := map[string]uint64{
			encoded(methodIs(http.MethodPost), plainHTTP(), eventsRouteMatched(), statusIs(http.StatusInternalServerError),
				attribute.String("error.type", "500")): 1,
		}
		if got := countsByAttributes(collectDurations(t, reader, s.format)); !maps.Equal(got, want) {
			t.Errorf("requests counted by attributes:\n got %v\nwant %v", got, want)
		}
	})
}

// A request's duration is recorded, in either histogram format, in seconds,
// timed from before its handler starts: a handler that takes at least 20 ms
// is recorded as at least 0.02, and as under 10, which the same time in
// milliseconds wouldn't be.
func TestNewServerRecordsTheDurationInSeconds(t *testing.T) {
	forEachHistogramsSetting(t, func(t *testing.T, s histogramsSetting) {
		const handlerTime = 20 * time.Millisecond
		reader := sdkmetric.NewManualReader()
		slow := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { time.Sleep(handlerTime) })
		srv := httptest.NewUnstartedServer(nil)
		srv.Config = newServer(slow, discardLogger(), newTestOpsInstrumentsAs(t, reader, time.Now, s.format).requests)
		srv.Start()
		defer srv.Close()

		status := sendBatch(t, http.MethodPost, srv.URL+eventsRoute, srv.Listener.Addr().String(), testBatch())
		// Close waits for the handler to return, so its request is recorded.
		srv.Close()

		if status != http.StatusOK {
			t.Errorf("POST to a slow handler: status %d, want 200", status)
		}
		points := collectDurations(t, reader, s.format)
		if len(points) != 1 {
			t.Fatalf("collected %d data points, want 1", len(points))
		}
		low, hasMin := points[0].min.Value()
		high, hasMax := points[0].max.Value()
		if !hasMin || !hasMax || low < handlerTime.Seconds() || high >= 10 {
			t.Errorf("durations recorded from %v to %v, want at least %v and under 10", low, high, handlerTime.Seconds())
		}
	})
}

// With no histograms key in the ops config, a request that takes 20 s is
// counted in an exponential bucket above 10 s, where the conventions'
// explicit buckets end, so a latency over 10 s is measured.
func TestWithNoHistogramsKeyARequestOf20sLandsAbove10s(t *testing.T) {
	cfg, err := parseOpsConfig([]byte(`{"endpoint": "http://127.0.0.1:4318/v1/metrics"}`))
	if err != nil {
		t.Fatalf("parseOpsConfig: %v", err)
	}
	reader := sdkmetric.NewManualReader()
	recordRequestTaking(newTestOpsInstrumentsAs(t, reader, time.Now, cfg.histograms).requests, 20)

	points := collectDurations(t, reader, exponentialHistograms)
	if len(points) != 1 {
		t.Fatalf("collected %d data points, want 1", len(points))
	}
	if b := onlyFilledBucket(t, points[0]); b.lower <= 10 || b.lower >= 20 || b.upper < 20 {
		t.Errorf("a request of 20 s counted in the bucket from %v to %v, want one above 10 s that holds 20", b.lower, b.upper)
	}
}

// requestExponentialPoint returns the one data point of
// http.server.request.duration in what reader holds, failing the test unless
// it's an exponential histogram with one.
func requestExponentialPoint(t *testing.T, reader *sdkmetric.ManualReader) metricdata.ExponentialHistogramDataPoint[float64] {
	t.Helper()
	m := findMetric(t, collect(t, reader), "http.server.request.duration")
	hist, ok := m.Data.(metricdata.ExponentialHistogram[float64])
	if !ok || len(hist.DataPoints) != 1 {
		t.Fatalf("http.server.request.duration is a %T, want an exponential histogram with one data point", m.Data)
	}
	return hist.DataPoints[0]
}

// The exponential histograms keep to their limits: one duration is counted
// at opsHistogramMaxScale, the SDK's finest scale, not at the scale 0 that
// MaxSize alone gives; and MaxSize is 40, no more and no less, since the SDK
// keeps the finest scale at which a histogram's durations fit in MaxSize
// buckets. Two durations, 2^-15 s, about 31 microseconds, and 2^4.4 s, about
// 21 s, fill exactly 40 buckets at scale 1, so they're counted at scale 1,
// where a MaxSize under 40 gives a coarser scale and one from 79 scale 2.
// With 2^4.6 s, about 24 s, as the slower, they'd fill 41 at scale 1, so
// they're counted at scale 0, in 21 buckets, where a MaxSize from 41 keeps
// scale 1.
func TestExponentialHistogramsKeepToTheirLimits(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	requests := newTestOpsInstruments(t, reader, time.Now).requests
	recordRequestTaking(requests, 0.012)
	if got := requestExponentialPoint(t, reader).Scale; got != opsHistogramMaxScale {
		t.Errorf("one duration counted at scale %d, want %d", got, opsHistogramMaxScale)
	}
	fastest := math.Ldexp(1, -15)
	for _, r := range []struct {
		slowest float64
		scale   int32
		buckets int
	}{
		{math.Exp2(4.4), 1, 40},
		{math.Exp2(4.6), 0, 21},
	} {
		spread := sdkmetric.NewManualReader()
		spreadRequests := newTestOpsInstruments(t, spread, time.Now).requests
		recordRequestTaking(spreadRequests, fastest)
		recordRequestTaking(spreadRequests, r.slowest)
		p := requestExponentialPoint(t, spread)
		if got := len(p.PositiveBucket.Counts); p.Scale != r.scale || got != r.buckets {
			t.Errorf("durations of %v s and %v s counted at scale %d in %d buckets, want scale %d in %d", fastest, r.slowest, p.Scale, got, r.scale, r.buckets)
		}
	}
}

// valuesByAttributes returns the value of each of m's data points, by its set
// of attributes, encoded as countsByAttributes keys it.
func valuesByAttributes(t *testing.T, m metricdata.Metrics) map[string]float64 {
	t.Helper()
	_, points := readMetric(t, m)
	values := make(map[string]float64, len(points))
	for _, p := range points {
		values[p.attrs.Encoded(attribute.DefaultEncoder())] = p.value
	}
	return values
}

// metricSummary describes a metric in unit, from an instrument of kind, whose
// data points have the attribute sets given, encoded.
func metricSummary(unit, kind string, sets ...string) string {
	slices.Sort(sets)
	return fmt.Sprintf("%s %s %q", unit, kind, sets)
}

// summaries describes each of metrics, by name, as metricSummary does.
func summaries(t *testing.T, metrics []metricdata.Metrics) map[string]string {
	t.Helper()
	got := make(map[string]string, len(metrics))
	for _, m := range metrics {
		kind, points := readMetric(t, m)
		sets := make([]string, 0, len(points))
		for _, p := range points {
			sets = append(sets, p.attrs.Encoded(attribute.DefaultEncoder()))
		}
		got[m.Name] = metricSummary(m.Unit, kind, sets...)
	}
	return got
}

// The ops metrics are these seven, and no others, with the semantic
// conventions' names, units, instruments and attributes where they're the
// conventions': once a request and a Postgres sink's write are recorded, one
// collection holds http.server.request.duration and
// db.client.operation.duration, histograms in seconds; ingest.state, a gauge
// with no unit and a series for each state; ingest.shutdown.errors, a counter
// of {error} with a series for each kind; ingest.export.interval, a gauge in
// seconds; process.memory.usage, an up-down counter in bytes; and
// process.cpu.time, a counter in seconds with a series for each of the user and
// the system mode.
func TestOpsMetricsAreExactlyTheseSeven(t *testing.T) {
	// So process.cpu.time is there: a process that has used no CPU time yet
	// reports none.
	useSomeCPUTime(t)
	reader := sdkmetric.NewManualReader()
	instruments := newTestOpsInstruments(t, reader, time.Now)
	recordRequestTaking(instruments.requests, 0.02)
	if err := writeThrough(t, postgresNamed(&memorySink{}), instruments.writes); err != nil {
		t.Fatalf("write: %v", err)
	}

	served := encoded(methodIs(http.MethodPost), plainHTTP(), eventsRouteMatched(), statusIs(http.StatusOK))
	want := map[string]string{
		"http.server.request.duration": metricSummary("s", "histogram", served),
		"db.client.operation.duration": metricSummary("s", "histogram", encoded(attribute.String("db.system.name", "postgresql"))),
		"ingest.state": metricSummary("", "gauge", stateIs("starting"), stateIs("ready"), stateIs("degraded"), stateIs("stopping"),
			stateIs("failed"), stateIs("aborted")),
		"ingest.shutdown.errors": metricSummary("{error}", "counter", kindIs("lost_requests"), kindIs("sink_close"), kindIs("other")),
		"ingest.export.interval": metricSummary("s", "gauge", encoded()),
		"process.memory.usage":   metricSummary("By", "updowncounter", encoded()),
		"process.cpu.time":       metricSummary("s", "counter", cpuModeIs("user"), cpuModeIs("system")),
	}
	if got := summaries(t, collect(t, reader)); !maps.Equal(got, want) {
		t.Errorf("the ops metrics:\n got %v\nwant %v", got, want)
	}
}

// seriesBudget is the most series one ingest command's ops metrics may make in
// Grafana Cloud: a tenth of the free tier's 10,000 active series, so ten
// commands, each with its own service name, fit at once.
const seriesBudget = 1000

// recordEveryOutcome serves, through requests' wrapper, a request for every set
// of attribute values the ops metrics can record a request with: POST on the
// route, answered with each status the handler sends, and every method off
// the route, answered with each status ServeMux sends. That over-counts a
// little, beside prototypes/README.md's count: ServeMux answers no POST with
// a 405, and the server answers OPTIONS * itself.
func recordEveryOutcome(requests requestMetrics) {
	for _, status := range []int{http.StatusOK, http.StatusBadRequest, http.StatusRequestTimeout,
		http.StatusRequestEntityTooLarge, http.StatusUnsupportedMediaType, http.StatusMisdirectedRequest,
		http.StatusInternalServerError} {
		recordOutcome(requests, http.MethodPost, eventsPattern, status)
	}
	// Every method the semantic conventions list, and BREW for all the
	// others, recorded as _OTHER.
	methods := []string{http.MethodConnect, http.MethodDelete, http.MethodGet, http.MethodHead, http.MethodOptions,
		http.MethodPatch, http.MethodPost, http.MethodPut, http.MethodTrace, "QUERY", "BREW"}
	offRoute := []int{http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusTemporaryRedirect, http.StatusBadRequest}
	for _, method := range methods {
		for _, status := range offRoute {
			recordOutcome(requests, method, "", status)
		}
	}
}

// recordOutcome serves a request of method for /v1/events through requests'
// wrapper, its handler answering status as though ServeMux had matched
// pattern, "" for none.
func recordOutcome(requests requestMetrics, method, pattern string, status int) {
	answer := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// ServeMux sets it on the request it's given, as here.
		r.Pattern = pattern
		w.WriteHeader(status)
	})
	requests.measure(answer).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(method, eventsRoute, nil))
}

// At their worst, with every attribute value they can take recorded, the ops
// metrics make at most seriesBudget series in Grafana Cloud, as it bills
// them, in either histogram format: an exponential histogram's set weighed
// at exponentialSeries, its most.
func TestOpsMetricsFitTheSeriesBudgetAtWorst(t *testing.T) {
	// So process.cpu.time counts: a process that has used no CPU time yet
	// reports none.
	useSomeCPUTime(t)
	forEachHistogramsSetting(t, func(t *testing.T, s histogramsSetting) {
		reader := sdkmetric.NewManualReader()
		instruments := newTestOpsInstrumentsAs(t, reader, time.Now, s.format)
		recordEveryOutcome(instruments.requests)
		writeEveryOutcome(t, instruments.writes)

		series := 0.0
		for _, m := range collect(t, reader) {
			_, points := readMetric(t, m)
			for _, p := range points {
				series += p.series
			}
		}
		t.Logf("the ops metrics make %.2f series at worst", series)
		if series > seriesBudget {
			t.Errorf("the ops metrics make %.2f series at worst, over the budget of %d", series, seriesBudget)
		}
	})
}

// writeBody writes a short body to w.
func writeBody(t *testing.T, w http.ResponseWriter) {
	t.Helper()
	if _, err := w.Write([]byte("ok")); err != nil {
		t.Fatalf("write body: %v", err)
	}
}

// statusWriter keeps the status net/http sends: the first one written, or 200
// when the handler writes a body first or writes nothing.
func TestStatusWriterKeepsTheStatusSent(t *testing.T) {
	tests := []struct {
		desc  string
		write func(*testing.T, http.ResponseWriter)
		want  int
	}{
		{"nothing written", func(*testing.T, http.ResponseWriter) {}, http.StatusOK},
		{"a body without a status", writeBody, http.StatusOK},
		{"two statuses", func(_ *testing.T, w http.ResponseWriter) {
			w.WriteHeader(http.StatusNotFound)
			w.WriteHeader(http.StatusInternalServerError)
		}, http.StatusNotFound},
		{"a body, then a status", func(t *testing.T, w http.ResponseWriter) {
			writeBody(t, w)
			w.WriteHeader(http.StatusInternalServerError)
		}, http.StatusOK},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			rec := httptest.NewRecorder()
			w := &statusWriter{ResponseWriter: rec}
			tt.write(t, w)
			if got := w.sent(); got != tt.want || rec.Code != tt.want {
				t.Errorf("statusWriter kept %d, the recorder got %d; want %d", got, rec.Code, tt.want)
			}
		})
	}
}

// A method the semantic conventions list is recorded as it is; any other,
// which the client could make up, as _OTHER.
func TestMethodAttributeKeepsOnlyTheStandardMethods(t *testing.T) {
	for method, want := range map[string]string{
		http.MethodGet:                         "GET",
		http.MethodPost:                        "POST",
		"QUERY":                                "QUERY",
		"post":                                 "_OTHER",
		"BREW":                                 "_OTHER",
		"0190b6a4-5e00-7000-8000-000000000001": "_OTHER",
	} {
		if got := methodAttribute(method); got != methodIs(want) {
			t.Errorf("methodAttribute(%q) = %s=%s, want http.request.method=%s", method, got.Key, got.Value.String(), want)
		}
	}
}
