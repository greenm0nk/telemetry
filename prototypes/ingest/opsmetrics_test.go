package ingest

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
)

// fakeToken stands in for a Grafana Cloud token. It has no real token's form,
// so secret scanners pass it.
const fakeToken = "test-only-not-a-token"

// fakeInstanceID stands in for a Grafana Cloud OTLP instance ID.
const fakeInstanceID = "000000"

// fakeAuthorization is the Authorization header the service builds from
// fakeInstanceID and fakeToken.
func fakeAuthorization() string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(fakeInstanceID+":"+fakeToken))
}

// clearResourceEnv empties, for the test, the OpenTelemetry variables the
// service still reads from the environment, the resource's and the SDK's own
// settings, so a developer's own values can't change what the test sees.
func clearResourceEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{"OTEL_SERVICE_NAME", "OTEL_RESOURCE_ATTRIBUTES", "OTEL_GO_X_CARDINALITY_LIMIT"} {
		t.Setenv(name, "")
	}
}

// otlpRequest is what an export request carried that the tests check.
type otlpRequest struct {
	method, path, contentType, contentEncoding, authorization string
	// body is the export as sent: protobuf, which keeps strings as they are,
	// and uncompressed.
	body string
}

// otlpReceiver is an OTLP/HTTP endpoint a test runs.
type otlpReceiver struct {
	// base is the server's own URL; url is the metrics URL a config names.
	base, url string
	// cert is the server's certificate, and roots trust it; both are nil for
	// plain http.
	cert  *x509.Certificate
	roots *x509.CertPool
	// received gets each request the server takes, up to a few.
	received <-chan otlpRequest
}

// recordRequests returns a handler that answers every request with status,
// and the requests it takes.
func recordRequests(t *testing.T, status int) (http.Handler, <-chan otlpRequest) {
	got := make(chan otlpRequest, 8)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read export: %v", err)
		}
		select {
		case got <- otlpRequest{r.Method, r.URL.Path, r.Header.Get("Content-Type"), r.Header.Get("Content-Encoding"), r.Header.Get("Authorization"), string(body)}:
		default:
			// The tests read the first requests; later ones don't matter.
		}
		http.Error(w, http.StatusText(status), status)
	}), got
}

// startOTLPReceiver starts a plain-http receiver on the loopback address, as a
// local collector would be, that answers every request with status.
func startOTLPReceiver(t *testing.T, status int) otlpReceiver {
	t.Helper()
	h, received := recordRequests(t, status)
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return otlpReceiver{base: srv.URL, url: srv.URL + "/otlp/v1/metrics", received: received}
}

// startTLSReceiver starts an https receiver that answers every request with
// status. The service trusts its certificate only through roots.
func startTLSReceiver(t *testing.T, status int) otlpReceiver {
	t.Helper()
	h, received := recordRequests(t, status)
	srv := httptest.NewTLSServer(h)
	t.Cleanup(srv.Close)
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	return otlpReceiver{base: srv.URL, url: srv.URL + "/otlp/v1/metrics", cert: srv.Certificate(), roots: roots, received: received}
}

// requireNothingSent fails the test if any of receivers took a request.
func requireNothingSent(t *testing.T, receivers ...otlpReceiver) {
	t.Helper()
	for _, r := range receivers {
		if n := len(r.received); n != 0 {
			t.Errorf("%s took %d requests, want none", r.base, n)
		}
	}
}

// writeFile writes content to a file called name in a directory of its own,
// and returns its path.
func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
	return path
}

// writeOpsConfig writes cfg as the JSON file -ops-config names, and returns
// its path.
func writeOpsConfig(t *testing.T, cfg opsConfigFile) string {
	t.Helper()
	b, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("encode the ops config: %v", err)
	}
	return writeFile(t, "ops-metrics.json", string(b))
}

// lastExportOnly is the export interval of a test's run that should send only
// its last values: far longer than any run takes, however loaded the machine.
const lastExportOnly = time.Hour

// plainConfig returns a config that sends to endpoint with no token, only as
// the run ends.
func plainConfig(endpoint string) opsConfigFile {
	return opsConfigFile{Endpoint: endpoint, Interval: lastExportOnly.String()}
}

// tokenConfig returns plainConfig with fakeInstanceID and fakeToken, the token
// in a file of its own and ending in a newline, as an editor leaves it.
func tokenConfig(t *testing.T, endpoint string) opsConfigFile {
	cfg := plainConfig(endpoint)
	cfg.InstanceID, cfg.TokenFile = fakeInstanceID, writeFile(t, "metrics-write.token", fakeToken+"\n")
	return cfg
}

// testFlushTimeout bounds stop's last export in the tests, in place of
// opsFlushTimeout, which a loaded -race run can pass: far beyond what load
// takes, yet a hung export still fails well within go test's -timeout.
const testFlushTimeout = time.Minute

// opsRun is how a test runs the ingest command's ops metrics.
type opsRun struct {
	// config is the file -ops-config names, or "" for none.
	config string
	// roots are what the exporter trusts, or nil for the system's roots.
	roots *x509.CertPool
	// productionFlushTimeout has stop wait opsFlushTimeout for the last
	// export, not testFlushTimeout. Only the test of that bound sets it.
	productionFlushTimeout bool
}

// deps returns the opsDeps the command runs r with.
func (r opsRun) deps() opsDeps {
	if r.productionFlushTimeout {
		return opsDeps{roots: r.roots}
	}
	return opsDeps{roots: r.roots, flushTimeout: testFlushTimeout}
}

// runWith returns the opsRun that sends with cfg, trusting rcv's certificate.
func runWith(t *testing.T, rcv otlpReceiver, cfg opsConfigFile) opsRun {
	return opsRun{config: writeOpsConfig(t, cfg), roots: rcv.roots}
}

// plainRun returns the opsRun that sends to rcv with no token, only as the run
// ends.
func plainRun(t *testing.T, rcv otlpReceiver) opsRun {
	return runWith(t, rcv, plainConfig(rcv.url))
}

// tokenRun returns the opsRun that sends to rcv with the fake token, only as
// the run ends.
func tokenRun(t *testing.T, rcv otlpReceiver) opsRun {
	return runWith(t, rcv, tokenConfig(t, rcv.url))
}

// commandArgs returns the args for run: a free port, a data directory of the
// test's own, and r's -ops-config.
func commandArgs(t *testing.T, r opsRun) []string {
	args := []string{"-port", "0", "-data", t.TempDir()}
	if r.config == "" {
		return args
	}
	return append(args, "-"+opsConfigFlag, r.config)
}

// runStopped runs the command, already stopped, with r's ops metrics, logging
// to logger, and returns how many times it opened its sink and its error.
func runStopped(t *testing.T, logger *slog.Logger, r opsRun) (opens int, err error) {
	t.Helper()
	open := func(string) (SinkCloser, error) {
		opens++
		return &closeCountingSink{}, nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err = run(ctx, commandArgs(t, r), logger, open, r.deps())
	return opens, err
}

// textLogger returns a logger writing text to logs.
func textLogger(logs io.Writer) *slog.Logger {
	return slog.New(slog.NewTextHandler(logs, nil))
}

// With -ops-config naming an https endpoint and a token, the command exports to
// that endpoint's full URL with the Authorization header it builds from the
// instance ID and the token, uncompressed, and never logs the token or the
// endpoint.
func TestRunExportsOpsMetricsToTheConfiguredEndpoint(t *testing.T) {
	clearResourceEnv(t)
	rcv := startTLSReceiver(t, http.StatusOK)
	var logs bytes.Buffer
	if _, err := runStopped(t, textLogger(&logs), tokenRun(t, rcv)); err != nil {
		t.Fatalf("Run: %v", err)
	}

	want := otlpRequest{method: http.MethodPost, path: "/otlp/v1/metrics", contentType: "application/x-protobuf", authorization: fakeAuthorization()}
	got := within(t, rcv.received, "an export")
	// What it holds is TestRunExportsTheDurationOfARequestItServed's to check.
	got.body = ""
	if got != want {
		t.Errorf("export request %+v, want %+v", got, want)
	}
	if !strings.Contains(logs.String(), `msg="ops metrics export on, over OTLP/HTTP" from=-ops-config interval=`+lastExportOnly.String()) {
		t.Errorf("logs %q, want export logged as on", logs.String())
	}
	requireNoSecrets(t, logs.String(), rcv.url)
}

// requireNoSecrets fails the test if logs hold the token, the credentials
// built from it, the endpoint url, or this machine's address.
func requireNoSecrets(t *testing.T, logs, url string) {
	t.Helper()
	for _, s := range []string{fakeToken, strings.TrimPrefix(fakeAuthorization(), "Basic "), url, loopback} {
		if strings.Contains(logs, s) {
			t.Errorf("logs hold %q:\n%s", s, logs)
		}
	}
}

// With -ops-config naming a local collector over http, the command exports to
// it with no Authorization header: a token goes only over https.
func TestRunExportsToALocalCollectorWithNoHeader(t *testing.T) {
	clearResourceEnv(t)
	rcv := startOTLPReceiver(t, http.StatusOK)
	if _, err := runStopped(t, discardLogger(), plainRun(t, rcv)); err != nil {
		t.Fatalf("Run: %v", err)
	}

	want := otlpRequest{method: http.MethodPost, path: "/otlp/v1/metrics", contentType: "application/x-protobuf"}
	got := within(t, rcv.received, "an export")
	got.body = ""
	if got != want {
		t.Errorf("export request %+v, want %+v", got, want)
	}
}

// The command logs the export interval the config gives, or the default, and
// warns of one under 1 s.
func TestRunLogsTheExportInterval(t *testing.T) {
	for _, l := range []struct {
		desc, interval, wantInterval string
		warn                         bool
	}{
		{"default", "", defaultExportInterval.String(), false},
		{"30 s", "30s", "30s", false},
		// The warning's bound: 1 s is fine, anything less isn't.
		{"1 s", "1s", "1s", false},
		{"just under 1 s", "999ms", "999ms", true},
	} {
		t.Run(l.desc, func(t *testing.T) {
			rcv := startOTLPReceiver(t, http.StatusOK)
			var logs bytes.Buffer
			r := runWith(t, rcv, opsConfigFile{Endpoint: rcv.url, Interval: l.interval})
			if _, err := runStopped(t, textLogger(&logs), r); err != nil {
				t.Fatalf("Run: %v", err)
			}
			want := `msg="ops metrics export on, over OTLP/HTTP" from=-ops-config interval=` + l.wantInterval
			if !strings.Contains(logs.String(), want) {
				t.Errorf("logs %q, want %q", logs.String(), want)
			}
			warning := `level=WARN msg="ops metrics interval is under 1 s, so this exports more than once a second" interval=` + l.wantInterval
			if strings.Contains(logs.String(), warning) != l.warn {
				t.Errorf("logs %q, want the warning %q: %t", logs.String(), warning, l.warn)
			}
		})
	}
}

// A last export the endpoint refuses, as it would with a wrong token, is
// logged as fixed text with the answer's HTTP status, from the exporter's own
// transport, in a line exportFailures finds, and doesn't fail the run: ops
// metrics tolerate loss. The error's own text isn't logged: it holds the
// endpoint's URL, and so this machine's address, and the endpoint's answer.
func TestRunLogsARefusedLastExportWithItsStatus(t *testing.T) {
	rcv := startTLSReceiver(t, http.StatusUnauthorized)
	var logs bytes.Buffer
	if _, err := runStopped(t, textLogger(&logs), tokenRun(t, rcv)); err != nil {
		t.Fatalf("Run with its last export refused: %v, want no error", err)
	}

	want := `level=WARN msg="ops metrics not flushed at stop" reason="the endpoint refused the export" status=401`
	requireFixedText(t, logs.String(), want, rcv.url)
	requireExportFailure(t, logs.String(), want)
}

// requireExportFailure fails the test unless exportFailures finds, in logs, a
// line holding want, the failure the service logged, so isExportFailure,
// with which the ops metrics' stack test reads the service's log, knows the
// failure lines the service really writes.
func requireExportFailure(t *testing.T, logs, want string) {
	t.Helper()
	failures := exportFailures(logs)
	if !slices.ContainsFunc(failures, func(line string) bool { return strings.Contains(line, want) }) {
		t.Errorf("exportFailures found %q, want a line holding %q", failures, want)
	}
}

// A last export that can't reach its endpoint, here a port nothing listens on,
// is logged as fixed text with a fixed reason and no status, never the
// error's text, which names the endpoint, and so this machine's address.
func TestRunLogsAnUnreachableLastExportAsFixedText(t *testing.T) {
	const endpoint = "http://127.0.0.1:1/v1/metrics"
	var logs bytes.Buffer
	r := opsRun{config: writeOpsConfig(t, plainConfig(endpoint))}
	if _, err := runStopped(t, textLogger(&logs), r); err != nil {
		t.Fatalf("Run with its last export unreachable: %v, want no error", err)
	}

	want := `level=WARN msg="ops metrics not flushed at stop" reason="couldn't reach the endpoint, or it didn't answer"`
	requireFixedText(t, logs.String(), want, endpoint)
	if strings.Contains(logs.String(), "status=") {
		t.Errorf("logs %q, want no status: no answer came", logs.String())
	}
}

// A last export to an https endpoint whose certificate the service can't
// trust is logged as fixed text with the certificate reason, never the
// error's text, which names the endpoint.
func TestRunLogsAnUntrustedCertificateAsFixedText(t *testing.T) {
	for _, c := range []struct {
		desc string
		// run returns the run that sends to rcv as the row needs.
		run func(t *testing.T, rcv otlpReceiver) (opsRun, string)
	}{
		{"an unknown authority", func(t *testing.T, rcv otlpReceiver) (opsRun, string) {
			r := tokenRun(t, rcv)
			// The system's roots, which don't trust httptest's certificate.
			r.roots = nil
			return r, rcv.url
		}},
		// httptest's certificate is for 127.0.0.1, ::1 and example.com only.
		{"a trusted certificate for other names", func(t *testing.T, rcv otlpReceiver) (opsRun, string) {
			endpoint := strings.Replace(rcv.url, loopback, "localhost", 1)
			return runWith(t, rcv, tokenConfig(t, endpoint)), endpoint
		}},
	} {
		t.Run(c.desc, func(t *testing.T) {
			rcv := startTLSReceiver(t, http.StatusOK)
			r, endpoint := c.run(t, rcv)
			var logs bytes.Buffer
			if _, err := runStopped(t, textLogger(&logs), r); err != nil {
				t.Fatalf("Run with an untrusted endpoint: %v, want no error", err)
			}
			want := `level=WARN msg="ops metrics not flushed at stop" reason="the endpoint's certificate isn't trusted"`
			requireFixedText(t, logs.String(), want, endpoint)
		})
	}
}

// A setting the SDK can't read as a number, here OTEL_GO_X_CARDINALITY_LIMIT,
// reaches the logs through the error handler as a settings error, without the
// value.
func TestRunLogsAnUnreadableCardinalityLimitAsASettingsError(t *testing.T) {
	clearResourceEnv(t)
	t.Setenv("OTEL_GO_X_CARDINALITY_LIMIT", "fake")
	rcv := startOTLPReceiver(t, http.StatusOK)
	var logs bytes.Buffer
	if _, err := runStopped(t, textLogger(&logs), plainRun(t, rcv)); err != nil {
		t.Fatalf("Run: %v", err)
	}

	want := `level=WARN msg="error from the OpenTelemetry SDK" reason="an OpenTelemetry setting isn't a valid number"`
	if !strings.Contains(logs.String(), want) || strings.Contains(logs.String(), "fake") {
		t.Errorf("logs %q, want %q, without the value", logs.String(), want)
	}
}

// requireFixedText fails the test unless logs hold want and none of what an
// export error's text, or the config, could carry: the endpoint url, this
// machine's address, the receiver's answer, or the token.
func requireFixedText(t *testing.T, logs, want, url string) {
	t.Helper()
	if !strings.Contains(logs, want) {
		t.Errorf("logs %q, want %q", logs, want)
	}
	if strings.Contains(logs, http.StatusText(http.StatusUnauthorized)) {
		t.Errorf("logs hold the receiver's answer:\n%s", logs)
	}
	requireNoSecrets(t, logs, url)
}

// portHandler is a slog handler that sends the port Run says it listens on to
// port, and passes every record on to next.
type portHandler struct {
	port chan<- int
	next slog.Handler
}

func (portHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h portHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == "ingest listening on the loopback interface" {
		r.Attrs(func(a slog.Attr) bool {
			if a.Key != "port" {
				return true
			}
			h.port <- int(a.Value.Int64())
			return false
		})
	}
	return h.next.Handle(ctx, r)
}

func (h portHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h portHandler) WithGroup(string) slog.Handler { return h }

// requireExported fails the test unless one of the exports received so far
// holds every one of want.
func requireExported(t *testing.T, received <-chan otlpRequest, want ...string) {
	t.Helper()
	var bodies []string
	for len(received) > 0 {
		bodies = append(bodies, (<-received).body)
	}
	if !slices.ContainsFunc(bodies, func(body string) bool { return holdsAll(body, want) }) {
		t.Errorf("none of %d exports holds all of %q", len(bodies), want)
	}
}

// awaitExport fails the test unless an export holding every one of want
// arrives within waitTimeout.
func awaitExport(t *testing.T, received <-chan otlpRequest, want ...string) {
	t.Helper()
	deadline := time.After(waitTimeout)
	for {
		select {
		case r := <-received:
			if holdsAll(r.body, want) {
				return
			}
		case <-deadline:
			t.Fatalf("no export holding all of %q came within %v", want, waitTimeout)
		}
	}
}

// holdsAll reports whether body holds every one of want.
func holdsAll(body string, want []string) bool {
	for _, s := range want {
		if !strings.Contains(body, s) {
			return false
		}
	}
	return true
}

// runServingABatch starts the command as startServing does, sends it one
// valid batch, as sendTestBatch does, and returns startServing's stop.
func runServingABatch(t *testing.T, logs io.Writer, r opsRun) (stop func() error) {
	t.Helper()
	local, stop := startServing(t, logs, r)
	sendTestBatch(t, local)
	return stop
}

// sendTestBatch sends the command listening at local, an address, one valid
// batch, failing the test unless it's answered with a 200. A second one is
// all duplicates, and answered with a 200 too.
func sendTestBatch(t *testing.T, local string) {
	t.Helper()
	batch := testBatch(testEvent("task_completed", 1))
	if status := sendBatch(t, http.MethodPost, "http://"+local+eventsRoute, local, batch); status != http.StatusOK {
		t.Errorf("POST batch to Run: status %d, want 200", status)
	}
}

// startServing starts the command on a free port with a sink in memory and
// r's ops metrics, logging as text to logs, and returns the address it listens
// on, and a function that stops it and returns its error. It fails the test
// with the command's error if it ends before it listens. Read logs only once
// stop has returned: the command's goroutines write to it until then.
func startServing(t *testing.T, logs io.Writer, r opsRun) (local string, stop func() error) {
	t.Helper()
	ports := make(chan int, 1)
	args := commandArgs(t, r)
	open := func(string) (SinkCloser, error) { return &closeCountingSink{}, nil }
	ctx, cancel := context.WithCancel(t.Context())
	logger := slog.New(portHandler{port: ports, next: slog.NewTextHandler(logs, nil)})
	// done is closed when run returns, after runErr is set, so it can be
	// waited on more than once.
	done := make(chan struct{})
	var runErr error
	go func() {
		defer close(done)
		runErr = run(ctx, args, logger, open, r.deps())
	}()
	// Registered after the caller's receiver and environment, so it runs
	// before their cleanups: run, and its periodic reader, has ended by then,
	// whichever way the test went.
	t.Cleanup(func() {
		cancel()
		within(t, done, "Run to return")
	})

	var port int
	select {
	case port = <-ports:
	case <-done:
		t.Fatalf("Run ended before it listened: %v", runErr)
	case <-time.After(waitTimeout):
		t.Fatal("timed out waiting for Run to listen")
	}
	return net.JoinHostPort(loopback, strconv.Itoa(port)), func() error {
		cancel()
		within(t, done, "Run to return")
		return runErr
	}
}

// A request the command serves reaches the OTLP endpoint: its last export,
// made as it stops, holds the metric's name, the request's route and the
// service's name. An export without the request's data point would lack the
// route.
func TestRunExportsTheDurationOfARequestItServed(t *testing.T) {
	clearResourceEnv(t)
	rcv := startOTLPReceiver(t, http.StatusOK)
	stop := runServingABatch(t, io.Discard, plainRun(t, rcv))
	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	// The command made its last export before it returned.
	requireExported(t, rcv.received, "http.server.request.duration", eventsRoute, opsServiceName)
}

// Before it has served any request, the command exports its process's memory
// and CPU time, so a dashboard shows them from its first export.
func TestRunExportsTheProcessMetricsBeforeAnyRequest(t *testing.T) {
	clearResourceEnv(t)
	// So process.cpu.time is sent: a process that has used no CPU time yet
	// reports none.
	useSomeCPUTime(t)
	rcv := startOTLPReceiver(t, http.StatusOK)
	if _, err := runStopped(t, discardLogger(), plainRun(t, rcv)); err != nil {
		t.Fatalf("Run: %v", err)
	}

	// The command made its last export before it returned.
	requireExported(t, rcv.received, opsServiceName, "process.memory.usage", "process.cpu.time", "cpu.mode", "user", "system")
}

// Before it has served any request, the command exports ingest.state, with a
// series for each state, under the service's name. Which state is at 1 is for
// the state metric's own tests to check.
func TestRunExportsTheServiceStateBeforeAnyRequest(t *testing.T) {
	clearResourceEnv(t)
	rcv := startOTLPReceiver(t, http.StatusOK)
	if _, err := runStopped(t, discardLogger(), plainRun(t, rcv)); err != nil {
		t.Fatalf("Run: %v", err)
	}

	// The command made its last export before it returned.
	requireExported(t, rcv.received, opsServiceName, "ingest.state", "starting", "ready", "degraded", "stopping", "failed", "aborted")
}

// Each export holds the interval in force, in seconds, fractions included: the
// config's, or the default.
func TestRunExportsItsExportInterval(t *testing.T) {
	for _, interval := range []string{"", "1500ms", lastExportOnly.String()} {
		want, err := opsInterval(interval)
		if err != nil {
			t.Fatalf("opsInterval(%q): %v", interval, err)
		}
		rcv := startOTLPReceiver(t, http.StatusOK)
		if _, err := runStopped(t, discardLogger(), runWith(t, rcv, opsConfigFile{Endpoint: rcv.url, Interval: interval})); err != nil {
			t.Fatalf("Run: %v", err)
		}
		if got := exportedInterval(t, within(t, rcv.received, "an export").body); got != want.Seconds() {
			t.Errorf("with the interval %q, the export says %v s, want %v", interval, got, want.Seconds())
		}
	}
}

// While the command serves, it exports every interval the config gives, here
// 100 ms, so a request's duration reaches the endpoint before it stops, not
// only in the last export.
func TestRunExportsPeriodicallyWhileServing(t *testing.T) {
	rcv := startOTLPReceiver(t, http.StatusOK)
	stop := runServingABatch(t, io.Discard, runWith(t, rcv, opsConfigFile{Endpoint: rcv.url, Interval: "100ms"}))

	awaitExport(t, rcv.received, "http.server.request.duration", eventsRoute)
	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
}

// A periodic export the endpoint refuses while the command serves reaches the
// service's logger, through the OpenTelemetry error handler the command
// installs, as fixed text with the answer's status, in a line exportFailures
// finds, never the error's text, which holds the endpoint's URL, and so this
// machine's address, and the endpoint's answer.
func TestRunLogsAPeriodicExportFailureWithItsStatus(t *testing.T) {
	rcv := startTLSReceiver(t, http.StatusUnauthorized)
	cfg := tokenConfig(t, rcv.url)
	cfg.Interval = "100ms"
	var logs bytes.Buffer
	stop := runServingABatch(t, &logs, runWith(t, rcv, cfg))

	// The reader makes and handles one export before it starts the next, so a
	// second request means the first's failure has reached the handler.
	within(t, rcv.received, "a first periodic export")
	within(t, rcv.received, "a second periodic export")
	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	want := `level=WARN msg="error from the OpenTelemetry SDK" reason="the endpoint refused the export" status=401`
	requireFixedText(t, logs.String(), want, rcv.url)
	requireExportFailure(t, logs.String(), want)
}

// A malformed OTEL_RESOURCE_ATTRIBUTES, here one with a trailing comma, doesn't
// stop the command: ops metrics tolerate loss, so the export keeps the
// resource opsResource built, with the entries it can read, the service name
// the environment gives and the SDK's attributes, and a warning names the
// variable. The SDK merges the environment's attributes into the resource
// itself, so only the SDK's attributes show opsResource's resource was kept.
func TestRunExportsDespiteAMalformedResourceAttribute(t *testing.T) {
	clearResourceEnv(t)
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "deployment.environment=test,")
	t.Setenv("OTEL_SERVICE_NAME", "ingest-resource-test")
	rcv := startOTLPReceiver(t, http.StatusOK)
	var logs bytes.Buffer
	opens, err := runStopped(t, textLogger(&logs), plainRun(t, rcv))
	if err != nil || opens != 1 {
		t.Fatalf("Run: %v, sink opened %d times; want no error, and once", err, opens)
	}

	requireExported(t, rcv.received, "ingest-resource-test", "deployment.environment", "telemetry.sdk.language")
	if !strings.Contains(logs.String(), `level=WARN msg="OTEL_RESOURCE_ATTRIBUTES`) {
		t.Errorf("logs %q, want a warning naming OTEL_RESOURCE_ATTRIBUTES", logs.String())
	}
	// The SDK reports the same entries while it builds the provider, so this
	// line shows the error handler was in place by then.
	if !strings.Contains(logs.String(), resourceErrorLine) {
		t.Errorf("logs %q, want %q", logs.String(), resourceErrorLine)
	}
}

// resourceErrorLine is the line the error handler logs for entries of
// OTEL_RESOURCE_ATTRIBUTES the SDK can't read.
const resourceErrorLine = `level=WARN msg="error from the OpenTelemetry SDK" reason="OTEL_RESOURCE_ATTRIBUTES has entries the SDK can't read"`

// A bad % escape in OTEL_RESOURCE_ATTRIBUTES, which the SDK reports through the
// error handler, is logged as a settings error, not as anything about the
// endpoint, and without the value.
func TestRunLogsABadResourceEscapeAsASettingsError(t *testing.T) {
	clearResourceEnv(t)
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "team=R%D")
	rcv := startOTLPReceiver(t, http.StatusOK)
	var logs bytes.Buffer
	if _, err := runStopped(t, textLogger(&logs), plainRun(t, rcv)); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if !strings.Contains(logs.String(), resourceErrorLine) {
		t.Errorf("logs %q, want %q", logs.String(), resourceErrorLine)
	}
	for _, s := range []string{"refused", "reach the endpoint", "R%D"} {
		if strings.Contains(logs.String(), s) {
			t.Errorf("logs hold %q:\n%s", s, logs.String())
		}
	}
}

// A last export the endpoint never answers is given up after opsFlushTimeout,
// so the command still returns soon after it stops, warning that the metrics
// weren't flushed, without the token. The endpoint speaks HTTP/2, which would
// otherwise keep the connection of the cut-off export open for 90 s more: it
// closes soon after the command returns.
func TestRunGivesUpTheLastExportAfterTheFlushTimeout(t *testing.T) {
	protocols := make(chan int, 1)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case protocols <- r.ProtoMajor:
		default:
		}
		// Holds the export unanswered until the exporter gives up on it, or
		// the test ends.
		<-r.Context().Done()
	}))
	closed := signalClosed(srv)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	r := opsRun{config: writeOpsConfig(t, tokenConfig(t, srv.URL+"/v1/metrics")), roots: roots, productionFlushTimeout: true}
	var logs bytes.Buffer

	start := time.Now()
	if _, err := runStopped(t, textLogger(&logs), r); err != nil {
		t.Fatalf("Run with its last export unanswered: %v, want no error", err)
	}
	if took, limit := time.Since(start), opsFlushTimeout+3*time.Second; took > limit {
		t.Errorf("Run took %v with its last export unanswered, want at most %v", took, limit)
	}
	if !strings.Contains(logs.String(), `level=WARN msg="ops metrics not flushed at stop" reason="timed out"`) {
		t.Errorf("logs %q, want the unanswered export warned of as timed out", logs.String())
	}
	requireNoSecrets(t, logs.String(), srv.URL)
	if got := within(t, protocols, "the export"); got != 2 {
		t.Errorf("the export came over HTTP/%d, want HTTP/2", got)
	}
	within(t, closed, "the cut-off export's connection to close")
}

// Stop's bound on the last export is the one opsDeps gives: one already past
// gives up before anything is sent, whatever the load.
func TestRunBoundsTheLastExportByTheFlushTimeoutItsGiven(t *testing.T) {
	rcv := startOTLPReceiver(t, http.StatusOK)
	var logs bytes.Buffer
	open := func(string) (SinkCloser, error) { return &closeCountingSink{}, nil }
	// Negative, so the deadline has passed as stop sets it; on Windows' coarse
	// clock, a 1 ns one hasn't yet.
	deps := opsDeps{flushTimeout: -time.Nanosecond}
	if err := run(signalledContext(t), commandArgs(t, plainRun(t, rcv)), textLogger(&logs), open, deps); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if !strings.Contains(logs.String(), `level=WARN msg="ops metrics not flushed at stop" reason="timed out"`) {
		t.Errorf("logs %q, want the last export warned of as timed out", logs.String())
	}
	// The first periodic export is lastExportOnly away.
	requireNothingSent(t, rcv)
}

// signalClosed sets srv, not yet started, to signal on the channel it returns
// when one of its connections closes.
func signalClosed(srv *httptest.Server) <-chan struct{} {
	closed := make(chan struct{}, 1)
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state != http.StateClosed {
			return
		}
		select {
		case closed <- struct{}{}:
		default:
		}
	}
	return closed
}

// timeoutError is a net.Error that timed out.
type timeoutError struct{}

func (timeoutError) Error() string   { return "fake timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return false }

// failureReason names an error's kind by its type alone, whatever its text
// says, and gives "" for a type it doesn't know.
func TestFailureReasonGoesByTypeAlone(t *testing.T) {
	const (
		timedOut      = "timed out"
		cancelled     = "cancelled, as when the service stops"
		unreached     = "couldn't reach the endpoint, or it didn't answer"
		untrusted     = "the endpoint's certificate isn't trusted"
		resourceAttrs = "OTEL_RESOURCE_ATTRIBUTES has entries the SDK can't read"
		notNumber     = "an OpenTelemetry setting isn't a valid number"
		processRead   = "couldn't read the process's memory or CPU time"
	)
	post := func(err error) error { return &url.Error{Op: "Post", URL: "http://otlp.example/v1/metrics", Err: err} }
	for _, r := range []struct {
		desc string
		err  error
		want string
	}{
		{"deadline exceeded, wrapped", fmt.Errorf("export: %w", context.DeadlineExceeded), timedOut},
		{"a request that timed out", post(timeoutError{}), timedOut},
		// url.Error's own Timeout looks only at its direct error.
		{"a request whose deadline passed, wrapped", post(fmt.Errorf("x: %w", context.DeadlineExceeded)), timedOut},
		{"cancelled, wrapped", fmt.Errorf("export: %w", context.Canceled), cancelled},
		{"a request cancelled", post(context.Canceled), cancelled},
		// The reader's own deadline ends a request with a plain error as its
		// cause, so it can't be told from a request with no answer.
		{"a request ended by the reader's deadline", post(errors.New("reader collect and export timeout")), unreached},
		{"a connection refused", post(&net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}), unreached},
		{"an unknown authority", post(&tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}}), untrusted},
		{"a verification failure of no x509 type", post(&tls.CertificateVerificationError{Err: errors.New("fake")}), untrusted},
		{"an expired certificate", x509.CertificateInvalidError{Reason: x509.Expired}, untrusted},
		{"a partial resource", fmt.Errorf("detect: %w", resource.ErrPartialResource), resourceAttrs},
		{"a bad escape in a resource attribute", url.EscapeError("%D"), resourceAttrs},
		{"a setting that isn't a number", &strconv.NumError{Func: "Atoi", Num: "fake", Err: strconv.ErrSyntax}, notNumber},
		// Named so, though the read's own error, here a timeout, says otherwise.
		{"a failed read of the process", fmt.Errorf("%w: %w", errProcessRead, context.DeadlineExceeded), processRead},
		{"an endpoint's answer", errors.New("failed to send metrics to http://otlp.example/v1/metrics: 401 Unauthorized"), ""},
	} {
		if got := failureReason(r.err); got != r.want {
			t.Errorf("failureReason(%s) = %q, want %q", r.desc, got, r.want)
		}
	}
}

// logReason matches the reason attribute of a line slog's text handler
// writes, and holds its value as written: quoted, as the handler quotes a
// value with a space, or not.
var logReason = regexp.MustCompile(`(?:^| )reason=("(?:[^"\\]|\\.)*"|[^ \n]*)`)

// exportFailures returns each line of logs, the ingest command's text log,
// that says an ops metrics export failed, as isExportFailure decides, without
// its newline.
func exportFailures(logs string) []string {
	var failures []string
	for line := range strings.Lines(logs) {
		if isExportFailure(line) {
			failures = append(failures, strings.TrimSuffix(line, "\n"))
		}
	}
	return failures
}

// logStatus matches the status attribute of a line slog's text handler
// writes, which failureAttrs adds after an answer of 300 or above.
var logStatus = regexp.MustCompile(`(?:^| )status=`)

// isExportFailure reports whether line, a line of the ingest command's text
// log, says an ops metrics export failed: it holds "ops metrics not flushed
// at stop", the last export's failure, or "error from the OpenTelemetry SDK"
// with a reason other than exactly the one failureReason gives a cancelled
// export, or with that reason and a status. At stop the SDK cancels a
// periodic export still in flight, then sends the last values at once, so
// that one alone is no failure; but a status on it is the last answer before
// the stop, a refusal, as statusTransport says, whichever export it came
// from. A refused export whose retry's own request the stop cuts short logs
// no status, so it passes as a plain cancel.
func isExportFailure(line string) bool {
	switch {
	case strings.Contains(line, "ops metrics not flushed at stop"):
		return true
	case strings.Contains(line, "error from the OpenTelemetry SDK"):
		return lineReason(line) != failureReason(context.Canceled) || logStatus.MatchString(line)
	}
	return false
}

// lineReason returns the reason attribute of line, a line slog's text handler
// wrote, unquoted, or "" if it has none or it can't be unquoted.
func lineReason(line string) string {
	m := logReason.FindStringSubmatch(line)
	if m == nil {
		return ""
	}
	if !strings.HasPrefix(m[1], `"`) {
		return m[1]
	}
	reason, err := strconv.Unquote(m[1])
	if err != nil {
		return ""
	}
	return reason
}

// exportFailures passes a log whose one SDK error is a periodic export
// cancelled at stop, and finds an SDK error with any other reason, an
// endpoint's refusal, a timeout, one whose reason only starts like a cancel's,
// one with none, and one whose reason is badly quoted, so it can't be read;
// a cancel after a refusal, which holds a status; and the last export not
// flushed, even when that's cancelled too.
func TestExportFailuresAcceptsOnlyAPeriodicExportCancelledAtStop(t *testing.T) {
	const (
		on               = `time=2026-11-28T10:00:00.000Z level=INFO msg="ops metrics export on, over OTLP/HTTP" from=-ops-config interval=1s build=non-production`
		sdkError         = `time=2026-11-28T10:00:01.000Z level=WARN msg="error from the OpenTelemetry SDK" `
		cancelled        = sdkError + `reason="cancelled, as when the service stops"`
		refused          = sdkError + `reason="the endpoint refused the export" status=400`
		timedOut         = sdkError + `reason="timed out"`
		startsLike       = sdkError + `reason="cancelled, as when the service stops, then refused"`
		noReason         = sdkError + `status=400`
		badlyQuoted      = sdkError + `reason="a\q"`
		refusedCancelled = cancelled + ` status=503`
		notFlushed       = `time=2026-11-28T10:00:01.001Z level=WARN msg="ops metrics not flushed at stop" reason="cancelled, as when the service stops"`
	)
	for _, r := range []struct {
		desc string
		logs []string
		want []string
	}{
		{"cancelled at stop", []string{on, cancelled}, nil},
		{"refused", []string{on, refused}, []string{refused}},
		{"timed out", []string{on, timedOut}, []string{timedOut}},
		{"a reason that only starts like a cancel's", []string{on, startsLike}, []string{startsLike}},
		{"no reason", []string{on, noReason}, []string{noReason}},
		{"a badly quoted reason", []string{on, badlyQuoted}, []string{badlyQuoted}},
		{"cancelled after a refusal", []string{on, refusedCancelled}, []string{refusedCancelled}},
		{"not flushed", []string{on, cancelled, notFlushed}, []string{notFlushed}},
	} {
		if got := exportFailures(strings.Join(r.logs, "\n") + "\n"); !slices.Equal(got, r.want) {
			t.Errorf("exportFailures(%s) = %q, want %q", r.desc, got, r.want)
		}
	}
}

// lineReason reads a reason written quoted or unquoted, gives "" for one
// quoted badly, which can't be unquoted, and for a line with none, and takes
// no attribute whose name only ends in reason for the reason.
func TestLineReasonReadsOnlyTheReasonAttribute(t *testing.T) {
	const msg = `level=WARN msg="error from the OpenTelemetry SDK" `
	for _, r := range []struct{ desc, line, want string }{
		{"quoted", msg + `reason="timed out"`, "timed out"},
		{"unquoted", msg + `reason=x`, "x"},
		{"badly quoted", msg + `reason="a\q"`, ""},
		{"another attribute ending in reason", msg + `xreason=y`, ""},
		{"none", msg + `status=400`, ""},
	} {
		if got := lineReason(r.line); got != r.want {
			t.Errorf("lineReason(%s) = %q, want %q", r.desc, got, r.want)
		}
	}
}

// startStrays starts the receivers a hostile environment points at, one over
// http and one over https.
func startStrays(t *testing.T) (stray, strayTLS otlpReceiver) {
	t.Helper()
	return startOTLPReceiver(t, http.StatusOK), startTLSReceiver(t, http.StatusOK)
}

// setHostileEnv points every OTLP routing variable, and the proxy variables, at
// the strays: the endpoint and headers at both levels, insecure on at both,
// the stray's certificate trusted, gRPC and gzip asked for, and stray as both
// proxies. It also sets every setting the exporter and the reader take from
// the environment to what the service mustn't use, as setUnwantedExportEnv
// does.
func setHostileEnv(t *testing.T, stray, strayTLS otlpReceiver) {
	t.Helper()
	setUnwantedExportEnv(t)
	cert := writeFile(t, "stray.pem", string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: strayTLS.cert.Raw})))
	for name, value := range map[string]string{
		"OTEL_EXPORTER_OTLP_ENDPOINT":         strayTLS.base,
		"OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": stray.url,
		"OTEL_EXPORTER_OTLP_HEADERS":          "Authorization=Basic%20stray-fake-key",
		"OTEL_EXPORTER_OTLP_METRICS_HEADERS":  "Authorization=Basic%20stray-fake-key",
		"OTEL_EXPORTER_OTLP_INSECURE":         "true",
		"OTEL_EXPORTER_OTLP_METRICS_INSECURE": "true",
		"OTEL_EXPORTER_OTLP_CERTIFICATE":      cert,
		"OTEL_EXPORTER_OTLP_PROTOCOL":         "grpc",
		"OTEL_EXPORTER_OTLP_COMPRESSION":      "gzip",
		"HTTPS_PROXY":                         stray.base,
		"HTTP_PROXY":                          stray.base,
	} {
		t.Setenv(name, value)
	}
}

// setUnwantedExportEnv sets, for the test, the export settings the SDK reads
// from the environment besides routing to values the service mustn't use:
// delta temporality, which the dashboard's queries can't read; exponential
// histograms, which only the config's histograms key may choose; and a 1 ms
// export interval and timeout.
func setUnwantedExportEnv(t *testing.T) {
	t.Helper()
	for name, value := range map[string]string{
		"OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE":        "delta",
		"OTEL_EXPORTER_OTLP_METRICS_DEFAULT_HISTOGRAM_AGGREGATION": "base2_exponential_bucket_histogram",
		"OTEL_METRIC_EXPORT_TIMEOUT":                               "1",
		"OTEL_METRIC_EXPORT_INTERVAL":                              "1",
	} {
		t.Setenv(name, value)
	}
}

// The exporter keeps the SDK's default temporality and aggregation, cumulative
// explicit-bucket histograms, whatever the environment asks for, so the
// histograms' format is the one histogramViews gives them, as
// TestTheExportCarriesTheHistogramsInTheConfiguredFormat shows.
func TestExporterOptionsKeepCumulativeExplicitBucketHistograms(t *testing.T) {
	setUnwantedExportEnv(t)
	cfg := opsConfig{endpoint: "https://otlp.example/v1/metrics", headers: map[string]string{}, interval: defaultExportInterval}
	exporter, err := otlpmetrichttp.New(t.Context(), exporterOptions(cfg, newOpsClient(newStatusTransport(nil)))...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		if err := exporter.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("shut the exporter down: %v", err)
		}
	})

	if got := exporter.Temporality(sdkmetric.InstrumentKindHistogram); got != metricdata.CumulativeTemporality {
		t.Errorf("histogram temporality %v, want %v", got, metricdata.CumulativeTemporality)
	}
	got := exporter.Aggregation(sdkmetric.InstrumentKindHistogram)
	if _, ok := got.(sdkmetric.AggregationExplicitBucketHistogram); !ok {
		t.Errorf("histogram aggregation %T, want explicit buckets", got)
	}
}

// With the environment asking for exponential histograms, the service's own
// meter provider exports both histograms in the format the config's
// histograms key gives, and in no other: exponential with the key left out,
// and with explicit, explicit buckets with the semantic conventions' bounds,
// 14 for requests and nine for database writes.
func TestTheExportCarriesTheHistogramsInTheConfiguredFormat(t *testing.T) {
	forEachHistogramsSetting(t, func(t *testing.T, s histogramsSetting) {
		clearResourceEnv(t)
		setUnwantedExportEnv(t)
		body := exportARequestAndAWrite(t, s.value)
		for _, h := range []struct {
			name   string
			bounds []float64
		}{
			{"http.server.request.duration", requestBounds()},
			{"db.client.operation.duration", writeBounds()},
		} {
			requireExportedFormat(t, h.name, exportedHistogramOf(t, body, h.name), s.format, h.bounds)
		}
	})
}

// exportARequestAndAWrite records a request and a Postgres sink's write
// through the meter provider newOTLPMeterProvider makes for a config whose
// histograms key is histograms, left out when "", and returns the export it
// makes as it shuts down.
func exportARequestAndAWrite(t *testing.T, histograms string) string {
	t.Helper()
	rcv := startOTLPReceiver(t, http.StatusOK)
	file := plainConfig(rcv.url)
	file.Histograms = histograms
	b, err := json.Marshal(file)
	if err != nil {
		t.Fatalf("encode the ops config: %v", err)
	}
	cfg, err := parseOpsConfig(b)
	if err != nil {
		t.Fatalf("parseOpsConfig: %v", err)
	}
	export, err := newOTLPMeterProvider(t.Context(), discardLogger(), cfg, newStatusTransport(nil))
	if err != nil {
		t.Fatalf("newOTLPMeterProvider: %v", err)
	}
	instruments, err := newOpsInstruments(export, time.Now, cfg.interval)
	if err != nil {
		t.Fatalf("newOpsInstruments: %v", err)
	}
	recordRequestTaking(instruments.requests, 0.02)
	if err := writeThrough(t, postgresNamed(&memorySink{}), instruments.writes); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := export.Shutdown(t.Context()); err != nil {
		t.Fatalf("shut the provider down: %v", err)
	}
	return within(t, rcv.received, "the export").body
}

// requireExportedFormat fails the test unless h, what an export says of the
// histogram called name, is in format, and only that one: exponential data
// points alone, or explicit ones alone, each with bounds.
func requireExportedFormat(t *testing.T, name string, h exportedHistogram, format histogramFormat, bounds []float64) {
	t.Helper()
	if format == exponentialHistograms {
		if h.exponentialPoints == 0 || len(h.explicitBounds) != 0 {
			t.Errorf("%s exported with %d exponential and %d explicit data points, want exponential ones alone", name, h.exponentialPoints, len(h.explicitBounds))
		}
		return
	}
	if h.exponentialPoints != 0 || len(h.explicitBounds) == 0 {
		t.Errorf("%s exported with %d exponential and %d explicit data points, want explicit ones alone", name, h.exponentialPoints, len(h.explicitBounds))
	}
	for _, got := range h.explicitBounds {
		if !slices.Equal(got, bounds) {
			t.Errorf("%s exported with the bounds %v, want the semantic conventions' %v", name, got, bounds)
		}
	}
}

// The reader keeps its own export timeout, whatever OTEL_METRIC_EXPORT_TIMEOUT
// says: with 1 ms there, exports to an endpoint that answers in about 50 ms
// still succeed.
func TestRunKeepsItsExportTimeout(t *testing.T) {
	clearResourceEnv(t)
	t.Setenv("OTEL_METRIC_EXPORT_TIMEOUT", "1")
	h, received := recordRequests(t, http.StatusOK)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(50 * time.Millisecond)
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	r := opsRun{config: writeOpsConfig(t, opsConfigFile{Endpoint: srv.URL + "/v1/metrics", Interval: "100ms"})}
	var logs bytes.Buffer
	stop := runServingABatch(t, &logs, r)

	// The reader makes and handles one export before it starts the next, so a
	// second request means the first has been answered and handled.
	within(t, received, "a first periodic export")
	within(t, received, "a second periodic export")
	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	for _, s := range []string{"timed out", "reach the endpoint", "not flushed"} {
		if strings.Contains(logs.String(), s) {
			t.Errorf("logs hold %q, want every export to succeed:\n%s", s, logs.String())
		}
	}
}

// Once the command has stopped, the exporter's connection is closed: its
// client keeps none open between requests, and the command closes any left
// at stop, since the SDK leaves a client it was given open.
func TestRunClosesTheExportersConnectionAtStop(t *testing.T) {
	h, received := recordRequests(t, http.StatusOK)
	srv := httptest.NewUnstartedServer(h)
	closed := signalClosed(srv)
	srv.Start()
	t.Cleanup(srv.Close)
	r := opsRun{config: writeOpsConfig(t, plainConfig(srv.URL+"/v1/metrics"))}
	if _, err := runStopped(t, discardLogger(), r); err != nil {
		t.Fatalf("Run: %v", err)
	}

	within(t, received, "the last export")
	within(t, closed, "the exporter's connection to close")
}

// failureAttrs gives the reason of an error of a type failureReason knows,
// whatever the status, and the endpoint's refusal for an error of no known
// type after an answer of 300 or above; and after such an answer, whatever
// the reason, the status, so a stop that cancels the retry of a refused
// export in the wait before the retry still shows the refusal. Below 300 it
// gives no status.
func TestFailureAttrsGivesTheStatusAfterARefusal(t *testing.T) {
	const unknown, refused = "of a kind the service doesn't recognize", "the endpoint refused the export"
	plain := errors.New("x")
	for _, a := range []struct {
		desc   string
		err    error
		status int64
		want   []any
	}{
		{"a timeout after a 503", fmt.Errorf("export: %w", context.DeadlineExceeded), 503, []any{"reason", "timed out", "status", int64(503)}},
		{"an unreached endpoint after a 401", &url.Error{Op: "Post", URL: "http://otlp.example", Err: errors.New("fake")}, 401, []any{"reason", "couldn't reach the endpoint, or it didn't answer", "status", int64(401)}},
		{"a cancel after a 503", fmt.Errorf("export: %w", context.Canceled), 503, []any{"reason", "cancelled, as when the service stops", "status", int64(503)}},
		{"a cancel after a 200", fmt.Errorf("export: %w", context.Canceled), 200, []any{"reason", "cancelled, as when the service stops"}},
		{"a timeout with no answer", fmt.Errorf("export: %w", context.DeadlineExceeded), 0, []any{"reason", "timed out"}},
		{"no answer", plain, 0, []any{"reason", unknown}},
		{"a 200", plain, 200, []any{"reason", unknown}},
		{"a 299", plain, 299, []any{"reason", unknown}},
		{"a 300", plain, 300, []any{"reason", refused, "status", int64(300)}},
		{"a 401", plain, 401, []any{"reason", refused, "status", int64(401)}},
		{"a 503", plain, 503, []any{"reason", refused, "status", int64(503)}},
	} {
		if got := failureAttrs(a.err, a.status); !slices.Equal(got, a.want) {
			t.Errorf("failureAttrs(%s) = %v, want %v", a.desc, got, a.want)
		}
	}
}

// The SDK still parses the OTLP headers variables, and logs a malformed pair,
// credential and all, through its own logger, stderr by default. The command
// gives it one that logs only the SDK's own fixed message, at the Error level,
// to the service's logger, so neither the pair nor its credential reaches any
// log. Here one variable has a pair with no "=" and the other an invalid %
// escape.
func TestRunKeepsMalformedOTLPHeadersOutOfTheLogs(t *testing.T) {
	const noEquals, badEscape = "Authorization: Basic ZmFrZQ", "Authorization=Basic%2Gfake"
	clearResourceEnv(t)
	t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", noEquals)
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_HEADERS", badEscape)
	rcv := startOTLPReceiver(t, http.StatusOK)
	var logs bytes.Buffer
	if _, err := runStopped(t, textLogger(&logs), plainRun(t, rcv)); err != nil {
		t.Fatalf("Run: %v", err)
	}

	for _, message := range []string{"parse headers", "escape header value"} {
		want := `level=WARN msg="error logged by the OpenTelemetry SDK" sdk_message="` + message + `"`
		if !strings.Contains(logs.String(), want) {
			t.Errorf("logs %q, want %q", logs.String(), want)
		}
	}
	for _, s := range []string{"ZmFrZQ", "%2G", "Authorization"} {
		if strings.Contains(logs.String(), s) {
			t.Errorf("logs hold %q:\n%s", s, logs.String())
		}
	}
}

// With a token to send, the command warns of SSL_CERT_FILE or SSL_CERT_DIR,
// either of which can change the certificates the export trusts, naming the
// variable but not its value. Without a token it doesn't.
func TestRunWarnsOfCertificateVariablesWithAToken(t *testing.T) {
	const fakeValue = "fake-certificate-variable-value"
	for _, name := range []string{"SSL_CERT_FILE", "SSL_CERT_DIR"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, fakeValue)
			secure := startTLSReceiver(t, http.StatusOK)
			var withToken, withoutToken bytes.Buffer
			if _, err := runStopped(t, textLogger(&withToken), tokenRun(t, secure)); err != nil {
				t.Fatalf("Run with a token: %v", err)
			}
			if _, err := runStopped(t, textLogger(&withoutToken), plainRun(t, secure)); err != nil {
				t.Fatalf("Run without a token: %v", err)
			}

			want := `level=WARN msg="` + certVariableWarning + `" variable=` + name
			if !strings.Contains(withToken.String(), want) || strings.Contains(withToken.String(), fakeValue) {
				t.Errorf("logs with a token %q, want %q, without the value", withToken.String(), want)
			}
			if strings.Contains(withoutToken.String(), certVariableWarning) {
				t.Errorf("logs without a token %q, want no warning", withoutToken.String())
			}
		})
	}
}

// SSL_CERT_FILE and SSL_CERT_DIR set but empty count as unset, as crypto/x509
// reads them, so even with a token there's no warning.
func TestRunDoesntWarnOfEmptyCertificateVariables(t *testing.T) {
	t.Setenv("SSL_CERT_FILE", "")
	t.Setenv("SSL_CERT_DIR", "")
	secure := startTLSReceiver(t, http.StatusOK)
	var logs bytes.Buffer
	if _, err := runStopped(t, textLogger(&logs), tokenRun(t, secure)); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if strings.Contains(logs.String(), certVariableWarning) {
		t.Errorf("logs %q, want no warning", logs.String())
	}
}

// The SDK's logger logs one line for an Error-level message: the message,
// and neither the values nor the name given to the logger before it.
func TestSDKLogSinkLogsOnlyTheMessage(t *testing.T) {
	var logs bytes.Buffer
	logr.New(sdkLogSink{logger: textLogger(&logs)}).WithValues("k", "secret-value").WithName("named-logger").Error(errors.New("x"), "m")

	lines := strings.Split(strings.TrimSuffix(logs.String(), "\n"), "\n")
	if len(lines) != 1 || !strings.Contains(lines[0], `sdk_message=m`) {
		t.Errorf("logs %q, want one line with sdk_message=m", logs.String())
	}
	for _, s := range []string{"secret-value", "named-logger"} {
		if strings.Contains(logs.String(), s) {
			t.Errorf("logs hold %q:\n%s", s, logs.String())
		}
	}
}

// The OTLP variables in the environment, however they're set, change nothing:
// the exporter takes every setting from the command's own config, as options
// the SDK applies after the environment. The configured endpoint gets the
// export at its own path with its own header, or none, uncompressed, and the
// strays get nothing.
func TestRunIgnoresTheOTLPEnvironment(t *testing.T) {
	for _, c := range []struct {
		desc string
		// start starts the configured receiver, and returns it with the run that
		// sends to it.
		start             func(t *testing.T) (otlpReceiver, opsRun)
		wantAuthorization string
	}{
		{"https with a token", func(t *testing.T) (otlpReceiver, opsRun) {
			rcv := startTLSReceiver(t, http.StatusOK)
			return rcv, tokenRun(t, rcv)
		}, fakeAuthorization()},
		{"http to a local collector, with no token", func(t *testing.T) (otlpReceiver, opsRun) {
			rcv := startOTLPReceiver(t, http.StatusOK)
			return rcv, plainRun(t, rcv)
		}, ""},
	} {
		t.Run(c.desc, func(t *testing.T) {
			stray, strayTLS := startStrays(t)
			setHostileEnv(t, stray, strayTLS)
			rcv, r := c.start(t)
			if opens, err := runStopped(t, discardLogger(), r); err != nil || opens != 1 {
				t.Fatalf("Run: %v, sink opened %d times; want no error, and once", err, opens)
			}
			// Run has returned, so any export it sent has been taken.
			requireNothingSent(t, stray, strayTLS)
			want := otlpRequest{method: http.MethodPost, path: "/otlp/v1/metrics", contentType: "application/x-protobuf", authorization: c.wantAuthorization}
			got := within(t, rcv.received, "the export")
			got.body = ""
			if got != want {
				t.Errorf("export request %+v, want %+v", got, want)
			}
		})
	}
}

// Without -ops-config, export is off, whatever the environment's OTLP
// variables say.
func TestRunWithoutAnOpsConfigExportsNothing(t *testing.T) {
	stray, strayTLS := startStrays(t)
	setHostileEnv(t, stray, strayTLS)
	var logs bytes.Buffer
	if opens, err := runStopped(t, textLogger(&logs), opsRun{}); err != nil || opens != 1 {
		t.Fatalf("Run: %v, sink opened %d times; want no error, and once", err, opens)
	}
	requireNothingSent(t, stray, strayTLS)
	if !strings.Contains(logs.String(), `msg="ops metrics export off: no -ops-config given"`) {
		t.Errorf("logs %q, want export logged as off", logs.String())
	}
}

// runRefused runs the command with a live context, bounded by waitTimeout, and
// r's ops metrics, logging to logger, and returns its error, failing the test
// unless it refused: an error, no sink opened, and no request taken by any of
// receivers. The context must be live: a refusal made once the exporter
// exists would still send a last export, headers and all, on the command's
// way out, and a context cancelled before it starts would cut that short and
// hide it.
func runRefused(t *testing.T, logger *slog.Logger, r opsRun, receivers ...otlpReceiver) error {
	t.Helper()
	opens := 0
	open := func(string) (SinkCloser, error) {
		opens++
		return &closeCountingSink{}, nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), waitTimeout)
	defer cancel()
	err := run(ctx, commandArgs(t, r), logger, open, r.deps())
	if err == nil {
		t.Error("Run = nil, want it refused")
	}
	if opens != 0 {
		t.Errorf("sink opened %d times, want never", opens)
	}
	requireNothingSent(t, receivers...)
	return err
}

// requireNamesNoValue fails the test unless err, a refusal, holds every one of
// want and none of values.
func requireNamesNoValue(t *testing.T, err error, want, values []string) {
	t.Helper()
	if err == nil {
		// runRefused has failed the test already.
		return
	}
	msg := err.Error()
	if !holdsAll(msg, want) {
		t.Errorf("Run = %v, want an error containing all of %q", err, want)
	}
	if slices.ContainsFunc(values, func(v string) bool { return strings.Contains(msg, v) }) {
		t.Errorf("Run = %v, which quotes a value set", err)
	}
}

// refusalRow is a config the command must refuse, and what its error must say
// besides -ops-config.
type refusalRow struct {
	desc, want string
	// config writes the row's config, given a receiver over https and one over
	// http it could send to, and returns its path and the settings it wrote,
	// whose values the error mustn't quote.
	config func(t *testing.T, secure, plain otlpReceiver) (string, opsConfigFile)
}

// rowConfig writes cfg as a row's config file, and returns its path and cfg.
func rowConfig(t *testing.T, cfg opsConfigFile) (string, opsConfigFile) {
	return writeOpsConfig(t, cfg), cfg
}

// runRefusalRows runs the command with each row's config, with the environment
// pointing every OTLP variable elsewhere, and fails the test unless it
// refuses to start before the sink opens, sends nothing anywhere, and returns
// an error that holds the row's want and quotes none of what the row wrote.
func runRefusalRows(t *testing.T, rows []refusalRow) {
	t.Helper()
	for _, c := range rows {
		t.Run(c.desc, func(t *testing.T) {
			stray, strayTLS := startStrays(t)
			setHostileEnv(t, stray, strayTLS)
			secure, plain := startTLSReceiver(t, http.StatusOK), startOTLPReceiver(t, http.StatusOK)
			path, written := c.config(t, secure, plain)
			err := runRefused(t, discardLogger(), opsRun{config: path, roots: secure.roots}, stray, strayTLS, secure, plain)
			requireNamesNoValue(t, err, []string{"-ops-config", c.want}, quotable(written, secure, plain))
		})
	}
}

// quotable returns what a refusal mustn't quote: the endpoint, instance ID,
// token file and histograms written, the token, and the receivers' URLs. The
// interval is left out: an error's own example, 60s, could match it.
func quotable(written opsConfigFile, receivers ...otlpReceiver) []string {
	values := []string{fakeToken}
	for _, v := range []string{written.Endpoint, written.InstanceID, written.TokenFile, written.Histograms} {
		if v != "" {
			values = append(values, v)
		}
	}
	for _, r := range receivers {
		values = append(values, r.url)
	}
	return values
}

// A config the service can't use safely refuses to start, before the sink
// opens, and sends nothing anywhere, even with the environment pointing every
// OTLP variable elsewhere. The error names the config's key, never its value
// or the token. An endpoint the SDK can't parse matters most: it would keep
// the environment's endpoint, or its default, and send the header there.
func TestRunRefusesAnUnusableOpsConfigBeforeListening(t *testing.T) {
	runRefusalRows(t, []refusalRow{
		{"an invalid URL", "endpoint isn't a URL", func(t *testing.T, secure, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, tokenConfig(t, `"`+secure.url+`"`))
		}},
		{"a space in the host", "endpoint isn't a URL", func(t *testing.T, _, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, tokenConfig(t, "https://otlp example/v1/metrics"))
		}},
		{"no scheme", "endpoint needs a URL starting https:// or http://", func(t *testing.T, _, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, tokenConfig(t, "otlp.example/v1/metrics"))
		}},
		{"no endpoint", "endpoint needs a URL starting https:// or http://", func(t *testing.T, _, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, opsConfigFile{})
		}},
		{"no host", "endpoint names no host", func(t *testing.T, _, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, tokenConfig(t, "https:///v1/metrics"))
		}},
		{"a port but no host", "endpoint names no host", func(t *testing.T, _, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, opsConfigFile{Endpoint: "http://:4318/v1/metrics"})
		}},
		// Credentials in the config, which isn't kept as a secret is, that the
		// exporter would drop.
		{"a user in the URL", "endpoint mustn't hold a user", func(t *testing.T, _, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, tokenConfig(t, "https://"+fakeInstanceID+":"+fakeToken+"@otlp.example/v1/metrics"))
		}},
		// The exporter would drop a query or a fragment, so the endpoint
		// wouldn't be the one written.
		{"a query", "endpoint mustn't have a query or a fragment", func(t *testing.T, secure, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, tokenConfig(t, secure.url+"?tenant=fake"))
		}},
		{"an empty query", "endpoint mustn't have a query or a fragment", func(t *testing.T, secure, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, tokenConfig(t, secure.url+"?"))
		}},
		{"a fragment", "endpoint mustn't have a query or a fragment", func(t *testing.T, secure, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, tokenConfig(t, secure.url+"#fake"))
		}},
		{"an empty fragment", "endpoint mustn't have a query or a fragment", func(t *testing.T, secure, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, tokenConfig(t, secure.url+"#"))
		}},
		// The exporter sends to the URL as given, adding no path.
		{"a URL not ending in /v1/metrics", "endpoint must end in /v1/metrics", func(t *testing.T, secure, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, tokenConfig(t, strings.TrimSuffix(secure.url, "/v1/metrics")))
		}},
		{"http to a host that isn't loopback", "endpoint may use http only to a loopback address", func(t *testing.T, _, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, opsConfigFile{Endpoint: "http://otlp.example/v1/metrics"})
		}},
		// A name could resolve anywhere, so only an address counts.
		{"http to localhost by name", "endpoint may use http only to a loopback address", func(t *testing.T, _, plain otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, opsConfigFile{Endpoint: strings.Replace(plain.url, loopback, "localhost", 1)})
		}},
		{"a token with http", "token_file needs an https endpoint", func(t *testing.T, _, plain otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, tokenConfig(t, plain.url))
		}},
		{"an empty token file", "token_file is empty", func(t *testing.T, secure, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, withTokenFile(t, secure, writeFile(t, "empty.token", " \n")))
		}},
		{"a missing token file", "read token_file", func(t *testing.T, secure, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, withTokenFile(t, secure, filepath.Join(t.TempDir(), "missing.token")))
		}},
		{"a relative token file", "token_file must be an absolute path", func(t *testing.T, secure, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, withTokenFile(t, secure, "metrics-write.token"))
		}},
		// UTF-16, as an editor or PowerShell may save it, with its byte order
		// mark.
		{"a UTF-16 token file", "token_file holds characters a token can't; save it as plain text", func(t *testing.T, secure, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, withTokenFile(t, secure, writeFile(t, "utf16.token", "\xff\xfe"+utf16LE(fakeToken))))
		}},
		{"a token with an inner space", "token_file holds characters a token can't; save it as plain text", func(t *testing.T, secure, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, withTokenFile(t, secure, writeFile(t, "spaced.token", "test-only not-a-token")))
		}},
		{"a token file but no instance ID", "instance_id must be the stack's numeric instance ID", func(t *testing.T, secure, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, withInstanceID(t, secure, ""))
		}},
		{"an instance ID of letters", "instance_id must be the stack's numeric instance ID", func(t *testing.T, secure, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, withInstanceID(t, secure, "my-stack"))
		}},
		{"an instance ID with a space", "instance_id must be the stack's numeric instance ID", func(t *testing.T, secure, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, withInstanceID(t, secure, "000 000"))
		}},
		// The example config's own, left in a copy.
		{"the placeholder instance ID", "instance_id must be the stack's numeric instance ID", func(t *testing.T, secure, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, withInstanceID(t, secure, "INSTANCE_ID"))
		}},
		{"an instance ID but no token file", "instance_id and token_file go together", func(t *testing.T, secure, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, opsConfigFile{Endpoint: secure.url, InstanceID: fakeInstanceID})
		}},
		{"an interval of 0", "interval must be above 0", func(t *testing.T, _, plain otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, opsConfigFile{Endpoint: plain.url, Interval: "0s"})
		}},
		{"a negative interval", "interval must be above 0", func(t *testing.T, _, plain otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, opsConfigFile{Endpoint: plain.url, Interval: "-1s"})
		}},
		// 60 meant as seconds.
		{"an interval with no unit", "interval isn't a duration", func(t *testing.T, _, plain otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, opsConfigFile{Endpoint: plain.url, Interval: "60"})
		}},
		// Neither value is part of the error's own text, so its check that the
		// value isn't quoted can't pass by chance.
		{"a misspelt histograms value", `histograms must be "exponential", the default, or "explicit"`, func(t *testing.T, _, plain otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, opsConfigFile{Endpoint: plain.url, Histograms: "exponentail"})
		}},
		{"a histograms value in capitals", `histograms must be "exponential", the default, or "explicit"`, func(t *testing.T, _, plain otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, opsConfigFile{Endpoint: plain.url, Histograms: "Explicit"})
		}},
		{"an unknown key", "unknown field", func(t *testing.T, _, plain otlpReceiver) (string, opsConfigFile) {
			return writeFile(t, "ops-metrics.json", `{"endpoint": "`+plain.url+`", "endpoints": "x"}`), opsConfigFile{Endpoint: plain.url}
		}},
		{"two JSON values", "more than one JSON value", func(t *testing.T, _, plain otlpReceiver) (string, opsConfigFile) {
			return writeFile(t, "ops-metrics.json", `{"endpoint": "`+plain.url+`"} {}`), opsConfigFile{Endpoint: plain.url}
		}},
		{"a missing config file", "read -ops-config", func(t *testing.T, _, _ otlpReceiver) (string, opsConfigFile) {
			return filepath.Join(t.TempDir(), "missing.json"), opsConfigFile{}
		}},
	})
}

// The command reads its config and token only from regular files of at most
// 64 KiB, so a name that's a directory, a device or a socket, or a file far
// too long for either, refuses to start, rather than waiting on what never
// ends or reading what isn't a config. The socket rows show the check made
// before opening: opening a socket file fails, with another error, on Linux
// and Windows alike. A FIFO or named pipe, which needs code of its own to make
// on each system, isn't among the rows.
func TestRunRefusesASettingsFileThatIsntSmallAndRegular(t *testing.T) {
	// One byte over the limit; blanks are valid JSON, so only the size can
	// refuse it.
	oversized := func(t *testing.T, endpoint string) string {
		cfg := `{"endpoint": "` + endpoint + `"}`
		return writeFile(t, "ops-metrics.json", cfg+strings.Repeat(" ", maxSettingsFileSize+1-len(cfg)))
	}
	runRefusalRows(t, []refusalRow{
		{"a config that's a directory", "read -ops-config: not a regular file", func(t *testing.T, _, _ otlpReceiver) (string, opsConfigFile) {
			return t.TempDir(), opsConfigFile{}
		}},
		{"a config that's a device", "read -ops-config: not a regular file", func(*testing.T, otlpReceiver, otlpReceiver) (string, opsConfigFile) {
			return os.DevNull, opsConfigFile{}
		}},
		{"a config over 64 KiB", "read -ops-config: larger than 64 KiB", func(t *testing.T, _, plain otlpReceiver) (string, opsConfigFile) {
			return oversized(t, plain.url), opsConfigFile{Endpoint: plain.url}
		}},
		{"a token file that's a directory", "read token_file: not a regular file", func(t *testing.T, secure, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, withTokenFile(t, secure, t.TempDir()))
		}},
		{"a token file that's a device", "read token_file: not a regular file", func(t *testing.T, secure, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, withTokenFile(t, secure, absoluteDevNull()))
		}},
		{"a token file over 64 KiB", "read token_file: larger than 64 KiB", func(t *testing.T, secure, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, withTokenFile(t, secure, writeFile(t, "long.token", strings.Repeat("a", maxSettingsFileSize+1))))
		}},
		{"a config that's a socket", "read -ops-config: not a regular file", func(t *testing.T, _, _ otlpReceiver) (string, opsConfigFile) {
			return socketFile(t), opsConfigFile{}
		}},
		{"a token file that's a socket", "read token_file: not a regular file", func(t *testing.T, secure, _ otlpReceiver) (string, opsConfigFile) {
			return rowConfig(t, withTokenFile(t, secure, socketFile(t)))
		}},
	})
}

// socketFile returns the path of a Unix-domain socket file listening until the
// test ends, which is no regular file on any system. Its folder is a short
// one of its own, since a socket's path may hold only about 108 bytes.
func socketFile(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "ops")
	if err != nil {
		t.Fatalf("make a folder for the socket: %v", err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Errorf("remove the socket's folder: %v", err)
		}
	})
	path := filepath.Join(dir, "s")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("listen on a socket file: %v", err)
	}
	t.Cleanup(func() {
		if err := ln.Close(); err != nil {
			t.Errorf("close the socket: %v", err)
		}
	})
	return path
}

// withTokenFile returns the config that sends to rcv with fakeInstanceID and
// the token file at path.
func withTokenFile(t *testing.T, rcv otlpReceiver, path string) opsConfigFile {
	cfg := tokenConfig(t, rcv.url)
	cfg.TokenFile = path
	return cfg
}

// withInstanceID returns the config that sends to rcv with the fake token and
// instanceID.
func withInstanceID(t *testing.T, rcv otlpReceiver, instanceID string) opsConfigFile {
	cfg := tokenConfig(t, rcv.url)
	cfg.InstanceID = instanceID
	return cfg
}

// absoluteDevNull returns an absolute name of the null device, which reads as
// empty, unlike the console, so a mutant that reads it can't hang.
func absoluteDevNull() string {
	if runtime.GOOS == "windows" {
		return `\\.\NUL`
	}
	return os.DevNull
}

// utf16LE returns s, ASCII, as UTF-16 little-endian bytes.
func utf16LE(s string) string {
	b := make([]byte, 0, 2*len(s))
	for i := range len(s) {
		b = append(b, s[i], 0)
	}
	return string(b)
}

// The exporter's transport uses no proxy, whatever HTTPS_PROXY says, and TLS
// 1.2 or later with the roots it's given. ProxyFromEnvironment never proxies a
// loopback host, so the end-to-end tests, all on loopback, can't show this.
func TestStatusTransportUsesNoProxyAndTheRootsGiven(t *testing.T) {
	roots := x509.NewCertPool()
	transport := newStatusTransport(roots).next
	if transport.Proxy != nil {
		t.Error("transport has a proxy function, want none")
	}
	if tlsConfig := transport.TLSClientConfig; tlsConfig.MinVersion != tls.VersionTLS12 || tlsConfig.RootCAs != roots {
		t.Errorf("transport's TLS: min version %#x, roots %p; want %#x and %p", tlsConfig.MinVersion, tlsConfig.RootCAs, tls.VersionTLS12, roots)
	}
	// The dialer's own timeout can't be read back from its DialContext.
	if transport.DialContext == nil || transport.TLSHandshakeTimeout != opsRequestTimeout {
		t.Errorf("transport's dialer set: %t, handshake timeout %v; want a dialer of its own and %v", transport.DialContext != nil, transport.TLSHandshakeTimeout, opsRequestTimeout)
	}
	if !transport.ForceAttemptHTTP2 || !transport.DisableKeepAlives {
		t.Errorf("transport's HTTP/2 attempted: %t, keep-alives disabled: %t; want both", transport.ForceAttemptHTTP2, transport.DisableKeepAlives)
	}
}

// The exporter's client bounds each request at opsRequestTimeout.
func TestOpsClientBoundsEachRequest(t *testing.T) {
	if got := newOpsClient(newStatusTransport(nil)).Timeout; got != opsRequestTimeout {
		t.Errorf("client timeout %v, want %v", got, opsRequestTimeout)
	}
}

// Each request starts with no status, so one that gets no answer doesn't keep
// the status of the one before.
func TestStatusTransportResetsTheStatusForEachRequest(t *testing.T) {
	rcv := startOTLPReceiver(t, http.StatusUnauthorized)
	transport := newStatusTransport(nil)
	t.Cleanup(transport.CloseIdleConnections)
	refused, err := http.NewRequestWithContext(t.Context(), http.MethodPost, rcv.url, http.NoBody)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	resp, err := transport.RoundTrip(refused)
	if err != nil {
		t.Fatalf("RoundTrip to a receiver answering 401: %v", err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Errorf("close the answer: %v", err)
	}
	if got := transport.lastStatus(); got != http.StatusUnauthorized {
		t.Fatalf("lastStatus after a 401 = %d, want 401", got)
	}

	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	unsent, err := http.NewRequestWithContext(cancelled, http.MethodPost, rcv.url, http.NoBody)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if resp, err := transport.RoundTrip(unsent); err == nil {
		t.Fatalf("RoundTrip with its context cancelled: status %d, want an error", resp.StatusCode)
	}
	if got := transport.lastStatus(); got != 0 {
		t.Errorf("lastStatus after a request with no answer = %d, want 0", got)
	}
}

// A TLS handshake the endpoint never answers is given up after
// opsRequestTimeout, closing its connection, even once the request that
// started it has ended: net/http finishes an abandoned dial in the
// background, so without that limit each such attempt would keep a socket
// and two goroutines until the service stops. The endpoint here takes the
// connection and never answers, so the test takes opsRequestTimeout.
func TestStatusTransportGivesUpAHandshakeThatNeverEnds(t *testing.T) {
	ln := listenLocal(t)
	t.Cleanup(func() {
		if err := ln.Close(); err != nil {
			t.Errorf("close the listener: %v", err)
		}
	})
	transport := newStatusTransport(x509.NewCertPool())
	t.Cleanup(transport.CloseIdleConnections)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+ln.Addr().String()+"/v1/metrics", http.NoBody)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if resp, err := transport.RoundTrip(req); err == nil {
		t.Fatalf("RoundTrip to an endpoint that never answers: status %d, want an error", resp.StatusCode)
	}

	closed := acceptAndHold(t, ln)
	select {
	case <-closed:
	case <-time.After(opsRequestTimeout + 5*time.Second):
		t.Errorf("the connection was still open %v after the request ended, want it closed after %v", opsRequestTimeout+5*time.Second, opsRequestTimeout)
	}
}

// acceptAndHold accepts the connection waiting on ln, reads what comes on it,
// never answering, and returns a channel closed once the other end closes it.
// The test's cleanup closes it otherwise.
func acceptAndHold(t *testing.T, ln net.Listener) <-chan struct{} {
	t.Helper()
	if err := ln.(*net.TCPListener).SetDeadline(time.Now().Add(waitTimeout)); err != nil {
		t.Fatalf("set the accept deadline: %v", err)
	}
	conn, err := ln.Accept()
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	t.Cleanup(func() {
		// The other end may have closed it already.
		_ = conn.Close()
	})
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		// The client hello, then nothing until either end closes it. How
		// the read ends doesn't matter, only that it does.
		_, _ = io.Copy(io.Discard, conn)
	}()
	return closed
}

// The exporter follows no redirect, so the token goes only to the endpoint the
// config names: a redirect is logged as a refusal, with its status, and its
// target gets nothing.
func TestRunFollowsNoRedirect(t *testing.T) {
	target := startOTLPReceiver(t, http.StatusOK)
	srv := httptest.NewTLSServer(http.RedirectHandler(target.url, http.StatusPermanentRedirect))
	t.Cleanup(srv.Close)
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	r := opsRun{config: writeOpsConfig(t, tokenConfig(t, srv.URL+"/v1/metrics")), roots: roots}
	var logs bytes.Buffer
	if _, err := runStopped(t, textLogger(&logs), r); err != nil {
		t.Fatalf("Run with its last export redirected: %v, want no error", err)
	}

	want := `level=WARN msg="ops metrics not flushed at stop" reason="the endpoint refused the export" status=308`
	requireFixedText(t, logs.String(), want, srv.URL)
	requireNothingSent(t, target)
}

// The ops metrics name the service telemetry-ingest, unless the environment
// names another, and carry nothing about the machine or who runs it.
func TestOpsResourceNamesTheServiceAndNothingElse(t *testing.T) {
	clearResourceEnv(t)
	res, err := opsResource(t.Context(), discardLogger())
	if err != nil {
		t.Fatalf("opsResource: %v", err)
	}
	var keys []attribute.Key
	for _, kv := range res.Attributes() {
		keys = append(keys, kv.Key)
	}
	want := []attribute.Key{"service.name", "telemetry.sdk.language", "telemetry.sdk.name", "telemetry.sdk.version"}
	if !slices.Equal(keys, want) {
		t.Errorf("resource attributes %v, want only %v", keys, want)
	}
	if name, _ := res.Set().Value("service.name"); name.AsString() != opsServiceName {
		t.Errorf("service.name %q, want %q", name.AsString(), opsServiceName)
	}

	t.Setenv("OTEL_SERVICE_NAME", "ingest-under-test")
	res, err = opsResource(t.Context(), discardLogger())
	if err != nil {
		t.Fatalf("opsResource with OTEL_SERVICE_NAME set: %v", err)
	}
	if name, _ := res.Set().Value("service.name"); name.AsString() != "ingest-under-test" {
		t.Errorf("service.name %q with OTEL_SERVICE_NAME set, want ingest-under-test", name.AsString())
	}
}
