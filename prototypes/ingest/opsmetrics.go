package ingest

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/semconv/v1.43.0/dbconv"
	"go.opentelemetry.io/otel/semconv/v1.43.0/httpconv"
)

// opsServiceName is the ops metrics' service.name, unless OTEL_SERVICE_NAME
// or OTEL_RESOURCE_ATTRIBUTES names another.
const opsServiceName = "telemetry-ingest"

// opsFlushTimeout bounds the last export as the service stops. Ops metrics
// tolerate loss, so an endpoint that's slow or down mustn't hold up the stop.
const opsFlushTimeout = 5 * time.Second

// opsRequestTimeout bounds each export request, from dialling to the answer's
// end, and, apart from that, each dial and TLS handshake: net/http finishes a
// dial in the background once its request has ended, so the request's own
// limit doesn't end it.
const opsRequestTimeout = 10 * time.Second

// certVariableWarning is the warning logged for SSL_CERT_FILE or SSL_CERT_DIR
// set while the export carries a token.
const certVariableWarning = "on Linux this variable replaces part of the certificate authorities the ops metrics export trusts, " +
	"SSL_CERT_FILE the system's CA files and SSL_CERT_DIR its CA directories; " +
	"on Windows and macOS the platform's store is kept only in commands built with //go:debug x509sslcertoverrideplatform=0"

// opsExportTimeout bounds each periodic export, retries included: the SDK's
// default, given so OTEL_METRIC_EXPORT_TIMEOUT can't change it.
const opsExportTimeout = 30 * time.Second

// opsDeps is what the ops metrics take from the command rather than the
// config.
type opsDeps struct {
	// roots are the certificate authorities the exporter trusts; nil for the
	// system's. Only tests set it, to trust their own endpoint.
	roots *x509.CertPool
	// flushTimeout is how long stop waits for the last export; zero for
	// opsFlushTimeout. Only tests set it, so load can't cut short an export
	// they check.
	flushTimeout time.Duration
}

// opsMetrics are the service's ops metrics: the instruments requests and sink
// writes are recorded in, and the provider that exports them with the state,
// the shutdown errors and the process metrics.
type opsMetrics struct {
	instruments opsInstruments
	// export sends the metrics over OTLP, and transport carries its requests;
	// both are nil when export is off.
	export    *sdkmetric.MeterProvider
	transport *statusTransport
	// flushTimeout is how long stop waits for the last export; zero for
	// opsFlushTimeout.
	flushTimeout time.Duration
}

// startOpsMetrics sets up the service's ops metrics from the config file at
// configPath. Export is on only when configPath names one; the exporter takes
// every setting from it, or from its own client, and none from the
// OTEL_EXPORTER_OTLP_* variables. With export on, startOpsMetrics fails, in
// a production build, on GODEBUG's debug output, which checkDebugOutput
// otherwise warns of, and on a config loadOpsConfig refuses. It installs
// opsErrorHandler and sdkLogSink, so the SDK's errors reach logger as fixed
// text. It logs whether export is on and, when it is, the export interval and
// the build, but never the endpoint or the token, and, with a token, warns of
// SSL_CERT_FILE or SSL_CERT_DIR set.
func startOpsMetrics(ctx context.Context, logger *slog.Logger, configPath string, deps opsDeps) (opsMetrics, error) {
	if configPath == "" {
		logger.Info("ops metrics export off: no -" + opsConfigFlag + " given")
		return opsMetrics{instruments: unmeasured()}, nil
	}
	// Before the config, so a refused build never reads the token.
	if err := checkDebugOutput(logger, debugOutputSwitches(godebugSettings())); err != nil {
		return opsMetrics{}, err
	}
	cfg, err := loadOpsConfig(configPath)
	if err != nil {
		return opsMetrics{}, err
	}
	// Only a token needs the warning: whom it goes to rests on the
	// certificates trusted.
	if len(cfg.headers) > 0 {
		warnOfCertVariables(logger)
	}
	transport := newStatusTransport(deps.roots)
	// Both before the provider exists, so what the SDK reports or logs while
	// building it, such as a malformed pair in an OTLP headers variable it
	// still parses, reaches logger too, as fixed text.
	otel.SetErrorHandler(opsErrorHandler{logger: logger, transport: transport})
	otel.SetLogger(logr.New(sdkLogSink{logger: logger}))
	export, err := newOTLPMeterProvider(ctx, logger, cfg, transport)
	if err != nil {
		return opsMetrics{}, err
	}
	instruments, err := newOpsInstruments(export, time.Now, cfg.interval)
	if err != nil {
		return opsMetrics{}, errors.Join(err, export.Shutdown(ctx))
	}
	logExportOn(logger, cfg.interval)
	return opsMetrics{instruments: instruments, export: export, transport: transport, flushTimeout: deps.flushTimeout}, nil
}

// logExportOn logs that export is on, every interval, and warns of an
// interval under 1 s, most likely a slip.
func logExportOn(logger *slog.Logger, interval time.Duration) {
	logger.Info("ops metrics export on, over OTLP/HTTP", "from", "-"+opsConfigFlag, "interval", interval, "build", buildKind())
	if interval < time.Second {
		logger.Warn("ops metrics interval is under 1 s, so this exports more than once a second", "interval", interval)
	}
}

// warnOfCertVariables warns of SSL_CERT_FILE and SSL_CERT_DIR, each that's
// set, naming the variable, never its value. crypto/x509 takes part of the
// system's roots from them: on Linux, SSL_CERT_FILE replaces the system's CA
// files and SSL_CERT_DIR its CA directories, so they decide which endpoints
// the export trusts, and on Windows and macOS they replace the platform's
// store, unless the command is built with
// //go:debug x509sslcertoverrideplatform=0.
func warnOfCertVariables(logger *slog.Logger) {
	for _, name := range []string{"SSL_CERT_FILE", "SSL_CERT_DIR"} {
		// Empty counts as unset, as crypto/x509 reads it.
		if os.Getenv(name) != "" {
			logger.Warn(certVariableWarning, "variable", name)
		}
	}
}

// statusTransport is the exporter's HTTP transport. It sends each request
// over next, and keeps the HTTP status of the latest answer, so a failed
// export's log line can carry it: the exporter keeps it only in its error's
// text, which isn't logged. The exporter sends one request at a time, so the
// latest answer is the failure's own when the failure's request got one; a
// failure that sent no request, such as an export the stop cancels before
// its first, carries the answer before it, an earlier export's; and a
// request cut short with no answer leaves 0, since RoundTrip clears the
// status as each request starts.
type statusTransport struct {
	next *http.Transport
	// last is the status of the latest request's answer: 0 while it waits, or
	// when it got none.
	last atomic.Int64
}

// newStatusTransport returns a statusTransport whose requests trust roots,
// nil for the system's, and go through no proxy.
func newStatusTransport(roots *x509.CertPool) *statusTransport {
	return &statusTransport{next: &http.Transport{
		// None, whatever HTTPS_PROXY says: the token goes to the endpoint the
		// config names and nowhere else.
		Proxy:           nil,
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots},
		// Each bounded on its own, as opsRequestTimeout says, so an endpoint
		// that takes the connection and never answers can't keep it open.
		DialContext:         (&net.Dialer{Timeout: opsRequestTimeout, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout: opsRequestTimeout,
		// A TLSClientConfig of its own turns HTTP/2 off unless asked for.
		ForceAttemptHTTP2: true,
		// A connection per export, closed once it's done, since exports are
		// seconds apart or more. Over HTTP/2, an export cut off at stop
		// otherwise keeps its connection open until IdleConnTimeout, long after
		// the command has returned.
		DisableKeepAlives: true,
		IdleConnTimeout:   90 * time.Second,
	}}
}

// RoundTrip sends r and keeps its answer's status.
func (t *statusTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	t.last.Store(0)
	resp, err := t.next.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	t.last.Store(int64(resp.StatusCode))
	return resp, nil
}

// CloseIdleConnections closes the connections next keeps open between exports.
func (t *statusTransport) CloseIdleConnections() {
	t.next.CloseIdleConnections()
}

// lastStatus returns the HTTP status of the latest request's answer, or 0 for
// none.
func (t *statusTransport) lastStatus() int64 {
	return t.last.Load()
}

// newOpsClient returns the exporter's HTTP client: requests over transport,
// bounded by opsRequestTimeout, following no redirect, so the token goes
// only to the endpoint the config names and only over https.
func newOpsClient(transport *statusTransport) *http.Client {
	return &http.Client{
		Transport: transport,
		Timeout:   opsRequestTimeout,
		// The exporter then takes a redirect for a failure, and its status is
		// logged.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// opsErrorHandler is the OpenTelemetry SDK's error handler while ops metrics
// are exported: it logs the SDK's errors, the periodic export failures among
// them, and the process metrics' failed reads, to the service's logger as
// fixed text, with failureAttrs, never the error's own text.
//
// The SDK keeps one error handler for the whole process. Run, each prototype
// command's whole run, installs it, so every command gets it with no code of
// its own; this package keeps no state for it. It isn't put back afterwards:
// the SDK can't restore its default, whose delegate stays the first handler
// ever set, and once Run has stopped the export, none of this service's SDK
// objects reports to it. Any other OpenTelemetry-instrumented code in the
// process reports to it too, so it says nothing it can't know of every error.
type opsErrorHandler struct {
	logger *slog.Logger
	// transport carries the exports, and so knows the status of the latest
	// answer.
	transport *statusTransport
}

// Handle logs err's kind, never its text.
func (h opsErrorHandler) Handle(err error) {
	h.logger.Warn("error from the OpenTelemetry SDK", failureAttrs(err, h.transport.lastStatus())...)
}

// sdkLogSink is the OpenTelemetry SDK's logger while ops metrics are
// exported, in place of its default, which writes everything it's given to
// stderr. It logs the SDK's Error-level messages to the service's logger, and
// drops the rest. Of each it keeps only the message, which in every SDK
// module this service uses, at v1.47.0, is a constant, such as "parse
// headers"; the error and the key/value pairs can hold the input, such as a
// malformed header pair with its credential, so they're never logged. Like
// the error handler, the logger is process-wide, and isn't put back.
type sdkLogSink struct {
	logger *slog.Logger
}

// Init does nothing: the sink keeps no call-site information.
func (sdkLogSink) Init(logr.RuntimeInfo) {}

// Enabled reports false at every level, so the SDK's Info, Warn and Debug
// messages, all logged through Info, are dropped.
func (sdkLogSink) Enabled(int) bool { return false }

// Info drops the message: Enabled said no.
func (sdkLogSink) Info(int, string, ...any) {}

// Error logs msg, the SDK's own fixed text, and nothing else.
func (s sdkLogSink) Error(_ error, msg string, _ ...any) {
	s.logger.Warn("error logged by the OpenTelemetry SDK", "sdk_message", msg)
}

// WithValues drops the values, as Error drops its own.
func (s sdkLogSink) WithValues(...any) logr.LogSink { return s }

// WithName drops the name: Error's message is enough.
func (s sdkLogSink) WithName(string) logr.LogSink { return s }

// failureAttrs describes err, an export's or the SDK's error, as log
// attributes: its reason, from failureReason, and, after an answer of status
// 300 or above, which the exporter takes for a failure, that status, whatever
// the reason, so a stop that cancels the SDK's retry of a refused export in
// the wait before the retry still logs the refusal; a stop during the
// retry's own request logs none, since status is 0 then. An error of a type
// failureReason doesn't know is the endpoint's refusal after such an answer,
// and of an unknown kind otherwise. status is the latest request's answer's,
// 0 while it waits or when it got none.
func failureAttrs(err error, status int64) []any {
	reason := failureReason(err)
	// 300 and up, since the client follows no redirect.
	if status < http.StatusMultipleChoices {
		return []any{"reason", cmp.Or(reason, "of a kind the service doesn't recognize")}
	}
	return []any{"reason", cmp.Or(reason, "the endpoint refused the export"), "status", status}
}

// failureReason describes err by its type alone, never its text, or gives ""
// when its type tells nothing: an export error's text can hold the endpoint's
// URL, and so this machine's address, and the endpoint's answer, and the
// brief rules out logging a network error's text.
func failureReason(err error) string {
	netErr, isNet := errors.AsType[net.Error](err)
	switch {
	case errors.Is(err, errProcessRead):
		return "couldn't read the process's memory or CPU time"
	case errors.Is(err, context.DeadlineExceeded), isNet && netErr.Timeout():
		return "timed out"
	case errors.Is(err, context.Canceled):
		return "cancelled, as when the service stops"
	case isA[*tls.CertificateVerificationError](err), isA[x509.UnknownAuthorityError](err),
		isA[x509.CertificateInvalidError](err), isA[x509.HostnameError](err):
		return "the endpoint's certificate isn't trusted"
	case isNet:
		// Every *url.Error is one, among them a request the periodic reader's
		// own deadline ended, whose cause is a plain error, not a timeout.
		return "couldn't reach the endpoint, or it didn't answer"
	case errors.Is(err, resource.ErrPartialResource), isA[url.EscapeError](err):
		return "OTEL_RESOURCE_ATTRIBUTES has entries the SDK can't read"
	case isA[*strconv.NumError](err):
		return "an OpenTelemetry setting isn't a valid number"
	}
	return ""
}

// isA reports whether err's chain holds an error of type E.
func isA[E error](err error) bool {
	_, ok := errors.AsType[E](err)
	return ok
}

// stop records how the service's run ended, given ctx, the run's, and runErr,
// the error it returns, then sends the last values and stops the export,
// waiting at most m.flushTimeout. It marks the service aborted if ctx is
// done, as a signal leaves it, and failed if not, whatever runErr is: with no
// signal, the run ends in an error, or in a panic on Run's goroutine. Run
// defers stop, so stop reports the panic as it unwinds the run, and the panic
// then carries on as it was. It counts in ingest.shutdown.errors each kind
// shutdownErrorKinds finds in runErr, which only the last values report, as
// withLastValues marks their collection; a panic isn't counted, since it
// isn't an error the run returns. It reads ctx only once for both, so a
// signal that comes while stop runs can't leave the state and the counts at
// odds. Ops metrics tolerate loss, so a failure is only logged, as fixed
// text: the error's own text can hold the endpoint's URL, and so this
// machine's address, and the endpoint's answer.
func (m opsMetrics) stop(ctx context.Context, logger *slog.Logger, runErr error) {
	if m.export == nil {
		return
	}
	signalled := ctx.Err() != nil
	// Whatever state the run reached, even before it served, its last values
	// say how it ended: a shutdown that started cleanly, and so reported
	// stopping, ends aborted, even if it then returned an error.
	if signalled {
		m.instruments.state.markAborted()
	} else {
		// Failed even with runErr nil. With no signal, run gets here only in an
		// error, or as a panic or runtime.Goexit unwinds it: past a probe, which
		// never gets here, it returns nil only once ctx is done, since
		// serveUntilDone returns nil only after <-ctx.Done(). A change that lets
		// run end cleanly with no signal must revisit this case.
		m.instruments.state.markFailed()
	}
	// Before the export stops, so the last values carry the counts.
	m.instruments.shutdownErrors.count(shutdownErrorKinds(signalled, runErr))
	// The exporter leaves a client it was given open.
	defer m.transport.CloseIdleConnections()
	flushCtx, cancel := context.WithTimeout(withLastValues(context.WithoutCancel(ctx)), cmp.Or(m.flushTimeout, opsFlushTimeout))
	defer cancel()
	if err := m.export.Shutdown(flushCtx); err != nil {
		logger.Warn("ops metrics not flushed at stop", failureAttrs(err, m.transport.lastStatus())...)
	}
}

// newOTLPMeterProvider returns a meter provider that exports over OTLP/HTTP
// as cfg says, its histograms in cfg's format, through transport, logging to
// logger what of the resource it can't read.
func newOTLPMeterProvider(ctx context.Context, logger *slog.Logger, cfg opsConfig, transport *statusTransport) (*sdkmetric.MeterProvider, error) {
	res, err := opsResource(ctx, logger)
	if err != nil {
		return nil, err
	}
	exporter, err := otlpmetrichttp.New(ctx, exporterOptions(cfg, newOpsClient(transport))...)
	if err != nil {
		return nil, fmt.Errorf("create the OTLP metrics exporter: %w", err)
	}
	// Both options override the OTEL_METRIC_EXPORT_* variables.
	reader := sdkmetric.NewPeriodicReader(exporter, sdkmetric.WithInterval(cfg.interval), sdkmetric.WithTimeout(opsExportTimeout))
	return sdkmetric.NewMeterProvider(sdkmetric.WithResource(res), sdkmetric.WithReader(reader),
		sdkmetric.WithView(histogramViews(cfg.histograms)...)), nil
}

// opsHistogramMaxSize and opsHistogramMaxScale bound the exponential
// histograms' buckets. Grafana Cloud bills a native histogram a quarter of a
// series for each bucket that counts anything, so 40 buckets and the zero
// bucket bill at most 10.25 series a set of attributes, where the
// conventions' explicit buckets bill 17; and at 40, on a test set with a tail
// from 12 to 29 s, p50, p99 and p99.9 came within 10% of the true values. The
// scale is set too, at the SDK's finest, so a narrow spread of durations gets
// fine buckets: with MaxSize alone, the SDK reads MaxScale's zero as scale 0,
// each bucket twice as wide as the one below.
const (
	opsHistogramMaxSize  = 40
	opsHistogramMaxScale = 20
)

// histogramViews returns the views that put the ops metrics' two histograms,
// http.server.request.duration and db.client.operation.duration, in format:
// for exponentialHistograms, a view on each, by name, that makes it base-2
// exponential, bounded by opsHistogramMaxSize and opsHistogramMaxScale; for
// explicitHistograms, none, so each keeps its instrument's own bucket bounds,
// the conventions' 14 for requests, and the nine newSinkWriteMetrics gives
// writes. The aggregation's fields are both set: its zero value is invalid,
// and the SDK then falls back to explicit buckets, logging only an error.
func histogramViews(format histogramFormat) []sdkmetric.View {
	if format == explicitHistograms {
		return nil
	}
	exponential := sdkmetric.Stream{Aggregation: sdkmetric.AggregationBase2ExponentialHistogram{
		MaxSize:  opsHistogramMaxSize,
		MaxScale: opsHistogramMaxScale,
	}}
	return []sdkmetric.View{
		sdkmetric.NewView(sdkmetric.Instrument{Name: httpconv.ServerRequestDuration{}.Name()}, exponential),
		sdkmetric.NewView(sdkmetric.Instrument{Name: dbconv.ClientOperationDuration{}.Name()}, exponential),
	}
}

// exporterOptions sets every exporter setting the OTEL_EXPORTER_OTLP_*
// variables can, from cfg and client. The SDK applies options after the
// variables, so none of them changes where the exports go, what they carry,
// or how.
func exporterOptions(cfg opsConfig, client *http.Client) []otlpmetrichttp.Option {
	return []otlpmetrichttp.Option{
		// TLS follows the URL's scheme, whatever the insecure variables say.
		// loadOpsConfig has checked the URL: the SDK would keep the
		// environment's endpoint, or its default, for one it can't parse.
		otlpmetrichttp.WithEndpointURL(cfg.endpoint),
		// Replaces the environment's headers, even with none.
		otlpmetrichttp.WithHeaders(cfg.headers),
		// The client's own TLS, timeout and proxy replace the SDK's, and the
		// certificate and timeout variables with them.
		otlpmetrichttp.WithHTTPClient(client),
		// The SDK still checks the TLS config it would have used, and refuses
		// an http endpoint that has one, as a certificate variable gives.
		otlpmetrichttp.WithTLSClientConfig(nil),
		otlpmetrichttp.WithCompression(otlpmetrichttp.NoCompression),
		otlpmetrichttp.WithTemporalitySelector(sdkmetric.DefaultTemporalitySelector),
		// So only the config's histograms key, through histogramViews, chooses
		// the histograms' format, never the environment's default aggregation.
		otlpmetrichttp.WithAggregationSelector(sdkmetric.DefaultAggregationSelector),
	}
}

// opsResource describes the service in its ops metrics: its service.name and
// the SDK's telemetry.sdk attributes, with OTEL_SERVICE_NAME and
// OTEL_RESOURCE_ATTRIBUTES applied over them. No host or process detector
// runs, since they'd add the machine's name and the OS user's, and no
// service.instance.id is made up, since a new one at each restart would start
// new series. The SDK's sdkmetric.WithResource also merges the environment's
// attributes in underneath the resource it's given, so this isn't the only
// place the environment shapes the resource.
//
// Entries of OTEL_RESOURCE_ATTRIBUTES it can't read are left out with a
// warning to logger, rather than failing: ops metrics tolerate loss.
func opsResource(ctx context.Context, logger *slog.Logger) (*resource.Resource, error) {
	res, err := resource.New(ctx,
		resource.WithTelemetrySDK(),
		resource.WithAttributes(semconv.ServiceName(opsServiceName)),
		// Last, so the environment's attributes win.
		resource.WithFromEnv(),
	)
	if errors.Is(err, resource.ErrPartialResource) {
		// The error's text quotes the operator's own entries, never a client's
		// data.
		logger.Warn("OTEL_RESOURCE_ATTRIBUTES has entries the SDK can't read; ops metrics are sent without them", "err", err)
		return res, nil
	}
	if err != nil {
		return nil, fmt.Errorf("ops metrics resource: %w", err)
	}
	return res, nil
}
