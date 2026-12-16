package ingest

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/semconv/v1.43.0/dbconv"
	"go.opentelemetry.io/otel/semconv/v1.43.0/httpconv"
)

// eventsRoute is the service's one route, as the ops metrics name it.
const eventsRoute = "/v1/events"

// eventsPattern is the ServeMux pattern the service serves its route on.
const eventsPattern = http.MethodPost + " " + eventsRoute

// meterName names the ops metrics' instrumentation scope: by OpenTelemetry's
// convention, the instrumented package's import path.
const meterName = "github.com/greenm0nk/telemetry/prototypes/ingest"

// opsInstruments are the ops metrics the service records as it works: each
// request, each write of a database sink, the state it's in, and the errors
// its run ends with.
type opsInstruments struct {
	requests       requestMetrics
	writes         sinkWriteMetrics
	state          *serviceState
	shutdownErrors *shutdownErrorCounts
}

// newOpsInstruments creates every ops metric on mp: the request metrics and
// the sink write metrics, which it returns, with sink writes timed by now; the
// service's state, which it returns too, starting, with its failed writes
// timed by now, and reported in ingest.state; the counts of the errors its run
// ends with, which it returns too, each at 0, and reported in
// ingest.shutdown.errors; interval, the time between mp's exports, reported in
// ingest.export.interval; and the process metrics, read from the service's own
// process, with a failed read given to OpenTelemetry's error handler.
func newOpsInstruments(mp metric.MeterProvider, now func() time.Time, interval time.Duration) (opsInstruments, error) {
	requests, err := newRequestMetrics(mp)
	if err != nil {
		return opsInstruments{}, err
	}
	writes, err := newSinkWriteMetrics(mp, now)
	if err != nil {
		return opsInstruments{}, err
	}
	state := newServiceState(now)
	if err := registerStateMetric(mp, state); err != nil {
		return opsInstruments{}, err
	}
	shutdownErrors := &shutdownErrorCounts{}
	if err := registerShutdownErrorsMetric(mp, shutdownErrors); err != nil {
		return opsInstruments{}, err
	}
	if err := registerExportIntervalMetric(mp, interval); err != nil {
		return opsInstruments{}, err
	}
	self, err := ownProcess()
	if err != nil {
		return opsInstruments{}, err
	}
	if err := registerProcessMetrics(mp, self, otel.Handle); err != nil {
		return opsInstruments{}, err
	}
	return opsInstruments{requests: requests, writes: writes, state: state, shutdownErrors: shutdownErrors}, nil
}

// registerExportIntervalMetric creates ingest.export.interval on mp: a gauge of
// interval, the time between exports, in seconds, which the ops dashboard
// reads. Shutting mp down ends its callback.
func registerExportIntervalMetric(mp metric.MeterProvider, interval time.Duration) error {
	_, err := mp.Meter(meterName).Float64ObservableGauge("ingest.export.interval",
		metric.WithUnit("s"),
		metric.WithDescription("The time between the ingest service's exports of its ops metrics."),
		metric.WithFloat64Callback(func(_ context.Context, o metric.Float64Observer) error {
			o.Observe(interval.Seconds())
			return nil
		}))
	if err != nil {
		return fmt.Errorf("create the ingest.export.interval gauge: %w", err)
	}
	return nil
}

// requestMetrics records how long each request took in the semantic
// conventions' http.server.request.duration histogram, in seconds, with their
// bucket bounds unless histogramViews makes it exponential, from which request
// rate, latency and errors all come.
//
// Its attributes are the method, the route, the status sent, the scheme,
// always http, and, for a 5xx, error.type. None is taken from the request's
// host, path, query, headers or body, or from the client's address: the
// client chooses those, so they could name a person or an event, and each
// value would add series.
type requestMetrics struct {
	duration metric.Float64Histogram
}

// newRequestMetrics returns a requestMetrics whose histogram comes from mp.
func newRequestMetrics(mp metric.MeterProvider) (requestMetrics, error) {
	d, err := httpconv.NewServerRequestDuration(mp.Meter(meterName))
	if err != nil {
		return requestMetrics{}, fmt.Errorf("create the %s histogram: %w", d.Name(), err)
	}
	return requestMetrics{duration: d.Inst()}, nil
}

// unmeasured returns opsInstruments that record nothing: they keep the
// service's state and the counts of its run's errors, but nothing reports
// them.
func unmeasured() opsInstruments {
	return opsInstruments{
		requests:       requestMetrics{duration: noop.Float64Histogram{}},
		writes:         sinkWriteMetrics{duration: dbconv.ClientOperationDuration{Float64Histogram: noop.Float64Histogram{}}, now: time.Now},
		state:          newServiceState(time.Now),
		shutdownErrors: &shutdownErrorCounts{},
	}
}

// measure returns next, recording each request's duration once next has
// answered it.
func (m requestMetrics) measure(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w}
		next.ServeHTTP(sw, r)
		attrs := requestAttributes(r, sw.sent())
		m.duration.Record(r.Context(), time.Since(start).Seconds(), metric.WithAttributeSet(attrs))
	})
}

// requestAttributes returns the attributes r's duration is recorded with,
// given the status sent. The route is set only when the route's handler ran:
// r.Pattern, which the service's ServeMux sets on the request it's given,
// names the route, and the path is the route's own. ServeMux also names the
// route's pattern when it redirects a path that cleans to the route, such as
// //v1/events.
func requestAttributes(r *http.Request, status int) attribute.Set {
	attrs := []attribute.KeyValue{
		methodAttribute(r.Method),
		semconv.HTTPResponseStatusCode(status),
		schemeAttribute(),
	}
	if r.Pattern == eventsPattern && r.URL.Path == eventsRoute {
		attrs = append(attrs, semconv.HTTPRoute(eventsRoute))
	}
	if status >= http.StatusInternalServerError {
		// The semantic conventions' error.type for a server error.
		attrs = append(attrs, semconv.ErrorTypeKey.String(strconv.Itoa(status)))
	}
	return attribute.NewSet(attrs...)
}

// methodAttribute returns http.request.method for method: the method if it's
// one the semantic conventions list, else _OTHER, since the client chooses it.
func methodAttribute(method string) attribute.KeyValue {
	switch httpconv.RequestMethodAttr(method) {
	case httpconv.RequestMethodConnect, httpconv.RequestMethodDelete, httpconv.RequestMethodGet,
		httpconv.RequestMethodHead, httpconv.RequestMethodOptions, httpconv.RequestMethodPatch,
		httpconv.RequestMethodPost, httpconv.RequestMethodPut, httpconv.RequestMethodTrace,
		httpconv.RequestMethodQuery:
		return semconv.HTTPRequestMethodKey.String(method)
	}
	return semconv.HTTPRequestMethodOther
}

// schemeAttribute returns url.scheme, which the semantic conventions require,
// and which is always the same: the service serves plain HTTP.
func schemeAttribute() attribute.KeyValue {
	return semconv.URLScheme("http")
}

// statusWriter is a ResponseWriter that keeps the status its handler sent.
//
// It hides net/http's own writer from a plain type assertion, which
// http.MaxBytesReader uses, so the handler hands that one the writer Unwrap
// leads to: see connectionWriter.
type statusWriter struct {
	http.ResponseWriter
	// status is the first status written, or 0 while none has been.
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	w.ResponseWriter.WriteHeader(status)
	// net/http ignores every status after the first.
	if w.status == 0 {
		w.status = status
	}
}

func (w *statusWriter) Write(b []byte) (int, error) {
	// A write before any status sends 200.
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

// Unwrap returns the ResponseWriter w wraps, so http.ResponseController and
// connectionWriter reach the connection's own: a rejection sets its write
// deadline through it, and a body over its limit is answered at once.
func (w *statusWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// sent returns the status sent: 200 if the handler wrote none, as net/http
// then sends.
func (w *statusWriter) sent() int {
	if w.status == 0 {
		return http.StatusOK
	}
	return w.status
}
