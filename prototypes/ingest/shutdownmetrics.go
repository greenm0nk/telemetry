package ingest

import (
	"context"
	"fmt"
	"sync/atomic"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// shutdownErrorKind is a kind of error ingest.shutdown.errors counts.
type shutdownErrorKind int

// The kinds, each one of ingest.shutdown.errors' series;
// shutdownErrorKindCount isn't one, but counts them.
const (
	// kindLostRequests is the shutdown's wait running out with requests still
	// in flight, whose connections it then closes.
	kindLostRequests shutdownErrorKind = iota
	// kindSinkClose is the sink failing to close as the run ends, whether or
	// not a signal stopped it.
	kindSinkClose
	// kindOther is any other error a run that a signal stopped returns, such
	// as its sink's open, cut off by the signal.
	kindOther
	shutdownErrorKindCount
)

// kindKey is ingest.shutdown.errors' one attribute: the kind each series
// counts.
const kindKey attribute.Key = "kind"

// String returns the kind's name, as ingest.shutdown.errors' kind attribute
// gives it.
func (k shutdownErrorKind) String() string {
	switch k {
	case kindLostRequests:
		return "lost_requests"
	case kindSinkClose:
		return "sink_close"
	case kindOther:
		return "other"
	}
	return fmt.Sprintf("shutdownErrorKind(%d)", int(k))
}

// countedError is err, marked with the kind ingest.shutdown.errors counts it
// as. It has err's text, and errors.Is and errors.As find what err holds, so
// the mark changes neither the command's log line nor its exit status.
type countedError struct {
	kind shutdownErrorKind
	err  error
}

// countAs returns err, which mustn't be nil, marked as kind.
func countAs(kind shutdownErrorKind, err error) error {
	return &countedError{kind: kind, err: err}
}

func (e *countedError) Error() string {
	return e.err.Error()
}

func (e *countedError) Unwrap() error {
	return e.err
}

// errorKinds is a set of kinds of error: true for each kind in it.
type errorKinds [shutdownErrorKindCount]bool

// shutdownErrorKinds returns the kinds ingest.shutdown.errors counts in
// runErr, the error a run returns, given whether a signal stopped the run:
// the kind of each error runErr joins that countAs marked, and, after a
// signal, other if runErr joins any it didn't. Without a signal those are why
// the run failed, which ingest.state reports, not errors of its shutdown. A
// set, so one run counts at most 1 of each kind.
func shutdownErrorKinds(signalled bool, runErr error) errorKinds {
	var kinds errorKinds
	addErrorKinds(&kinds, runErr)
	if !signalled {
		kinds[kindOther] = false
	}
	return kinds
}

// addErrorKinds adds to kinds the kind of err and of each error it joins, as
// errors.Join joins them: a marked error's kind, and other for any error
// marked with none. A marked error counts only as itself or one of the errors
// a join holds, as run and serveUntilDone return it, not wrapped any further.
func addErrorKinds(kinds *errorKinds, err error) {
	switch e := err.(type) {
	case nil:
		// No error, so nothing to count.
	case *countedError:
		kinds[e.kind] = true
	case interface{ Unwrap() []error }:
		for _, joined := range e.Unwrap() {
			addErrorKinds(kinds, joined)
		}
	default:
		kinds[kindOther] = true
	}
}

// shutdownErrorCounts counts, by kind, the errors runs returned as they
// ended, which ingest.shutdown.errors reports in the last values alone, and
// as 0 in each export before them. Each count is atomic, since the callback
// may run on any goroutine that collects: stop counts on Run's goroutine, and
// the SDK doesn't say which one runs the last values' collection.
type shutdownErrorCounts struct {
	counts [shutdownErrorKindCount]atomic.Int64
}

// count adds 1 to the count of each kind in kinds.
func (c *shutdownErrorCounts) count(kinds errorKinds) {
	for kind, found := range kinds {
		if found {
			c.counts[kind].Add(1)
		}
	}
}

// registerShutdownErrorsMetric creates ingest.shutdown.errors on mp: a
// counter with a series for each kind, the kind in its kindKey attribute,
// observed from counts in the last values, and at 0 before them. Shutting mp
// down ends its callback.
func registerShutdownErrorsMetric(mp metric.MeterProvider, counts *shutdownErrorCounts) error {
	// {error}, as the semantic conventions write a count's unit: Grafana Cloud
	// drops a unit in braces from the name, and adds _total to a counter's, so
	// it stores ingest_shutdown_errors_total.
	_, err := mp.Meter(meterName).Int64ObservableCounter("ingest.shutdown.errors",
		metric.WithUnit("{error}"),
		metric.WithDescription("Errors the ingest service's runs returned as they ended, by kind: at most 1 of each kind a run."),
		metric.WithInt64Callback(counts.observe))
	if err != nil {
		return fmt.Errorf("create the ingest.shutdown.errors counter: %w", err)
	}
	return nil
}

// lastValuesKey is the key of the value withLastValues puts in a context.
type lastValuesKey struct{}

// withLastValues returns ctx, marked as the context of the collection that
// sends the last values. stop gives it to the export's Shutdown, whose last
// collection runs each callback with the context it's given, while a periodic
// export, or a ForceFlush, collects with the reader's own context, which
// carries no caller's values.
func withLastValues(ctx context.Context) context.Context {
	return context.WithValue(ctx, lastValuesKey{}, true)
}

// observe is ingest.shutdown.errors' callback: each kind's count in the last
// values, the collection whose ctx withLastValues marked, and each kind at 0
// in any other. So each kind's series exists from the first export, letting a
// panel tell no errors from no data, and a periodic export that falls between
// stop's count and the last values doesn't send the count too, which a panel
// that sums the exports would count twice.
func (c *shutdownErrorCounts) observe(ctx context.Context, o metric.Int64Observer) error {
	last := ctx.Value(lastValuesKey{}) != nil
	for kind := range shutdownErrorKindCount {
		var count int64
		if last {
			count = c.counts[kind].Load()
		}
		o.Observe(count, metric.WithAttributes(kindKey.String(kind.String())))
	}
	return nil
}
