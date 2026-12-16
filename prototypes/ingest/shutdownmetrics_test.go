package ingest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// kindIs is ingest.shutdown.errors' kind attribute for kind, spelled out as
// the service names it, and encoded as countsByAttributes keys it.
func kindIs(kind string) string {
	return encoded(attribute.String("kind", kind))
}

// shutdownErrorsIn returns ingest.shutdown.errors' count for each kind, by
// the kind's name, failing the test unless metrics hold it as a counter with
// the kind attribute alone on each series.
func shutdownErrorsIn(t *testing.T, metrics []metricdata.Metrics) map[string]float64 {
	t.Helper()
	return valuesIn(t, metrics, "ingest.shutdown.errors", "counter", "kind")
}

// shutdownErrorsCounted returns what ingest.shutdown.errors reports once
// each of counted has been counted once: 1 for each of them, and 0 for each
// other kind.
func shutdownErrorsCounted(counted ...shutdownErrorKind) map[string]float64 {
	counts := make(map[string]float64, shutdownErrorKindCount)
	for k := range shutdownErrorKindCount {
		counts[k.String()] = 0
	}
	for _, k := range counted {
		counts[k.String()]++
	}
	return counts
}

// shutdownErrorKindNames returns the names of the kinds
// ingest.shutdown.errors reports, sorted, as stateNames does the states'.
func shutdownErrorKindNames() []string {
	names := make([]string, 0, shutdownErrorKindCount)
	for k := range shutdownErrorKindCount {
		names = append(names, k.String())
	}
	slices.Sort(names)
	return names
}

// signalledContext returns a context that's done, as a signal leaves a run's.
func signalledContext(t *testing.T) context.Context {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	return ctx
}

// Each kind has the name ingest.shutdown.errors' kind attribute, the
// dashboard and the README give it, spelled out rather than taken from
// String, so swapping two names fails here; a value that's no kind is named
// by its number.
func TestShutdownErrorKindNamesEachKind(t *testing.T) {
	for _, c := range []struct {
		kind shutdownErrorKind
		want string
	}{
		{kindLostRequests, "lost_requests"},
		{kindSinkClose, "sink_close"},
		{kindOther, "other"},
		{shutdownErrorKind(5), "shutdownErrorKind(5)"},
	} {
		if got := c.kind.String(); got != c.want {
			t.Errorf("shutdownErrorKind(%d).String() = %q, want %q", int(c.kind), got, c.want)
		}
	}
}

// shutdownErrorKindNames names every kind once, sorted, spelled out here, so
// the stack test, which wants its names from the local Prometheus, wants each
// kind the service reports.
func TestShutdownErrorKindNamesListsEachKind(t *testing.T) {
	want := []string{"lost_requests", "other", "sink_close"}
	if got := shutdownErrorKindNames(); !slices.Equal(got, want) {
		t.Errorf("shutdownErrorKindNames() = %q, want %q", got, want)
	}
}

// New ops instruments report each kind of shutdown error at 0, so the first
// export has a series for each, and a panel can tell no errors from no data.
func TestNewOpsInstrumentsReportEachShutdownErrorKindAtZero(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	newTestOpsInstruments(t, reader, time.Now)
	if got, want := shutdownErrorsIn(t, collect(t, reader)), shutdownErrorsCounted(); !maps.Equal(got, want) {
		t.Errorf("ingest.shutdown.errors at the first collection reports %v, want %v", got, want)
	}
}

// collectLastValues returns the metrics reader holds, as collect does, from a
// collection marked as the last values' by withLastValues: the only one that
// reports the shutdown errors' counts.
func collectLastValues(t *testing.T, reader *sdkmetric.ManualReader) []metricdata.Metrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(withLastValues(t.Context()), &rm); err != nil {
		t.Fatalf("collect the last values: %v", err)
	}
	return opsScopeMetrics(t, &rm)
}

// After an error is counted, a collection reports each kind at 0, as a
// periodic export's does, and only the last values' collection reports the
// count, so a periodic export that falls between the count and the last
// values doesn't send it twice. That the export's Shutdown gives the last
// values' mark to the callbacks is what the tests of the last values through
// a real periodic reader check, such as
// TestOpsMetricsCountRequestsLostAtShutdown.
func TestShutdownErrorCountsReportTheCountsOnlyInTheLastValues(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	newTestOpsInstruments(t, reader, time.Now).shutdownErrors.count(errorKinds{kindSinkClose: true})
	if got, want := shutdownErrorsIn(t, collect(t, reader)), shutdownErrorsCounted(); !maps.Equal(got, want) {
		t.Errorf("ingest.shutdown.errors in a collection after a count reports %v, want %v", got, want)
	}
	if got, want := shutdownErrorsIn(t, collectLastValues(t, reader)), shutdownErrorsCounted(kindSinkClose); !maps.Equal(got, want) {
		t.Errorf("ingest.shutdown.errors in the last values after a count reports %v, want %v", got, want)
	}
}

// shutdownErrorExports is a metrics exporter that keeps ingest.shutdown.errors
// from each export it's given, for the test to read once that export has
// returned. Unlike lastValues, it reads nothing with the test's helpers, which
// may stop the goroutine they're called on, so the periodic reader's own
// goroutine may call it, as its ForceFlush does.
type shutdownErrorExports struct {
	// exports holds, for each export in turn, ingest.shutdown.errors as that
	// export held it, or nothing if it held none.
	exports [][]metricdata.Metrics
}

func (*shutdownErrorExports) Temporality(kind sdkmetric.InstrumentKind) metricdata.Temporality {
	return sdkmetric.DefaultTemporalitySelector(kind)
}

func (*shutdownErrorExports) Aggregation(kind sdkmetric.InstrumentKind) sdkmetric.Aggregation {
	return sdkmetric.DefaultAggregationSelector(kind)
}

// Export keeps ingest.shutdown.errors from rm, its data points copied when
// they're a counter's, since the reader reuses rm once Export returns.
func (e *shutdownErrorExports) Export(_ context.Context, rm *metricdata.ResourceMetrics) error {
	var kept []metricdata.Metrics
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "ingest.shutdown.errors" {
				continue
			}
			if sum, ok := m.Data.(metricdata.Sum[int64]); ok {
				sum.DataPoints = slices.Clone(sum.DataPoints)
				m.Data = sum
			}
			kept = append(kept, m)
		}
	}
	e.exports = append(e.exports, kept)
	return nil
}

func (*shutdownErrorExports) ForceFlush(context.Context) error { return nil }

func (*shutdownErrorExports) Shutdown(context.Context) error { return nil }

// requireExportedShutdownErrors fails the test unless exporter has been given
// n exports, and the last of them counts in ingest.shutdown.errors each of
// counted once and every other kind at 0. desc names that export in the
// failure.
func requireExportedShutdownErrors(t *testing.T, exporter *shutdownErrorExports, n int, desc string, counted ...shutdownErrorKind) {
	t.Helper()
	if len(exporter.exports) != n {
		t.Fatalf("got %d exports up to %s, want %d", len(exporter.exports), desc, n)
	}
	if got, want := shutdownErrorsIn(t, exporter.exports[n-1]), shutdownErrorsCounted(counted...); !maps.Equal(got, want) {
		t.Errorf("ingest.shutdown.errors in %s reports %v, want %v", desc, got, want)
	}
}

// A periodic export after an error is counted reports each kind at 0, and
// only the last values report the count, through a real periodic reader. Its
// ForceFlush stands in for the periodic export: it collects on the reader's
// own goroutine, with the reader's own context, as each periodic export does,
// even when its caller's context carries the last values' mark, so this fails
// if the SDK's periodic collections ever carry their caller's values. The
// interval is an hour, so no other export comes.
func TestShutdownErrorCountsReportEachKindAtZeroInAPeriodicExportAfterACount(t *testing.T) {
	exporter := &shutdownErrorExports{}
	metrics := lastValuesMetrics(t, exporter)
	metrics.instruments.shutdownErrors.count(errorKinds{kindSinkClose: true})
	if err := metrics.export.ForceFlush(withLastValues(t.Context())); err != nil {
		t.Fatalf("ForceFlush: %v", err)
	}
	requireExportedShutdownErrors(t, exporter, 1, "the periodic export after a count")

	metrics.stop(t.Context(), discardLogger(), nil)
	requireExportedShutdownErrors(t, exporter, 2, "the last values", kindSinkClose)
}

// The errors counted on one goroutine, as Run's stop counts them on Run's,
// reach ingest.shutdown.errors' callback, collecting the last values on
// another, with nothing else ordering the two: under -race, this fails if a
// count isn't atomic.
func TestShutdownErrorCountsTakeCountsFromAnotherGoroutine(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	counts := newTestOpsInstruments(t, reader, time.Now).shutdownErrors
	counted := make(chan struct{})
	go func() {
		defer close(counted)
		for range 1000 {
			counts.count(errorKinds{kindSinkClose: true})
		}
	}()
	// The last values' collections, since only they read the counts.
	for range 100 {
		collectLastValues(t, reader)
	}
	within(t, counted, "the errors to be counted")
	if got := shutdownErrorsIn(t, collectLastValues(t, reader))[kindSinkClose.String()]; got != 1000 {
		t.Errorf("ingest.shutdown.errors reports sink_close %v after 1000 counts, want 1000", got)
	}
}

// shutdownErrorKinds finds in a run's error each kind countAs marked, with or
// without a signal, and other for any error with no mark, only after a
// signal, each kind once however many errors it finds of it. Each row's error
// is shaped as run returns it: the errors run and serveUntilDone join, each
// marked or not as they mark it.
func TestShutdownErrorKindsFindsEachKindOnce(t *testing.T) {
	lost := countAs(kindLostRequests, fmt.Errorf("shut down: %w", context.DeadlineExceeded))
	closeFailed := countAs(kindSinkClose, errors.New("fake: the sink can't close"))
	plain := errors.New("fake: a failure with no mark")
	for _, r := range []struct {
		desc      string
		signalled bool
		err       error
		want      errorKinds
	}{
		{"no error, after a signal", true, nil, errorKinds{}},
		{"an error with no mark, after a signal", true, plain, errorKinds{kindOther: true}},
		{"an error with no mark, with no signal", false, plain, errorKinds{}},
		{"a listen error and a failed close, with no signal", false,
			errors.Join(plain, closeFailed), errorKinds{kindSinkClose: true}},
		{"lost requests and a failed close, after a signal", true,
			errors.Join(errors.Join(lost, nil), closeFailed), errorKinds{kindLostRequests: true, kindSinkClose: true}},
		{"lost requests and the server's close failing, after a signal", true,
			errors.Join(errors.Join(lost, plain), nil), errorKinds{kindLostRequests: true, kindOther: true}},
		{"three errors with no mark, after a signal", true,
			errors.Join(errors.Join(plain, plain), plain), errorKinds{kindOther: true}},
		// As the hour files' Close joins its own.
		{"a failed close whose error joins two, after a signal", true,
			countAs(kindSinkClose, errors.Join(plain, plain)), errorKinds{kindSinkClose: true}},
		{"a sink's open the signal cut off", true,
			fmt.Errorf("open sink: %w", context.Canceled), errorKinds{kindOther: true}},
	} {
		if got := shutdownErrorKinds(r.signalled, r.err); got != r.want {
			t.Errorf("shutdownErrorKinds(%s) = %v, want %v, in the order lost_requests, sink_close, other", r.desc, got, r.want)
		}
	}
}

// A marked error keeps the text and the chain of the error it marks, so the
// command's log line and exit status don't change.
func TestCountAsKeepsTheErrorAsItIs(t *testing.T) {
	errClose := errors.New("fake: the sink can't close")
	err := countAs(kindSinkClose, errClose)
	if err.Error() != errClose.Error() || !errors.Is(err, errClose) {
		t.Errorf("countAs(sink_close, %v) = %v, want the same text, wrapping it", errClose, err)
	}
}

// When requests outlast the shutdown's wait, here a sink write held past it,
// stop, after the signal that started the shutdown, sends aborted in the last
// values, and counts lost_requests once.
func TestOpsMetricsCountRequestsLostAtShutdown(t *testing.T) {
	exporter := &lastValues{t: t}
	metrics := lastValuesMetrics(t, exporter)
	out, _ := outlastTheShutdown(t, metrics.instruments)
	metrics.stop(signalledContext(t), discardLogger(), out.err)

	requireLastValues(t, exporter.states, exporter.shutdownErrors, stateAborted, kindLostRequests)
}
