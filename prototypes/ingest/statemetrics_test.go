package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// stateIs is ingest.state's state attribute for state, spelled out as the
// service names it, and encoded as countsByAttributes keys it.
func stateIs(state string) string {
	return encoded(attribute.String("state", state))
}

// testClock is a clock a test moves on by hand from testNow, which any
// goroutine may read.
type testClock struct {
	elapsed atomic.Int64
}

func (c *testClock) now() time.Time {
	return testNow().Add(time.Duration(c.elapsed.Load()))
}

// advance moves the clock on by d.
func (c *testClock) advance(d time.Duration) {
	c.elapsed.Add(int64(d))
}

// hookClock is a testClock that, when atNextReading is set, calls it once, at
// its next reading, before it gives the time. Only one goroutine may read it
// while atNextReading is set.
type hookClock struct {
	testClock
	atNextReading func()
}

func (c *hookClock) now() time.Time {
	if hook := c.atNextReading; hook != nil {
		c.atNextReading = nil
		hook()
	}
	return c.testClock.now()
}

// statesIn returns ingest.state's value for each state, by the state's name,
// failing the test unless metrics hold it as a gauge with the state attribute
// alone on each series.
func statesIn(t *testing.T, metrics []metricdata.Metrics) map[string]float64 {
	t.Helper()
	return valuesIn(t, metrics, "ingest.state", "gauge", "state")
}

// valuesIn returns the value of each series of the metric of metrics called
// name, by the value of its one attribute, key, failing the test unless the
// metric comes from an instrument of kind, as readMetric names it, with key
// alone on each series.
func valuesIn(t *testing.T, metrics []metricdata.Metrics, name, kind string, key attribute.Key) map[string]float64 {
	t.Helper()
	got, points := readMetric(t, findMetric(t, metrics, name))
	if got != kind {
		t.Errorf("%s is a %s, want a %s", name, got, kind)
	}
	values := make(map[string]float64, len(points))
	for _, p := range points {
		value, ok := p.attrs.Value(key)
		if !ok || p.attrs.Len() != 1 {
			t.Fatalf("a %s series has the attributes %s, want %s alone", name, p.attrs.Encoded(attribute.DefaultEncoder()), key)
		}
		values[value.AsString()] = p.value
	}
	return values
}

// onlyState returns what ingest.state reports while the service is in want: 1
// for it, and 0 for each other state.
func onlyState(want ingestState) map[string]float64 {
	states := make(map[string]float64, stateCount)
	for s := range stateCount {
		states[s.String()] = 0
	}
	states[want.String()] = 1
	return states
}

// requireState fails the test unless ingest.state, in what reader holds,
// reports want, and has no other series.
func requireState(t *testing.T, reader *sdkmetric.ManualReader, want ingestState) {
	t.Helper()
	if got := statesIn(t, collect(t, reader)); !maps.Equal(got, onlyState(want)) {
		t.Errorf("ingest.state reports %v, want %v", got, onlyState(want))
	}
}

// awaitState waits until ingest.state, in what reader holds, reports want, as
// requireState checks, failing the test if it doesn't within waitTimeout.
func awaitState(t *testing.T, reader *sdkmetric.ManualReader, want ingestState) {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for !maps.Equal(statesIn(t, collect(t, reader)), onlyState(want)) {
		if time.Now().After(deadline) {
			t.Fatalf("ingest.state didn't report %s alone within %v", want, waitTimeout)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// serveMeasured runs serve on ln in a new goroutine, storing through sink and
// recording in instruments, and sends its outcome on the channel it returns.
func serveMeasured(ctx context.Context, ln net.Listener, sink Sink, instruments opsInstruments) <-chan serveOutcome {
	served := make(chan serveOutcome, 1)
	go func() {
		totals, err := serve(ctx, ln, sink, discardLogger(), serveOptions{shutdownWait: waitTimeout, instruments: instruments})
		served <- serveOutcome{totals, err}
	}()
	return served
}

// Each state has the name ingest.state's state attribute, the dashboard and
// the README give it, spelled out rather than taken from String, so swapping
// two names fails here; a value that's no state is named by its number.
func TestIngestStateNamesEachState(t *testing.T) {
	for _, c := range []struct {
		state ingestState
		want  string
	}{
		{stateStarting, "starting"},
		{stateReady, "ready"},
		{stateDegraded, "degraded"},
		{stateStopping, "stopping"},
		{stateFailed, "failed"},
		{stateAborted, "aborted"},
		{ingestState(7), "ingestState(7)"},
	} {
		if got := c.state.String(); got != c.want {
			t.Errorf("ingestState(%d).String() = %q, want %q", int32(c.state), got, c.want)
		}
	}
}

// New ops instruments report starting alone: the state the service is in
// until it serves.
func TestNewOpsInstrumentsReportStartingAlone(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	newTestOpsInstruments(t, reader, time.Now)
	requireState(t, reader, stateStarting)
}

// A service that serves, and has served nothing, reports ready, at 1, and
// each other state at 0, while the request metrics have no series yet.
func TestServeReportsReadyBeforeAnyRequest(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	instruments := newTestOpsInstruments(t, reader, time.Now)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	served := serveMeasured(ctx, listenLocal(t), &memorySink{}, instruments)

	awaitState(t, reader, stateReady)
	if slices.ContainsFunc(collect(t, reader), func(m metricdata.Metrics) bool { return m.Name == "http.server.request.duration" }) {
		t.Error("http.server.request.duration has series before any request, want none")
	}
	cancel()
	if out := within(t, served, "serve to return"); out.err != nil {
		t.Fatalf("serve: %v", out.err)
	}
}

// serveUntilDone marks the service ready before it starts serving, so no
// request is answered while the service still reports starting. Its start
// reads the state on serveUntilDone's goroutine, as serving starts: read any
// later, as by a request, it's ready in either order.
func TestServeUntilDoneMarksReadyBeforeItStartsServing(t *testing.T) {
	state := newServiceState(time.Now)
	atStart := make(chan ingestState, 1)
	start := func(serve func()) {
		atStart <- ingestState(state.phase.Load())
		goServe(serve)
	}
	ln := listenLocal(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	errc := make(chan error, 1)
	go func() {
		errc <- serveUntilDone(ctx, &http.Server{ReadHeaderTimeout: waitTimeout}, ln, waitTimeout, state, start)
	}()

	// Times out if serveUntilDone serves without calling start.
	if got := within(t, atStart, "serveUntilDone to start serving"); got != stateReady {
		t.Errorf("the state as serving starts = %v, want %v", got, stateReady)
	}
	cancel()
	if err := within(t, errc, "serveUntilDone"); err != nil {
		t.Errorf("serveUntilDone: %v", err)
	}
}

// A batch the sink stores leaves the service ready: only a failed sink write
// makes it degraded.
func TestServeReportsReadyAfterAStoredBatch(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	instruments := newTestOpsInstruments(t, reader, time.Now)
	ln := listenLocal(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	served := serveMeasured(ctx, ln, &memorySink{}, instruments)

	local := ln.Addr().String()
	if got := sendBatch(t, http.MethodPost, "http://"+local+eventsRoute, local, testBatch(testEvent("task_completed", 1))); got != http.StatusOK {
		t.Fatalf("POST with the sink storing: status %d, want 200", got)
	}
	// The writer would mark a failure before it answers.
	requireState(t, reader, stateReady)
	cancel()
	if out := within(t, served, "serve to return"); out.err != nil {
		t.Fatalf("serve: %v", out.err)
	}
}

// afterAFailedWrite serves through a sink whose every write fails, with the
// ops metrics timed by clock and collected by a ManualReader, sends one batch,
// which fails, and then calls check with the reader before serve stops.
func afterAFailedWrite(t *testing.T, clock *testClock, check func(*sdkmetric.ManualReader)) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	instruments := newTestOpsInstruments(t, reader, clock.now)
	ln := listenLocal(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	served := serveMeasured(ctx, ln, &memorySink{failWith: errors.New("fake sink failure")}, instruments)

	local := ln.Addr().String()
	if got := sendBatch(t, http.MethodPost, "http://"+local+eventsRoute, local, testBatch(testEvent("task_completed", 1))); got != http.StatusInternalServerError {
		t.Fatalf("POST with the sink failing: status %d, want 500", got)
	}
	// The writer marks the failure before it answers.
	check(reader)
	cancel()
	if out := within(t, served, "serve to return"); out.err != nil {
		t.Fatalf("serve: %v", out.err)
	}
}

// A failed sink write makes the service report degraded at the next
// collection, and for 60 s after it, by the clock the instruments are given;
// then, with no failure since, it reports ready again.
func TestServeReportsDegradedForAMinuteAfterAFailedWrite(t *testing.T) {
	var clock testClock
	afterAFailedWrite(t, &clock, func(reader *sdkmetric.ManualReader) {
		requireState(t, reader, stateDegraded)
		// The requirement's 60 s, spelled out rather than taken from
		// degradedFor, so a change to the constant fails here.
		clock.advance(60*time.Second - time.Nanosecond)
		requireState(t, reader, stateDegraded)
		clock.advance(time.Nanosecond)
		requireState(t, reader, stateReady)
	})
}

// The first collection after a failed sink write reports degraded, however
// late it comes: here 110 s after it, as when the export interval is 120 s
// and the write failed 10 s after an export. The next, with no failure since,
// reports ready.
func TestServeReportsAFailedWriteInTheNextCollectionHoweverLate(t *testing.T) {
	var clock testClock
	afterAFailedWrite(t, &clock, func(reader *sdkmetric.ManualReader) {
		clock.advance(110 * time.Second)
		requireState(t, reader, stateDegraded)
		requireState(t, reader, stateReady)
	})
}

// A failed sink write counted while a collection works out the state, after
// it has read the count, is left for the next collection, which reports
// degraded however late it comes.
func TestOpsMetricsReportAFailureCountedDuringACollectionInTheNext(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	var clock hookClock
	// ingest.state alone, so the hook can run only in its callback.
	state := newServiceState(clock.now)
	if err := registerStateMetric(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), state); err != nil {
		t.Fatalf("registerStateMetric: %v", err)
	}
	state.markReady()
	state.markWriteFailed()
	// The state reads the clock only once it has read the count, so this
	// failure is counted in between.
	clock.atNextReading = state.markWriteFailed
	requireState(t, reader, stateDegraded)
	// Both failures are out of the window, so only the one left over keeps
	// the service degraded.
	clock.advance(110 * time.Second)
	requireState(t, reader, stateDegraded)
	requireState(t, reader, stateReady)
}

// The writer marks a failed sink write before it answers, so the service
// reports degraded by the time the client hears of the failure: the mark's
// reading of the clock, on the writer's goroutine, records whether the answer
// was sent already.
func TestWriterMarksAFailedWriteBeforeItAnswers(t *testing.T) {
	var clock hookClock
	w := newWriter(&memorySink{failWith: errors.New("fake sink failure")}, discardLogger(), unmeasured().writes, newServiceState(clock.now))
	ctx, cancel := context.WithCancel(t.Context())
	go w.run(ctx)
	defer func() {
		cancel()
		within(t, w.done, "the writer to stop")
	}()

	reply := make(chan writeReply, 1)
	answeredFirst := make(chan bool, 1)
	// Set before the request is handed over, which orders it before the
	// writer goroutine reads the clock.
	clock.atNextReading = func() { answeredFirst <- len(reply) == 1 }
	select {
	case w.requests <- writeRequest{entries: entriesAt(t, testNow(), testEvent("task_completed", 1)), reply: reply}:
	case <-time.After(waitTimeout):
		t.Fatal("timed out handing the batch to the writer")
	}
	// What the mark found, before the answer is taken: once it is, the reply
	// is empty again whichever came first.
	if within(t, answeredFirst, "the failed write to be marked") {
		t.Error("the writer answered before it marked the failed write, want it marked first")
	}
	if r := within(t, reply, "the answer"); !errors.Is(r.err, errStoreFailed) {
		t.Errorf("the answer's error = %v, want errStoreFailed", r.err)
	}
}

// A failed sink write the writer goroutine marks reaches ingest.state's
// callback, which collections run on another goroutine, with nothing else
// ordering the two: under -race, this fails if a field they share isn't
// atomic.
func TestServiceStateTakesFailedWritesFromAnotherGoroutine(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	state := newTestOpsInstruments(t, reader, time.Now).state
	state.markReady()
	marked := make(chan struct{})
	go func() {
		defer close(marked)
		for range 1000 {
			state.markWriteFailed()
		}
	}()
	for range 100 {
		collect(t, reader)
	}
	within(t, marked, "the failed writes to be marked")
	requireState(t, reader, stateDegraded)
}

// Stopping wins over a failed write: a service whose writes fail, as when its
// database is down, and which is then stopped, reports stopping alone.
func TestOpsMetricsReportStoppingOverAFailedWrite(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	state := newTestOpsInstruments(t, reader, time.Now).state
	state.markReady()
	state.markWriteFailed()
	state.markStopping()
	requireState(t, reader, stateStopping)
}

// Once the service's shutdown has started, while a batch in flight holds it,
// the service reports stopping.
func TestServeReportsStoppingOnceItsShutdownStarts(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	instruments := newTestOpsInstruments(t, reader, time.Now)
	sink := newBlockingSink()
	ln := listenLocal(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	served := serveMeasured(ctx, ln, sink, instruments)

	body := gzipped(t, jsonOf(t, testBatch(testEvent("task_completed", 1))))
	status := make(chan int, 1)
	go func() { status <- postStatus(t, "http://"+ln.Addr().String()+eventsRoute, body) }()
	within(t, sink.entered, "the write")
	cancel()
	awaitState(t, reader, stateStopping)
	release(t, sink)

	if got := within(t, status, "the answer"); got != http.StatusOK {
		t.Errorf("POST in flight at shutdown: status %d, want 200", got)
	}
	if out := within(t, served, "serve to return"); out.err != nil {
		t.Fatalf("serve: %v", out.err)
	}
}

// lastValues is a metrics exporter that keeps what ingest.state and
// ingest.shutdown.errors reported in the last export it was given. Its Export
// reads the export with the test's helpers, so only the test's goroutine may
// call it, as a periodic reader's Shutdown does.
type lastValues struct {
	t              *testing.T
	states         map[string]float64
	shutdownErrors map[string]float64
}

func (*lastValues) Temporality(kind sdkmetric.InstrumentKind) metricdata.Temporality {
	return sdkmetric.DefaultTemporalitySelector(kind)
}

func (*lastValues) Aggregation(kind sdkmetric.InstrumentKind) sdkmetric.Aggregation {
	return sdkmetric.DefaultAggregationSelector(kind)
}

// Export keeps ingest.state's and ingest.shutdown.errors' values from rm,
// which the reader reuses once it returns.
func (e *lastValues) Export(_ context.Context, rm *metricdata.ResourceMetrics) error {
	metrics := opsScopeMetrics(e.t, rm)
	e.states = statesIn(e.t, metrics)
	e.shutdownErrors = shutdownErrorsIn(e.t, metrics)
	return nil
}

func (*lastValues) ForceFlush(context.Context) error { return nil }

func (*lastValues) Shutdown(context.Context) error { return nil }

// requireLastValues fails the test unless, in the last values a test has read,
// states, from ingest.state, reports want, and errs, from
// ingest.shutdown.errors, counts each of counted once and every other kind at
// 0.
func requireLastValues(t *testing.T, states, errs map[string]float64, want ingestState, counted ...shutdownErrorKind) {
	t.Helper()
	if !maps.Equal(states, onlyState(want)) {
		t.Errorf("the last values' ingest.state reports %v, want %v", states, onlyState(want))
	}
	if wantErrs := shutdownErrorsCounted(counted...); !maps.Equal(errs, wantErrs) {
		t.Errorf("the last values' ingest.shutdown.errors counts %v, want %v", errs, wantErrs)
	}
}

// lastValuesMetrics returns ops metrics that export to exporter only as they
// stop, every lastExportOnly, so the one export is the last, which stop makes
// as it shuts the provider down, on its caller's goroutine.
func lastValuesMetrics(t *testing.T, exporter sdkmetric.Exporter) opsMetrics {
	t.Helper()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewPeriodicReader(exporter, sdkmetric.WithInterval(lastExportOnly))))
	instruments, err := newOpsInstruments(mp, time.Now, lastExportOnly)
	if err != nil {
		t.Fatalf("newOpsInstruments: %v", err)
	}
	return opsMetrics{instruments: instruments, export: mp, transport: newStatusTransport(nil)}
}

// The last values the service sends, as it stops, report aborted if a signal
// stopped its run, its context done, and failed with no signal, whether or
// not the run returned an error: one that ends with no error and no signal is
// one a panic or runtime.Goexit unwinds, since run returns nil only once its
// context is done. They do so whatever state the run had reached:
// still starting, as when its sink fails to open; still ready, so stop doesn't
// rely on serveUntilDone having marked it; ready after a failed write, as when
// its database went down; or stopping, once its shutdown started, which ends
// aborted even when requests outlast the wait for them or the sink fails to
// close. An error with no mark is counted as other in
// ingest.shutdown.errors, and only after a signal.
func TestOpsMetricsStopSendsHowTheRunEndedInTheLastValues(t *testing.T) {
	errRun := errors.New("fake run failure")
	reached := []struct {
		desc string
		// mark moves the service's state on before it stops.
		mark func(*serviceState)
	}{
		{"starting", func(*serviceState) {}},
		{"ready", (*serviceState).markReady},
		{"ready after a failed write", func(s *serviceState) {
			s.markReady()
			s.markWriteFailed()
		}},
		{"stopping", func(s *serviceState) {
			s.markReady()
			s.markStopping()
		}},
	}
	ended := []struct {
		desc string
		// ctx returns the run's context as the run returns.
		ctx    func(*testing.T) context.Context
		runErr error
		want   ingestState
		// counted are the kinds ingest.shutdown.errors counts.
		counted []shutdownErrorKind
	}{
		{"ended with no error and no signal, as a panic or runtime.Goexit leaves it", (*testing.T).Context, nil, stateFailed, nil},
		{"returned an error with no signal", (*testing.T).Context, errRun, stateFailed, nil},
		{"was stopped by a signal and returned no error", signalledContext, nil, stateAborted, nil},
		{"was stopped by a signal and returned an error", signalledContext, errRun, stateAborted, []shutdownErrorKind{kindOther}},
	}
	for _, r := range reached {
		for _, e := range ended {
			t.Run(r.desc+", then the run "+e.desc, func(t *testing.T) {
				exporter := &lastValues{t: t}
				metrics := lastValuesMetrics(t, exporter)
				r.mark(metrics.instruments.state)
				metrics.stop(e.ctx(t), discardLogger(), e.runErr)

				requireLastValues(t, exporter.states, exporter.shutdownErrors, e.want, e.counted...)
			})
		}
	}
}

// signalledDuringStop is a run's context that a signal reaches as stop reads
// it: its Err is nil the first time it's called, and context.Canceled each
// time after.
type signalledDuringStop struct {
	context.Context
	read bool
}

func (c *signalledDuringStop) Err() error {
	if !c.read {
		c.read = true
		return nil
	}
	return context.Canceled
}

// A signal that comes while stop runs, here just after stop first reads the
// run's context, leaves the last values agreeing with each other: aborted
// with the run's error counted as other, or failed with nothing counted,
// whichever stop's one reading found, never failed with other counted.
func TestOpsMetricsStopSendsAStateAndCountsThatAgreeWhenASignalComesDuringIt(t *testing.T) {
	exporter := &lastValues{t: t}
	metrics := lastValuesMetrics(t, exporter)
	metrics.stop(&signalledDuringStop{Context: t.Context()}, discardLogger(), errors.New("fake run failure"))

	want, counted := stateFailed, []shutdownErrorKind(nil)
	if exporter.states[stateAborted.String()] == 1 {
		want, counted = stateAborted, []shutdownErrorKind{kindOther}
	}
	requireLastValues(t, exporter.states, exporter.shutdownErrors, want, counted...)
}

// When serving fails, here on a listener already closed, serve returns the
// failure, and stop, given that error as run gives it, with no signal, sends
// failed in the last values, and counts no error of the shutdown. That
// serveUntilDone marks failed itself is
// TestServeUntilDoneClosesTheServerWhenServingFails's to check, and that run
// gives stop its error is
// TestRunReportsFailedWhenItCantListenAndItsSinkFailsToClose's.
func TestOpsMetricsReportAServeFailureInTheLastValues(t *testing.T) {
	exporter := &lastValues{t: t}
	metrics := lastValuesMetrics(t, exporter)
	ln := listenLocal(t)
	if err := ln.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	_, err := serve(t.Context(), ln, &memorySink{}, discardLogger(), serveOptions{shutdownWait: waitTimeout, instruments: metrics.instruments})
	if !errors.Is(err, net.ErrClosed) {
		t.Fatalf("serve on a closed listener = %v, want the serve failure", err)
	}
	metrics.stop(t.Context(), discardLogger(), err)

	requireLastValues(t, exporter.states, exporter.shutdownErrors, stateFailed)
}

// A run whose sink can't open, as when its database is down, with no signal,
// returns the sink's error, and its one export, made as it ends, reports
// failed, and no error of its shutdown: the open's error is why it failed.
func TestRunReportsFailedWhenItsSinkCantOpen(t *testing.T) {
	clearResourceEnv(t)
	rcv := startOTLPReceiver(t, http.StatusOK)
	errDown := errors.New("fake: the database is down")
	open := func(string) (SinkCloser, error) { return nil, errDown }
	if err := run(t.Context(), commandArgs(t, plainRun(t, rcv)), discardLogger(), open, opsDeps{flushTimeout: testFlushTimeout}); !errors.Is(err, errDown) {
		t.Fatalf("Run with its sink failing to open = %v, want the sink's error", err)
	}

	// Run has returned, so its last export has been taken.
	requireLastExport(t, rcv.received, stateFailed)
}

// A run whose sink is still opening when a signal comes, as a Postgres or
// ClickHouse connection can be, returns the open's error, cut off by the
// signal, and its one export reports aborted, counting the error as other.
func TestRunReportsAbortedWhenASignalCutsOffItsSinksOpen(t *testing.T) {
	clearResourceEnv(t)
	rcv := startOTLPReceiver(t, http.StatusOK)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	open := func(string) (SinkCloser, error) {
		// The signal comes while the sink opens, and the open heeds it, as
		// postgres.Open and clickhouse.Open heed their context.
		cancel()
		return nil, fmt.Errorf("fake: connect: %w", ctx.Err())
	}
	if err := run(ctx, commandArgs(t, plainRun(t, rcv)), discardLogger(), open, opsDeps{flushTimeout: testFlushTimeout}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run with its sink's open cut off = %v, want the open's error", err)
	}

	// Run has returned, so its last export has been taken.
	requireLastExport(t, rcv.received, stateAborted, kindOther)
}

// closeFailingSink is a sink whose Close fails with err.
type closeFailingSink struct {
	memorySink
	err error
}

func (s *closeFailingSink) Close() error { return s.err }

// A run that a signal stops, here as soon as it's started, and whose sink
// then fails to close, returns the sink's error, its text as it was, and its
// last export reports aborted, counting the failed close as sink_close.
func TestRunReportsAbortedWhenItsSinkFailsToCloseAfterASignal(t *testing.T) {
	clearResourceEnv(t)
	rcv := startOTLPReceiver(t, http.StatusOK)
	errClose := errors.New("fake: the sink can't close")
	open := func(string) (SinkCloser, error) { return &closeFailingSink{err: errClose}, nil }
	err := run(signalledContext(t), commandArgs(t, plainRun(t, rcv)), discardLogger(), open, opsDeps{flushTimeout: testFlushTimeout})
	if !errors.Is(err, errClose) || err.Error() != errClose.Error() {
		t.Fatalf("Run with its sink failing to close = %v, want the sink's error, as it is", err)
	}

	// Run has returned, so its last export has been taken.
	requireLastExport(t, rcv.received, stateAborted, kindSinkClose)
}

// A run that can't listen, here on a port already in use, with no signal, and
// whose sink then fails to close, returns both errors, and its one export
// reports failed. It counts the failed close as sink_close, as it does with
// or without a signal, and the listen error as no error of the shutdown.
func TestRunReportsFailedWhenItCantListenAndItsSinkFailsToClose(t *testing.T) {
	clearResourceEnv(t)
	rcv := startOTLPReceiver(t, http.StatusOK)
	held := listenLocal(t)
	t.Cleanup(func() {
		if err := held.Close(); err != nil {
			t.Errorf("close the held listener: %v", err)
		}
	})
	errClose := errors.New("fake: the sink can't close")
	open := func(string) (SinkCloser, error) { return &closeFailingSink{err: errClose}, nil }
	args := []string{"-port", strconv.Itoa(boundPort(held)), "-data", t.TempDir(), "-" + opsConfigFlag, plainRun(t, rcv).config}
	err := run(t.Context(), args, discardLogger(), open, opsDeps{flushTimeout: testFlushTimeout})
	if opErr, ok := errors.AsType[*net.OpError](err); !ok || opErr.Op != "listen" || !errors.Is(err, errClose) {
		t.Fatalf("Run on a port in use with its sink failing to close = %v, want the listen error and the sink's", err)
	}

	// Run has returned, so its last export has been taken.
	requireLastExport(t, rcv.received, stateFailed, kindSinkClose)
}

// A run stopped once it has served, as Ctrl+C stops it, returns no error, and
// its last export reports aborted, with no error of its shutdown counted.
func TestRunReportsAbortedWhenStoppedAfterServing(t *testing.T) {
	clearResourceEnv(t)
	rcv := startOTLPReceiver(t, http.StatusOK)
	stop := runServingABatch(t, io.Discard, plainRun(t, rcv))
	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}

	requireLastExport(t, rcv.received, stateAborted)
}

// panicValue is what a test's fake panics with: a type of the tests' own, so
// a test knows the panic that reaches it is the one it made.
type panicValue string

// runPanickingInItsSinksOpen runs the command with the context ctx makes,
// sending its ops metrics to rcv, through a sink whose open panics with bug,
// as a bug on Run's own goroutine would, and returns what run panicked with,
// or, if it returned, nil and its error.
func runPanickingInItsSinksOpen(t *testing.T, ctx func(*testing.T) context.Context, rcv otlpReceiver, bug panicValue) (panicked any, err error) {
	t.Helper()
	open := func(string) (SinkCloser, error) { panic(bug) }
	args := commandArgs(t, plainRun(t, rcv))
	defer func() { panicked = recover() }()
	return nil, run(ctx(t), args, discardLogger(), open, opsDeps{flushTimeout: testFlushTimeout})
}

// A panic on Run's own goroutine with no signal, here in the sink's open,
// reaches Run's caller with its own value, so nothing on the way recovers it,
// and the deferred stop sends the last values as the panic unwinds the run:
// failed, as for any run that ends with no signal, and no error of the
// shutdown counted, since a panic isn't an error the run returns.
func TestRunReportsFailedWhenItPanicsWithNoSignal(t *testing.T) {
	clearResourceEnv(t)
	rcv := startOTLPReceiver(t, http.StatusOK)
	bug := panicValue("fake: a bug in the sink's open")
	if p, err := runPanickingInItsSinksOpen(t, (*testing.T).Context, rcv, bug); p != bug {
		t.Fatalf("Run with its sink's open panicking with %q panicked with %v and returned %v, want the panic as it was", bug, p, err)
	}

	// The panic has unwound Run, so its last export has been taken.
	requireLastExport(t, rcv.received, stateFailed)
}

// A panic on Run's own goroutine after a signal, here in the sink's open with
// the run's context already done, as a signal leaves it, reaches Run's caller
// with its own value, and the last values report aborted, as every run a
// signal stopped ends, with no error of the shutdown counted.
func TestRunReportsAbortedWhenItPanicsAfterASignal(t *testing.T) {
	clearResourceEnv(t)
	rcv := startOTLPReceiver(t, http.StatusOK)
	bug := panicValue("fake: a bug in the sink's open, after a signal")
	if p, err := runPanickingInItsSinksOpen(t, signalledContext, rcv, bug); p != bug {
		t.Fatalf("Run with its sink's open panicking with %q panicked with %v and returned %v, want the panic as it was", bug, p, err)
	}

	// The panic has unwound Run, so its last export has been taken.
	requireLastExport(t, rcv.received, stateAborted)
}

// requireLastExport fails the test unless the last of the exports received so
// far reports want in ingest.state, and counts in ingest.shutdown.errors each
// of counted once and every other kind at 0, as requireLastValues checks. The
// receiver keeps only the first few exports, so the run must be one that
// exports only as it ends, as plainRun's does.
func requireLastExport(t *testing.T, received <-chan otlpRequest, want ingestState, counted ...shutdownErrorKind) {
	t.Helper()
	if len(received) == 0 {
		t.Fatal("no export received, want the last values")
	}
	var last otlpRequest
	for len(received) > 0 {
		last = <-received
	}
	requireLastValues(t, exportedStates(t, last.body), exportedShutdownErrors(t, last.body), want, counted...)
}
