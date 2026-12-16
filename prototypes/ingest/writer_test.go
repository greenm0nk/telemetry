package ingest

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
)

// waitTimeout bounds each wait in these tests, so a broken handover fails the
// test instead of hanging it.
const waitTimeout = 10 * time.Second

// blockingSink holds each Write until the test releases it. A Write sends on
// entered when it starts and waits on release. Then it fails with fail if
// that's set, or keeps the records and sends its context's error on written.
// Like any Sink, it returns when its context is cancelled. The test sets fail
// before the release, which orders it before the Write reads it.
type blockingSink struct {
	entered chan struct{}
	release chan struct{}
	written chan error
	fail    error
	records []Record
}

func newBlockingSink() *blockingSink {
	return &blockingSink{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		// Room for every write a test makes, so a write never waits to report.
		written: make(chan error, 8),
	}
}

func (s *blockingSink) Write(ctx context.Context, records []Record) error {
	select {
	case s.entered <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-s.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	if s.fail != nil {
		return s.fail
	}
	s.records = append(s.records, records...)
	s.written <- ctx.Err()
	return nil
}

// within returns the next value from ch, failing the test if none comes
// within waitTimeout.
func within[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	var v T
	select {
	case v = <-ch:
	case <-time.After(waitTimeout):
		t.Fatalf("timed out waiting for %s", what)
	}
	return v
}

// release lets the write waiting in s finish.
func release(t *testing.T, s *blockingSink) {
	t.Helper()
	select {
	case s.release <- struct{}{}:
	case <-time.After(waitTimeout):
		t.Fatal("timed out releasing the sink: no write was waiting")
	}
}

// stopWithin stops a writer, failing the test if it doesn't stop within
// waitTimeout.
func stopWithin(t *testing.T, stop func()) {
	t.Helper()
	stopped := make(chan struct{})
	go func() {
		stop()
		close(stopped)
	}()
	within(t, stopped, "the writer to stop")
}

// entriesAt returns events as entries of a batch ingested at at.
func entriesAt(t *testing.T, at time.Time, events ...envelope.Event) []entry {
	t.Helper()
	entries, err := newEntries(testBatch(events...), at, prototypeRegistry())
	if err != nil {
		t.Fatalf("newEntries: %v", err)
	}
	return entries
}

// addInBackground calls w.add with ctx in a new goroutine and sends its error
// on the channel it returns.
func addInBackground(ctx context.Context, w *writer, entries []entry) <-chan error {
	errc := make(chan error, 1)
	go func() {
		_, err := w.add(ctx, entries)
		errc <- err
	}()
	return errc
}

// grouped is a test sink that writes through Sink and asks the writer to
// group batches as grouping says.
type grouped struct {
	Sink
	grouping Grouping
}

func (s grouped) Grouping() Grouping { return s.grouping }

// handOver hands entries to w as add does, and returns the channel its answer
// comes on. It returns once the writer has taken them.
func handOver(t *testing.T, w *writer, entries []entry) <-chan writeReply {
	t.Helper()
	reply := make(chan writeReply, 1)
	select {
	case w.requests <- writeRequest{entries: entries, reply: reply}:
	case <-time.After(waitTimeout):
		t.Fatal("timed out handing the batch to the writer")
	}
	return reply
}

// startWriterWithWaiting starts a writer on sink with batches already waiting
// for it, in order, as handlers blocked on handing theirs over would be, and
// returns it with each batch's answer channel. It runs until the test ends.
func startWriterWithWaiting(t *testing.T, sink Sink, batches ...[]entry) (*writer, []<-chan writeReply) {
	t.Helper()
	w := newWriter(sink, discardLogger(), unmeasured().writes, newServiceState(time.Now))
	// Room for every batch, so all are waiting before the writer runs.
	w.requests = make(chan writeRequest, len(batches))
	replies := make([]<-chan writeReply, len(batches))
	for i, entries := range batches {
		reply := make(chan writeReply, 1)
		w.requests <- writeRequest{entries: entries, reply: reply}
		replies[i] = reply
	}
	runWriter(t, w)
	return w, replies
}

// requireAnswers fails the test unless each of replies brings its result in
// want, with no error, within waitTimeout.
func requireAnswers(t *testing.T, replies []<-chan writeReply, want []envelope.Result) {
	t.Helper()
	for i, reply := range replies {
		if r := within(t, reply, "an answer"); r.err != nil || r.result != want[i] {
			t.Errorf("answer %d = %+v, %v; want %+v", i, r.result, r.err, want[i])
		}
	}
}

// A handler whose request ends while the writer is busy gives up without
// handing its batch over.
func TestWriterAddGivesUpWhileTheWriterIsBusy(t *testing.T) {
	sink := newBlockingSink()
	w, _ := startWriter(t, sink, discardLogger())
	first := addInBackground(t.Context(), w, entriesAt(t, testNow(), testEvent("task_completed", 1)))
	within(t, sink.entered, "the first write")

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := w.add(ctx, entriesAt(t, testNow(), testEvent("task_completed", 2)))
	if !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "hand batch to writer") {
		t.Errorf("add with a cancelled context = %v, want a cancellation while handing the batch to the writer", err)
	}
	release(t, sink)
	if err := within(t, first, "the first add"); err != nil {
		t.Errorf("first add = %v, want nil", err)
	}
}

// A handler that gives up after the writer took its batch leaves the answer in
// the reply's one slot, so the writer carries on and still stops.
func TestWriterAnswersAfterAHandlerGivesUp(t *testing.T) {
	sink := newBlockingSink()
	w, stop := startWriter(t, sink, discardLogger())
	ctx, cancel := context.WithCancel(t.Context())
	gaveUp := addInBackground(ctx, w, entriesAt(t, testNow(), testEvent("task_completed", 1)))
	within(t, sink.entered, "the first write")
	cancel()
	err := within(t, gaveUp, "the first add")
	if !errors.Is(err, context.Canceled) || !errors.Is(err, errAnswerLost) || !strings.Contains(err.Error(), "wait for writer") {
		t.Errorf("add cancelled during the write = %v, want a cancellation while waiting for the writer", err)
	}
	release(t, sink)

	second := entriesAt(t, testNow(), testEvent("task_completed", 2))
	results := make(chan envelope.Result, 1)
	go func() {
		result, err := w.add(t.Context(), second)
		if err != nil {
			t.Errorf("second add: %v", err)
		}
		results <- result
	}()
	within(t, sink.entered, "the second write")
	release(t, sink)
	if got, want := within(t, results, "the second add"), (envelope.Result{Accepted: 1}); got != want {
		t.Errorf("second add = %+v, want %+v", got, want)
	}
	stopWithin(t, stop)
	if len(sink.records) != 2 {
		t.Errorf("sink holds %d records, want 2", len(sink.records))
	}
}

// The sink writes under the writer's context, so a handler giving up doesn't
// cut off a write already under way.
func TestWriterFinishesAWriteAfterTheHandlerGivesUp(t *testing.T) {
	sink := newBlockingSink()
	w, stop := startWriter(t, sink, discardLogger())
	ctx, cancel := context.WithCancel(t.Context())
	gaveUp := addInBackground(ctx, w, entriesAt(t, testNow(), testEvent("task_completed", 1)))
	within(t, sink.entered, "the write")
	cancel()
	if err := within(t, gaveUp, "the add to give up"); !errors.Is(err, context.Canceled) {
		t.Errorf("add cancelled during the write = %v, want a cancellation", err)
	}
	release(t, sink)
	if err := within(t, sink.written, "the write to finish"); err != nil {
		t.Errorf("the sink's context ended with the request's: %v, want it live", err)
	}
	stopWithin(t, stop)
	if len(sink.records) != 1 {
		t.Errorf("sink holds %d records, want 1", len(sink.records))
	}
}

// storeStep is one batch for a ledger: its events, how long after testNow it
// was ingested, and the answer it should get.
type storeStep struct {
	after  time.Duration
	events []envelope.Event
	want   envelope.Result
}

// storeOne stores one batch's entries through l, as a group of its own.
func storeOne(ctx context.Context, l *ledger, sink Sink, entries []entry) (envelope.Result, error) {
	results, err := l.store(ctx, sink, [][]entry{entries})
	if err != nil {
		return envelope.Result{}, err
	}
	return results[0], nil
}

// requireSteps stores each step's batch through l in turn, failing the test
// unless each gets its answer and leaves l remembering at most its limit plus
// the batch's events: the cap is checked before each batch.
func requireSteps(t *testing.T, l *ledger, sink Sink, steps []storeStep) {
	t.Helper()
	for i, step := range steps {
		got, err := storeOne(t.Context(), l, sink, entriesAt(t, testNow().Add(step.after), step.events...))
		if err != nil {
			t.Fatalf("store %d, after %v: %v", i, step.after, err)
		}
		if got != step.want {
			t.Errorf("store %d, after %v = %+v, want %+v", i, step.after, got, step.want)
		}
		if remembered, most := len(l.recent.hourOf), l.recent.limit+len(step.events); remembered > most {
			t.Errorf("store %d, after %v: ledger remembers %d events, want at most %d", i, step.after, remembered, most)
		}
	}
}

// An event is a duplicate for at least dedupWindow of ingest time, plus the
// slack, and is stored again once that has passed.
func TestLedgerForgetsIDsAfterTheWindow(t *testing.T) {
	sink := &memorySink{}
	l := newLedger(maxRememberedIDs)
	a := []envelope.Event{testEvent("task_completed", 1)}
	requireSteps(t, &l, sink, []storeStep{
		{0, a, envelope.Result{Accepted: 1}},
		{47 * time.Hour, a, envelope.Result{Duplicates: 1}},
		{dedupWindow, a, envelope.Result{Duplicates: 1}},
		{dedupWindow + reorderSlack, a, envelope.Result{Duplicates: 1}},
		{dedupWindow + reorderSlack + 2*time.Hour, a, envelope.Result{Accepted: 1}},
	})
	if len(sink.records) != 2 {
		t.Errorf("sink holds %d records, want 2", len(sink.records))
	}
}

// Handlers stamp ingested_at before the writer takes their batch, so a batch
// stamped earlier can arrive after one stamped later. The slack keeps the hour
// it still needs.
func TestLedgerToleratesBatchesArrivingOutOfStampOrder(t *testing.T) {
	l := newLedger(maxRememberedIDs)
	a, b := testEvent("task_completed", 1), testEvent("task_completed", 2)
	requireSteps(t, &l, &memorySink{}, []storeStep{
		{0, []envelope.Event{a}, envelope.Result{Accepted: 1}},
		{dedupWindow + time.Hour, []envelope.Event{b}, envelope.Result{Accepted: 1}},
		// Stamped half an hour before the batch above, and stored after it.
		{dedupWindow + 30*time.Minute, []envelope.Event{a}, envelope.Result{Duplicates: 1}},
	})
}

// Past the cap, whole hours are forgotten, oldest first, so memory stays
// bounded however fast events come; what's still inside both the window and
// the cap stays a duplicate.
func TestLedgerForgetsTheOldestHoursPastTheCap(t *testing.T) {
	const limit = 3
	sink := &memorySink{}
	l := newLedger(limit)
	a1, a2 := testEvent("task_completed", 1), testEvent("task_completed", 2)
	b1, b2 := testEvent("task_completed", 3), testEvent("task_completed", 4)
	c := testEvent("task_completed", 5)
	requireSteps(t, &l, sink, []storeStep{
		{0, []envelope.Event{a1, a2}, envelope.Result{Accepted: 2}},
		{time.Hour, []envelope.Event{b1, b2}, envelope.Result{Accepted: 2}},
		// Four remembered, over the cap: the first hour goes.
		{2 * time.Hour, []envelope.Event{c}, envelope.Result{Accepted: 1}},
		{2 * time.Hour, []envelope.Event{b1}, envelope.Result{Duplicates: 1}},
		{2 * time.Hour, []envelope.Event{a1}, envelope.Result{Accepted: 1}},
	})
}

// Past the cap, hours are forgotten until the ledger is within it, not just
// the oldest one; that can take the current hour too.
func TestLedgerForgetsHoursUntilWithinTheCap(t *testing.T) {
	l := newLedger(2)
	a, b := testEvent("task_completed", 1), testEvent("task_completed", 2)
	c, d, e := testEvent("task_completed", 3), testEvent("task_completed", 4), testEvent("task_completed", 5)
	requireSteps(t, &l, &memorySink{}, []storeStep{
		{0, []envelope.Event{a}, envelope.Result{Accepted: 1}},
		{time.Hour, []envelope.Event{b}, envelope.Result{Accepted: 1}},
		{2 * time.Hour, []envelope.Event{c, d, e}, envelope.Result{Accepted: 3}},
		// Five remembered, over the cap of 2: forgetting the first hour leaves
		// four, and the second three, so the third goes as well.
		{2 * time.Hour, []envelope.Event{b}, envelope.Result{Accepted: 1}},
	})
}

// The ledger is trimmed before the claim. Claimed first, at the cap, a batch
// all in one hour would trim away its own claim, and the undo after a failed
// write would find nothing to take back.
func TestLedgerUndoesAFailedClaimAtTheCap(t *testing.T) {
	l := newLedger(1)
	sink := &memorySink{failWith: errors.New("disk full")}
	entries := entriesAt(t, testNow(), testEvent("task_completed", 1), testEvent("task_completed", 2))
	if _, err := storeOne(t.Context(), &l, sink, entries); !errors.Is(err, errStoreFailed) {
		t.Fatalf("store with the sink failing = %v, want errStoreFailed", err)
	}
	if len(l.recent.hourOf) != 0 || len(l.recent.byHour) != 0 {
		t.Errorf("ledger holds %d events in %d hours after a failed store, want none", len(l.recent.hourOf), len(l.recent.byHour))
	}
}

// A store that failed is undone exactly, so an event retried in a later hour
// is remembered from that hour, and isn't forgotten with the first.
func TestLedgerRemembersARetryFromItsOwnHour(t *testing.T) {
	sink := &memorySink{failWith: errors.New("disk full")}
	l := newLedger(maxRememberedIDs)
	a := []envelope.Event{testEvent("task_completed", 1)}
	if _, err := storeOne(t.Context(), &l, sink, entriesAt(t, testNow(), a...)); !errors.Is(err, errStoreFailed) {
		t.Fatalf("store with the sink failing = %v, want errStoreFailed", err)
	}
	sink.failWith = nil
	requireSteps(t, &l, sink, []storeStep{
		{2 * time.Hour, a, envelope.Result{Accepted: 1}},
		// The first hour is forgotten by now; the retry's hour isn't.
		{dedupWindow + reorderSlack + 2*time.Hour, a, envelope.Result{Duplicates: 1}},
	})
}

// However often a batch fails, its claims are undone exactly: nothing of it is
// left in the ledger, and what was there before stays.
func TestLedgerUndoesAFailedClaimExactly(t *testing.T) {
	sink := &memorySink{}
	l := newLedger(maxRememberedIDs)
	stored := testEvent("task_completed", 1)
	requireSteps(t, &l, sink, []storeStep{{0, []envelope.Event{stored}, envelope.Result{Accepted: 1}}})
	sink.failWith = errors.New("disk full")
	for range 3 {
		entries := entriesAt(t, testNow(), testEvent("task_completed", 2), testEvent("task_completed", 3))
		if _, err := storeOne(t.Context(), &l, sink, entries); err == nil {
			t.Fatal("store with the sink failing = nil, want an error")
		}
	}
	hour := hourNumber(testNow())
	if got := l.recent.byHour[hour]; len(got) != 1 || got[0].id != entriesAt(t, testNow(), stored)[0].key {
		t.Errorf("hour's ids = %v, want only the stored event's", got)
	}
	if len(l.recent.byHour) != 1 || len(l.recent.hourOf) != 1 {
		t.Errorf("ledger holds %d hours and %d events, want 1 and 1", len(l.recent.byHour), len(l.recent.hourOf))
	}
}

// A sink failure is logged by the writer, once, so it's in the log even when
// the client that sent the batch has gone.
func TestWriterLogsAStoreFailureOnce(t *testing.T) {
	var logs bytes.Buffer
	h, stop := newTestHandler(t, &memorySink{failWith: errors.New("disk full")}, slog.New(slog.NewTextHandler(&logs, nil)))
	if rec := post(h, gzipped(t, jsonOf(t, testBatch(testEvent("task_completed", 1))))); rec.Code != http.StatusInternalServerError {
		t.Fatalf("POST with the sink failing: status %d, want 500", rec.Code)
	}
	stop()
	if got := strings.Count(logs.String(), `msg="batch not stored"`); got != 1 || !strings.Contains(logs.String(), "disk full") {
		t.Errorf("logs %q, want the failure and its cause logged once", logs.String())
	}
	if got := strings.Count(logs.String(), "level=ERROR"); got != 1 {
		t.Errorf("logs %q hold %d errors, want the writer's one", logs.String(), got)
	}
	if strings.Contains(logs.String(), "not handed to the writer") {
		t.Errorf("logs %q, want no claim that the writer didn't take the batch", logs.String())
	}
}

func TestWriterLogsAStoreFailureAfterTheClientHasGone(t *testing.T) {
	var logs bytes.Buffer
	sink := newBlockingSink()
	h, stop := newTestHandler(t, sink, slog.New(slog.NewTextHandler(&logs, nil)))
	ctx, cancel := context.WithCancel(t.Context())
	req := newPost(gzipped(t, jsonOf(t, testBatch(testEvent("task_completed", 1))))).WithContext(ctx)
	served := make(chan struct{})
	go func() {
		h.ServeHTTP(httptest.NewRecorder(), req)
		close(served)
	}()
	within(t, sink.entered, "the write")
	cancel()
	within(t, served, "the handler to give up")
	sink.fail = errors.New("disk full")
	release(t, sink)
	stopWithin(t, stop)
	if !strings.Contains(logs.String(), `msg="batch not stored"`) || !strings.Contains(logs.String(), "disk full") {
		t.Errorf("logs %q, want the failure and its cause", logs.String())
	}
}

// panickingSink panics on its first panics writes, then keeps what it's given.
type panickingSink struct {
	memorySink
	panics int
}

func (s *panickingSink) Write(ctx context.Context, records []Record) error {
	if s.panics > 0 {
		s.panics--
		panic("sink bug")
	}
	return s.memorySink.Write(ctx, records)
}

// A sink that panics fails its batch like any sink error, logged with the
// stack, and the writer goes on serving.
func TestWriterSurvivesASinkPanic(t *testing.T) {
	var logs bytes.Buffer
	sink := &panickingSink{panics: 1}
	h, stop := newTestHandler(t, sink, slog.New(slog.NewTextHandler(&logs, nil)))
	batch := testBatch(testEvent("task_completed", 1))
	if rec := post(h, gzipped(t, jsonOf(t, batch))); rec.Code != http.StatusInternalServerError {
		t.Fatalf("POST with the sink panicking: status %d, want 500", rec.Code)
	}
	if got, want := postBatch(t, h, batch), (envelope.Result{Accepted: 1}); got != want {
		t.Errorf("POST retried batch = %+v, want %+v", got, want)
	}
	stop()
	for _, want := range []string{`msg="sink panicked"`, "panic=\"sink bug\"", "stack=", `msg="batch not stored"`} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("logs %q, want %s", logs.String(), want)
		}
	}
}

// A batch with nothing new is answered and counted without calling the sink.
func TestLedgerSkipsTheSinkWhenNothingIsNew(t *testing.T) {
	sink := &memorySink{}
	l := newLedger(maxRememberedIDs)
	a := testEvent("task_completed", 1)
	batches := [][]entry{
		entriesAt(t, testNow(), a),
		entriesAt(t, testNow(), a),
		entriesAt(t, testNow()),
	}
	for i, entries := range batches {
		if _, err := storeOne(t.Context(), &l, sink, entries); err != nil {
			t.Fatalf("store batch %d: %v", i, err)
		}
	}
	if sink.writes != 1 {
		t.Errorf("sink written %d times, want once, for the one batch with a new event", sink.writes)
	}
	if want := (Totals{Batches: 3, Accepted: 1, Duplicates: 1}); l.totals != want {
		t.Errorf("totals = %+v, want %+v", l.totals, want)
	}
}

// An empty batch has no ingest time, so it forgets nothing: the zero time's
// hour would be after every real one.
func TestLedgerForgetsNothingForAnEmptyBatch(t *testing.T) {
	sink := &memorySink{}
	l := newLedger(maxRememberedIDs)
	a := testEvent("task_completed", 1)
	batches := [][]entry{
		entriesAt(t, testNow(), a),
		entriesAt(t, testNow()),
		entriesAt(t, testNow(), a),
	}
	for i, entries := range batches {
		if _, err := storeOne(t.Context(), &l, sink, entries); err != nil {
			t.Fatalf("store batch %d: %v", i, err)
		}
	}
	if want := (Totals{Batches: 3, Accepted: 1, Duplicates: 1}); l.totals != want {
		t.Errorf("totals = %+v, want %+v: the empty batch forgot the first", l.totals, want)
	}
}

// A group's batches are stored in one write, each answered with its own
// counts, where an event a batch before it in the group claimed is a
// duplicate, and each counted as a batch in the totals.
func TestLedgerStoresAGroupInOneWrite(t *testing.T) {
	sink := &memorySink{}
	l := newLedger(maxRememberedIDs)
	a, b, c := testEvent("task_completed", 1), testEvent("task_completed", 2), testEvent("task_completed", 3)
	group := [][]entry{
		entriesAt(t, testNow(), a, b),
		entriesAt(t, testNow(), b, c),
		entriesAt(t, testNow(), a),
		entriesAt(t, testNow()),
	}
	got, err := l.store(t.Context(), sink, group)
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	if want := []envelope.Result{{Accepted: 2}, {Accepted: 1, Duplicates: 1}, {Duplicates: 1}, {}}; !slices.Equal(got, want) {
		t.Errorf("store = %+v, want %+v", got, want)
	}
	if sink.writes != 1 || len(sink.records) != 3 {
		t.Errorf("sink written %d times with %d records, want once with 3", sink.writes, len(sink.records))
	}
	if want := (Totals{Batches: 4, Accepted: 3, Duplicates: 2}); l.totals != want {
		t.Errorf("totals = %+v, want %+v", l.totals, want)
	}
}

// A group forgets the hours before its latest batch's ingest time, whatever
// the batches' order.
func TestLedgerForgetsByAGroupsLatestIngestTime(t *testing.T) {
	a := testEvent("task_completed", 1)
	early := entriesAt(t, testNow().Add(time.Hour), testEvent("task_completed", 2))
	late := entriesAt(t, testNow().Add(dedupWindow+reorderSlack+2*time.Hour), a)
	for _, group := range [][][]entry{{early, late}, {late, early}} {
		sink := &memorySink{}
		l := newLedger(maxRememberedIDs)
		requireSteps(t, &l, sink, []storeStep{{0, []envelope.Event{a}, envelope.Result{Accepted: 1}}})
		got, err := l.store(t.Context(), sink, group)
		if err != nil {
			t.Fatalf("store: %v", err)
		}
		if want := []envelope.Result{{Accepted: 1}, {Accepted: 1}}; !slices.Equal(got, want) {
			t.Errorf("store = %+v, want %+v: the first hour forgotten by the later batch's time", got, want)
		}
	}
}

// A failed group's claims are undone exactly, across its batches and their
// hours, and none of its batches is counted.
func TestLedgerUndoesAFailedGroupExactly(t *testing.T) {
	sink := &memorySink{}
	l := newLedger(maxRememberedIDs)
	stored := testEvent("task_completed", 1)
	requireSteps(t, &l, sink, []storeStep{{0, []envelope.Event{stored}, envelope.Result{Accepted: 1}}})
	sink.failWith = errors.New("disk full")
	group := [][]entry{
		entriesAt(t, testNow(), stored, testEvent("task_completed", 2)),
		entriesAt(t, testNow().Add(time.Hour), testEvent("task_completed", 3)),
	}
	if _, err := l.store(t.Context(), sink, group); !errors.Is(err, errStoreFailed) {
		t.Fatalf("store with the sink failing = %v, want errStoreFailed", err)
	}
	if got := l.recent.byHour[hourNumber(testNow())]; len(l.recent.byHour) != 1 || len(l.recent.hourOf) != 1 || len(got) != 1 {
		t.Errorf("ledger holds %d hours and %d events, %v in the first, want only the stored event", len(l.recent.byHour), len(l.recent.hourOf), got)
	}
	if want := (Totals{Batches: 1, Accepted: 1}); l.totals != want {
		t.Errorf("totals = %+v, want %+v", l.totals, want)
	}
}

// A group is trimmed once, before all its claims: trimmed before each
// batch's, at the cap, a later batch would trim away an earlier one's claims,
// and the undo after a failed write would panic.
func TestLedgerUndoesAFailedGroupAtTheCap(t *testing.T) {
	l := newLedger(1)
	sink := &memorySink{failWith: errors.New("disk full")}
	group := [][]entry{
		entriesAt(t, testNow(), testEvent("task_completed", 1), testEvent("task_completed", 2)),
		entriesAt(t, testNow(), testEvent("task_completed", 3)),
	}
	if _, err := l.store(t.Context(), sink, group); !errors.Is(err, errStoreFailed) {
		t.Fatalf("store with the sink failing = %v, want errStoreFailed", err)
	}
	if len(l.recent.hourOf) != 0 || len(l.recent.byHour) != 0 {
		t.Errorf("ledger holds %d events in %d hours after a failed group, want none", len(l.recent.hourOf), len(l.recent.byHour))
	}
	sink.failWith = nil
	got, err := l.store(t.Context(), sink, group)
	if want := []envelope.Result{{Accepted: 2}, {Accepted: 1}}; err != nil || !slices.Equal(got, want) {
		t.Errorf("group sent again = %+v, %v; want %+v", got, err, want)
	}
}

// The batches waiting for the writer go in one write to a grouping sink, up
// to its most, and one a write to any other sink. Each is answered with its
// own counts either way.
func TestWriterGroupsTheBatchesWaiting(t *testing.T) {
	tests := []struct {
		desc       string
		sink       func(*memorySink) Sink
		wantWrites int
	}{
		{"grouping sink", func(s *memorySink) Sink { return grouped{Sink: s, grouping: Grouping{MaxBatches: 10}} }, 1},
		{"grouping sink, at most MaxBatches a write", func(s *memorySink) Sink { return grouped{Sink: s, grouping: Grouping{MaxBatches: 2}} }, 2},
		{"any other sink", func(s *memorySink) Sink { return s }, 3},
	}
	a, b, c, d := testEvent("task_completed", 1), testEvent("task_completed", 2), testEvent("task_completed", 3), testEvent("task_completed", 4)
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			sink := &memorySink{}
			_, replies := startWriterWithWaiting(t, tt.sink(sink),
				entriesAt(t, testNow(), a, b), entriesAt(t, testNow(), b, c), entriesAt(t, testNow(), a, d))
			requireAnswers(t, replies, []envelope.Result{{Accepted: 2}, {Accepted: 1, Duplicates: 1}, {Accepted: 1, Duplicates: 1}})
			if sink.writes != tt.wantWrites || len(sink.records) != 4 {
				t.Errorf("sink written %d times with %d records, want %d times with 4", sink.writes, len(sink.records), tt.wantWrites)
			}
		})
	}
}

// A failed write fails every batch in it, even one with nothing new, and
// undoes every claim, so each batch sent again is stored.
func TestWriterFailsEveryBatchOfAFailedWrite(t *testing.T) {
	sink := &memorySink{failWith: errors.New("disk full")}
	a, b, c := testEvent("task_completed", 1), testEvent("task_completed", 2), testEvent("task_completed", 3)
	// The third batch's one event is the first's.
	batches := [][]entry{entriesAt(t, testNow(), a, b), entriesAt(t, testNow(), c), entriesAt(t, testNow(), a)}
	w, replies := startWriterWithWaiting(t, grouped{Sink: sink, grouping: Grouping{MaxBatches: 10}}, batches...)
	for i, reply := range replies {
		if r := within(t, reply, "an answer"); !errors.Is(r.err, errStoreFailed) {
			t.Errorf("answer %d's error = %v, want errStoreFailed", i, r.err)
		}
	}
	if sink.writes != 1 {
		t.Fatalf("sink written %d times, want once, for the whole group", sink.writes)
	}
	sink.failWith = nil
	want := []envelope.Result{{Accepted: 2}, {Accepted: 1}, {Duplicates: 1}}
	for i, entries := range batches {
		if got, err := w.add(t.Context(), entries); err != nil || got != want[i] {
			t.Errorf("batch %d sent again = %+v, %v; want %+v", i, got, err, want[i])
		}
	}
	if len(sink.records) != 3 {
		t.Errorf("sink holds %d records, want 3", len(sink.records))
	}
}

// postTogether posts each body to h from its own goroutine, and returns each
// answer, in order, once all have come.
func postTogether(h http.Handler, bodies ...[]byte) []*httptest.ResponseRecorder {
	recs := make([]*httptest.ResponseRecorder, len(bodies))
	var wg sync.WaitGroup
	for i, body := range bodies {
		wg.Go(func() { recs[i] = post(h, body) })
	}
	wg.Wait()
	return recs
}

// Each batch of a failed insert is answered with the 500, and a resend of
// each is stored.
func TestHandlerAnswersEveryBatchOfAFailedInsertWith500(t *testing.T) {
	sink := &memorySink{failWith: errors.New("disk full")}
	// Two batches an insert, with a wait no test outlasts, so the second
	// always joins the first.
	h, _ := newTestHandler(t, grouped{Sink: sink, grouping: Grouping{MaxBatches: 2, Wait: waitTimeout}}, discardLogger())
	first := gzipped(t, jsonOf(t, testBatch(numberedEvents(2)...)))
	second := gzipped(t, jsonOf(t, testBatch(testEvent("task_completed", 9))))
	for i, rec := range postTogether(h, first, second) {
		if rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), "batch not stored, retry later") {
			t.Errorf("POST %d with the sink failing: status %d, body %q, want 500 batch not stored, retry later", i, rec.Code, rec.Body)
		}
	}
	if sink.writes != 1 {
		t.Fatalf("sink written %d times, want once, for both batches", sink.writes)
	}
	sink.failWith = nil
	want := []string{`{"accepted":2,"duplicates":0}`, `{"accepted":1,"duplicates":0}`}
	for i, rec := range postTogether(h, first, second) {
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), want[i]) {
			t.Errorf("POST %d sent again: status %d, body %q, want 200 %s", i, rec.Code, rec.Body, want[i])
		}
	}
	if len(sink.records) != 3 {
		t.Errorf("sink holds %d records, want 3", len(sink.records))
	}
}

// The writer answers the batches of a write only once the write returns.
func TestWriterAnswersOnlyOnceTheWriteReturns(t *testing.T) {
	sink := newBlockingSink()
	w, _ := startWriter(t, grouped{Sink: sink, grouping: Grouping{MaxBatches: 2, Wait: waitTimeout}}, discardLogger())
	replies := []<-chan writeReply{
		handOver(t, w, entriesAt(t, testNow(), testEvent("task_completed", 1))),
		handOver(t, w, entriesAt(t, testNow(), testEvent("task_completed", 2))),
	}
	within(t, sink.entered, "the write")
	for i, reply := range replies {
		if len(reply) != 0 {
			t.Errorf("batch %d answered while its write was under way, want its answer once the write returns", i)
		}
	}
	release(t, sink)
	requireAnswers(t, replies, []envelope.Result{{Accepted: 1}, {Accepted: 1}})
	if len(sink.records) != 2 {
		t.Errorf("sink holds %d records, want 2", len(sink.records))
	}
}

// With a wait, a batch handed over within it joins the write of the one
// before it; once the wait passes, the writer stores what it has.
func TestWriterWaitsForBatchesToJoinAWrite(t *testing.T) {
	t.Run("a batch within the wait joins", func(t *testing.T) {
		sink := &memorySink{}
		// A wait no test outlasts, so the second batch always joins.
		w, _ := startWriter(t, grouped{Sink: sink, grouping: Grouping{MaxBatches: 2, Wait: waitTimeout}}, discardLogger())
		first := handOver(t, w, entriesAt(t, testNow(), testEvent("task_completed", 1)))
		// So the second comes after the writer has found no other batch
		// waiting, as only a wait lets it join; it joins however long this is.
		time.Sleep(50 * time.Millisecond)
		replies := []<-chan writeReply{first, handOver(t, w, entriesAt(t, testNow(), testEvent("task_completed", 2)))}
		requireAnswers(t, replies, []envelope.Result{{Accepted: 1}, {Accepted: 1}})
		if sink.writes != 1 {
			t.Errorf("sink written %d times, want once, for both batches", sink.writes)
		}
	})
	t.Run("the writer stores what it has once the wait passes", func(t *testing.T) {
		sink := &memorySink{}
		w, _ := startWriter(t, grouped{Sink: sink, grouping: Grouping{MaxBatches: 10, Wait: time.Millisecond}}, discardLogger())
		replies := []<-chan writeReply{handOver(t, w, entriesAt(t, testNow(), testEvent("task_completed", 1)))}
		requireAnswers(t, replies, []envelope.Result{{Accepted: 1}})
	})
}

// A writer stopped while it waits for more batches to join a write still
// answers those it took, in one write.
func TestWriterStoppedWhileWaitingAnswersTheBatchesItTook(t *testing.T) {
	sink := &memorySink{}
	// A wait longer than stopWithin's, which ends a writer that doesn't stop
	// once the test has failed.
	w, stop := startWriter(t, grouped{Sink: sink, grouping: Grouping{MaxBatches: 3, Wait: 2 * waitTimeout}}, discardLogger())
	replies := []<-chan writeReply{
		handOver(t, w, entriesAt(t, testNow(), testEvent("task_completed", 1))),
		handOver(t, w, entriesAt(t, testNow(), testEvent("task_completed", 2))),
	}
	stopWithin(t, stop)
	requireAnswers(t, replies, []envelope.Result{{Accepted: 1}, {Accepted: 1}})
	if sink.writes != 1 {
		t.Errorf("sink written %d times, want once, for both batches", sink.writes)
	}
}

// Once its context is done, the writer takes no more batches into a group,
// even those already waiting.
func TestWriterTakesNoBatchIntoAGroupOnceStopped(t *testing.T) {
	w := newWriter(grouped{Sink: &memorySink{}, grouping: Grouping{MaxBatches: 10}}, discardLogger(), unmeasured().writes, newServiceState(time.Now))
	w.requests = make(chan writeRequest, 2)
	for n := range uint16(2) {
		w.requests <- writeRequest{entries: entriesAt(t, testNow(), testEvent("task_completed", n)), reply: make(chan writeReply, 1)}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	first := writeRequest{entries: entriesAt(t, testNow(), testEvent("task_completed", 9)), reply: make(chan writeReply, 1)}
	if group := w.collect(ctx, first); len(group) != 1 || len(w.requests) != 2 {
		t.Errorf("stopped writer took a group of %d, leaving %d waiting; want only the first, with 2 waiting", len(group), len(w.requests))
	}
}
