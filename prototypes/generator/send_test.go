package generator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/greenm0nk/telemetry/internal/contract"
	"github.com/greenm0nk/telemetry/prototypes/envelope"
)

// smallConfig returns testConfig cut to one day of the given number of
// installs: at the typical rate, about one batch each.
func smallConfig(installs int) Config {
	cfg := testConfig()
	cfg.Installs = installs
	cfg.Days = 1
	return cfg
}

// firstIDs returns each batch's first event id, in order: the name the test
// servers know a batch by.
func firstIDs(batches []envelope.Batch) []string {
	ids := make([]string, len(batches))
	for i, b := range batches {
		ids[i] = b.Events[0].ID
	}
	return ids
}

// arrival is a request a test server received: its batch's first event id,
// and the status it answered.
type arrival struct {
	id     string
	status int
}

func arrivalIDs(arrivals []arrival) []string {
	ids := make([]string, len(arrivals))
	for i, a := range arrivals {
		ids[i] = a.id
	}
	return ids
}

// testServer answers each batch with the status its answer function returns:
// a 200 accepting every event, or that status with a message.
type testServer struct {
	*httptest.Server
	arrivals chan arrival
}

// newTestServer returns a testServer that answers with answer, which may be
// called for several requests at once, and keeps up to capacity arrivals. A
// request past that fails the test, and is still answered, so a sender that
// sends too much fails rather than waiting on its answer until the test times
// out.
func newTestServer(t *testing.T, capacity int, answer func(*http.Request, envelope.Batch) int) *testServer {
	t.Helper()
	arrivals := make(chan arrival, capacity)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		batch, err := decodeGzipBatch(r)
		if err != nil {
			t.Errorf("decode batch: %v", err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		status := answer(r, batch)
		select {
		case arrivals <- arrival{id: batch.Events[0].ID, status: status}:
		default:
			t.Errorf("server received more than the %d requests it expects", capacity)
		}
		if status != http.StatusOK {
			http.Error(w, "refused by the test", status)
			return
		}
		if err := json.NewEncoder(w).Encode(envelope.Result{Accepted: len(batch.Events)}); err != nil {
			t.Errorf("answer: %v", err)
		}
	}))
	t.Cleanup(srv.Close)
	return &testServer{Server: srv, arrivals: arrivals}
}

// newPoster returns a Poster sending to s.
func (s *testServer) newPoster() *Poster {
	return NewPoster(s.Client(), s.URL)
}

// received closes s, once its requests in flight are answered, and returns
// what it received, in order of arrival.
func (s *testServer) received() []arrival {
	s.Close()
	close(s.arrivals)
	var got []arrival
	for a := range s.arrivals {
		got = append(got, a)
	}
	return got
}

// accept answers every batch with a 200.
func accept(*http.Request, envelope.Batch) int {
	return http.StatusOK
}

// refuser returns a test server that answers status to the batch whose first
// event is id, the first times it's sent, and 200 to every other request.
func refuser(t *testing.T, capacity int, id string, status int, times int32) *testServer {
	t.Helper()
	var sends atomic.Int32
	return newTestServer(t, capacity, func(_ *http.Request, b envelope.Batch) int {
		if b.Events[0].ID == id && sends.Add(1) <= times {
			return status
		}
		return http.StatusOK
	})
}

// Without KeepGoing, as without the new flags, the first answer other than
// 200 ends the run with its error: no later batch is sent, a 500 isn't sent
// again, and the answer is counted.
func TestSendStopsAtTheFirstRefusalByDefault(t *testing.T) {
	cfg := smallConfig(20)
	ids := firstIDs(collect(t, cfg))
	for _, status := range []int{http.StatusBadRequest, http.StatusInternalServerError} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			requireStopsAt(t, cfg, ids, 2, status)
		})
	}
}

// A refusal of the last batch still ends the run with its error, though it
// comes after Generate has handed out every batch, so such a run doesn't exit
// 0.
func TestSendReportsARefusalOfTheLastBatch(t *testing.T) {
	cfg := smallConfig(20)
	ids := firstIDs(collect(t, cfg))
	requireStopsAt(t, cfg, ids, len(ids)-1, http.StatusBadRequest)
}

// requireStopsAt fails the test unless a run of cfg, whose batches' first
// events are ids, stops at the batch ids[at], answered status: with that
// answer's error, nothing sent after it, and the batches before it counted.
func requireStopsAt(t *testing.T, cfg Config, ids []string, at, status int) {
	t.Helper()
	srv := refuser(t, len(ids), ids[at], status, math.MaxInt32)
	summary, err := Send(t.Context(), cfg, Traffic{Clients: 1}, srv.newPoster)
	if answer, ok := errors.AsType[*statusError](err); !ok || answer.code != status {
		t.Errorf("Send = %v, want the error for the %d", err, status)
	}
	if got := arrivalIDs(srv.received()); !slices.Equal(got, ids[:at+1]) {
		t.Errorf("server received %d batches, want the first %d only", len(got), at+1)
	}
	if summary.Totals.Batches != at {
		t.Errorf("Totals.Batches = %d, want the %d before the refusal", summary.Totals.Batches, at)
	}
	if want := map[int]int{status: 1}; !maps.Equal(summary.Failed, want) {
		t.Errorf("Failed = %v, want %v", summary.Failed, want)
	}
}

// With several clients and no KeepGoing, the first answer other than 200 ends
// the run with its own error, and cuts off the other clients' requests in
// flight, which no count includes; no later batch is handed out.
func TestSendStopsEveryClientAtTheFirstRefusal(t *testing.T) {
	const clients = 4
	cfg := smallConfig(20)
	ids := firstIDs(collect(t, cfg))
	// The first batches, one for each client, go out at once. The last of
	// them is refused while the others are held, so they're still in flight.
	refused := ids[clients-1]
	srv := newTestServer(t, len(ids), func(r *http.Request, b envelope.Batch) int {
		if b.Events[0].ID == refused {
			return http.StatusBadRequest
		}
		hold, release := context.WithTimeout(r.Context(), 10*time.Second)
		defer release()
		<-hold.Done()
		return http.StatusOK
	})
	start := time.Now()
	summary, err := Send(t.Context(), cfg, Traffic{Clients: clients}, srv.newPoster)
	elapsed := time.Since(start)
	if answer, ok := errors.AsType[*statusError](err); !ok || answer.code != http.StatusBadRequest {
		t.Errorf("Send = %v, want the error for the 400", err)
	}
	if want := map[int]int{http.StatusBadRequest: 1}; !maps.Equal(summary.Failed, want) {
		t.Errorf("Failed = %v, want %v", summary.Failed, want)
	}
	// Half the hold, so only a Send that waited for the held requests fails.
	if elapsed > 5*time.Second {
		t.Errorf("Send took %v, want the held requests cut off rather than waited for", elapsed)
	}
	if summary.Totals.Batches != 0 {
		t.Errorf("Totals.Batches = %d, want 0: the held batches were cut off", summary.Totals.Batches)
	}
	// A held request may be cut off before it's written, so the server gets
	// some of the first batches; it must get none after them.
	for _, id := range arrivalIDs(srv.received()) {
		if !slices.Contains(ids[:clients], id) {
			t.Errorf("server received batch %s, handed out after the refusal", id)
		}
	}
}

// With KeepGoing, a batch answered 400 doesn't end the run: every later batch
// is sent, and the summary counts the one 400.
func TestSendKeepsGoingPastARejection(t *testing.T) {
	cfg := smallConfig(20)
	ids := firstIDs(collect(t, cfg))
	srv := refuser(t, len(ids), ids[2], http.StatusBadRequest, math.MaxInt32)
	summary, err := Send(t.Context(), cfg, Traffic{Clients: 1, KeepGoing: true}, srv.newPoster)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	if got := arrivalIDs(srv.received()); !slices.Equal(got, ids) {
		t.Errorf("server received %d batches, want all %d, in order", len(got), len(ids))
	}
	if want := map[int]int{http.StatusBadRequest: 1}; !maps.Equal(summary.Failed, want) {
		t.Errorf("Failed = %v, want %v", summary.Failed, want)
	}
	if summary.Totals.Batches != len(ids)-1 {
		t.Errorf("Totals.Batches = %d, want %d, all but the one refused", summary.Totals.Batches, len(ids)-1)
	}
}

// With KeepGoing, a batch answered 500 once is sent again at once, and
// accepted once.
func TestSendResendsABatchAnswered500(t *testing.T) {
	cfg := smallConfig(20)
	ids := firstIDs(collect(t, cfg))
	flaky := ids[2]
	srv := refuser(t, len(ids)+1, flaky, http.StatusInternalServerError, 1)
	summary, err := Send(t.Context(), cfg, Traffic{Clients: 1, KeepGoing: true}, srv.newPoster)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	got := srv.received()
	if want := slices.Insert(slices.Clone(ids), 3, flaky); !slices.Equal(arrivalIDs(got), want) {
		t.Fatalf("server received %v, want %v, the batch answered 500 sent twice in a row", arrivalIDs(got), want)
	}
	if got[2].status != http.StatusInternalServerError || got[3].status != http.StatusOK {
		t.Errorf("the batch was answered %d, then %d; want 500, then 200", got[2].status, got[3].status)
	}
	if want := map[int]int{http.StatusInternalServerError: 1}; !maps.Equal(summary.Failed, want) {
		t.Errorf("Failed = %v, want %v", summary.Failed, want)
	}
	if summary.Totals.Batches != len(ids) {
		t.Errorf("Totals.Batches = %d, want all %d, each accepted once", summary.Totals.Batches, len(ids))
	}
}

// With KeepGoing, only a batch answered 500 is sent again: any other answer, a
// 408 or another 5xx included, is counted once, and the run goes on.
func TestSendResendsOnlyA500(t *testing.T) {
	for _, status := range []int{http.StatusRequestTimeout, http.StatusServiceUnavailable} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			requireNotResent(t, status)
		})
	}
}

// requireNotResent fails the test unless a KeepGoing run whose third batch is
// answered status every time sends each batch once and counts the one answer.
func requireNotResent(t *testing.T, status int) {
	t.Helper()
	cfg := smallConfig(20)
	ids := firstIDs(collect(t, cfg))
	srv := refuser(t, len(ids), ids[2], status, math.MaxInt32)
	summary, err := Send(t.Context(), cfg, Traffic{Clients: 1, KeepGoing: true}, srv.newPoster)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	if got := arrivalIDs(srv.received()); !slices.Equal(got, ids) {
		t.Errorf("server received %v, want each of the %d batches once, in order", got, len(ids))
	}
	if want := map[int]int{status: 1}; !maps.Equal(summary.Failed, want) {
		t.Errorf("Failed = %v, want %v", summary.Failed, want)
	}
}

// With KeepGoing, a batch answered 500 every time is sent MaxAttempts times,
// then given up, and the run goes on.
func TestSendGivesUpOnABatchAfterMaxAttempts(t *testing.T) {
	cfg := smallConfig(20)
	ids := firstIDs(collect(t, cfg))
	failing := ids[2]
	srv := refuser(t, len(ids)+MaxAttempts, failing, http.StatusInternalServerError, math.MaxInt32)
	summary, err := Send(t.Context(), cfg, Traffic{Clients: 1, KeepGoing: true}, srv.newPoster)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	want := slices.Clone(ids)
	for range MaxAttempts - 1 {
		want = slices.Insert(want, 2, failing)
	}
	if got := arrivalIDs(srv.received()); !slices.Equal(got, want) {
		t.Errorf("server received %v, want %v, the failing batch sent %d times in a row", got, want, MaxAttempts)
	}
	if want := map[int]int{http.StatusInternalServerError: MaxAttempts}; !maps.Equal(summary.Failed, want) {
		t.Errorf("Failed = %v, want %v", summary.Failed, want)
	}
	if summary.Totals.Batches != len(ids)-1 {
		t.Errorf("Totals.Batches = %d, want %d, all but the one given up", summary.Totals.Batches, len(ids)-1)
	}
}

// hangUp closes the request's connection without an answer.
func hangUp(t *testing.T, w http.ResponseWriter) {
	t.Helper()
	conn, _, err := http.NewResponseController(w).Hijack()
	if err != nil {
		t.Errorf("hijack: %v", err)
		return
	}
	if err := conn.Close(); err != nil {
		t.Errorf("close the connection: %v", err)
	}
}

// With KeepGoing, a request that gets no answer still ends the run with its
// error: there's no status to count, and the batches after it would fare the
// same.
func TestSendStopsAtARequestWithNoAnswerWhenKeepingGoing(t *testing.T) {
	cfg := smallConfig(20)
	ids := firstIDs(collect(t, cfg))
	unanswered := ids[2]
	arrived := make(chan string, len(ids))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		batch, err := decodeGzipBatch(r)
		if err != nil {
			t.Errorf("decode batch: %v", err)
			return
		}
		arrived <- batch.Events[0].ID
		if batch.Events[0].ID == unanswered {
			hangUp(t, w)
			return
		}
		if err := json.NewEncoder(w).Encode(envelope.Result{Accepted: len(batch.Events)}); err != nil {
			t.Errorf("answer: %v", err)
		}
	}))
	t.Cleanup(srv.Close)
	newPoster := func() *Poster { return NewPoster(srv.Client(), srv.URL) }
	summary, err := Send(t.Context(), cfg, Traffic{Clients: 1, KeepGoing: true}, newPoster)
	if err == nil {
		t.Fatal("Send = nil, want the error of the request with no answer")
	}
	if _, ok := errors.AsType[*statusError](err); ok {
		t.Errorf("Send = %v, want an error with no status", err)
	}
	srv.Close()
	close(arrived)
	var got []string
	for id := range arrived {
		got = append(got, id)
	}
	if !slices.Equal(got, ids[:3]) {
		t.Errorf("server received %v, want the first 3 batches only", got)
	}
	if len(summary.Failed) != 0 || summary.Totals.Batches != 2 {
		t.Errorf("summary %+v, want the 2 batches before it answered, and no failed answers", summary)
	}
}

// A pace of 20 batches a second sends about 40 batches in 2 s, with four
// clients as with one: the pace is the run's, not each client's.
func TestSendKeepsOnePaceAcrossClients(t *testing.T) {
	const pace = 20
	cfg := smallConfig(40)
	n := len(collect(t, cfg))
	srv := newTestServer(t, n, accept)
	start := time.Now()
	_, err := Send(t.Context(), cfg, Traffic{Clients: 4, Pace: pace}, srv.newPoster)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	if got := len(srv.received()); got != n {
		t.Errorf("server received %d batches, want %d", got, n)
	}
	// Each batch is due an interval after the one before it, and a timer
	// never fires early, so n batches take at least n intervals; the bound is
	// one less, for a coarse clock. A pace for each of the four clients would
	// take a quarter of that. A local request takes a few milliseconds even
	// under -race, within the 50 ms between batches, so only a machine
	// stalled for a second in all fails the upper bound, which a pacer
	// spending two intervals a batch, 4 s, would.
	interval := time.Second / pace
	if lo, hi := time.Duration(n-1)*interval, time.Duration(n)*interval+time.Second; elapsed < lo || elapsed > hi {
		t.Errorf("%d batches at %d a second took %v, want %v to %v", n, pace, elapsed, lo, hi)
	}
}

// A pacer makes up for batches held up: a run that comes back 25 intervals
// late gets the batches due by then at once, and is back on pace.
func TestPacerMakesUpForBatchesHeldUp(t *testing.T) {
	const pace = 50
	interval := time.Second / pace
	start := time.Now()
	p := newPacer(pace)
	defer p.stop()
	// The hold-up itself, as when every client is busy: no wait is asked for.
	time.Sleep(25 * interval)
	for range 30 {
		if err := p.wait(t.Context()); err != nil {
			t.Fatalf("wait: %v", err)
		}
	}
	// The 30th batch is due 30 intervals after the start, 600 ms, and a timer
	// never fires early. A pacer that fell behind for good, as a ticker does,
	// would take 25 + 29 intervals, 1,080 ms; the upper bound leaves 300 ms
	// for a late last wake-up.
	if elapsed, lo, hi := time.Since(start), 30*interval, 45*interval; elapsed < lo || elapsed > hi {
		t.Errorf("30 batches at %d a second, held up for 25 intervals, took %v, want %v to %v", pace, elapsed, lo, hi)
	}
}

// A pacer more than maxLag behind starts the pace again, rather than sending
// every batch due by then at once.
func TestPacerStartsAgainAfterFallingFarBehind(t *testing.T) {
	const pace = 50
	interval := time.Second / pace
	p := newPacer(pace)
	defer p.stop()
	held := maxLag + 10*interval
	time.Sleep(held)
	start := time.Now()
	for range 10 {
		if err := p.wait(t.Context()); err != nil {
			t.Fatalf("wait: %v", err)
		}
	}
	// The first goes at once, and the other 9 at the pace; the bound is one
	// interval less, for a coarse clock. Without maxLag, all 10 would be long
	// due, and go at once.
	if elapsed, lo := time.Since(start), 8*interval; elapsed < lo {
		t.Errorf("10 batches after falling %v behind took %v, want at least %v", held, elapsed, lo)
	}
}

// A pacer waiting for a batch's deadline stops as soon as ctx is done, with
// ctx's cause.
func TestPacerStopsWaitingOnceCtxIsDone(t *testing.T) {
	over := errors.New("the run is over")
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(over)
	// The first batch is due 1,000 s from now, so only ctx's end can return.
	p := newPacer(MinPace)
	defer p.stop()
	if err := p.wait(ctx); !errors.Is(err, over) {
		t.Errorf("wait = %v, want the run's cause, %v", err, over)
	}
}

// Four clients post four batches at once. Each request waits until all four
// are in flight, so a sender that posted fewer at a time never gets there:
// its requests wait out the hold, and the test fails then rather than hangs.
func TestSendPostsFromClientsAtOnce(t *testing.T) {
	const clients = 4
	cfg := smallConfig(2 * clients)
	n := len(collect(t, cfg))
	hold, release := context.WithTimeout(t.Context(), 10*time.Second)
	defer release()
	var inFlight atomic.Int32
	var reached atomic.Bool
	all := make(chan struct{})
	srv := newTestServer(t, n, func(*http.Request, envelope.Batch) int {
		if inFlight.Add(1) == clients && reached.CompareAndSwap(false, true) {
			close(all)
		}
		defer inFlight.Add(-1)
		select {
		case <-all:
		case <-hold.Done():
		}
		return http.StatusOK
	})
	if _, err := Send(t.Context(), cfg, Traffic{Clients: clients}, srv.newPoster); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if got := len(srv.received()); got != n {
		t.Errorf("server received %d batches, want %d", got, n)
	}
	if !reached.Load() {
		t.Errorf("the server never had %d requests in flight at once", clients)
	}
}

// The summary adds up every client's counts: the batches answered with a 200,
// their events, and what the service accepted and dropped as duplicates.
func TestSendSumsEveryClientsTotals(t *testing.T) {
	cfg := smallConfig(20)
	// A third of each batch's events are duplicates, so each count differs
	// from the others.
	answer := func(b envelope.Batch) envelope.Result {
		duplicates := len(b.Events) / 3
		return envelope.Result{Accepted: len(b.Events) - duplicates, Duplicates: duplicates}
	}
	var want Totals
	for _, b := range collect(t, cfg) {
		result := answer(b)
		want.Batches++
		want.Events += len(b.Events)
		want.Accepted += result.Accepted
		want.Duplicates += result.Duplicates
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		batch, err := decodeGzipBatch(r)
		if err != nil {
			t.Errorf("decode batch: %v", err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := json.NewEncoder(w).Encode(answer(batch)); err != nil {
			t.Errorf("answer: %v", err)
		}
	}))
	t.Cleanup(srv.Close)
	newPoster := func() *Poster { return NewPoster(srv.Client(), srv.URL) }
	summary, err := Send(t.Context(), cfg, Traffic{Clients: 4}, newPoster)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	if summary.Totals != want {
		t.Errorf("Totals = %+v, want %+v", summary.Totals, want)
	}
}

// refuseBad answers as the ingest service would a bad batch: a 415 without
// Content-Encoding: gzip, a 400 for an event name the contract refuses, and
// otherwise a 200.
func refuseBad(r *http.Request, b envelope.Batch) int {
	if r.Header.Get("Content-Encoding") != "gzip" {
		return http.StatusUnsupportedMediaType
	}
	if slices.ContainsFunc(b.Events, func(e envelope.Event) bool { return contract.ValidateEventName(e.Name) != nil }) {
		return http.StatusBadRequest
	}
	return http.StatusOK
}

// The same seed makes the same batches bad on every run, with four clients as
// with one, in the share asked for, with both faults.
func TestSendPicksTheSameBadBatchesEveryRun(t *testing.T) {
	const share = 0.1
	cfg := testConfig()
	traffic := Traffic{Clients: 4, KeepGoing: true, BadShare: share}
	first := badBatches(t, cfg, traffic)
	if again := badBatches(t, cfg, traffic); !maps.Equal(first, again) {
		t.Errorf("a second run with seed %d made other batches bad", cfg.Seed)
	}
	traffic.Clients = 1
	if oneClient := badBatches(t, cfg, traffic); !maps.Equal(first, oneClient) {
		t.Errorf("one client made other batches bad than four")
	}
	total := len(collect(t, cfg))
	// About 1,000 batches at 0.1 have a standard deviation of 0.0095 in the
	// share bad, so 0.03 is over three. The same seed always draws the same.
	if got := float64(len(first)) / float64(total); math.Abs(got-share) > 0.03 {
		t.Errorf("%d of %d batches bad, a share of %.3f; want %.1f within 0.03", len(first), total, got, share)
	}
	statuses := slices.Collect(maps.Values(first))
	if !slices.Contains(statuses, http.StatusBadRequest) || !slices.Contains(statuses, http.StatusUnsupportedMediaType) {
		t.Errorf("bad batches were answered only %v, want both 400 and 415", slices.Compact(slices.Sorted(maps.Values(first))))
	}
}

// badBatches sends cfg's batches as traffic says to a server that answers as
// refuseBad does, and returns each refused batch's first event id with its
// status. It fails the test unless every batch arrived once, the bad ones
// with the rest, and the summary counts each refusal.
func badBatches(t *testing.T, cfg Config, traffic Traffic) map[string]int {
	t.Helper()
	ids := firstIDs(collect(t, cfg))
	srv := newTestServer(t, len(ids), refuseBad)
	summary, err := Send(t.Context(), cfg, traffic, srv.newPoster)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	arrivals := srv.received()
	if got := slices.Sorted(slices.Values(arrivalIDs(arrivals))); !slices.Equal(got, slices.Sorted(slices.Values(ids))) {
		t.Errorf("server received %d batches, want each of the %d once", len(got), len(ids))
	}
	bad := make(map[string]int)
	for _, a := range arrivals {
		if a.status != http.StatusOK {
			bad[a.id] = a.status
		}
	}
	if summary.Totals.Batches+len(bad) != len(ids) || summary.Failed[http.StatusBadRequest]+summary.Failed[http.StatusUnsupportedMediaType] != len(bad) {
		t.Errorf("summary %+v for %d batches of which %d refused, want each counted once", summary, len(ids), len(bad))
	}
	return bad
}

// Once ctx is done, Send stops, even while it waits for the pace, and returns
// ctx's error.
func TestSendStopsWhenCtxIsDone(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg := smallConfig(200)
	srv := newTestServer(t, len(collect(t, cfg)), func(*http.Request, envelope.Batch) int {
		cancel()
		return http.StatusOK
	})
	// At one batch a second, the run would last minutes.
	_, err := Send(ctx, cfg, Traffic{Clients: 4, Pace: 1}, srv.newPoster)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Send = %v, want context.Canceled", err)
	}
	if got := len(srv.received()); got != 1 {
		t.Errorf("server received %d batches, want 1", got)
	}
}

// Once ctx is done, Send returns at once, even while it waits for the slowest
// pace's next batch, and sends nothing more.
func TestSendStopsWaitingForThePaceWhenCtxIsDone(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg := smallConfig(20)
	srv := newTestServer(t, len(collect(t, cfg)), accept)
	// The slowest pace's first batch is due after 1,000 s.
	stop := time.AfterFunc(100*time.Millisecond, cancel)
	defer stop.Stop()
	sent := make(chan error, 1)
	go func() {
		_, err := Send(ctx, cfg, Traffic{Clients: 1, Pace: MinPace}, srv.newPoster)
		sent <- err
	}()
	select {
	case err := <-sent:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Send = %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Send still waiting for the pace 10 s after ctx was done")
	}
	if got := len(srv.received()); got != 0 {
		t.Errorf("server received %d batches, want none", got)
	}
}

// Once ctx is done, dispatch hands out nothing more and returns ctx's cause,
// so Generate stops making batches, with no pace as with one.
func TestDispatchStopsOnceCtxIsDone(t *testing.T) {
	over := errors.New("the run is over")
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(over)
	// No client takes the batch, so only ctx's end can let send return.
	send := dispatch(ctx, newFaultPicker(1, 0), newPacer(0), make(chan outgoing))
	if err := send(envelope.Batch{}); !errors.Is(err, over) {
		t.Errorf("send = %v, want the run's cause, %v", err, over)
	}
}

// A Config Generate refuses is Send's error, with nothing sent.
func TestSendReportsTheConfigError(t *testing.T) {
	cfg := testConfig()
	cfg.Days = 0
	srv := newTestServer(t, 1, accept)
	_, err := Send(t.Context(), cfg, Traffic{Clients: 2}, srv.newPoster)
	if err == nil || !strings.Contains(err.Error(), "days 0, want at least 1") {
		t.Errorf("Send = %v, want Generate's error for no days", err)
	}
	if got := len(srv.received()); got != 0 {
		t.Errorf("server received %d batches, want none", got)
	}
}

func TestSendRejectsBadTraffic(t *testing.T) {
	tests := []struct {
		desc      string
		traffic   Traffic
		wantInMsg string
	}{
		{"no clients", Traffic{}, "clients 0, want 1 to 64"},
		{"too many clients", Traffic{Clients: 65}, "clients 65, want 1 to 64"},
		{"negative pace", Traffic{Clients: 1, Pace: -1}, "pace -1 batches a second, want 0, as fast as the clients go, or 0.001 to 1000"},
		{"pace under the slowest", Traffic{Clients: 1, Pace: 0.0001}, "pace 0.0001 batches a second"},
		{"pace over the fastest", Traffic{Clients: 1, Pace: 1001}, "pace 1001 batches a second"},
		{"pace not a number", Traffic{Clients: 1, Pace: math.NaN()}, "pace NaN batches a second"},
		{"infinite pace", Traffic{Clients: 1, Pace: math.Inf(1)}, "pace +Inf batches a second"},
		{"negative bad share", Traffic{Clients: 1, KeepGoing: true, BadShare: -0.1}, "bad share -0.1, want 0 to 1"},
		{"bad share over 1", Traffic{Clients: 1, KeepGoing: true, BadShare: 1.5}, "bad share 1.5, want 0 to 1"},
		{"bad share not a number", Traffic{Clients: 1, KeepGoing: true, BadShare: math.NaN()}, "bad share NaN, want 0 to 1"},
		{"bad share without keep-going", Traffic{Clients: 1, BadShare: 0.1}, "bad share 0.1 needs keep-going"},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			newPoster := func() *Poster {
				t.Errorf("Send made a Poster for traffic it refuses")
				return nil
			}
			_, err := Send(t.Context(), testConfig(), tt.traffic, newPoster)
			if err == nil || !strings.Contains(err.Error(), tt.wantInMsg) {
				t.Errorf("Send(%+v) = %v, want an error containing %q", tt.traffic, err, tt.wantInMsg)
			}
		})
	}
}

// Traffic at each of its bounds is accepted.
func TestTrafficAcceptsItsBounds(t *testing.T) {
	for _, traffic := range []Traffic{
		{Clients: 1},
		{Clients: MaxClients},
		{Clients: 1, Pace: MinPace},
		{Clients: 1, Pace: MaxPace},
		{Clients: 1, KeepGoing: true, BadShare: 1},
	} {
		if err := traffic.validate(); err != nil {
			t.Errorf("validate(%+v) = %v, want nil", traffic, err)
		}
	}
}

// liveArrival is a batch a liveService received, and when, by the fake clock.
type liveArrival struct {
	at    time.Time
	batch envelope.Batch
}

// liveService is an http.RoundTripper that stands in for the ingest service in
// a synctest bubble, whose fake clock a real connection would hold up. It keeps
// each batch it's sent, and answers with the status answer returns.
type liveService struct {
	t        *testing.T
	arrivals chan liveArrival
	answer   func(*http.Request, envelope.Batch) int
}

// liveCapacity is the most batches a liveService keeps: more than any test's
// run sends.
const liveCapacity = 10_000

func newLiveService(t *testing.T, answer func(*http.Request, envelope.Batch) int) *liveService {
	return &liveService{t: t, arrivals: make(chan liveArrival, liveCapacity), answer: answer}
}

func (s *liveService) RoundTrip(r *http.Request) (*http.Response, error) {
	batch, err := decodeGzipBatch(r)
	if err != nil {
		return nil, err
	}
	select {
	case s.arrivals <- liveArrival{at: time.Now(), batch: batch}:
	default:
		s.t.Errorf("the service received more than the %d batches it keeps", liveCapacity)
	}
	status := s.answer(r, batch)
	if err := r.Context().Err(); err != nil {
		return nil, err
	}
	body := "refused by the test"
	if status == http.StatusOK {
		body = fmt.Sprintf(`{"accepted":%d,"duplicates":0}`, len(batch.Events))
	}
	return &http.Response{
		StatusCode: status,
		Status:     fmt.Sprintf("%d %s", status, http.StatusText(status)),
		Body:       io.NopCloser(strings.NewReader(body)),
		Request:    r,
	}, nil
}

// newPoster returns a Poster sending to s.
func (s *liveService) newPoster() *Poster {
	return NewPoster(&http.Client{Transport: s}, "http://ingest.invalid/v1/events")
}

// received returns the batches s received, in order of arrival, once the run
// that sent them is over.
func (s *liveService) received() []liveArrival {
	close(s.arrivals)
	var got []liveArrival
	for a := range s.arrivals {
		got = append(got, a)
	}
	return got
}

// sendLiveFor runs SendLive against a liveService that answers with answer,
// until lasting has passed on the bubble's clock, and returns what the service
// received, failing the test unless the run ends with no error and its totals
// count every batch. It must run in a synctest bubble.
func sendLiveFor(t *testing.T, lasting time.Duration, cfg Config, traffic Traffic, answer func(*http.Request, envelope.Batch) int) []liveArrival {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), lasting)
	defer cancel()
	srv := newLiveService(t, answer)
	summary, err := SendLive(ctx, cfg, traffic, srv.newPoster)
	if err != nil {
		t.Fatalf("SendLive = %v, want no error: ctx ended the run", err)
	}
	arrivals := srv.received()
	if summary.Totals.Batches != len(arrivals) {
		t.Errorf("Totals.Batches = %d, want the %d the service received", summary.Totals.Batches, len(arrivals))
	}
	return arrivals
}

// liveConfig returns the Config of a real-time run at load times the 1x load.
func liveConfig(load int, rate Rate) Config {
	return Config{Seed: 1, Installs: load * InstallsAt1x, Rate: rate}
}

// countEvents returns how many events batches hold.
func countEvents(batches []envelope.Batch) int {
	events := 0
	for _, b := range batches {
		events += len(b.Events)
	}
	return events
}

// requireWithin fails the test unless got is within share of want.
func requireWithin(t *testing.T, what string, got, want, share float64) {
	t.Helper()
	if math.Abs(got-want) > share*want {
		t.Errorf("%s: %.0f, want %.1f within %g%%", what, got, want, share*100)
	}
}

// A real-time run's hour holds an hour's share of a simulated day's batches and
// events, evenly spaced, each dated as it's sent. The simulated day is counted,
// not worked out from the pace's own formula.
//
// Each tolerance is over four standard deviations of the random counts: at
// most 0.6% for the simulated day's batches, and 2.6% for the events of 395
// lean batches, the fewest an hour here holds.
func TestSendLiveKeepsTheSimulatedDaysRate(t *testing.T) {
	for _, tt := range []struct {
		desc    string
		load    int
		rate    Rate
		clients int
	}{
		{"1x lean", 1, Lean, 1},
		{"10x lean, four clients", 10, Lean, 4},
		{"1x typical", 1, Typical, 1},
	} {
		t.Run(tt.desc, func(t *testing.T) {
			day := collect(t, Config{Seed: 1, Installs: InstallsAt1x, Rate: tt.rate, Start: testConfig().Start, Days: 1})
			// The load's share of the day's batches for one hour.
			hour := float64(tt.load) / 24
			synctest.Test(t, func(t *testing.T) {
				arrivals := sendLiveFor(t, time.Hour, liveConfig(tt.load, tt.rate), Traffic{Clients: tt.clients}, accept)
				batches := liveBatches(arrivals)
				requireWithin(t, "batches in an hour", float64(len(batches)), hour*float64(len(day)), 0.03)
				requireWithin(t, "events in an hour", float64(countEvents(batches)), hour*float64(countEvents(day)), 0.12)
				spacing(t, arrivals)
				requireDatedAsSent(t, arrivals)
			})
		})
	}
}

func liveBatches(arrivals []liveArrival) []envelope.Batch {
	batches := make([]envelope.Batch, len(arrivals))
	for i, a := range arrivals {
		batches[i] = a.batch
	}
	return batches
}

// spacing returns the time between arrivals, failing the test unless it's the
// same throughout.
func spacing(t *testing.T, arrivals []liveArrival) time.Duration {
	t.Helper()
	if len(arrivals) < 3 {
		t.Fatalf("the service received %d batches, too few to space", len(arrivals))
	}
	want := arrivals[1].at.Sub(arrivals[0].at)
	for i, a := range arrivals[2:] {
		if got := a.at.Sub(arrivals[i+1].at); got != want {
			t.Fatalf("batch %d came %v after the one before it, want %v, as between the first two", i+2, got, want)
		}
	}
	return want
}

// requireDatedAsSent fails the test unless each batch's sent_at is when it was
// sent, to the millisecond, and each of its events is dated within liveSpan
// before that, none after it, at the instant its id holds.
func requireDatedAsSent(t *testing.T, arrivals []liveArrival) {
	t.Helper()
	for i, a := range arrivals {
		if want := a.at.Truncate(time.Millisecond); !a.batch.SentAt.Equal(want) {
			t.Fatalf("batch %d has sent_at %v, want %v, when it was sent", i, a.batch.SentAt, want)
		}
		for _, event := range a.batch.Events {
			requireDatedBefore(t, event, a.at)
		}
	}
}

// requireDatedBefore fails the test unless event is dated within liveSpan
// before sent, or at it, at the instant its id holds.
func requireDatedBefore(t *testing.T, event envelope.Event, sent time.Time) {
	t.Helper()
	if age := sent.Sub(event.EventTime); age < 0 || age >= liveSpan {
		t.Fatalf("an event dated %v was sent at %v, want it dated within the %v before", event.EventTime, sent, liveSpan)
	}
	if at := idInstant(t, event); !event.EventTime.Equal(at) {
		t.Fatalf("event %s is dated %v, want %v, the instant its id holds", event.ID, event.EventTime, at)
	}
}

// After a stall far longer than maxLag, the service gets one batch at once and
// the next an interval later: the missed ones are skipped. The first is dated as
// it's sent, not from before the stall.
func TestSendLiveSkipsWhatAStallHeldUp(t *testing.T) {
	for _, clients := range []int{1, 4} {
		t.Run(fmt.Sprintf("%d clients", clients), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { requireSkipsAStall(t, clients) })
		})
	}
}

// requireSkipsAStall fails the test unless a run with the given number of
// clients, against a service that stalls, goes on at its pace once the service
// is back. It must run in a synctest bubble.
func requireSkipsAStall(t *testing.T, clients int) {
	t.Helper()
	const calm, stall = 30 * time.Second, 10 * time.Minute
	from := time.Now().Add(calm)
	until := from.Add(stall)
	stalling := func(r *http.Request, _ envelope.Batch) int {
		if !time.Now().Before(from) {
			waitUntil(r.Context(), until)
		}
		return http.StatusOK
	}
	arrivals := sendLiveFor(t, calm+stall+calm, liveConfig(10, Lean), Traffic{Clients: clients}, stalling)
	requireDatedAsSent(t, arrivals)
	held, after := firstFrom(t, arrivals, from), firstFrom(t, arrivals, until)
	if got := after - held; got != clients {
		t.Errorf("the service was sent %d batches while it stalled, want %d, one from each client", got, clients)
	}
	if at := arrivals[after].at; !at.Equal(until) {
		t.Errorf("the first batch after the stall came %v after the service was back, want it at once", at.Sub(until))
	}
	if got, want := spacing(t, arrivals[after:]), spacing(t, arrivals[:held]); got != want {
		t.Errorf("batches came %v apart after the stall, want %v, as before it", got, want)
	}
}

// waitUntil waits until at, or until ctx is done.
func waitUntil(ctx context.Context, at time.Time) {
	select {
	case <-time.After(time.Until(at)):
	case <-ctx.Done():
	}
}

// firstFrom returns the index of the first of arrivals to come at at or later.
func firstFrom(t *testing.T, arrivals []liveArrival, at time.Time) int {
	t.Helper()
	i := slices.IndexFunc(arrivals, func(a liveArrival) bool { return !a.at.Before(at) })
	if i < 0 {
		t.Fatalf("none of the %d batches came at %v or later", len(arrivals), at)
	}
	return i
}

// ctx done ends a real-time run with no error, whatever its cause, both while
// the run waits for its pace and while a client waits for an answer, whose
// request it counts nowhere.
func TestSendLiveEndsWithNoErrorOnceCtxIsDone(t *testing.T) {
	for _, tt := range []struct {
		desc string
		// answered is how many batches are answered before one is held.
		answered int
	}{
		{"waiting for the pace", math.MaxInt},
		{"waiting for an answer", 3},
	} {
		t.Run(tt.desc, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { requireEndsCleanly(t, tt.answered) })
		})
	}
}

// requireEndsCleanly fails the test unless a run whose service answers the
// given number of batches and holds any after them ends with no error as its
// ctx is cancelled, counting the batches answered. It must run in a synctest
// bubble.
func requireEndsCleanly(t *testing.T, answered int) {
	t.Helper()
	ctx, cancel := context.WithCancelCause(t.Context())
	stop := time.AfterFunc(10*time.Second, func() { cancel(errors.New("a signal, for the test")) })
	defer stop.Stop()
	var requests int
	srv := newLiveService(t, func(r *http.Request, _ envelope.Batch) int {
		requests++
		if requests > answered {
			<-r.Context().Done()
		}
		return http.StatusOK
	})
	summary, err := SendLive(ctx, liveConfig(10, Lean), Traffic{Clients: 1}, srv.newPoster)
	if err != nil {
		t.Errorf("SendLive = %v, want no error: ctx ended the run", err)
	}
	if want := min(len(srv.received()), answered); summary.Totals.Batches != want || want == 0 {
		t.Errorf("Totals.Batches = %d, want the %d answered, and at least one", summary.Totals.Batches, want)
	}
	if len(summary.Failed) != 0 {
		t.Errorf("Failed = %v, want none", summary.Failed)
	}
}

// An answer other than 200 ends a real-time run with its error, as it ends a
// simulated one, and with KeepGoing the run goes past it.
func TestSendLiveTreatsARefusalAsSendDoes(t *testing.T) {
	refuseAll := func(*http.Request, envelope.Batch) int { return http.StatusBadRequest }
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		srv := newLiveService(t, refuseAll)
		summary, err := SendLive(ctx, liveConfig(10, Lean), Traffic{Clients: 1}, srv.newPoster)
		if answer, ok := errors.AsType[*statusError](err); !ok || answer.code != http.StatusBadRequest {
			t.Errorf("SendLive = %v, want the error for the 400", err)
		}
		if want := map[int]int{http.StatusBadRequest: 1}; !maps.Equal(summary.Failed, want) {
			t.Errorf("Failed = %v, want %v", summary.Failed, want)
		}

		goingOn := newLiveService(t, refuseAll)
		summary, err = SendLive(ctx, liveConfig(10, Lean), Traffic{Clients: 1, KeepGoing: true}, goingOn.newPoster)
		if err != nil {
			t.Errorf("SendLive with KeepGoing = %v, want no error: ctx ended the run", err)
		}
		if got := len(goingOn.received()); got < 2 || summary.Failed[http.StatusBadRequest] != got {
			t.Errorf("Failed = %v, want each of the %d batches' 400, and more than one", summary.Failed, got)
		}
	})
}

// A refusal stays a real-time run's error when ctx is done before the run is
// over, as by a Ctrl+C while another client's request is cut off.
func TestSendLiveKeepsARefusalThatCameBeforeCtxWasDone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var requests atomic.Int32
		second := make(chan struct{})
		srv := newLiveService(t, func(r *http.Request, _ envelope.Batch) int {
			if requests.Add(1) == 1 {
				<-second
				return http.StatusBadRequest
			}
			close(second)
			// The refusal ends this request, and SendLive waits for it.
			<-r.Context().Done()
			cancel()
			return http.StatusOK
		})
		_, err := SendLive(ctx, liveConfig(10, Lean), Traffic{Clients: 2}, srv.newPoster)
		if answer, ok := errors.AsType[*statusError](err); !ok || answer.code != http.StatusBadRequest {
			t.Errorf("SendLive = %v, want the error for the 400", err)
		}
	})
}

// A real-time run makes the share of its batches asked for invalid, with both
// faults, as a simulated one does.
func TestSendLiveMakesTheBadShareInvalid(t *testing.T) {
	const share = 0.1
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		srv := newLiveService(t, refuseBad)
		summary, err := SendLive(ctx, liveConfig(10, Lean), Traffic{Clients: 1, KeepGoing: true, BadShare: share}, srv.newPoster)
		if err != nil {
			t.Fatalf("SendLive = %v, want no error: ctx ended the run", err)
		}
		total := len(srv.received())
		badName, unencoded := summary.Failed[http.StatusBadRequest], summary.Failed[http.StatusUnsupportedMediaType]
		if badName == 0 || unencoded == 0 || summary.Totals.Batches+badName+unencoded != total {
			t.Errorf("summary %+v for %d batches, want some 400s and some 415s, and each batch counted once", summary, total)
		}
		// About 3,950 batches at 0.1 have a standard deviation of 0.005 in the
		// share bad, so 0.03 is six.
		if got := float64(badName+unencoded) / float64(total); math.Abs(got-share) > 0.03 {
			t.Errorf("%d of %d batches bad, a share of %.3f; want %.1f within 0.03", badName+unencoded, total, got, share)
		}
	})
}

// SendLive refuses, before it sends anything, a load whose pace is outside
// MinPace to MaxPace, naming the load and the rate, and the cfg and traffic Send
// refuses.
func TestSendLiveRefusesWhatItCantSend(t *testing.T) {
	fast, slow := liveConfig(10_000, Lean), Config{Installs: 100, Rate: Lean}
	outside := func(cfg Config, pace string) string {
		return fmt.Sprintf("%d installs sending %d events a month each make %s batches a second in real time, want %g to %g: change the load or the rate",
			cfg.Installs, cfg.Rate, pace, MinPace, MaxPace)
	}
	for _, tt := range []struct {
		desc      string
		cfg       Config
		traffic   Traffic
		wantInMsg string
	}{
		{"a load past the fastest pace", fast, Traffic{Clients: 1}, outside(fast, "1097")},
		{"a load under the slowest pace", slow, Traffic{Clients: 1}, outside(slow, "0.0007316")},
		{"no installs", liveConfig(0, Lean), Traffic{Clients: 1}, "installs 0, want at least 1"},
		{"no clients", liveConfig(1, Lean), Traffic{}, fmt.Sprintf("clients 0, want 1 to %d", MaxClients)},
	} {
		t.Run(tt.desc, func(t *testing.T) {
			newPoster := func() *Poster {
				t.Errorf("SendLive made a Poster for a run it refuses")
				return nil
			}
			_, err := SendLive(t.Context(), tt.cfg, tt.traffic, newPoster)
			if err == nil || !strings.Contains(err.Error(), tt.wantInMsg) {
				t.Errorf("SendLive = %v, want an error containing %q", err, tt.wantInMsg)
			}
		})
	}
}
