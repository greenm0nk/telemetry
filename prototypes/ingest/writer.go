package ingest

import (
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"log/slog"
	"runtime/debug"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
)

var (
	// errWriterStopped is returned to a handler that offers records after the
	// writer has stopped, as when a shutdown outlasts its timeout.
	errWriterStopped = errors.New("writer stopped")
	// errAnswerLost is wrapped by the error for a handler whose request ended
	// after the writer took its batch: the batch may be stored.
	errAnswerLost = errors.New("no answer, the batch may be stored")
	// errStoreFailed is wrapped by the error for a batch the sink failed to
	// store. The writer has logged it.
	errStoreFailed = errors.New("batch not stored")
	// errSinkPanicked is wrapped by the error for a sink write that panicked.
	errSinkPanicked = errors.New("sink panicked")
)

// Totals counts what the service stored in one run.
type Totals struct {
	// Batches counts the batches stored or found to be all duplicates, re-sent
	// ones included. A batch whose store failed isn't counted.
	Batches int
	// Accepted counts the events stored.
	Accepted int
	// Duplicates counts the events dropped because the service had stored
	// them recently.
	Duplicates int
}

// entry is a validated event on its way to the writer, with its parsed id:
// two spellings of one id can't both be stored.
type entry struct {
	key    envelope.EventID
	record Record
}

// writer is the one goroutine that owns the record of events stored recently
// and the sink. Handlers hand it a batch's entries over a channel and wait for
// its answer.
//
// It's a single owner rather than a mutex by the project's rule that locks
// aren't the primary form of synchronization. One goroutine checks the ids and
// writes the sink in turn, so no second copy of an event can be stored between
// the check and the write, and no handler shares state.
//
// It logs every failure to store a batch it took, so a failure is logged even
// when the handler that sent the batch has gone; the handler logs only what
// happened before the handover and after it. It also marks each one in the
// service's state, so the service reports itself degraded.
type writer struct {
	sink Sink
	// grouping is how many batches one sink write holds, as a GroupingSink
	// asks; one for any other sink.
	grouping Grouping
	logger   *slog.Logger
	state    *serviceState
	requests chan writeRequest
	// done is closed when run returns, so a handler never waits on a writer
	// that's gone.
	done chan struct{}
}

type writeRequest struct {
	entries []entry
	// reply has room for one answer, so the writer never blocks on a handler
	// that has given up.
	reply chan writeReply
}

type writeReply struct {
	result envelope.Result
	err    error
}

// newWriter returns a writer that stores batches through sink, logging to
// logger and marking each failed store in state; when sink is a GroupingSink,
// groups batches as it asks; and, when sink is a DatabaseSink, records each
// write in writes.
func newWriter(sink Sink, logger *slog.Logger, writes sinkWriteMetrics, state *serviceState) *writer {
	// Asked of sink itself: the wrappers below don't pass the question on.
	grouping := Grouping{MaxBatches: 1}
	if g, ok := sink.(GroupingSink); ok {
		grouping = g.Grouping()
	}
	var guarded Sink = recoveringSink{sink: sink, logger: logger}
	if db, ok := sink.(DatabaseSink); ok {
		// Outside the recovery, so a write that panics is recorded as failed.
		guarded = timedSink{sink: guarded, system: db.DBSystemName(), writes: writes}
	}
	return &writer{
		sink:     guarded,
		grouping: grouping,
		logger:   logger,
		state:    state,
		requests: make(chan writeRequest),
		done:     make(chan struct{}),
	}
}

// run serves requests until ctx is done, then returns the run's totals. Call
// it once, in its own goroutine. Sink writes use ctx, so it should outlive the
// HTTP server's shutdown: a handler's own context ending doesn't cut off a
// write the writer has started.
func (w *writer) run(ctx context.Context) Totals {
	defer close(w.done)
	l := newLedger(maxRememberedIDs)
	for {
		select {
		case <-ctx.Done():
			return l.totals
		case first := <-w.requests:
			w.storeGroup(ctx, &l, w.collect(ctx, first))
		}
	}
}

// collect returns first and the requests that join it in one write, up to
// the grouping's most: those already waiting or, with a wait, those that come
// within it. Once ctx is done it takes no more; the writer still answers
// those it took.
func (w *writer) collect(ctx context.Context, first writeRequest) []writeRequest {
	group := []writeRequest{first}
	// Nil without a wait, so it's never ready.
	var waited <-chan time.Time
	if w.grouping.Wait > 0 {
		timer := time.NewTimer(w.grouping.Wait)
		defer timer.Stop()
		waited = timer.C
	}
	for len(group) < w.grouping.MaxBatches {
		req, ok := w.next(ctx, waited)
		if !ok {
			break
		}
		group = append(group, req)
	}
	return group
}

// next returns a request to join the group, and whether one came: one
// waiting now when waited is nil, else the first to come before waited is
// ready. It takes none once ctx is done.
func (w *writer) next(ctx context.Context, waited <-chan time.Time) (writeRequest, bool) {
	if ctx.Err() != nil {
		return writeRequest{}, false
	}
	if waited == nil {
		select {
		case req := <-w.requests:
			return req, true
		default:
			return writeRequest{}, false
		}
	}
	select {
	case req := <-w.requests:
		return req, true
	case <-waited:
	case <-ctx.Done():
	}
	return writeRequest{}, false
}

// storeGroup stores the batches of group in one sink write, then answers
// each request. A failed write is logged once, and answers every request with
// its error, even one with nothing new: that client sends its batch again,
// which at-least-once delivery allows.
func (w *writer) storeGroup(ctx context.Context, l *ledger, group []writeRequest) {
	batches := make([][]entry, len(group))
	events := 0
	for i, req := range group {
		batches[i] = req.entries
		events += len(req.entries)
	}
	results, err := l.store(ctx, w.sink, batches)
	if err != nil {
		w.logger.Error("batch not stored", "batches", len(group), "events", events, "err", err)
		// Before the answers, so the service reports itself degraded by the
		// time a client hears of the failure.
		w.state.markWriteFailed()
	}
	for i, req := range group {
		reply := writeReply{err: err}
		if err == nil {
			reply.result = results[i]
		}
		req.reply <- reply
	}
}

// add hands entries to the writer and waits for its answer.
func (w *writer) add(ctx context.Context, entries []entry) (envelope.Result, error) {
	reply := make(chan writeReply, 1)
	select {
	case w.requests <- writeRequest{entries: entries, reply: reply}:
	case <-w.done:
		return envelope.Result{}, errWriterStopped
	case <-ctx.Done():
		return envelope.Result{}, fmt.Errorf("hand batch to writer: %w", context.Cause(ctx))
	}
	// The writer took the request, so it answers before it can stop.
	select {
	case r := <-reply:
		return r.result, r.err
	case <-ctx.Done():
		return envelope.Result{}, fmt.Errorf("wait for writer: %w: %w", errAnswerLost, context.Cause(ctx))
	}
}

// recoveringSink turns a panic in the sink it wraps into an error, logged with
// its stack, so a faulty sink fails one write instead of the whole service.
type recoveringSink struct {
	sink   Sink
	logger *slog.Logger
}

func (s recoveringSink) Write(ctx context.Context, records []Record) (err error) {
	defer func() {
		if p := recover(); p != nil {
			s.logger.Error("sink panicked", "panic", p, "stack", string(debug.Stack()))
			err = fmt.Errorf("%w: %v", errSinkPanicked, p)
		}
	}()
	return s.sink.Write(ctx, records)
}

// ledger is the writer's state; only the writer goroutine touches it.
type ledger struct {
	recent recentIDs
	// seed keys the hash of an event's tenant and app, fresh for each run.
	seed   maphash.Seed
	totals Totals
}

// newLedger returns a ledger that remembers at most limit events.
func newLedger(limit int) ledger {
	return ledger{recent: newRecentIDs(limit), seed: maphash.MakeSeed()}
}

// claimed is an entry the ledger has recorded as stored, with its key.
type claimed struct {
	key    dedupKey
	record Record
}

// store writes the new events of batches in one sink write, each event once,
// and returns each batch's answer, in order: the events stored recently, or
// claimed by a batch before it, are its duplicates. A group with nothing new
// doesn't reach the sink. If the write fails, no batch is counted.
func (l *ledger) store(ctx context.Context, sink Sink, batches [][]entry) ([]envelope.Result, error) {
	if latest := latestIngest(batches); !latest.IsZero() {
		l.recent.forgetBefore(latest)
	}
	// Trimmed before the claims, so a failed write can undo them exactly.
	l.recent.trim()
	results := make([]envelope.Result, len(batches))
	var fresh []claimed
	for i, entries := range batches {
		before := len(fresh)
		fresh = l.claim(fresh, entries)
		accepted := len(fresh) - before
		results[i] = envelope.Result{Accepted: accepted, Duplicates: len(entries) - accepted}
	}
	if err := l.write(ctx, sink, fresh); err != nil {
		return nil, err
	}
	l.totals.Batches += len(results)
	for _, r := range results {
		l.totals.Accepted += r.Accepted
		l.totals.Duplicates += r.Duplicates
	}
	return results, nil
}

// latestIngest returns the latest ingest time of batches, whose entries each
// share one, or the zero time if none has entries.
func latestIngest(batches [][]entry) time.Time {
	var latest time.Time
	for _, entries := range batches {
		if len(entries) > 0 && entries[0].record.IngestedAt.After(latest) {
			latest = entries[0].record.IngestedAt
		}
	}
	return latest
}

// claim records the entries not stored or claimed recently, each once, and
// returns fresh with them appended.
func (l *ledger) claim(fresh []claimed, entries []entry) []claimed {
	for _, e := range entries {
		k := dedupKey{scope: l.scopeOf(e.record), id: e.key}
		if l.recent.contains(k) {
			continue
		}
		l.recent.add(k, e.record.IngestedAt)
		fresh = append(fresh, claimed{key: k, record: e.record})
	}
	return fresh
}

// scopeOf hashes the record's tenant and app: an id is unique within them,
// not across them.
func (l *ledger) scopeOf(r Record) uint64 {
	return maphash.Comparable(l.seed, [2]string{r.Tenant, r.App})
}

// write stores fresh through sink. If the sink fails, the clients will retry
// their batches, so the claims are undone: their events must be stored then.
// A sink that stored part of the write before failing then holds those events
// twice, which at-least-once delivery allows.
func (l *ledger) write(ctx context.Context, sink Sink, fresh []claimed) error {
	if len(fresh) == 0 {
		return nil
	}
	records := make([]Record, len(fresh))
	for i, c := range fresh {
		records[i] = c.record
	}
	if err := sink.Write(ctx, records); err != nil {
		l.recent.undo(keysOf(fresh))
		return fmt.Errorf("%w: %d events: %w", errStoreFailed, len(fresh), err)
	}
	return nil
}

func keysOf(fresh []claimed) []dedupKey {
	keys := make([]dedupKey, len(fresh))
	for i, c := range fresh {
		keys[i] = c.key
	}
	return keys
}
