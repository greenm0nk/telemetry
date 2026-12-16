package generator

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
)

// MaxClients bounds Traffic.Clients: each client's Poster keeps a compressor
// of about 1 MB.
const MaxClients = 64

// MaxAttempts bounds how many times a batch answered 500 is sent, the first
// time included: a real client gives up on a batch after a few tries, and a
// service that always answers 500 would otherwise hold the run on one batch.
const MaxAttempts = 3

// MinPace and MaxPace bound a Traffic.Pace other than 0, in batches a second,
// so the time between batches is between 1,000 s and 1 ms: the range the
// pacer was measured to keep.
const (
	MinPace = 0.001
	MaxPace = 1000.0
)

// maxLag is how far behind its pace a run may fall before the pace starts
// again from then: a run held up for longer, as by a service that stalled,
// would otherwise send every batch it's behind on at once.
const maxLag = time.Second

// Traffic says how Send and SendLive post a run's batches.
type Traffic struct {
	// Clients is how many batches are posted at once, each client with a
	// Poster of its own, from 1 to MaxClients. Their requests overlap only
	// when batches come faster than the service answers them: with a Pace
	// well below that, each is answered before the next goes out.
	Clients int
	// Pace is how many batches a second are sent, across all the clients, at
	// a steady rate: 0, as fast as the clients go, or from MinPace to MaxPace.
	// Batches held up, by a late wake-up or by every client being busy, are
	// made up for by sending the next ones at once until the run is back on
	// pace, unless it fell more than a second behind: then the pace starts
	// again from then. A batch sent again after a 500 goes at once, outside
	// the pace. SendLive sets its own.
	Pace float64
	// KeepGoing carries on past an answer other than 200, and sends a batch
	// answered 500 again, up to MaxAttempts times in all, as the service asks.
	// Without it, the first such answer ends the run. A request that gets no
	// answer, as when the service is down, ends the run either way.
	KeepGoing bool
	// BadShare is the share of batches, from 0 to 1, made invalid, chosen from
	// the run's seed. It needs KeepGoing, since the service refuses each one.
	BadShare float64
}

func (t Traffic) validate() error {
	switch {
	case t.Clients < 1 || t.Clients > MaxClients:
		return fmt.Errorf("clients %d, want 1 to %d", t.Clients, MaxClients)
	case !validPace(t.Pace):
		return fmt.Errorf("pace %g batches a second, want 0, as fast as the clients go, or %g to %g", t.Pace, MinPace, MaxPace)
	case math.IsNaN(t.BadShare) || t.BadShare < 0 || t.BadShare > 1:
		return fmt.Errorf("bad share %g, want 0 to 1", t.BadShare)
	case t.BadShare > 0 && !t.KeepGoing:
		return fmt.Errorf("bad share %g needs keep-going: the first bad batch's answer would end the run", t.BadShare)
	}
	return nil
}

// validPace reports whether pace is 0 or from MinPace to MaxPace; NaN isn't.
func validPace(pace float64) bool {
	return pace == 0 || (pace >= MinPace && pace <= MaxPace)
}

// Summary is what a run's clients sent and what the service answered.
type Summary struct {
	// Totals sums the clients' Totals: the batches answered with a 200.
	Totals Totals
	// Failed counts the other answers by status code, such as 400. It's
	// empty when there were none.
	Failed map[int]int
}

// add adds p's counts to s.
func (s *Summary) add(p *Poster) {
	s.Totals.Batches += p.totals.Batches
	s.Totals.Events += p.totals.Events
	s.Totals.Accepted += p.totals.Accepted
	s.Totals.Duplicates += p.totals.Duplicates
	for status, n := range p.failed {
		s.Failed[status] += n
	}
}

// Send makes the batches cfg describes, as Generate does, and posts them as
// traffic says, each client through a Poster newPoster returns for it.
// newPoster is called once for each client and must return a new Poster each
// time, since a Poster isn't safe for concurrent use. Send returns what was
// sent and answered, and the error that ended the run, if one did: an answer
// other than 200 without KeepGoing, a request with no answer, or ctx done.
// Whatever ends a run early also cuts off every request still waiting for an
// answer. The Summary counts those requests nowhere, nor a request with no
// answer, such as one that timed out, though the service may have stored
// their batches.
//
// The batches are handed to the clients in Generate's order, and the bad ones
// are chosen in that order from cfg.Seed, so the same cfg and traffic make the
// same batches bad, with any number of clients and however their requests
// interleave.
func Send(ctx context.Context, cfg Config, traffic Traffic, newPoster func() *Poster) (Summary, error) {
	return runClients(ctx, traffic, newPoster, func(ctx context.Context, out chan<- outgoing) error {
		pace := newPacer(traffic.Pace)
		defer pace.stop()
		return Generate(cfg, dispatch(ctx, newFaultPicker(cfg.Seed, traffic.BadShare), pace, out))
	})
}

// SendLive posts batches of events dated within the minute before each is sent,
// at a steady pace with the simulated days' mean rate, until ctx is done, which
// is no error. Otherwise it treats newPoster, and whatever ends the run, as Send
// does. It doesn't use cfg's Start and Days, nor traffic's Pace.
func SendLive(ctx context.Context, cfg Config, traffic Traffic, newPoster func() *Poster) (Summary, error) {
	if err := cfg.validateLoad(); err != nil {
		return Summary{}, err
	}
	pace, err := cfg.livePace()
	if err != nil {
		return Summary{}, err
	}
	traffic.Pace = pace
	summary, err := runClients(ctx, traffic, newPoster, func(ctx context.Context, out chan<- outgoing) error {
		return feedLive(ctx, cfg, traffic, out)
	})
	// A refusal that came before ctx was done stays the run's error.
	if ctx.Err() != nil && errors.Is(err, context.Cause(ctx)) {
		return summary, nil
	}
	return summary, err
}

// runClients posts the batches feed hands out, through a client for each of
// traffic's, until feed returns or a client's post ends the run, and returns
// what they sent and the error that ended the run, if one did. feed returns
// its ctx's cause once ctx is done.
func runClients(ctx context.Context, traffic Traffic, newPoster func() *Poster, feed func(ctx context.Context, out chan<- outgoing) error) (Summary, error) {
	if err := traffic.validate(); err != nil {
		return Summary{}, err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	batches := make(chan outgoing)
	// Buffered, so no client waits to report.
	done := make(chan *Poster, traffic.Clients)
	for range traffic.Clients {
		c := client{poster: newPoster(), keepGoing: traffic.KeepGoing}
		go func() {
			c.run(ctx, cancel, batches)
			done <- c.poster
		}()
	}
	if err := feed(ctx, batches); err != nil {
		// Stops the clients, unless a client's error stopped feed, which stays
		// the cause.
		cancel(err)
	}
	close(batches)
	summary := Summary{Failed: make(map[int]int)}
	for range traffic.Clients {
		summary.add(<-done)
	}
	if ctx.Err() != nil {
		return summary, context.Cause(ctx)
	}
	return summary, nil
}

// outgoing is a batch on its way to a client, with the mistake it's sent with.
type outgoing struct {
	batch envelope.Batch
	fault fault
	// posted, unless it's nil, gets a value once the batch's client is free
	// again. It must have room for it.
	posted chan<- struct{}
}

// dispatch returns the send function Send gives Generate, so it runs in
// Generate's goroutine alone: it chooses each batch's fault in Generate's
// order, waits for pace, and hands the batch to the first client free, until
// ctx is done.
func dispatch(ctx context.Context, faults faultPicker, pace *pacer, out chan<- outgoing) func(envelope.Batch) error {
	return func(batch envelope.Batch) error {
		next := outgoing{batch: batch, fault: faults.next()}
		if err := pace.wait(ctx); err != nil {
			return err
		}
		return handOut(ctx, out, next)
	}
}

// feedLive hands out batches dated now at traffic's pace, until ctx is done. It
// makes each only once a client is free and its time has come, so its events'
// times are never stale.
func feedLive(ctx context.Context, cfg Config, traffic Traffic, out chan<- outgoing) error {
	r := newRun(cfg)
	faults := newFaultPicker(cfg.Seed, traffic.BadShare)
	free := make(chan struct{}, traffic.Clients)
	for range traffic.Clients {
		free <- struct{}{}
	}
	pace := newPacer(traffic.Pace)
	defer pace.stop()
	for {
		select {
		case <-free:
		case <-ctx.Done():
			return context.Cause(ctx)
		}
		if err := pace.wait(ctx); err != nil {
			return err
		}
		batch, err := r.liveBatch(time.Now())
		if err != nil {
			return err
		}
		if err := handOut(ctx, out, outgoing{batch: batch, fault: faults.next(), posted: free}); err != nil {
			return err
		}
	}
}

// handOut hands next to the first client free, or returns ctx's cause once ctx
// is done.
func handOut(ctx context.Context, out chan<- outgoing, next outgoing) error {
	select {
	case out <- next:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

// pacer spaces batches out at a steady pace by deadlines: each batch is due
// one interval after the one before it was due, not after it went out, so a
// batch held up is made up for by the ones after it. A ticker would drop the
// ticks it couldn't deliver, and fall behind for good. A pacer more than
// maxLag behind starts the pace again from then. Its zero value doesn't wait.
type pacer struct {
	interval time.Duration
	// next is when the last batch waited for was due.
	next  time.Time
	timer *time.Timer
}

// newPacer returns a pacer for pace batches a second, whose first batch is due
// one interval from now, and which doesn't wait when pace is 0.
func newPacer(pace float64) *pacer {
	if pace == 0 {
		return &pacer{}
	}
	return &pacer{interval: time.Duration(float64(time.Second) / pace), next: time.Now()}
}

// wait returns when p's next batch is due: at once if it's due already or p
// doesn't wait, or with ctx's cause once ctx is done.
func (p *pacer) wait(ctx context.Context) error {
	if p.interval == 0 {
		return nil
	}
	now := time.Now()
	p.next = p.next.Add(p.interval)
	if now.Sub(p.next) > maxLag {
		p.next = now
	}
	due := p.next.Sub(now)
	if due <= 0 {
		return nil
	}
	if p.timer == nil {
		p.timer = time.NewTimer(due)
	} else {
		// Since Go 1.23, Reset also drops a firing the last wait didn't
		// receive, when ctx ended it.
		p.timer.Reset(due)
	}
	select {
	case <-p.timer.C:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

// stop stops p's timer, if it has one.
func (p *pacer) stop() {
	if p.timer != nil {
		p.timer.Stop()
	}
}

// client posts batches through a Poster of its own, since a Poster isn't safe
// for concurrent use.
type client struct {
	poster    *Poster
	keepGoing bool
}

// run posts each batch from batches until batches is closed, or until a post
// ends the run, which run then cancels with that post's error.
func (c client) run(ctx context.Context, cancel context.CancelCauseFunc, batches <-chan outgoing) {
	for b := range batches {
		if err := c.send(ctx, b); err != nil {
			cancel(err)
			return
		}
		if b.posted != nil {
			b.posted <- struct{}{}
		}
	}
}

// send posts b, and returns nil if the run goes on: after a 200, or with
// keepGoing after any other answer. With keepGoing, a batch answered 500 is
// sent again, up to MaxAttempts times in all, as the service asks: it drops
// any of the batch's events it already stored, so none is stored twice.
func (c client) send(ctx context.Context, b outgoing) error {
	for attempt := 1; ; attempt++ {
		err := b.fault.post(ctx, c.poster, b.batch)
		if err == nil || !c.keepGoing {
			return err
		}
		answer, ok := errors.AsType[*statusError](err)
		if !ok {
			// No answer to go past.
			return err
		}
		if answer.code != http.StatusInternalServerError || attempt == MaxAttempts {
			return nil
		}
	}
}
