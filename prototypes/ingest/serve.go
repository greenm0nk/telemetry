// Package ingest is the prototypes' ingest service: POST /v1/events reads a
// gzip JSON batch of envelope version 1, checks it against the contract rules
// prototypes/README.md lists and a prototype registry, stamps ingested_at,
// drops events stored recently, and writes the rest through a Sink. It doesn't
// check each event's consent. It never records the client's IP address. Run
// is a whole ingest command, so each prototype's command adds only its sink.
package ingest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"time"
)

// Server timeouts, so a slow or stalled client can't hold a connection open.
const (
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 30 * time.Second
	writeTimeout      = 30 * time.Second
	// rejectionWriteTimeout is how long a rejection has to be sent, from when
	// it's made. net/http starts the read deadline when a request starts, but
	// the write deadline only once its headers are read, so a body that stalls
	// until the read deadline would leave its 408 next to no time before the
	// write deadline, and the client no answer to retry on.
	rejectionWriteTimeout = 5 * time.Second
	idleTimeout           = 2 * time.Minute
	// shutdownTimeout bounds the wait for requests in flight at shutdown.
	shutdownTimeout = 10 * time.Second
)

// Serve runs the service on ln until ctx is done, writing accepted events
// through sink, and returns the run's totals. On shutdown it stops taking
// requests and lets those in flight finish before it stops the writer, so a
// batch already handed over is stored and answered. It waits at most 10 s for
// them, then closes their connections. Serve closes ln; if ctx is done before
// serving starts, ln may still be closing for a moment after Serve returns.
// The caller closes sink after Serve returns. Serve records no ops metrics:
// Run sets those up.
func Serve(ctx context.Context, ln net.Listener, sink Sink, logger *slog.Logger) (Totals, error) {
	return serve(ctx, ln, sink, logger, serveOptions{shutdownWait: shutdownTimeout, instruments: unmeasured()})
}

// serveOptions are how serve runs, besides where it listens, stores and logs.
type serveOptions struct {
	// shutdownWait bounds the wait for requests in flight at shutdown.
	shutdownWait time.Duration
	// instruments record each request, each write of a database sink, and the
	// service's state, in the ops metrics.
	instruments opsInstruments
}

// serve is Serve with opts. If a sink write outlasts opts.shutdownWait, the
// writer's context is cancelled, which the sink must heed, so serve still
// returns.
func serve(ctx context.Context, ln net.Listener, sink Sink, logger *slog.Logger, opts serveOptions) (Totals, error) {
	w := newWriter(sink, logger, opts.instruments.writes, opts.instruments.state)
	// The writer outlives ctx until the server has drained.
	writerCtx, stopWriter := context.WithCancel(context.WithoutCancel(ctx))
	defer stopWriter()
	totals := make(chan Totals, 1)
	go func() { totals <- w.run(writerCtx) }()

	h := &handler{writer: w, now: time.Now, registry: prototypeRegistry(), logger: logger}
	err := serveUntilDone(ctx, newServer(h, logger, opts.instruments.requests), ln, opts.shutdownWait, opts.instruments.state, goServe)
	stopWriter()
	return <-totals, err
}

// newServer returns the service's HTTP server, serving h at POST /v1/events,
// logging to logger and recording each request in requests.
func newServer(h http.Handler, logger *slog.Logger, requests requestMetrics) *http.Server {
	mux := http.NewServeMux()
	mux.Handle(eventsPattern, h)
	return &http.Server{
		// Measured outside recoverPanics, so a panic counts as the 500 it's
		// answered with.
		Handler:           requests.measure(recoverPanics(mux, logger)),
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelError),
	}
}

// serveUntilDone serves on ln until ctx is done or serving fails, then shuts
// srv down, waiting at most timeout for requests in flight. If serving fails
// or the wait runs out, it closes srv, so no connection lingers. Its error for
// a wait that runs out is marked as lost_requests, for Run's stop to count in
// ingest.shutdown.errors. It marks state ready as serving starts, failed if
// serving fails, and stopping once ctx is done, as the service's shutdown
// starts, even if the shutdown then fails: Run's stop reports how the run
// ended in the last values. It starts serving through start, which runs the
// serve it's given on a new goroutine: goServe, or in a test, a start that
// reads the state at the moment serving starts.
func serveUntilDone(ctx context.Context, srv *http.Server, ln net.Listener, timeout time.Duration, state *serviceState, start func(serve func())) error {
	// Before serving starts, so no request is answered while the service
	// still reports itself starting.
	state.markReady()
	served := make(chan error, 1)
	start(func() { served <- srv.Serve(ln) })
	select {
	case err := <-served:
		// Here, not only in Run's stop, so the service doesn't report ready
		// through the writer's drain and the sink's close.
		state.markFailed()
		return errors.Join(fmt.Errorf("serve: %w", err), srv.Close())
	case <-ctx.Done():
	}
	state.markStopping()
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		failure := fmt.Errorf("shut down: %w", err)
		// Shutdown returns its context's error only when the deadline passes,
		// as nothing cancels shutdownCtx, with requests in flight at its last
		// check for them. It checks about every half second near the end, and
		// not again at the deadline, so a request answered in the wait's last
		// half second can still count.
		if errors.Is(err, context.DeadlineExceeded) {
			failure = countAs(kindLostRequests, failure)
		}
		return errors.Join(failure, srv.Close())
	}
	return nil
}

// goServe is how serveUntilDone starts serving outside tests: it runs serve on
// a new goroutine.
func goServe(serve func()) { go serve() }

// recoverPanics answers a request whose handler panics with a 500 and logs the
// panic. Left to net/http, the panic's log line would name the client's
// address, which the service must never record.
func recoverPanics(next http.Handler, logger *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if p := recover(); p != nil {
				logger.Error("handler panicked", "panic", p, "stack", string(debug.Stack()))
				http.Error(w, "internal error", http.StatusInternalServerError)
			}
		}()
		next.ServeHTTP(w, r)
	})
}
