package ingest

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

type serveOutcome struct {
	totals Totals
	err    error
}

// serveInBackground runs Serve in a new goroutine and sends its outcome on
// the channel it returns.
func serveInBackground(ctx context.Context, ln net.Listener, sink Sink) <-chan serveOutcome {
	served := make(chan serveOutcome, 1)
	go func() {
		totals, err := Serve(ctx, ln, sink, discardLogger())
		served <- serveOutcome{totals, err}
	}()
	return served
}

func listenLocal(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	return ln
}

// postStatus posts body to url as a gzip batch and returns the answer's
// status, or 0 if no answer came. It may run outside the test's goroutine.
func postStatus(t *testing.T, url string, body []byte) int {
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		t.Errorf("build request: %v", err)
		return 0
	}
	req.Header.Set("Content-Encoding", "gzip")
	return answerStatus(t, &http.Client{Timeout: waitTimeout}, req)
}

// waitUntilClosed waits until nothing accepts connections on addr, so a
// server's shutdown has begun.
func waitUntilClosed(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err != nil {
			return
		}
		if err := conn.Close(); err != nil {
			t.Errorf("close probe connection: %v", err)
		}
	}
	t.Fatalf("%s still accepts connections", addr)
}

// A batch the writer is storing when shutdown begins is still stored and
// answered, and counted in Serve's totals.
func TestServeAnswersABatchInFlightAtShutdown(t *testing.T) {
	sink := newBlockingSink()
	ln := listenLocal(t)
	addr := ln.Addr().String()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	served := serveInBackground(ctx, ln, sink)

	body := gzipped(t, jsonOf(t, testBatch(testEvent("task_completed", 1))))
	status := make(chan int, 1)
	go func() { status <- postStatus(t, "http://"+addr+"/v1/events", body) }()
	within(t, sink.entered, "the write")
	cancel()
	waitUntilClosed(t, addr)
	release(t, sink)

	if got := within(t, status, "the answer"); got != http.StatusOK {
		t.Errorf("POST in flight at shutdown: status %d, want 200", got)
	}
	out := within(t, served, "Serve to return")
	if out.err != nil {
		t.Errorf("Serve: %v", out.err)
	}
	if want := (Totals{Batches: 1, Accepted: 1}); out.totals != want {
		t.Errorf("Serve totals = %+v, want %+v", out.totals, want)
	}
}

func TestServeReturnsWhenTheListenerIsClosed(t *testing.T) {
	ln := listenLocal(t)
	if err := ln.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	out := within(t, serveInBackground(t.Context(), ln, &memorySink{}), "Serve to return")
	if !errors.Is(out.err, net.ErrClosed) {
		t.Errorf("Serve on a closed listener = %v, want an error wrapping net.ErrClosed", out.err)
	}
	if out.totals != (Totals{}) {
		t.Errorf("Serve totals = %+v, want none", out.totals)
	}
}

// holdRequest sends a request to url with a client that never gives up, and
// returns the error it ends with, or nil if it was answered.
func holdRequest(ctx context.Context, url string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, http.NoBody)
	if err != nil {
		return err
	}
	resp, err := (&http.Client{}).Do(req)
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

// When requests outlast the shutdown timeout, serveUntilDone says so, in an
// error marked as lost_requests, and closes the server, which drops their
// connections at once. It leaves the service reporting stopping: only Run's
// stop, given the run's context and error, reports aborted, in the last
// values, and counts the lost requests.
func TestServeUntilDoneClosesTheServerAfterTheShutdownTimeout(t *testing.T) {
	entered, hold := make(chan struct{}), make(chan struct{})
	defer close(hold)
	srv := &http.Server{
		Handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			close(entered)
			<-hold
		}),
		ReadHeaderTimeout: waitTimeout,
	}
	reader := sdkmetric.NewManualReader()
	state := newTestOpsInstruments(t, reader, time.Now).state
	ln := listenLocal(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	errc := make(chan error, 1)
	go func() { errc <- serveUntilDone(ctx, srv, ln, 50*time.Millisecond, state, goServe) }()
	ended := make(chan error, 1)
	go func() { ended <- holdRequest(t.Context(), "http://"+ln.Addr().String()+"/") }()
	within(t, entered, "the request")
	cancel()

	err := within(t, errc, "serveUntilDone")
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "shut down") {
		t.Errorf("serveUntilDone = %v, want the shutdown's deadline exceeded", err)
	}
	if got := shutdownErrorKinds(ctx.Err() != nil, err); got != (errorKinds{kindLostRequests: true}) {
		t.Errorf("serveUntilDone's error holds the kinds %v, want lost_requests alone", got)
	}
	requireState(t, reader, stateStopping)
	// The client never gives up and the handler never answers, so only the
	// server dropping the connection ends the request this soon.
	select {
	case err := <-ended:
		if netErr, ok := errors.AsType[net.Error](err); err == nil || (ok && netErr.Timeout()) {
			t.Errorf("request held past the shutdown timeout ended with %v, want the connection dropped", err)
		}
	case <-time.After(2 * time.Second):
		t.Error("request still open 2 s after the shutdown timeout: the server wasn't closed")
	}
}

// When serving fails, here because the listening socket is closed under the
// server, serveUntilDone returns the failure, closes the server, and leaves
// the service reporting failed. Serve returning doesn't end the connections
// it already accepted, so without the close they'd stay open on a service that
// has stopped.
func TestServeUntilDoneClosesTheServerWhenServingFails(t *testing.T) {
	entered, hold := make(chan struct{}), make(chan struct{})
	defer close(hold)
	srv := &http.Server{
		Handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			close(entered)
			<-hold
		}),
		ReadHeaderTimeout: waitTimeout,
	}
	reader := sdkmetric.NewManualReader()
	state := newTestOpsInstruments(t, reader, time.Now).state
	ln := listenLocal(t)
	errc := make(chan error, 1)
	go func() { errc <- serveUntilDone(t.Context(), srv, ln, waitTimeout, state, goServe) }()
	ended := make(chan error, 1)
	go func() { ended <- holdRequest(t.Context(), "http://"+ln.Addr().String()+"/") }()
	within(t, entered, "the request")
	if err := ln.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}

	err := within(t, errc, "serveUntilDone")
	if !errors.Is(err, net.ErrClosed) || !strings.Contains(err.Error(), "serve") {
		t.Errorf("serveUntilDone = %v, want the serve failure", err)
	}
	// From serveUntilDone itself, not only once Run's stop marks it.
	requireState(t, reader, stateFailed)
	// The client never gives up and the handler never answers, so only the
	// server dropping the connection ends the request this soon.
	select {
	case err := <-ended:
		if netErr, ok := errors.AsType[net.Error](err); err == nil || (ok && netErr.Timeout()) {
			t.Errorf("request held when serving failed ended with %v, want the connection dropped", err)
		}
	case <-time.After(2 * time.Second):
		t.Error("request still open 2 s after serving failed: the server wasn't closed")
	}
}

// outlastTheShutdown serves, recording in instruments, through a sink whose
// writes hold until their context ends, with 50 ms to wait for requests at
// shutdown, sends one batch, and shuts the service down while the batch's
// write holds. It returns serve's outcome, and the batch's status, or 0 if
// no answer came.
func outlastTheShutdown(t *testing.T, instruments opsInstruments) (serveOutcome, int) {
	t.Helper()
	sink := newBlockingSink()
	ln := listenLocal(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	served := make(chan serveOutcome, 1)
	go func() {
		totals, err := serve(ctx, ln, sink, discardLogger(), serveOptions{shutdownWait: 50 * time.Millisecond, instruments: instruments})
		served <- serveOutcome{totals, err}
	}()
	body := gzipped(t, jsonOf(t, testBatch(testEvent("task_completed", 1))))
	status := make(chan int, 1)
	go func() { status <- postStatus(t, "http://"+ln.Addr().String()+"/v1/events", body) }()
	within(t, sink.entered, "the write")
	cancel()

	out := within(t, served, "serve to return")
	return out, within(t, status, "the request to end")
}

// A sink write that outlasts the shutdown timeout is cut off by the writer's
// context, so Serve still returns, saying the shutdown ran out of time.
func TestServeReturnsWhenASinkWriteOutlastsTheShutdown(t *testing.T) {
	out, status := outlastTheShutdown(t, unmeasured())
	if !errors.Is(out.err, context.DeadlineExceeded) || !strings.Contains(out.err.Error(), "shut down") {
		t.Errorf("serve = %v, want the shutdown's deadline exceeded", out.err)
	}
	if out.totals != (Totals{}) {
		t.Errorf("serve totals = %+v, want none: the write was cut off", out.totals)
	}
	if status == http.StatusOK {
		t.Errorf("POST cut off at shutdown: status %d, want no success", status)
	}
}
