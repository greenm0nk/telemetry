package ingest

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// ingestState is a state the service can be in, as ingest.state reports it.
type ingestState int32

// The states, each one of ingest.state's series; stateCount isn't one, but
// counts them.
const (
	// stateStarting is the state from the command's start until it serves,
	// while its sink opens.
	stateStarting ingestState = iota
	// stateReady is the state while it serves, with no sink write failed in
	// the last degradedFor, nor since the last export.
	stateReady
	// stateDegraded is the state while it serves within degradedFor of a
	// failed sink write, or with one failed since the last export, so the
	// export after a failure reports it however long the interval.
	stateDegraded
	// stateStopping is the state from the start of its shutdown until the
	// last values, which replace it with stateAborted or stateFailed.
	stateStopping
	// stateFailed is the state once serving fails, and in the last values of
	// a run that ends with no signal, however far it got: it returned an
	// error, as when its sink didn't open, it couldn't listen, or serving
	// failed, or a panic on Run's goroutine ended it.
	stateFailed
	// stateAborted is the state in the last values of a run that a signal
	// stopped, its context done by the time it returns, whatever else went
	// wrong: even a shutdown that fails, as when requests outlast the wait for
	// them or the sink fails to close, or a sink's open the signal cut off.
	// After stateFailed, so the codes the dashboard maps the others to stay
	// as they were.
	stateAborted
	stateCount
)

// degradedFor is how long a failed sink write keeps the service degraded.
const degradedFor = 60 * time.Second

// stateKey is ingest.state's one attribute: the state each series is for.
const stateKey attribute.Key = "state"

// String returns the state's name, as ingest.state's state attribute gives it.
func (s ingestState) String() string {
	switch s {
	case stateStarting:
		return "starting"
	case stateReady:
		return "ready"
	case stateDegraded:
		return "degraded"
	case stateStopping:
		return "stopping"
	case stateFailed:
		return "failed"
	case stateAborted:
		return "aborted"
	}
	return fmt.Sprintf("ingestState(%d)", int32(s))
}

// serviceState is the state the service is in, which the ops metrics report
// in ingest.state from their first export.
//
// It's lock-free, by the project's rule that locks aren't the primary form of
// synchronization: each field has one writer. Run's goroutine moves phase on,
// and the writer goroutine counts each failed sink write in failures and
// times it in lastFailure; the export reads them all, in ingest.state's
// callback, which alone stores reported. Two collections never store it at
// once: the ops metrics' provider has one reader, and the SDK runs a reader's
// callbacks one at a time, under its pipeline's lock. The callback tells
// degraded from ready itself, so no timer has to move the service back to
// ready. The service is degraded within degradedFor of lastFailure, and while
// failures is ahead of reported: a latch, which holds a failure until an
// export has collected the state, and is cleared then, whether or not that
// export is delivered. Exports come only every interval, which the config can
// set above degradedFor, so without the latch a failure could age out of the
// window before any export reported it.
type serviceState struct {
	// phase is stateStarting, stateReady, stateStopping, stateFailed or
	// stateAborted, never stateDegraded, which comes from the failures.
	phase atomic.Int32
	// failures counts the failed sink writes.
	failures atomic.Uint64
	// reported is failures as the latest export read it, before it worked out
	// the state it reported, so a failure counted after that read is left for
	// the next export.
	reported atomic.Uint64
	// lastFailure is when a sink write last failed, nil while none has. It's a
	// time.Time, not Unix nanoseconds, so the time since is measured on the
	// monotonic clock, which a change to the system's clock doesn't move.
	lastFailure atomic.Pointer[time.Time]
	now         func() time.Time
}

// newServiceState returns a serviceState that's starting, with failures timed
// by now.
func newServiceState(now func() time.Time) *serviceState {
	// phase's zero value is stateStarting.
	return &serviceState{now: now}
}

// markReady records that the service serves.
func (s *serviceState) markReady() {
	s.phase.Store(int32(stateReady))
}

// markStopping records that the service's shutdown has started.
func (s *serviceState) markStopping() {
	s.phase.Store(int32(stateStopping))
}

// markFailed records that serving has failed, or that the service's run has
// ended with no signal, in an error or a panic.
func (s *serviceState) markFailed() {
	s.phase.Store(int32(stateFailed))
}

// markAborted records that a signal stopped the service's run, which has
// returned.
func (s *serviceState) markAborted() {
	s.phase.Store(int32(stateAborted))
}

// markWriteFailed records that a sink write failed now.
func (s *serviceState) markWriteFailed() {
	s.failures.Add(1)
	failed := s.now()
	s.lastFailure.Store(&failed)
}

// current returns the state the service is in now, given failures, the count
// of failed sink writes as the export reporting it has read it.
func (s *serviceState) current(failures uint64) ingestState {
	phase := ingestState(s.phase.Load())
	if phase != stateReady {
		return phase
	}
	if failed := s.lastFailure.Load(); failed != nil && s.now().Sub(*failed) < degradedFor {
		return stateDegraded
	}
	if failures != s.reported.Load() {
		return stateDegraded
	}
	return stateReady
}

// registerStateMetric creates ingest.state on mp: a gauge modelled on
// OpenMetrics' StateSet, with a series for each state, the state in its
// stateKey attribute, observed from state at each collection. Shutting mp
// down ends its callback.
func registerStateMetric(mp metric.MeterProvider, state *serviceState) error {
	// No unit: Grafana Cloud would add _ratio to the name of a gauge in the
	// unit 1, and a gauge with none keeps the name, as ingest_state.
	_, err := mp.Meter(meterName).Int64ObservableGauge("ingest.state",
		metric.WithDescription("The ingest service's state: 1 for the one it's in, 0 for each other."),
		metric.WithInt64Callback(state.observe))
	if err != nil {
		return fmt.Errorf("create the ingest.state gauge: %w", err)
	}
	return nil
}

// observe is ingest.state's callback: 1 for the state the service is in, and
// 0 for each other, so each state's series exists from the first export. It
// then records the failures it has reported.
func (s *serviceState) observe(_ context.Context, o metric.Int64Observer) error {
	// Read once, and stored as read: a failure counted after this read is left
	// for the next export to report.
	failures := s.failures.Load()
	current := s.current(failures)
	for state := range stateCount {
		var value int64
		if state == current {
			value = 1
		}
		o.Observe(value, metric.WithAttributes(stateKey.String(state.String())))
	}
	s.reported.Store(failures)
	return nil
}
