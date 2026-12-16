package ingest

import (
	"context"
	"errors"
	"fmt"
	"math"

	"go.opentelemetry.io/otel/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/semconv/v1.43.0/processconv"
)

// errProcessRead marks a failed read of the service's own process, so the
// error handler's log line names it, as failureReason does.
var errProcessRead = errors.New("read the process's memory or CPU time")

// processReader is what the process metrics read: ownProcess's reader of the
// service's own process, for the OS the service is built for, or a test's
// fake.
type processReader interface {
	// readMemory returns the physical memory the process uses, in bytes.
	readMemory(ctx context.Context) (uint64, error)
	// readCPUTime returns the CPU seconds the process has used.
	readCPUTime(ctx context.Context) (cpuTimes, error)
}

// cpuTimes are the CPU seconds a process has used, in user and in system mode.
type cpuTimes struct {
	user, system float64
}

// processMetrics are the ops metrics read from the service's own process, as
// the semantic conventions name them: process.memory.usage, the physical
// memory it uses, and process.cpu.time, the CPU seconds it has used in user
// and in system mode. One callback observes both at each collection, from one
// read of each.
type processMetrics struct {
	process processReader
	// report takes each failed read; the service gives it otel.Handle.
	report  func(error)
	memory  metric.Int64ObservableUpDownCounter
	cpuTime metric.Float64ObservableCounter
}

// registerProcessMetrics creates the process metrics on mp, read from
// process, with each failed read given to report, and registers the callback
// that observes them. Shutting mp down ends the callback.
func registerProcessMetrics(mp metric.MeterProvider, process processReader, report func(error)) error {
	meter := mp.Meter(meterName)
	memory, errMemory := processconv.NewMemoryUsageObservable(meter)
	cpuTime, errCPUTime := processconv.NewCPUTime(meter)
	if err := errors.Join(errMemory, errCPUTime); err != nil {
		return fmt.Errorf("create the process metrics: %w", err)
	}
	m := processMetrics{process: process, report: report, memory: memory.Inst(), cpuTime: cpuTime.Inst()}
	if _, err := meter.RegisterCallback(m.observe, m.memory, m.cpuTime); err != nil {
		return fmt.Errorf("register the process metrics' callback: %w", err)
	}
	return nil
}

// observe is the process metrics' callback. A read that fails, or reads 0,
// observes nothing for its metric: macOS's reader, gopsutil, reads 0 when its
// call fails, and a 0 CPU time would also read as a counter's reset. A failure
// goes to report rather than back to the SDK, which drops the whole
// collection's export for a callback's error, the last values' included.
func (m processMetrics) observe(ctx context.Context, o metric.Observer) error {
	if err := errors.Join(m.observeMemory(ctx, o), m.observeCPUTime(ctx, o)); err != nil {
		m.report(fmt.Errorf("%w: %w", errProcessRead, err))
	}
	return nil
}

// observeMemory observes process.memory.usage as the process's resident
// memory: its resident set on Linux and macOS, its working set on Windows.
func (m processMetrics) observeMemory(ctx context.Context, o metric.Observer) error {
	resident, err := m.process.readMemory(ctx)
	if err != nil {
		return fmt.Errorf("memory: %w", err)
	}
	// No process uses none, and none uses more than an int64 holds.
	if resident == 0 || resident > math.MaxInt64 {
		return nil
	}
	o.ObserveInt64(m.memory, int64(resident))
	return nil
}

// observeCPUTime observes process.cpu.time in user and in system mode, unless
// both read 0.
func (m processMetrics) observeCPUTime(ctx context.Context, o metric.Observer) error {
	times, err := m.process.readCPUTime(ctx)
	if err != nil {
		return fmt.Errorf("CPU time: %w", err)
	}
	if times.user+times.system == 0 {
		return nil
	}
	o.ObserveFloat64(m.cpuTime, times.user, metric.WithAttributes(semconv.CPUModeUser))
	o.ObserveFloat64(m.cpuTime, times.system, metric.WithAttributes(semconv.CPUModeSystem))
	return nil
}
