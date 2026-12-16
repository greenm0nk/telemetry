package ingest

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"math"
	"runtime"
	"runtime/debug"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// cpuModeIs is the cpu.mode attribute for mode, spelled out as the semantic
// conventions name it.
func cpuModeIs(mode string) string {
	return encoded(attribute.String("cpu.mode", mode))
}

// fakeProcess is a processReader that reads memory and times, or fails with
// memoryErr and timesErr.
type fakeProcess struct {
	memory              uint64
	times               cpuTimes
	memoryErr, timesErr error
}

func (f fakeProcess) readMemory(context.Context) (uint64, error) {
	if f.memoryErr != nil {
		return 0, f.memoryErr
	}
	return f.memory, nil
}

func (f fakeProcess) readCPUTime(context.Context) (cpuTimes, error) {
	if f.timesErr != nil {
		return cpuTimes{}, f.timesErr
	}
	return f.times, nil
}

// processRun is what one collection of the process metrics gave: each value
// observed, keyed by the metric's name and its attribute set, encoded, and
// each error given to report.
type processRun struct {
	observed map[string]float64
	reported []error
}

// observedKey keys a value in processRun.observed: name, then its set of
// attributes, encoded.
func observedKey(name, set string) string {
	return name + " " + set
}

// collectProcess registers the process metrics on a provider of its own, read
// from process, and returns what one collection gave, failing the test unless
// the collection succeeds: a failed read mustn't fail it.
func collectProcess(t *testing.T, process processReader) processRun {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	var run processRun
	report := func(err error) { run.reported = append(run.reported, err) }
	if err := registerProcessMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), process, report); err != nil {
		t.Fatalf("registerProcessMetrics: %v", err)
	}
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatalf("collect: %v, want the collection to succeed whatever the process reads", err)
	}
	run.observed = make(map[string]float64)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			for set, v := range valuesByAttributes(t, m) {
				run.observed[observedKey(m.Name, set)] = v
			}
		}
	}
	return run
}

// The keys the process metrics' values have in processRun.observed.
var (
	memoryObserved    = observedKey("process.memory.usage", encoded())
	userCPUObserved   = observedKey("process.cpu.time", cpuModeIs("user"))
	systemCPUObserved = observedKey("process.cpu.time", cpuModeIs("system"))
)

// busyProcessMemory and busyProcessCPUTime are a fake process's readings:
// 300 MiB resident, and 1.5 s of user time and 0.25 s of system time.
var (
	busyProcessMemory  uint64 = 300 << 20
	busyProcessCPUTime        = cpuTimes{user: 1.5, system: 0.25}
)

// The process metrics observe what one read of the process gives:
// process.memory.usage as its resident memory, and process.cpu.time as its
// user and its system time, each with its cpu.mode.
func TestProcessMetricsObserveTheProcesssReading(t *testing.T) {
	run := collectProcess(t, fakeProcess{memory: busyProcessMemory, times: busyProcessCPUTime})
	want := map[string]float64{memoryObserved: 300 << 20, userCPUObserved: 1.5, systemCPUObserved: 0.25}
	if !maps.Equal(run.observed, want) || len(run.reported) != 0 {
		t.Errorf("observed %v and reported %v, want %v and nothing reported", run.observed, run.reported, want)
	}
}

// A read of 0, as gopsutil gives on macOS for a call that failed, observes
// nothing for its metric, and reports nothing: a resident memory of 0, and a
// CPU time of 0 in both modes, which would read as a counter's reset. One
// mode at 0 alone is a reading. A resident memory past what an int64 holds,
// which no process uses and which would observe as negative, observes
// nothing either.
func TestProcessMetricsObserveNothingForAZeroOrImpossibleReading(t *testing.T) {
	for _, r := range []struct {
		desc  string
		stats fakeProcess
		want  map[string]float64
	}{
		{"no memory", fakeProcess{times: busyProcessCPUTime},
			map[string]float64{userCPUObserved: 1.5, systemCPUObserved: 0.25}},
		{"memory past an int64", fakeProcess{memory: math.MaxUint64, times: busyProcessCPUTime},
			map[string]float64{userCPUObserved: 1.5, systemCPUObserved: 0.25}},
		{"no CPU time", fakeProcess{memory: busyProcessMemory}, map[string]float64{memoryObserved: 300 << 20}},
		{"no user time", fakeProcess{memory: busyProcessMemory, times: cpuTimes{system: 0.25}},
			map[string]float64{memoryObserved: 300 << 20, userCPUObserved: 0, systemCPUObserved: 0.25}},
		{"nothing", fakeProcess{}, map[string]float64{}},
	} {
		run := collectProcess(t, r.stats)
		if !maps.Equal(run.observed, r.want) || len(run.reported) != 0 {
			t.Errorf("with %s read, observed %v and reported %v, want %v and nothing reported", r.desc, run.observed, run.reported, r.want)
		}
	}
}

// A read that fails observes nothing for its metric, and the other's value
// still goes out: the collection succeeds, so the export isn't dropped, and
// the failure goes to report, once, marked as a failed read of the process,
// with the read's error as its cause.
func TestProcessMetricsReportAFailedReadAndKeepTheCollection(t *testing.T) {
	errMemory, errTimes := errors.New("fake memory failure"), errors.New("fake times failure")
	for _, r := range []struct {
		desc  string
		stats fakeProcess
		want  map[string]float64
		cause []error
	}{
		{"memory", fakeProcess{memoryErr: errMemory, times: busyProcessCPUTime},
			map[string]float64{userCPUObserved: 1.5, systemCPUObserved: 0.25}, []error{errMemory}},
		{"CPU time", fakeProcess{memory: busyProcessMemory, timesErr: errTimes}, map[string]float64{memoryObserved: 300 << 20}, []error{errTimes}},
		{"both", fakeProcess{memoryErr: errMemory, timesErr: errTimes}, map[string]float64{}, []error{errMemory, errTimes}},
	} {
		run := collectProcess(t, r.stats)
		if !maps.Equal(run.observed, r.want) {
			t.Errorf("with the %s read failing, observed %v, want %v", r.desc, run.observed, r.want)
		}
		if err := reportedCause(run.reported, r.cause); err != nil {
			t.Errorf("with the %s read failing: %v", r.desc, err)
		}
	}
}

// reportedCause returns an error unless reported holds one error, marked
// errProcessRead, whose causes include each of causes.
func reportedCause(reported, causes []error) error {
	if len(reported) != 1 || !errors.Is(reported[0], errProcessRead) {
		return fmt.Errorf("reported %v, want one error marked errProcessRead", reported)
	}
	for _, cause := range causes {
		if !errors.Is(reported[0], cause) {
			return fmt.Errorf("reported %v, which doesn't hold %v", reported[0], cause)
		}
	}
	return nil
}

// ownProcessReader registers the process metrics on a provider of its own,
// read from the test's own process, as the service reads its own, and returns
// the reader that collects them. A failed read fails the test.
func ownProcessReader(t *testing.T) *sdkmetric.ManualReader {
	t.Helper()
	self, err := ownProcess()
	if err != nil {
		t.Fatalf("ownProcess: %v", err)
	}
	reader := sdkmetric.NewManualReader()
	report := func(err error) { t.Errorf("read the process: %v", err) }
	if err := registerProcessMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), self, report); err != nil {
		t.Fatalf("registerProcessMetrics: %v", err)
	}
	return reader
}

// memoryUsage returns process.memory.usage in what reader holds, failing the
// test unless it's there.
func memoryUsage(t *testing.T, reader *sdkmetric.ManualReader) float64 {
	t.Helper()
	values := valuesByAttributes(t, findMetric(t, collect(t, reader), "process.memory.usage"))
	v, ok := values[encoded()]
	if len(values) != 1 || !ok {
		t.Fatalf("process.memory.usage holds %v, want one value with no attributes", values)
	}
	return v
}

// touchedMemory is how much memory TestProcessMemoryUsageRisesWithMemoryTouched
// touches, and smallestPage the smallest page size of the OSes the tests run
// on, so a write every smallestPage bytes touches every page.
const (
	touchedMemory = 200 << 20
	smallestPage  = 4 << 10
)

// Once the test has allocated and touched 200 MiB, process.memory.usage has
// risen by at least three quarters of it: Linux and macOS count each page
// touched in the resident set, and Windows in the working set, so the
// quarter left covers memory the collector or the OS gives back meanwhile on
// a loaded machine.
func TestProcessMemoryUsageRisesWithMemoryTouched(t *testing.T) {
	reader := ownProcessReader(t)
	// So the 200 MiB can't come from free memory the process still holds,
	// which is resident already.
	debug.FreeOSMemory()
	before := memoryUsage(t, reader)
	touched := make([]byte, touchedMemory)
	for page := range touchedMemory / smallestPage {
		touched[page*smallestPage] = 1
	}
	after := memoryUsage(t, reader)
	runtime.KeepAlive(touched)
	rise := after - before
	t.Logf("process.memory.usage rose by %.1f MiB with %d MiB touched", rise/(1<<20), touchedMemory>>20)
	if rise < touchedMemory*3/4 {
		t.Errorf("process.memory.usage rose by %.0f bytes, from %.0f to %.0f, with %d bytes touched, want at least three quarters of them", rise, before, after, touchedMemory)
	}
}

// cpuSeconds returns process.cpu.time in what reader holds, in both modes
// together, 0 if it isn't there.
func cpuSeconds(t *testing.T, reader *sdkmetric.ManualReader) float64 {
	t.Helper()
	total := 0.0
	for _, m := range collect(t, reader) {
		if m.Name != "process.cpu.time" {
			continue
		}
		for _, v := range valuesByAttributes(t, m) {
			total += v
		}
	}
	return total
}

// spinWait bounds spinUntil: far longer than an OS takes to account for some
// CPU time, which it does in steps of 15.625 ms on Windows and of 10 ms on
// Linux at its usual 100 Hz, even with other processes keeping every CPU busy.
const spinWait = time.Minute

// spinUntil keeps a CPU busy until reached reports true, asking it after each
// millisecond or so of work, and fails the test, naming what, if it's still
// false after spinWait.
func spinUntil(t *testing.T, what string, reached func() bool) {
	t.Helper()
	deadline := time.Now().Add(spinWait)
	var sum [sha256.Size]byte
	for !reached() {
		if time.Now().After(deadline) {
			t.Fatalf("%s didn't happen within %v of work", what, spinWait)
		}
		for start := time.Now(); time.Since(start) < time.Millisecond; {
			sum = sha256.Sum256(sum[:])
		}
	}
}

// useSomeCPUTime spins until the OS has charged the test's process more CPU
// time than it had when called, so process.cpu.time reports some, as it sends
// none while both modes read 0, and its next reading is a rise.
func useSomeCPUTime(t *testing.T) {
	t.Helper()
	self, err := ownProcess()
	if err != nil {
		t.Fatalf("ownProcess: %v", err)
	}
	read := func() float64 {
		times, err := self.readCPUTime(t.Context())
		if err != nil {
			t.Fatalf("read the process's CPU time: %v", err)
		}
		return times.user + times.system
	}
	before := read()
	spinUntil(t, "the process's CPU time rising", func() bool { return read() > before })
}

// While the test works, process.cpu.time rises above its first reading, once
// the OS has accounted for the work: spinUntil waits for that, rather than
// working for a fixed time, so a loaded machine only makes it take longer.
func TestProcessCPUTimeRisesWithWork(t *testing.T) {
	reader := ownProcessReader(t)
	before := cpuSeconds(t, reader)
	spinUntil(t, "process.cpu.time rising", func() bool { return cpuSeconds(t, reader) > before })
}
