package ingest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"os"
	"slices"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/semconv/v1.43.0/dbconv"
)

// refusal is a database's refusal as a driver might word it, quoting an
// event's id and naming the database's address, neither of which a metric
// may hold.
const refusal = `duplicate key value violates unique constraint "events_pkey": ` +
	`Key (id)=(0190b6a4-5e00-7000-8000-000000000001) at 127.0.0.1:5432`

// databaseNamed is a test's sink that names its database as system, as a
// database sink does.
type databaseNamed struct {
	Sink
	system dbconv.SystemNameAttr
}

func (s databaseNamed) DBSystemName() dbconv.SystemNameAttr {
	return s.system
}

// postgresNamed returns sink, naming its database as the Postgres sink does.
func postgresNamed(sink Sink) databaseNamed {
	return databaseNamed{Sink: sink, system: dbconv.SystemNamePostgreSQL}
}

// onPostgres is the db.system.name attribute of a write to Postgres, spelled
// out as the semantic conventions name it.
func onPostgres() attribute.KeyValue {
	return attribute.String("db.system.name", "postgresql")
}

// errorTypeIs is the error.type attribute for errorType.
func errorTypeIs(errorType string) attribute.KeyValue {
	return attribute.String("error.type", errorType)
}

// writeThrough writes a batch of one record through what a writer on sink
// writes through, with writes recording a database sink's writes, and returns
// the write's error.
func writeThrough(t *testing.T, sink Sink, writes sinkWriteMetrics) error {
	t.Helper()
	return newWriter(sink, discardLogger(), writes, newServiceState(time.Now)).sink.Write(t.Context(), []Record{testRecord(1, testNow())})
}

// writeBounds returns the nine bucket bounds the semantic conventions give
// db.client.operation.duration.
func writeBounds() []float64 {
	return []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10}
}

// collectWriteDurations returns the data points of
// db.client.operation.duration in what reader holds, failing the test unless
// it's as the semantic conventions define it, a histogram in seconds, and in
// format, as collectSeconds checks it, with writeBounds when explicit.
func collectWriteDurations(t *testing.T, reader *sdkmetric.ManualReader, format histogramFormat) []durationPoint {
	t.Helper()
	return collectSeconds(t, reader, "db.client.operation.duration", format, writeBounds())
}

// slowSink is a sink whose every write takes takes by the test's clock, which
// it moves on by that much, then fails with err, or succeeds while it's nil.
type slowSink struct {
	clock *time.Time
	takes time.Duration
	err   error
}

func (s slowSink) Write(context.Context, []Record) error {
	*s.clock = s.clock.Add(s.takes)
	return s.err
}

// A database sink's write is recorded once, in either histogram format, in
// seconds, in the bucket of db.client.operation.duration that holds its
// duration, with the database's db.system.name and no error.type: a write
// that takes 12 ms is counted in a bucket that holds 0.012, with explicit
// buckets the semantic conventions' bucket from 10 ms to 50 ms.
func TestWriterRecordsADatabaseSinksWriteInSeconds(t *testing.T) {
	forEachHistogramsSetting(t, func(t *testing.T, s histogramsSetting) {
		clock := testNow()
		reader := sdkmetric.NewManualReader()
		// The write moves clock on, on this goroutine, between the writer's
		// two readings of it.
		instruments := newTestOpsInstrumentsAs(t, reader, func() time.Time { return clock }, s.format)
		sink := postgresNamed(slowSink{clock: &clock, takes: 12 * time.Millisecond})
		if err := writeThrough(t, sink, instruments.writes); err != nil {
			t.Fatalf("write: %v", err)
		}

		points := collectWriteDurations(t, reader, s.format)
		if len(points) != 1 {
			t.Fatalf("collected %d data points, want 1", len(points))
		}
		p := points[0]
		if got, want := p.attrs.Encoded(attribute.DefaultEncoder()), encoded(onPostgres()); got != want {
			t.Errorf("write recorded with attributes %s, want %s", got, want)
		}
		if p.count != 1 || p.sum != 0.012 {
			t.Errorf("recorded %d writes, summing to %v s; want 1 write of 0.012 s", p.count, p.sum)
		}
		requireWriteBucket(t, onlyFilledBucket(t, p), s.format)
	})
}

// requireWriteBucket fails the test unless b, the bucket a write of 12 ms is
// counted in, holds 0.012, and, in explicit buckets, is the semantic
// conventions' bucket from 0.01 to 0.05.
func requireWriteBucket(t *testing.T, b bucket, format histogramFormat) {
	t.Helper()
	if b.lower >= 0.012 || b.upper < 0.012 {
		t.Errorf("a write of 0.012 s counted in the bucket from %v to %v, want one that holds it", b.lower, b.upper)
	}
	if format == explicitHistograms && (b.lower != 0.01 || b.upper != 0.05) {
		t.Errorf("a write of 0.012 s counted in the explicit bucket from %v to %v, want the one from 0.01 to 0.05", b.lower, b.upper)
	}
}

// writeFailure is a database sink whose write fails one way, and the
// error.type the write is recorded with.
type writeFailure struct {
	sink      Sink
	errorType string
}

// everyWriteFailure returns a sink, named as the Postgres sink is, for each
// way of failing that error.type tells apart, and errors of other kinds,
// recorded as _OTHER. Each error's text, and the panic's value, are ones no
// metric may hold.
func everyWriteFailure() []writeFailure {
	return []writeFailure{
		{postgresNamed(&memorySink{failWith: fmt.Errorf("insert events: %w", context.DeadlineExceeded)}), "timeout"},
		{postgresNamed(&memorySink{failWith: &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}}), "timeout"},
		// The ClickHouse sink's error for a timeout on one of its driver's own
		// deadlines: a net.Error that timed out, but not a *net.OpError.
		{postgresNamed(&memorySink{failWith: fmt.Errorf("insert into ClickHouse: network read timed out: %w", os.ErrDeadlineExceeded)}), "timeout"},
		{postgresNamed(&memorySink{failWith: fmt.Errorf("insert events: %w", context.Canceled)}), "cancelled"},
		{postgresNamed(&panickingSink{panics: 1}), "panic"},
		{postgresNamed(&memorySink{failWith: errors.New(refusal)}), "_OTHER"},
		{postgresNamed(&memorySink{failWith: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}}), "_OTHER"},
	}
}

// A database sink's failed write is recorded with an error.type from a fixed
// set, by the error's type: timeout, cancelled, panic, or _OTHER for any
// other. Neither the error's text nor the panic's value reaches an attribute.
func TestWriterRecordsAFailedWritesErrorTypeFromAFixedSet(t *testing.T) {
	for _, f := range everyWriteFailure() {
		reader := sdkmetric.NewManualReader()
		err := writeThrough(t, f.sink, newTestOpsInstruments(t, reader, time.Now).writes)
		if err == nil {
			t.Fatalf("write through %+v = nil, want its failure", f.sink)
		}
		want := map[string]uint64{encoded(onPostgres(), errorTypeIs(f.errorType)): 1}
		if got := countsByAttributes(collectWriteDurations(t, reader, exponentialHistograms)); !maps.Equal(got, want) {
			t.Errorf("write failing with %q recorded as %v, want %v", err, got, want)
		}
		requireNoClientData(t, collect(t, reader), err.Error(), "sink bug")
	}
}

// fieldError is an error whose Unwrap reads its field, so a nil *fieldError,
// which a faulty sink can return as a non-nil error, panics when it's
// unwrapped.
type fieldError struct {
	cause error
}

func (*fieldError) Error() string   { return "sink failed" }
func (e *fieldError) Unwrap() error { return e.cause }

// A database sink's write that fails with an error that panics when it's
// inspected still fails its batch, and is recorded once as _OTHER: the panic
// ends neither the writer nor the service, as recoveringSink promises.
func TestWriterRecordsAnErrorThatPanicsWhenInspectedAsOther(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	// A nil *fieldError in failWith is a non-nil error, so the sink fails with it.
	sink := postgresNamed(&memorySink{failWith: (*fieldError)(nil)})
	err := writeThrough(t, sink, newTestOpsInstruments(t, reader, time.Now).writes)
	if err == nil {
		t.Fatal("write through a sink failing with a nil *fieldError = nil, want its failure")
	}
	want := map[string]uint64{encoded(onPostgres(), errorTypeIs("_OTHER")): 1}
	if got := countsByAttributes(collectWriteDurations(t, reader, exponentialHistograms)); !maps.Equal(got, want) {
		t.Errorf("write failing with a nil *fieldError recorded as %v, want %v", got, want)
	}
}

// A database sink's write is recorded with the db.system.name the sink names,
// not a fixed one: a ClickHouse sink's as clickhouse.
func TestWriterRecordsTheSinksOwnDatabaseSystem(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	sink := databaseNamed{Sink: &memorySink{}, system: dbconv.SystemNameClickHouse}
	if err := writeThrough(t, sink, newTestOpsInstruments(t, reader, time.Now).writes); err != nil {
		t.Fatalf("write: %v", err)
	}
	// Spelled out as the semantic conventions name it.
	want := map[string]uint64{encoded(attribute.String("db.system.name", "clickhouse")): 1}
	if got := countsByAttributes(collectWriteDurations(t, reader, exponentialHistograms)); !maps.Equal(got, want) {
		t.Errorf("write to ClickHouse recorded as %v, want %v", got, want)
	}
}

// The hour files aren't a database, so their writes aren't recorded:
// db.client.operation.duration has no series.
func TestWriterDoesntRecordHourFileWrites(t *testing.T) {
	sink := openHourFiles(t, t.TempDir())
	defer closeHourFiles(t, sink)
	reader := sdkmetric.NewManualReader()
	if err := writeThrough(t, sink, newTestOpsInstruments(t, reader, time.Now).writes); err != nil {
		t.Fatalf("write: %v", err)
	}
	if slices.ContainsFunc(collect(t, reader), func(m metricdata.Metrics) bool { return m.Name == "db.client.operation.duration" }) {
		t.Error("db.client.operation.duration has series after an hour-file write, want none")
	}
}

// With export off, the Postgres and ClickHouse commands' default, a database
// sink's write goes through the instruments that record nothing, timed
// outside the recovery, and its batch is still stored.
func TestWriterStoresADatabaseSinksBatchWithExportOff(t *testing.T) {
	sink := &memorySink{}
	if err := writeThrough(t, postgresNamed(sink), unmeasured().writes); err != nil {
		t.Fatalf("write with export off: %v", err)
	}
	if len(sink.records) != 1 {
		t.Errorf("sink holds %d records, want the batch's 1", len(sink.records))
	}
}

// A database sink's write that panics is recorded as failed, with error.type
// panic, and the service goes on serving: the client's retry is stored, and
// recorded as a write that succeeded.
func TestServeRecordsADatabaseSinksPanicAsAFailedWrite(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	instruments := newTestOpsInstruments(t, reader, time.Now)
	ln := listenLocal(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sink := &panickingSink{panics: 1}
	served := make(chan serveOutcome, 1)
	go func() {
		totals, err := serve(ctx, ln, postgresNamed(sink), discardLogger(), serveOptions{shutdownWait: waitTimeout, instruments: instruments})
		served <- serveOutcome{totals, err}
	}()

	local := ln.Addr().String()
	batch := testBatch(testEvent("task_completed", 1))
	for _, want := range []int{http.StatusInternalServerError, http.StatusOK} {
		if got := sendBatch(t, http.MethodPost, "http://"+local+eventsRoute, local, batch); got != want {
			t.Errorf("POST with the sink panicking once: status %d, want %d", got, want)
		}
	}
	cancel()
	if out := within(t, served, "serve to return"); out.err != nil {
		t.Fatalf("serve: %v", out.err)
	}

	// serve has returned, so the writer has, and both writes are recorded.
	want := map[string]uint64{encoded(onPostgres(), errorTypeIs("panic")): 1, encoded(onPostgres()): 1}
	if got := countsByAttributes(collectWriteDurations(t, reader, exponentialHistograms)); !maps.Equal(got, want) {
		t.Errorf("writes counted by attributes:\n got %v\nwant %v", got, want)
	}
	if len(sink.records) != 1 {
		t.Errorf("sink holds %d records, want the retried batch's 1", len(sink.records))
	}
}

// writeEveryOutcome writes a batch through a sink named as the Postgres sink
// is, as a writer recording writes in writes does, for every set of attribute
// values a write can be recorded with: one that's stored, and one for each of
// everyWriteFailure's ways of failing. Only one database system is recorded:
// each ingest command has one sink.
func writeEveryOutcome(t *testing.T, writes sinkWriteMetrics) {
	t.Helper()
	sinks := []Sink{postgresNamed(&memorySink{})}
	for _, f := range everyWriteFailure() {
		sinks = append(sinks, f.sink)
	}
	for _, sink := range sinks {
		// Only what's recorded counts here; the failures are meant.
		_ = writeThrough(t, sink, writes)
	}
}
