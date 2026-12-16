package ingest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/semconv/v1.43.0/dbconv"
)

// The error.type values a failed write of a database sink is recorded with,
// besides dbconv.ErrorTypeOther for every other failure: a fixed set, chosen
// by the error's type, so neither its text, which can quote an event's values
// or name the database's address, nor a kind of error the service doesn't
// know adds a series.
const (
	writeErrorTimeout   dbconv.ErrorTypeAttr = "timeout"
	writeErrorCancelled dbconv.ErrorTypeAttr = "cancelled"
	writeErrorPanic     dbconv.ErrorTypeAttr = "panic"
)

// sinkWriteMetrics records each write of a database sink as one operation,
// as the semantic conventions ask of a batch, in their
// db.client.operation.duration histogram, in seconds, with their bucket
// bounds unless histogramViews makes it exponential, timed by now. Its
// attributes are db.system.name and, for a failed write, error.type. The
// conventions' server.address and network.peer.address are left out: they'd
// name the database's address, which nothing the service records holds.
type sinkWriteMetrics struct {
	duration dbconv.ClientOperationDuration
	now      func() time.Time
}

// newSinkWriteMetrics returns a sinkWriteMetrics whose histogram comes from
// mp, timing writes by now.
func newSinkWriteMetrics(mp metric.MeterProvider, now func() time.Time) (sinkWriteMetrics, error) {
	// The bounds the conventions give the histogram; dbconv leaves them to the
	// caller.
	d, err := dbconv.NewClientOperationDuration(mp.Meter(meterName),
		metric.WithExplicitBucketBoundaries(0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10))
	if err != nil {
		return sinkWriteMetrics{}, fmt.Errorf("create the %s histogram: %w", d.Name(), err)
	}
	return sinkWriteMetrics{duration: d, now: now}, nil
}

// timedSink is a database sink as the writer writes through it: each write is
// recorded in writes, for the database system names.
type timedSink struct {
	sink   Sink
	system dbconv.SystemNameAttr
	writes sinkWriteMetrics
}

// Write writes records through s.sink, then records how long that took and,
// if it failed, the failure's error.type.
func (s timedSink) Write(ctx context.Context, records []Record) error {
	start := s.writes.now()
	err := s.sink.Write(ctx, records)
	var attrs []attribute.KeyValue
	if err != nil {
		attrs = append(attrs, s.writes.duration.AttrErrorType(writeErrorType(err)))
	}
	s.writes.duration.Record(ctx, s.writes.now().Sub(start).Seconds(), s.system, attrs...)
	return err
}

// writeErrorType returns the error.type a write that failed with err is
// recorded with: one of the fixed set, by err's type alone, never its text.
func writeErrorType(err error) (errorType dbconv.ErrorTypeAttr) {
	// err is the sink's own, and errors.Is and errors.AsType call its Unwrap,
	// Is, As and Timeout methods here, outside recoveringSink, on the writer
	// goroutine. One that panics, as a nil pointer's Unwrap reading a field
	// does, would end the service rather than fail one write, so the write is
	// recorded as _OTHER instead; the writer still logs err.
	defer func() {
		if recover() != nil {
			errorType = dbconv.ErrorTypeOther
		}
	}()
	netErr, isNet := errors.AsType[net.Error](err)
	switch {
	case errors.Is(err, errSinkPanicked):
		return writeErrorPanic
	case errors.Is(err, context.Canceled):
		return writeErrorCancelled
	case errors.Is(err, context.DeadlineExceeded), isNet && netErr.Timeout():
		return writeErrorTimeout
	}
	return dbconv.ErrorTypeOther
}
