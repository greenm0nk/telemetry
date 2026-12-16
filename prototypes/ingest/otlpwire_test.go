package ingest

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"testing"
)

// This file reads OTLP export requests as the exporter sends them, in
// protobuf, straight from the wire format: the module requires no protobuf
// package directly, and reading one metric's values isn't worth adding one.

// fieldNumber is a protobuf field's number in its message.
type fieldNumber uint64

// The fields of OTLP's messages that exportedValues reads, numbered as
// opentelemetry-proto numbers them.
const (
	otlpResourceMetrics      fieldNumber = 1  // ExportMetricsServiceRequest.resource_metrics
	otlpScopeMetrics         fieldNumber = 2  // ResourceMetrics.scope_metrics
	otlpMetrics              fieldNumber = 2  // ScopeMetrics.metrics
	otlpMetricName           fieldNumber = 1  // Metric.name
	otlpGauge                fieldNumber = 5  // Metric.gauge
	otlpSum                  fieldNumber = 7  // Metric.sum
	otlpHistogram            fieldNumber = 9  // Metric.histogram
	otlpExponentialHistogram fieldNumber = 10 // Metric.exponential_histogram
	otlpDataPoints           fieldNumber = 1  // the data_points of Gauge, Sum, Histogram and ExponentialHistogram
	otlpAsDouble             fieldNumber = 4  // NumberDataPoint.as_double
	otlpAsInt                fieldNumber = 6  // NumberDataPoint.as_int
	otlpAttributes           fieldNumber = 7  // NumberDataPoint.attributes
	otlpExplicitBounds       fieldNumber = 7  // HistogramDataPoint.explicit_bounds
	otlpKey                  fieldNumber = 1  // KeyValue.key
	otlpValue                fieldNumber = 2  // KeyValue.value
	otlpStringValue          fieldNumber = 1  // AnyValue.string_value
)

// The protobuf wire types readWireField reads: all but the deprecated groups.
const (
	wireVarint  = 0
	wireFixed64 = 1
	wireBytes   = 2
	wireFixed32 = 5
)

// errCutShort is the error for a protobuf message that ends inside a field.
var errCutShort = errors.New("a field cut short")

// wireField is a field of a protobuf message as the wire format holds it: its
// number, and its value, as bits for a varint or a fixed-width number, or as
// bytes for a string, a message or a packed list.
type wireField struct {
	num  fieldNumber
	bits uint64
	data []byte
}

// readWireField reads the field msg starts with, and returns it with the rest
// of msg.
func readWireField(msg []byte) (wireField, []byte, error) {
	key, n := binary.Uvarint(msg)
	if n <= 0 {
		return wireField{}, nil, errCutShort
	}
	f, rest := wireField{num: fieldNumber(key >> 3)}, msg[n:]
	switch key & 7 {
	case wireVarint:
		bits, size := binary.Uvarint(rest)
		if size <= 0 {
			return wireField{}, nil, errCutShort
		}
		f.bits = bits
		return f, rest[size:], nil
	case wireFixed64:
		if len(rest) < 8 {
			return wireField{}, nil, errCutShort
		}
		f.bits = binary.LittleEndian.Uint64(rest)
		return f, rest[8:], nil
	case wireBytes:
		length, size := binary.Uvarint(rest)
		if size <= 0 {
			return wireField{}, nil, errCutShort
		}
		rest = rest[size:]
		if length > uint64(len(rest)) {
			return wireField{}, nil, errCutShort
		}
		f.data = rest[:length]
		return f, rest[length:], nil
	case wireFixed32:
		if len(rest) < 4 {
			return wireField{}, nil, errCutShort
		}
		f.bits = uint64(binary.LittleEndian.Uint32(rest))
		return f, rest[4:], nil
	}
	return wireField{}, nil, fmt.Errorf("field %d has wire type %d, which OTLP doesn't use", f.num, key&7)
}

// wireFields returns the fields of msg, a protobuf message, numbered num,
// failing the test if msg isn't one.
func wireFields(t *testing.T, msg []byte, num fieldNumber) []wireField {
	t.Helper()
	var fields []wireField
	for len(msg) > 0 {
		f, rest, err := readWireField(msg)
		if err != nil {
			t.Fatalf("read an OTLP export: %v", err)
		}
		if f.num == num {
			fields = append(fields, f)
		}
		msg = rest
	}
	return fields
}

// onlyWireField returns the field of msg numbered num, failing the test unless
// msg has exactly one.
func onlyWireField(t *testing.T, msg []byte, num fieldNumber) wireField {
	t.Helper()
	fields := wireFields(t, msg, num)
	if len(fields) != 1 {
		t.Fatalf("an OTLP message has %d fields numbered %d, want 1", len(fields), num)
	}
	return fields[0]
}

// wireMessages returns the messages msg holds along path: those in msg's
// fields numbered path[0], those in their fields numbered path[1], and so on.
func wireMessages(t *testing.T, msg []byte, path ...fieldNumber) [][]byte {
	t.Helper()
	level := [][]byte{msg}
	for _, num := range path {
		var next [][]byte
		for _, m := range level {
			next = append(next, wireData(t, m, num)...)
		}
		level = next
	}
	return level
}

// wireData returns what msg's fields numbered num hold, as bytes.
func wireData(t *testing.T, msg []byte, num fieldNumber) [][]byte {
	t.Helper()
	var data [][]byte
	for _, f := range wireFields(t, msg, num) {
		data = append(data, f.data)
	}
	return data
}

// exportedStates returns what ingest.state reports in body, an OTLP export
// request as the exporter sends it: its value for each state, by the state's
// name, as statesIn returns them. It fails the test unless each of its data
// points has the state attribute alone.
func exportedStates(t *testing.T, body string) map[string]float64 {
	t.Helper()
	return exportedValues(t, body, "ingest.state", otlpGauge, "state")
}

// exportedShutdownErrors returns what ingest.shutdown.errors reports in body,
// as exportedStates reads ingest.state: its count for each kind, by the
// kind's name, as shutdownErrorsIn returns them.
func exportedShutdownErrors(t *testing.T, body string) map[string]float64 {
	t.Helper()
	return exportedValues(t, body, "ingest.shutdown.errors", otlpSum, "kind")
}

// exportedInterval returns what ingest.export.interval reports in body, an
// OTLP export request as the exporter sends it, failing the test unless it has
// one data point, with no attribute.
func exportedInterval(t *testing.T, body string) float64 {
	t.Helper()
	var points [][]byte
	for _, m := range wireMessages(t, []byte(body), otlpResourceMetrics, otlpScopeMetrics, otlpMetrics) {
		if string(onlyWireField(t, m, otlpMetricName).data) == "ingest.export.interval" {
			points = append(points, wireMessages(t, m, otlpGauge, otlpDataPoints)...)
		}
	}
	if len(points) != 1 || len(wireFields(t, points[0], otlpAttributes)) != 0 {
		t.Fatalf("ingest.export.interval exported with %d data points, want one, with no attribute", len(points))
	}
	return math.Float64frombits(onlyWireField(t, points[0], otlpAsDouble).bits)
}

// exportedValues returns the integer values of the metric called name in
// body, an OTLP export request as the exporter sends it, whose data points
// are in its field numbered data, otlpGauge or otlpSum: each point's value, by
// the value of its one attribute, key. It fails the test unless each of the
// metric's data points has key alone.
func exportedValues(t *testing.T, body, name string, data fieldNumber, key string) map[string]float64 {
	t.Helper()
	values := make(map[string]float64)
	for _, m := range wireMessages(t, []byte(body), otlpResourceMetrics, otlpScopeMetrics, otlpMetrics) {
		if string(onlyWireField(t, m, otlpMetricName).data) != name {
			continue
		}
		for _, p := range wireMessages(t, m, data, otlpDataPoints) {
			// as_int is an sfixed64, read here as unsigned: neither metric the
			// tests read is ever negative.
			values[exportedAttribute(t, p, name, key)] = float64(onlyWireField(t, p, otlpAsInt).bits)
		}
	}
	return values
}

// exportedHistogram is what an export says of a histogram: the explicit
// bounds of each of its data points sent as an explicit-bucket histogram, and
// how many it sent as an exponential one.
type exportedHistogram struct {
	explicitBounds    [][]float64
	exponentialPoints int
}

// exportedHistogramOf returns what body, an OTLP export request as the
// exporter sends it, says of the histogram called name.
func exportedHistogramOf(t *testing.T, body, name string) exportedHistogram {
	t.Helper()
	var h exportedHistogram
	for _, m := range wireMessages(t, []byte(body), otlpResourceMetrics, otlpScopeMetrics, otlpMetrics) {
		if string(onlyWireField(t, m, otlpMetricName).data) != name {
			continue
		}
		for _, p := range wireMessages(t, m, otlpHistogram, otlpDataPoints) {
			h.explicitBounds = append(h.explicitBounds, packedDoubles(t, p, otlpExplicitBounds))
		}
		h.exponentialPoints += len(wireMessages(t, m, otlpExponentialHistogram, otlpDataPoints))
	}
	return h
}

// packedDoubles returns the doubles in msg's fields numbered num, a repeated
// double, packed as proto3 sends one: little-endian, 8 bytes each.
func packedDoubles(t *testing.T, msg []byte, num fieldNumber) []float64 {
	t.Helper()
	var values []float64
	for _, data := range wireData(t, msg, num) {
		if len(data)%8 != 0 {
			t.Fatalf("a packed double field holds %d bytes, not a multiple of 8", len(data))
		}
		for i := 0; i < len(data); i += 8 {
			values = append(values, math.Float64frombits(binary.LittleEndian.Uint64(data[i:])))
		}
	}
	return values
}

// exportedAttribute returns the attribute key of p, a data point of the
// metric called name in protobuf, failing the test unless it's p's one
// attribute.
func exportedAttribute(t *testing.T, p []byte, name, key string) string {
	t.Helper()
	attr := onlyWireField(t, p, otlpAttributes).data
	if got := string(onlyWireField(t, attr, otlpKey).data); got != key {
		t.Fatalf("an exported %s data point has the attribute %q, want %s alone", name, got, key)
	}
	value := onlyWireField(t, attr, otlpValue).data
	return string(onlyWireField(t, value, otlpStringValue).data)
}
