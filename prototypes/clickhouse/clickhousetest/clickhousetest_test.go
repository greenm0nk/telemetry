package clickhousetest

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
	"github.com/greenm0nk/telemetry/prototypes/ingest"
)

// oneRow is a driver.Rows whose row holds values, in order. ScanStoredRow
// calls only Scan.
type oneRow struct {
	driver.Rows
	values []any
}

// Scan sets each of dest to its value, which must be of dest's type.
func (r oneRow) Scan(dest ...any) error {
	if len(dest) != len(r.values) {
		return fmt.Errorf("scan into %d values, want %d", len(dest), len(r.values))
	}
	for i, d := range dest {
		reflect.ValueOf(d).Elem().Set(reflect.ValueOf(r.values[i]))
	}
	return nil
}

// ScanStoredRow reads a row of StoredColumns, its times as ClickHouse gives
// them, microseconds since 1970, as WantStored formats the record, each
// column in its place and each time cut, not rounded, to its microsecond: at
// the zero time, 0001-01-01, at the last microsecond of 9999, one before
// 1970, and one in a zone other than UTC.
func TestScanStoredRowReadsWhatWantStoredWrites(t *testing.T) {
	sentAt := time.Date(2026, 11, 2, 1, 2, 3, 456_789_123, time.FixedZone("UTC+2", 2*60*60))
	ingestedAt := time.Date(2026, 11, 14, 5, 6, 7, 999, time.UTC)
	for _, eventTime := range []time.Time{
		{},
		time.Date(1969, 12, 31, 23, 59, 59, 999_999_999, time.UTC),
		time.Date(9999, 12, 31, 23, 59, 59, 999_999_999, time.UTC),
		time.Date(2026, 11, 1, 19, 30, 0, 999_999_999, time.FixedZone("UTC-5", -5*60*60)),
	} {
		r := ingest.Record{
			Header: envelope.Header{
				EnvelopeVersion: 1, App: "app", AppVersion: "version", Build: "build", Env: "env", Platform: "platform",
				OSMajor: 2, DeviceTier: "tier", NetworkType: "network", Region: "region", Tenant: "tenant",
				Subject: envelope.Subject{Mode: "mode", ID: "subject"}, Consent: envelope.Consent{PolicyVersion: 3, Categories: []string{"essential"}},
				SentAt: sentAt, SDKVersion: "sdk",
			},
			Event:      envelope.Event{ID: "id", Name: "name", SchemaVersion: 4, EventTime: eventTime, Category: "category", SampleRate: 0.5, Props: []byte(`{"k":1}`)},
			IngestedAt: ingestedAt,
		}
		row := oneRow{values: []any{
			int64(1), "app", "version", "build", "env", "platform", int64(2), "tier", "network", "region", "tenant", "mode", "subject",
			int64(3), []string{"essential"}, sentAt.UnixMicro(), "sdk", "id", "name", int64(4),
			eventTime.UnixMicro(), "category", 0.5, `{"k":1}`, ingestedAt.UnixMicro(),
		}}
		got, err := ScanStoredRow(row)
		if err != nil {
			t.Fatalf("ScanStoredRow: %v", err)
		}
		if want := WantStored(r); got != want {
			t.Errorf("event time %v: ScanStoredRow reads\n%s\nwant WantStored's\n%s", eventTime, got, want)
		}
	}
}
