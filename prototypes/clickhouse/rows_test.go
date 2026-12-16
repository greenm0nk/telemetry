package clickhouse

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
	"github.com/greenm0nk/telemetry/prototypes/ingest"
)

// valuesByColumn returns rowValues(record) keyed by the insert's columns,
// failing the test unless there's one value for each column.
func valuesByColumn(t *testing.T, record ingest.Record) map[string]any {
	t.Helper()
	columns, values := insertColumns(t), rowValues(record)
	if len(values) != len(columns) {
		t.Fatalf("rowValues returned %d values for the insert's %d columns", len(values), len(columns))
	}
	byColumn := make(map[string]any, len(columns))
	for i, column := range columns {
		byColumn[column] = values[i]
	}
	return byColumn
}

// Every field of a record reaches its column, in the insert's order, the
// optional ones included, with integers as Int64 and times as instants in
// UTC.
func TestRowValuesFollowTheInsertColumns(t *testing.T) {
	plusTwo := time.FixedZone("UTC+2", 2*60*60)
	record := testRecord(1)
	record.Region = "GB"
	record.Subject = envelope.Subject{Mode: "install", ID: "subject-1"}
	record.Consent = envelope.Consent{PolicyVersion: 3, Categories: []string{"essential", "diagnostics"}}
	record.SentAt = time.Date(2026, 11, 2, 2, 0, 0, 0, plusTwo)
	record.Name = "crash_reported"
	record.SchemaVersion = 2
	record.EventTime = time.Date(2026, 11, 1, 23, 30, 0, 500_000_000, plusTwo)
	record.Category = "diagnostics"
	record.SampleRate = 0.1
	record.Props = json.RawMessage(`{"kind":"hang","source":"watchdog"}`)
	record.IngestedAt = time.Date(2026, 11, 14, 5, 6, 7, 123_456_789, time.UTC)

	want := map[string]any{
		"envelope_version":       int64(1),
		"app":                    "demo",
		"app_version":            "1.3.0",
		"build":                  "130",
		"env":                    "prod",
		"platform":               "android",
		"os_major":               int64(15),
		"device_tier":            "mid",
		"network_type":           "wifi",
		"region":                 "GB",
		"tenant":                 "0",
		"subject_mode":           "install",
		"subject_id":             "subject-1",
		"consent_policy_version": int64(3),
		"consent_categories":     []string{"essential", "diagnostics"},
		"sent_at":                time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC),
		"sdk_version":            "0.1.0",
		"id":                     record.ID,
		"name":                   "crash_reported",
		"schema_version":         int64(2),
		"event_time":             time.Date(2026, 11, 1, 21, 30, 0, 500_000_000, time.UTC),
		"category":               "diagnostics",
		"sample_rate":            0.1,
		"props":                  `{"kind":"hang","source":"watchdog"}`,
		"ingested_at":            record.IngestedAt,
	}
	got := valuesByColumn(t, record)
	for column, w := range want {
		if !equalValue(got[column], w) {
			t.Errorf("%s = %#v, want %#v", column, got[column], w)
		}
	}
	for _, column := range []string{"sent_at", "event_time", "ingested_at"} {
		if at, ok := got[column].(time.Time); !ok || at.Location() != time.UTC {
			t.Errorf("%s = %#v, want a time in UTC", column, got[column])
		}
	}
}

// A record without optional fields stores empty values: an empty array for
// no consent categories, since a column can't hold null, and empty strings.
func TestRowValuesStoreAbsentFieldsAsEmpty(t *testing.T) {
	record := testRecord(1)
	record.Consent.Categories = nil
	got := valuesByColumn(t, record)
	if categories, ok := got["consent_categories"].([]string); !ok || categories == nil || len(categories) != 0 {
		t.Errorf("consent_categories = %#v, want an empty, non-nil slice", got["consent_categories"])
	}
	for _, column := range []string{"region", "subject_id", "props"} {
		if got[column] != "" {
			t.Errorf("%s = %#v, want empty", column, got[column])
		}
	}
}

// keyRecord returns a record whose key is tenant, app and id.
func keyRecord(tenant, app, id string) ingest.Record {
	r := testRecord(1)
	r.Tenant, r.App, r.ID = tenant, app, id
	return r
}

// Keys whose parts run together into the same text still get different
// tokens: each part's length goes into the hash before it.
func TestDedupTokenTellsApartKeysThatConcatenateAlike(t *testing.T) {
	const id = "019a3c2e-0000-7000-8000-000000000001"
	tests := []struct {
		desc string
		a, b []ingest.Record
	}{
		{
			"tenant and app",
			[]ingest.Record{keyRecord("0", "1x", id)},
			[]ingest.Record{keyRecord("01", "x", id)},
		},
		{
			"app and id",
			[]ingest.Record{keyRecord("0", "demo1", "23"+id)},
			[]ingest.Record{keyRecord("0", "demo", "123"+id)},
		},
	}
	for _, tt := range tests {
		if dedupToken(tt.a) == dedupToken(tt.b) {
			t.Errorf("%s: two different keys get the same token", tt.desc)
		}
	}
}

// A retry of the same events, in another order and with another ingest
// time, carries the same token; any other set of events carries another.
func TestDedupTokenIsStableForTheSameEvents(t *testing.T) {
	records := testRecords(3)
	token := dedupToken(records)
	if len(token) != 64 {
		t.Errorf("token %q, want 64 hex digits", token)
	}

	retry := slices.Clone(records)
	slices.Reverse(retry)
	for i := range retry {
		retry[i].IngestedAt = retry[i].IngestedAt.Add(time.Minute)
	}
	if got := dedupToken(retry); got != token {
		t.Errorf("retry's token %q, want the first attempt's %q", got, token)
	}

	otherTenant := slices.Clone(records)
	otherTenant[0].Tenant = "1"
	otherApp := slices.Clone(records)
	otherApp[0].App = "other_app"
	for desc, other := range map[string][]ingest.Record{
		"fewer events":   records[:2],
		"other events":   testRecords(4)[1:],
		"another tenant": otherTenant,
		"another app":    otherApp,
	} {
		if dedupToken(other) == token {
			t.Errorf("%s: same token as the batch's, want another", desc)
		}
	}
}
