package postgres

import (
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
	"github.com/greenm0nk/telemetry/prototypes/ingest"
)

// testRecord returns a record with a distinct value in every field, so a
// value mapped to the wrong column shows.
func testRecord() ingest.Record {
	return ingest.Record{
		Header: envelope.Header{
			EnvelopeVersion: 1,
			App:             "demo",
			AppVersion:      "1.3.0",
			Build:           "130",
			Env:             "prod",
			Platform:        "android",
			OSMajor:         15,
			DeviceTier:      "mid",
			NetworkType:     "wifi",
			Region:          "GB",
			Tenant:          "0",
			Subject:         envelope.Subject{Mode: "install", ID: "subject-7"},
			Consent:         envelope.Consent{PolicyVersion: 3, Categories: []string{"essential", "diagnostics"}},
			SentAt:          time.Date(2026, 11, 13, 0, 0, 0, 0, time.UTC),
			SDKVersion:      "0.1.0",
		},
		Event: envelope.Event{
			ID:            "019a7a4c-0000-7000-8000-000000000001",
			Name:          "crash_reported",
			SchemaVersion: 2,
			EventTime:     time.Date(2026, 11, 12, 0, 0, 0, 0, time.UTC),
			Category:      "diagnostics",
			SampleRate:    0.5,
			Props:         json.RawMessage(`{"kind":"hang","source":"watchdog"}`),
		},
		IngestedAt: time.Date(2026, 11, 13, 6, 40, 57, 0, time.UTC),
	}
}

// argsByColumn returns record's insert arguments keyed by column name.
func argsByColumn(record ingest.Record) map[string]any {
	args := eventArgs(&record)
	byName := make(map[string]any, len(args))
	for i, c := range eventColumns {
		byName[c.name] = args[i]
	}
	return byName
}

func TestInsertStatementNamesEachColumnWithItsParameter(t *testing.T) {
	want := "INSERT INTO telemetry.events (" +
		"tenant, app, id, envelope_version, app_version, build, env, platform, os_major, " +
		"device_tier, network_type, region, subject_mode, subject_id, consent_policy_version, " +
		"consent_categories, sent_at, sdk_version, name, schema_version, event_time, category, " +
		"sample_rate, props, ingested_at) VALUES (" +
		"$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, " +
		"$20, $21, $22, $23, $24, $25) ON CONFLICT DO NOTHING"
	if insertEvent != want {
		t.Errorf("insertEvent =\n%s\nwant\n%s", insertEvent, want)
	}
}

func TestEventArgsPutsEachFieldInItsColumn(t *testing.T) {
	r := testRecord()
	got := argsByColumn(r)
	want := map[string]any{
		"tenant":                 "0",
		"app":                    "demo",
		"id":                     "019a7a4c-0000-7000-8000-000000000001",
		"envelope_version":       1,
		"app_version":            "1.3.0",
		"build":                  "130",
		"env":                    "prod",
		"platform":               "android",
		"os_major":               15,
		"device_tier":            "mid",
		"network_type":           "wifi",
		"region":                 "GB",
		"subject_mode":           "install",
		"subject_id":             "subject-7",
		"consent_policy_version": 3,
		"sent_at":                r.SentAt,
		"sdk_version":            "0.1.0",
		"name":                   "crash_reported",
		"schema_version":         2,
		"event_time":             r.EventTime,
		"category":               "diagnostics",
		"sample_rate":            0.5,
		"ingested_at":            r.IngestedAt,
	}
	for name, w := range want {
		if got[name] != w {
			t.Errorf("column %s = %#v, want %#v", name, got[name], w)
		}
	}
	if categories, ok := got["consent_categories"].([]string); !ok || !slices.Equal(categories, r.Consent.Categories) {
		t.Errorf("column consent_categories = %#v, want %#v", got["consent_categories"], r.Consent.Categories)
	}
	if props, ok := got["props"].(json.RawMessage); !ok || string(props) != string(r.Props) {
		t.Errorf("column props = %#v, want %s", got["props"], r.Props)
	}
}

// What a batch leaves out is stored as NULL, apart from the consent
// categories, which are stored as an empty array.
func TestEventArgsStoresWhatABatchLeavesOut(t *testing.T) {
	r := testRecord()
	r.Region = ""
	r.Subject.ID = ""
	r.Props = nil
	r.Consent.Categories = nil
	got := argsByColumn(r)
	for _, name := range []string{"region", "subject_id", "props"} {
		if got[name] != nil {
			t.Errorf("column %s = %#v, want nil, stored as NULL", name, got[name])
		}
	}
	if categories, ok := got["consent_categories"].([]string); !ok || categories == nil || len(categories) != 0 {
		t.Errorf("column consent_categories = %#v, want an empty, non-nil slice", got["consent_categories"])
	}
}

// Postgres refuses NUL in text, so the sink replaces each NUL with U+FFFD in
// each string it binds, a consent category's included, and leaves the record
// as it was. The build holds two, so replacing only the first fails.
func TestEventArgsReplacesNUL(t *testing.T) {
	r := testRecord()
	r.Build = "a\x00b\x00"
	r.Category = "diag\x00nostics"
	r.Consent.Categories = []string{"essential", "diag\x00nostics"}
	got := argsByColumn(r)
	for name, want := range map[string]string{"build": "a\uFFFDb\uFFFD", "category": "diag\uFFFDnostics"} {
		if got[name] != want {
			t.Errorf("column %s = %q, want %q", name, got[name], want)
		}
	}
	wantCategories := []string{"essential", "diag\uFFFDnostics"}
	if categories, ok := got["consent_categories"].([]string); !ok || !slices.Equal(categories, wantCategories) {
		t.Errorf("column consent_categories = %q, want %q", got["consent_categories"], wantCategories)
	}
	if r.Consent.Categories[1] != "diag\x00nostics" {
		t.Errorf("eventArgs changed the record's consent category to %q", r.Consent.Categories[1])
	}
}

// columnLine matches a column's line in the staging table's CREATE TABLE, with
// its name and the first word of its type, and neither a comment nor the
// PRIMARY KEY.
var columnLine = regexp.MustCompile(`^  ([a-z_]+) ([a-z]+)`)

// stagingColumnTypes returns the columns of the staging table, from
// initdb/02-staging.sql, each with the first word of its type.
func stagingColumnTypes(t *testing.T) map[string]string {
	t.Helper()
	sql, err := os.ReadFile(filepath.Join("initdb", "02-staging.sql"))
	if err != nil {
		t.Fatalf("read the staging table's SQL: %v", err)
	}
	_, body, ok := strings.Cut(string(sql), "CREATE TABLE telemetry.events (\n")
	if !ok {
		t.Fatal("02-staging.sql has no CREATE TABLE telemetry.events")
	}
	body, _, _ = strings.Cut(body, "\n);")
	types := make(map[string]string)
	for line := range strings.Lines(body) {
		if m := columnLine.FindStringSubmatch(line); m != nil {
			types[m[1]] = m[2]
		}
	}
	return types
}

// The sink fills exactly the staging table's columns, so a column added to one
// and not the other fails here rather than at the first insert.
func TestEventColumnsMatchTheStagingTable(t *testing.T) {
	inTable := slices.Sorted(maps.Keys(stagingColumnTypes(t)))
	var inSink []string
	for _, c := range eventColumns {
		inSink = append(inSink, c.name)
	}
	slices.Sort(inSink)
	if !slices.Equal(inSink, inTable) {
		t.Errorf("the sink fills columns %v, the table has %v", inSink, inTable)
	}
}

// Each column the sink fills with a Go int is bigint: the service accepts any
// 64-bit value, and an integer column would refuse one past 32 bits, failing
// its batch on every retry.
func TestIntColumnsAreBigint(t *testing.T) {
	types := stagingColumnTypes(t)
	ints := 0
	for name, v := range argsByColumn(testRecord()) {
		if _, ok := v.(int); !ok {
			continue
		}
		ints++
		if types[name] != "bigint" {
			t.Errorf("column %s holds a Go int, but 02-staging.sql declares it %q, want bigint", name, types[name])
		}
	}
	if ints == 0 {
		t.Fatal("no column holds a Go int, so nothing was checked")
	}
}
