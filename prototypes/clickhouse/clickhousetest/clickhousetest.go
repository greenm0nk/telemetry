// Package clickhousetest helps the stack tests read telemetry.events back and
// check how it stores a record, whichever path wrote it: the ClickHouse
// sink's insert, or ClickHouse's consumer of the Kafka profile's topic. A
// test selects StoredColumns, formats each row with ScanStoredRow, and
// compares it with WantStored of the record it wrote.
package clickhousetest

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/greenm0nk/telemetry/prototypes/ingest"
)

// StoredColumns selects every column of telemetry.events a writer sets, in
// the table's order, so all but stored_at, which ClickHouse fills: the id as
// text, and each time as microseconds since 1970, since clickhouse-go reads a
// DateTime64 through Go's nanoseconds since 1970, which overflow outside 1677
// to 2262.
const StoredColumns = "envelope_version, app, app_version, build, env, platform, os_major, device_tier, " +
	"network_type, region, tenant, subject_mode, subject_id, consent_policy_version, consent_categories, " +
	"toUnixTimestamp64Micro(sent_at), sdk_version, toString(id), name, schema_version, " +
	"toUnixTimestamp64Micro(event_time), category, sample_rate, props, toUnixTimestamp64Micro(ingested_at)"

// QueryStrings runs query with args as conn and returns each row as format
// gives it, failing the test if the query or a row can't be read.
func QueryStrings(t testing.TB, conn driver.Conn, format func(driver.Rows) (string, error), query string, args ...any) []string {
	t.Helper()
	rows, err := conn.Query(t.Context(), query, args...)
	if err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	defer func() {
		if err := rows.Close(); err != nil {
			t.Errorf("close rows: %v", err)
		}
	}()
	var got []string
	for rows.Next() {
		line, err := format(rows)
		if err != nil {
			t.Fatalf("scan a row of %q: %v", query, err)
		}
		got = append(got, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return got
}

// ScanStoredRow formats every column of a row StoredColumns selects as
// WantStored formats a record.
func ScanStoredRow(rows driver.Rows) (string, error) {
	var (
		envelopeVersion, osMajor, policyVersion, schemaVersion                  int64
		app, version, build, env, platform, tier, network, region, tenant, mode string
		subjectID, sdk, id, name, category, props                               string
		categories                                                              []string
		sentAt, eventTime, ingestedAt                                           int64
		sampleRate                                                              float64
	)
	err := rows.Scan(&envelopeVersion, &app, &version, &build, &env, &platform, &osMajor, &tier, &network, &region,
		&tenant, &mode, &subjectID, &policyVersion, &categories, &sentAt, &sdk, &id, &name, &schemaVersion,
		&eventTime, &category, &sampleRate, &props, &ingestedAt)
	return formatStored(
		envelopeVersion, app, version, build, env, platform, osMajor, tier, network, region,
		tenant, mode, subjectID, policyVersion, categories, time.UnixMicro(sentAt), sdk, id, name, schemaVersion,
		time.UnixMicro(eventTime), category, sampleRate, props, time.UnixMicro(ingestedAt),
	), err
}

// WantStored formats r as ScanStoredRow should read its row back: a value a
// line, in the table's order, with each time the instant in UTC, cut to the
// microsecond.
func WantStored(r ingest.Record) string {
	stored := func(at time.Time) time.Time { return at.UTC().Truncate(time.Microsecond) }
	return formatStored(
		int64(r.EnvelopeVersion), r.App, r.AppVersion, r.Build, r.Env, r.Platform, int64(r.OSMajor), r.DeviceTier,
		r.NetworkType, r.Region, r.Tenant, r.Subject.Mode, r.Subject.ID, int64(r.Consent.PolicyVersion),
		r.Consent.Categories, stored(r.SentAt), r.SDKVersion, r.ID, r.Name, int64(r.SchemaVersion),
		stored(r.EventTime), r.Category, r.SampleRate, string(r.Props), stored(r.IngestedAt),
	)
}

// formatStored formats a row's values, in the table's order, a value a line,
// with times in UTC to the nanosecond.
func formatStored(values ...any) string {
	var b strings.Builder
	for _, v := range values {
		if at, ok := v.(time.Time); ok {
			v = at.UTC().Format(time.RFC3339Nano)
		}
		fmt.Fprintf(&b, "%v\n", v)
	}
	return b.String()
}
