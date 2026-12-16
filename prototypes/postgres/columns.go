package postgres

import (
	"strconv"
	"strings"

	"github.com/greenm0nk/telemetry/prototypes/ingest"
)

// column is one of the staging table's columns and how a record fills it.
type column struct {
	name  string
	value func(r *ingest.Record) any
}

// eventColumns lists the staging table's columns, telemetry.events in
// initdb/02-staging.sql, in the order the insert names them. It's the one place
// a column meets its value, so the statement's column list and its arguments
// can't drift apart.
var eventColumns = [...]column{
	{"tenant", func(r *ingest.Record) any { return r.Tenant }},
	{"app", func(r *ingest.Record) any { return r.App }},
	// The service has checked that it's a UUID version 7; Postgres parses the
	// text into the uuid column.
	{"id", func(r *ingest.Record) any { return r.ID }},
	{"envelope_version", func(r *ingest.Record) any { return r.EnvelopeVersion }},
	{"app_version", func(r *ingest.Record) any { return r.AppVersion }},
	{"build", func(r *ingest.Record) any { return r.Build }},
	{"env", func(r *ingest.Record) any { return r.Env }},
	{"platform", func(r *ingest.Record) any { return r.Platform }},
	{"os_major", func(r *ingest.Record) any { return r.OSMajor }},
	{"device_tier", func(r *ingest.Record) any { return r.DeviceTier }},
	{"network_type", func(r *ingest.Record) any { return r.NetworkType }},
	{"region", func(r *ingest.Record) any { return nullIfEmpty(r.Region) }},
	{"subject_mode", func(r *ingest.Record) any { return r.Subject.Mode }},
	{"subject_id", func(r *ingest.Record) any { return nullIfEmpty(r.Subject.ID) }},
	{"consent_policy_version", func(r *ingest.Record) any { return r.Consent.PolicyVersion }},
	{"consent_categories", func(r *ingest.Record) any { return categoriesValue(r) }},
	{"sent_at", func(r *ingest.Record) any { return r.SentAt }},
	{"sdk_version", func(r *ingest.Record) any { return r.SDKVersion }},
	{"name", func(r *ingest.Record) any { return r.Name }},
	{"schema_version", func(r *ingest.Record) any { return r.SchemaVersion }},
	{"event_time", func(r *ingest.Record) any { return r.EventTime }},
	{"category", func(r *ingest.Record) any { return r.Category }},
	{"sample_rate", func(r *ingest.Record) any { return r.SampleRate }},
	{"props", func(r *ingest.Record) any { return propsValue(r) }},
	{"ingested_at", func(r *ingest.Record) any { return r.IngestedAt }},
}

// insertEvent stores one event, unless the table holds it already. With no
// conflict target, the insert needs no right but INSERT, and the primary key
// is the table's only unique constraint, so a conflict is always an event
// stored before.
var insertEvent = insertStatement(eventColumns[:])

// insertStatement returns the insert of one row into telemetry.events with
// columns, each a numbered parameter, that skips a row the table already holds.
func insertStatement(columns []column) string {
	names := make([]string, len(columns))
	params := make([]string, len(columns))
	for i, c := range columns {
		names[i] = c.name
		params[i] = "$" + strconv.Itoa(i+1)
	}
	return "INSERT INTO telemetry.events (" + strings.Join(names, ", ") +
		") VALUES (" + strings.Join(params, ", ") + ") ON CONFLICT DO NOTHING"
}

// eventArgs returns the insert's arguments for record, in eventColumns' order.
// Every argument passes through withoutNUL here, so a column added later can't
// skip it.
func eventArgs(record *ingest.Record) []any {
	args := make([]any, len(eventColumns))
	for i, c := range eventColumns {
		args[i] = withoutNUL(c.value(record))
	}
	return args
}

// withoutNUL returns v with each NUL character, U+0000, replaced by U+FFFD in
// a string, or in each string of a []string, and any other value as it is.
// Postgres refuses NUL in text, and the service accepts it, escaped as
// \u0000, in any header string or category, so one such value would fail its
// whole batch on every retry. The service should refuse NUL instead, in its
// shared validation; the id and name it checks hold none already. A []string
// is copied, so the record isn't changed.
func withoutNUL(v any) any {
	switch v := v.(type) {
	case string:
		return replaceNUL(v)
	case []string:
		replaced := make([]string, len(v))
		for i, s := range v {
			replaced[i] = replaceNUL(s)
		}
		return replaced
	}
	return v
}

// replaceNUL returns s with each U+0000 replaced by U+FFFD, the replacement
// character.
func replaceNUL(s string) string {
	return strings.ReplaceAll(s, "\x00", "\uFFFD")
}

// nullIfEmpty returns nil, stored as NULL, for an optional field the batch
// left out, and s otherwise.
func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// categoriesValue returns the consent categories granted, an empty array when
// the batch lists none: a nil slice would be stored as NULL.
func categoriesValue(r *ingest.Record) []string {
	if r.Consent.Categories == nil {
		return []string{}
	}
	return r.Consent.Categories
}

// propsValue returns the record's props as the jsonb column takes them, or nil,
// stored as NULL, when it has none: the service stores no props as none at all.
func propsValue(r *ingest.Record) any {
	if len(r.Props) == 0 {
		return nil
	}
	return r.Props
}
