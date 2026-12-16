package clickhouse

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"

	"github.com/greenm0nk/telemetry/prototypes/ingest"
)

// rowValues returns r as the table stores it, a value for each of
// insertQuery's columns in its order: the header's nested fields flattened,
// integers as Int64, times as instants in UTC, and absent optional fields
// empty.
//
// clickhouse-go converts a time through Go's nanoseconds since 1970, so a time
// outside 1677-09-21 to 2262-04-11 isn't stored as sent.
func rowValues(r ingest.Record) []any {
	categories := r.Consent.Categories
	if categories == nil {
		categories = []string{}
	}
	return []any{
		int64(r.EnvelopeVersion),
		r.App,
		r.AppVersion,
		r.Build,
		r.Env,
		r.Platform,
		int64(r.OSMajor),
		r.DeviceTier,
		r.NetworkType,
		r.Region,
		r.Tenant,
		r.Subject.Mode,
		r.Subject.ID,
		int64(r.Consent.PolicyVersion),
		categories,
		r.SentAt.UTC(),
		r.SDKVersion,
		r.ID,
		r.Name,
		int64(r.SchemaVersion),
		r.EventTime.UTC(),
		r.Category,
		r.SampleRate,
		// The props object's JSON text, or empty for none.
		string(r.Props),
		r.IngestedAt.UTC(),
	}
}

// dedupToken returns the insert's deduplication token: a hash of each
// record's tenant, app and id, sorted, since an id is unique only within its
// tenant and app. A retry of the same events gets the same token, whatever
// their order and ingest time, so ClickHouse drops it if it stored the first
// attempt. Events retried in another group get another token; the table drops
// those copies as it merges.
func dedupToken(records []ingest.Record) string {
	keys := make([][3]string, len(records))
	for i, r := range records {
		keys[i] = [3]string{r.Tenant, r.App, r.ID}
	}
	slices.SortFunc(keys, func(a, b [3]string) int { return slices.Compare(a[:], b[:]) })
	var input strings.Builder
	for _, key := range keys {
		for _, part := range key {
			// Each part's length first, so no two lists of keys hash the same
			// input.
			input.WriteString(strconv.Itoa(len(part)))
			input.WriteByte(':')
			input.WriteString(part)
		}
	}
	sum := sha256.Sum256([]byte(input.String()))
	return hex.EncodeToString(sum[:])
}
