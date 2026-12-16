//go:build chtest

package clickhouse

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/greenm0nk/telemetry/prototypes/clickhouse/clickhousetest"
	"github.com/greenm0nk/telemetry/prototypes/secrets"
)

const (
	// viewMinutes reads every minute of pipeline_minutes, as grafana.
	viewMinutes = "SELECT minute, rows, delay_p50, delay_p99, delay_max FROM pipeline_minutes ORDER BY minute"
	// tableMinutes computes the same from the table, as admin, by other
	// functions than the view's: each percentile its own call, so a swap of
	// the view's two shows, and the delay from dateDiff, so a wrong divisor or
	// a reversed subtraction in the view shows.
	tableMinutes = "SELECT toStartOfMinute(stored_at) AS minute, count(), quantileExact(0.5)(d), quantileExact(0.99)(d), max(d) " +
		"FROM (SELECT stored_at, dateDiff('microsecond', ingested_at, stored_at) / 1e6 AS d FROM " + table + ") " +
		"GROUP BY minute ORDER BY minute"
)

// scanMinute formats a row of a minute, its rows, and their delay at the
// median, the 99th percentile and the most, each delay as the shortest text
// that reads back as the same float64, so two rows format alike only when
// they're equal.
func scanMinute(rows driver.Rows) (string, error) {
	var minute time.Time
	var n uint64
	var p50, p99, most float64
	err := rows.Scan(&minute, &n, &p50, &p99, &most)
	return fmt.Sprintf("%s rows=%d p50=%v p99=%v max=%v", minute.UTC().Format(time.RFC3339), n, p50, p99, most), err
}

// requireFreshnessMatches fails the test unless pipeline_freshness, read as
// grafana, holds the table's newest stored_at, read as admin, and the
// seconds since it from the server's time just before the read to its time
// just after. Both sides divide a whole number of microseconds by 1e6, so
// they compare exactly.
func requireFreshnessMatches(t *testing.T, admin, grafana driver.Conn) {
	t.Helper()
	before := microsNow(t, admin)
	var last *int64
	var seconds *float64
	const freshness = "SELECT toUnixTimestamp64Micro(last_stored_at), seconds_since_last_stored FROM pipeline_freshness"
	if err := grafana.QueryRow(t.Context(), freshness).Scan(&last, &seconds); err != nil {
		t.Fatalf("grafana reads pipeline_freshness: %v", err)
	}
	after := microsNow(t, admin)
	var newest int64
	if err := admin.QueryRow(t.Context(), "SELECT toUnixTimestamp64Micro(max(stored_at)) FROM "+table).Scan(&newest); err != nil {
		t.Fatalf("read the newest stored_at: %v", err)
	}
	if last == nil || seconds == nil {
		t.Fatalf("pipeline_freshness holds NULL, want the newest stored_at, %d µs since the epoch, and the seconds since it", newest)
	}
	least, most := float64(before-newest)/1e6, float64(after-newest)/1e6
	if *last != newest || *seconds < least || *seconds > most {
		t.Errorf("pipeline_freshness holds %d µs since the epoch and %v s since it, want %d and from %v to %v s, the server's time before and after the read less it",
			*last, *seconds, newest, least, most)
	}
}

// The pipeline views, read as grafana, hold what admin computes from the
// table by other functions: pipeline_minutes each minute of stored_at's rows
// and their delay at the median, the 99th percentile and the most, and
// pipeline_freshness the newest stored_at and the seconds since it. The test's
// own rows are a second apart in delay, so their minute's median and 99th
// percentile differ. Merges are stopped and the package's tests run one at a
// time, writing only through their own sinks, so nothing changes the table
// between the reads. Each delay is a whole number of microseconds divided by
// 1e6 on both sides, and each percentile picks one of them, so the rows
// compare exactly.
func TestPipelineViewsMatchTheTable(t *testing.T) {
	sink := openTestSink(t)
	admin := connect(t, adminUser, fetchSecret(t, secrets.ClickHouseAdmin))
	grafana := connect(t, grafanaUser, fetchSecret(t, secrets.ClickHouseGrafana))
	stopMerges(t, admin)
	records := chtestRecords(t, newApp(), 3)
	now := time.Now()
	for i := range records {
		records[i].IngestedAt = now.Add(-time.Duration(i+1) * time.Second)
	}
	if err := sink.Write(t.Context(), records); err != nil {
		t.Fatalf("Write: %v", err)
	}
	got := clickhousetest.QueryStrings(t, grafana, scanMinute, viewMinutes)
	want := clickhousetest.QueryStrings(t, admin, scanMinute, tableMinutes)
	if len(want) == 0 || !slices.Equal(got, want) {
		t.Errorf("pipeline_minutes, read as grafana\n%s\nwant, from %s as admin\n%s", strings.Join(got, "\n"), table, strings.Join(want, "\n"))
	}
	requireFreshnessMatches(t, admin, grafana)
}
