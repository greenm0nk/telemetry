//go:build chtest

package clickhouse

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/greenm0nk/telemetry/prototypes/clickhouse/clickhousetest"
	"github.com/greenm0nk/telemetry/prototypes/envelope"
	"github.com/greenm0nk/telemetry/prototypes/ingest"
	"github.com/greenm0nk/telemetry/prototypes/secrets"
	"github.com/greenm0nk/telemetry/prototypes/secrets/secretstest"
)

// The tests in this file run against the ClickHouse that compose.yaml's
// clickhouse profile starts, as prototypes/README.md says, and fetch its
// passwords from its container, as cmd/clickhouse does. The chtest tag is the
// request to run them, so a ClickHouse they can't reach fails them rather
// than skipping: a skip would print the same "ok" as a pass. They leave a few
// rows under apps named chtest_..., which the scorecard dashboard doesn't
// show, though the pipeline dashboard counts them; start with fresh volumes
// before a measured load.

// The users the tests read with, besides the sink's: the container's admin,
// which compose.yaml names, and the read-only grafana user.
const (
	adminUser   = "admin"
	grafanaUser = "grafana"
)

// newFetcher returns the fetcher the tests read their passwords with, as
// cmd/clickhouse reads the sink's: from the containers of this checkout's
// Compose project, which it finds from the package's folder, unless an
// override is set, which it logs by name.
func newFetcher() *secrets.Fetcher {
	return secrets.NewFetcher("docker", ".", os.LookupEnv, slog.New(slog.NewTextHandler(os.Stderr, nil)))
}

// fetchSecret returns s, as newFetcher's fetcher fetches it, failing the test
// if it can't.
func fetchSecret(t *testing.T, s secrets.Secret) string {
	t.Helper()
	value, err := newFetcher().Fetch(t.Context(), s)
	if err != nil {
		t.Fatalf("%v", err)
	}
	return value
}

// sinkEnv returns the getenv the sink opens with in cmd/clickhouse: the
// environment, with the ingest user's password and the CA's certificate
// fetched.
func sinkEnv(t *testing.T) func(string) string {
	t.Helper()
	getenv, err := newFetcher().Getenv(t.Context(), os.Getenv, secrets.ClickHouseIngest, secrets.ClickHouseCA)
	if err != nil {
		t.Fatalf("%v", err)
	}
	return getenv
}

// envWith returns a getenv that reads overrides first, then getenv.
func envWith(getenv func(string) string, overrides map[string]string) func(string) string {
	return func(key string) string {
		if v, ok := overrides[key]; ok {
			return v
		}
		return getenv(key)
	}
}

// openTestSink opens the sink on the environment's ClickHouse, as
// cmd/clickhouse does, closed when the test ends.
func openTestSink(t *testing.T) *Sink {
	t.Helper()
	sink, err := Open(t.Context(), sinkEnv(t))
	if err != nil {
		t.Fatalf("Open: %v; want the ClickHouse the clickhouse profile starts", err)
	}
	t.Cleanup(func() {
		if err := sink.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return sink
}

// connect connects to the environment's ClickHouse as user, with password,
// closed when the test ends.
func connect(t *testing.T, user, password string) driver.Conn {
	t.Helper()
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{cmp.Or(os.Getenv(envAddr), defaultAddr)},
		Auth: clickhouse.Auth{
			Database: cmp.Or(os.Getenv(envDatabase), defaultDatabase),
			Username: user,
			Password: password,
		},
		TLS: secretstest.ClickHouseTLS(t, newFetcher()),
	})
	if err != nil {
		t.Fatalf("connect as %s: %v", user, err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close the connection as %s: %v", user, err)
		}
	})
	return conn
}

// newApp returns an app name no earlier run used.
func newApp() string {
	return "chtest_" + strconv.FormatInt(time.Now().UnixNano(), 36)
}

// newID returns a new event id.
func newID(t *testing.T) string {
	t.Helper()
	var random [10]byte
	if _, err := rand.Read(random[:]); err != nil {
		t.Fatalf("random id bits: %v", err)
	}
	return envelope.NewEventID(time.Now(), random).String()
}

// chtestRecords returns count records with new ids under app.
func chtestRecords(t *testing.T, app string, count int) []ingest.Record {
	t.Helper()
	records := make([]ingest.Record, count)
	for i := range records {
		records[i] = testRecord(0)
		records[i].App = app
		records[i].ID = newID(t)
		records[i].IngestedAt = time.Now()
	}
	return records
}

// scanID formats a row of one id.
func scanID(rows driver.Rows) (string, error) {
	var id string
	err := rows.Scan(&id)
	return id, err
}

// storedIDs returns the ids stored under app, sorted, read as the admin user:
// grafana may read only its views.
func storedIDs(t *testing.T, admin driver.Conn, app string) []string {
	t.Helper()
	ids := clickhousetest.QueryStrings(t, admin, scanID, "SELECT toString(id) FROM "+table+" WHERE app = ?", app)
	slices.Sort(ids)
	return ids
}

// stopMerges stops the table's background merges until the test ends, so a
// copy of an event stays a row of its own: a merge would remove it.
func stopMerges(t *testing.T, admin driver.Conn) {
	t.Helper()
	if err := admin.Exec(t.Context(), "SYSTEM STOP MERGES "+table); err != nil {
		t.Fatalf("stop merges: %v", err)
	}
	t.Cleanup(func() {
		// The test's context is done by now.
		if err := admin.Exec(context.WithoutCancel(t.Context()), "SYSTEM START MERGES "+table); err != nil {
			t.Errorf("start merges: %v", err)
		}
	})
}

// idsOf returns records' ids, sorted.
func idsOf(records []ingest.Record) []string {
	ids := make([]string, len(records))
	for i, r := range records {
		ids[i] = r.ID
	}
	slices.Sort(ids)
	return ids
}

// A batch written through the real sink is stored once, and a retry of it,
// with a later ingest time, is dropped by its deduplication token, not by a
// merge.
func TestSinkStoresABatchOnceInClickHouse(t *testing.T) {
	sink := openTestSink(t)
	admin := connect(t, adminUser, fetchSecret(t, secrets.ClickHouseAdmin))
	stopMerges(t, admin)
	app := newApp()
	records := chtestRecords(t, app, 3)

	if err := sink.Write(t.Context(), records); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if got, want := storedIDs(t, admin, app), idsOf(records); !slices.Equal(got, want) {
		t.Fatalf("stored ids %v, want %v", got, want)
	}

	retry := slices.Clone(records)
	for i := range retry {
		retry[i].IngestedAt = retry[i].IngestedAt.Add(time.Minute)
	}
	if err := sink.Write(t.Context(), retry); err != nil {
		t.Fatalf("Write the retry: %v", err)
	}
	if got, want := storedIDs(t, admin, app), idsOf(records); !slices.Equal(got, want) {
		t.Errorf("after the retry, stored ids %v, want each of %v once", got, want)
	}
}

// A Write of several batches' records, as the service's writer groups them,
// stores every one.
func TestSinkStoresSeveralBatchesInOneInsert(t *testing.T) {
	sink := openTestSink(t)
	admin := connect(t, adminUser, fetchSecret(t, secrets.ClickHouseAdmin))
	app := newApp()
	var records []ingest.Record
	for i := range 3 {
		batch := chtestRecords(t, app, 4)
		for j := range batch {
			// Each batch from its own tenant, as from its own request.
			batch[j].Tenant = strconv.Itoa(i)
		}
		records = append(records, batch...)
	}
	if err := sink.Write(t.Context(), records); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if got, want := storedIDs(t, admin, app), idsOf(records); !slices.Equal(got, want) {
		t.Errorf("stored ids %v, want %v", got, want)
	}
}

// pipelineDuplicates returns the copies the pipeline dashboard shows waiting
// for a merge, read as grafana.
func pipelineDuplicates(t *testing.T, grafana driver.Conn) int64 {
	t.Helper()
	var n int64
	if err := grafana.QueryRow(t.Context(), "SELECT duplicates FROM pipeline_duplicates").Scan(&n); err != nil {
		t.Fatalf("grafana reads pipeline_duplicates: %v", err)
	}
	return n
}

// An event stored twice, in two inserts with different tokens, as when its
// batch is resent grouped with other batches, counts once: in the scorecard
// views, read as grafana, and in a count with FINAL, read as admin. The
// pipeline dashboard's duplicates, read as grafana, rise by its copy.
func TestAnEventStoredTwiceCountsOnce(t *testing.T) {
	sink := openTestSink(t)
	admin := connect(t, adminUser, fetchSecret(t, secrets.ClickHouseAdmin))
	grafana := connect(t, grafanaUser, fetchSecret(t, secrets.ClickHouseGrafana))
	stopMerges(t, admin)
	app := newApp()
	records := chtestRecords(t, app, 3)
	event := records[0]
	// Each insert holds another event too, so the two get different tokens.
	inserts := [][]ingest.Record{{event, records[1]}, {event, records[2]}}
	// Each insert after the first stores a copy of the event.
	copies := int64(len(inserts) - 1)
	// Read with merges stopped, so no merge removes an earlier copy between
	// this read and the next.
	before := pipelineDuplicates(t, grafana)
	for _, insert := range inserts {
		if err := sink.Write(t.Context(), insert); err != nil {
			t.Fatalf("Write: %v", err)
		}
	}
	if rose := pipelineDuplicates(t, grafana) - before; rose != copies {
		t.Errorf("pipeline_duplicates rose by %d, want %d, the event's copies", rose, copies)
	}
	if got := storedIDs(t, admin, app); len(got) != 4 {
		t.Fatalf("table holds %d rows, want 4: the copy a row of its own", len(got))
	}
	var n uint64
	if err := admin.QueryRow(t.Context(), "SELECT count() FROM "+table+" FINAL WHERE app = ?", app).Scan(&n); err != nil {
		t.Fatalf("count with FINAL: %v", err)
	}
	if n != 3 {
		t.Errorf("count with FINAL = %d, want 3: the event stored twice once", n)
	}
	dayVersion := dayOf(event.EventTime) + " " + event.AppVersion
	tests := []struct {
		query  string
		format func(driver.Rows) (string, error)
		want   []string
	}{
		{
			"SELECT day, app_version, completed, missed, missed_rate FROM scorecard_tasks WHERE app = ?",
			scanTasks,
			[]string{dayVersion + " completed=3 missed=0 missed_rate=0"},
		},
		{
			"SELECT day, app_version, completed, alerts, dismissed, alerts_per_1000_tasks, dismissed_rate FROM scorecard_alerts WHERE app = ?",
			scanAlerts,
			[]string{dayVersion + " completed=3 alerts=0 dismissed=0 per_1000=0 dismissed_rate=NULL"},
		},
		{
			"SELECT day, app_version, source, completed, crashes, hangs, crash_free_rate, hangs_per_1000_tasks FROM scorecard_stability WHERE app = ? ORDER BY source",
			scanStability,
			[]string{
				dayVersion + " platform completed=3 crashes=0 hangs=0 crash_free=1 hangs_per_1000=0",
				dayVersion + " watchdog completed=3 crashes=0 hangs=0 crash_free=1 hangs_per_1000=0",
			},
		},
	}
	for _, tt := range tests {
		if got := clickhousetest.QueryStrings(t, grafana, tt.format, tt.query, app); !slices.Equal(got, tt.want) {
			t.Errorf("%s\ngot\n%s\nwant\n%s", tt.query, strings.Join(got, "\n"), strings.Join(tt.want, "\n"))
		}
	}
}

// storedRecord returns a record that exercises how a row is stored: the
// extremes of Go's int, times with microseconds and below in zones other than
// UTC, consent categories, and empty optional fields.
func storedRecord(t *testing.T, app string) ingest.Record {
	t.Helper()
	plusTwo := time.FixedZone("UTC+2", 2*60*60)
	minusFive := time.FixedZone("UTC-5", -5*60*60)
	r := testRecord(0)
	r.App, r.ID = app, newID(t)
	r.OSMajor = math.MaxInt64
	r.SchemaVersion = math.MinInt64
	r.Consent = envelope.Consent{PolicyVersion: 3, Categories: []string{"essential", "diagnostics"}}
	r.Region, r.Subject.ID, r.Props = "", "", nil
	r.SentAt = time.Date(2026, 11, 2, 1, 2, 3, 456_789_123, plusTwo)
	r.EventTime = time.Date(2026, 11, 1, 19, 30, 0, 999_999_999, minusFive)
	r.SampleRate = 0.25
	r.IngestedAt = time.Date(2026, 11, 14, 5, 6, 7, 123_456_789, time.UTC)
	return r
}

// storedRowQuery reads back every column of a row, in the schema's order.
const storedRowQuery = "SELECT " + clickhousetest.StoredColumns + " FROM " + table + " WHERE app = ?"

// A row holds every field of its record as the README says: integers as
// Int64, times as instants in UTC to the microsecond, and empty fields empty.
// An event time before 1970 or after 2106, which the scorecard can't group by
// day as Postgres does, still inserts: an insert that threw would fail its
// batch at every retry.
func TestStoredRowHoldsEveryField(t *testing.T) {
	sink := openTestSink(t)
	admin := connect(t, adminUser, fetchSecret(t, secrets.ClickHouseAdmin))
	app := newApp()
	record := storedRecord(t, app)
	if err := sink.Write(t.Context(), []ingest.Record{record}); err != nil {
		t.Fatalf("Write: %v", err)
	}
	got := clickhousetest.QueryStrings(t, admin, clickhousetest.ScanStoredRow, storedRowQuery, app)
	if want := clickhousetest.WantStored(record); len(got) != 1 || got[0] != want {
		t.Errorf("stored row\n%s\nwant\n%s", strings.Join(got, "\n---\n"), want)
	}

	outOfRange := chtestRecords(t, newApp(), 2)
	outOfRange[0].EventTime = time.Date(1969, 6, 1, 0, 0, 0, 0, time.UTC)
	outOfRange[1].EventTime = time.Date(2200, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := sink.Write(t.Context(), outOfRange); err != nil {
		t.Errorf("Write events from 1969 and 2200: %v, want them stored", err)
	}
}

// The grafana user reads the views 03-scorecard.sql and 05-pipeline.sql grant
// it, which read as their definer, and nothing else: not the table, nor the
// helper view the scorecard counts from, nor the system tables the pipeline
// views read, whose errors can quote a record.
func TestGrafanaReadsOnlyItsViews(t *testing.T) {
	grafana := connect(t, grafanaUser, fetchSecret(t, secrets.ClickHouseGrafana))
	for _, view := range slices.Concat(grafanaGrants(t, scorecardSQLFile), grafanaGrants(t, pipelineSQLFile)) {
		var n uint64
		if err := grafana.QueryRow(t.Context(), "SELECT count() FROM "+view).Scan(&n); err != nil {
			t.Errorf("grafana reads %s: %v", view, err)
		}
	}
	for _, refused := range []string{table, "weighted_events", "system.kafka_consumers", "system.dead_letter_queue"} {
		var n uint64
		requireRefused(t, grafana.QueryRow(t.Context(), "SELECT count() FROM "+refused).Scan(&n), codeAccessDenied, "grafana", "reads "+refused)
	}
}

// microsNow returns the server's time now, in microseconds since the Unix
// epoch, read as conn: stored_at is by the server's clock, not the test's.
func microsNow(t *testing.T, conn driver.Conn) int64 {
	t.Helper()
	var now int64
	if err := conn.QueryRow(t.Context(), "SELECT toUnixTimestamp64Micro(now64(6))").Scan(&now); err != nil {
		t.Fatalf("read the server's time: %v", err)
	}
	return now
}

// Each row the sink writes gets stored_at, filled by ClickHouse as it stores
// the insert, since the sink doesn't name it: the server's time, from before
// the write to after it.
func TestSinkRowsGetStoredAt(t *testing.T) {
	sink := openTestSink(t)
	admin := connect(t, adminUser, fetchSecret(t, secrets.ClickHouseAdmin))
	app := newApp()
	records := chtestRecords(t, app, 3)
	before := microsNow(t, admin)
	if err := sink.Write(t.Context(), records); err != nil {
		t.Fatalf("Write: %v", err)
	}
	after := microsNow(t, admin)
	var rows uint64
	var earliest, latest int64
	const storedAt = "SELECT count(), min(toUnixTimestamp64Micro(stored_at)), max(toUnixTimestamp64Micro(stored_at)) FROM " + table + " WHERE app = ?"
	if err := admin.QueryRow(t.Context(), storedAt, app).Scan(&rows, &earliest, &latest); err != nil {
		t.Fatalf("read stored_at: %v", err)
	}
	if rows != uint64(len(records)) || earliest < before || latest > after {
		t.Errorf("%d rows stored from %d to %d µs since the epoch, want %d, each from %d to %d, the server's time before and after the write", rows, earliest, latest, len(records), before, after)
	}
}

// The server exception codes the tests of grants and bounds expect.
const (
	codeAccessDenied        int32 = 497
	codeReadonly            int32 = 164
	codeConstraintViolation int32 = 452
	codeTooManyRowsOrBytes  int32 = 396
)

// requireRefused fails the test unless err is a server exception with code:
// ClickHouse refused what user tried, for that reason.
func requireRefused(t *testing.T, err error, code int32, user, what string) {
	t.Helper()
	ex, ok := errors.AsType[*clickhouse.Exception](err)
	if !ok || ex.Code != code {
		t.Errorf("%s %s: %v, want a server exception with code %d", user, what, err, code)
	}
}

// requireGrant fails the test unless conn's user holds privilege on the table
// exactly when want says. CHECK GRANT asks without trying, so a grant that
// went wrong changes nothing.
func requireGrant(t *testing.T, conn driver.Conn, privilege string, want bool) {
	t.Helper()
	var granted uint8
	if err := conn.QueryRow(t.Context(), "CHECK GRANT "+privilege+" ON "+defaultDatabase+"."+table).Scan(&granted); err != nil {
		t.Fatalf("CHECK GRANT %s: %v", privilege, err)
	}
	if (granted == 1) != want {
		t.Errorf("CHECK GRANT %s answered %d, want granted: %t", privilege, granted, want)
	}
}

// Each user may do only what its grants and settings allow: ingest inserts
// and can't read or drop the table; grafana sets max_execution_time, as the
// plugin does on every query, but no other setting, and can't read the
// server's query log, whose exceptions can quote rows.
func TestUsersAreLimitedToTheirGrants(t *testing.T) {
	writer := connect(t, cmp.Or(os.Getenv(envUser), defaultUser), sinkEnv(t)(envPassword))
	requireGrant(t, writer, "INSERT", true)
	requireGrant(t, writer, "DROP TABLE", false)
	var n uint64
	requireRefused(t, writer.QueryRow(t.Context(), "SELECT count() FROM "+table).Scan(&n), codeAccessDenied, "ingest", "reads the table")

	grafana := connect(t, grafanaUser, fetchSecret(t, secrets.ClickHouseGrafana))
	if err := grafana.QueryRow(t.Context(), "SELECT count() FROM scorecard_tasks SETTINGS max_execution_time = 5").Scan(&n); err != nil {
		t.Errorf("grafana sets max_execution_time: %v, want it allowed", err)
	}
	requireRefused(t, grafana.QueryRow(t.Context(), "SELECT count() FROM scorecard_tasks SETTINGS max_threads = 1").Scan(&n), codeReadonly, "grafana", "sets max_threads")
	requireRefused(t, grafana.QueryRow(t.Context(), "SELECT count() FROM system.query_log").Scan(&n), codeAccessDenied, "grafana", "reads system.query_log")
}

// Grafana runs its signed-in viewers' SQL as grafana, so every grafana query
// runs within grafanaBounds. It may set max_execution_time from 1 to 65 s,
// the most the plugin sends, but not to 0, which is no limit, nor beyond;
// readonly refuses changing any other bound. The probe reads nothing, so only
// the setting's constraint can refuse it, not a time limit it runs under.
func TestGrafanaQueriesAreBounded(t *testing.T) {
	grafana := connect(t, grafanaUser, fetchSecret(t, secrets.ClickHouseGrafana))
	for _, b := range grafanaBounds {
		var got string
		if err := grafana.QueryRow(t.Context(), "SELECT toString(getSetting('"+b.name+"'))").Scan(&got); err != nil {
			t.Fatalf("grafana reads %s: %v", b.name, err)
		}
		if got != b.value {
			t.Errorf("grafana's %s is %s, want %s", b.name, got, b.value)
		}
	}
	const probe = "SELECT 1 SETTINGS "
	var one uint8
	for _, allowed := range []string{"max_execution_time = 1", "max_execution_time = 65"} {
		if err := grafana.QueryRow(t.Context(), probe+allowed).Scan(&one); err != nil {
			t.Errorf("grafana sets %s: %v, want it allowed", allowed, err)
		}
	}
	refused := []struct {
		setting string
		code    int32
	}{
		{"max_execution_time = 0", codeConstraintViolation},
		{"max_execution_time = 66", codeConstraintViolation},
		{"max_memory_usage = 0", codeReadonly},
		{"max_memory_usage_for_user = 0", codeReadonly},
		{"max_result_bytes = 0", codeReadonly},
		{"max_temporary_data_on_disk_size_for_user = 0", codeReadonly},
		{"max_concurrent_queries_for_user = 0", codeReadonly},
	}
	for _, r := range refused {
		requireRefused(t, grafana.QueryRow(t.Context(), probe+r.setting).Scan(&one), r.code, "grafana", "sets "+r.setting)
	}
}

// resultError runs query as conn, reads its rows to the end and closes them,
// and returns the first error from the query, the rows or their closing: a
// limit on the result may trip on any block of it, not only the first.
func resultError(t *testing.T, conn driver.Conn, query string) error {
	t.Helper()
	rows, err := conn.Query(t.Context(), query)
	if err != nil {
		return err
	}
	for rows.Next() {
	}
	return cmp.Or(rows.Err(), rows.Close())
}

// A grafana result of ordinary columns past max_result_bytes, 64 MiB, fails
// with code 396 rather than being cut short: here 100,000 rows of a
// 1,000-byte string, about 100 MB, which materialize makes an ordinary column.
// A constant one would pass, since ClickHouse counts it at its stored size.
func TestGrafanaResultPastTheCapFails(t *testing.T) {
	grafana := connect(t, grafanaUser, fetchSecret(t, secrets.ClickHouseGrafana))
	const pastTheCap = "SELECT materialize(repeat('x', 1000)) AS s FROM numbers(100000)"
	requireRefused(t, resultError(t, grafana, pastTheCap), codeTooManyRowsOrBytes, "grafana", "reads about 100 MB of an ordinary column")
}

// eventSpec describes count events of one kind for the definitions test: on
// the day'th day from October 1st, under app in env at version, called name,
// with sampleRate and props.
type eventSpec struct {
	day        int
	app        string
	env        string
	version    string
	name       string
	sampleRate float64
	props      string
	count      int
}

// Props of crash_reported events for the definitions test.
const (
	platformCrash = `{"kind":"crash","source":"platform"}`
	watchdogHang  = `{"kind":"hang","source":"watchdog"}`
	crashNoSource = `{"kind":"crash"}`
	reportNoKind  = `{"source":"platform"}`
)

// definitionSpecs returns events under app, and one under otherApp, that
// exercise each rule of the scorecard's definitions, on eight days.
func definitionSpecs(app, otherApp string) []eventSpec {
	return []eventSpec{
		// Day 1, version 9.9.9: completed counts 3 + 1/0.5, and none for a
		// sample_rate of 0 or under 1e-200 in magnitude, 1e-250 and the
		// subnormal 1e-310, whose weight would be infinite; every other kind
		// of event is weighted too; beta tasks stay out of prod's rows; a
		// report without a source or a kind isn't counted.
		{1, app, "prod", "9.9.9", "task_completed", 1, "", 3},
		{1, app, "prod", "9.9.9", "task_completed", 0.5, "", 1},
		{1, app, "prod", "9.9.9", "task_completed", 0, "", 1},
		{1, app, "prod", "9.9.9", "task_completed", 1e-250, "", 1},
		{1, app, "prod", "9.9.9", "task_completed", 1e-310, "", 1},
		{1, app, "beta", "9.9.9", "task_completed", 1, "", 4},
		{1, app, "prod", "9.9.9", "task_missed", 0.5, "", 1},
		{1, app, "prod", "9.9.9", "alert_raised", 1, "", 1},
		{1, app, "prod", "9.9.9", "alert_raised", 0.5, "", 1},
		{1, app, "prod", "9.9.9", "alert_dismissed", 0.5, "", 1},
		{1, app, "prod", "9.9.9", "crash_reported", 1, platformCrash, 1},
		{1, app, "prod", "9.9.9", "crash_reported", 0.5, watchdogHang, 1},
		{1, app, "prod", "9.9.9", "crash_reported", 1, crashNoSource, 1},
		{1, app, "prod", "9.9.9", "crash_reported", 1, reportNoKind, 1},
		// Day 1, kept apart from 9.9.9's prod rows by the stability view's
		// join on version, env and app: another version with its own crash,
		// a crash in beta, and one under another app.
		{1, app, "prod", "9.9.8", "task_completed", 1, "", 2},
		{1, app, "prod", "9.9.8", "crash_reported", 1, platformCrash, 1},
		{1, app, "beta", "9.9.9", "crash_reported", 1, platformCrash, 1},
		{1, otherApp, "prod", "9.9.9", "crash_reported", 1, platformCrash, 1},
		// Day 2: a crash on a day with no completed task isn't counted.
		{2, app, "prod", "9.9.9", "crash_reported", 1, platformCrash, 1},
		// Day 3: only a missed task.
		{3, app, "prod", "9.9.9", "task_missed", 1, "", 1},
		// Day 4: only an alert.
		{4, app, "prod", "9.9.9", "alert_raised", 1, "", 1},
		// Day 5: only a completed task with a sample_rate of 0.
		{5, app, "prod", "9.9.9", "task_completed", 0, "", 1},
		// Days 6 and 7, version 9.9.6: a sample_rate of 1e300 weighs 1e-300,
		// so each rate it divides by reaches 1e300 in magnitude, which is
		// NULL. Day 6: completed 1e-300 against an alert, a platform crash
		// (2) and a watchdog hang; day 7: alerts 1e-300 against a dismissed
		// alert (2).
		{6, app, "prod", "9.9.6", "task_completed", 1e300, "", 1},
		{6, app, "prod", "9.9.6", "alert_raised", 1, "", 1},
		{6, app, "prod", "9.9.6", "crash_reported", 0.5, platformCrash, 1},
		{6, app, "prod", "9.9.6", "crash_reported", 1, watchdogHang, 1},
		{7, app, "prod", "9.9.6", "alert_raised", 1e300, "", 1},
		{7, app, "prod", "9.9.6", "alert_dismissed", 0.5, "", 1},
		// Day 8, version 9.9.6: a negative sample_rate weighs 1 / sample_rate,
		// -2 for -0.5, and one under 1e-200 in magnitude, -1e-250, counts for
		// none, so completed is 3 - 2 = 1.
		{8, app, "prod", "9.9.6", "task_completed", 1, "", 3},
		{8, app, "prod", "9.9.6", "task_completed", -0.5, "", 1},
		{8, app, "prod", "9.9.6", "task_completed", -1e-250, "", 1},
	}
}

// definitionRecords returns the records specs describe, from oct1.
func definitionRecords(t *testing.T, specs []eventSpec, oct1 time.Time) []ingest.Record {
	t.Helper()
	var records []ingest.Record
	for _, s := range specs {
		for range s.count {
			r := testRecord(0)
			r.App, r.Env, r.AppVersion = s.app, s.env, s.version
			r.ID, r.Name, r.SampleRate = newID(t), s.name, s.sampleRate
			r.EventTime = oct1.AddDate(0, 0, s.day-1)
			r.Props = json.RawMessage(s.props)
			r.IngestedAt = time.Now()
			records = append(records, r)
		}
	}
	return records
}

// boundaryRecords returns three completed tasks under app at version
// 9.9.7, on either side of midnight in UTC between October 1st and 2nd: at
// 23:30 on the 1st, which belongs to the 1st, and at 00:00 and 00:30 on the
// 2nd, which share the 2nd. Every other event is at midnight, so only these
// show that a day is grouped by the start of event_time's day in UTC.
func boundaryRecords(t *testing.T, app string, oct1 time.Time) []ingest.Record {
	t.Helper()
	var records []ingest.Record
	for _, at := range []time.Duration{23*time.Hour + 30*time.Minute, 24 * time.Hour, 24*time.Hour + 30*time.Minute} {
		r := testRecord(0)
		r.App, r.Env, r.AppVersion = app, "prod", "9.9.7"
		r.ID, r.Name, r.SampleRate = newID(t), "task_completed", 1
		r.EventTime = oct1.Add(at)
		r.IngestedAt = time.Now()
		records = append(records, r)
	}
	return records
}

// dayOf formats a view's day, with its time, so a day that doesn't start at
// midnight in UTC shows.
func dayOf(day time.Time) string {
	return day.UTC().Format(time.RFC3339)
}

// num formats a value of a view's rate or count, or NULL.
func num(v *float64) string {
	if v == nil {
		return "NULL"
	}
	return strconv.FormatFloat(*v, 'g', 6, 64)
}

func scanTasks(rows driver.Rows) (string, error) {
	var day time.Time
	var version string
	var completed, missed, missedRate *float64
	err := rows.Scan(&day, &version, &completed, &missed, &missedRate)
	return fmt.Sprintf("%s %s completed=%s missed=%s missed_rate=%s",
		dayOf(day), version, num(completed), num(missed), num(missedRate)), err
}

func scanAlerts(rows driver.Rows) (string, error) {
	var day time.Time
	var version string
	var completed, alerts, dismissed, per1000, dismissedRate *float64
	err := rows.Scan(&day, &version, &completed, &alerts, &dismissed, &per1000, &dismissedRate)
	return fmt.Sprintf("%s %s completed=%s alerts=%s dismissed=%s per_1000=%s dismissed_rate=%s",
		dayOf(day), version, num(completed), num(alerts), num(dismissed), num(per1000), num(dismissedRate)), err
}

func scanStability(rows driver.Rows) (string, error) {
	var day time.Time
	var version, source string
	var completed, crashes, hangs, crashFree, hangsPer1000 *float64
	err := rows.Scan(&day, &version, &source, &completed, &crashes, &hangs, &crashFree, &hangsPer1000)
	return fmt.Sprintf("%s %s %s completed=%s crashes=%s hangs=%s crash_free=%s hangs_per_1000=%s",
		dayOf(day), version, source, num(completed), num(crashes), num(hangs), num(crashFree), num(hangsPer1000)), err
}

// rate formats a ratio as num formats a view's value.
func rate(numerator, denominator float64) string {
	return strconv.FormatFloat(numerator/denominator, 'g', 6, 64)
}

// The views compute the scorecard's metrics, read as Grafana reads
// them: weights of 1 / sample_rate with 0, and a rate under 1e-200 in
// magnitude, counting for nothing, a negative rate weighing negative, env
// kept apart, NULL for a zero denominator and for a rate of 1e300 or more in
// magnitude, and the stability view's row per source for each day and
// version with completed tasks, counting no report without a source or a
// kind, nor one on a day without a completed task, nor one of another
// version, environment or app. A day is the start of event_time's day in UTC.
func TestScorecardViewsFollowTheDefinitions(t *testing.T) {
	sink := openTestSink(t)
	grafana := connect(t, grafanaUser, fetchSecret(t, secrets.ClickHouseGrafana))
	app := newApp()
	oct1 := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	records := append(definitionRecords(t, definitionSpecs(app, app+"_other"), oct1), boundaryRecords(t, app, oct1)...)
	if err := sink.Write(t.Context(), records); err != nil {
		t.Fatalf("Write: %v", err)
	}
	const (
		where = " WHERE app = ? AND env = 'prod' ORDER BY day, app_version"
		oct01 = "2026-10-01T00:00:00Z"
		oct02 = "2026-10-02T00:00:00Z"
		oct03 = "2026-10-03T00:00:00Z"
		oct04 = "2026-10-04T00:00:00Z"
		oct05 = "2026-10-05T00:00:00Z"
		oct06 = "2026-10-06T00:00:00Z"
		oct07 = "2026-10-07T00:00:00Z"
		oct08 = "2026-10-08T00:00:00Z"
	)
	tests := []struct {
		query  string
		format func(driver.Rows) (string, error)
		want   []string
	}{
		{
			"SELECT day, app_version, completed, missed, missed_rate FROM scorecard_tasks" + where,
			scanTasks,
			[]string{
				oct01 + " 9.9.7 completed=1 missed=0 missed_rate=0",
				oct01 + " 9.9.8 completed=2 missed=0 missed_rate=0",
				oct01 + " 9.9.9 completed=5 missed=2 missed_rate=" + rate(2, 7),
				oct02 + " 9.9.7 completed=2 missed=0 missed_rate=0",
				oct03 + " 9.9.9 completed=0 missed=1 missed_rate=1",
				oct05 + " 9.9.9 completed=0 missed=0 missed_rate=NULL",
				oct06 + " 9.9.6 completed=1e-300 missed=0 missed_rate=0",
				oct08 + " 9.9.6 completed=1 missed=0 missed_rate=0",
			},
		},
		{
			"SELECT day, app_version, completed, alerts, dismissed, alerts_per_1000_tasks, dismissed_rate FROM scorecard_alerts" + where,
			scanAlerts,
			[]string{
				oct01 + " 9.9.7 completed=1 alerts=0 dismissed=0 per_1000=0 dismissed_rate=NULL",
				oct01 + " 9.9.8 completed=2 alerts=0 dismissed=0 per_1000=0 dismissed_rate=NULL",
				oct01 + " 9.9.9 completed=5 alerts=3 dismissed=2 per_1000=600 dismissed_rate=" + rate(2, 3),
				oct02 + " 9.9.7 completed=2 alerts=0 dismissed=0 per_1000=0 dismissed_rate=NULL",
				oct04 + " 9.9.9 completed=0 alerts=1 dismissed=0 per_1000=NULL dismissed_rate=0",
				oct05 + " 9.9.9 completed=0 alerts=0 dismissed=0 per_1000=NULL dismissed_rate=NULL",
				// 1000 × 1 / 1e-300 is 1e303.
				oct06 + " 9.9.6 completed=1e-300 alerts=1 dismissed=0 per_1000=NULL dismissed_rate=0",
				// 2 / 1e-300 is 2e300.
				oct07 + " 9.9.6 completed=0 alerts=1e-300 dismissed=2 per_1000=NULL dismissed_rate=NULL",
				oct08 + " 9.9.6 completed=1 alerts=0 dismissed=0 per_1000=0 dismissed_rate=NULL",
			},
		},
		{
			"SELECT day, app_version, source, completed, crashes, hangs, crash_free_rate, hangs_per_1000_tasks FROM scorecard_stability" + where + ", source",
			scanStability,
			[]string{
				oct01 + " 9.9.7 platform completed=1 crashes=0 hangs=0 crash_free=1 hangs_per_1000=0",
				oct01 + " 9.9.7 watchdog completed=1 crashes=0 hangs=0 crash_free=1 hangs_per_1000=0",
				oct01 + " 9.9.8 platform completed=2 crashes=1 hangs=0 crash_free=0.5 hangs_per_1000=0",
				oct01 + " 9.9.8 watchdog completed=2 crashes=0 hangs=0 crash_free=1 hangs_per_1000=0",
				oct01 + " 9.9.9 platform completed=5 crashes=1 hangs=0 crash_free=0.8 hangs_per_1000=0",
				oct01 + " 9.9.9 watchdog completed=5 crashes=0 hangs=2 crash_free=1 hangs_per_1000=400",
				// 9.9.9's crash on the 2nd has no completed task of its version
				// that day, so it's in no row.
				oct02 + " 9.9.7 platform completed=2 crashes=0 hangs=0 crash_free=1 hangs_per_1000=0",
				oct02 + " 9.9.7 watchdog completed=2 crashes=0 hangs=0 crash_free=1 hangs_per_1000=0",
				oct05 + " 9.9.9 platform completed=0 crashes=0 hangs=0 crash_free=NULL hangs_per_1000=NULL",
				oct05 + " 9.9.9 watchdog completed=0 crashes=0 hangs=0 crash_free=NULL hangs_per_1000=NULL",
				// 1 - 2 / 1e-300 is -2e300, and 1000 × 1 / 1e-300 is 1e303.
				oct06 + " 9.9.6 platform completed=1e-300 crashes=2 hangs=0 crash_free=NULL hangs_per_1000=0",
				oct06 + " 9.9.6 watchdog completed=1e-300 crashes=0 hangs=1 crash_free=1 hangs_per_1000=NULL",
				oct08 + " 9.9.6 platform completed=1 crashes=0 hangs=0 crash_free=1 hangs_per_1000=0",
				oct08 + " 9.9.6 watchdog completed=1 crashes=0 hangs=0 crash_free=1 hangs_per_1000=0",
			},
		},
	}
	for _, tt := range tests {
		got := clickhousetest.QueryStrings(t, grafana, tt.format, tt.query, app)
		if !slices.Equal(got, tt.want) {
			t.Errorf("%s\ngot\n%s\nwant\n%s", tt.query, strings.Join(got, "\n"), strings.Join(tt.want, "\n"))
		}
	}
}

// A real ClickHouse's errors, which name the address and the database and
// quote the server's message, reach the sink's errors only as what's safe.
func TestSinkErrorsFromClickHouseHoldNoSecrets(t *testing.T) {
	host, port, err := net.SplitHostPort(cmp.Or(os.Getenv(envAddr), defaultAddr))
	if err != nil {
		t.Fatalf("%s: %v", envAddr, err)
	}
	const (
		wrongPassword = "wwwwwwwwwwwwwwwwwwww"
		missingDB     = "chtest_no_such_database"
	)
	tests := []struct {
		desc      string
		overrides map[string]string
		want      string
	}{
		{"wrong password", map[string]string{envPassword: wrongPassword}, "check ClickHouse: ping: server exception"},
		{"missing database", map[string]string{envDatabase: missingDB}, "check ClickHouse: "},
		{"nothing listening", map[string]string{envAddr: net.JoinHostPort(host, "1"), envTimeout: "5s"}, "check ClickHouse: ping: network dial failed"},
		{"another CA", map[string]string{envCACert: secretstest.NewCA(t).PEM}, "check ClickHouse: ping: ClickHouse's certificate isn't from the CA this command trusts"},
	}
	getenv := sinkEnv(t)
	held := []string{host, port, wrongPassword, missingDB, getenv(envPassword), "Authentication"}
	for _, tt := range tests {
		err := openError(t, envWith(getenv, tt.overrides))
		if err == nil || !strings.HasPrefix(err.Error(), tt.want) {
			// Redacted, as requireNoSecrets prints it: the error could hold the
			// real password.
			t.Errorf("%s: Open = %q, want an error starting %q", tt.desc, secretstest.Redact(fmt.Sprint(err), held), tt.want)
		}
		requireNoSecrets(t, err, held...)
	}
}

// The ClickHouse and Grafana containers hold no password, key or token in the
// environment docker exec gives their processes, which holds what docker
// inspect shows, and each holds at /run/secrets only its own folder of the
// secrets volume.
func TestContainersHoldOnlyTheirOwnSecrets(t *testing.T) {
	for _, service := range []string{"clickhouse", "grafana"} {
		secretstest.RequireOwnSecrets(t, newFetcher(), service)
	}
}

// openError opens a sink with getenv's settings and returns Open's error,
// closing the sink if it opened.
func openError(t *testing.T, getenv func(string) string) error {
	t.Helper()
	sink, err := Open(t.Context(), getenv)
	if err == nil {
		if closeErr := sink.Close(); closeErr != nil {
			t.Errorf("Close: %v", closeErr)
		}
	}
	return err
}
