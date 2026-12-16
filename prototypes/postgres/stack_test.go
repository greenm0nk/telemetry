//go:build postgresstack

// Tests of the Postgres prototype against its running stack, as
// prototypes/README.md starts it. The postgresstack tag is the request to run
// them, so a stack that isn't running fails them rather than skipping: a skip
// would print the same "ok" as a pass.
package postgres_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
	"github.com/greenm0nk/telemetry/prototypes/generator"
	"github.com/greenm0nk/telemetry/prototypes/grafana/grafanatest"
	"github.com/greenm0nk/telemetry/prototypes/ingest"
	"github.com/greenm0nk/telemetry/prototypes/postgres"
	"github.com/greenm0nk/telemetry/prototypes/secrets"
	"github.com/greenm0nk/telemetry/prototypes/secrets/secretstest"
)

// loginRole is a role the tests log in as: its name, and the secret that is
// its password, which the tests fetch from the Postgres container.
type loginRole struct {
	name   string
	secret secrets.Secret
}

var (
	// writerRole is the role the sink logs in as.
	writerRole = loginRole{postgres.WriterUser, secrets.PostgresWriter}
	// grafanaRole is Grafana's role, which its provisioned datasource logs in
	// as.
	grafanaRole = loginRole{"telemetry_grafana", secrets.PostgresGrafana}
)

// closeTimeout bounds closing a database connection as a test ends.
const closeTimeout = 10 * time.Second

// SQLSTATE codes the refusals below expect.
const (
	readOnlyTransaction   = "25006"
	insufficientPrivilege = "42501"
	invalidTextForType    = "22P02"
)

// sinkTestApp and sinkTestOtherApp are the apps the sink's tests write as, so
// their events never reach the dashboard, which shows demo's.
const (
	sinkTestApp      = "sink_test"
	sinkTestOtherApp = "sink_test_other"
)

// tolerance bounds how far a rate read from a view may be from the exact
// value: numeric division rounds to about 20 significant digits, and float64
// keeps about 16.
const tolerance = 1e-9

// pastDay is a fixed day before the generator's simulated week, for the tests
// that read a view's row by its day.
var pastDay = time.Date(2026, 10, 15, 0, 0, 0, 0, time.UTC)

const (
	// heldFor is how long a Write held up by the database waits before its
	// context is cancelled or its deadline passes.
	heldFor = 300 * time.Millisecond
	// giveUpWithin bounds how long such a Write takes to return, from its
	// start.
	giveUpWithin = 2 * time.Second
	// ownBoundEarly and ownBoundLate are how long before and after the sink's
	// own bound, postgres.QueryTimeout, a held-up Write whose caller set no
	// deadline may return: sooner, it gave up for another reason; later, its
	// bound didn't hold.
	ownBoundEarly = time.Second
	ownBoundLate  = 3 * time.Second
)

// connConfig returns the configuration that logs in as role, with its
// password fetched, built from parts as the sink's is.
func connConfig(t *testing.T, role loginRole) *pgx.ConnConfig {
	t.Helper()
	cfg, err := postgres.ConnConfig(role.name, fetchSecret(t, role.secret))
	if err != nil {
		t.Fatalf("connection settings for %s: %v", role.name, err)
	}
	return cfg
}

// openSink opens the Postgres sink as the command does, with the writer's
// password fetched, and closes it when the test ends.
func openSink(t *testing.T) *postgres.Sink {
	t.Helper()
	requireCurrentInitdb(t, writerRole)
	getenv, err := newFetcher().Getenv(t.Context(), os.Getenv, secrets.PostgresWriter)
	if err != nil {
		t.Fatalf("%v", err)
	}
	sink, err := postgres.Open(t.Context(), getenv)
	if err != nil {
		t.Fatalf("open the sink: %v", err)
	}
	t.Cleanup(func() {
		if err := sink.Close(); err != nil {
			t.Errorf("close the sink: %v", err)
		}
	})
	return sink
}

// connect connects as role, and closes the connection when the test ends.
func connect(t *testing.T, role loginRole) *pgx.Conn {
	t.Helper()
	requireCurrentInitdb(t, role)
	conn, err := pgx.ConnectConfig(t.Context(), connConfig(t, role))
	if err != nil {
		t.Fatalf("connect as %s: %v", role.name, err)
	}
	t.Cleanup(func() { closeConn(t, conn, role) })
	return conn
}

// closeConn closes conn, made as role, on a context of its own: t.Context()
// is cancelled before cleanups run, and a close on a cancelled context skips
// the clean close, the exit message to Postgres.
func closeConn(t *testing.T, conn *pgx.Conn, role loginRole) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
	defer cancel()
	if err := conn.Close(ctx); err != nil {
		t.Errorf("close the connection as %s: %v", role.name, err)
	}
}

// newTasks returns n completed task records for appVersion of
// sinkTestApp, each with a new id, on today's date.
func newTasks(t *testing.T, appVersion string, n int) []ingest.Record {
	t.Helper()
	today := time.Now().UTC().Truncate(24 * time.Hour)
	records := make([]ingest.Record, n)
	for i := range records {
		records[i] = newEvent(t, appVersion, "task_completed", today)
	}
	return records
}

// newEvent returns a record of the essential event name for appVersion of
// sinkTestApp, tenant 0, in production, at eventTime, with a new id and a
// sample rate of 1.
func newEvent(t *testing.T, appVersion, name string, eventTime time.Time) ingest.Record {
	t.Helper()
	now := time.Now().UTC()
	var random [10]byte
	if _, err := rand.Read(random[:]); err != nil {
		t.Fatalf("random id bits: %v", err)
	}
	return ingest.Record{
		Header: envelope.Header{
			EnvelopeVersion: envelope.Version,
			App:             sinkTestApp,
			AppVersion:      appVersion,
			Build:           "1",
			Env:             "prod",
			Platform:        "android",
			OSMajor:         15,
			DeviceTier:      "mid",
			NetworkType:     "wifi",
			Tenant:          "0",
			Subject:         envelope.Subject{Mode: "none"},
			Consent:         envelope.Consent{PolicyVersion: 1, Categories: []string{"essential"}},
			SentAt:          now,
			SDKVersion:      "0.1.0",
		},
		Event: envelope.Event{
			ID:            envelope.NewEventID(now, random).String(),
			Name:          name,
			SchemaVersion: 1,
			EventTime:     eventTime,
			Category:      "essential",
			SampleRate:    1,
		},
		IngestedAt: now,
	}
}

// newCrashReport returns a crash_reported record for appVersion of
// sinkTestApp at eventTime, in the diagnostics category, with props, as the
// registry in prototypes/ingest allows them.
func newCrashReport(t *testing.T, appVersion string, eventTime time.Time, props string) ingest.Record {
	t.Helper()
	r := newEvent(t, appVersion, "crash_reported", eventTime)
	r.Category = "diagnostics"
	r.Consent.Categories = []string{"essential", "diagnostics"}
	r.Props = json.RawMessage(props)
	return r
}

// completedTasks returns the completed tasks the scorecard's
// view counts for appVersion of app, over every day, read on conn, Grafana's
// role's connection.
func completedTasks(t *testing.T, conn *pgx.Conn, app, appVersion string) float64 {
	t.Helper()
	var completed float64
	err := conn.QueryRow(t.Context(),
		"SELECT coalesce(sum(completed), 0) FROM telemetry.scorecard_tasks WHERE app = $1 AND app_version = $2",
		app, appVersion).Scan(&completed)
	if err != nil {
		t.Fatalf("count the tasks of %s %s: %v", app, appVersion, err)
	}
	return completed
}

// The same batch written twice, as after the service restarts and a client
// re-sends it, is stored once. The count is read the way Grafana reads it,
// through the scorecard's view.
func TestSinkStoresARepeatedBatchOnce(t *testing.T) {
	sink := openSink(t)
	appVersion := "test-" + randomSuffix(t)
	records := newTasks(t, appVersion, 3)
	for i := range 2 {
		if err := sink.Write(t.Context(), records); err != nil {
			t.Fatalf("write %d: %v", i+1, err)
		}
	}
	completed := completedTasks(t, connect(t, grafanaRole), sinkTestApp, appVersion)
	if completed != float64(len(records)) {
		t.Errorf("the view counts %v tasks, want %d: each event once", completed, len(records))
	}
}

// A Write the database holds up, waiting on another transaction's insert of
// the same event, returns soon after its context is cancelled, and once its
// deadline passes, saying which. Once the other transaction rolls back, the
// client's retry stores the event once.
func TestWriteGivesUpWhenHeldUpAndItsRetryStoresOnce(t *testing.T) {
	sink := openSink(t)
	records := newTasks(t, "test-"+randomSuffix(t), 1)
	blocker := holdEvent(t, &records[0])

	cancelled, cancel := context.WithCancel(t.Context())
	timer := time.AfterFunc(heldFor, cancel)
	elapsed, err := timedWrite(cancelled, sink, records)
	timer.Stop()
	cancel()
	requireGaveUp(t, elapsed, err, context.Canceled, "insert events: cancelled")

	timed, cancelTimed := context.WithTimeout(t.Context(), heldFor)
	elapsed, err = timedWrite(timed, sink, records)
	cancelTimed()
	requireGaveUp(t, elapsed, err, context.DeadlineExceeded, "insert events: timed out")

	if err := blocker.Rollback(t.Context()); err != nil {
		t.Fatalf("roll back the insert holding the event: %v", err)
	}
	if err := sink.Write(t.Context(), records); err != nil {
		t.Fatalf("retry: %v", err)
	}
	// pgx asks the server to cancel an abandoned write's insert, but one it
	// missed would run once the rollback frees it: the key still stores the
	// event once.
	if got := completedTasks(t, connect(t, grafanaRole), sinkTestApp, records[0].AppVersion); got != 1 {
		t.Errorf("the view counts %v tasks, want 1: the event once", got)
	}
}

// holdEvent inserts record, as the sink does, in a transaction it leaves open
// on a connection of its own as the writer, so another insert of the event
// waits until the transaction ends. Closing the connection as the test ends
// rolls it back if the test hasn't.
func holdEvent(t *testing.T, record *ingest.Record) pgx.Tx {
	t.Helper()
	tx, err := connect(t, writerRole).Begin(t.Context())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec(t.Context(), postgres.InsertEvent, postgres.EventArgs(record)...); err != nil {
		t.Fatalf("insert the event to hold: %v", err)
	}
	return tx
}

// timedWrite writes records through sink and returns how long it took, and
// its error.
func timedWrite(ctx context.Context, sink *postgres.Sink, records []ingest.Record) (time.Duration, error) {
	start := time.Now()
	err := sink.Write(ctx, records)
	return time.Since(start), err
}

// requireGaveUp fails the test unless a held-up Write returned within
// giveUpWithin, with an error that wraps want and reads wantText.
func requireGaveUp(t *testing.T, elapsed time.Duration, err, want error, wantText string) {
	t.Helper()
	requireWriteError(t, err, want, wantText)
	if elapsed > giveUpWithin {
		t.Errorf("Write took %v, want under %v: it was held up for %v", elapsed, giveUpWithin, heldFor)
	}
}

// requireWriteError fails the test unless a Write's err wraps want and reads
// wantText.
func requireWriteError(t *testing.T, err, want error, wantText string) {
	t.Helper()
	if !errors.Is(err, want) || err.Error() != wantText {
		t.Errorf("Write = %v, want %q, wrapping %v", err, wantText, want)
	}
}

// A Write the database holds up gives up on its own once the sink's bound,
// postgres.QueryTimeout, passes, though its caller's context has no deadline,
// so a stuck write can't hold up every batch behind it.
func TestWriteGivesUpOnItsOwnBound(t *testing.T) {
	sink := openSink(t)
	records := newTasks(t, "test-"+randomSuffix(t), 1)
	blocker := holdEvent(t, &records[0])

	// On a goroutine of its own, so a Write that lost its bound fails the test
	// soon after the bound instead of holding it until go test's timeout. The
	// test's context, cancelled as the test ends, ends such a Write then.
	ctx := t.Context()
	start := time.Now()
	written := make(chan error, 1)
	go func() { written <- sink.Write(ctx, records) }()
	select {
	case err := <-written:
		elapsed := time.Since(start)
		requireWriteError(t, err, context.DeadlineExceeded, "insert events: timed out")
		if elapsed < postgres.QueryTimeout-ownBoundEarly {
			t.Errorf("Write took %v, want about %v: it gave up before its own bound", elapsed, postgres.QueryTimeout)
		}
	case <-time.After(postgres.QueryTimeout + ownBoundLate):
		t.Fatalf("Write still held up after %v, want it to give up after its bound, %v",
			postgres.QueryTimeout+ownBoundLate, postgres.QueryTimeout)
	}

	if err := blocker.Rollback(t.Context()); err != nil {
		t.Fatalf("roll back the insert holding the event: %v", err)
	}
	// The retry stores the event, so a run leaves the same events whether or
	// not Postgres ran the abandoned insert once the rollback freed it.
	if err := sink.Write(t.Context(), records); err != nil {
		t.Fatalf("retry: %v", err)
	}
}

// The primary key is an id within its tenant and app, so one id under two
// tenants and two apps is three events, each stored.
func TestTheKeyIsScopedByTenantAndApp(t *testing.T) {
	sink := openSink(t)
	appVersion := "test-" + randomSuffix(t)
	first := newTasks(t, appVersion, 1)[0]
	otherTenant, otherApp := first, first
	otherTenant.Tenant = "1"
	otherApp.App = sinkTestOtherApp
	if err := sink.Write(t.Context(), []ingest.Record{first, otherTenant, otherApp}); err != nil {
		t.Fatalf("write: %v", err)
	}
	conn := connect(t, grafanaRole)
	// The view sums over tenants, so sinkTestApp's two count together.
	if got := completedTasks(t, conn, sinkTestApp, appVersion); got != 2 {
		t.Errorf("the view counts %v tasks for %s, want 2: one for each tenant", got, sinkTestApp)
	}
	if got := completedTasks(t, conn, sinkTestOtherApp, appVersion); got != 1 {
		t.Errorf("the view counts %v tasks for %s, want 1", got, sinkTestOtherApp)
	}
}

// A write the database refuses fails with the SQLSTATE code, and its error
// holds neither the value refused nor any connection setting. The test prints
// the error only redacted, as the ClickHouse tests do: it could hold the
// writer's real password.
func TestSinkErrorsHoldNoValueOrConnectionDetail(t *testing.T) {
	sink := openSink(t)
	records := newTasks(t, "test-"+randomSuffix(t), 1)
	badID := "not-a-uuid-" + randomSuffix(t)
	records[0].ID = badID
	cfg := connConfig(t, writerRole)
	held := []string{badID, cfg.Password, cfg.User, cfg.Host, cfg.Database}
	err := sink.Write(t.Context(), records)
	text := secretstest.Redact(fmt.Sprint(err), held)
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != invalidTextForType {
		t.Fatalf("Write with an id that isn't a UUID = %s, want SQLSTATE %s", text, invalidTextForType)
	}
	if !strings.Contains(err.Error(), "SQLSTATE "+invalidTextForType) {
		t.Errorf("error %q doesn't name the SQLSTATE", text)
	}
	for i, secret := range held {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error %q holds secret %d, counting from 0 through the id refused, the password, the user, the host and the database", text, i)
		}
	}
}

// A batch is stored all or none: one event the database refuses fails the
// whole batch, and the good event before it isn't stored either.
func TestSinkStoresABatchAllOrNone(t *testing.T) {
	sink := openSink(t)
	appVersion := "test-" + randomSuffix(t)
	records := newTasks(t, appVersion, 2)
	records[1].ID = "not-a-uuid-" + randomSuffix(t)
	err := sink.Write(t.Context(), records)
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != invalidTextForType {
		t.Fatalf("Write of a good task and one whose id isn't a UUID = %v, want SQLSTATE %s", err, invalidTextForType)
	}
	if got := completedTasks(t, connect(t, grafanaRole), sinkTestApp, appVersion); got != 0 {
		t.Errorf("the view counts %v tasks for the failed batch, want 0", got)
	}
}

// The views compute each metric exactly from crafted days of events, read as
// Grafana reads them: one app version whose weighted counts all differ from
// its counts of events, one whose tasks all count for none, and one with
// tasks and no crash report.
func TestViewsComputeEachMetric(t *testing.T) {
	sink := openSink(t)
	sampled, noneCompleted, noReports := "test-"+randomSuffix(t), "test-"+randomSuffix(t), "test-"+randomSuffix(t)
	day := pastDay
	records := slices.Concat(metricEvents(t, sampled, day), []ingest.Record{
		withSampleRate(newEvent(t, noneCompleted, "task_completed", day), 0),
		withSampleRate(newEvent(t, noneCompleted, "task_completed", day), 0),
		newEvent(t, noReports, "task_completed", day),
		newEvent(t, noReports, "task_completed", day),
	})
	if err := sink.Write(t.Context(), records); err != nil {
		t.Fatalf("write: %v", err)
	}
	conn := connect(t, grafanaRole)
	// A session zone far from UTC, so a day taken in the session's zone rather
	// than in UTC puts the events on other days.
	if _, err := conn.Exec(t.Context(), "SET TIME ZONE 'Pacific/Kiritimati'"); err != nil {
		t.Fatalf("set the session's time zone: %v", err)
	}

	// metricEvents' weighted counts: completed 7, missed 3, alerts 4,
	// dismissed 2; crash reports from the platform, 1 crash and 2 hangs, and from
	// the watchdog, 1 crash and 1 hang. Unweighted, each rate below would be
	// another: missed_rate 2 / 7, alerts_per_1000_tasks 600,
	// dismissed_rate 1 / 3, crash_free_rate 0.8 and hangs_per_1000_tasks
	// 200 for each source.
	row := viewRow{appVersion: sampled, day: day}
	requireMetrics(t, conn, "scorecard_tasks", row,
		// missed / (completed + missed) = 3 / (7 + 3)
		metric{"completed", 7}, metric{"missed", 3}, metric{"missed_rate", 0.3})
	requireMetrics(t, conn, "scorecard_alerts", row,
		// 1,000 x alerts / completed = 1,000 x 4 / 7; dismissed / alerts = 2 / 4
		metric{"alerts", 4}, metric{"dismissed", 2},
		metric{"alerts_per_1000_tasks", 1000 * 4.0 / 7}, metric{"dismissed_rate", 0.5})
	row.source = "platform"
	requireMetrics(t, conn, "scorecard_stability", row,
		// 1 - crashes / completed = 1 - 1 / 7; 1,000 x hangs / completed = 1,000 x 2 / 7
		metric{"crashes", 1}, metric{"hangs", 2},
		metric{"crash_free_rate", 1 - 1.0/7}, metric{"hangs_per_1000_tasks", 1000 * 2.0 / 7})
	row.source = "watchdog"
	requireMetrics(t, conn, "scorecard_stability", row,
		// 1 - 1 / 7; 1,000 x 1 / 7
		metric{"crashes", 1}, metric{"hangs", 1},
		metric{"crash_free_rate", 1 - 1.0/7}, metric{"hangs_per_1000_tasks", 1000 * 1.0 / 7})

	// Two tasks at a sample rate of 0: completed and missed are 0, so each
	// rate has nothing to divide by, alerts included.
	row = viewRow{appVersion: noneCompleted, day: day}
	requireMetrics(t, conn, "scorecard_tasks", row, metric{"completed", 0}, metric{"missed", 0})
	requireNulls(t, conn, "scorecard_tasks", row, "missed_rate")
	requireNulls(t, conn, "scorecard_alerts", row, "alerts_per_1000_tasks", "dismissed_rate")
	for _, source := range []string{"platform", "watchdog"} {
		row.source = source
		requireNulls(t, conn, "scorecard_stability", row, "crash_free_rate", "hangs_per_1000_tasks")
	}

	// Two tasks and no crash report: each source still has a row, with
	// none: 1 - 0 / 2 and 1,000 x 0 / 2.
	row = viewRow{appVersion: noReports, day: day}
	for _, source := range []string{"platform", "watchdog"} {
		row.source = source
		requireMetrics(t, conn, "scorecard_stability", row,
			metric{"crashes", 0}, metric{"hangs", 0}, metric{"crash_free_rate", 1}, metric{"hangs_per_1000_tasks", 0})
	}
}

// metricEvents returns a day of events for appVersion, on day, whose metrics
// TestViewsComputeEachMetric knows. Each event name has a sampled event, so
// each weighted count differs from its count of events:
//   - completed tasks: 3 at a sample rate of 1, one of them at
//     23:30, the end of the UTC day; one at 0.25, which counts for 4; and one
//     at 0, which counts for none: 1 + 1 + 1 + 4 + 0 = 7, from 5 events;
//   - missed tasks: one at 1 and one at 0.5, 1 + 2 = 3, from 2;
//   - alerts raised: two at 1 and one at 0.5, 1 + 1 + 2 = 4, from 3;
//   - dismissed alerts: one at 0.5, 2, from 1;
//   - crash reports, each at 1 but one: a crash from the platform; a hang
//     from the platform at 0.5, which counts for 2; a hang and a crash from
//     the watchdog; and a crash with no source, which neither source counts.
func metricEvents(t *testing.T, appVersion string, day time.Time) []ingest.Record {
	t.Helper()
	event := func(name string) ingest.Record { return newEvent(t, appVersion, name, day) }
	report := func(props string) ingest.Record { return newCrashReport(t, appVersion, day, props) }
	return []ingest.Record{
		event("task_completed"),
		event("task_completed"),
		newEvent(t, appVersion, "task_completed", day.Add(23*time.Hour+30*time.Minute)),
		withSampleRate(event("task_completed"), 0.25),
		withSampleRate(event("task_completed"), 0),
		event("task_missed"),
		withSampleRate(event("task_missed"), 0.5),
		event("alert_raised"),
		event("alert_raised"),
		withSampleRate(event("alert_raised"), 0.5),
		withSampleRate(event("alert_dismissed"), 0.5),
		report(`{"kind":"crash","source":"platform"}`),
		withSampleRate(report(`{"kind":"hang","source":"platform"}`), 0.5),
		report(`{"kind":"hang","source":"watchdog"}`),
		report(`{"kind":"crash","source":"watchdog"}`),
		report(`{"kind":"crash"}`),
	}
}

// withSampleRate returns r with its sample rate set to sampleRate.
func withSampleRate(r ingest.Record, sampleRate float64) ingest.Record {
	r.SampleRate = sampleRate
	return r
}

// viewRow names one row of a scorecard view for sinkTestApp in production:
// its app version and day, and for the stability view, its source.
type viewRow struct {
	appVersion string
	day        time.Time
	source     string
}

// metric is one of a view's columns and the value it should hold.
type metric struct {
	column string
	want   float64
}

// requireMetrics fails the test unless view's row holds each metric's value,
// within tolerance.
func requireMetrics(t *testing.T, conn *pgx.Conn, view string, row viewRow, metrics ...metric) {
	t.Helper()
	columns := make([]string, len(metrics))
	got := make([]float64, len(metrics))
	dest := make([]any, len(metrics))
	for i, m := range metrics {
		columns[i] = m.column
		dest[i] = &got[i]
	}
	query, args := viewQuery(view, row, columns)
	if err := conn.QueryRow(t.Context(), query, args...).Scan(dest...); err != nil {
		t.Fatalf("%s, for %v: %v", query, args, err)
	}
	for i, m := range metrics {
		if math.Abs(got[i]-m.want) > tolerance {
			t.Errorf("%s %s, for %v: %v, want %v", view, m.column, args, got[i], m.want)
		}
	}
}

// requireNulls fails the test unless each of columns is NULL in view's row.
func requireNulls(t *testing.T, conn *pgx.Conn, view string, row viewRow, columns ...string) {
	t.Helper()
	got := make([]*float64, len(columns))
	dest := make([]any, len(columns))
	for i := range got {
		dest[i] = &got[i]
	}
	query, args := viewQuery(view, row, columns)
	if err := conn.QueryRow(t.Context(), query, args...).Scan(dest...); err != nil {
		t.Fatalf("%s, for %v: %v", query, args, err)
	}
	for i, column := range columns {
		if got[i] != nil {
			t.Errorf("%s %s, for %v: %v, want NULL", view, column, args, *got[i])
		}
	}
}

// viewQuery returns the query of columns in view's row, and its arguments.
func viewQuery(view string, row viewRow, columns []string) (string, []any) {
	query := "SELECT " + strings.Join(columns, ", ") + " FROM telemetry." + view +
		" WHERE app = $1 AND env = 'prod' AND app_version = $2 AND day = $3"
	args := []any{sinkTestApp, row.appVersion, row.day}
	if row.source != "" {
		query += " AND source = $4"
		args = append(args, row.source)
	}
	return query, args
}

// A crash report on a day and version with no completed task has
// nothing to be a rate of, so the stability view has no row for that day and
// version, as 03-scorecard.sql says. A task completed the next day
// gives that day its rows, without the report.
func TestCrashReportWithoutTasksHasNoStabilityRow(t *testing.T) {
	sink := openSink(t)
	appVersion := "test-" + randomSuffix(t)
	nextDay := pastDay.AddDate(0, 0, 1)
	records := []ingest.Record{
		newCrashReport(t, appVersion, pastDay, `{"kind":"crash","source":"platform"}`),
		newEvent(t, appVersion, "task_completed", nextDay),
	}
	if err := sink.Write(t.Context(), records); err != nil {
		t.Fatalf("write: %v", err)
	}
	conn := connect(t, grafanaRole)
	var rows int
	err := conn.QueryRow(t.Context(),
		"SELECT count(*) FROM telemetry.scorecard_stability WHERE app = $1 AND app_version = $2 AND day = $3",
		sinkTestApp, appVersion, pastDay).Scan(&rows)
	if err != nil {
		t.Fatalf("count the stability rows of %s: %v", appVersion, err)
	}
	if rows != 0 {
		t.Errorf("scorecard_stability has %d rows for %s on %s, a day with a crash report and no completed task, want none",
			rows, appVersion, pastDay.Format(time.DateOnly))
	}
	requireMetrics(t, conn, "scorecard_stability", viewRow{appVersion: appVersion, day: nextDay, source: "platform"},
		metric{"crashes", 0}, metric{"crash_free_rate", 1})
}

// Extreme values fail neither a write nor a view, nor Grafana's read of it: a
// subnormal sample rate, whose weight overflows double precision, which the
// service refuses but a row written to the table another way can hold, and
// each integer past 32 bits, which the service accepts.
func TestExtremeValuesFailNeitherAWriteNorAView(t *testing.T) {
	sink := openSink(t)
	tinyVersion := "test-" + randomSuffix(t)
	tinyRate := newTasks(t, tinyVersion, 1)
	tinyRate[0].SampleRate = 1e-310
	if err := sink.Write(t.Context(), tinyRate); err != nil {
		t.Fatalf("write a task with sample rate 1e-310: %v", err)
	}
	requireBigIntsStored(t, sink)
	conn := connect(t, grafanaRole)
	// Exec reads every row the query returns and decodes none, so each metric
	// is computed, and no value has to fit a float64.
	for _, query := range []string{
		"SELECT completed, missed_rate FROM telemetry.scorecard_tasks WHERE app = $1 AND app_version = $2",
		"SELECT alerts_per_1000_tasks, dismissed_rate FROM telemetry.scorecard_alerts WHERE app = $1 AND app_version = $2",
		"SELECT crash_free_rate, hangs_per_1000_tasks FROM telemetry.scorecard_stability WHERE app = $1 AND app_version = $2",
	} {
		if _, err := conn.Exec(t.Context(), query, sinkTestApp, tinyVersion); err != nil {
			t.Errorf("%s: %v", query, err)
		}
	}
	// A rate so small its weight couldn't be shown counts for none.
	if got := completedTasks(t, conn, sinkTestApp, tinyVersion); got != 0 {
		t.Errorf("the view counts %v tasks at sample rate 1e-310, want 0", got)
	}
	// Grafana reads each value as a float64, and fails the query on one beyond
	// its range.
	if got := grafanaCompleted(t, viewerClient(t), tinyVersion); got != 0 {
		t.Errorf("Grafana reads %v tasks at sample rate 1e-310, want 0", got)
	}
}

// grafanaCompleted returns the completed tasks Grafana reads, asked through
// client, in scorecard_tasks' row for appVersion of sinkTestApp,
// failing the test if Grafana's query fails.
func grafanaCompleted(t *testing.T, client *http.Client, appVersion string) float64 {
	t.Helper()
	sql := "SELECT completed FROM telemetry.scorecard_tasks WHERE app = '" + sinkTestApp +
		"' AND app_version = '" + appVersion + "'"
	var resp queryResponse
	postJSON(t, client, grafanaURL+"/api/ds/query", datasourceQuery(t, sql), &resp)
	value := firstValue(t, resp, "A", "completed")
	completed, ok := value.(float64)
	if !ok {
		t.Fatalf("Grafana reads completed for %s as %v, want a number", appVersion, value)
	}
	return completed
}

// The weight guard's threshold is 1e-200, as 03-scorecard.sql sets it: a
// sample rate just under it in magnitude, of either sign, counts for none, and
// one just over it weighs 1 / sample_rate, read through Grafana with no error.
// A looser threshold, such as float64's smallest normal, would let a count's
// weights sum past float64's range again; a stricter one would drop events
// whose weight Grafana can show.
func TestWeightGuardHoldsAt1e200(t *testing.T) {
	sink := openSink(t)
	// Each in a version of its own: weights of 1e201 and -1e201 in one sum
	// would cancel, and pass under a looser threshold.
	tasks := []struct {
		appVersion       string
		sampleRate, want float64
	}{
		{"test-" + randomSuffix(t), 1e-201, 0},
		{"test-" + randomSuffix(t), -1e-201, 0},
		{"test-" + randomSuffix(t), 1e-199, 1e199},
	}
	records := make([]ingest.Record, len(tasks))
	for i, c := range tasks {
		records[i] = withSampleRate(newEvent(t, c.appVersion, "task_completed", pastDay), c.sampleRate)
	}
	if err := sink.Write(t.Context(), records); err != nil {
		t.Fatalf("write: %v", err)
	}
	client := viewerClient(t)
	for _, c := range tasks {
		// Relative, since numeric's quotient and float64 each round 1e199; a
		// want of 0 must be exact.
		if got := grafanaCompleted(t, client, c.appVersion); math.Abs(got-c.want) > tolerance*c.want {
			t.Errorf("Grafana reads %v tasks at sample rate %v, want %v", got, c.sampleRate, c.want)
		}
	}
}

// requireBigIntsStored fails the test unless sink stores a task with each
// integer field the service accepts as 64 bits set past 32 bits, one write
// each.
func requireBigIntsStored(t *testing.T, sink *postgres.Sink) {
	t.Helper()
	appVersion := "test-" + randomSuffix(t)
	columns := []struct {
		name string
		set  func(r *ingest.Record)
	}{
		{"os_major", func(r *ingest.Record) { r.OSMajor = 3_000_000_000 }},
		{"schema_version", func(r *ingest.Record) { r.SchemaVersion = 3_000_000_000 }},
		{"consent_policy_version", func(r *ingest.Record) { r.Consent.PolicyVersion = 3_000_000_000 }},
	}
	for _, c := range columns {
		records := newTasks(t, appVersion, 1)
		c.set(&records[0])
		if err := sink.Write(t.Context(), records); err != nil {
			t.Errorf("write a task with %s 3000000000: %v", c.name, err)
		}
	}
}

// A sample rate so large that a rate's magnitude reaches 1e300 leaves that
// rate empty, a gap, instead of failing Grafana's whole query: Grafana reads
// each value as a float64, and fails on one beyond its range, about 1.8e308.
// Each rate is read as a panel reads it, through Grafana signed in as viewer.
func TestHugeRatesAreGapsInGrafana(t *testing.T) {
	sink := openSink(t)
	perTask, dismissed, missed := "test-"+randomSuffix(t), "test-"+randomSuffix(t), "test-"+randomSuffix(t)
	event := func(appVersion, name string, sampleRate float64) ingest.Record {
		return withSampleRate(newEvent(t, appVersion, name, pastDay), sampleRate)
	}
	report := func(props string) ingest.Record { return newCrashReport(t, perTask, pastDay, props) }
	records := []ingest.Record{
		// One completed task that counts for 1e-306, against reports at a
		// sample rate of 1: alerts_per_1000_tasks and, for each source,
		// hangs_per_1000_tasks are 1e309, and crash_free_rate 1 - 1e306.
		event(perTask, "task_completed", 1e306),
		event(perTask, "alert_raised", 1),
		report(`{"kind":"hang","source":"platform"}`),
		report(`{"kind":"hang","source":"watchdog"}`),
		report(`{"kind":"crash","source":"platform"}`),
		report(`{"kind":"crash","source":"watchdog"}`),
		// A dismissed alert that counts for 1,000 against an alert that counts for
		// 1e-306: dismissed_rate is 1e309. In a version of its own, since an
		// alert at a sample rate of 1 would bring it down to about 1,000.
		event(dismissed, "alert_dismissed", 1e-3),
		event(dismissed, "alert_raised", 1e306),
		// completed 1 and missed -1 + 1e-306, so missed_rate is about -1e306:
		// only a negative sample rate, which the service refuses but a row
		// written to the table another way can hold, brings the share's
		// denominator that near 0.
		event(missed, "task_completed", 1),
		event(missed, "task_missed", -1),
		event(missed, "task_missed", 1e306),
	}
	if err := sink.Write(t.Context(), records); err != nil {
		t.Fatalf("write: %v", err)
	}
	client := viewerClient(t)
	requireGrafanaNulls(t, client, "scorecard_alerts", perTask, "alerts_per_1000_tasks")
	requireGrafanaNulls(t, client, "scorecard_stability", perTask, "crash_free_rate", "hangs_per_1000_tasks")
	requireGrafanaNulls(t, client, "scorecard_alerts", dismissed, "dismissed_rate")
	requireGrafanaNulls(t, client, "scorecard_tasks", missed, "missed_rate")
}

// requireGrafanaNulls fails the test unless Grafana, asked through client for
// columns of view's rows for appVersion of sinkTestApp on pastDay, answers
// with no error, at least one row, and NULL in each of columns in every row.
func requireGrafanaNulls(t *testing.T, client *http.Client, view, appVersion string, columns ...string) {
	t.Helper()
	sql := "SELECT " + strings.Join(columns, ", ") + " FROM telemetry." + view +
		" WHERE app = '" + sinkTestApp + "' AND app_version = '" + appVersion +
		"' AND day = '" + pastDay.Format(time.RFC3339) + "'"
	var resp queryResponse
	postJSON(t, client, grafanaURL+"/api/ds/query", datasourceQuery(t, sql), &resp)
	for _, column := range columns {
		values := fieldValues(t, resp, "A", column)
		if len(values) == 0 {
			t.Errorf("%s %s for %s: no rows", view, column, appVersion)
		}
		if i := slices.IndexFunc(values, func(v any) bool { return v != nil }); i >= 0 {
			t.Errorf("%s %s for %s: Grafana reads %v, want NULL", view, column, appVersion, values[i])
		}
	}
}

// Postgres refuses a NUL character in text, which the service accepts in any
// header string or category, so the sink replaces it, and the batch is stored
// instead of failing on every retry.
func TestSinkStoresTextWithNUL(t *testing.T) {
	sink := openSink(t)
	records := newTasks(t, "test-"+randomSuffix(t), 1)
	records[0].Build = "1\x00"
	records[0].Category = "essential\x00"
	records[0].Consent.Categories = []string{"essential\x00"}
	if err := sink.Write(t.Context(), records); err != nil {
		t.Fatalf("write a task with NUL in its build and categories: %v", err)
	}
	if got := completedTasks(t, connect(t, grafanaRole), sinkTestApp, records[0].AppVersion); got != 1 {
		t.Errorf("the view counts %v tasks, want 1", got)
	}
}

// Grafana's role can't write, nor read the staging table. Its sessions are
// read-only by default; with that turned off, the missing grants still refuse,
// large objects included.
func TestGrafanaRoleCannotWrite(t *testing.T) {
	conn := connect(t, grafanaRole)
	// requireRefused rolls back each statement, so one that a grant this test
	// exists to catch let through, the TRUNCATE included, changes no row.
	writes := []string{
		"INSERT INTO telemetry.events (tenant, app, id) VALUES ('0', 'x', gen_random_uuid())",
		"UPDATE telemetry.events SET env = 'x' WHERE false",
		"DELETE FROM telemetry.events WHERE false",
		"TRUNCATE telemetry.events",
		"CREATE TABLE telemetry.grafana_test (x int)",
		"CREATE TABLE public.grafana_test (x int)",
		"CREATE TEMPORARY TABLE grafana_test (x int)",
		"CREATE VIEW telemetry.grafana_test AS SELECT 1",
	}
	requireRefused(t, conn, readOnlyTransaction, writes...)
	if _, err := conn.Exec(t.Context(), "SET default_transaction_read_only = off"); err != nil {
		t.Fatalf("turn off the read-only default: %v", err)
	}
	requireRefused(t, conn, insufficientPrivilege, writes...)
	requireRefused(t, conn, insufficientPrivilege,
		"SELECT count(*) FROM telemetry.events",
		"SELECT count(*) FROM telemetry.weighted_events",
	)
	// Not among writes: Postgres checks the right to run a function before the
	// read-only default, so these fail with 42501 in either phase.
	requireRefused(t, conn, insufficientPrivilege, largeObjectWrites()...)
}

// Grafana's signed-in viewers run their SQL as telemetry_grafana, so the role
// can't write to the WAL, take advisory locks or call the pg_notify function,
// even with its read-only default on; the NOTIFY statement needs no privilege,
// and isn't refused. Its temporary files are capped, it may hold only a few
// connections, and it can lift neither limit.
func TestGrafanaRoleCannotExhaustSharedResources(t *testing.T) {
	conn := connect(t, grafanaRole)
	requireRefused(t, conn, insufficientPrivilege,
		"SELECT pg_logical_emit_message(false, 'probe', 'x')",
		"SELECT pg_advisory_lock(1)",
		"SELECT pg_notify('x', 'y')",
		"SET temp_file_limit = -1",
	)
	var tempFileLimit string
	if err := conn.QueryRow(t.Context(), "SHOW temp_file_limit").Scan(&tempFileLimit); err != nil {
		t.Fatalf("SHOW temp_file_limit: %v", err)
	}
	if tempFileLimit != "256MB" {
		t.Errorf("temp_file_limit is %s, want 256MB", tempFileLimit)
	}
	// A read-only transaction refuses ALTER ROLE before Postgres checks the
	// right to it, so the read-only default goes first, as a viewer can turn it
	// off.
	if _, err := conn.Exec(t.Context(), "SET default_transaction_read_only = off"); err != nil {
		t.Fatalf("turn off the read-only default: %v", err)
	}
	requireRefused(t, conn, insufficientPrivilege,
		"ALTER ROLE telemetry_grafana CONNECTION LIMIT -1",
		"ALTER ROLE telemetry_grafana SET temp_file_limit = -1",
	)
	var connLimit int
	err := conn.QueryRow(t.Context(), "SELECT rolconnlimit FROM pg_roles WHERE rolname = current_user").Scan(&connLimit)
	if err != nil {
		t.Fatalf("read the role's connection limit: %v", err)
	}
	if connLimit != 10 {
		t.Errorf("telemetry_grafana's connection limit is %d, want 10", connLimit)
	}
}

// Grafana's role may run no signature of the functions initdb/01-roles.sql
// revokes from PUBLIC: the advisory locks, WAL messages, pg_notify, snapshot
// exports and large object writes. Each signature is found in the catalog, so
// one the revoke missed fails here.
func TestGrafanaRoleMayRunNoRevokedFunction(t *testing.T) {
	conn := connect(t, grafanaRole)
	var matched int64
	var mayRun []string
	err := conn.QueryRow(t.Context(), `
		SELECT count(*),
		  coalesce(array_agg(oid::regprocedure::text) FILTER (WHERE has_function_privilege(oid, 'EXECUTE')), '{}')
		FROM pg_proc
		WHERE proname ~ '^pg_(try_)?advisory_(xact_)?lock(_shared)?$'
		  OR proname IN ('pg_logical_emit_message', 'pg_notify', 'pg_export_snapshot',
		                 'lo_creat', 'lo_create', 'lo_from_bytea', 'lo_put')`).Scan(&matched, &mayRun)
	if err != nil {
		t.Fatalf("list the revoked functions' signatures: %v", err)
	}
	if matched == 0 {
		t.Fatal("the catalog query matched no function, so nothing was checked")
	}
	if len(mayRun) != 0 {
		t.Errorf("telemetry_grafana may run %v, want none of these %d signatures", mayRun, matched)
	}
}

// The writer may only insert into the staging table: it can't read, change or
// delete what's stored, read the views, or create anything, temporary tables
// and large objects included.
func TestWriterRoleMayOnlyInsert(t *testing.T) {
	conn := connect(t, writerRole)
	// requireRefused rolls back each statement, so one that a grant this test
	// exists to catch let through, the TRUNCATE included, changes no row.
	requireRefused(t, conn, insufficientPrivilege,
		"SELECT count(*) FROM telemetry.events",
		"UPDATE telemetry.events SET env = 'x' WHERE false",
		"DELETE FROM telemetry.events WHERE false",
		"TRUNCATE telemetry.events",
		"SELECT count(*) FROM telemetry.weighted_events",
		"SELECT count(*) FROM telemetry.scorecard_tasks",
		"SELECT count(*) FROM telemetry.scorecard_alerts",
		"SELECT count(*) FROM telemetry.scorecard_stability",
		"CREATE TABLE telemetry.writer_test (x int)",
		"CREATE TEMPORARY TABLE writer_test (x int)",
	)
	requireRefused(t, conn, insufficientPrivilege, largeObjectWrites()...)
}

// largeObjectWrites returns the calls that create or write a large object,
// which needs no grant, so initdb/01-roles.sql revokes them from PUBLIC.
func largeObjectWrites() []string {
	return []string{
		"SELECT lo_create(0)",
		"SELECT lo_creat(-1)",
		`SELECT lo_from_bytea(0, '\x00'::bytea)`,
		`SELECT lo_put(0, 0, '\x00'::bytea)`,
	}
}

// Neither login role may connect to the server's other databases, where
// PUBLIC's default rights would let it create temporary tables.
func TestLoginRolesCannotConnectToOtherDatabases(t *testing.T) {
	for _, role := range []loginRole{writerRole, grafanaRole} {
		for _, database := range []string{"postgres", "template1"} {
			requireConnectRefused(t, role, database)
		}
	}
}

// requireConnectRefused fails the test unless a connection as role to
// database is refused for want of the right to connect.
func requireConnectRefused(t *testing.T, role loginRole, database string) {
	t.Helper()
	requireCurrentInitdb(t, role)
	cfg := connConfig(t, role)
	cfg.Database = database
	conn, err := pgx.ConnectConfig(t.Context(), cfg)
	if err == nil {
		closeConn(t, conn, role)
		t.Errorf("connect as %s to the %s database: connected, want SQLSTATE %s", role.name, database, insufficientPrivilege)
		return
	}
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != insufficientPrivilege {
		t.Errorf("connect as %s to the %s database: %v, want SQLSTATE %s", role.name, database, err, insufficientPrivilege)
	}
}

// requireRefused fails the test unless each of statements fails with the
// SQLSTATE code want. Each runs in a transaction of its own, always rolled
// back, so a statement that a regressed grant lets through, a TRUNCATE of the
// loaded week say, changes nothing; so each must be one a transaction block
// may hold, not VACUUM, say. A BEGIN takes the session's read-only default,
// so a write refused for that is refused the same way here.
func requireRefused(t *testing.T, conn *pgx.Conn, want string, statements ...string) {
	t.Helper()
	for _, sql := range statements {
		err := execRolledBack(t, conn, sql)
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != want {
			t.Errorf("%s: %v, want SQLSTATE %s", sql, err, want)
		}
	}
}

// execRolledBack runs sql on conn in a transaction it then rolls back, and
// returns sql's error. A begin or rollback that fails fails the test.
func execRolledBack(t *testing.T, conn *pgx.Conn, sql string) error {
	t.Helper()
	tx, err := conn.Begin(t.Context())
	if err != nil {
		t.Fatalf("begin a transaction for %s: %v", sql, err)
	}
	_, execErr := tx.Exec(t.Context(), sql)
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatalf("roll back %s: %v", sql, err)
	}
	return execErr
}

// Only the writer's commits don't wait for the disk, a prototype-only trade
// prototypes/README.md describes. Grafana's sessions keep the server's
// default, on.
func TestOnlyTheWriterTurnsOffSynchronousCommit(t *testing.T) {
	roles := []struct {
		role loginRole
		want string
	}{
		{writerRole, "off"},
		{grafanaRole, "on"},
	}
	for _, r := range roles {
		var got string
		err := connect(t, r.role).QueryRow(t.Context(), "SHOW synchronous_commit").Scan(&got)
		if err != nil {
			t.Fatalf("SHOW synchronous_commit as %s: %v", r.role.name, err)
		}
		if got != r.want {
			t.Errorf("as %s, synchronous_commit is %s, want %s", r.role.name, got, r.want)
		}
	}
}

// After the generator's simulated week at 1x, every panel of the provisioned
// dashboard shows a series with data for every app version, read as Grafana
// shows it: through its query API, signed in as viewer, the provisioned
// datasource, and the range the dashboard's link to that week opens.
func TestEveryPanelShowsEachAppVersion(t *testing.T) {
	requireCurrentInitdb(t, grafanaRole)
	want := generatorAppVersions(t)
	client := viewerClient(t)
	var dash dashboard
	getJSON(t, client, grafanaURL+"/api/dashboards/uid/"+dashboardUID, &dash)
	week := grafanatest.LinkedRange(t, dash.Dashboard.Links)
	from, to := epochMillis(week.From), epochMillis(week.To)
	if len(dash.Dashboard.Panels) == 0 {
		t.Fatal("the dashboard has no panels")
	}
	for _, p := range dash.Dashboard.Panels {
		t.Run(p.Title, func(t *testing.T) {
			got := panelSeries(t, client, p, from, to)
			for _, v := range want {
				if !slices.Contains(got, v) {
					t.Errorf("no data for app version %s; the panel shows %v", v, got)
				}
			}
		})
	}
}

// Grafana runs its datasource's queries as telemetry_grafana, the role that
// may read the scorecard views and nothing else.
func TestGrafanaQueriesAsItsReadOnlyRole(t *testing.T) {
	requireCurrentInitdb(t, grafanaRole)
	var resp queryResponse
	postJSON(t, viewerClient(t), grafanaURL+"/api/ds/query", currentUserQuery(t), &resp)
	if got := firstValue(t, resp, "A", "who"); got != "telemetry_grafana" {
		t.Errorf("Grafana queries as %v, want telemetry_grafana", got)
	}
}

// Grafana refuses each request with no session but its health check, its
// sign-in page and its static files, so nothing on the host that lacks a
// password reads a datasource: its query API, a dashboard's JSON and a save
// each answer 401, and a dashboard's page sends the browser to the sign-in
// page. With anonymous access on, each would answer as to a Viewer instead.
// A HEAD, and the OPTIONS a browser sends first, from another site, which
// Grafana's CSRF check lets through, answer 401 too at the Grafana Cloud
// datasource's query, through its proxy and its resource API, the routes
// that reach Grafana Cloud with its token.
func TestGrafanaRefusesRequestsWithNoSession(t *testing.T) {
	requireNoSessionRequestsRefused(t)
}

// viewer is a Viewer in Grafana's one organization: it reads the dashboard,
// but can't save one, as an Editor or Admin could.
func TestTheViewerCannotSaveADashboard(t *testing.T) {
	requireOnlyViewer(t, viewerClient(t), viewerUser)
}

// The Postgres and Grafana containers hold no password, key or token in the
// environment docker exec gives their processes, which holds what docker
// inspect shows, and each holds at /run/secrets only its own folder of the
// secrets volume.
func TestContainersHoldOnlyTheirOwnSecrets(t *testing.T) {
	for _, service := range []string{"postgres", "grafana"} {
		secretstest.RequireOwnSecrets(t, newFetcher(), service)
	}
}

// Grafana's session cookie is SameSite=Strict, as compose.yaml asks, so no
// request another site starts carries a signed-in session, and lasts a week,
// as long as the session may: the cookie Grafana sets as viewer signs in says
// so.
func TestGrafanaSessionCookieIsStrict(t *testing.T) {
	client := sessionClient(t)
	requireNoSessionRefused(t, client)
	cookies := signInAsViewer(t, client).Cookies()
	i := slices.IndexFunc(cookies, func(c *http.Cookie) bool { return c.Name == grafanaSessionCookie })
	if i < 0 {
		t.Fatalf("sign in as %s: no %s cookie, want one holding the session", viewerUser, grafanaSessionCookie)
	}
	if cookies[i].SameSite != http.SameSiteStrictMode || cookies[i].MaxAge != sessionLifetime {
		// Its attributes only: its value is a live session's token.
		_, attributes, _ := strings.Cut(cookies[i].Raw, ";")
		t.Errorf("Grafana sets its %s cookie, as %s signs in, with the attributes %q, want SameSite=Strict and Max-Age=%d among them",
			grafanaSessionCookie, viewerUser, attributes, sessionLifetime)
	}
}

// Grafana's Explore and alerting are off, as compose.yaml asks, for a
// signed-in viewer, so a redirect that another site plants in a tab, to
// Explore or to the alert rule editor, the pages known to run a query their
// URL holds, runs no query of that site's choosing at the tab's next
// signed-in load. The test reads the settings Grafana's frontend reads: with
// exploreEnabled and unifiedAlertingEnabled false, the frontend loads its
// feature-off page at /explore and at each alerting page, which an HTTP test
// can't see, instead. It also sends the preview the alert rule editor sends
// as it loads, which Grafana, serving none of alerting's API with alerting
// off, doesn't run. A query of the provisioned datasource, sent as the
// dashboards' own queries are, still runs. Grafana answers each with no
// session with a 401, so each answer comes through viewer's session.
func TestGrafanaExploreAndAlertingAreOff(t *testing.T) {
	requireCurrentInitdb(t, grafanaRole)
	client := viewerClient(t)
	requireExploreAndAlertingOff(t, client)
	requireAlertPreviewOff(t, client)
}

// Grafana answers only for localhost. A query sent to its address that names
// another host, as a page that rebinds its own name to 127.0.0.1 sends it,
// gets a redirect to localhost, which is another origin to that page, instead
// of the query's result. So does a sign-in, so such a page can't try
// passwords at Grafana's sign-in; the test's sign-in holds no user or
// password, so it never counts toward a lockout. Its metrics, which answered
// any host before its check, are off. /api/health isn't asked: Grafana answers it, and its
// static files, before it checks the host.
func TestGrafanaRefusesAForeignHost(t *testing.T) {
	requireForeignHostRefused(t)
}

// A page on another origin can make a visitor's browser POST to Grafana's
// query API without a preflight only as a simple request: with Content-Type
// text/plain, a form's types, or none. Grafana refuses each with a 4xx before
// it runs the query, though it carries viewer's session, so such a page can't
// run SQL as a signed-in visitor: the browser boundary prototypes/README.md's
// threat model rests on. Its CSRF
// check refuses another site's Origin even on JSON, which only a preflight
// would let through. The query sleeps, so one that ran would show in how long
// its answer took; sent as JSON with Grafana's own Origin, as its frontend
// sends it, the same body runs, and takes that long.
func TestGrafanaRefusesACrossOriginSimpleQuery(t *testing.T) {
	requireCurrentInitdb(t, grafanaRole)
	requireCrossOriginSimpleQueriesRefused(t, viewerClient(t))
}

// Grafana sends X-Frame-Options: deny with its sign-in page and, for viewer
// signed in, a dashboard's page, so a browser shows neither in another
// site's frame.
func TestGrafanaDeniesFraming(t *testing.T) {
	requireFramingDenied(t, viewerClient(t))
}

// generatorAppVersions returns the app versions the generator sends with its
// default flags and -days 7, as the README's steps run it.
func generatorAppVersions(t *testing.T) []string {
	t.Helper()
	cfg := generator.Config{
		Seed:     1,
		Installs: generator.InstallsAt1x,
		Rate:     generator.Lean,
		Start:    time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC),
		Days:     7,
	}
	versions := make(map[string]bool)
	err := generator.Generate(cfg, func(b envelope.Batch) error {
		versions[b.AppVersion] = true
		return nil
	})
	if err != nil {
		t.Fatalf("generate: %v", err)
	}
	if len(versions) == 0 {
		t.Fatal("the generator sent no app versions, so no panel could be checked")
	}
	return slices.Sorted(maps.Keys(versions))
}

// epochMillis returns at in Unix milliseconds, as the query API takes it.
func epochMillis(at time.Time) string {
	return strconv.FormatInt(at.UnixMilli(), 10)
}

// panelSeries runs p's queries through Grafana for the range from-to and
// returns the names of the series that have at least one value.
func panelSeries(t *testing.T, client *http.Client, p panel, from, to string) []string {
	t.Helper()
	body, err := json.Marshal(map[string]any{"from": from, "to": to, "queries": p.Targets})
	if err != nil {
		t.Fatalf("encode the query: %v", err)
	}
	var resp queryResponse
	postJSON(t, client, grafanaURL+"/api/ds/query", body, &resp)
	var names []string
	for refID, result := range resp.Results {
		if result.Error != "" {
			t.Fatalf("query %s: %s", refID, result.Error)
		}
		for _, f := range result.Frames {
			names = append(names, seriesWithValues(f)...)
		}
	}
	return names
}

// seriesWithValues returns the names of f's number fields that hold at least
// one value.
func seriesWithValues(f frame) []string {
	var names []string
	for i, field := range f.Schema.Fields {
		if field.Type != "number" || i >= len(f.Data.Values) {
			continue
		}
		if slices.ContainsFunc(f.Data.Values[i], func(v any) bool { return v != nil }) {
			names = append(names, field.Name)
		}
	}
	return names
}
