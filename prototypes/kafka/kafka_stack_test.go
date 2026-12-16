//go:build kafkastack

// The Kafka comparison profile's tests against the stack that compose.yaml's
// kafka profile starts in this checkout's own Compose project, as
// prototypes/README.md says. They fetch every password through
// prototypes/secrets, compare them in memory and never print one. Some stop
// one of the profile's services, and bring the profile up again as they end.
// The kafkastack tag is the request to run them, so a stack that isn't
// running fails them rather than skipping: a skip would print the same "ok"
// as a pass.

package kafka

import (
	"bytes"
	"compress/gzip"
	"context"
	crand "crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/greenm0nk/telemetry/prototypes/clickhouse/clickhousetest"
	"github.com/greenm0nk/telemetry/prototypes/envelope"
	"github.com/greenm0nk/telemetry/prototypes/generator"
	"github.com/greenm0nk/telemetry/prototypes/ingest"
	"github.com/greenm0nk/telemetry/prototypes/secrets"
	"github.com/greenm0nk/telemetry/prototypes/secrets/secretstest"
)

const (
	// stackClickHouse is ClickHouse's native interface in TLS, as compose.yaml
	// publishes it, and clickhouseAdmin the container's own user.
	stackClickHouse = "127.0.0.1:9440"
	clickhouseAdmin = "admin"
	// stackWait bounds a wait for rows, a dead letter or ClickHouse's
	// consumer: the Kafka table inserts what it reads every 7.5 s by default.
	stackWait = 3 * time.Minute
	// weekWait bounds the wait for the week's rows.
	weekWait = 10 * time.Minute
	// stackPoll is how long a wait waits between looks.
	stackPoll = time.Second
	// dockerTimeout bounds one docker command: an up that waits for Kafka's
	// and ClickHouse's health checks, at most 3 minutes each.
	dockerTimeout = 5 * time.Minute
	// requestTimeout bounds one request to the service, past its 30 s write
	// timeout.
	requestTimeout = time.Minute
	// refusedWithin bounds the wait for Kafka to refuse a client.
	refusedWithin = 30 * time.Second
	// stoppedKafkaTimeout is the sink's write bound while Kafka is stopped,
	// and answerSlack how much longer the service may take to answer.
	stoppedKafkaTimeout = 3 * time.Second
	answerSlack         = 5 * time.Second
	// startSlack is how far ClickHouse's uptime, which counts whole seconds,
	// floored, may fall short of the time since an earlier moment with no
	// restart since then.
	startSlack = 2 * time.Second
	// quietFor is how long ClickHouse's error log is watched after a restart:
	// a Kafka table left behind logs about 96 lines in 2 minutes while Kafka
	// is down (prototypes/README.md, "Its limits").
	quietFor = 35 * time.Second
	// errorLog is ClickHouse's error log, as the image's config.xml names it.
	errorLog = "/var/log/clickhouse-server/clickhouse-server.err.log"
	// consumerTables counts kafka-setup.sh's two tables.
	consumerTables = "SELECT count() FROM system.tables WHERE database = 'kafka_ingest' AND name IN ('events_queue', 'events_view')"
)

// newStackFetcher returns the fetcher the tests read their passwords with:
// from the containers of this checkout's Compose project, unless an override
// is set, which it logs by name.
func newStackFetcher() *secrets.Fetcher {
	return secrets.NewFetcher("docker", ".", os.LookupEnv, slog.New(slog.NewTextHandler(os.Stderr, nil)))
}

// fetchSecret returns s, failing the test if it can't be fetched.
func fetchSecret(t *testing.T, s secrets.Secret) string {
	t.Helper()
	value, err := newStackFetcher().Fetch(t.Context(), s)
	if err != nil {
		t.Fatalf("%v", err)
	}
	return value
}

// kafkaPasswords returns the SCRAM passwords of Kafka's two users.
func kafkaPasswords(t *testing.T) []string {
	t.Helper()
	return []string{fetchSecret(t, secrets.KafkaIngest), fetchSecret(t, secrets.KafkaClickHouse)}
}

// connectAdmin connects to ClickHouse as admin, closed when the test ends.
func connectAdmin(t *testing.T) driver.Conn {
	t.Helper()
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{stackClickHouse},
		Auth: clickhouse.Auth{Database: "telemetry", Username: clickhouseAdmin, Password: fetchSecret(t, secrets.ClickHouseAdmin)},
		TLS:  secretstest.ClickHouseTLS(t, newStackFetcher()),
	})
	if err != nil {
		t.Fatalf("connect as admin: %v", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close the connection as admin: %v", err)
		}
	})
	return conn
}

// count returns query's count, read as conn.
func count(t *testing.T, conn driver.Conn, query string, args ...any) (uint64, error) {
	t.Helper()
	var n uint64
	err := conn.QueryRow(t.Context(), query, args...).Scan(&n)
	return n, err
}

// requireCount returns query's count, failing the test if it can't be read.
func requireCount(t *testing.T, conn driver.Conn, query string, args ...any) uint64 {
	t.Helper()
	n, err := count(t, conn, query, args...)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return n
}

// await calls missing every stackPoll until it returns "", or fails the test
// after within with what it last returned.
func await(t *testing.T, within time.Duration, missing func() string) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		problem := missing()
		if problem == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s after %v", problem, within)
		}
		time.Sleep(stackPoll)
	}
}

// awaitRows waits until telemetry.events holds want rows under app, copies
// included, failing the test if it holds more.
func awaitRows(t *testing.T, admin driver.Conn, app string, want uint64) {
	t.Helper()
	await(t, stackWait, func() string {
		n := requireCount(t, admin, "SELECT count() FROM telemetry.events WHERE app = ?", app)
		if n > want {
			t.Fatalf("telemetry.events holds %d rows under %s, want %d", n, app, want)
		}
		if n < want {
			return fmt.Sprintf("telemetry.events holds %d rows under %s, want %d", n, app, want)
		}
		return ""
	})
}

// awaitConsumer waits until ClickHouse holds kafka-setup.sh's Kafka table and
// view, connecting anew, since ClickHouse may have just restarted.
func awaitConsumer(t *testing.T) {
	t.Helper()
	admin := connectAdmin(t)
	await(t, stackWait, func() string {
		n, err := count(t, admin, consumerTables)
		if err != nil || n != 2 {
			return fmt.Sprintf("ClickHouse holds %d of kafka-setup.sh's two tables (%v)", n, err)
		}
		return ""
	})
}

// stopMerges stops telemetry.events' merges until the test ends, so a copy of
// an event stays a row of its own.
func stopMerges(t *testing.T, admin driver.Conn) {
	t.Helper()
	if err := admin.Exec(t.Context(), "SYSTEM STOP MERGES telemetry.events"); err != nil {
		t.Fatalf("stop merges: %v", err)
	}
	t.Cleanup(func() {
		// The test's context is done by now.
		if err := admin.Exec(context.WithoutCancel(t.Context()), "SYSTEM START MERGES telemetry.events"); err != nil {
			t.Errorf("start merges: %v", err)
		}
	})
}

// dockerRun is what a docker command did. Its output may hold a secret, so
// a test prints neither stream unless it knows it holds none.
type dockerRun struct {
	exitCode       int
	stdout, stderr string
}

// runDocker runs docker with args and input on its stdin, bounded by
// dockerTimeout, with only the environment secrets.DockerEnv gives it. It
// fails the test only if docker couldn't run or didn't end with a status.
func runDocker(t *testing.T, input string, args ...string) dockerRun {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), dockerTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", args...) //nolint:gosec // G204: docker on PATH, with the test's own arguments.
	cmd.Env = secrets.DockerEnv(os.LookupEnv)
	cmd.Stdin = strings.NewReader(input)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	var run dockerRun
	if err := cmd.Run(); err != nil {
		exitErr, ok := errors.AsType[*exec.ExitError](err)
		if !ok {
			t.Fatalf("run docker %s: %v", args[0], err)
		}
		run.exitCode = exitErr.ExitCode()
	}
	run.stdout, run.stderr = stdout.String(), stderr.String()
	return run
}

// composeArgs returns docker's arguments to run Compose with args on this
// checkout's own project, the one the fetcher reads, as secretstest's
// ComposeArgs gives them.
func composeArgs(t *testing.T, args ...string) []string {
	t.Helper()
	return secretstest.ComposeArgs(t, newStackFetcher(), args...)
}

// requireCompose runs Compose with args, failing the test unless it exits 0,
// naming what failed, as what, with Compose's stderr, which for the commands
// that start and stop services names containers and states alone, and for a
// run of kafka-setup adds kafka-setup.sh's failure messages and its client's
// errors, but none of the client's output for the Kafka table's statement,
// which holds the password: the script drops it.
func requireCompose(t *testing.T, what string, args ...string) {
	t.Helper()
	if run := runDocker(t, "", composeArgs(t, args...)...); run.exitCode != 0 {
		t.Fatalf("%s: docker compose exited with status %d, stderr %q", what, run.exitCode, run.stderr)
	}
}

// readCompose runs Compose with args and input on its stdin, and returns its
// stdout, failing the test unless it exits 0, naming what failed, as what,
// and the status alone, since its output may hold a secret.
func readCompose(t *testing.T, what, input string, args ...string) string {
	t.Helper()
	run := runDocker(t, input, composeArgs(t, args...)...)
	if run.exitCode != 0 {
		t.Fatalf("%s: docker compose exited with status %d", what, run.exitCode)
	}
	return run.stdout
}

// restoreProfile brings the profile up again, as prototypes/README.md does:
// Kafka and ClickHouse, each healthy, then kafka-setup, which makes
// ClickHouse's consumer again if ClickHouse restarted.
func restoreProfile(t *testing.T) {
	t.Helper()
	requireCompose(t, "start Kafka and ClickHouse", "--profile", "kafka", "up", "--pull", "never", "--detach", "--wait", "kafka", "clickhouse")
	requireCompose(t, "run kafka-setup", "--profile", "kafka", "up", "--pull", "never", "--detach")
	awaitConsumer(t)
}

// whileStopped stops service, runs during, then brings the profile up again,
// however during ends.
func whileStopped(t *testing.T, service string, during func()) {
	t.Helper()
	requireCompose(t, "stop "+service, "--profile", "kafka", "stop", service)
	defer restoreProfile(t)
	during()
}

// openStackSink opens the sink on the profile's Kafka, as cmd/kafka does, with
// the ingest user's password fetched and overrides read first, closed when
// the test ends.
func openStackSink(t *testing.T, overrides map[string]string) *Sink {
	t.Helper()
	getenv, err := newStackFetcher().Getenv(t.Context(), os.Getenv, secrets.KafkaIngest)
	if err != nil {
		t.Fatalf("%v", err)
	}
	s, err := Open(t.Context(), func(key string) string {
		if value, ok := overrides[key]; ok {
			return value
		}
		return getenv(key)
	})
	if err != nil {
		t.Fatalf("Open: %v; want the Kafka the kafka profile starts", err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return s
}

// serveKafka runs the ingest service in the test's process, as cmd/kafka runs
// it, with openStackSink's sink, on a loopback port, until the test ends, and
// returns its events URL.
func serveKafka(t *testing.T, overrides map[string]string) string {
	t.Helper()
	sink := openStackSink(t, overrides)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() {
		_, err := ingest.Serve(ctx, ln, sink, slog.New(slog.NewTextHandler(os.Stderr, nil)))
		served <- err
	}()
	t.Cleanup(func() {
		stop()
		if err := <-served; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	return "http://" + ln.Addr().String() + "/v1/events"
}

// stackHTTPClient returns the client the tests send the service batches with:
// no proxy from the environment sees them.
func stackHTTPClient() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	return &http.Client{Transport: transport, Timeout: requestTimeout}
}

// newApp returns an app name no earlier run used.
func newApp() string {
	return "kafkastack_" + strconv.FormatInt(time.Now().UnixNano(), 36)
}

// newStackRecord returns a valid record under app with a new id.
func newStackRecord(t *testing.T, app string) ingest.Record {
	t.Helper()
	var random [10]byte
	if _, err := crand.Read(random[:]); err != nil {
		t.Fatalf("random id bits: %v", err)
	}
	r := testRecord(0)
	r.App = app
	r.ID = envelope.NewEventID(time.Now(), random).String()
	r.IngestedAt = time.Now()
	return r
}

// postEvent posts a batch of one new event under app to url as gzip JSON, as
// a client does, and returns the service's status and how long it took.
func postEvent(t *testing.T, url, app string) (int, time.Duration) {
	t.Helper()
	r := newStackRecord(t, app)
	var body bytes.Buffer
	zw := gzip.NewWriter(&body)
	if err := errors.Join(json.NewEncoder(zw).Encode(envelope.Batch{Header: r.Header, Events: []envelope.Event{r.Event}}), zw.Close()); err != nil {
		t.Fatalf("encode the batch: %v", err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, &body)
	if err != nil {
		t.Fatalf("build the request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	start := time.Now()
	resp, err := stackHTTPClient().Do(req)
	if err != nil {
		t.Fatalf("post the batch: %v", err)
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			t.Errorf("close the answer: %v", err)
		}
	}()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		t.Fatalf("read the answer: %v", err)
	}
	return resp.StatusCode, time.Since(start)
}

// write writes records through s, failing the test if it fails.
func write(t *testing.T, s *Sink, records ...ingest.Record) {
	t.Helper()
	if err := s.Write(t.Context(), records); err != nil {
		t.Fatalf("Write: %v", err)
	}
}

// weekEvents counts the demo events with FINAL whose day is in the week from
// its first day, the first argument, to the day before the second.
const weekEvents = "SELECT count() FROM telemetry.events FINAL WHERE app = 'demo' AND toDate(event_time) >= toDate(?) AND toDate(event_time) < toDate(?)"

// emptyWeek returns the first day of a week of 2000 to 2019 that holds no
// demo event, picked at random, so a later run picks another.
func emptyWeek(t *testing.T, admin driver.Conn) time.Time {
	t.Helper()
	firstMonday := time.Date(2000, 1, 3, 0, 0, 0, 0, time.UTC)
	for range 20 {
		start := firstMonday.AddDate(0, 0, 7*rand.N(52*20)) //nolint:gosec // G404: picks a test's week, not a secret.
		if requireCount(t, admin, weekEvents, start.Format(time.DateOnly), start.AddDate(0, 0, 7).Format(time.DateOnly)) == 0 {
			return start
		}
	}
	t.Fatal("20 weeks of 2000 to 2019 picked at random each hold demo events, want one with none")
	return time.Time{}
}

// The generator's week at 1x and the lean rate, sent through the ingest
// service with the Kafka sink, as cmd/kafka runs it, is counted once: read
// with FINAL, telemetry.events comes to hold exactly the events the service
// accepted, in a week no earlier run used.
func TestTheGeneratorsWeekCountsOnceWithFinal(t *testing.T) {
	admin := connectAdmin(t)
	start := emptyWeek(t, admin)
	url := serveKafka(t, nil)
	client := stackHTTPClient()
	cfg := generator.Config{Seed: 1, Installs: generator.InstallsAt1x, Rate: generator.Lean, Start: start, Days: 7}
	summary, err := generator.Send(t.Context(), cfg, generator.Traffic{Clients: 4}, func() *generator.Poster { return generator.NewPoster(client, url) })
	if err != nil || len(summary.Failed) > 0 {
		t.Fatalf("send the week: %v, answers other than 200 %v", err, summary.Failed)
	}
	accepted := uint64(summary.Totals.Accepted) //nolint:gosec // G115: a count, never negative.
	from, to := start.Format(time.DateOnly), start.AddDate(0, 0, 7).Format(time.DateOnly)
	await(t, weekWait, func() string {
		n := requireCount(t, admin, weekEvents, from, to)
		if n > accepted {
			t.Fatalf("telemetry.events FINAL holds %d of the week's events, more than the %d accepted", n, accepted)
		}
		if n < accepted {
			return fmt.Sprintf("telemetry.events FINAL holds %d of the week's %d accepted events", n, accepted)
		}
		return ""
	})
}

// An event produced twice, the copy once the first is a row, so the consumer
// reads them in separate blocks, is two rows, while merges are stopped, and
// counts once with FINAL and in each scorecard view. The copy's later ingest
// time keeps ClickHouse from dropping its block as a repeat of the first's.
func TestAnEventProducedTwiceCountsOnce(t *testing.T) {
	admin := connectAdmin(t)
	stopMerges(t, admin)
	sink := openStackSink(t, nil)
	app := newApp()
	event := newStackRecord(t, app)
	write(t, sink, event)
	awaitRows(t, admin, app, 1)
	copied := event
	copied.IngestedAt = event.IngestedAt.Add(time.Second)
	write(t, sink, copied)
	awaitRows(t, admin, app, 2)
	if n := requireCount(t, admin, "SELECT count() FROM telemetry.events FINAL WHERE app = ?", app); n != 1 {
		t.Errorf("count with FINAL = %d, want 1: the event produced twice once", n)
	}
	for _, view := range []string{"scorecard_tasks", "scorecard_alerts", "scorecard_stability"} {
		var rows uint64
		var least, most float64
		if err := admin.QueryRow(t.Context(), "SELECT count(), min(completed), max(completed) FROM telemetry."+view+" WHERE app = ?", app).Scan(&rows, &least, &most); err != nil {
			t.Fatalf("read %s: %v", view, err)
		}
		if rows == 0 || least != 1 || most != 1 {
			t.Errorf("%s holds %d rows under %s, completed from %g to %g, want each 1", view, rows, app, least, most)
		}
	}
}

// awkwardRecord returns a record under app with a new id and every other
// column set to a value that's easy to get wrong between a record's JSON and
// ClickHouse's JSONEachRow: text with quotes, backslashes, control
// characters, what Go's JSON escapes and non-ASCII text; integers at Int64's
// ends and past float64's exact ones; a sample rate binary can't hold
// exactly; and times in zones other than UTC, below the microsecond.
func awkwardRecord(t *testing.T, app string) ingest.Record {
	t.Helper()
	east := time.FixedZone("UTC+5:30", 5*60*60+30*60)
	west := time.FixedZone("UTC-9", -9*60*60)
	r := newStackRecord(t, app)
	r.EnvelopeVersion, r.OSMajor, r.Consent.PolicyVersion, r.SchemaVersion = 1<<53+1, math.MaxInt64, -1, math.MinInt64
	r.AppVersion, r.Build, r.Env, r.Platform = "2.0.0-β.1", `130 "nightly"`, "staging\u2028", "<android> & co"
	r.DeviceTier, r.NetworkType, r.Region, r.Tenant = `high\low`, "cell\t5g", "Île-de-France", `tenant "7"`
	r.Subject = envelope.Subject{Mode: "account", ID: "a \"quoted\" <tag> & \\ line\nü\t😀"}
	r.Consent.Categories = []string{"essential", "diagnostics", `ünïcode "q"`}
	r.SentAt = time.Date(2026, 11, 2, 1, 2, 3, 456_789_123, east)
	r.SDKVersion, r.Name, r.Category = "0.1.0+ß", "crash_reported", "diagnostics"
	r.EventTime = time.Date(2026, 11, 1, 19, 30, 0, 999_999_999, west)
	r.SampleRate = 1.0 / 3
	r.Props = json.RawMessage(`{"kind":"crash","source":"watchdog","note":"\"quoted\" ünïcode <a & b> \\ \u2028 😀"}`)
	r.IngestedAt = time.Date(2026, 11, 14, 5, 6, 7, 1_999, east)
	return r
}

// storedEvent reads back every column of one event's row, by app and id,
// with FINAL.
const storedEvent = "SELECT " + clickhousetest.StoredColumns + " FROM telemetry.events FINAL WHERE app = ? AND toString(id) = ?"

// Each column of an event the Kafka sink produces reaches telemetry.events as
// sent, read back with FINAL, by the expectations the ClickHouse sink's
// integration test holds that sink to: an event whose every column holds an
// awkward value, and events 1 µs before 1970, at the zero time, which a buggy
// SDK sends, and at the last microsecond of 9999, each a time the ingest
// service takes. The ClickHouse sink can't store the last two as sent
// (clickhouse/rows.go), but this path writes times as text. A record
// ClickHouse can't read goes to the dead letters after the service has
// answered 200, so its row never arrives.
func TestEachColumnArrivesAsSent(t *testing.T) {
	admin := connectAdmin(t)
	sink := openStackSink(t, nil)
	app := newApp()
	records := []ingest.Record{awkwardRecord(t, app)}
	for _, at := range []time.Time{
		time.Date(1969, 12, 31, 23, 59, 59, 999_999_000, time.UTC),
		{},
		time.Date(9999, 12, 31, 23, 59, 59, 999_999_000, time.UTC),
	} {
		r := newStackRecord(t, app)
		r.EventTime = at
		records = append(records, r)
	}
	write(t, sink, records...)
	awaitRows(t, admin, app, uint64(len(records)))
	for _, r := range records {
		got := clickhousetest.QueryStrings(t, admin, clickhousetest.ScanStoredRow, storedEvent, app, r.ID)
		if want := clickhousetest.WantStored(r); len(got) != 1 || got[0] != want {
			t.Errorf("event %s's row with FINAL\n%s\nwant\n%s", r.ID, strings.Join(got, "\n---\n"), want)
		}
	}
}

const (
	// deadLetters counts the dead letter queue's rows of the topic holding a
	// raw message.
	deadLetters = "SELECT count() FROM system.dead_letter_queue WHERE kafka_topic_name = ? AND raw_message = ?"
	// unreadableStart begins the record TestAnUnreadableRecordGoesToTheDeadLetters
	// produces, and quotedErrors counts the consumers' errors, as the pipeline
	// dashboard reads them, that quote the start of a record.
	unreadableStart = "kafkastack, not JSON "
	quotedErrors    = "SELECT count() FROM telemetry.pipeline_consumer_errors WHERE position(error, ?) > 0"
	// mainDeadLetters sums the dead letters the pipeline dashboard shows for
	// the Kafka table its argument names.
	mainDeadLetters = "SELECT sum(dead_letters) FROM telemetry.pipeline_dead_letters WHERE table = ?"
)

// flushLogs writes ClickHouse's system logs' pending rows, the dead letter
// queue's among them, to their tables.
func flushLogs(t *testing.T, admin driver.Conn) {
	t.Helper()
	if err := admin.Exec(t.Context(), "SYSTEM FLUSH LOGS"); err != nil {
		t.Fatalf("flush ClickHouse's logs: %v", err)
	}
}

// A record ClickHouse can't read as an event, produced as Kafka's admin
// inside its container, becomes a row of system.dead_letter_queue, and an
// event produced after it still arrives. ClickHouse makes that table once
// something writes to it, unless clickhouse/initdb/05-pipeline.sh made it.
// The pipeline dashboard's dead letters of mainQueue rise by the records
// produced. No error of the consumers, which viewers read on the pipeline
// dashboard, quotes the record: its text stays in the dead letter queue,
// which grafana can't read.
func TestAnUnreadableRecordGoesToTheDeadLetters(t *testing.T) {
	admin := connectAdmin(t)
	sink := openStackSink(t, nil)
	unreadable := unreadableStart + newApp()
	const produced = 1
	// Flushed first, so a dead letter ClickHouse held from before can't land
	// between the two reads.
	flushLogs(t, admin)
	before := requireCount(t, admin, mainDeadLetters, mainQueue)
	// The console producer sends a record a line.
	readCompose(t, "produce the unreadable record", strings.Repeat(unreadable+"\n", produced), "--profile", "kafka", "exec", "-T", "-e", "KAFKA_HEAP_OPTS=-Xmx256m", "kafka",
		"/opt/kafka/bin/kafka-console-producer.sh", "--bootstrap-server", "127.0.0.1:9094", "--topic", topic)
	app := newApp()
	write(t, sink, newStackRecord(t, app))
	await(t, stackWait, func() string {
		flushLogs(t, admin)
		if requireCount(t, admin, "SELECT count() FROM system.tables WHERE database = 'system' AND name = 'dead_letter_queue'") == 0 {
			return "ClickHouse hasn't made system.dead_letter_queue"
		}
		if requireCount(t, admin, deadLetters, topic, unreadable) == 0 {
			return "system.dead_letter_queue holds no row of the unreadable record"
		}
		return ""
	})
	if after := requireCount(t, admin, mainDeadLetters, mainQueue); after-before != produced {
		t.Errorf("the pipeline dashboard's dead letters of %s went from %d to %d, want %d more, the unreadable records produced", mainQueue, before, after, produced)
	}
	if n := requireCount(t, admin, quotedErrors, unreadableStart); n != 0 {
		t.Errorf("%d of the consumers' errors, which the pipeline dashboard shows, quote the unreadable record, want none", n)
	}
	awaitRows(t, admin, app, 1)
}

// hostClient returns a franz-go client of the profile's broker as programs on
// the host reach it, with opts, closed when the test ends.
func hostClient(t *testing.T, opts ...kgo.Opt) *kgo.Client {
	t.Helper()
	c, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(defaultAddr)}, opts...)...)
	if err != nil {
		t.Fatalf("make a client: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

// signIn is the option that signs a client in as name, with password.
func signIn(name, password string) kgo.Opt {
	return kgo.SASL(scram.Auth{User: name, Pass: password}.AsSha512Mechanism())
}

// requireACLRefusal fails the test unless err is Kafka's refusal of what a user
// tried, as what says, for want of an ACL.
func requireACLRefusal(t *testing.T, what string, err error) {
	t.Helper()
	if !errors.Is(err, kerr.TopicAuthorizationFailed) && !errors.Is(err, kerr.ClusterAuthorizationFailed) {
		t.Errorf("%s: %v, want Kafka's refusal, %v or %v", what, err, kerr.TopicAuthorizationFailed, kerr.ClusterAuthorizationFailed)
	}
}

// firstFetchError returns the first error c's fetches of the topic get,
// failing the test if they get a record first.
func firstFetchError(t *testing.T, c *kgo.Client) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), refusedWithin)
	defer cancel()
	for {
		fetches := c.PollFetches(ctx)
		if n := fetches.NumRecords(); n > 0 {
			t.Fatalf("read %d of the topic's records, want none", n)
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			return errs[0].Err
		}
	}
}

// createTopic returns Kafka's answer to c's request to make the topic name.
func createTopic(t *testing.T, c *kgo.Client, name string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), refusedWithin)
	defer cancel()
	req := kmsg.NewPtrCreateTopicsRequest()
	made := kmsg.NewCreateTopicsRequestTopic()
	made.Topic, made.NumPartitions, made.ReplicationFactor = name, 1, 1
	req.Topics = append(req.Topics, made)
	resp, err := req.RequestWith(ctx, c)
	if err != nil {
		return err
	}
	if len(resp.Topics) != 1 {
		t.Fatalf("Kafka answered for %d topics, want 1", len(resp.Topics))
	}
	return kerr.ErrorForCode(resp.Topics[0].ErrorCode)
}

// ping returns what c's ping of the broker gets within refusedWithin.
func ping(t *testing.T, c *kgo.Client) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), refusedWithin)
	defer cancel()
	return c.Ping(ctx)
}

// produce returns what c's produce of one record to the topic gets within
// refusedWithin.
func produce(t *testing.T, c *kgo.Client) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), refusedWithin)
	defer cancel()
	return c.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte("kafkastack")}).FirstErr()
}

// findCoordinator returns Kafka's answer to c's request for the coordinator
// of the consumer group name, which Kafka gives only a user it lets describe
// the group, as it lets one describe each group it may read.
func findCoordinator(t *testing.T, c *kgo.Client, name string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), refusedWithin)
	defer cancel()
	req := kmsg.NewPtrFindCoordinatorRequest()
	req.CoordinatorKey, req.CoordinatorKeys = name, []string{name}
	resp, err := req.RequestWith(ctx, c)
	if err != nil {
		return err
	}
	code := resp.ErrorCode
	if len(resp.Coordinators) == 1 {
		code = resp.Coordinators[0].ErrorCode
	}
	return kerr.ErrorForCode(code)
}

// From the host, on 127.0.0.1:9092, ingest signs in but can neither read the
// topic nor make one, clickhouse can't produce, and a client without SASL
// gets no answer. clickhouse may use its consumer group and any group named
// with the replay prefix, but no other.
func TestEachKafkaUserIsHeldToItsACLs(t *testing.T) {
	asIngest := hostClient(t, signIn(user, fetchSecret(t, secrets.KafkaIngest)), kgo.ConsumeTopics(topic))
	if err := ping(t, asIngest); err != nil {
		t.Fatalf("ingest's sign-in: %v, want an answer", err)
	}
	requireACLRefusal(t, "ingest reads the topic", firstFetchError(t, asIngest))
	requireACLRefusal(t, "ingest makes a topic", createTopic(t, asIngest, newApp()))
	asClickHouse := hostClient(t, signIn("clickhouse", fetchSecret(t, secrets.KafkaClickHouse)))
	requireACLRefusal(t, "clickhouse produces", produce(t, asClickHouse))
	for _, allowed := range []string{group, replayPrefix(t) + newApp()} {
		if err := findCoordinator(t, asClickHouse, allowed); err != nil {
			t.Errorf("clickhouse asks for the coordinator of the group %s: %v, want it allowed", allowed, err)
		}
	}
	other := "kafkastack-" + newApp()
	if err := findCoordinator(t, asClickHouse, other); !errors.Is(err, kerr.GroupAuthorizationFailed) {
		t.Errorf("clickhouse asks for the coordinator of the group %s: %v, want Kafka's refusal, %v", other, err, kerr.GroupAuthorizationFailed)
	}
	if err := ping(t, hostClient(t)); err == nil {
		t.Error("a client without SASL got an answer, want none")
	}
}

// The pinned ClickHouse is built with librdkafka, which its Kafka table needs.
func TestClickHouseIsBuiltWithKafka(t *testing.T) {
	var value string
	if err := connectAdmin(t).QueryRow(t.Context(), "SELECT value FROM system.build_options WHERE name = 'USE_RDKAFKA'").Scan(&value); err != nil {
		t.Fatalf("read USE_RDKAFKA: %v", err)
	}
	if value != "1" {
		t.Errorf("USE_RDKAFKA is %q, want 1", value)
	}
}

// clickhouseUptime returns how long admin's ClickHouse server has run, in
// whole seconds, floored.
func clickhouseUptime(t *testing.T, admin driver.Conn) time.Duration {
	t.Helper()
	var seconds uint32
	if err := admin.QueryRow(t.Context(), "SELECT uptime()").Scan(&seconds); err != nil {
		t.Fatalf("read ClickHouse's uptime: %v", err)
	}
	return time.Duration(seconds) * time.Second
}

// consumerErrorsFrom counts the errors the pipeline dashboard shows for the
// Kafka table its first argument names, from the Unix second its second
// names on: the view's times are whole seconds.
const consumerErrorsFrom = "SELECT count() FROM telemetry.pipeline_consumer_errors WHERE table = ? AND toUnixTimestamp(time) >= ?"

// awaitConsumerError waits, for up to stackWait, until the pipeline
// dashboard's consumers' errors hold one of mainQueue's from stopping on, a
// moment before Kafka stopped, less clockGap, since ClickHouse's clock may be
// behind the host's.
func awaitConsumerError(t *testing.T, stopping time.Time) {
	t.Helper()
	admin := connectAdmin(t)
	from := stopping.Add(-clockGap).Unix()
	await(t, stackWait, func() string {
		if requireCount(t, admin, consumerErrorsFrom, mainQueue, from) == 0 {
			return fmt.Sprintf("the consumers' errors hold none of %s's from %v on, less %v", mainQueue, stopping, clockGap)
		}
		return ""
	})
}

// With Kafka stopped, a batch gets the service's 500 within the sink's write
// bound, and ClickHouse's consumer keeps an error from after the stop, which
// the pipeline dashboard shows: librdkafka's error lines, a broker's
// disconnect among them, become the consumer's errors. Meanwhile the errors
// panel, read as viewer, shows one of mainQueue's and holds neither Kafka
// password, fetched from Kafka's container before the stop. Once the profile
// is up again, the same service answers 200, and the batch's row arrives in
// telemetry.events with ClickHouse never restarted, its uptime once the row
// arrived at least the time since before Kafka stopped: the sink and
// ClickHouse's consumer each recover by themselves. Both are read from
// monotonic clocks, so a step in the wall clock can't look like a restart. A
// 500 until then is tried again with a new event under a new app, since its
// event may be in Kafka all the same.
func TestABatchGetsA500WhileKafkaIsStoppedAndA200After(t *testing.T) {
	url := serveKafka(t, map[string]string{envTimeout: stoppedKafkaTimeout.String()})
	held := kafkaPasswords(t)
	reader := newPipelineReader(t)
	since := time.Now()
	whileStopped(t, "kafka", func() {
		status, took := postEvent(t, url, newApp())
		if status != http.StatusInternalServerError || took > stoppedKafkaTimeout+answerSlack {
			t.Errorf("the service answered %d after %v while Kafka was stopped, want 500 within %v of the %v bound", status, took, answerSlack, stoppedKafkaTimeout)
		}
		awaitConsumerError(t, since)
		requireErrorShown(t, reader, held)
	})
	var app string
	await(t, stackWait, func() string {
		app = newApp()
		switch status, _ := postEvent(t, url, app); status {
		case http.StatusOK:
			return ""
		case http.StatusInternalServerError:
			return "the service still answers 500 with Kafka up again"
		default:
			t.Fatalf("the service answered %d with Kafka up again, want 200, or 500 until then", status)
			return ""
		}
	})
	awaitRows(t, connectAdmin(t), app, 1)
	// A new connection, since ClickHouse may have restarted since the last.
	admin := connectAdmin(t)
	elapsed := time.Since(since)
	if uptime := clickhouseUptime(t, admin); uptime+startSlack < elapsed {
		t.Errorf("ClickHouse has run %v, want at least the %v since before Kafka stopped, less %v: it restarted, so its consumer didn't rejoin by itself", uptime, elapsed, startSlack)
	}
}

// kafkaLines returns how many lines of text mention Kafka, the name of
// kafka-setup.sh's database aside.
func kafkaLines(text string) int {
	n := 0
	for line := range strings.Lines(text) {
		if strings.Contains(strings.ReplaceAll(strings.ToLower(line), "kafka_ingest", ""), "kafka") {
			n++
		}
	}
	return n
}

// A ClickHouse started anew under the plain clickhouse profile, with Kafka
// stopped, holds no Kafka table and no Kafka consumer, and its error log
// gains no Kafka line in quietFor: kafka_ingest is a Memory database. The
// container is made anew, so its error log holds only this start's lines.
func TestAPlainClickHouseRestartLeavesNoKafkaConsumer(t *testing.T) {
	whileStopped(t, "kafka", func() {
		requireCompose(t, "start ClickHouse anew under the clickhouse profile", "--profile", "clickhouse",
			"up", "--pull", "never", "--detach", "--wait", "--no-deps", "--force-recreate", "clickhouse")
		admin := connectAdmin(t)
		if n := requireCount(t, admin, "SELECT count() FROM system.tables WHERE engine = 'Kafka'"); n != 0 {
			t.Errorf("system.tables holds %d Kafka tables, want none", n)
		}
		if n := requireCount(t, admin, "SELECT count() FROM system.kafka_consumers"); n != 0 {
			t.Errorf("system.kafka_consumers holds %d consumers, want none", n)
		}
		time.Sleep(quietFor)
		if n := kafkaLines(readCompose(t, "read ClickHouse's error log", "", "--profile", "clickhouse", "exec", "-T", "clickhouse", "cat", errorLog)); n != 0 {
			t.Errorf("ClickHouse's error log, %s, gained %d lines naming Kafka in %v after the start, want none", errorLog, n, quietFor)
		}
	})
}

// kafka-setup signs in only to a ClickHouse whose certificate its CA signed:
// run again with the stack's own CA, it finds what it made and exits 0; with
// another CA's certificate in its place, the same run fails at its first
// statement, its client naming the certificate, so it sent no password.
func TestKafkaSetupRefusesAClickHouseOfAnotherCA(t *testing.T) {
	setup := func(ca string) dockerRun {
		return runDocker(t, "", composeArgs(t, slices.Concat([]string{"--profile", "kafka", "run", "--rm", "--pull", "never", "--no-deps"},
			secretstest.CAMount(t, ca), []string{"kafka-setup"})...)...)
	}
	if run := setup(fetchSecret(t, secrets.ClickHouseCA)); run.exitCode != 0 {
		t.Fatalf("kafka-setup with the stack's CA: exit status %d, stderr %q, want 0", run.exitCode, run.stderr)
	}
	run := setup(secretstest.NewCA(t).PEM)
	output := run.stdout + run.stderr
	if run.exitCode != 1 || !strings.Contains(output, "couldn't make the kafka_ingest database") || !strings.Contains(strings.ToLower(output), "certificate") {
		t.Errorf("kafka-setup with another CA: exit status %d, output %q; want 1, its first step named, and the certificate refused", run.exitCode, output)
	}
}

// The containers of the profile that run, Kafka's, ClickHouse's and
// Grafana's, hold no password, key or token in their environment, and only
// their own folders of the secrets volume. kafka-setup has exited by now;
// the Compose rule tests check its environment.
func TestNoPasswordInTheContainersEnvironment(t *testing.T) {
	f := newStackFetcher()
	for _, service := range []string{"kafka", "clickhouse", "grafana"} {
		secretstest.RequireOwnSecrets(t, f, service)
	}
}

// requireNoKafkaPassword fails the test unless text, which where names,
// holds neither Kafka password, naming each it holds by its place in held.
func requireNoKafkaPassword(t *testing.T, where, text string, held []string) {
	t.Helper()
	for i, password := range held {
		if strings.Contains(text, password) {
			t.Errorf("%s, of %d bytes, holds Kafka password %d, want neither", where, len(text), i)
		}
	}
}

// ClickHouse keeps neither Kafka password in system.query_log, where
// kafka-setup.sh's statement of the Kafka table is, nor in the table's
// statement in system.tables or SHOW CREATE TABLE, each of which must name
// kafka_sasl_password, so a read that found no table can't pass.
func TestNoKafkaPasswordInClickHousesTables(t *testing.T) {
	requireNoKafkaPasswordInTables(t, connectAdmin(t), kafkaPasswords(t))
}

// requireNoKafkaPasswordInTables fails the test if any password of held is
// in system.query_log or a statement of kafka_ingest's tables, read as admin,
// as TestNoKafkaPasswordInClickHousesTables says.
func requireNoKafkaPasswordInTables(t *testing.T, admin driver.Conn, held []string) {
	t.Helper()
	flushLogs(t, admin)
	logged := strings.Join(queryTexts(t, admin, "SELECT concat(query, ' ', exception) FROM system.query_log WHERE query ILIKE '%kafka_sasl%'"), "\n")
	if !strings.Contains(logged, "kafka_sasl_password") {
		t.Fatal("system.query_log holds no statement setting kafka_sasl_password, want kafka-setup.sh's")
	}
	requireNoKafkaPassword(t, "system.query_log", logged, held)
	statements := strings.Join(queryTexts(t, admin, "SELECT create_table_query FROM system.tables WHERE database = 'kafka_ingest'"), "\n")
	if !strings.Contains(statements, "kafka_sasl_password") {
		t.Fatal("system.tables holds no statement of kafka_ingest naming kafka_sasl_password, want the Kafka table's, which kafka-setup makes on " + composeUp)
	}
	requireNoKafkaPassword(t, "system.tables", statements, held)
	const showQueue = "SHOW CREATE TABLE kafka_ingest.events_queue"
	shown := strings.Join(queryTexts(t, admin, showQueue), "\n")
	if !strings.Contains(shown, "kafka_sasl_password") {
		t.Errorf("%s doesn't name kafka_sasl_password, want the Kafka table's statement", showQueue)
	}
	requireNoKafkaPassword(t, showQueue, shown, held)
}

// queryTexts returns query's rows of one string, read as conn.
func queryTexts(t *testing.T, conn driver.Conn, query string) []string {
	t.Helper()
	rows, err := conn.Query(t.Context(), query)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	defer func() {
		if err := rows.Close(); err != nil {
			t.Errorf("close rows: %v", err)
		}
	}()
	var texts []string
	for rows.Next() {
		var text string
		if err := rows.Scan(&text); err != nil {
			t.Fatalf("scan a row of %s: %v", query, err)
		}
		texts = append(texts, text)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return texts
}

// commandLines prints the command line of each process in a container, a
// line each; a process that ends while it reads is skipped.
const commandLines = `for f in /proc/[0-9]*/cmdline; do tr '\000' ' ' <"$f"; echo; done 2>/dev/null; exit 0`

// No process of the running containers has a Kafka password on its command
// line. Each container's lines must name its main program, so a read that
// found no process can't pass.
func TestNoKafkaPasswordOnACommandLine(t *testing.T) {
	held := kafkaPasswords(t)
	for service, program := range map[string]string{"kafka": "kafka.Kafka", "clickhouse": "clickhouse-server", "grafana": "grafana"} {
		lines := readCompose(t, "read the "+service+" container's command lines", "", "--profile", "kafka", "exec", "-T", service, "sh", "-c", commandLines)
		if !strings.Contains(lines, program) {
			t.Errorf("the %s container's command lines don't name %s, want its main program among them", service, program)
		}
		requireNoKafkaPassword(t, "the "+service+" container's command lines", lines, held)
	}
}

// filesHolding returns the files under dir, in service's container, that
// hold any of patterns, as grep finds them there with the patterns on its
// stdin, never on a command line.
func filesHolding(t *testing.T, service, dir string, patterns ...string) []string {
	t.Helper()
	run := runDocker(t, strings.Join(patterns, "\n")+"\n", composeArgs(t, "--profile", "kafka", "exec", "-T", service, "grep", "-r", "-l", "-F", "-f", "/dev/stdin", dir)...)
	switch run.exitCode {
	case 0:
		return strings.Fields(run.stdout)
	case 1:
		return nil
	}
	t.Fatalf("search the %s container's %s: grep exited with status %d", service, dir, run.exitCode)
	return nil
}

// Neither Kafka password is in the logs Docker keeps of the profile's
// containers, kafka-setup's and the secrets service's included, nor in
// ClickHouse's and Kafka's own log files. Each search must first find a word
// the logs hold, so a search that reads nothing can't pass.
func TestNoKafkaPasswordInTheLogs(t *testing.T) {
	requireNoKafkaPasswordInLogs(t, kafkaPasswords(t))
}

// requireNoKafkaPasswordInLogs fails the test if any password of held is in
// the logs, as TestNoKafkaPasswordInTheLogs says.
func requireNoKafkaPasswordInLogs(t *testing.T, held []string) {
	t.Helper()
	logs := readCompose(t, "read the containers' logs", "", "--profile", "kafka", "logs", "--no-color")
	if !strings.Contains(logs, "kafka-setup: done") {
		t.Error("the containers' logs don't hold kafka-setup's last line, want every container's logs")
	}
	requireNoKafkaPassword(t, "the containers' logs", logs, held)
	for service, dir := range map[string]string{"clickhouse": "/var/log/clickhouse-server", "kafka": "/opt/kafka/logs"} {
		if found := filesHolding(t, service, dir, "kafka"); len(found) == 0 {
			t.Errorf("no file in the %s container's %s holds the word kafka, want its logs", service, dir)
		}
		if found := filesHolding(t, service, dir, held...); len(found) > 0 {
			t.Errorf("the %s container's %q hold a Kafka password, want none", service, found)
		}
	}
}
