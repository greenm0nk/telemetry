//go:build kafkastack

// The pipeline dashboard's and the replay's tests against the kafka
// profile's stack, as kafka_stack_test.go's are: they read the dashboard's
// panels through Grafana's query API, signed in as viewer, as someone
// watching it, and run kafka-setup's replay as prototypes/README.md's drill
// runs it.

package kafka

import (
	"encoding/xml"
	"fmt"
	"math"
	"net/http"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/greenm0nk/telemetry/prototypes/grafana/grafanatest"
	"github.com/greenm0nk/telemetry/prototypes/ingest"
	"github.com/greenm0nk/telemetry/prototypes/paneltime"
	"github.com/greenm0nk/telemetry/prototypes/secrets"
)

// kafkaStatisticsConfig is ClickHouse's config of how often librdkafka
// reports each Kafka consumer's statistics, its lag among them.
const kafkaStatisticsConfig = "../clickhouse/config.d/kafka-statistics.xml"

// statisticsInterval returns how often librdkafka reports each consumer's
// lag, as kafkaStatisticsConfig sets it.
func statisticsInterval(t *testing.T) time.Duration {
	t.Helper()
	text, err := os.ReadFile(kafkaStatisticsConfig)
	if err != nil {
		t.Fatalf("read %s: %v", kafkaStatisticsConfig, err)
	}
	var config struct {
		IntervalMS int64 `xml:"kafka>statistics_interval_ms"`
	}
	if err := xml.Unmarshal(text, &config); err != nil || config.IntervalMS <= 0 {
		t.Fatalf("%s sets statistics_interval_ms to %d (%v), want a positive number of milliseconds", kafkaStatisticsConfig, config.IntervalMS, err)
	}
	return time.Duration(config.IntervalMS) * time.Millisecond
}

// drainBound bounds the wait for the lag to read 0 once every row has
// arrived, with statistics every stats: the consumer commits right after it
// inserts, the next statistics report the commit, and the panel's next look
// comes within a poll; doubled, with a flush interval, for a slow machine.
func drainBound(stats time.Duration) time.Duration {
	return 2 * (flushInterval + stats + stackPoll)
}

// freshBound bounds the time since the last stored row once the lag reads 0
// after every row arrived, with statistics every stats: the statistics that
// showed 0 came at most an interval after the last insert, and the look at
// the row's time comes within answerSlack of them.
func freshBound(stats time.Duration) time.Duration {
	return stats + answerSlack
}

const (
	// pipelineDashboard is the pipeline dashboard's file.
	pipelineDashboard = "../grafana/dashboards/kafka/pipeline.json"
	// The panels the tests read, by title.
	consumersPanel = "Consumers by partition"
	freshnessPanel = "Time since the last stored row"
	delayPanel     = "End-to-end delay"
	errorsPanel    = "Consumers' latest errors"
	// mainQueue is kafka-setup.sh's Kafka table, as the consumers panel names
	// it.
	mainQueue = "events_queue"
)

// flushInterval is the Kafka engine's at ClickHouse 26.8's defaults, which
// kafka-setup.sh's tables keep: a read of the topic ends, so its rows are
// inserted and its offsets committed, once it has run stream_flush_interval_ms,
// or once ten polls of stream_poll_timeout_ms, 500 ms, find nothing.
const flushInterval = 7500 * time.Millisecond

const (
	// outageBatches are the batches the outage drill sends while ClickHouse
	// is stopped, and outageFor how long it waits after the last before it
	// starts ClickHouse again: the least delay their rows can show.
	outageBatches = 5
	outageFor     = 10 * time.Second
	// clockGap is how far the clock of Docker's VM, which stored_at reads,
	// may be from the host's, which ingested_at reads.
	clockGap = time.Second
	// replayEvents are the events the replay test writes and replays.
	replayEvents = 5
	// replayTable is kafka-setup.sh's replay's scratch table.
	replayTable = "telemetry.events_replay"
	// replayTables counts the replay's view, Kafka table and scratch table.
	replayTables = "SELECT count() FROM system.tables WHERE (database = 'kafka_ingest' AND name IN ('replay_queue', 'replay_view')) " +
		"OR (database = 'telemetry' AND name = 'events_replay')"
)

// pipelineReader reads the pipeline dashboard's panels through the shared
// Grafana, signed in as viewer, as someone opening the dashboard does: each
// with its query as the dashboard holds it, over the range it opens with,
// ending at the look.
type pipelineReader struct {
	grafana *paneltime.Grafana
	panels  []paneltime.Panel
	span    time.Duration
}

// newPipelineReader reads the pipeline dashboard's panels and the range it
// opens with, and signs in as viewer, with the password fetched from the
// grafana container, once Grafana has refused a query with no session.
func newPipelineReader(t *testing.T) pipelineReader {
	t.Helper()
	dashboard, err := os.ReadFile(pipelineDashboard)
	if err != nil {
		t.Fatalf("read %s: %v", pipelineDashboard, err)
	}
	panels, err := paneltime.ParseDashboard(dashboard)
	if err != nil || len(panels) == 0 {
		t.Fatalf("read %s: %d panels, %v", pipelineDashboard, len(panels), err)
	}
	return pipelineReader{
		grafana: grafanatest.SignIn(t, grafanatest.URL, grafanatest.Viewer, fetchSecret(t, secrets.GrafanaViewer)),
		panels:  panels,
		span:    grafanatest.OpeningSpan(t, dashboard),
	}
}

// panel returns the panel called title, failing the test if there's none.
func (r pipelineReader) panel(t *testing.T, title string) paneltime.Panel {
	t.Helper()
	i := slices.IndexFunc(r.panels, func(p paneltime.Panel) bool { return p.Title == title })
	if i < 0 {
		t.Fatalf("%s has no panel %q", pipelineDashboard, title)
	}
	return r.panels[i]
}

// frames returns panel's answer over the range the dashboard opens with,
// ending now.
func (r pipelineReader) frames(t *testing.T, panel paneltime.Panel) ([]paneltime.Frame, error) {
	now := time.Now()
	return r.grafana.Frames(t.Context(), panel, paneltime.TimeRange{From: now.Add(-r.span), To: now})
}

// fieldNamed returns the values of f's field called name, nil if it has
// none.
func fieldNamed(f paneltime.Frame, name string) []any {
	i := slices.IndexFunc(f.Fields, func(field paneltime.Field) bool { return field.Name == name })
	if i < 0 {
		return nil
	}
	return f.Fields[i].Values
}

// fieldValues returns the values of the fields called name in frames, a
// panel's answer, in order.
func fieldValues(frames []paneltime.Frame, name string) []any {
	var values []any
	for _, f := range frames {
		values = append(values, fieldNamed(f, name)...)
	}
	return values
}

// mainQueueValues returns the value of column the consumers panel's answer,
// frames, shows for each partition of mainQueue's consumer, nil where it's
// unknown.
func mainQueueValues(frames []paneltime.Frame, column string) []any {
	var found []any
	for _, f := range frames {
		tables, values := fieldNamed(f, "table"), fieldNamed(f, column)
		for i, table := range tables {
			if table == mainQueue && i < len(values) {
				found = append(found, values[i])
			}
		}
	}
	return found
}

// lagAbove0 reports whether lag, a value a panel shows, is a number above 0.
func lagAbove0(lag any) bool {
	v, ok := lag.(float64)
	return ok && v > 0
}

// lagNot0 reports whether lag, a value a panel shows, is anything but the
// number 0: unknown, or above it.
func lagNot0(lag any) bool {
	v, ok := lag.(float64)
	return !ok || v != 0
}

// requirePosted posts a batch of one new event under app to url, failing the
// test unless the service answers 200, as it does once Kafka holds the event,
// when, as when says, ClickHouse is stopped or not.
func requirePosted(t *testing.T, url, app, when string) {
	t.Helper()
	if status, _ := postEvent(t, url, app); status != http.StatusOK {
		t.Fatalf("the service answered %d %s, want 200", status, when)
	}
}

// Every panel of the pipeline dashboard answers through Grafana's query API,
// as someone signed in as viewer opens it, over the range it opens with, once
// a query with no session has got a 401: a 200 and no query error. No answer
// holds either Kafka password, compared in the test's memory and never
// printed: the consumers' errors are the Kafka client's.
func TestEveryPipelinePanelAnswersAsViewer(t *testing.T) {
	held := kafkaPasswords(t)
	reader := newPipelineReader(t)
	for _, panel := range reader.panels {
		frames, err := reader.frames(t, panel)
		if err != nil {
			t.Errorf("through Grafana at %s: %v", grafanatest.URL, err)
			continue
		}
		requireNoKafkaPassword(t, "panel "+panel.Title+"'s answer", fmt.Sprint(frames), held)
	}
}

// The outage drill, as prototypes/README.md runs it. With ClickHouse stopped,
// the service answers each batch 200. Once the profile is up again, sent a
// batch each look, as the generator would send them, the consumers panel
// shows ClickHouse's consumer lagging, above 0; once the batches stop and
// their rows have arrived, the lag is back at 0 within drainBound, with the
// consumer's last poll under drainBound ago and its last commit no earlier
// than the restart, less clockGap, and the time since the last stored row
// under freshBound; the delay panel shows a delay of at least the outage over
// the minutes the backlog was stored; and each of the backlog's rows has
// stored_at that long after its ingested_at.
// The batches sent with ClickHouse up keep the lag above 0 between commits,
// where a look could miss a small backlog's alone: the consumer commits a few
// seconds after it reads the last record, and librdkafka reports the lag at
// the interval kafkaStatisticsConfig sets. The delay ties what the panels show
// to the outage.
func TestTheDashboardShowsAClickHouseOutageDrain(t *testing.T) {
	stats := statisticsInterval(t)
	url := serveKafka(t, nil)
	reader := newPipelineReader(t)
	app := newApp()
	var postedBy, restoringAt time.Time
	whileStopped(t, "clickhouse", func() {
		for range outageBatches {
			requirePosted(t, url, app, "while ClickHouse was stopped")
		}
		postedBy = time.Now()
		time.Sleep(outageFor)
		restoringAt = time.Now()
	})
	sent := outageBatches + awaitLag(t, reader, url, app)
	admin := connectAdmin(t)
	awaitRows(t, admin, app, sent)
	drain := drainBound(stats)
	awaitDrained(t, reader, drain)
	requirePolledAndCommitted(t, reader, drain, restoringAt)
	requireFresh(t, reader, freshBound(stats))
	requireBacklogDelayed(t, reader, restoringAt)
	requireRowsDelayed(t, admin, app, postedBy)
}

// awaitLag posts a batch of a new event under app to url, then looks at the
// consumers panel, each stackPoll, until it shows mainQueue's consumer with a
// lag above 0, for up to stackWait, and returns how many batches it posted.
func awaitLag(t *testing.T, reader pipelineReader, url, app string) uint64 {
	t.Helper()
	panel := reader.panel(t, consumersPanel)
	var posted uint64
	await(t, stackWait, func() string {
		requirePosted(t, url, app, "with ClickHouse up again")
		posted++
		frames, err := reader.frames(t, panel)
		if err != nil {
			return fmt.Sprintf("the consumers panel: %v", err)
		}
		lags := mainQueueValues(frames, "lag")
		if !slices.ContainsFunc(lags, lagAbove0) {
			return fmt.Sprintf("the consumers panel shows %s's lag as %v, want it above 0", mainQueue, lags)
		}
		return ""
	})
	return posted
}

// awaitDrained waits, for up to within, until the consumers panel shows each
// partition of mainQueue's consumer with a lag of 0.
func awaitDrained(t *testing.T, reader pipelineReader, within time.Duration) {
	t.Helper()
	panel := reader.panel(t, consumersPanel)
	await(t, within, func() string {
		frames, err := reader.frames(t, panel)
		if err != nil {
			return fmt.Sprintf("the consumers panel: %v", err)
		}
		lags := mainQueueValues(frames, "lag")
		if len(lags) == 0 || slices.ContainsFunc(lags, lagNot0) {
			return fmt.Sprintf("the consumers panel shows %s's lag as %v, want 0 for each partition", mainQueue, lags)
		}
		return ""
	})
}

// requirePolledAndCommitted fails the test unless the consumers panel shows
// mainQueue's consumer, in one row, with its last poll from 0 to under within
// ago, and its last commit no earlier than restoringAt, less clockGap,
// floored to the second, as the commit's DateTime is; Grafana sends that as
// milliseconds since 1970.
func requirePolledAndCommitted(t *testing.T, reader pipelineReader, within time.Duration, restoringAt time.Time) {
	t.Helper()
	frames, err := reader.frames(t, reader.panel(t, consumersPanel))
	if err != nil {
		t.Fatalf("through Grafana at %s: %v", grafanatest.URL, err)
	}
	polled := mainQueueValues(frames, "seconds_since_last_poll")
	if v, ok := onlyNumber(polled); !ok || v < 0 || v >= within.Seconds() {
		t.Errorf("the consumers panel shows %s's seconds since its last poll as %v, want one value from 0 to under %v", mainQueue, polled, within)
	}
	earliest := time.Unix(restoringAt.Add(-clockGap).Unix(), 0)
	committed := mainQueueValues(frames, "last_commit")
	if v, ok := onlyNumber(committed); !ok || time.UnixMilli(int64(v)).Before(earliest) {
		t.Errorf("the consumers panel shows %s's last commit as %v ms since 1970, want one time from %v on, the restart less the clocks' gap", mainQueue, committed, earliest)
	}
}

// onlyNumber returns values' one value, and whether it has one value, a
// number.
func onlyNumber(values []any) (float64, bool) {
	if len(values) != 1 {
		return 0, false
	}
	v, ok := values[0].(float64)
	return v, ok
}

// requireFresh fails the test unless the freshness panel shows the time since
// the last stored row from 0 to under within: below 0, the view would
// subtract the wrong way round.
func requireFresh(t *testing.T, reader pipelineReader, within time.Duration) {
	t.Helper()
	frames, err := reader.frames(t, reader.panel(t, freshnessPanel))
	if err != nil {
		t.Fatalf("through Grafana at %s: %v", grafanatest.URL, err)
	}
	seconds := fieldValues(frames, "seconds_since_last_stored")
	if v, ok := onlyNumber(seconds); !ok || v < 0 || v >= within.Seconds() {
		t.Errorf("the freshness panel shows %v seconds since the last stored row, want one value from 0 to under %v", seconds, within)
	}
}

// requireBacklogDelayed fails the test unless the delay panel, over the
// minutes from restoringAt's on, shows a most of at least outageFor, less
// clockGap: the backlog's rows were stored after restoringAt.
func requireBacklogDelayed(t *testing.T, reader pipelineReader, restoringAt time.Time) {
	t.Helper()
	tr := paneltime.TimeRange{From: restoringAt.Truncate(time.Minute), To: time.Now().Add(time.Minute)}
	frames, err := reader.grafana.Frames(t.Context(), reader.panel(t, delayPanel), tr)
	if err != nil {
		t.Fatalf("through Grafana at %s: %v", grafanatest.URL, err)
	}
	most := math.Inf(-1)
	for _, value := range fieldValues(frames, "delay_max") {
		if v, ok := value.(float64); ok {
			most = max(most, v)
		}
	}
	if want := (outageFor - clockGap).Seconds(); most < want {
		t.Errorf("the delay panel's most from %v on is %v s, want at least %v s, the outage less the clocks' gap", tr.From, most, want)
	}
}

// requireRowsDelayed fails the test unless each of the outageBatches rows
// under app ingested by postedBy, the backlog, has stored_at at least
// outageFor, less clockGap, after its ingested_at: ClickHouse filled
// stored_at as the consumer's view inserted the row.
func requireRowsDelayed(t *testing.T, admin driver.Conn, app string, postedBy time.Time) {
	t.Helper()
	var rows uint64
	var least int64
	const backlog = "SELECT count(), min(toUnixTimestamp64Micro(stored_at) - toUnixTimestamp64Micro(ingested_at)) FROM telemetry.events " +
		"WHERE app = ? AND toUnixTimestamp64Micro(ingested_at) <= ?"
	if err := admin.QueryRow(t.Context(), backlog, app, postedBy.UnixMicro()).Scan(&rows, &least); err != nil {
		t.Fatalf("read the backlog's delays: %v", err)
	}
	if delay := time.Duration(least) * time.Microsecond; rows != outageBatches || delay < outageFor-clockGap {
		t.Errorf("%d backlog rows under %s, the least stored %v after its ingest; want %d, each at least %v after", rows, app, delay, outageBatches, outageFor-clockGap)
	}
}

// requireErrorShown fails the test unless the errors panel shows one of
// mainQueue's errors, and its answer holds no password of held.
func requireErrorShown(t *testing.T, reader pipelineReader, held []string) {
	t.Helper()
	frames, err := reader.frames(t, reader.panel(t, errorsPanel))
	if err != nil {
		t.Fatalf("through Grafana at %s: %v", grafanatest.URL, err)
	}
	if tables := fieldValues(frames, "table"); !slices.Contains(tables, mainQueue) {
		t.Errorf("the errors panel shows errors of the tables %v, want one of %s's", tables, mainQueue)
	}
	requireNoKafkaPassword(t, "panel "+errorsPanel+"'s answer", fmt.Sprint(frames), held)
}

// runSetupMode runs kafka-setup.sh's mode with docker compose run, as
// prototypes/README.md's replay drill does, the profile up.
func runSetupMode(t *testing.T, mode string) {
	t.Helper()
	requireCompose(t, "run kafka-setup "+mode, "--profile", "kafka", "run", "--rm", "--pull", "never", "--no-deps", "kafka-setup", mode)
}

// finalCount counts table's rows with FINAL, one a key, under the app its
// argument names.
func finalCount(table string) string {
	return "SELECT count() FROM " + table + " FINAL WHERE app = ?"
}

// The replay drill, as prototypes/README.md runs it, through kafka-setup's
// replay mode: once the test's events are stored, a second consumer group
// reads the topic from its start into the scratch table, whose count of the
// test's app with FINAL comes to match telemetry.events' with FINAL, never
// more, within weekWait, since it reads every record the topic holds first,
// the week's among them. The replay's Kafka table's statement holds a Kafka
// password too, so neither is then in ClickHouse's tables or the logs, as the
// main table's tests check; remove-replay then leaves none of the replay's
// tables. A failed run removes the replay as it ends.
func TestAReplayMatchesTheStoredEvents(t *testing.T) {
	admin := connectAdmin(t)
	sink := openStackSink(t, nil)
	app := newApp()
	records := make([]ingest.Record, replayEvents)
	for i := range records {
		records[i] = newStackRecord(t, app)
	}
	write(t, sink, records...)
	awaitRows(t, admin, app, replayEvents)
	t.Cleanup(func() {
		if t.Failed() {
			runSetupMode(t, "remove-replay")
		}
	})
	runSetupMode(t, "replay")
	stored := requireCount(t, admin, finalCount("telemetry.events"), app)
	await(t, weekWait, func() string {
		n := requireCount(t, admin, finalCount(replayTable), app)
		if n > stored {
			t.Fatalf("%s FINAL holds %d rows under %s, more than telemetry.events' %d", replayTable, n, app, stored)
		}
		if n < stored {
			return fmt.Sprintf("%s FINAL holds %d rows under %s, want telemetry.events' %d", replayTable, n, app, stored)
		}
		return ""
	})
	held := kafkaPasswords(t)
	requireNoKafkaPasswordInTables(t, admin, held)
	requireNoKafkaPasswordInLogs(t, held)
	runSetupMode(t, "remove-replay")
	if n := requireCount(t, admin, replayTables); n != 0 {
		t.Errorf("ClickHouse holds %d of the replay's view, Kafka table and scratch table after remove-replay, want none", n)
	}
}
