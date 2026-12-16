package kafka

import (
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/internal/shelltest"
)

// setupScript is the script, in this package's folder.
const setupScript = "kafka-setup.sh"

// fakeClient stands in for ClickHouse's client. It records each call n, from
// 1, beside itself: its arguments, a line each, with --config-file's file
// named FILE, in argv-n; that file's contents in config-n; and its stdin in
// stdin-n. A call fails if a fail-n file is there, printing its stdin on
// stderr, as an error quoting the statement would.
const fakeClient = `#!/bin/bash
dir=${0%/*}
n=1
while [[ -e $dir/stdin-$n ]]; do n=$((n + 1)); done
args= config= next=
for arg in "$@"; do
  if [[ $next == 1 ]]; then config=$arg; args+=FILE$'\n'; next=; continue; fi
  if [[ $arg == --config-file ]]; then next=1; fi
  args+=$arg$'\n'
done
printf '%s' "$args" > "$dir/argv-$n"
cat "$config" > "$dir/config-$n"
cat > "$dir/stdin-$n"
if [[ -e $dir/fail-$n ]]; then
  cat "$dir/stdin-$n" >&2
  exit 1
fi
`

// clientCall is what a call of the fake client got: its arguments, its
// config file's contents, and its stdin.
type clientCall struct {
	argv, config, stdin string
}

// setupRun is what a run of kafka-setup.sh did: its exit status and output,
// its secrets folder, each call of the client, in order, and what it left in
// TMPDIR.
type setupRun struct {
	shelltest.Result
	secrets string
	calls   []clientCall
	left    []os.DirEntry
}

// runSetup runs kafka-setup.sh with bash and args, as compose.yaml's
// kafka-setup service runs it, with secrets in its secrets folder, a value by
// file name, the fake client in the client's place, a TMPDIR of its own, and
// the client's call failAt failing, if it isn't 0.
func runSetup(t *testing.T, secrets map[string]string, failAt int, args ...string) setupRun {
	t.Helper()
	fakes, tmp := t.TempDir(), t.TempDir()
	writeFile(t, fakes, "clickhouse", fakeClient)
	if failAt != 0 {
		writeFile(t, fakes, "fail-"+strconv.Itoa(failAt), "")
	}
	run := setupRun{secrets: writeSecrets(t, secrets)}
	run.Result = shelltest.Run(t, shelltest.Script{
		Path: setupScript,
		Args: args,
		Dir:  t.TempDir(),
		Env: []string{
			"PATH=" + os.Getenv("PATH"),
			"TELEMETRY_SECRETS_DIR=" + run.secrets,
			"TMPDIR=" + filepath.ToSlash(tmp),
		},
		Fakes: fakes,
	})
	run.calls = clientCalls(t, fakes)
	left, err := os.ReadDir(tmp)
	if err != nil {
		t.Fatalf("list TMPDIR: %v", err)
	}
	run.left = left
	return run
}

// clientCalls returns what each call of the fake client in fakes recorded,
// in order.
func clientCalls(t *testing.T, fakes string) []clientCall {
	t.Helper()
	var calls []clientCall
	for n := 1; ; n++ {
		argv, ran := readOptional(t, filepath.Join(fakes, "argv-"+strconv.Itoa(n)))
		if !ran {
			return calls
		}
		call := clientCall{argv: argv}
		call.config, _ = readOptional(t, filepath.Join(fakes, "config-"+strconv.Itoa(n)))
		call.stdin, _ = readOptional(t, filepath.Join(fakes, "stdin-"+strconv.Itoa(n)))
		calls = append(calls, call)
	}
}

// setupSecrets are kafka-setup's two files, as make-secrets.sh makes them:
// kafka_setup's ClickHouse password, and the clickhouse user's Kafka one.
func setupSecrets() map[string]string {
	return map[string]string{"clickhouse": setupPassword, "kafka": clickhousePassword}
}

const (
	// clientArgs are the arguments kafka-setup.sh runs the client with, its
	// config file named FILE.
	clientArgs = "client\n--config-file\nFILE\n--host\nclickhouse\n--multiquery\n"
	// databaseSQL and viewSQL are the first and last statements kafka-setup.sh
	// runs, and queueStart how the second, the Kafka table's, starts.
	databaseSQL = "CREATE DATABASE IF NOT EXISTS kafka_ingest ENGINE = Memory;\n"
	viewSQL     = "CREATE MATERIALIZED VIEW IF NOT EXISTS kafka_ingest.events_view TO telemetry.events\n" +
		"DEFINER = CURRENT_USER SQL SECURITY DEFINER\nAS SELECT * FROM kafka_ingest.events_queue;\n"
	queueStart = "CREATE TABLE IF NOT EXISTS kafka_ingest.events_queue\n(\n"
	// The replay's statements, in the order its mode runs them after
	// databaseSQL: removing a replay made before, the view first; the scratch
	// table, with the events table's structure; the start of its Kafka
	// table's; and its view.
	removeReplaySQL = "DROP VIEW IF EXISTS kafka_ingest.replay_view;\nDROP TABLE IF EXISTS kafka_ingest.replay_queue;\n" +
		"DROP TABLE IF EXISTS telemetry.events_replay;\n"
	scratchSQL       = "CREATE TABLE telemetry.events_replay AS telemetry.events;\n"
	replayQueueStart = "CREATE TABLE IF NOT EXISTS kafka_ingest.replay_queue\n(\n"
	replayViewSQL    = "CREATE MATERIALIZED VIEW IF NOT EXISTS kafka_ingest.replay_view TO telemetry.events_replay\n" +
		"DEFINER = CURRENT_USER SQL SECURITY DEFINER\nAS SELECT * FROM kafka_ingest.replay_queue;\n"
	// setupUsage is the line kafka-setup.sh refuses an argument it doesn't
	// take with.
	setupUsage = "kafka-setup: it takes no argument, to make the consumer, or one: replay, to replay the topic into telemetry.events_replay, " +
		"or remove-replay, to remove the replay\n"
)

// queueEnd returns how a Kafka table's statement ends, its columns aside,
// which the clickhouse package's test checks: the Kafka engine, reading the
// topic from kafka's INTERNAL listener as the clickhouse user, with password,
// by SCRAM-SHA-512, in the consumer group consumerGroup, each record a JSON
// event, a record it can't read sent to the dead letter queue.
func queueEnd(consumerGroup, password string) string {
	return "\n)\nENGINE = Kafka\nSETTINGS kafka_broker_list = 'kafka:19092',\n" +
		"    kafka_topic_list = '" + topic + "',\n" +
		"    kafka_group_name = '" + consumerGroup + "',\n" +
		"    kafka_format = 'JSONEachRow',\n" +
		"    kafka_security_protocol = 'sasl_plaintext',\n" +
		"    kafka_sasl_mechanism = 'SCRAM-SHA-512',\n" +
		"    kafka_sasl_username = 'clickhouse',\n" +
		"    kafka_sasl_password = '" + password + "',\n" +
		"    kafka_handle_error_mode = 'dead_letter_queue';\n"
}

// requireNoSetupPassword fails the test if the client's arguments or the
// script's output hold either password.
func requireNoSetupPassword(t *testing.T, run setupRun) {
	t.Helper()
	texts := map[string]string{"stdout": run.Stdout, "stderr": run.Stderr}
	for i, call := range run.calls {
		texts["call "+strconv.Itoa(i+1)+"'s arguments"] = call.argv
	}
	requireNoValue(t, texts, setupPassword, clickhousePassword)
}

// requireCleanedUp fails the test unless run left nothing in TMPDIR: its
// client config, which holds kafka_setup's password, is gone.
func requireCleanedUp(t *testing.T, run setupRun) {
	t.Helper()
	if len(run.left) != 0 {
		t.Errorf("kafka-setup.sh left %d entries in TMPDIR, want none: its client config holds a password", len(run.left))
	}
}

// requireSignedIn fails the test unless run called the client calls times,
// each with clientArgs and kafka_setup's config, which signs in over TLS
// alone, 1.2 or later, to a ClickHouse whose certificate the CA in the secrets
// folder signed, for the host the client dials, trusting no other CA.
func requireSignedIn(t *testing.T, run setupRun, calls int) {
	t.Helper()
	if len(run.calls) != calls {
		t.Fatalf("the client ran %d times, want %d", len(run.calls), calls)
	}
	config := "<config><user>kafka_setup</user><password>" + setupPassword + "</password><secure>1</secure><port>9440</port>\n" +
		"<openSSL><client><caConfig>" + run.secrets + "/clickhouse-ca.crt</caConfig><loadDefaultCAFile>false</loadDefaultCAFile>\n" +
		"<verificationMode>strict</verificationMode><extendedVerification>true</extendedVerification>\n" +
		"<disableProtocols>sslv2,sslv3,tlsv1,tlsv1_1</disableProtocols></client></openSSL></config>\n"
	for i, call := range run.calls {
		if call.argv != clientArgs || call.config != config {
			t.Errorf("call %d ran with %q, and a config of %d bytes; want %q, and kafka_setup's config, of %d bytes", i+1, call.argv, len(call.config), clientArgs, len(config))
		}
	}
}

// requireSQL fails the test unless each call of run that want names, by its
// place from 0, got exactly that SQL.
func requireSQL(t *testing.T, run setupRun, want map[int]string) {
	t.Helper()
	for i, sql := range want {
		if got := run.calls[i].stdin; got != sql {
			t.Errorf("call %d's SQL %q, want %q", i+1, got, sql)
		}
	}
}

// With both passwords made and no argument, kafka-setup.sh signs in as
// kafka_setup, with its password in a config file it then removes, makes the
// Memory database, the Kafka table, with the clickhouse user's Kafka password
// in its SQL on the client's stdin, and the view, and exits 0, printing names
// only.
func TestKafkaSetupMakesTheConsumer(t *testing.T) {
	run := runSetup(t, setupSecrets(), 0)
	requireNoSetupPassword(t, run)
	requireCleanedUp(t, run)
	want := "kafka-setup: kafka_ingest is there\nkafka-setup: kafka_ingest.events_queue is there\nkafka-setup: kafka_ingest.events_view is there\nkafka-setup: done\n"
	if run.ExitCode != 0 || run.Stdout != want || run.Stderr != "" {
		t.Errorf("exit status %d, stdout %q, stderr %q; want 0, %q and nothing", run.ExitCode, run.Stdout, run.Stderr, want)
	}
	requireSignedIn(t, run, 3)
	requireSQL(t, run, map[int]string{0: databaseSQL, 2: viewSQL})
	queue := run.calls[1].stdin
	if !strings.HasPrefix(queue, queueStart) || !strings.HasSuffix(queue, queueEnd(group, clickhousePassword)) {
		t.Errorf("call 2's SQL, of %d bytes, doesn't start with %q and end with the Kafka engine's settings, the clickhouse user's password among them", len(queue), queueStart)
	}
}

// replayStamp is the layout of the time, to the second, in UTC, that ends a
// replay's consumer group.
const replayStamp = "20060102T150405Z"

// replayGroupIn returns the consumer group sql, a replay's Kafka table's
// statement, names, failing the test unless it's names.sh's replay prefix
// followed by a time in replayStamp's layout.
func replayGroupIn(t *testing.T, sql string) string {
	t.Helper()
	prefix := replayPrefix(t)
	m := regexp.MustCompile(`kafka_group_name = '(` + regexp.QuoteMeta(prefix) + `\d{8}T\d{6}Z)'`).FindStringSubmatch(sql)
	if m == nil {
		t.Fatalf("the replay's Kafka table, of %d bytes, names no consumer group of names.sh's replay prefix, %s, then a time to the second", len(sql), prefix)
	}
	return m[1]
}

// With both passwords made, replay removes a replay made before, the view
// first, then makes the scratch table with the events table's structure; a
// Kafka table reading the topic in a new consumer group, the replay prefix
// and the second it began, with the clickhouse user's Kafka password in its
// SQL on the client's stdin; and the view into the scratch table. It signs in
// as kafka_setup throughout, removes its config, and exits 0, printing names
// only.
func TestKafkaSetupMakesAReplay(t *testing.T) {
	before := time.Now().UTC().Truncate(time.Second)
	run := runSetup(t, setupSecrets(), 0, "replay")
	after := time.Now().UTC()
	requireNoSetupPassword(t, run)
	requireCleanedUp(t, run)
	requireSignedIn(t, run, 5)
	requireSQL(t, run, map[int]string{0: databaseSQL, 1: removeReplaySQL, 2: scratchSQL, 4: replayViewSQL})
	queue := run.calls[3].stdin
	replayGroup := replayGroupIn(t, queue)
	if !strings.HasPrefix(queue, replayQueueStart) || !strings.HasSuffix(queue, queueEnd(replayGroup, clickhousePassword)) {
		t.Errorf("call 4's SQL, of %d bytes, doesn't start with %q and end with the Kafka engine's settings, the clickhouse user's password among them", len(queue), replayQueueStart)
	}
	if began, err := time.Parse(replayStamp, strings.TrimPrefix(replayGroup, replayPrefix(t))); err != nil || began.Before(before) || began.After(after) {
		t.Errorf("the replay's consumer group %s began at %v (%v), want a time from %v to %v, so each replay's group is new", replayGroup, began, err, before, after)
	}
	want := "kafka-setup: kafka_ingest is there\nkafka-setup: no replay is there\nkafka-setup: telemetry.events_replay is there\n" +
		"kafka-setup: kafka_ingest.replay_queue is there\nkafka-setup: kafka_ingest.replay_view is there\n" +
		"kafka-setup: replaying " + topic + " from its start in the consumer group " + replayGroup + "\nkafka-setup: done\n"
	if run.ExitCode != 0 || run.Stdout != want || run.Stderr != "" {
		t.Errorf("exit status %d, stdout %q, stderr %q; want 0, %q and nothing", run.ExitCode, run.Stdout, run.Stderr, want)
	}
}

// With both passwords made, remove-replay drops the replay's view, Kafka
// table and scratch table, where they're there, the view first, signed in as
// kafka_setup, and exits 0, printing names only.
func TestKafkaSetupRemovesTheReplay(t *testing.T) {
	run := runSetup(t, setupSecrets(), 0, "remove-replay")
	requireNoSetupPassword(t, run)
	requireCleanedUp(t, run)
	requireSignedIn(t, run, 2)
	requireSQL(t, run, map[int]string{0: databaseSQL, 1: removeReplaySQL})
	want := "kafka-setup: kafka_ingest is there\nkafka-setup: no replay is there\nkafka-setup: done\n"
	if run.ExitCode != 0 || run.Stdout != want || run.Stderr != "" {
		t.Errorf("exit status %d, stdout %q, stderr %q; want 0, %q and nothing", run.ExitCode, run.Stdout, run.Stderr, want)
	}
}

// An argument kafka-setup.sh doesn't take, or a second one, stops it before
// it reads a password or runs the client, with one line saying what it takes.
func TestKafkaSetupRefusesAnArgumentItDoesntTake(t *testing.T) {
	for _, args := range [][]string{{"replays"}, {"replay", "now"}, {"remove-replay", "remove-replay"}} {
		run := runSetup(t, setupSecrets(), 0, args...)
		if run.ExitCode != 1 || run.Stdout != "" || run.Stderr != setupUsage || len(run.calls) != 0 {
			t.Errorf("arguments %q: exit status %d, stdout %q, stderr %q, client ran %d times; want 1, nothing, %q and not run", args, run.ExitCode, run.Stdout, run.Stderr, len(run.calls), setupUsage)
		}
		requireCleanedUp(t, run)
	}
}

// A password file that's missing or not in make-secrets.sh's form stops
// kafka-setup.sh before the client runs, with one line naming the password
// and the file, never the value.
func TestKafkaSetupRefusesAPasswordNotMade(t *testing.T) {
	for file, what := range map[string]string{"clickhouse": "kafka_setup's ClickHouse password", "kafka": "the clickhouse user's Kafka password"} {
		for _, refused := range refusedPasswords {
			t.Run(file+" "+refused.desc, func(t *testing.T) {
				secrets := setupSecrets()
				secrets[file] = refused.value
				if refused.missing {
					delete(secrets, file)
				}
				run := runSetup(t, secrets, 0)
				want := "kafka-setup: " + what + ", " + run.secrets + "/" + file +
					", is missing, empty or not 48 lowercase hex digits: start the profile with " + composeUp + ", which runs the secrets service first\n"
				if run.ExitCode != 1 || run.Stdout != "" || run.Stderr != want || len(run.calls) != 0 {
					t.Errorf("exit status %d, stdout %q, stderr of %d bytes, client ran %d times; want 1, nothing, %q and not run", run.ExitCode, run.Stdout, len(run.Stderr), len(run.calls), want)
				}
				requireNoValue(t, map[string]string{"stderr": run.Stderr}, refused.value)
				requireNoSetupPassword(t, run)
			})
		}
	}
}

// A statement the client fails, in any mode, stops kafka-setup.sh with
// status 1 and a line naming the step, after removing its client config; a
// Kafka table's failure drops the client's output, which could quote the
// password.
func TestKafkaSetupNamesTheStepThatFails(t *testing.T) {
	const (
		database = "kafka-setup: kafka_ingest is there\n"
		removed  = "kafka-setup: no replay is there\n"
		scratch  = "kafka-setup: telemetry.events_replay is there\n"
		dropped  = ", the Kafka table; the client's output is dropped, since it could quote the password\n"
	)
	for _, r := range []struct {
		mode           string
		failAt         int
		stdout, stderr string
	}{
		{"", 1, "", databaseSQL + "kafka-setup: couldn't make the kafka_ingest database\n"},
		{"", 2, database, "kafka-setup: couldn't make kafka_ingest.events_queue" + dropped},
		{"", 3, database + "kafka-setup: kafka_ingest.events_queue is there\n",
			viewSQL + "kafka-setup: couldn't make kafka_ingest.events_view, the view into telemetry.events\n"},
		{"replay", 2, database, removeReplaySQL +
			"kafka-setup: couldn't remove the replay: kafka_ingest.replay_view, kafka_ingest.replay_queue and telemetry.events_replay\n"},
		{"replay", 3, database + removed, scratchSQL + "kafka-setup: couldn't make telemetry.events_replay, the replay's scratch table\n"},
		{"replay", 4, database + removed + scratch, "kafka-setup: couldn't make kafka_ingest.replay_queue" + dropped},
		{"replay", 5, database + removed + scratch + "kafka-setup: kafka_ingest.replay_queue is there\n",
			replayViewSQL + "kafka-setup: couldn't make kafka_ingest.replay_view, the view into telemetry.events_replay\n"},
		{"remove-replay", 2, database, removeReplaySQL +
			"kafka-setup: couldn't remove the replay: kafka_ingest.replay_view, kafka_ingest.replay_queue and telemetry.events_replay\n"},
	} {
		t.Run(r.mode+" call "+strconv.Itoa(r.failAt), func(t *testing.T) {
			run := runSetup(t, setupSecrets(), r.failAt, strings.Fields(r.mode)...)
			requireNoSetupPassword(t, run)
			requireCleanedUp(t, run)
			if run.ExitCode != 1 || run.Stdout != r.stdout || run.Stderr != r.stderr {
				t.Errorf("exit status %d, stdout %q, stderr of %d bytes; want 1, %q and %q", run.ExitCode, run.Stdout, len(run.Stderr), r.stdout, r.stderr)
			}
		})
	}
}
