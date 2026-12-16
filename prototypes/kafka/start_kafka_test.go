package kafka

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/greenm0nk/telemetry/internal/shelltest"
)

const (
	// startScript is the script, in this package's folder.
	startScript = "start-kafka.sh"
	// readyMarker is the file start-kafka.sh writes in TMPDIR once the
	// broker is set up, which compose.yaml's health check tests.
	readyMarker = "kafka-ready"
	// brokerHeap is the broker's heap, which compose.yaml sets.
	brokerHeap = "-Xmx512m -Xms512m"
	// topicConfigs are the topic's configs start-kafka.sh sets.
	topicConfigs = "compression.type=zstd,retention.ms=604800000,retention.bytes=2147483648,segment.bytes=67108864"
)

// fakeTool stands in for each of Kafka's tools but the broker's. Each but
// kafka-storage.sh, which runs before the broker starts, first waits for the
// broker's record, so the broker's TERM trap is set before a step can fail;
// with none in 60 seconds, it fails, saying so on stderr. It records each
// call, a line in calls beside its bin folder: the tool, its heap options,
// and its arguments, with --add-config-file's file named FILE, whose
// contents it appends to scram. A hold-<tool> file then holds the call until
// the broker has written stopped, for 60 seconds at most, and fails it.
// random-uuid prints a cluster ID, and records whether the marker was in
// TMPDIR, in at-start. A call fails if a fail-<tool> file names one of its
// arguments, printing the file it read.
const fakeTool = `#!/bin/bash
home=${0%/*}/..
tool=${0##*/}
# await succeeds once the file $1 is there, looking every 0.1 s for 60 s.
await() {
  local i
  for ((i = 0; i < 600; i++)); do
    if [[ -e $1 ]]; then return 0; fi
    sleep 0.1
  done
  return 1
}
if [[ $tool != kafka-storage.sh ]] && ! await "$home/broker"; then
  printf 'fake %s: the broker wrote no record within 60 s\n' "$tool" >&2
  exit 1
fi
line="$tool heap=${KAFKA_HEAP_OPTS-unset}"
read_file= next=
for arg in "$@"; do
  if [[ $next == 1 ]]; then
    read_file=$(<"$arg")
    printf '%s\n' "$read_file" >> "$home/scram"
    line+=" FILE"
    next=
    continue
  fi
  if [[ $arg == --add-config-file ]]; then next=1; fi
  line+=" $arg"
done
printf '%s\n' "$line" >> "$home/calls"
if [[ -e $home/hold-$tool ]]; then
  if ! await "$home/stopped"; then
    printf 'fake %s: the broker wrote no stopped within 60 s\n' "$tool" >&2
  fi
  exit 1
fi
if [[ $1 == random-uuid ]]; then
  if [[ -e $TMPDIR/` + readyMarker + ` ]]; then state=present; else state=absent; fi
  printf '%s' "$state" > "$home/at-start"
  printf '%s\n' fake-cluster-id
fi
if [[ -e $home/fail-$tool && " $* " == *" $(<"$home/fail-$tool") "* ]]; then
  printf 'failed: %s\n' "$read_file"
  printf 'failed: %s\n' "$read_file" >&2
  exit 1
fi
`

// fakeBroker stands in for kafka-server-start.sh. It traps TERM first, then
// records its heap options and its arguments, a line each, in broker beside
// its bin folder, so a tool that sees the record knows TERM is trapped. It
// runs until the marker is in TMPDIR, for 60 seconds at most, or until TERM
// stops it, which it records in stopped, then exits 143; with a slow-stop
// file beside its bin folder, it waits a second first.
const fakeBroker = `#!/bin/bash
home=${0%/*}/..
stop() {
  if [[ -e $home/slow-stop ]]; then sleep 1; fi
  : > "$home/stopped"
  exit 143
}
trap stop TERM
printf '%s\n' "heap=${KAFKA_HEAP_OPTS-unset}" "$@" > "$home/broker"
for ((i = 0; i < 600; i++)); do
  if [[ -e $TMPDIR/` + readyMarker + ` ]]; then exit 0; fi
  sleep 0.1
done
exit 3
`

// kafkaTools are the tools start-kafka.sh runs but the broker.
var kafkaTools = []string{"kafka-storage.sh", "kafka-topics.sh", "kafka-configs.sh", "kafka-acls.sh"}

// startSetup is a run of start-kafka.sh to make: its secrets folder's files,
// a value by name, the tool to fail, with the argument that picks the call,
// if any, the tool to hold until the broker stops, if any, whether the broker
// takes a second to stop, and whether its data folder was formatted before.
type startSetup struct {
	secrets          map[string]string
	failTool, failOn string
	heldTool         string
	slowStop         bool
	formatted        bool
}

// startRun is what a run of start-kafka.sh did: its exit status and output,
// its secrets folder, its data folder, the LOCAL listener it was given, each
// call of a tool, the broker's record, what the SCRAM upserts read, whether
// the marker was there as it started and after it ended, and whether TERM
// stopped the broker.
type startRun struct {
	shelltest.Result
	secrets, data, local   string
	calls                  []string
	broker, scram, atStart string
	marked, stopped        bool
}

// listenLocal returns the address of a new listener on 127.0.0.1 that takes
// each connection and closes it, standing in for the LOCAL listener, which
// start-kafka.sh waits for. Its goroutine ends when the test does.
func listenLocal(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on 127.0.0.1: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if errors.Is(err, net.ErrClosed) {
				return
			}
			if err == nil {
				_ = c.Close()
			}
		}
	}()
	return l.Addr().String()
}

// startHome is what a run of start-kafka.sh runs with: the fake Kafka's home,
// the TMPDIR it marks, and the environment, with the run's secrets folder,
// data folder and LOCAL listener in run.
type startHome struct {
	home, tmp string
	env       []string
	run       startRun
}

// makeStartHome makes what start-kafka.sh runs with, as compose.yaml's kafka
// service runs it: s's secrets, fake tools in a Kafka home of their own, a
// data folder, holding a meta.properties if s says it was formatted, the
// broker's heap, a LOCAL listener that answers, and a marker from a start
// before.
func makeStartHome(t *testing.T, s startSetup) startHome {
	t.Helper()
	home, tmp, data := t.TempDir(), t.TempDir(), t.TempDir()
	if s.formatted {
		writeFile(t, data, "meta.properties", "cluster.id=formatted-before\nnode.id=1\nversion=1\n")
	}
	bin := filepath.Join(home, "bin")
	if err := os.Mkdir(bin, 0o700); err != nil {
		t.Fatalf("make the fake Kafka's bin: %v", err)
	}
	for _, tool := range kafkaTools {
		writeFile(t, bin, tool, fakeTool)
	}
	writeFile(t, bin, "kafka-server-start.sh", fakeBroker)
	if s.failTool != "" {
		writeFile(t, home, "fail-"+s.failTool, s.failOn)
	}
	if s.heldTool != "" {
		writeFile(t, home, "hold-"+s.heldTool, "")
	}
	if s.slowStop {
		writeFile(t, home, "slow-stop", "")
	}
	writeFile(t, tmp, readyMarker, "")
	run := startRun{secrets: writeSecrets(t, s.secrets), data: filepath.ToSlash(data), local: listenLocal(t)}
	return startHome{home: home, tmp: tmp, run: run, env: []string{
		"PATH=" + os.Getenv("PATH"),
		"TELEMETRY_SECRETS_DIR=" + run.secrets,
		"TELEMETRY_KAFKA_HOME=" + filepath.ToSlash(home),
		"TELEMETRY_KAFKA_DATA=" + run.data,
		"TELEMETRY_KAFKA_LOCAL=" + run.local,
		"TMPDIR=" + filepath.ToSlash(tmp),
		"KAFKA_HEAP_OPTS=" + brokerHeap,
	}}
}

// finish returns h's run as result ended it, with what the fakes recorded.
func (h startHome) finish(t *testing.T, result shelltest.Result) startRun {
	t.Helper()
	run := h.run
	run.Result = result
	calls, _ := readOptional(t, filepath.Join(h.home, "calls"))
	run.calls = strings.Split(strings.TrimSuffix(calls, "\n"), "\n")
	run.broker, _ = readOptional(t, filepath.Join(h.home, "broker"))
	run.scram, _ = readOptional(t, filepath.Join(h.home, "scram"))
	run.atStart, _ = readOptional(t, filepath.Join(h.home, "at-start"))
	_, run.marked = readOptional(t, filepath.Join(h.tmp, readyMarker))
	_, run.stopped = readOptional(t, filepath.Join(h.home, "stopped"))
	return run
}

// runStart runs start-kafka.sh with bash, as compose.yaml's kafka service
// runs it, with what makeStartHome makes of s. It returns once the setup,
// which runs in the background, has ended too, since that holds the script's
// output open.
func runStart(t *testing.T, s startSetup) startRun {
	t.Helper()
	h := makeStartHome(t, s)
	return h.finish(t, shelltest.Run(t, shelltest.Script{Path: startScript, Dir: t.TempDir(), Env: h.env}))
}

// madeSecrets are both users' passwords, as make-secrets.sh makes them.
func madeSecrets() map[string]string {
	return map[string]string{"ingest": ingestPassword, "clickhouse": clickhousePassword}
}

// requireNoPassword fails the test if any tool's arguments, the broker's
// record or the script's output holds either user's password.
func requireNoPassword(t *testing.T, run startRun) {
	t.Helper()
	requireNoValue(t, map[string]string{"the tools' arguments": strings.Join(run.calls, "\n"), "the broker's record": run.broker,
		"stdout": run.Stdout, "stderr": run.Stderr}, ingestPassword, clickhousePassword)
}

// formatCalls are the calls of the storage tool start-kafka.sh makes to
// format a new volume, without the broker's heap, as for each tool: a new
// cluster ID, then the format with it.
var formatCalls = []string{
	"kafka-storage.sh heap=unset random-uuid",
	"kafka-storage.sh heap=unset format --config /server.properties --cluster-id fake-cluster-id",
}

// wantSetupCalls returns the calls of the tools start-kafka.sh makes once the
// broker has started, when every step succeeds, with local the LOCAL
// listener's address: the topic, made unless it's there, and its configs;
// each user's SCRAM password, from a file; and the ACLs, the last of them for
// every group named with the replay prefix.
func wantSetupCalls(t *testing.T, local string) []string {
	t.Helper()
	admin := " heap=unset --bootstrap-server " + local
	return []string{
		"kafka-topics.sh" + admin + " --create --if-not-exists --topic " + topic + " --partitions 1 --replication-factor 1",
		"kafka-configs.sh" + admin + " --alter --entity-type topics --entity-name " + topic + " --add-config " + topicConfigs,
		"kafka-configs.sh" + admin + " --alter --entity-type users --entity-name ingest --add-config-file FILE",
		"kafka-configs.sh" + admin + " --alter --entity-type users --entity-name clickhouse --add-config-file FILE",
		"kafka-acls.sh" + admin + " --add --allow-principal User:ingest --operation Write --operation Describe --topic " + topic,
		"kafka-acls.sh" + admin + " --add --allow-principal User:clickhouse --operation Read --operation Describe --topic " + topic,
		"kafka-acls.sh" + admin + " --add --allow-principal User:clickhouse --operation Read --group " + group,
		"kafka-acls.sh" + admin + " --add --allow-principal User:clickhouse --operation Read --resource-pattern-type prefixed --group " + replayPrefix(t),
	}
}

// With both passwords made, start-kafka.sh removes the marker from a start
// before, formats a new volume's storage, starts the broker from
// /server.properties with its heap, then makes the topic, sets each user's
// SCRAM-SHA-512 password from a file the tool reads, adds the ACLs, and
// writes the marker; it exits with the broker, printing names only and no
// password anywhere.
func TestStartKafkaSetsUpTheBroker(t *testing.T) {
	run := runStart(t, startSetup{secrets: madeSecrets()})
	requireNoPassword(t, run)
	want := "start-kafka: set ingest's SCRAM-SHA-512 password\nstart-kafka: set clickhouse's SCRAM-SHA-512 password\nstart-kafka: ready\n"
	if run.ExitCode != 0 || run.Stdout != want || run.Stderr != "" {
		t.Errorf("exit status %d, stdout %q, stderr %q; want 0, %q and nothing", run.ExitCode, run.Stdout, run.Stderr, want)
	}
	if got, want := strings.Join(run.calls, "\n"), strings.Join(slices.Concat(formatCalls, wantSetupCalls(t, run.local)), "\n"); got != want {
		t.Errorf("the tools' calls\n%s\nwant\n%s", got, want)
	}
	if want := "heap=" + brokerHeap + "\n/server.properties\n"; run.broker != want {
		t.Errorf("the broker ran with %q, want %q", run.broker, want)
	}
	scram := "SCRAM-SHA-512=iterations=8192,password=" + ingestPassword + "\nSCRAM-SHA-512=iterations=8192,password=" + clickhousePassword + "\n"
	if run.scram != scram {
		t.Errorf("the SCRAM upserts read %d bytes, want each user's line, of %d bytes in all", len(run.scram), len(scram))
	}
	if run.atStart != "absent" || !run.marked || run.stopped {
		t.Errorf("the marker was %q as the tools started, and there after: %t, and the broker stopped: %t; want absent, then there, so a restarted container isn't healthy before its setup, and not stopped",
			run.atStart, run.marked, run.stopped)
	}
}

// On a volume formatted before, which holds meta.properties, start-kafka.sh
// says it keeps the storage and runs neither random-uuid nor format, since a
// format with a new cluster ID fails there; the rest of the setup runs as on
// a new volume.
func TestStartKafkaKeepsAFormattedVolume(t *testing.T) {
	run := runStart(t, startSetup{secrets: madeSecrets(), formatted: true})
	requireNoPassword(t, run)
	want := "start-kafka: kept the storage in " + run.data + ", formatted already\n" +
		"start-kafka: set ingest's SCRAM-SHA-512 password\nstart-kafka: set clickhouse's SCRAM-SHA-512 password\nstart-kafka: ready\n"
	if run.ExitCode != 0 || run.Stdout != want || run.Stderr != "" {
		t.Errorf("exit status %d, stdout %q, stderr %q; want 0, %q and nothing", run.ExitCode, run.Stdout, run.Stderr, want)
	}
	if got, want := strings.Join(run.calls, "\n"), strings.Join(wantSetupCalls(t, run.local), "\n"); got != want {
		t.Errorf("the tools' calls\n%s\nwant\n%s, with no random-uuid or format", got, want)
	}
	if !run.marked || run.stopped {
		t.Errorf("the marker is there: %t, and the broker stopped: %t; want there, and not stopped", run.marked, run.stopped)
	}
}

// A user's password file that's missing or not in make-secrets.sh's form
// stops start-kafka.sh before any tool runs, with one line naming the user
// and the file, never the value, after removing the marker from a start
// before.
func TestStartKafkaRefusesAPasswordNotMade(t *testing.T) {
	for _, user := range []string{"ingest", "clickhouse"} {
		for _, refused := range refusedPasswords {
			t.Run(user+" "+refused.desc, func(t *testing.T) {
				secrets := madeSecrets()
				secrets[user] = refused.value
				if refused.missing {
					delete(secrets, user)
				}
				run := runStart(t, startSetup{secrets: secrets})
				requireRefused(t, run, user, refused.value)
			})
		}
	}
}

// requireRefused fails the test unless run, refusing user's password, value,
// exited 1 with exactly its one line, ran no tool, held no value in its
// output, and removed the marker.
func requireRefused(t *testing.T, run startRun, user, value string) {
	t.Helper()
	want := "start-kafka: " + user + "'s SCRAM password, " + run.secrets + "/" + user +
		", is missing, empty or not 48 lowercase hex digits: start Kafka with " + composeUp + ", which runs the secrets service first\n"
	if run.ExitCode != 1 || run.Stdout != "" || run.Stderr != want {
		t.Errorf("exit status %d, stdout %q, stderr of %d bytes; want 1, nothing and %q", run.ExitCode, run.Stdout, len(run.Stderr), want)
	}
	if calls := strings.Join(run.calls, ""); calls != "" || run.broker != "" {
		t.Errorf("tools ran: %q, broker %q; want none", calls, run.broker)
	}
	if run.marked {
		t.Error("the marker from a start before is still there, want it removed")
	}
	requireNoValue(t, map[string]string{"stderr": run.Stderr}, value)
	requireNoPassword(t, run)
}

// A step of the setup that fails stops the broker, with a line naming the
// step, and no marker, so the container exits rather than run without its
// topic, users or ACLs. A failed SCRAM upsert's own output, which could quote
// the password, goes nowhere.
func TestStartKafkaStopsTheBrokerWhenAStepFails(t *testing.T) {
	const stops = "start-kafka: a step failed, so the broker stops\n"
	const set = "start-kafka: set ingest's SCRAM-SHA-512 password\nstart-kafka: set clickhouse's SCRAM-SHA-512 password\n"
	for _, r := range []struct {
		desc, tool, on, stdout, stderr string
	}{
		{"the topic's configs", "kafka-configs.sh", "topics", "failed: \n", "failed: \nstart-kafka: couldn't make " + topic + " or set its configs\n" + stops},
		{"a user's password", "kafka-configs.sh", "users", "", "start-kafka: couldn't set ingest's SCRAM-SHA-512 password\n" + stops},
		{"the ACLs", "kafka-acls.sh", "User:clickhouse", set + "failed: \n", "failed: \nstart-kafka: couldn't add the ACLs\n" + stops},
	} {
		t.Run(r.desc, func(t *testing.T) {
			run := runStart(t, startSetup{secrets: madeSecrets(), failTool: r.tool, failOn: r.on})
			requireNoPassword(t, run)
			if run.ExitCode == 0 || run.Stdout != r.stdout || run.Stderr != r.stderr {
				t.Errorf("exit status %d, stdout %q, stderr %q; want other than 0, %q and %q", run.ExitCode, run.Stdout, run.Stderr, r.stdout, r.stderr)
			}
			if run.marked || !run.stopped {
				t.Errorf("after a failed step, the marker is there: %t, and TERM stopped the broker: %t; want no marker, so the container isn't healthy without its setup, and the broker stopped", run.marked, run.stopped)
			}
		})
	}
}

// termWrapper starts start-kafka.sh, $1, in the background with the bash
// running it, and sends it TERM, as docker stop does, once the fake
// kafka-topics.sh has recorded its call in the fake Kafka home, $2, waiting
// 60 seconds at most: the setup starts only once the script has set its
// trap. It writes to $3 the script's exit status, then whether the broker
// had written stopped by the time the script ended.
const termWrapper = `#!/bin/bash
script=$1 home=$2 result=$3
"$BASH" "$script" &
pid=$!
for ((i = 0; i < 600; i++)); do
  if [[ -e $home/calls && $(<"$home/calls") == *kafka-topics.sh* ]]; then break; fi
  sleep 0.1
done
kill -TERM "$pid"
status=0
wait "$pid" || status=$?
if [[ -e $home/stopped ]]; then broker=stopped; else broker=running; fi
printf '%s %s\n' "$status" "$broker" > "$result"
`

// TERM, as docker stop sends it, reaches the broker through start-kafka.sh,
// which exits with the broker's status, 143, only once the broker has ended:
// here the broker takes a second to stop, and the setup, held in its first
// tool, ends after it, so a script that ended without waiting would leave no
// stopped behind. It writes no marker and prints no password. INT goes
// untested: a non-interactive shell, such as the wrapper, starts its
// background jobs with SIGINT ignored, and bash can't trap a signal ignored
// on entry.
func TestStartKafkaPassesTERMToTheBrokerAndExitsWithIt(t *testing.T) {
	h := makeStartHome(t, startSetup{secrets: madeSecrets(), heldTool: "kafka-topics.sh", slowStop: true, formatted: true})
	script, err := filepath.Abs(startScript)
	if err != nil {
		t.Fatalf("find %s: %v", startScript, err)
	}
	dir := t.TempDir()
	writeFile(t, dir, "term.sh", termWrapper)
	result := filepath.Join(dir, "result")
	run := h.finish(t, shelltest.Run(t, shelltest.Script{
		Path: filepath.Join(dir, "term.sh"),
		Args: []string{filepath.ToSlash(script), filepath.ToSlash(h.home), filepath.ToSlash(result)},
		Dir:  t.TempDir(),
		Env:  h.env,
	}))
	requireNoPassword(t, run)
	if ended, _ := readOptional(t, result); ended != "143 stopped\n" {
		t.Errorf("start-kafka.sh's exit status, then the broker as the script ended: %q, stderr %q; want \"143 stopped\\n\": the broker's status, once the TERM passed on has stopped it", ended, run.Stderr)
	}
	if want := wantSetupCalls(t, run.local)[:1]; !slices.Equal(run.calls, want) {
		t.Errorf("the tools' calls %q, want %q alone, so TERM came during the setup", run.calls, want)
	}
	if run.marked {
		t.Error("the marker is there after TERM, want none")
	}
}
