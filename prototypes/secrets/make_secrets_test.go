package secrets

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/greenm0nk/telemetry/internal/shelltest"
)

// scriptFile is the generator, in this package's folder.
const scriptFile = "make-secrets.sh"

// tokenFile is the Grafana Cloud token's file, which make-secrets.sh makes
// empty and set replaces.
const tokenFile = "grafana/grafana-cloud-token" //nolint:gosec // G101: a file's name in the volume, not a token.

// viewerName is the name set takes for the viewer's password, and viewerFile
// its file in the volume, which make-secrets.sh makes as it makes each value,
// and set replaces with one the person chose.
const (
	viewerName = "grafana-viewer"
	viewerFile = "grafana/viewer"
)

// urlName is the name set takes for the Grafana Cloud query URL, and urlFile
// its file in the volume, which set takes only empty or as an https:// URL.
const (
	urlName = "grafana-cloud-url"
	urlFile = "grafana/grafana-cloud-url"
)

// emailName is the name set takes for the Google sign-in's allowed email, and
// emailFile its file in the volume, which set takes only empty or as one
// address.
const (
	emailName = "google-email"
	emailFile = "grafana/google-email"
)

// emptyCAFile is Grafana's copy of ClickHouse's CA's certificate, which
// make-secrets.sh makes empty, and make-certs.sh fills.
const emptyCAFile = "grafana/clickhouse-ca.crt"

// testEmail is an email address as set takes it, on a domain reserved for
// tests.
const testEmail = "allowed@example.test"

var (
	// generatedFiles are the files make-secrets.sh makes a value for, by path
	// in the volume, sorted.
	generatedFiles = []string{"clickhouse/admin", "clickhouse/grafana", "clickhouse/ingest", "clickhouse/kafka_setup", "clickhouse/otel_reader",
		"clickhouse/otel_writer", "grafana/admin", "grafana/secret-key", viewerFile, "kafka/clickhouse", "kafka/ingest",
		"postgres/grafana", "postgres/superuser", "postgres/writer"}
	// copiedFiles are the copies of the stores' passwords other services read,
	// each by its source: Grafana's of the stores' grafana passwords and of
	// ClickHouse's otel_reader, the Collector's of ClickHouse's otel_writer, and
	// kafka-setup's of ClickHouse's kafka_setup and Kafka's clickhouse.
	copiedFiles = map[string]string{"grafana/clickhouse": "clickhouse/grafana", "grafana/postgres": "postgres/grafana",
		"grafana/clickhouse-otel": "clickhouse/otel_reader", "collector/clickhouse": "clickhouse/otel_writer",
		"kafka-setup/clickhouse": "clickhouse/kafka_setup", "kafka-setup/kafka": "kafka/clickhouse"}
	// settingNames are the settings set takes, the Grafana Cloud datasource's
	// then the Google sign-in's, and settingFiles their files in the volume,
	// which make-secrets.sh makes empty, set replaces and reset keeps, in the
	// order it makes them.
	settingNames = []string{"grafana-cloud-token", urlName, "grafana-cloud-user", "google-client-id", "google-client-secret", emailName}
	settingFiles = []string{tokenFile, urlFile, "grafana/grafana-cloud-user", "grafana/google-client-id", "grafana/google-client-secret", emailFile}
	// emptyFiles are the files make-secrets.sh makes empty, in the order it
	// makes them: the settings', then Grafana's of ClickHouse's CA.
	emptyFiles = append(slices.Clone(settingFiles), emptyCAFile)
	// setNames are the names set takes, and setFiles their files in the
	// volume, in the same order: the settings', then the viewer's
	// password's.
	setNames = append(slices.Clone(settingNames), viewerName)
	setFiles = append(slices.Clone(settingFiles), viewerFile)
	// madeValue is a value as make-secrets.sh makes it.
	madeValue = regexp.MustCompile(`^[0-9a-f]{48}$`)
)

// allCopied is what make-secrets.sh prints as it makes each copy, in its
// order.
const allCopied = "make-secrets: copied postgres/grafana to grafana/postgres\n" +
	"make-secrets: copied clickhouse/grafana to grafana/clickhouse\n" +
	"make-secrets: copied clickhouse/otel_reader to grafana/clickhouse-otel\n" +
	"make-secrets: copied clickhouse/otel_writer to collector/clickhouse\n" +
	"make-secrets: copied clickhouse/kafka_setup to kafka-setup/clickhouse\n" +
	"make-secrets: copied kafka/clickhouse to kafka-setup/kafka\n"

// layout returns every file a run of make-secrets.sh leaves in the volume, by
// path, sorted: the generated ones, the copies and the empty ones, and no
// other.
func layout() []string {
	files := slices.Concat(generatedFiles, emptyFiles)
	for copied := range copiedFiles {
		files = append(files, copied)
	}
	slices.Sort(files)
	return files
}

// countsLine returns the line a plain run of make-secrets.sh ends with, once
// it has made and copied that many files: it counts each of layout's files
// once, so it kept the rest.
func countsLine(made, copied int) string {
	return fmt.Sprintf("make-secrets: %d made, %d copied, %d kept\n", made, copied, len(layout())-made-copied)
}

// makeSecrets runs make-secrets.sh with args on dir, as the volume, with
// stdin as its input and nothing of the test's environment but PATH, which
// it finds its tools on, and returns what it did.
func makeSecrets(t *testing.T, dir, stdin string, args ...string) shelltest.Result {
	t.Helper()
	return makeSecretsWith(t, dir, "", stdin, args...)
}

// makeSecretsWith runs make-secrets.sh as makeSecrets does, but with fakes,
// the folder of a fake command, if it isn't "".
func makeSecretsWith(t *testing.T, dir, fakes, stdin string, args ...string) shelltest.Result {
	t.Helper()
	script := makeSecretsScript(t, dir, []string{"PATH=" + os.Getenv("PATH")}, stdin, args...)
	script.Fakes = fakes
	return shelltest.Run(t, script)
}

// makeSecretsScript returns a run of make-secrets.sh with args on dir, as the
// volume, with stdin as its input, and env, each NAME=value, and
// TELEMETRY_SECRETS_DIR as its whole environment.
func makeSecretsScript(t *testing.T, dir string, env []string, stdin string, args ...string) shelltest.Script {
	t.Helper()
	env = append(slices.Clone(env), "TELEMETRY_SECRETS_DIR="+filepath.ToSlash(dir))
	return shelltest.Script{Path: scriptFile, Args: args, Dir: t.TempDir(), Env: env, Stdin: stdin}
}

// fakeFolder writes script as a fake of command into a folder of its own, and
// returns the folder, for shelltest.Script's Fakes.
func fakeFolder(t *testing.T, command, script string) string {
	t.Helper()
	fakes := t.TempDir()
	if err := os.WriteFile(filepath.Join(fakes, command), []byte(script), 0o700); err != nil { //nolint:gosec // G306: the fake must be executable.
		t.Fatalf("write the fake %s: %v", command, err)
	}
	return fakes
}

// volume returns what each file in dir holds, by its slash path in dir, dot
// files included.
func volume(t *testing.T, dir string) map[string]string {
	t.Helper()
	files := make(map[string]string)
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := os.ReadFile(path) //nolint:gosec // G304: a file in the test's own temporary folder.
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		files[filepath.ToSlash(rel)] = string(data)
		return err
	})
	if err != nil {
		t.Fatalf("read the volume %s: %v", dir, err)
	}
	return files
}

// requireLayout fails the test unless files holds exactly layout's files.
func requireLayout(t *testing.T, files map[string]string) {
	t.Helper()
	if got := slices.Sorted(maps.Keys(files)); !slices.Equal(got, layout()) {
		t.Errorf("the volume holds %q, want %q", got, layout())
	}
}

// requireNoValueIn fails the test if run printed any of files' values. It
// names what printed one, never the value.
func requireNoValueIn(t *testing.T, run shelltest.Result, files map[string]string) {
	t.Helper()
	for name, value := range files {
		if value != "" && strings.Contains(run.Stdout+run.Stderr, value) {
			t.Errorf("make-secrets.sh printed %s's value", name)
		}
	}
}

// requireSucceeded fails the test unless run exited with status 0.
func requireSucceeded(t *testing.T, run shelltest.Result) {
	t.Helper()
	if run.ExitCode != 0 {
		t.Fatalf("make-secrets.sh exited with status %d, stderr %q, want 0", run.ExitCode, run.Stderr)
	}
}

// newVolume returns a volume make-secrets.sh has filled, and its files.
func newVolume(t *testing.T) (string, map[string]string) {
	t.Helper()
	dir := t.TempDir()
	requireSucceeded(t, makeSecrets(t, dir, ""))
	return dir, volume(t, dir)
}

// On an empty volume, make-secrets.sh makes each value, 48 lowercase hex
// digits, each its own, and Grafana's and the Collector's copies of the
// stores' passwords, and each setting's file, the Grafana Cloud datasource's
// and the Google sign-in's, and Grafana's of ClickHouse's CA, empty, with no
// other file left behind, temporary ones included. It prints each file's
// name, and the counts, never a value.
func TestMakeSecretsFillsAnEmptyVolume(t *testing.T) {
	dir := t.TempDir()
	run := makeSecrets(t, dir, "")
	requireSucceeded(t, run)
	files := volume(t, dir)
	requireLayout(t, files)
	seen := make(map[string]string)
	for _, name := range generatedFiles {
		if !madeValue.MatchString(files[name]) {
			t.Errorf("%s holds %d bytes that aren't 48 lowercase hex digits", name, len(files[name]))
		}
		if other, ok := seen[files[name]]; ok {
			t.Errorf("%s holds the same value as %s", name, other)
		}
		seen[files[name]] = name
	}
	for copied, source := range copiedFiles {
		if files[copied] != files[source] {
			t.Errorf("%s isn't a copy of %s", copied, source)
		}
	}
	for _, name := range emptyFiles {
		if files[name] != "" {
			t.Errorf("%s holds %d bytes, want it empty", name, len(files[name]))
		}
	}
	requireNoValueIn(t, run, files)
	var want strings.Builder
	for _, name := range []string{"postgres/superuser", "postgres/writer", "postgres/grafana", "clickhouse/admin", "clickhouse/ingest",
		"clickhouse/grafana", "clickhouse/otel_writer", "clickhouse/otel_reader", "clickhouse/kafka_setup", "grafana/admin", "grafana/secret-key",
		viewerFile, "kafka/ingest", "kafka/clickhouse"} {
		want.WriteString("make-secrets: made " + name + "\n")
	}
	want.WriteString(allCopied)
	for _, name := range emptyFiles {
		want.WriteString("make-secrets: made " + name + ", empty\n")
	}
	want.WriteString(countsLine(len(generatedFiles)+len(emptyFiles), len(copiedFiles)))
	if run.Stdout != want.String() || run.Stderr != "" {
		t.Errorf("make-secrets.sh printed %q, stderr %q, want %q and nothing", run.Stdout, run.Stderr, want.String())
	}
}

// Each secret Fetch reads is a file make-secrets.sh makes, or for ClickHouse's
// CA make-certs.sh, in the folder of the service Fetch reads it from, so it's
// there whenever that service runs.
func TestEachSecretIsAFileTheScriptsMake(t *testing.T) {
	made := slices.Concat(layout(), certFiles())
	for _, s := range []Secret{PostgresWriter, PostgresGrafana, ClickHouseAdmin, ClickHouseIngest, ClickHouseGrafana, ClickHouseOtelWriter,
		ClickHouseOtelReader, ClickHouseCA, KafkaIngest, KafkaClickHouse, GrafanaViewer} {
		service, file, ok := s.location()
		if !ok || !slices.Contains(made, service+"/"+file) {
			t.Errorf("%s is read from %s/%s, known %t, want a file the scripts make, one of %q", s, service, file, ok, made)
		}
	}
}

// On a volume that holds every value, as after a down without -v or a forced
// re-create, make-secrets.sh changes nothing, and prints the count kept.
func TestMakeSecretsKeepsEveryValue(t *testing.T) {
	dir, before := newVolume(t)
	run := makeSecrets(t, dir, "")
	requireSucceeded(t, run)
	after := volume(t, dir)
	requireLayout(t, after)
	for name, value := range before {
		if after[name] != value {
			t.Errorf("%s changed", name)
		}
	}
	if want := countsLine(0, 0); run.Stdout != want {
		t.Errorf("make-secrets.sh printed %q, want %q", run.Stdout, want)
	}
}

// make-secrets.sh makes only what's missing or empty: a deleted value, an
// emptied one, a copy that differs from its source or is gone, and the copy
// of a source it made again. It keeps every other value, and a setting that's
// set.
func TestMakeSecretsMakesOnlyWhatsMissing(t *testing.T) {
	dir, before := newVolume(t)
	path := func(name string) string { return filepath.Join(dir, filepath.FromSlash(name)) }
	for _, name := range []string{"postgres/writer", "postgres/grafana", "grafana/clickhouse"} {
		if err := os.Remove(path(name)); err != nil {
			t.Fatalf("delete %s: %v", name, err)
		}
	}
	for name, value := range map[string]string{"clickhouse/admin": "", "grafana/postgres": strings.Repeat("e", 48), tokenFile: "t0ken"} {
		if err := os.WriteFile(path(name), []byte(value), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	run := makeSecrets(t, dir, "")
	requireSucceeded(t, run)
	after := volume(t, dir)
	requireLayout(t, after)
	remade := []string{"clickhouse/admin", "postgres/grafana", "postgres/writer"}
	recopied := []string{"grafana/clickhouse", "grafana/postgres"}
	for _, name := range generatedFiles {
		if changed := after[name] != before[name]; changed != slices.Contains(remade, name) || !madeValue.MatchString(after[name]) {
			t.Errorf("%s changed: %t, holds a made value: %t; want it changed only if it was missing or empty", name, changed, madeValue.MatchString(after[name]))
		}
	}
	for copied, source := range copiedFiles {
		if after[copied] != after[source] {
			t.Errorf("%s isn't a copy of %s", copied, source)
		}
	}
	if after[tokenFile] != "t0ken" {
		t.Errorf("%s changed, want the token set kept", tokenFile)
	}
	want := "make-secrets: made postgres/writer\nmake-secrets: made postgres/grafana\nmake-secrets: made clickhouse/admin\n" +
		"make-secrets: copied postgres/grafana to grafana/postgres\nmake-secrets: copied clickhouse/grafana to grafana/clickhouse\n" +
		countsLine(len(remade), len(recopied))
	if run.Stdout != want {
		t.Errorf("make-secrets.sh printed %q, want %q", run.Stdout, want)
	}
	requireNoValueIn(t, run, after)
}

// A value that comes out other than 48 lowercase hex digits stops
// make-secrets.sh, naming the file, and leaves neither it nor the file being
// written behind: one that isn't hex, and, since a pipeline's status is its
// last command's, an od that fails and prints nothing, and one that prints
// too few digits, which only the length check stops.
func TestMakeSecretsStopsOnABadValue(t *testing.T) {
	for _, tt := range []struct{ desc, od, want string }{
		{"not hex", "#!/bin/sh\nprintf 'zz zz\\n'\n", "the value made for postgres/superuser isn't lowercase hex digits"},
		{"od failing", "#!/bin/sh\nexit 1\n", "the value made for postgres/superuser isn't 48 hex digits"},
		{"46 hex digits", "#!/bin/sh\nprintf '%s\\n' " + strings.Repeat("0a", 23) + "\n", "the value made for postgres/superuser isn't 48 hex digits"},
	} {
		t.Run(tt.desc, func(t *testing.T) {
			dir := t.TempDir()
			run := makeSecretsWith(t, dir, fakeFolder(t, "od", tt.od), "")
			if run.ExitCode != 1 || !strings.Contains(run.Stderr, tt.want) {
				t.Errorf("exit status %d, stderr %q; want 1 and %q", run.ExitCode, run.Stderr, tt.want)
			}
			if files := volume(t, dir); len(files) != 0 {
				t.Errorf("the volume holds %q, want nothing", slices.Sorted(maps.Keys(files)))
			}
		})
	}
}

// madeMeanwhile is what fakeLinkAfterAnotherRun puts in place, as another run
// on the volume would: a value in the form make-secrets.sh makes, plain, so
// it can't be taken for a real one.
var madeMeanwhile = strings.Repeat("ab", 24)

// fakeLinkAfterAnotherRun stands in for ln: another run puts a file where the
// link would go first, so the link fails, as ln's does on a file that's
// there, with ln's message.
var fakeLinkAfterAnotherRun = "#!/bin/sh\nprintf '%s' " + madeMeanwhile + " >\"$2\"\n" +
	"printf 'ln: failed to create hard link: File exists\\n' >&2\nexit 1\n"

// A file another run puts in place while make-secrets.sh makes it, a value or
// a setting, as set might during a first up, is kept: the link
// that would put this run's in place fails, so neither run replaces what the
// other made, and this run's file is gone. A lost race is no error, so ln's
// message isn't printed.
func TestMakeSecretsKeepsAFileAnotherRunMadeMeanwhile(t *testing.T) {
	dir := t.TempDir()
	run := makeSecretsWith(t, dir, fakeFolder(t, "ln", fakeLinkAfterAnotherRun), "")
	requireSucceeded(t, run)
	files := volume(t, dir)
	requireLayout(t, files)
	for _, name := range slices.Concat(generatedFiles, emptyFiles) {
		if files[name] != madeMeanwhile {
			t.Errorf("%s holds %d bytes, want the other run's, kept", name, len(files[name]))
		}
	}
	for copied, source := range copiedFiles {
		if files[copied] != files[source] {
			t.Errorf("%s isn't a copy of %s", copied, source)
		}
	}
	want := allCopied + countsLine(0, len(copiedFiles))
	if run.Stdout != want || run.Stderr != "" {
		t.Errorf("make-secrets.sh printed %q, stderr %q; want %q and nothing", run.Stdout, run.Stderr, want)
	}
}

// fakeOdAfterAnotherRun stands in for od, on the volume TELEMETRY_SECRETS_DIR
// names: before it prints its 24 bytes as hex digits, another run puts
// madeMeanwhile at postgres/superuser, the first value make-secrets.sh makes,
// unless a file is there, as between this run's look and its link.
var fakeOdAfterAnotherRun = "#!/bin/sh\ntarget=\"$TELEMETRY_SECRETS_DIR/postgres/superuser\"\n" +
	"if [ ! -e \"$target\" ]; then printf '%s' " + madeMeanwhile + " >\"$target\"; fi\n" +
	"printf '%s\\n' " + strings.Repeat("0a", 24) + "\n"

// A value another run puts in place after make-secrets.sh looked and found
// none, while it makes its own, is kept: it decided from that one look to
// link its value in place, which fails, so it replaces nothing, counts the
// value kept, and prints no error.
func TestMakeSecretsKeepsAValuePutInPlaceAfterItLooked(t *testing.T) {
	dir := t.TempDir()
	run := makeSecretsWith(t, dir, fakeFolder(t, "od", fakeOdAfterAnotherRun), "")
	requireSucceeded(t, run)
	files := volume(t, dir)
	requireLayout(t, files)
	if files["postgres/superuser"] != madeMeanwhile {
		t.Errorf("postgres/superuser holds %d bytes that aren't the other run's, want them kept", len(files["postgres/superuser"]))
	}
	madeIt := strings.Contains(run.Stdout, "make-secrets: made postgres/superuser\n")
	// One less made: the other run made postgres/superuser.
	counts := countsLine(len(generatedFiles)+len(emptyFiles)-1, len(copiedFiles))
	if madeIt || !strings.HasSuffix(run.Stdout, counts) || run.Stderr != "" {
		t.Errorf("make-secrets.sh printed %q, stderr %q; want postgres/superuser counted kept, not made, and nothing", run.Stdout, run.Stderr)
	}
}

// A link that fails with no file in its place stops make-secrets.sh, naming
// the file and what ln printed, if anything, and leaves nothing behind.
func TestMakeSecretsStopsOnAFailedLink(t *testing.T) {
	for _, tt := range []struct{ desc, ln, want string }{
		{"silent", "#!/bin/sh\nexit 1\n", "make-secrets: couldn't put postgres/superuser in place\n"},
		{"with a message", "#!/bin/sh\nprintf 'ln: no links here\\n' >&2\nexit 1\n", "make-secrets: couldn't put postgres/superuser in place: ln: no links here\n"},
	} {
		t.Run(tt.desc, func(t *testing.T) {
			dir := t.TempDir()
			run := makeSecretsWith(t, dir, fakeFolder(t, "ln", tt.ln), "")
			if run.ExitCode != 1 || run.Stderr != tt.want {
				t.Errorf("exit status %d, stderr %q; want 1 and %q", run.ExitCode, run.Stderr, tt.want)
			}
			if files := volume(t, dir); len(files) != 0 {
				t.Errorf("the volume holds %q, want nothing", slices.Sorted(maps.Keys(files)))
			}
		})
	}
}

// concurrentTrials is how many volumes TestTwoRunsAtOnceMakeEachValueOnce
// runs two runs on at once: with a second look in generate, after the value
// is made, the race showed on most of them.
const concurrentTrials = 24

// Two plain runs at once on one volume, as two ups of one checkout can start
// the secrets service, make each value and each empty file once between
// them, both quietly, and leave exactly the files one run would, the copies
// matching their sources. All the trials' runs start together, so the test
// stays short where each run's commands start slowly, as on Windows.
func TestTwoRunsAtOnceMakeEachValueOnce(t *testing.T) {
	env := []string{"PATH=" + os.Getenv("PATH")}
	dirs := make([]string, concurrentTrials)
	runs := make([][2]*shelltest.Running, concurrentTrials)
	for i := range dirs {
		dirs[i] = t.TempDir()
		runs[i] = [2]*shelltest.Running{shelltest.Start(t, makeSecretsScript(t, dirs[i], env, "")), shelltest.Start(t, makeSecretsScript(t, dirs[i], env, ""))}
	}
	for i, dir := range dirs {
		requireEachMadeOnce(t, i, dir, [2]shelltest.Result{runs[i][0].Wait(), runs[i][1].Wait()})
	}
}

// requireEachMadeOnce fails the test unless runs, two runs of make-secrets.sh
// at once on the volume dir in the trial given, both exited 0 with nothing on
// stderr, and made each value and each empty file once between them, and
// unless dir holds exactly layout's files, the copies matching their sources.
// It reports names and counts, never a value.
func requireEachMadeOnce(t *testing.T, trial int, dir string, runs [2]shelltest.Result) {
	t.Helper()
	for i, run := range runs {
		if run.ExitCode != 0 || run.Stderr != "" {
			t.Errorf("trial %d, run %d: exit status %d, stderr %q; want 0 and nothing", trial, i, run.ExitCode, run.Stderr)
		}
	}
	lines := make([]string, 0, len(generatedFiles)+len(emptyFiles))
	for _, name := range generatedFiles {
		lines = append(lines, "make-secrets: made "+name+"\n")
	}
	for _, name := range emptyFiles {
		lines = append(lines, "make-secrets: made "+name+", empty\n")
	}
	for _, line := range lines {
		if n := strings.Count(runs[0].Stdout, line) + strings.Count(runs[1].Stdout, line); n != 1 {
			t.Errorf("trial %d: the two runs printed %q %d times, want once", trial, line, n)
		}
	}
	files := volume(t, dir)
	requireLayout(t, files)
	for copied, source := range copiedFiles {
		if files[copied] != files[source] {
			t.Errorf("trial %d: %s isn't a copy of %s", trial, copied, source)
		}
	}
}

// fakeLinkRecording stands in for ln: it records the name of the file it
// links, its first argument's last part, a line each, in the file LINKED
// names, then links it as ln does.
const fakeLinkRecording = "#!/bin/sh\nprintf '%s\\n' \"${1##*/}\" >>\"$LINKED\"\ncommand -p ln \"$@\"\n"

// Each run writes each file under a name of its own before it's put in place:
// a dot, the file's name, .new., the run's host name, as each container has
// its own, and its process ID. Two runs with other host names, h1 and h2,
// share no name.
func TestEachRunWritesUnderNamesOfItsOwn(t *testing.T) {
	names := make(map[string][]string)
	for _, host := range []string{"h1", "h2"} {
		linked := filepath.Join(t.TempDir(), "linked")
		script := makeSecretsScript(t, t.TempDir(), []string{"PATH=" + os.Getenv("PATH"), "HOSTNAME=" + host, "LINKED=" + filepath.ToSlash(linked)}, "")
		script.Fakes = fakeFolder(t, "ln", fakeLinkRecording)
		requireSucceeded(t, shelltest.Run(t, script))
		data, err := os.ReadFile(linked) //nolint:gosec // G304: a file in the test's own temporary folder.
		if err != nil {
			t.Fatalf("read the names ln got: %v", err)
		}
		names[host] = strings.Fields(string(data))
		if len(names[host]) != len(generatedFiles)+len(emptyFiles) {
			t.Errorf("HOSTNAME=%s: ln linked %d files, want %d, each value and empty file", host, len(names[host]), len(generatedFiles)+len(emptyFiles))
		}
		own := regexp.MustCompile(`^\.[a-z_.-]+\.new\.` + host + `\.[0-9]+$`)
		for _, name := range names[host] {
			if !own.MatchString(name) {
				t.Errorf("HOSTNAME=%s: a file was written as %q, want it matching %s", host, name, own)
			}
		}
	}
	for _, name := range names["h1"] {
		if slices.Contains(names["h2"], name) {
			t.Errorf("both runs wrote a file as %q, want each run's names its own", name)
		}
	}
}

// fakeToken is a token, plain, so it can't be taken for a real one.
var fakeToken = strings.Repeat("t0k", 12)

// cloudURL is a Grafana Cloud query URL, with placeholders for its number and
// region.
const cloudURL = "https://prometheus-prod-NN-prod-REGION.grafana.net/api/prom"

// valueFor returns what a test sets name to in place of value: cloudURL for
// the URL, which set takes only as an https:// URL, testEmail for the Google
// email, which set takes only as one address, and value for the rest.
func valueFor(name, value string) string {
	switch name {
	case urlName:
		return cloudURL
	case emailName:
		return testEmail
	}
	return value
}

// oneEmail matches a value set takes as the Google email: one @, before it
// only letters, digits and ._%+-, after it only letters, digits, . and -,
// with a dot.
var oneEmail = regexp.MustCompile(`^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]*\.[A-Za-z0-9.-]*$`)

// setTakes reports whether set takes value for name: the URL only empty or as
// an https:// URL, the Google email only empty or as oneEmail matches it,
// and any other setting's value as it is.
func setTakes(name, value string) bool {
	switch name {
	case urlName:
		return value == "" || strings.HasPrefix(value, "https://")
	case emailName:
		return value == "" || oneEmail.MatchString(value)
	}
	return true
}

// utf8BOM is the UTF-8 byte order mark, which a PowerShell 5.1 pipe into a
// program sends before the value.
const utf8BOM = "\xef\xbb\xbf"

// set replaces a value, each setting and the viewer's password, with its
// input, less a leading UTF-8 byte order mark and one trailing CR LF or LF,
// as a pipe from a shell or PowerShell adds, and prints that it set it, never
// the value or its length; an empty input clears it. A mark anywhere but the
// start, or a second one, is the value's own, and stays. Each name's cases
// share one volume, since each make-secrets.sh run costs a shell's start.
func TestSetStripsWhatAPipeAdds(t *testing.T) {
	for i, name := range setNames {
		value := valueFor(name, fakeToken)
		dir, _ := newVolume(t)
		for _, tt := range []struct{ desc, input, want string }{
			{"a CR LF", value + "\r\n", value},
			{"an LF", value + "\n", value},
			{"no line break", value, value},
			{"nothing", "", ""},
			{"a line break alone", "\n", ""},
			{"a byte order mark and a CR LF, as PowerShell 5.1 pipes it", utf8BOM + value + "\r\n", value},
			{"a byte order mark", utf8BOM + value, value},
			{"a byte order mark alone", utf8BOM, ""},
			{"two byte order marks", utf8BOM + utf8BOM + value, utf8BOM + value},
			{"a byte order mark after the value", value + utf8BOM, value + utf8BOM},
		} {
			if !setTakes(name, tt.want) {
				continue // TestSetRefusesAURLThatIsntHTTPS and TestSetRefusesAnythingButOneEmail check set refuses it.
			}
			t.Run(name+", "+tt.desc, func(t *testing.T) {
				requireSetOn(t, dir, name, setFiles[i], tt.input, tt.want)
			})
		}
	}
}

// requireSet fails the test unless set name, with input, on a new full
// volume, leaves want in file and changes nothing else, printing only that it
// set file.
func requireSet(t *testing.T, name, file, input, want string) {
	t.Helper()
	dir, _ := newVolume(t)
	requireSetOn(t, dir, name, file, input, want)
}

// requireSetOn is requireSet on the full volume in dir.
func requireSetOn(t *testing.T, dir, name, file, input, want string) {
	t.Helper()
	before := volume(t, dir)
	run := makeSecrets(t, dir, input, "set", name)
	requireSucceeded(t, run)
	after := volume(t, dir)
	requireLayout(t, after)
	if after[file] != want {
		t.Errorf("%s holds %d bytes, want the %d of the value", file, len(after[file]), len(want))
	}
	if run.Stdout != "make-secrets: set "+file+"\n" || run.Stderr != "" {
		t.Errorf("make-secrets.sh printed %d bytes, stderr %q, want only that it set %s", len(run.Stdout), run.Stderr, file)
	}
	requireNoValueIn(t, run, map[string]string{file: valueFor(name, fakeToken)})
	requireUnchanged(t, before, after, file)
}

// requireUnchanged fails the test unless after holds each of before's files
// but except as it did.
func requireUnchanged(t *testing.T, before, after map[string]string, except string) {
	t.Helper()
	for name, value := range before {
		if name != except && after[name] != value {
			t.Errorf("%s changed", name)
		}
	}
}

// A value that still holds a line break, once one trailing CR LF or LF is
// stripped, is refused, for each value set takes, naming its file and no
// value, and the value set before stays.
func TestSetRefusesALineBreakWithin(t *testing.T) {
	for i, name := range setNames {
		dir, _ := newVolume(t)
		first := valueFor(name, "first")
		requireSucceeded(t, makeSecrets(t, dir, first, "set", name))
		want := "make-secrets: the value for " + setFiles[i] + " holds a line break: pipe it in alone, on one line\n"
		for _, input := range []string{fakeToken + "\r", fakeToken + "\n\n", fakeToken + "\r\r\n", "a\n" + fakeToken, "a\r" + fakeToken} {
			run := makeSecrets(t, dir, input, "set", name)
			if run.ExitCode != 1 || run.Stderr != want {
				t.Errorf("%s, an input of %d bytes: exit status %d, stderr %q; want 1 and %q", name, len(input), run.ExitCode, run.Stderr, want)
			}
			after := volume(t, dir)
			requireLayout(t, after)
			if after[setFiles[i]] != first {
				t.Errorf("%s, an input of %d bytes: %s changed, want the value set before kept", name, len(input), setFiles[i])
			}
		}
	}
}

// The viewer's password may hold any character but a line break, a $ among
// them, which the Grafana Cloud settings may not: nothing reads it through
// $__file{}, which would expand it. set writes each such password as it is,
// and prints only that it set it.
func TestSetTakesAnyViewerPasswordOnOneLine(t *testing.T) {
	for _, password := range []string{"a$b", "$GF_SECURITY_ADMIN_PASSWORD", "${X}", `a"b'c\d`, " two words ", "pässwörd-日本"} {
		requireSet(t, viewerName, viewerFile, password, password)
	}
}

// A value holding a $, once what a pipe adds is stripped, is refused, for
// each Grafana Cloud setting, naming its file and no value, since Grafana
// would expand it as a variable; the value set before stays.
func TestSetRefusesADollarSign(t *testing.T) {
	dir, _ := newVolume(t)
	for i, name := range settingNames {
		if !strings.HasPrefix(name, "grafana-cloud-") {
			continue
		}
		first := valueFor(name, "first")
		requireSucceeded(t, makeSecrets(t, dir, first, "set", name))
		want := "make-secrets: the value for " + settingFiles[i] + " holds a $, which Grafana would expand as a variable\n"
		for j, input := range []string{"a$b", "$GF_SECURITY_ADMIN_PASSWORD", "${X}", utf8BOM + "${X}\r\n"} {
			run := makeSecrets(t, dir, input, "set", name)
			if run.ExitCode != 1 || run.Stderr != want {
				t.Errorf("%s, input %d: exit status %d, stderr %q; want 1 and %q", name, j, run.ExitCode, run.Stderr, want)
			}
			after := volume(t, dir)
			requireLayout(t, after)
			if after[settingFiles[i]] != first {
				t.Errorf("%s, input %d: %s changed, want the value set before kept", name, j, settingFiles[i])
			}
		}
	}
}

// The Google client's ID and secret are set as they are, a $ included:
// Grafana reads each through a GF_ variable's $__file{}, and doesn't expand
// what that reads.
func TestSetTakesADollarSignInTheGoogleClient(t *testing.T) {
	for _, name := range []string{"google-client-id", "google-client-secret"} {
		requireSet(t, name, "grafana/"+name, "a$b${X}", "a$b${X}")
	}
}

// A Grafana Cloud URL that isn't https://, once what a pipe adds is stripped,
// is refused, naming its file and no value, since Grafana could send the
// token to it unencrypted; the value set before stays. A second byte order
// mark is the value's own, so a URL behind one is refused too. An https://
// URL, and an empty value, which stops using Grafana Cloud, are set.
func TestSetRefusesAURLThatIsntHTTPS(t *testing.T) {
	dir, _ := newVolume(t)
	requireSucceeded(t, makeSecrets(t, dir, cloudURL, "set", urlName))
	want := "make-secrets: the value for " + urlFile + " isn't an https:// URL, so the token could go unencrypted\n"
	for j, input := range []string{"http://prometheus.example.invalid/api/prom", "ftp://prometheus.example.invalid/api/prom",
		"prometheus.example.invalid", utf8BOM + utf8BOM + cloudURL} {
		run := makeSecrets(t, dir, input, "set", urlName)
		if run.ExitCode != 1 || run.Stdout != "" || run.Stderr != want {
			t.Errorf("input %d: exit status %d, stdout of %d bytes, stderr %q; want 1, nothing and %q", j, run.ExitCode, len(run.Stdout), run.Stderr, want)
		}
		after := volume(t, dir)
		requireLayout(t, after)
		requireNoValueIn(t, run, after)
		if after[urlFile] != cloudURL {
			t.Errorf("input %d: %s changed, want the value set before kept", j, urlFile)
		}
	}
	for _, url := range []string{cloudURL, ""} {
		requireSet(t, urlName, urlFile, url, url)
	}
}

// emailRefusal is set's refusal of a Google email that isn't one address,
// which names the file, never the value.
const emailRefusal = "make-secrets: the value for " + emailFile + " isn't one email address: one @, before it only letters, digits and . _ % + -, after it only letters, digits, . and -, with a dot\n"

// A Google email that isn't one address, once what a pipe adds is stripped,
// is refused, naming its file and no value, and the value set before stays:
// above all one holding a ' or a \, which would end or escape the quoted
// literal of the role path compose.google.yaml reads it into, and one with
// two @s, none, nothing before or after its @, no dot after it, or a
// character after it that only the part before may hold. A byte order mark
// behind the one a pipe adds is the value's own, so an address behind it is
// refused too.
func TestSetRefusesAnythingButOneEmail(t *testing.T) {
	dir, _ := newVolume(t)
	requireSucceeded(t, makeSecrets(t, dir, testEmail, "set", emailName))
	for j, input := range []string{"o'brien@example.test", `a\b@example.test`, "allowed@example.test' || 'Viewer", "a@b@example.test", "example.test",
		"@example.test", "allowed@", "allowed@localhost", "allowed@exa_mple.test", "allowed@exa%mple.test", "two words@example.test",
		"ällowed@example.test", "allowed@example.test,other@example.test", "a$b@example.test", utf8BOM + utf8BOM + testEmail} {
		run := makeSecrets(t, dir, input, "set", emailName)
		if run.ExitCode != 1 || run.Stdout != "" || run.Stderr != emailRefusal {
			t.Errorf("input %d: exit status %d, stdout of %d bytes, stderr %q; want 1, nothing and %q", j, run.ExitCode, len(run.Stdout), run.Stderr, emailRefusal)
		}
		after := volume(t, dir)
		requireLayout(t, after)
		requireNoValueIn(t, run, map[string]string{emailFile: input})
		if after[emailFile] != testEmail {
			t.Errorf("input %d: %s changed, want the value set before kept", j, emailFile)
		}
	}
}

// set takes a Google email made of every character each part may hold, a
// plain one, and an empty value, as make-secrets.sh makes the file.
func TestSetTakesOneEmail(t *testing.T) {
	for _, email := range []string{testEmail, "First.Last2+tag_x%y-z@sub-domain3.Example.test", ""} {
		requireSet(t, emailName, emailFile, email, email)
	}
}

// set works on an empty volume, as before a profile's first up, which is when
// the quickstart sets the viewer's password: it makes its value's file alone,
// and the next plain run makes the rest, keeping it.
func TestSetWorksBeforeTheFirstUp(t *testing.T) {
	for i, name := range setNames {
		dir := t.TempDir()
		value := valueFor(name, fakeToken)
		requireSucceeded(t, makeSecrets(t, dir, value, "set", name))
		if files := volume(t, dir); !maps.Equal(files, map[string]string{setFiles[i]: value}) {
			t.Errorf("set %s on an empty volume left %q, want %s alone, holding its value", name, slices.Sorted(maps.Keys(files)), setFiles[i])
		}
		requireSucceeded(t, makeSecrets(t, dir, ""))
		after := volume(t, dir)
		requireLayout(t, after)
		if after[setFiles[i]] != value {
			t.Errorf("%s changed on the first plain run, want the value set kept", setFiles[i])
		}
	}
}

// reset deletes each value make-secrets.sh makes, the viewer's password among
// them, though set replaced it, and each copy, then the stores' folders,
// naming each and the count, never a value, and keeps grafana/ and the
// settings in it, as set. Run again on the reset volume, it
// deletes nothing and succeeds. The next plain run makes the folders again, a
// new value for each, compared in memory, and the copies of the new ones.
func TestResetDeletesEachMadeValue(t *testing.T) {
	dir, _ := newVolume(t)
	for _, name := range setNames {
		requireSucceeded(t, makeSecrets(t, dir, valueFor(name, fakeToken), "set", name))
	}
	before := volume(t, dir)
	run := makeSecrets(t, dir, "", "reset")
	requireSucceeded(t, run)
	requireNoValueIn(t, run, before)
	requireOnlySettings(t, dir)
	deleted := []string{"postgres/superuser", "postgres/writer", "postgres/grafana", "clickhouse/admin", "clickhouse/ingest",
		"clickhouse/grafana", "clickhouse/otel_writer", "clickhouse/otel_reader", "clickhouse/kafka_setup", "grafana/admin", "grafana/secret-key",
		viewerFile, "kafka/ingest", "kafka/clickhouse", "grafana/postgres", "grafana/clickhouse", "grafana/clickhouse-otel", "collector/clickhouse",
		"kafka-setup/clickhouse", "kafka-setup/kafka", emptyCAFile, "postgres/", "clickhouse/", "kafka/"}
	var want strings.Builder
	for _, name := range deleted {
		want.WriteString("make-secrets: deleted " + name + "\n")
	}
	fmt.Fprintf(&want, "make-secrets: %d deleted\n", len(deleted))
	if run.Stdout != want.String() || run.Stderr != "" {
		t.Errorf("reset printed %q, stderr %q, want %q and nothing", run.Stdout, run.Stderr, want.String())
	}
	again := makeSecrets(t, dir, "", "reset")
	if again.ExitCode != 0 || again.Stdout != "make-secrets: 0 deleted\n" || again.Stderr != "" {
		t.Errorf("reset of a reset volume: exit status %d, printed %q, stderr %q; want 0, that it deleted nothing, and nothing", again.ExitCode, again.Stdout, again.Stderr)
	}
	requireOnlySettings(t, dir)

	requireSucceeded(t, makeSecrets(t, dir, ""))
	after := volume(t, dir)
	requireLayout(t, after)
	for _, name := range generatedFiles {
		if after[name] == before[name] || !madeValue.MatchString(after[name]) {
			t.Errorf("%s after reset and a plain run: new %t, a made value %t; want a new made value", name, after[name] != before[name], madeValue.MatchString(after[name]))
		}
	}
	for copied, source := range copiedFiles {
		if after[copied] != after[source] {
			t.Errorf("%s isn't a copy of %s", copied, source)
		}
	}
	for i, name := range settingFiles {
		if after[name] != valueFor(settingNames[i], fakeToken) {
			t.Errorf("%s changed, want the value set kept", name)
		}
	}
}

// requireOnlySettings fails the test unless dir, a volume, holds the
// settings' files in grafana/ alone, and no store's folder, so a store
// started without the secrets service can't mount its folder.
func requireOnlySettings(t *testing.T, dir string) {
	t.Helper()
	want := slices.Sorted(slices.Values(settingFiles))
	if got := slices.Sorted(maps.Keys(volume(t, dir))); !slices.Equal(got, want) {
		t.Errorf("after reset the volume holds %q, want %q alone", got, want)
	}
	for _, folder := range []string{"postgres", "clickhouse", "kafka", "ca"} {
		if _, err := os.Stat(filepath.Join(dir, folder)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("after reset the %s folder: %v, want it gone", folder, err)
		}
	}
}

// set takes one name alone, a setting's or the viewer's password's, reset
// takes nothing, and a command it doesn't know is refused without naming it,
// since it could be a token typed in the wrong place; none changes the
// volume.
func TestMakeSecretsRefusesOtherCommands(t *testing.T) {
	dir, before := newVolume(t)
	for _, args := range [][]string{{"set"}, {"set", "grafana/admin"}, {"set", "admin"}, {"set", tokenFile}, {"set", "grafana-cloud-token", "x"},
		{"set", "viewer"}, {"set", viewerFile}, {"set", "grafana-admin"}, {"set", viewerName, "x"}, {"set", emailFile}, {"set", "google-client"}} {
		run := makeSecrets(t, dir, fakeToken, args...)
		if run.ExitCode != 1 || run.Stderr != "make-secrets: set takes one name: grafana-cloud-token, grafana-cloud-url, grafana-cloud-user, google-client-id, google-client-secret, google-email or grafana-viewer\n" {
			t.Errorf("%q: exit status %d, stderr %q; want 1 and the refusal", args, run.ExitCode, run.Stderr)
		}
	}
	if run := makeSecrets(t, dir, "", "reset", fakeToken); run.ExitCode != 1 || run.Stderr != "make-secrets: reset takes no arguments\n" {
		t.Errorf("reset with an argument: exit status %d, stderr of %d bytes; want 1 and the refusal", run.ExitCode, len(run.Stderr))
	}
	run := makeSecrets(t, dir, "", fakeToken)
	if run.ExitCode != 1 || strings.Contains(run.Stderr, fakeToken) || !strings.HasPrefix(run.Stderr, "make-secrets: unknown command") {
		t.Errorf("an unknown command: exit status %d, stderr of %d bytes; want 1, refused without naming it", run.ExitCode, len(run.Stderr))
	}
	after := volume(t, dir)
	requireLayout(t, after)
	requireUnchanged(t, before, after, "")
}
