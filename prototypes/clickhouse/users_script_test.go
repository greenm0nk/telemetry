package clickhouse

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/greenm0nk/telemetry/internal/shelltest"
	"github.com/greenm0nk/telemetry/prototypes/secrets/secretstest"
)

// fakeClient stands in for the clickhouse command the init scripts run, and
// for the entrypoint require-admin.sh runs. It records that it ran by writing
// its arguments, a line each, to argv beside it, the admin's password its
// environment holds to password, the file its CLICKHOUSE_PASSWORD_FILE names
// to password-file, and what it reads to stdin. It uses only bash's builtins:
// the init scripts' PATH holds nothing else.
const fakeClient = `#!/bin/bash
dir="${0%/*}"
printf '%s\n' "$@" > "$dir/argv"
printf '%s' "${CLICKHOUSE_PASSWORD-}" > "$dir/password"
printf '%s' "${CLICKHOUSE_PASSWORD_FILE-}" > "$dir/password-file"
while IFS= read -r line || [[ -n "$line" ]]; do printf '%s\n' "$line"; done > "$dir/stdin"
`

// The users' passwords the scripts read, plain so they can't be taken for
// real ones, that pass 02-users.sh's rule. The admin's is the one
// make-secrets.sh makes, which must reach the client through its
// environment, never its command line.
var (
	safeIngestPassword     = strings.Repeat("a", 24)
	safeGrafanaPassword    = strings.Repeat("b", 24)
	safeOtelWriterPassword = strings.Repeat("c", 24)
	safeOtelReaderPassword = strings.Repeat("f", 24)
	safeKafkaSetupPassword = strings.Repeat("9", 24)
)

// usersScriptUsers are the users 02-users.sh creates, each with a password
// from its file of the same name, in the script's order.
var usersScriptUsers = []string{"ingest", "grafana", "otel_writer", "otel_reader", "kafka_setup"}

// clientArgs are the arguments each init script runs the client with.
const clientArgs = "client\n--host\n127.0.0.1\n--multiquery\n"

// initScripts are the init scripts that run the client, in the order the
// image runs them.
var initScripts = []string{"01-events.sh", "02-users.sh", "03-scorecard.sh", "04-otel.sh", "05-pipeline.sh"}

// usersRun is what a run of an init script did.
type usersRun struct {
	exitCode int
	stderr   string
	// admin is the admin's password the run's secrets folder held, "" if it
	// held none.
	admin string
	// ran is whether the client ran, and argv, password and stdin what it was
	// given: its arguments, the admin's password in its environment, and its
	// input.
	ran      bool
	argv     string
	password string
	stdin    string
}

// runUsersScript runs 02-users.sh with bash, against the fake client, with
// the ingest and grafana users' passwords in its secrets folder.
func runUsersScript(t *testing.T, ingestPassword, grafanaPassword string) usersRun {
	t.Helper()
	return runInitScript(t, "02-users.sh", ingestPassword, grafanaPassword)
}

// runInitScript runs script, a file in initdb/, as runInitScriptWith does,
// with a secrets folder clickhouseSecrets made, the ingest and grafana users'
// passwords in it replaced with those given, and the otel and kafka_setup
// users' with the safe ones.
func runInitScript(t *testing.T, script, ingestPassword, grafanaPassword string) usersRun {
	t.Helper()
	secrets := clickhouseSecrets(t)
	writeSecret(t, secrets, "ingest", ingestPassword)
	writeSecret(t, secrets, "grafana", grafanaPassword)
	writeSecret(t, secrets, "otel_writer", safeOtelWriterPassword)
	writeSecret(t, secrets, "otel_reader", safeOtelReaderPassword)
	writeSecret(t, secrets, "kafka_setup", safeKafkaSetupPassword)
	return runInitScriptWith(t, script, secrets)
}

// runInitScriptWith runs script, a file in initdb/, with bash, against the
// fake client, with secrets as ClickHouse's folder of the secrets volume. As
// in the container, the admin's password isn't in its environment: the
// entrypoint doesn't export it.
func runInitScriptWith(t *testing.T, script, secrets string) usersRun {
	t.Helper()
	fakeDir := fakeClientDir(t)
	initdb, err := filepath.Abs("initdb")
	if err != nil {
		t.Fatalf("find initdb: %v", err)
	}
	result := shelltest.Run(t, shelltest.Script{Path: filepath.Join(initdb, script), Dir: initdb, Env: scriptEnv(t, fakeDir, secrets)})
	run := usersRun{exitCode: result.ExitCode, stderr: result.Stderr}
	run.admin, _ = readOptional(t, filepath.Join(secrets, "admin"))
	run.argv, run.ran = readOptional(t, filepath.Join(fakeDir, "argv"))
	run.password, _ = readOptional(t, filepath.Join(fakeDir, "password"))
	run.stdin, _ = readOptional(t, filepath.Join(fakeDir, "stdin"))
	return run
}

// clickhouseSecrets returns ClickHouse's folder of a new secrets volume that
// make-secrets.sh filled, as secretstest.MakeVolume makes it, so the scripts
// read the files it makes, by the names it gives them.
func clickhouseSecrets(t *testing.T) string {
	t.Helper()
	return filepath.Join(secretstest.MakeVolume(t, "../secrets/make-secrets.sh"), "clickhouse")
}

// writeSecret writes value to the file name in secrets, a secrets folder.
func writeSecret(t *testing.T, secrets, name, value string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(secrets, name), []byte(value), 0o600); err != nil {
		t.Fatalf("write the %s password: %v", name, err)
	}
}

// fakeClientDir returns a new folder holding fakeClient, as clickhouse.
func fakeClientDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "clickhouse"), []byte(fakeClient), 0o700); err != nil { //nolint:gosec // G306: the fake client must be executable.
		t.Fatalf("write the fake client: %v", err)
	}
	return dir
}

// scriptEnv returns the whole environment the init scripts run with: a PATH
// of fakeDir alone, the fake client's, a TMPDIR of their own for bash's here
// documents, the admin user the image names, and secrets as their secrets
// folder.
func scriptEnv(t *testing.T, fakeDir, secrets string) []string {
	t.Helper()
	return []string{
		"PATH=" + fakeDir,
		"TMPDIR=" + filepath.ToSlash(t.TempDir()),
		"CLICKHOUSE_USER=admin",
		"TELEMETRY_SECRETS_DIR=" + filepath.ToSlash(secrets),
	}
}

// requireAdminByEnvironment fails the test unless run's client got the
// admin's password in its environment, and not among its arguments, which
// are clientArgs. It never prints the password.
func requireAdminByEnvironment(t *testing.T, script string, run usersRun) {
	t.Helper()
	if run.argv != clientArgs {
		t.Errorf("%s ran the client with %d bytes of arguments, want %q", script, len(run.argv), clientArgs)
	}
	if run.admin == "" || run.password != run.admin {
		t.Errorf("%s gave the client %d bytes in CLICKHOUSE_PASSWORD, want the admin's password, from its file, of %d bytes", script, len(run.password), len(run.admin))
	}
}

// readOptional returns the contents of the file at path, and whether it
// exists.
func readOptional(t *testing.T, path string) (string, bool) {
	t.Helper()
	b, err := os.ReadFile(path) //nolint:gosec // G304: the path is in the test's own temporary directory.
	if errors.Is(err, fs.ErrNotExist) {
		return "", false
	}
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(b), true
}

// A password that isn't 16 or more letters and digits stops the script before
// it runs the client, with an error that names the user and its file, and not
// the value, since the value would sit in the SQL unescaped.
func TestUsersScriptRefusesUnsafePasswords(t *testing.T) {
	const injection = "abc'; DROP USER admin; --"
	short := strings.Repeat("d", 15)
	for _, user := range usersScriptUsers {
		for _, refused := range []string{injection, short} {
			secrets := clickhouseSecrets(t)
			writeSecret(t, secrets, user, refused)
			run := runInitScriptWith(t, "02-users.sh", secrets)
			if run.exitCode != 1 || run.ran {
				t.Errorf("the %s user's password of %d bytes: exit status %d, client ran: %t; want 1 and not run", user, len(refused), run.exitCode, run.ran)
			}
			named := "the " + user + " user's password, in "
			if !strings.Contains(run.stderr, named) || strings.Contains(run.stderr, refused) {
				t.Errorf("the %s user's password of %d bytes: stderr of %d bytes, want it holding %q and not the value", user, len(refused), len(run.stderr), named)
			}
		}
	}
}

// Safe passwords reach the client in its SQL, and the admin's password
// reaches it through its environment, off its command line.
func TestUsersScriptCreatesTheUsers(t *testing.T) {
	run := runUsersScript(t, safeIngestPassword, safeGrafanaPassword)
	if run.exitCode != 0 || !run.ran {
		t.Fatalf("exit status %d, client ran: %t, stderr %q; want 0 and run", run.exitCode, run.ran, run.stderr)
	}
	requireAdminByEnvironment(t, "02-users.sh", run)
	var parts []string
	for _, user := range usersScriptUsers {
		parts = append(parts, "CREATE USER IF NOT EXISTS "+user)
	}
	parts = append(parts, safeIngestPassword, safeGrafanaPassword, safeOtelWriterPassword, safeOtelReaderPassword, safeKafkaSetupPassword)
	for i, part := range parts {
		if !strings.Contains(run.stdin, part) {
			t.Errorf("the client's SQL, of %d bytes, doesn't hold part %d of %d: each CREATE USER, then each password", len(run.stdin), i+1, len(parts))
		}
	}
}

// 01-events.sh, 03-scorecard.sh, 04-otel.sh and 05-pipeline.sh run their SQL,
// kept in sql/, through the client, giving it the admin's password through
// its environment, off its command line.
func TestSQLScriptsGiveTheAdminsPasswordByEnvironment(t *testing.T) {
	for script, sql := range map[string]string{
		"01-events.sh": "01-events.sql", "03-scorecard.sh": "03-scorecard.sql", "04-otel.sh": "04-otel.sql", "05-pipeline.sh": "05-pipeline.sql",
	} {
		run := runInitScript(t, script, safeIngestPassword, safeGrafanaPassword)
		if run.exitCode != 0 || !run.ran {
			t.Fatalf("%s: exit status %d, client ran: %t, stderr %q; want 0 and run", script, run.exitCode, run.ran, run.stderr)
		}
		requireAdminByEnvironment(t, script, run)
		if want := prototypesFile(t, "clickhouse/initdb/sql/"+sql); run.stdin != want {
			t.Errorf("%s gave the client %d bytes, want sql/%s, %d bytes", script, len(run.stdin), sql, len(want))
		}
	}
}

// badAdminPasswords are admin's passwords make-secrets.sh never makes, by
// what's wrong with each: it makes 48 lowercase hex digits.
var badAdminPasswords = map[string]string{
	"empty":      "",
	"short":      strings.Repeat("e", 47),
	"long":       strings.Repeat("e", 49),
	"upper case": strings.Repeat("E", 48),
	"not hex":    strings.Repeat("e", 47) + "g",
	"two lines":  strings.Repeat("e", 48) + "\n" + strings.Repeat("e", 48),
}

// Each script that runs the client stops before it does when the admin's
// password is missing, empty or not 48 lowercase hex digits, as a file
// deleted or changed by hand leaves it, with an error that names the file,
// and not the value.
func TestInitScriptsRefuseABadAdminPassword(t *testing.T) {
	secrets := clickhouseSecrets(t)
	admin := filepath.Join(secrets, "admin")
	if err := os.Remove(admin); err != nil {
		t.Fatalf("delete the admin's password: %v", err)
	}
	for _, script := range initScripts {
		requireAdminRefused(t, script, "missing", runInitScriptWith(t, script, secrets), filepath.ToSlash(admin))
	}
	for desc, password := range badAdminPasswords {
		writeSecret(t, secrets, "admin", password)
		for _, script := range initScripts {
			requireAdminRefused(t, script, desc, runInitScriptWith(t, script, secrets), filepath.ToSlash(admin))
		}
	}
}

// requireAdminRefused fails the test unless run, of script with the admin's
// password at file as desc says, exited 1 without running the client, with
// an error naming file and holding no value but the empty one.
func requireAdminRefused(t *testing.T, script, desc string, run usersRun, file string) {
	t.Helper()
	if run.exitCode != 1 || run.ran {
		t.Errorf("%s with the admin's password %s: exit status %d, client ran: %t; want 1 and not run", script, desc, run.exitCode, run.ran)
	}
	named := script + ": ClickHouse's admin password, " + file + ", is missing, empty or not 48 lowercase hex digits"
	if !strings.Contains(run.stderr, named) || (run.admin != "" && strings.Contains(run.stderr, run.admin)) {
		t.Errorf("%s with the admin's password %s: stderr of %d bytes, want it holding %q and not the value", script, desc, len(run.stderr), named)
	}
}

// sourceDriver sources each init script its arguments name, in order, as the
// ClickHouse image's entrypoint does one that isn't executable, as git
// checks them out: in its own shell, under set -eo pipefail and nullglob,
// with the admin's password in CLICKHOUSE_PASSWORD, unexported. It then
// prints, by name only, each variable and function the scripts left behind,
// each variable they exported, each variable but its own and
// CLICKHOUSE_PASSWORD holding one of the passwords, BASH_REMATCH among them,
// and each kind of shell option they changed; then done. It uses only bash's
// builtins, and none that bash 3.2, macOS's /bin/bash, lacks, such as
// associative arrays: each set of names it keeps is a line each, between
// newlines, so a name is in it when a newline, the name and a newline are.
const sourceDriver = `#!/bin/bash
set -eo pipefail
shopt -s nullglob
CLICKHOUSE_PASSWORD=$(<"$TELEMETRY_SECRETS_DIR/admin")
driver_passwords=("$CLICKHOUSE_PASSWORD" "$(<"$TELEMETRY_SECRETS_DIR/ingest")" "$(<"$TELEMETRY_SECRETS_DIR/grafana")"
  "$(<"$TELEMETRY_SECRETS_DIR/otel_writer")" "$(<"$TELEMETRY_SECRETS_DIR/otel_reader")" "$(<"$TELEMETRY_SECRETS_DIR/kafka_setup")")
driver_nl=$'\n'
driver_variables=$driver_nl$(compgen -v)$driver_nl
driver_exported=$driver_nl$(compgen -e)$driver_nl
# compgen fails when it finds none, as with no function.
driver_functions=$driver_nl$(compgen -A function || :)$driver_nl
driver_flags=$- driver_set=$(set +o) driver_shopt=$(shopt -p)
for driver_script in "$@"; do
  . "$driver_script"
done
for driver_name in $(compgen -v); do
  case $driver_name in driver_*) continue ;; esac
  case $driver_variables in *"$driver_nl$driver_name$driver_nl"*) ;; *) echo "left variable $driver_name" ;; esac
  if [[ $driver_name == CLICKHOUSE_PASSWORD ]]; then continue; fi
  for driver_password in "${driver_passwords[@]}"; do
    if [[ ${!driver_name-} == "$driver_password" ]]; then echo "a password in $driver_name"; fi
  done
done
for driver_name in $(compgen -e); do
  case $driver_exported in *"$driver_nl$driver_name$driver_nl"*) ;; *) echo "exported $driver_name" ;; esac
done
for driver_name in $(compgen -A function); do
  case $driver_functions in *"$driver_nl$driver_name$driver_nl"*) ;; *) echo "left function $driver_name" ;; esac
done
if [[ $- != "$driver_flags" ]]; then echo "changed the flags"; fi
if [[ $(set +o) != "$driver_set" ]]; then echo "changed set -o options"; fi
if [[ $(shopt -p) != "$driver_shopt" ]]; then echo "changed shopt options"; fi
echo done
`

// Sourced, as the image's entrypoint sources them from a checkout that keeps
// them unexecutable, the init scripts run under its set -eo pipefail and
// leave nothing behind in its shell: no variable, none holding a password,
// none exported, no function and no option changed.
func TestInitScriptsSourcedLeaveNothingBehind(t *testing.T) {
	scripts, err := filepath.Glob(filepath.Join("initdb", "*.sh"))
	if err != nil || len(scripts) != len(initScripts) {
		t.Fatalf("find initdb's scripts: %v, found %d, want %d", err, len(scripts), len(initScripts))
	}
	for i, script := range scripts {
		path, err := filepath.Abs(script)
		if err != nil {
			t.Fatalf("find %s: %v", script, err)
		}
		scripts[i] = filepath.ToSlash(path)
	}
	driverDir := t.TempDir()
	driver := filepath.Join(driverDir, "source-driver.sh")
	if err := os.WriteFile(driver, []byte(sourceDriver), 0o600); err != nil {
		t.Fatalf("write the driver: %v", err)
	}
	fakeDir := fakeClientDir(t)
	run := shelltest.Run(t, shelltest.Script{Path: driver, Args: scripts, Dir: driverDir, Env: scriptEnv(t, fakeDir, clickhouseSecrets(t))})
	if run.ExitCode != 0 || run.Stdout != "done\n" {
		t.Errorf("sourcing %d scripts: exit status %d, stdout %q, stderr %q; want 0 and done alone", len(scripts), run.ExitCode, run.Stdout, run.Stderr)
	}
	if _, ran := readOptional(t, filepath.Join(fakeDir, "argv")); !ran {
		t.Error("sourcing the scripts ran no client, want each to run it")
	}
}

// associativeArray is a declaration of an associative array, which bash 3.2
// doesn't have: declare, local or typeset with -A among its options.
var associativeArray = regexp.MustCompile(`\b(declare|local|typeset)\s+-[A-Za-z]*A`)

// The sourced-script driver runs on bash 3.2, macOS's /bin/bash, so it
// declares no associative array.
func TestSourceDriverDeclaresNoAssociativeArray(t *testing.T) {
	if found := associativeArray.FindString(sourceDriver); found != "" {
		t.Errorf("sourceDriver declares an associative array, %q, which bash 3.2 lacks", found)
	}
}

// The image runs each .sql file, and each .sql.gz, in initdb/ with the admin's
// password on the client's command line, so initdb/ holds none: its SQL is in
// sql/, a folder the image passes over, run by its .sh files.
func TestInitdbHoldsNoSQLTheImageRuns(t *testing.T) {
	entries, err := os.ReadDir("initdb")
	if err != nil {
		t.Fatalf("list initdb: %v", err)
	}
	for _, entry := range entries {
		if name := entry.Name(); !entry.IsDir() && (strings.HasSuffix(name, ".sql") || strings.HasSuffix(name, ".sql.gz")) {
			t.Errorf("initdb/%s: the image would run it with the admin's password on the client's command line; keep SQL in initdb/sql/, run by a .sh file", name)
		}
	}
}

// grafanaBound is a setting 02-users.sh's grafana_reader profile bounds every
// grafana query with: its name, its value as the script sets it and as
// getSetting formats it, and the constraint the script puts on it, if any.
type grafanaBound struct {
	name, value, constraint string
}

// grafanaBounds are grafana_reader's settings, in the script's order.
var grafanaBounds = []grafanaBound{
	{"readonly", "1", ""},
	{"max_execution_time", "60", "MIN 1 MAX 65 CHANGEABLE_IN_READONLY"},
	{"max_memory_usage", "1073741824", ""},
	{"max_memory_usage_for_user", "2147483648", ""},
	{"max_result_bytes", "67108864", ""},
	{"max_temporary_data_on_disk_size_for_user", "268435456", ""},
	{"max_concurrent_queries_for_user", "10", ""},
}

// wantGrafanaStatements returns the statements that must end the script's
// SQL, as sqlStatements gives them: grafana_reader's profile, with
// grafanaBounds alone, then the grafana user, with that profile alone, then
// the Collector example's otel_reader, with that profile alone, and its one
// grant, to read the otel database.
func wantGrafanaStatements() []string {
	settings := make([]string, len(grafanaBounds))
	for i, b := range grafanaBounds {
		settings[i] = strings.TrimSpace(b.name + " = " + b.value + " " + b.constraint)
	}
	return []string{
		"CREATE SETTINGS PROFILE IF NOT EXISTS grafana_reader SETTINGS " + strings.Join(settings, ", "),
		"CREATE USER IF NOT EXISTS grafana IDENTIFIED WITH sha256_password BY '" + safeGrafanaPassword +
			"' DEFAULT DATABASE telemetry SETTINGS PROFILE 'grafana_reader'",
		"CREATE USER IF NOT EXISTS otel_reader IDENTIFIED WITH sha256_password BY '" + safeOtelReaderPassword +
			"' DEFAULT DATABASE otel SETTINGS PROFILE 'grafana_reader'",
		"GRANT SELECT ON otel.* TO otel_reader",
	}
}

// sqlStatements returns the statements of sql, the client's input, each
// without its comments and its semicolon, its whitespace made single spaces.
func sqlStatements(sql string) []string {
	var code strings.Builder
	for line := range strings.Lines(sql) {
		beforeComment, _, _ := strings.Cut(line, "--")
		code.WriteString(beforeComment)
		code.WriteByte('\n')
	}
	var statements []string
	for statement := range strings.SplitSeq(code.String(), ";") {
		if fields := strings.Fields(statement); len(fields) > 0 {
			statements = append(statements, strings.Join(fields, " "))
		}
	}
	return statements
}

// The script's SQL ends with grafana_reader's profile, exactly grafanaBounds,
// then the grafana user with that profile and no setting of its own, since
// Grafana runs its signed-in viewers' SQL as grafana, then otel_reader the
// same way, as the Collector example's datasource runs them as otel_reader,
// with its one grant: no bound loosened, no override on either user, nothing
// after them to change any, and no earlier statement that names grafana, as
// one creating the profile first would.
func TestUsersScriptBoundsGrafana(t *testing.T) {
	run := runUsersScript(t, safeIngestPassword, safeGrafanaPassword)
	if run.exitCode != 0 || !run.ran {
		t.Fatalf("exit status %d, client ran: %t, stderr %q; want 0 and run", run.exitCode, run.ran, run.stderr)
	}
	statements, want := sqlStatements(run.stdin), wantGrafanaStatements()
	split := len(statements) - len(want)
	if split < 0 || !slices.Equal(statements[split:], want) {
		t.Fatalf("client's statements\n%s\nwant them to end with\n%s", strings.Join(statements, "\n"), strings.Join(want, "\n"))
	}
	for _, statement := range statements[:split] {
		if strings.Contains(statement, "grafana") {
			t.Errorf("client's statement %q names grafana before its profile and user are created", statement)
		}
	}
}

// The only statements of the script's SQL that name otel_writer create it,
// with no setting of its own, and grant it INSERT on the otel database, so
// the Collector's exporter may insert there and do nothing else: not read,
// alter or drop what it wrote, nor reach the events table.
func TestUsersScriptLimitsTheCollectorsWriter(t *testing.T) {
	run := runUsersScript(t, safeIngestPassword, safeGrafanaPassword)
	if run.exitCode != 0 || !run.ran {
		t.Fatalf("exit status %d, client ran: %t, stderr %q; want 0 and run", run.exitCode, run.ran, run.stderr)
	}
	var got []string
	for _, statement := range sqlStatements(run.stdin) {
		if strings.Contains(statement, "otel_writer") {
			got = append(got, statement)
		}
	}
	want := []string{
		"CREATE USER IF NOT EXISTS otel_writer IDENTIFIED WITH sha256_password BY '" + safeOtelWriterPassword + "' DEFAULT DATABASE otel",
		"GRANT INSERT ON otel.* TO otel_writer",
	}
	if !slices.Equal(got, want) {
		t.Errorf("client's statements naming otel_writer\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// The only statements of the script's SQL that name kafka_setup create it,
// with no setting of its own, and grant it what kafka-setup.sh needs: to make
// the kafka_ingest database, its Kafka table and its view, to read from the
// Kafka engine, and to read and insert into the events table, which the view
// needs as its definer; for a replay, to drop its Kafka table and view by
// those names alone, and to make, read, insert into and drop its scratch
// table; nothing on another table or database.
func TestUsersScriptLimitsTheKafkaSetup(t *testing.T) {
	run := runUsersScript(t, safeIngestPassword, safeGrafanaPassword)
	if run.exitCode != 0 || !run.ran {
		t.Fatalf("exit status %d, client ran: %t, stderr %q; want 0 and run", run.exitCode, run.ran, run.stderr)
	}
	var got []string
	for _, statement := range sqlStatements(run.stdin) {
		if strings.Contains(statement, "kafka_setup") {
			got = append(got, statement)
		}
	}
	want := []string{
		"CREATE USER IF NOT EXISTS kafka_setup IDENTIFIED WITH sha256_password BY '" + safeKafkaSetupPassword + "'",
		"GRANT CREATE DATABASE, CREATE TABLE, CREATE VIEW, SELECT ON kafka_ingest.* TO kafka_setup",
		"GRANT KAFKA ON *.* TO kafka_setup",
		"GRANT SELECT, INSERT ON telemetry.events TO kafka_setup",
		"GRANT DROP TABLE ON kafka_ingest.replay_queue TO kafka_setup",
		"GRANT DROP VIEW ON kafka_ingest.replay_view TO kafka_setup",
		"GRANT CREATE TABLE, DROP TABLE, SELECT, INSERT ON telemetry.events_replay TO kafka_setup",
	}
	if !slices.Equal(got, want) {
		t.Errorf("client's statements naming kafka_setup\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
