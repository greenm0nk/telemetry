package secrets

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/greenm0nk/telemetry/internal/shelltest"
)

// The test binary is the fake docker the Fetcher runs: started with a
// DOCKER_CONFIG folder that holds fakeFile, it answers as that file says,
// instead of running the tests. A Fetcher passes docker DOCKER_CONFIG, so a
// test's folder reaches its fake, and nothing else of the test's own
// environment does.
const (
	// fakeFile holds the fake's answers, by subcommand, as JSON.
	fakeFile = "fake-docker.json"
	// callsFile is where the fake records each call, a JSON line each.
	callsFile = "calls.jsonl"
	// fakeMarker is what the fake prints on stderr, and on stdout too when it
	// fails, which no error may hold.
	fakeMarker = "FAKE-DOCKER-OUTPUT"
)

// fakeAnswer is what the fake prints on stdout for a subcommand, and the
// status it exits with.
type fakeAnswer struct {
	Stdout string `json:"stdout"`
	Exit   int    `json:"exit"`
}

// fakeCall is one call the fake got: its arguments, and the names of the
// variables in its environment, never their values.
type fakeCall struct {
	Args []string `json:"args"`
	Env  []string `json:"env"`
}

func TestMain(m *testing.M) {
	if dir, ok := os.LookupEnv("DOCKER_CONFIG"); ok {
		if answers, err := os.ReadFile(filepath.Join(dir, fakeFile)); err == nil { //nolint:gosec // G304: the fake's own folder, which its test made.
			os.Exit(fakeDocker(dir, answers))
		}
	}
	os.Exit(m.Run())
}

// fakeDocker answers as docker, its folder dir and its answers as given: it
// records the call, then prints the answer for its subcommand, its first
// argument, and exits with its status. It fails any other subcommand.
func fakeDocker(dir string, answers []byte) int {
	var byCommand map[string]fakeAnswer
	if err := json.Unmarshal(answers, &byCommand); err != nil {
		fmt.Fprintln(os.Stderr, "fake docker:", err)
		return 2
	}
	if err := recordCall(dir); err != nil {
		fmt.Fprintln(os.Stderr, "fake docker:", err)
		return 2
	}
	fmt.Fprintln(os.Stderr, fakeMarker)
	answer, ok := byCommand[os.Args[1]]
	if !ok {
		answer = fakeAnswer{Exit: 125}
	}
	if answer.Exit != 0 {
		fmt.Println(fakeMarker)
	}
	fmt.Print(answer.Stdout)
	return answer.Exit
}

// recordCall appends the fake's arguments, and the names of its variables, to
// callsFile in dir. Windows's hidden =C: style variables aren't recorded.
func recordCall(dir string) error {
	var names []string
	for _, entry := range os.Environ() {
		if name, _, _ := strings.Cut(entry, "="); name != "" {
			names = append(names, name)
		}
	}
	line, err := json.Marshal(fakeCall{Args: os.Args[1:], Env: names})
	if err != nil {
		return err
	}
	calls, err := os.OpenFile(filepath.Join(dir, callsFile), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600) //nolint:gosec // G304: the fake's own folder.
	if err != nil {
		return err
	}
	_, err = calls.Write(append(line, '\n'))
	return errors.Join(err, calls.Close())
}

var (
	// fakeID is a container's ID as the fake's ps prints it.
	fakeID = strings.Repeat("c0", 32)
	// fakeValue is a value in the form make-secrets.sh makes, as the fake's
	// exec prints it: plain, so it can't be taken for a real one. The tests
	// compare it, and never print it.
	fakeValue = strings.Repeat("0123456789abcdef", 3)
	// overrideValue is an override in the form 02-users.sh accepts.
	overrideValue = strings.Repeat("Ov3rRide", 3)
)

// fakeProject is the Compose project of the checkout newFake's Fetcher works
// in, named for its folder.
const fakeProject = "telemetry"

// checkout returns a new folder named name that holds prototypes/compose.yaml,
// as a checkout of the repository does: empty, since the Fetcher reads only
// that it's there.
func checkout(t *testing.T, name string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), name)
	if err := os.MkdirAll(filepath.Join(dir, "prototypes"), 0o700); err != nil {
		t.Fatalf("make a checkout: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "prototypes", "compose.yaml"), nil, 0o600); err != nil {
		t.Fatalf("write the checkout's compose.yaml: %v", err)
	}
	return dir
}

// noEnv is an environment with nothing set.
func noEnv(string) (string, bool) { return "", false }

// fake is a fake docker for one test: a Fetcher that runs it, its folder,
// and the log the Fetcher writes.
type fake struct {
	fetcher *Fetcher
	dir     string
	log     *bytes.Buffer
}

// newFake returns a fake docker that answers as answers says, and a Fetcher
// that runs it, from the prototypes folder of a checkout named fakeProject,
// with env as the environment it reads, DOCKER_CONFIG, the fake's folder,
// added.
func newFake(t *testing.T, answers map[string]fakeAnswer, env map[string]string) fake {
	t.Helper()
	return newFakeIn(t, filepath.Join(checkout(t, fakeProject), "prototypes"), answers, env)
}

// newFakeIn returns a fake docker and a Fetcher that runs it, as newFake
// does, but working in workDir.
func newFakeIn(t *testing.T, workDir string, answers map[string]fakeAnswer, env map[string]string) fake {
	t.Helper()
	docker, err := os.Executable()
	if err != nil {
		t.Fatalf("find the test binary, the fake docker: %v", err)
	}
	dir := t.TempDir()
	data, err := json.Marshal(answers)
	if err != nil {
		t.Fatalf("encode the fake's answers: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, fakeFile), data, 0o600); err != nil {
		t.Fatalf("write the fake's answers: %v", err)
	}
	vars := maps.Clone(env)
	if vars == nil {
		vars = make(map[string]string)
	}
	vars["DOCKER_CONFIG"] = dir
	lookup := func(name string) (string, bool) {
		value, ok := vars[name]
		return value, ok
	}
	log := &bytes.Buffer{}
	return fake{NewFetcher(docker, workDir, lookup, slog.New(slog.NewTextHandler(log, nil))), dir, log}
}

// calls returns each call the fake got, in order, none if it never ran.
func (f fake) calls(t *testing.T) []fakeCall {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(f.dir, callsFile))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatalf("read the fake's calls: %v", err)
	}
	var calls []fakeCall
	lines := bufio.NewScanner(bytes.NewReader(data))
	for lines.Scan() {
		var call fakeCall
		if err := json.Unmarshal(lines.Bytes(), &call); err != nil {
			t.Fatalf("decode a call of the fake: %v", err)
		}
		calls = append(calls, call)
	}
	return calls
}

// answering returns the fake's answers for a running container whose file
// holds value.
func answering(value string) map[string]fakeAnswer {
	return map[string]fakeAnswer{"ps": {Stdout: fakeID + "\n"}, "exec": {Stdout: value}}
}

// psArgs are the arguments that find the service's running container in the
// Compose project.
func psArgs(project, service string) []string {
	return []string{"ps", "--quiet", "--no-trunc",
		"--filter", "label=com.docker.compose.project=" + project,
		"--filter", "label=com.docker.compose.service=" + service,
		"--filter", "label=com.docker.compose.oneoff=False"}
}

// requireCalls fails the test unless the fake got calls with these
// arguments, in order.
func requireCalls(t *testing.T, f fake, want ...[]string) {
	t.Helper()
	calls := f.calls(t)
	got := make([][]string, len(calls))
	for i, call := range calls {
		got[i] = call.Args
	}
	if !slices.EqualFunc(got, want, slices.Equal) {
		t.Errorf("docker was run with %q, want %q", got, want)
	}
}

// Fetch reads each secret from its file in its own service's one running
// container, in the checkout's project, and returns it byte for byte, the
// override's variables unset.
func TestFetchReadsEachSecretFromItsService(t *testing.T) {
	tests := []struct {
		secret        Secret
		service, file string
	}{
		{PostgresWriter, "postgres", "writer"},
		{PostgresGrafana, "postgres", "grafana"},
		{ClickHouseAdmin, "clickhouse", "admin"},
		{ClickHouseIngest, "clickhouse", "ingest"},
		{ClickHouseGrafana, "clickhouse", "grafana"},
		{ClickHouseOtelWriter, "clickhouse", "otel_writer"},
		{ClickHouseOtelReader, "clickhouse", "otel_reader"},
		{KafkaIngest, "kafka", "ingest"},
		{KafkaClickHouse, "kafka", "clickhouse"},
		{GrafanaViewer, "grafana", "viewer"},
	}
	for _, tt := range tests {
		t.Run(string(tt.secret), func(t *testing.T) {
			f := newFake(t, answering(fakeValue), nil)
			got, err := f.fetcher.Fetch(t.Context(), tt.secret)
			if err != nil {
				t.Fatalf("Fetch: %v", err)
			}
			if got != fakeValue {
				t.Errorf("Fetch returned %d bytes that aren't the file's %d", len(got), len(fakeValue))
			}
			requireCalls(t, f, psArgs(fakeProject, tt.service), []string{"exec", fakeID, "cat", "/run/secrets/" + tt.file})
		})
	}
}

// COMPOSE_PROJECT_NAME names the project whose container Fetch reads, as it
// does for Compose, whatever the checkout's folder.
func TestFetchReadsTheComposeProjectsContainer(t *testing.T) {
	f := newFake(t, answering(fakeValue), map[string]string{"COMPOSE_PROJECT_NAME": "telemetry-worktree"})
	if _, err := f.fetcher.Fetch(t.Context(), GrafanaViewer); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	requireCalls(t, f, psArgs("telemetry-worktree", "grafana"), []string{"exec", fakeID, "cat", "/run/secrets/viewer"})
}

// Without COMPOSE_PROJECT_NAME, or with it empty, as a shell can leave it and
// as Compose treats it, the project is named after the checkout's folder, the
// nearest at or above the working folder that holds prototypes/compose.yaml,
// as Compose normalizes its name.
func TestProjectIsTheCheckoutsFolder(t *testing.T) {
	for _, tt := range []struct{ folder, want string }{
		{"telemetry", "telemetry"},
		{"docker-passwords", "docker-passwords"},
		{"Tel.Probe_U16", "telprobe_u16"},
	} {
		workDir := filepath.Join(checkout(t, tt.folder), "prototypes", "postgres")
		for desc, env := range map[string]map[string]string{"unset": nil, "empty": {"COMPOSE_PROJECT_NAME": ""}} {
			lookup := func(name string) (string, bool) { value, ok := env[name]; return value, ok }
			got, err := NewFetcher("docker", workDir, lookup, slog.New(slog.DiscardHandler)).Project()
			if err != nil || got != tt.want {
				t.Errorf("the checkout %q, COMPOSE_PROJECT_NAME %s: Project = %q, %v; want %q", tt.folder, desc, got, err, tt.want)
			}
		}
	}
}

// The nearest checkout wins: a checkout inside another's folder is its own
// project.
func TestProjectIsTheNearestCheckout(t *testing.T) {
	outer := checkout(t, "telemetry")
	inner := filepath.Join(outer, "nested", "docker-passwords")
	if err := os.MkdirAll(filepath.Join(inner, "prototypes"), 0o700); err != nil {
		t.Fatalf("make the inner checkout: %v", err)
	}
	if err := os.WriteFile(filepath.Join(inner, "prototypes", "compose.yaml"), nil, 0o600); err != nil {
		t.Fatalf("write the inner checkout's compose.yaml: %v", err)
	}
	if got, err := NewFetcher("docker", filepath.Join(inner, "prototypes"), noEnv, slog.New(slog.DiscardHandler)).Project(); err != nil || got != "docker-passwords" {
		t.Errorf("Project = %q, %v; want the inner checkout's, docker-passwords", got, err)
	}
}

// A folder's name becomes a project's as Compose makes it one: lower-cased,
// with each character but a-z, 0-9, _ and - dropped, then the _ and - it
// starts with.
func TestNormalizeProjectNameIsComposes(t *testing.T) {
	for name, want := range map[string]string{
		"telemetry": "telemetry", "docker-passwords": "docker-passwords", "Tel.Probe_U16": "telprobe_u16",
		"-_Lead.Trim": "leadtrim", "x__-": "x__-", "Été 2": "t2", "...": "",
	} {
		if got := normalizeProjectName(name); got != want {
			t.Errorf("normalizeProjectName(%q) = %q, want %q", name, got, want)
		}
	}
}

// With no checkout at or above the working folder and no
// COMPOSE_PROJECT_NAME, and for a checkout whose folder's name leaves no
// project name, Fetch fails saying what to do, and docker doesn't run. The
// working folder with no checkout is a volume's root, such as C:\ or /, which
// no checkout sits above, as one can above a temporary folder.
func TestProjectErrorsSayWhatToDo(t *testing.T) {
	here, err := filepath.Abs(".")
	if err != nil {
		t.Fatalf("find the working folder: %v", err)
	}
	for _, tt := range []struct{ workDir, want string }{
		{filepath.VolumeName(here) + string(filepath.Separator), "run it inside the repository's checkout, or set COMPOSE_PROJECT_NAME"},
		{checkout(t, "___"), `the checkout's folder, "___", leaves no project name`},
	} {
		f := newFakeIn(t, tt.workDir, answering(fakeValue), nil)
		_, err := f.fetcher.Fetch(t.Context(), PostgresWriter)
		requireSafeError(t, err, tt.want, string(PostgresWriter), "postgres")
		requireCalls(t, f)
	}
}

// docker gets the variables DockerEnv picks, and nothing else of the
// environment the Fetcher reads: not a password of its own, nor the project
// name. On Windows os/exec adds SYSTEMROOT.
func TestDockerGetsOnlyTheVariablesItNeeds(t *testing.T) {
	env := map[string]string{"HOME": "/home/pat", "USERPROFILE": `C:\Users\pat`, "DOCKER_HOST": "unix:///run/docker.sock",
		"COMPOSE_PROJECT_NAME": "telemetry-prototypes", "OTHER_PASSWORD": "x", "PATH": "/usr/bin"}
	f := newFake(t, answering(fakeValue), env)
	if _, err := f.fetcher.Fetch(t.Context(), PostgresWriter); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	want := []string{"DOCKER_CONFIG", "DOCKER_HOST", "HOME"}
	if runtime.GOOS == "windows" {
		want = []string{"DOCKER_CONFIG", "DOCKER_HOST", "SYSTEMROOT", "USERPROFILE"}
	}
	for _, call := range f.calls(t) {
		got := slices.Sorted(slices.Values(call.Env))
		if !slices.EqualFunc(got, want, strings.EqualFold) {
			t.Errorf("docker %s got the variables %q, want %q", call.Args[0], got, want)
		}
	}
}

// Each way a fetch from a container fails is an error that names the secret
// and the service, and holds nothing docker printed, nor the value: no
// container, which names the command that starts it, and a .env that names
// another project, which Compose reads and the Fetcher doesn't, two, docker
// ps failing,
// which asks whether Docker is running, or printing something but an ID,
// docker exec failing, a value not in the form make-secrets.sh makes, and no
// docker to run.
func TestFetchErrorsNameTheSecretAndTheService(t *testing.T) {
	tests := []struct {
		desc    string
		answers map[string]fakeAnswer
		want    string
	}{
		{"no container", map[string]fakeAnswer{"ps": {}}, "the postgres service of the Compose project telemetry isn't running: start its profile from the repository's root, " +
			"`docker compose --project-directory . -f prototypes/compose.yaml --profile <profile> up --detach --wait`, as prototypes/README.md shows, " +
			"or a COMPOSE_PROJECT_NAME in a .env at the repository's root names another project"},
		{"two containers", map[string]fakeAnswer{"ps": {Stdout: fakeID + "\n" + strings.Repeat("d1", 32) + "\n"}}, "has 2 running containers, want one"},
		{"ps failing", map[string]fakeAnswer{"ps": {Exit: 1}}, "find the postgres service's container: docker ps: docker exited with status 1: is Docker running?"},
		{"ps printing no ID", map[string]fakeAnswer{"ps": {Stdout: fakeMarker + "\n"}}, "docker ps printed something other than a container's ID"},
		{"exec failing", map[string]fakeAnswer{"ps": {Stdout: fakeID}, "exec": {Stdout: fakeValue, Exit: 1}},
			"docker exec in the postgres service's container: docker exited with status 1"},
		{"a newline after the value", answering(fakeValue + "\n"), "/run/secrets/writer holds 49 bytes that aren't 48 lowercase hex digits"},
		{"upper case", answering(strings.ToUpper(fakeValue)), "holds 48 bytes that aren't 48 lowercase hex digits"},
		{"too short", answering(fakeValue[:47]), "holds 47 bytes that aren't"},
		{"empty", answering(""), "holds 0 bytes that aren't"},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			_, err := newFake(t, tt.answers, nil).fetcher.Fetch(t.Context(), PostgresWriter)
			requireSafeError(t, err, tt.want, string(PostgresWriter), "postgres")
		})
	}
	missing := NewFetcher(filepath.Join(t.TempDir(), "no-docker"), checkout(t, fakeProject), noEnv, slog.New(slog.DiscardHandler))
	_, err := missing.Fetch(t.Context(), PostgresWriter)
	requireSafeError(t, err, "docker ps: run docker:", string(PostgresWriter), "postgres")
}

// requireSafeError fails the test unless err holds want and each of names,
// and neither the fake's output nor the value it would print.
func requireSafeError(t *testing.T, err error, want string, names ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("got no error, want one holding %q", want)
	}
	msg := err.Error()
	if strings.Contains(msg, fakeMarker) || strings.Contains(msg, fakeValue) || strings.Contains(msg, strings.ToUpper(fakeValue)) {
		// Not printed: it holds the value.
		t.Fatalf("an error of %d bytes holds the fake docker's output or the value", len(msg))
	}
	for _, fragment := range append(names, want) {
		if !strings.Contains(msg, fragment) {
			t.Errorf("error %q, want it holding %q", msg, fragment)
		}
	}
}

// An override wins: Fetch returns it without running docker, and logs that
// it did by the variable's name, never the value.
func TestAnOverrideWinsAndIsLoggedByNameOnly(t *testing.T) {
	f := newFake(t, answering(fakeValue), map[string]string{string(ClickHouseIngest): overrideValue})
	got, err := f.fetcher.Fetch(t.Context(), ClickHouseIngest)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if got != overrideValue {
		t.Errorf("Fetch returned %d bytes that aren't the override's %d", len(got), len(overrideValue))
	}
	requireCalls(t, f)
	log := f.log.String()
	if strings.Contains(log, overrideValue) {
		t.Fatalf("the log, of %d bytes, holds the override's value", len(log))
	}
	if !strings.Contains(log, string(ClickHouseIngest)) {
		t.Errorf("log %q, want it naming %s", log, ClickHouseIngest)
	}
}

// An override that isn't 16 or more letters and digits is an error naming
// the variable, never its value, and docker doesn't run.
func TestABadOverrideIsRefused(t *testing.T) {
	const want = string(ClickHouseAdmin) + " is set, overriding the clickhouse service's own, but isn't 16 or more letters and digits"
	for _, value := range []string{"", "Short1", "has a space " + overrideValue, overrideValue + "\n"} {
		f := newFake(t, answering(fakeValue), map[string]string{string(ClickHouseAdmin): value})
		_, err := f.fetcher.Fetch(t.Context(), ClickHouseAdmin)
		if err == nil {
			t.Fatalf("Fetch with an override of %d bytes: no error, want it refused", len(value))
		}
		if !strings.HasPrefix(err.Error(), want) || (value != "" && strings.Contains(err.Error(), value)) {
			t.Errorf("Fetch with an override of %d bytes: an error that doesn't start %q, or holds the value", len(value), want)
		}
		requireCalls(t, f)
	}
}

// chosenPasswords are viewer's passwords as a person may choose them, which
// make-secrets.sh's set writes as they are, by what's in each: 4 characters,
// the fewest set-password.sh takes; quotes, a backslash and a $; spaces, one
// at each end; letters beyond ASCII; and a value make-secrets.sh makes.
var chosenPasswords = map[string]string{
	"4 characters":       "abcd",
	"quotes, \\ and $":   `a"b'c\d$e`,
	"spaces":             " two words ",
	"letters past ASCII": "pässwörd-日本",
	"a made value":       fakeValue,
}

// The viewer's password, which the person may choose, is fetched as any value
// make-secrets.sh's set writes: each of chosenPasswords comes back byte for
// byte. One that's empty or holds a line break, which set never writes, is
// refused, naming the secret and the service, never the value.
func TestFetchTakesTheViewersChosenPassword(t *testing.T) {
	for desc, value := range chosenPasswords {
		got, err := newFake(t, answering(value), nil).fetcher.Fetch(t.Context(), GrafanaViewer)
		if err != nil || got != value {
			t.Errorf("Fetch of viewer's password, %s: %d bytes, the file's %t, error %v; want the file's", desc, len(got), got == value, err)
		}
	}
	for desc, value := range map[string]string{"empty": "", "an LF after it": "abcd\n", "a CR within it": "ab\rcd"} {
		_, err := newFake(t, answering(value), nil).fetcher.Fetch(t.Context(), GrafanaViewer)
		want := fmt.Sprintf("/run/secrets/viewer holds %d bytes that aren't one line of one or more characters, the form make-secrets.sh's set writes", len(value))
		requireSafeError(t, err, want, string(GrafanaViewer), "grafana")
		if value != "" && strings.Contains(err.Error(), strings.TrimSpace(value)) {
			t.Errorf("Fetch of viewer's password, %s: an error of %d bytes holds the value", desc, len(err.Error()))
		}
	}
}

// An override of the viewer's password takes the form its file does, so one
// the person chose, read with sudo docker exec as the override's escape hatch
// does, passes: each of chosenPasswords is returned without running docker. A
// value holding a line break is refused, naming the variable, never the
// value.
func TestTheViewersOverrideTakesAChosenPassword(t *testing.T) {
	for desc, value := range chosenPasswords {
		f := newFake(t, answering(fakeValue), map[string]string{string(GrafanaViewer): value})
		got, err := f.fetcher.Fetch(t.Context(), GrafanaViewer)
		if err != nil || got != value {
			t.Errorf("Fetch of viewer's password, overridden with %s: %d bytes, the override's %t, error %v; want the override's", desc, len(got), got == value, err)
		}
		requireCalls(t, f)
	}
	f := newFake(t, answering(fakeValue), map[string]string{string(GrafanaViewer): "abcd\n"})
	_, err := f.fetcher.Fetch(t.Context(), GrafanaViewer)
	const want = string(GrafanaViewer) + " is set, overriding the grafana service's own, but isn't one line of one or more characters"
	if err == nil || !strings.HasPrefix(err.Error(), want) || strings.Contains(err.Error(), "abcd") {
		t.Errorf("Fetch with an override holding a line break: %v, want an error starting %q, without the value", err, want)
	}
	requireCalls(t, f)
}

// fakeCertificate is a PEM certificate by its form alone, and fakePrivateKey a
// private key, each plain, so neither can be taken for a real one.
const fakeCertificate = "-----BEGIN CERTIFICATE-----\nZmFrZSBmYWtlIGZha2U=\n-----END CERTIFICATE-----\n"

var fakePrivateKey = strings.ReplaceAll(fakeCertificate, "CERTIFICATE", "PRIVATE KEY")

// ClickHouse's CA's certificate is PEM certificates and nothing else, whether
// it comes from ClickHouse's container or from its override, which, as a
// shell's $(...) gives it, has no newline at its end. A private key, alone or
// beside a certificate, other text, and nothing at all are refused, naming
// the variable, never quoting what was found.
func TestTheCAIsCertificatesAndNothingElse(t *testing.T) {
	for desc, value := range map[string]string{
		"one": fakeCertificate, "two": fakeCertificate + fakeCertificate, "no newline at its end": strings.TrimSpace(fakeCertificate),
		"CR LF line ends": strings.ReplaceAll(fakeCertificate, "\n", "\r\n"),
	} {
		fetched := newFake(t, answering(value), nil)
		if got, err := fetched.fetcher.Fetch(t.Context(), ClickHouseCA); err != nil || got != value {
			t.Errorf("Fetch of the CA, %s: %q, error %v; want the file's", desc, got, err)
		}
		requireCalls(t, fetched, psArgs(fakeProject, "clickhouse"), []string{"exec", fakeID, "cat", "/run/secrets/ca.crt"})
		overridden := newFake(t, answering(fakeValue), map[string]string{string(ClickHouseCA): value})
		if got, err := overridden.fetcher.Fetch(t.Context(), ClickHouseCA); err != nil || got != value {
			t.Errorf("Fetch of the CA, overridden with %s: %q, error %v; want the override's", desc, got, err)
		}
		requireCalls(t, overridden)
	}
	for desc, value := range map[string]string{
		"nothing": "", "a private key": fakePrivateKey, "a key, then a certificate": fakePrivateKey + fakeCertificate,
		"a certificate, then a key": fakeCertificate + fakePrivateKey, "text before it": "ZmFrZSBmYWtl\n" + fakeCertificate, "another form": fakeValue,
	} {
		_, fetchErr := newFake(t, answering(value), nil).fetcher.Fetch(t.Context(), ClickHouseCA)
		_, overrideErr := newFake(t, answering(fakeValue), map[string]string{string(ClickHouseCA): value}).fetcher.Fetch(t.Context(), ClickHouseCA)
		for _, err := range []error{fetchErr, overrideErr} {
			requireSafeError(t, err, "PEM certificates and nothing else", string(ClickHouseCA), "clickhouse")
			if strings.Contains(err.Error(), "ZmFrZS") || strings.Contains(err.Error(), "PRIVATE KEY") {
				t.Errorf("Fetch of the CA, %s: the error quotes it", desc)
			}
		}
	}
}

// A Secret this package doesn't name is an error, and docker doesn't run.
func TestFetchRefusesAnUnknownSecret(t *testing.T) {
	f := newFake(t, answering(fakeValue), nil)
	if _, err := f.fetcher.Fetch(t.Context(), Secret("OTHER_PASSWORD")); err == nil || err.Error() != "fetch OTHER_PASSWORD: no such secret" {
		t.Errorf("Fetch of an unknown secret: %v, want it refused", err)
	}
	requireCalls(t, f)
}

// Getenv answers each secret it fetched by its variable, and passes any other
// variable to the getenv it was given; a fetch that fails is its error.
func TestGetenvAnswersTheFetchedSecrets(t *testing.T) {
	f := newFake(t, answering(fakeValue), nil)
	getenv, err := f.fetcher.Getenv(t.Context(), func(name string) string { return "from getenv: " + name }, PostgresWriter)
	if err != nil {
		t.Fatalf("Getenv: %v", err)
	}
	if getenv(string(PostgresWriter)) != fakeValue {
		t.Errorf("getenv(%s) isn't the value fetched", PostgresWriter)
	}
	if got := getenv("PGCONNECT_TIMEOUT"); got != "from getenv: PGCONNECT_TIMEOUT" {
		t.Errorf("getenv(PGCONNECT_TIMEOUT) = %q, want the given getenv's", got)
	}
	failing := newFake(t, map[string]fakeAnswer{"ps": {}}, nil)
	if _, err := failing.fetcher.Getenv(t.Context(), func(string) string { return "" }, ClickHouseIngest); err == nil ||
		!strings.HasPrefix(err.Error(), "fetch CLICKHOUSE_INGEST_PASSWORD: the clickhouse service") {
		t.Errorf("Getenv with no container: %v, want the fetch's error", err)
	}
}

// SecretVariables and SecretFiles run their command in the service's
// container, and return the names it printed, sorted. SecretVariables sets
// each canary first, in the command's environment, to a value that's no
// secret.
func TestSecretNamesAreListedSorted(t *testing.T) {
	f := newFake(t, answering("GF_SECURITY_ADMIN_PASSWORD\nB_TOKEN\n"), nil)
	variables, err := f.fetcher.SecretVariables(t.Context(), "grafana")
	if err != nil || !slices.Equal(variables, []string{"B_TOKEN", "GF_SECURITY_ADMIN_PASSWORD"}) {
		t.Errorf("SecretVariables = %q, %v; want the names sorted", variables, err)
	}
	requireCalls(t, f, psArgs(fakeProject, "grafana"), []string{"exec", fakeID, "awk", secretVariables})

	f = newFake(t, answering("X_TOKEN\n"), nil)
	if _, err := f.fetcher.SecretVariables(t.Context(), "postgres", "X_TOKEN", "Y_API_KEY"); err != nil {
		t.Errorf("SecretVariables with canaries: %v", err)
	}
	requireCalls(t, f, psArgs(fakeProject, "postgres"),
		[]string{"exec", "-e", "X_TOKEN=" + canaryValue, "-e", "Y_API_KEY=" + canaryValue, fakeID, "awk", secretVariables})

	f = newFake(t, answering("writer\n.writer.new\ngrafana\n"), nil)
	files, err := f.fetcher.SecretFiles(t.Context(), "postgres")
	if err != nil || !slices.Equal(files, []string{".writer.new", "grafana", "writer"}) {
		t.Errorf("SecretFiles = %q, %v; want the names sorted", files, err)
	}
	requireCalls(t, f, psArgs(fakeProject, "postgres"), []string{"exec", fakeID, "ls", "-A", "/run/secrets"})

	_, err = newFake(t, map[string]fakeAnswer{"ps": {}}, nil).fetcher.SecretFiles(t.Context(), "clickhouse")
	if err == nil || !strings.Contains(err.Error(), "the clickhouse service of the Compose project telemetry isn't running") {
		t.Errorf("SecretFiles with no container: %v, want it naming the service", err)
	}
}

// A SecretVariables that fails, as docker exec or docker ps does, is an
// error naming the service, and holding nothing docker printed.
func TestSecretVariablesErrorsNameTheService(t *testing.T) {
	for _, tt := range []struct {
		desc    string
		answers map[string]fakeAnswer
		want    string
	}{
		{"exec failing", map[string]fakeAnswer{"ps": {Stdout: fakeID}, "exec": {Stdout: "A_TOKEN\n", Exit: 1}},
			"list the secret variables: docker exec in the grafana service's container: docker exited with status 1"},
		{"ps failing", map[string]fakeAnswer{"ps": {Exit: 1}}, "list the secret variables: find the grafana service's container: docker ps:"},
	} {
		_, err := newFake(t, tt.answers, nil).fetcher.SecretVariables(t.Context(), "grafana", "X_TOKEN")
		requireSafeError(t, err, tt.want, "grafana")
	}
}

// awkScript runs awk with its first argument as the program.
const awkScript = `exec awk "$1"
`

// The awk program SecretVariables runs prints the name of each variable
// whose name says it holds a secret, PGPASSWORD or one ending in _PASSWORD,
// _SECRET_KEY, _TOKEN, _CLIENT_SECRET, _SECRET_ACCESS_KEY or _API_KEY, and
// never a value; a *_FILE or *__FILE variable, one whose whole value is
// Grafana's read of a file in /run/secrets through $__file{}, and any other,
// it leaves out. One that reads a file elsewhere, one in a folder of
// /run/secrets, and one holding more than the read, it prints.
func TestSecretVariablesProgramPrintsOnlyNames(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "awk.sh")
	if err := os.WriteFile(script, []byte(awkScript), 0o600); err != nil {
		t.Fatalf("write %s: %v", script, err)
	}
	env := []string{"PATH=" + os.Getenv("PATH"), "A_PASSWORD=" + fakeValue, "B_PASSWORD_FILE=/run/secrets/b", "GF_C_PASSWORD__FILE=/run/secrets/c",
		"D_SECRET_KEY=" + fakeValue, "E_TOKEN=" + fakeValue, "F_TOKEN_FILE=/f", "PASSWORDS=x",
		"PGPASSWORD=" + fakeValue, "G_CLIENT_SECRET=" + fakeValue, "H_SECRET_ACCESS_KEY=" + fakeValue, "I_API_KEY=" + fakeValue,
		"PGPASSWORD_FILE=/p", "J_CLIENT_SECRET_FILE=/j", "K_SECRET_ACCESS_KEY_FILE=/k", "L_API_KEY_FILE=/l", "PGPASSWORDS=x", "XPGPASSWORD=x",
		"GF_M_PASSWORD=$__file{/run/secrets/m}", "GF_N_SECRET_KEY=$__file{/run/secrets/secret-key}", "O_PASSWORD=$__file{/etc/o}",
		"P_PASSWORD=$__file{/run/secrets/p/q}", "Q_PASSWORD=" + fakeValue + "$__file{/run/secrets/q}"}
	run := shelltest.Run(t, shelltest.Script{Path: script, Args: []string{secretVariables}, Dir: dir, Env: env})
	if strings.Contains(run.Stdout, fakeValue) {
		t.Fatalf("the program printed %d bytes holding a value", len(run.Stdout))
	}
	want := []string{"A_PASSWORD", "D_SECRET_KEY", "E_TOKEN", "G_CLIENT_SECRET", "H_SECRET_ACCESS_KEY", "I_API_KEY", "O_PASSWORD", "PGPASSWORD", "P_PASSWORD", "Q_PASSWORD"}
	if got := sortedFields([]byte(run.Stdout)); run.ExitCode != 0 || !slices.Equal(got, want) {
		t.Errorf("the program printed %q, exit status %d, stderr %q; want the secrets' names, %q", got, run.ExitCode, run.Stderr, want)
	}
}

// DockerEnv copies each variable docker needs that's set, and nothing else;
// with none set it's empty, never nil, which would pass docker everything.
func TestDockerEnvCopiesOnlyWhatDockerNeeds(t *testing.T) {
	vars := map[string]string{"DOCKER_CONFIG": "/c", "HOME": "/h", "USERPROFILE": `C:\u`, "ProgramData": `C:\d`, "ProgramFiles": `C:\f`,
		"DOCKER_HOST": "h", "DOCKER_CONTEXT": "x", "DOCKER_TLS_VERIFY": "1", "DOCKER_CERT_PATH": "/certs", "A_PASSWORD": "x", "PATH": "/bin"}
	got := DockerEnv(func(name string) (string, bool) { value, ok := vars[name]; return value, ok })
	want := []string{"DOCKER_CONFIG=/c", "HOME=/h"}
	if runtime.GOOS == "windows" {
		want = []string{"DOCKER_CONFIG=/c", `USERPROFILE=C:\u`, `ProgramData=C:\d`, `ProgramFiles=C:\f`}
	}
	want = append(want, "DOCKER_HOST=h", "DOCKER_CONTEXT=x", "DOCKER_TLS_VERIFY=1", "DOCKER_CERT_PATH=/certs")
	if !slices.Equal(got, want) {
		t.Errorf("DockerEnv = %q, want %q", got, want)
	}
	if empty := DockerEnv(func(string) (string, bool) { return "", false }); empty == nil || len(empty) != 0 {
		t.Errorf("DockerEnv with nothing set = %#v, want an empty, non-nil list", empty)
	}
}
