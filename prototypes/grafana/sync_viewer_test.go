// Package grafana tests the shared Grafana's own script, sync-viewer.sh,
// which compose.yaml's grafana service runs as its entrypoint to make the
// viewer account, and to have Grafana read ClickHouse's CA once it's made,
// against a fake Grafana that answers its API as Grafana 13.3.1 does.
package grafana

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/greenm0nk/telemetry/internal/shelltest"
)

const (
	// scriptFile is the script, in this package's folder.
	scriptFile = "sync-viewer.sh"
	// markerName is the file sync-viewer.sh writes in TMPDIR once viewer
	// signs in, which compose.yaml's health check waits for.
	markerName = "grafana-viewer-synced"
	// startedName is the file the fake command writes beside it as it
	// starts, saying whether the marker was there.
	startedName = "started"
	// viewerID is the id the fake gives viewer.
	viewerID = 7
	// minPassword is the fewest characters Grafana 13.3.1 takes in a
	// password, as it creates a user or sets one's password.
	minPassword = 4
	// adminPassword is admin's password in the tests' secrets folders, and
	// madePassword a viewer's as make-secrets.sh makes it: plain, so neither
	// can be taken for a real one.
	adminPassword = "adadadadadadadadadadadadadadadadadadadadadadadad"
	madePassword  = "fefefefefefefefefefefefefefefefefefefefefefefefe" //nolint:gosec // G101: a fake password, to check that none reaches curl's command line.
	// caName is the file of the secrets folder that holds the certificate of
	// ClickHouse's CA, and fakeCA what the tests fill it with.
	caName = "clickhouse-ca.crt"
	fakeCA = "a-fake-certificate"
)

// commandArgs are the arguments sync-viewer.sh is given after the command it
// runs, one holding a space, each of which must reach the command as it is.
var commandArgs = []string{"--first", "two words"}

// fakeGrafana answers the requests sync-viewer.sh sends as Grafana 13.3.1
// does: its health check, admin's look-up of viewer, viewer's creation, a
// reset of its password, viewer's sign-in, and a reload of the datasources,
// each signed with basic auth.
// It keeps one viewer, and logs each request but the health check.
type fakeGrafana struct {
	mu sync.Mutex
	// viewer is viewer's password, and hasViewer whether there's one.
	viewer    string
	hasViewer bool
	// refuseAdmin and refuseViewer are how many of admin's requests, and of
	// viewer's sign-ins, to refuse with a 401 whatever the password, as
	// Grafana does while a user is locked out.
	refuseAdmin, refuseViewer int
	// failReloads is how many reloads of the datasources to fail with a 500,
	// and ca the CA's file, which a reload must find filled.
	failReloads int
	ca          string
	// started is the file the fake command writes as it starts: the API is
	// up, as the health check answers, once it's there, so the command has
	// always started before the sync sends a request. Until then, any other
	// request is answered with a 418, which the log shows.
	started string
	up      bool
	log     []string
}

// ServeHTTP answers r as Grafana would, and logs it as its method, path, who
// signed it and the status.
func (g *fakeGrafana) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if r.URL.Path == "/api/health" {
		if _, err := os.Stat(g.started); err == nil {
			g.up = true
		}
		if !g.up {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		return
	}
	user, _, _ := r.BasicAuth()
	status := http.StatusTeapot
	if g.up {
		status = g.answer(w, r)
	}
	g.log = append(g.log, fmt.Sprintf("%s %s as %s: %d", r.Method, r.URL.Path, user, status))
}

// answer answers r, a request the API is up for, and returns the status it
// answered with, checking basic auth as Grafana does.
func (g *fakeGrafana) answer(w http.ResponseWriter, r *http.Request) int {
	user, password, ok := r.BasicAuth()
	switch {
	case !ok:
		return reply(w, http.StatusUnauthorized, `{"message":"Unauthorized"}`)
	case user == "viewer" && r.Method == http.MethodGet && r.URL.Path == "/api/user":
		return g.signIn(w, password)
	case user != "admin":
		return reply(w, http.StatusForbidden, `{"message":"Permission denied"}`)
	case g.refuseAdmin > 0 || password != adminPassword:
		g.refuseAdmin--
		return reply(w, http.StatusUnauthorized, `{"message":"Invalid username or password"}`)
	case r.Header.Get("Content-Type") != "application/json":
		return reply(w, http.StatusUnsupportedMediaType, `{"message":"bad content type"}`)
	}
	return g.adminAnswer(w, r)
}

// adminAnswer answers r, a request admin signed: viewer's look-up, its
// creation, a reset of its password, or a reload of the datasources.
func (g *fakeGrafana) adminAnswer(w http.ResponseWriter, r *http.Request) int {
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/api/users/lookup" && r.URL.Query().Get("loginOrEmail") == "viewer":
		if !g.hasViewer {
			return reply(w, http.StatusNotFound, `{"message":"user not found"}`)
		}
		// Not in Grafana's order, which puts the id first, so the script
		// mustn't rest on the order.
		return reply(w, http.StatusOK, fmt.Sprintf(`{"uid":"v1","email":"viewer","login":"viewer","orgId":1,"id":%d,"isGrafanaAdmin":false}`, viewerID))
	case r.Method == http.MethodPost && r.URL.Path == "/api/admin/users":
		return g.create(w, r)
	case r.Method == http.MethodPut && r.URL.Path == fmt.Sprintf("/api/admin/users/%d/password", viewerID):
		return g.reset(w, r)
	case r.Method == http.MethodPost && r.URL.Path == "/api/admin/provisioning/datasources/reload":
		return g.reload(w)
	}
	return reply(w, http.StatusNotFound, `{"message":"Not found"}`)
}

// reload answers a reload of the datasources. One sent while the CA's file is
// still empty, which Grafana would take and gain nothing by, it answers with
// a 409, so the log shows it.
func (g *fakeGrafana) reload(w http.ResponseWriter) int {
	if info, err := os.Stat(g.ca); err != nil || info.Size() == 0 {
		return reply(w, http.StatusConflict, `{"message":"the CA is empty"}`)
	}
	if g.failReloads > 0 {
		g.failReloads--
		return reply(w, http.StatusInternalServerError, `{"message":""}`)
	}
	return reply(w, http.StatusOK, `{"message":"Datasources config reloaded"}`)
}

// signIn answers viewer's sign-in with password.
func (g *fakeGrafana) signIn(w http.ResponseWriter, password string) int {
	if g.refuseViewer > 0 || !g.hasViewer || password != g.viewer {
		g.refuseViewer--
		return reply(w, http.StatusUnauthorized, `{"message":"Invalid username or password"}`)
	}
	return reply(w, http.StatusOK, `{"login":"viewer"}`)
}

// create creates viewer from r's JSON body, which must name it and hold
// nothing else but its name and password, as Grafana's API takes it.
func (g *fakeGrafana) create(w http.ResponseWriter, r *http.Request) int {
	var body struct{ Name, Login, Password string }
	switch {
	case !decode(r, &body) || body.Login != "viewer":
		return reply(w, http.StatusBadRequest, `{"message":"bad request data"}`)
	case len([]rune(body.Password)) < minPassword:
		return reply(w, http.StatusBadRequest, `{"message":"New password is too short"}`)
	case g.hasViewer:
		return reply(w, http.StatusPreconditionFailed, `{"message":"User with email '' or username 'viewer' already exists"}`)
	}
	g.viewer, g.hasViewer = body.Password, true
	return reply(w, http.StatusOK, fmt.Sprintf(`{"id":%d,"message":"User created"}`, viewerID))
}

// reset sets viewer's password from r's JSON body, answering a password it
// already has with a 500, as Grafana does.
func (g *fakeGrafana) reset(w http.ResponseWriter, r *http.Request) int {
	var body struct{ Password string }
	switch {
	case !decode(r, &body):
		return reply(w, http.StatusBadRequest, `{"message":"bad request data"}`)
	case len([]rune(body.Password)) < minPassword || body.Password == g.viewer:
		return reply(w, http.StatusInternalServerError, `{"message":"Failed to update user password"}`)
	}
	g.viewer = body.Password
	return reply(w, http.StatusOK, `{"message":"User password updated"}`)
}

// decode decodes r's body, strict JSON, into v, holding no field v lacks,
// and reports whether it could.
func decode(r *http.Request, v any) bool {
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	return d.Decode(v) == nil
}

// reply writes Grafana's answer, status and body, and returns status.
func reply(w http.ResponseWriter, status int, body string) int {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body))
	return status
}

// snapshot returns the log and viewer's password, and whether there's one.
func (g *fakeGrafana) snapshot() (log []string, viewer string, hasViewer bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.log), g.viewer, g.hasViewer
}

// fakeCommand returns a stand-in for the image's entrypoint, the command the
// script runs. It records its arguments, a line each, in argv beside it, does
// action, a shell command, if there's one, then records whether the marker
// was in TMPDIR as it started, in startedName beside it.
func fakeCommand(action string) string {
	return `#!/bin/bash
dir="${0%/*}"
printf '%s\n' "$@" > "$dir/argv"
if [ -e "$TMPDIR/` + markerName + `" ]; then state=present; else state=absent; fi
` + action + `
printf '%s' "$state" > "$dir/` + startedName + `"
`
}

// sleepStoppingAt returns a fake sleep, so a retry doesn't wait: it records
// how long it was asked to sleep, a line each, in slept beside it, and stops
// the sync, its parent, once it has been asked for retries 10 s sleeps, or
// 300 sleeps in all, so a sync that never succeeds, which would otherwise
// try again forever, ends the test with what it did.
func sleepStoppingAt(retries int) string {
	return fmt.Sprintf(`#!/bin/bash
slept="${0%%/*}/slept"
printf '%%s\n' "$*" >> "$slept"
if [ "$(grep -c '^10$' "$slept")" -ge %d ] || [ "$(grep -c '' "$slept")" -ge 300 ]; then kill "$PPID"; fi
`, retries)
}

var (
	// fakeSleep lets the sync try again twice, as much as a test here needs.
	fakeSleep = sleepStoppingAt(3)
	// stoppingSleep stops the sync at its first retry.
	stoppingSleep = sleepStoppingAt(1)
)

// atCALook returns fakeSleep which, as the script sleeps 5 s after its nth
// look at the CA's empty file, does action: fillCA or stopSync.
func atCALook(n int, action string) string {
	return fakeSleep + fmt.Sprintf(`if [ "$*" = 5 ] && [ "$(grep -c '^5$' "$slept")" -eq %d ]; then %s; fi
`, n, action)
}

const (
	// fillCA fills the CA's file, as the certs service does.
	fillCA = `printf '%s' ` + fakeCA + ` > "$TELEMETRY_SECRETS_DIR/` + caName + `"`
	// stopSync stops the script's background part, as the test's end.
	stopSync = `kill "$PPID"`
)

// syncSetup is a run of sync-viewer.sh to make: the fake Grafana it talks
// to, viewer's password in its secrets folder, whether the CA's file there is
// empty as it starts, what the fake command does as it starts, if anything,
// the fake sleep, and any more of its environment, each a name=value.
type syncSetup struct {
	grafana *fakeGrafana
	viewer  string
	emptyCA bool
	command string
	sleep   string
	env     []string
}

// syncRun is what a run of sync-viewer.sh did: its exit status and output,
// its secrets folder, whether it wrote the marker, the command's arguments
// and whether the marker was there as it started, each argument curl got,
// and each sleep.
type syncRun struct {
	shelltest.Result
	secrets       string
	marked        bool
	argv, atStart string
	curlArgs      []string
	slept         []string
}

// runSync runs sync-viewer.sh with bash, as compose.yaml's grafana service
// runs it, on fakeCommand and commandArgs, against s's fake Grafana, with a
// secrets folder holding adminPassword, s's viewer password and fakeCA, or an
// empty file in its place, a fake curl that records its arguments and runs
// the real one, s's sleep, s's more of the environment, and a marker from a
// start before. It returns once the sync, which runs in the background, has
// ended too, since that holds the script's output open.
func runSync(t *testing.T, s syncSetup) syncRun {
	t.Helper()
	fakes, tmp, secrets := t.TempDir(), t.TempDir(), filepath.ToSlash(t.TempDir())
	s.grafana.started, s.grafana.ca = filepath.Join(fakes, startedName), filepath.Join(secrets, caName)
	ca := fakeCA
	if s.emptyCA {
		ca = ""
	}
	writeFile(t, secrets, caName, ca)
	server := httptest.NewServer(s.grafana)
	t.Cleanup(server.Close)
	u, err := url.Parse(server.URL)
	if err != nil {
		t.Fatalf("parse the fake Grafana's URL: %v", err)
	}
	writeFile(t, secrets, "admin", adminPassword)
	writeFile(t, secrets, "viewer", s.viewer)
	writeFile(t, fakes, "command", fakeCommand(s.command))
	writeFile(t, fakes, "sleep", s.sleep)
	writeFile(t, fakes, "curl", recordingCurl(t))
	writeFile(t, tmp, markerName, "")
	result := shelltest.Run(t, shelltest.Script{
		Path: scriptFile,
		Args: append([]string{filepath.ToSlash(filepath.Join(fakes, "command"))}, commandArgs...),
		Dir:  t.TempDir(),
		Env: append([]string{
			"PATH=" + os.Getenv("PATH"),
			"TELEMETRY_SECRETS_DIR=" + secrets,
			"GF_SERVER_HTTP_PORT=" + u.Port(),
			"TMPDIR=" + filepath.ToSlash(tmp),
		}, s.env...),
		Fakes: fakes,
	})
	run := syncRun{Result: result, secrets: secrets}
	_, run.marked = readOptional(t, filepath.Join(tmp, markerName))
	run.argv, _ = readOptional(t, filepath.Join(fakes, "argv"))
	run.atStart, _ = readOptional(t, s.grafana.started)
	run.curlArgs = lines(t, filepath.Join(fakes, "curl-args"))
	run.slept = lines(t, filepath.Join(fakes, "slept"))
	return run
}

// recordingCurl returns a fake curl that records its arguments, a line each,
// in curl-args beside it, then runs the real curl on them, the one on the
// test's PATH, with its stdin.
func recordingCurl(t *testing.T) string {
	t.Helper()
	curl, err := exec.LookPath("curl")
	if err != nil {
		t.Fatalf("no curl on PATH, which sync-viewer.sh runs: %v", err)
	}
	curl = filepath.ToSlash(curl)
	if strings.Contains(curl, "'") {
		t.Fatalf("curl's path %q holds a quote, which the fake can't run it by", curl)
	}
	return "#!/bin/bash\nprintf '%s\\n' \"$@\" >> \"${0%/*}/curl-args\"\nexec '" + curl + "' \"$@\"\n"
}

// writeFile writes contents to name in dir.
func writeFile(t *testing.T, dir, name, contents string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(contents), 0o700); err != nil { //nolint:gosec // G306: the fakes must be executable.
		t.Fatalf("write %s: %v", name, err)
	}
}

// readOptional returns the contents of the file at path, and whether it
// exists.
func readOptional(t *testing.T, path string) (string, bool) {
	t.Helper()
	b, err := os.ReadFile(path) //nolint:gosec // G304: a file in the test's own temporary folder.
	if errors.Is(err, fs.ErrNotExist) {
		return "", false
	}
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(b), true
}

// lines returns the lines of the file at path, none if it doesn't exist.
func lines(t *testing.T, path string) []string {
	t.Helper()
	text, ok := readOptional(t, path)
	if !ok {
		return nil
	}
	return strings.Split(strings.TrimSuffix(text, "\n"), "\n")
}

// logLines returns want, sync-viewer.sh's lines, as it prints them.
func logLines(want ...string) string {
	var out strings.Builder
	for _, line := range want {
		out.WriteString("sync-viewer: " + line + "\n")
	}
	return out.String()
}

// requireStarted fails the test unless run ran the command with its
// arguments as given, after removing the marker from a start before, so a
// restarted container isn't healthy before its own sync, and kept every
// password off curl's command line and out of its output.
func requireStarted(t *testing.T, run syncRun, viewer string) {
	t.Helper()
	requireNoPassword(t, run, viewer)
	if want := strings.Join(commandArgs, "\n") + "\n"; run.argv != want {
		t.Errorf("the command ran with %q, want %q", run.argv, want)
	}
	if run.atStart != "absent" {
		t.Errorf("the marker was %q as the command started, want absent: a restarted container would be healthy before its sync", run.atStart)
	}
}

// requireSynced fails the test unless run started as requireStarted checks,
// exited 0, with nothing on stderr and exactly want, sync-viewer.sh's lines,
// on stdout, and wrote the marker.
func requireSynced(t *testing.T, run syncRun, viewer string, want ...string) {
	t.Helper()
	requireStarted(t, run, viewer)
	if run.ExitCode != 0 || run.Stdout != logLines(want...) || run.Stderr != "" {
		t.Errorf("exit status %d, stdout %q, stderr %q; want 0, %q and nothing", run.ExitCode, run.Stdout, run.Stderr, logLines(want...))
	}
	if !run.marked {
		t.Error("no marker in TMPDIR after the sync, want one, which the health check waits for")
	}
}

// requireNoPassword fails the test if any argument curl got, or the script's
// output, holds admin's password or viewer, the viewer's, naming where by
// its length only, or if the output holds the CA's certificate.
func requireNoPassword(t *testing.T, run syncRun, viewer string) {
	t.Helper()
	if strings.Contains(run.Stdout+run.Stderr, fakeCA) {
		t.Error("the script's output holds the CA's certificate, want statuses and actions alone")
	}
	for _, password := range []string{adminPassword, viewer} {
		if password == "" {
			continue
		}
		for i, arg := range run.curlArgs {
			if strings.Contains(arg, password) {
				t.Errorf("curl's argument %d, of %d bytes, holds a password of %d bytes, want each on its stdin", i, len(arg), len(password))
			}
		}
		if strings.Contains(run.Stdout+run.Stderr, password) {
			t.Errorf("the script's output holds a password of %d bytes", len(password))
		}
	}
}

// requireLog fails the test unless g's log is exactly want.
func requireLog(t *testing.T, g *fakeGrafana, want ...string) {
	t.Helper()
	if log, _, _ := g.snapshot(); !slices.Equal(log, want) {
		t.Errorf("the fake Grafana got\n%s\nwant\n%s", strings.Join(log, "\n"), strings.Join(want, "\n"))
	}
}

// requireViewer fails the test unless g holds viewer with password, naming
// what's wrong by length only.
func requireViewer(t *testing.T, g *fakeGrafana, password string) {
	t.Helper()
	if _, got, ok := g.snapshot(); !ok || got != password {
		t.Errorf("the fake Grafana has viewer %t, with a password of %d bytes, the file's %t; want the file's, of %d bytes", ok, len(got), got == password, len(password))
	}
}

// The requests a sync sends, as the fake Grafana logs them.
const (
	lookUp     = "GET /api/users/lookup as admin: "
	create     = "POST /api/admin/users as admin: "
	resetIt    = "PUT /api/admin/users/7/password as admin: "
	viewerSign = "GET /api/user as viewer: "
	reloadIt   = "POST /api/admin/provisioning/datasources/reload as admin: "
)

// adminRefused is the line sync-viewer.sh logs as Grafana refuses admin's
// password, naming both causes and the way out of the lasting one.
const adminRefused = "admin's password was refused: if this lasts past 5 minutes, Grafana's data is older than the secrets volume, " +
	"and down -v with its profile starts it again (prototypes/README.md)"

// On a Grafana with no viewer, as on a new grafana-data volume, the sync
// waits for the API, looks viewer up, creates it with the viewer file's
// password, which viewer then signs in with, and writes the marker; it tries
// no sign-in that fails, which would count toward Grafana's lockout.
func TestSyncCreatesTheViewer(t *testing.T) {
	g := &fakeGrafana{}
	run := runSync(t, syncSetup{grafana: g, viewer: madePassword, sleep: fakeSleep})
	requireSynced(t, run, madePassword, "look up viewer: 404", "create viewer: 200", "viewer's sign-in: 200", "synced viewer")
	requireLog(t, g, lookUp+"404", create+"200", viewerSign+"200")
	requireViewer(t, g, madePassword)
}

// A viewer that signs in with the viewer file's password is kept, as after a
// restart: the sync sets nothing, so the viewer's sessions survive.
func TestSyncKeepsAViewerWithItsPassword(t *testing.T) {
	g := &fakeGrafana{viewer: madePassword, hasViewer: true}
	run := runSync(t, syncSetup{grafana: g, viewer: madePassword, sleep: fakeSleep})
	requireSynced(t, run, madePassword, "look up viewer: 200", "viewer's sign-in: 200", "synced viewer")
	requireLog(t, g, lookUp+"200", viewerSign+"200")
}

// A viewer whose password isn't the viewer file's, as after set-password.sh,
// gets the file's: after the one sign-in that fails, the sync sets it, and
// viewer then signs in with it.
func TestSyncResetsAChangedPassword(t *testing.T) {
	g := &fakeGrafana{viewer: "an old password", hasViewer: true}
	run := runSync(t, syncSetup{grafana: g, viewer: madePassword, sleep: fakeSleep})
	requireSynced(t, run, madePassword, "look up viewer: 200", "viewer's sign-in: 401", "set viewer's password: 200", "viewer's sign-in: 200", "synced viewer")
	requireLog(t, g, lookUp+"200", viewerSign+"401", resetIt+"200", viewerSign+"200")
	requireViewer(t, g, madePassword)
}

// A sync that fails is tried again after 10 s, until it succeeds, and only
// then writes the marker: while admin is locked out, its look-up is refused;
// while viewer is, its sign-in is refused though its password is the file's,
// and Grafana answers the reset to that same password with a 500, which
// changes nothing.
func TestSyncTriesAgainUntilItSucceeds(t *testing.T) {
	g := &fakeGrafana{viewer: madePassword, hasViewer: true, refuseAdmin: 1, refuseViewer: 1}
	run := runSync(t, syncSetup{grafana: g, viewer: madePassword, sleep: fakeSleep})
	requireSynced(t, run, madePassword,
		"look up viewer: 401", adminRefused, "trying again in 10 s",
		"look up viewer: 200", "viewer's sign-in: 401", "set viewer's password: 500", "trying again in 10 s",
		"look up viewer: 200", "viewer's sign-in: 200", "synced viewer")
	requireLog(t, g, lookUp+"401", lookUp+"200", viewerSign+"401", resetIt+"500", lookUp+"200", viewerSign+"200")
	if retries := slices.DeleteFunc(slices.Clone(run.slept), func(s string) bool { return s != "10" }); len(retries) != 2 {
		t.Errorf("the script slept %q, want 10 s twice, once for each retry", run.slept)
	}
	requireViewer(t, g, madePassword)
}

// While Grafana refuses admin's password, the sync says so, naming both
// causes, which Grafana's 401 doesn't tell apart: admin locked out for 5
// minutes, or, for good, a grafana-data older than the secrets volume, whose
// admin password isn't the admin file's, as in a checkout from before the
// volume. It tries again after each refusal, and writes no marker meanwhile,
// so the container isn't healthy. The fake refuses each of admin's requests,
// as Grafana does for either cause.
func TestSyncNamesARefusedAdminPassword(t *testing.T) {
	g := &fakeGrafana{refuseAdmin: math.MaxInt}
	run := runSync(t, syncSetup{grafana: g, viewer: madePassword, sleep: fakeSleep})
	requireStarted(t, run, madePassword)
	refused := []string{"look up viewer: 401", adminRefused, "trying again in 10 s"}
	want := logLines(slices.Concat(refused, refused, refused)...)
	if run.ExitCode != 0 || run.Stdout != want || run.Stderr != "" {
		t.Errorf("exit status %d, stdout %q, stderr %q; want 0, %q and nothing", run.ExitCode, run.Stdout, run.Stderr, want)
	}
	if run.marked {
		t.Error("a marker in TMPDIR while admin's password is refused, want none: the container would be healthy with no viewer synced")
	}
	requireLog(t, g, lookUp+"401", lookUp+"401", lookUp+"401")
}

// An empty viewer file, which the secrets service never leaves, is named,
// and nothing is sent to Grafana with it: the sync tries again, and writes
// no marker meanwhile, so the container isn't healthy. The command runs as
// ever, so Grafana serves.
func TestSyncWaitsForAViewerPassword(t *testing.T) {
	g := &fakeGrafana{}
	run := runSync(t, syncSetup{grafana: g, viewer: "", sleep: stoppingSleep})
	requireStarted(t, run, "")
	want := logLines(run.secrets+"/viewer is missing or empty", "trying again in 10 s")
	if run.ExitCode != 0 || run.Stdout != want || run.Stderr != "" {
		t.Errorf("exit status %d, stdout %q, stderr %q; want 0, %q and nothing", run.ExitCode, run.Stdout, run.Stderr, want)
	}
	if run.marked {
		t.Error("a marker in TMPDIR with no viewer's password, want none: the container would be healthy with no viewer")
	}
	requireLog(t, g)
}

// caLooks returns how many times run slept the 5 s between its looks at the
// CA's empty file.
func caLooks(run syncRun) int {
	return len(slices.DeleteFunc(slices.Clone(run.slept), func(s string) bool { return s != "5" }))
}

// A CA's file that's empty as Grafana starts, as under a profile with no
// ClickHouse, and filled later, is read by one reload of the datasources, sent
// once the file is filled, not before.
func TestSyncReloadsTheDatasourcesOnceTheCAIsFilled(t *testing.T) {
	g := &fakeGrafana{viewer: madePassword, hasViewer: true}
	run := runSync(t, syncSetup{grafana: g, viewer: madePassword, emptyCA: true, sleep: atCALook(3, fillCA)})
	requireSynced(t, run, madePassword, "look up viewer: 200", "viewer's sign-in: 200", "synced viewer", "reload the datasources: 200")
	requireLog(t, g, lookUp+"200", viewerSign+"200", reloadIt+"200")
	if looks := caLooks(run); looks != 3 {
		t.Errorf("the script waited 5 s %d times for a file filled at the third, want 3", looks)
	}
}

// A reload that Grafana fails is sent again after 10 s, until Grafana answers
// with a 200.
func TestSyncReloadsTheDatasourcesUntilGrafanaDoes(t *testing.T) {
	g := &fakeGrafana{viewer: madePassword, hasViewer: true, failReloads: 2}
	run := runSync(t, syncSetup{grafana: g, viewer: madePassword, emptyCA: true, sleep: atCALook(1, fillCA)})
	requireSynced(t, run, madePassword, "look up viewer: 200", "viewer's sign-in: 200", "synced viewer",
		"reload the datasources: 500", "trying again in 10 s", "reload the datasources: 500", "trying again in 10 s", "reload the datasources: 200")
	requireLog(t, g, lookUp+"200", viewerSign+"200", reloadIt+"500", reloadIt+"500", reloadIt+"200")
}

// While the CA's file stays empty, as it does with no ClickHouse, the marker
// is there all the same, so the container is healthy, and no datasource is
// reloaded.
func TestSyncIsDoneWhileTheCAIsEmpty(t *testing.T) {
	g := &fakeGrafana{viewer: madePassword, hasViewer: true}
	run := runSync(t, syncSetup{grafana: g, viewer: madePassword, emptyCA: true, sleep: atCALook(2, stopSync)})
	requireSynced(t, run, madePassword, "look up viewer: 200", "viewer's sign-in: 200", "synced viewer")
	requireLog(t, g, lookUp+"200", viewerSign+"200")
}

// A CA's file that's filled while Grafana starts, so Grafana may have read it
// empty, though the sync finds it filled, is read by one reload too.
func TestSyncReloadsACAFilledWhileGrafanaStarts(t *testing.T) {
	g := &fakeGrafana{viewer: madePassword, hasViewer: true}
	run := runSync(t, syncSetup{grafana: g, viewer: madePassword, emptyCA: true, command: fillCA, sleep: atCALook(1, stopSync)})
	requireSynced(t, run, madePassword, "look up viewer: 200", "viewer's sign-in: 200", "synced viewer", "reload the datasources: 200")
	requireLog(t, g, lookUp+"200", viewerSign+"200", reloadIt+"200")
}

// A CA's file filled before Grafana starts, as under a profile with
// ClickHouse, is neither waited for nor reloaded.
func TestSyncLeavesACAFilledFromTheStart(t *testing.T) {
	g := &fakeGrafana{viewer: madePassword, hasViewer: true}
	run := runSync(t, syncSetup{grafana: g, viewer: madePassword, sleep: atCALook(1, stopSync)})
	requireSynced(t, run, madePassword, "look up viewer: 200", "viewer's sign-in: 200", "synced viewer")
	requireLog(t, g, lookUp+"200", viewerSign+"200")
	if looks := caLooks(run); looks != 0 {
		t.Errorf("the script waited 5 s %d times for a file that was filled, want none", looks)
	}
}

// A password the person chose reaches Grafana byte for byte, however it's
// spelled, as viewer's creation and its reset set it and as viewer signs in
// with it: quotes, backslashes, a $ and what a shell would expand, spaces,
// one at each end, letters beyond ASCII, and the 4 characters Grafana takes
// at least.
func TestSyncSendsAChosenPasswordAsItIs(t *testing.T) {
	for _, tt := range []struct{ desc, password string }{
		{"quotes", `a"b"c'd`},
		{"backslashes", `back\slash\`},
		{"what a shell expands", "$HOME${X}$(id)`id`"},
		{"spaces", " two words "},
		{"letters past ASCII", "pässwörd-日本"},
		{"4 characters", "abcd"},
	} {
		t.Run(tt.desc+", created", func(t *testing.T) {
			g := &fakeGrafana{}
			run := runSync(t, syncSetup{grafana: g, viewer: tt.password, sleep: fakeSleep})
			requireSynced(t, run, tt.password, "look up viewer: 404", "create viewer: 200", "viewer's sign-in: 200", "synced viewer")
			requireViewer(t, g, tt.password)
		})
		t.Run(tt.desc+", reset", func(t *testing.T) {
			g := &fakeGrafana{viewer: madePassword, hasViewer: true}
			run := runSync(t, syncSetup{grafana: g, viewer: tt.password, sleep: fakeSleep})
			requireSynced(t, run, tt.password, "look up viewer: 200", "viewer's sign-in: 401", "set viewer's password: 200", "viewer's sign-in: 200", "synced viewer")
			requireViewer(t, g, tt.password)
		})
	}
}

// The sync's requests, which carry admin's password and viewer's, go to
// Grafana on localhost alone, never through a proxy, though the environment
// names one in each variable curl takes one from: a fake proxy, which
// answers each request with a 502, gets none, and the sync succeeds.
func TestSyncNeverGoesThroughAProxy(t *testing.T) {
	var proxied atomic.Int64
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		proxied.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	t.Cleanup(proxy.Close)
	var env []string
	for _, name := range []string{"http_proxy", "HTTP_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"} {
		env = append(env, name+"="+proxy.URL)
	}
	g := &fakeGrafana{}
	run := runSync(t, syncSetup{grafana: g, viewer: madePassword, sleep: fakeSleep, env: env})
	if n := proxied.Load(); n != 0 {
		t.Errorf("the proxy got %d requests, want none: the sync's carry passwords", n)
	}
	requireSynced(t, run, madePassword, "look up viewer: 404", "create viewer: 200", "viewer's sign-in: 200", "synced viewer")
	requireLog(t, g, lookUp+"404", create+"200", viewerSign+"200")
}
