package main

import (
	"bufio"
	"bytes"
	"context"
	"debug/buildinfo"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// waitTimeout bounds each wait on the command, its build excluded.
const waitTimeout = 30 * time.Second

// deadlineMargin is the most a wait on the command leaves, of the time to
// the test's deadline, for its cleanup to stop the command after the wait
// gives up. It leaves at most half that time, so the wait gets the rest.
const deadlineMargin = 5 * time.Second

// ingestPackage is the package that runs the ingest service.
const ingestPackage = "github.com/greenm0nk/telemetry/prototypes/ingest"

// commandsPattern names every package under prototypes/cmd, for go list.
const commandsPattern = "github.com/greenm0nk/telemetry/prototypes/cmd/..."

// platformRootsSetting is the godebug setting that keeps the platform's
// certificate store on Windows and macOS with SSL_CERT_FILE or SSL_CERT_DIR
// set.
const platformRootsSetting = "x509sslcertoverrideplatform=0"

// platformRootsDirective is the line that gives a command platformRootsSetting.
const platformRootsDirective = "//go:debug " + platformRootsSetting

// On Windows and macOS the built command keeps trusting the platform's
// certificate store with SSL_CERT_FILE set, as its //go:debug line asks, so
// an endpoint whose certificate only that file names isn't trusted. On other
// systems SSL_CERT_FILE replaces the system's CA files, so the certificate
// it names is trusted, and the export goes through. The command runs as a
// process of its own, since a process loads its roots once, with
// SSL_CERT_FILE as its whole environment.
func TestTheBuiltCommandKeepsThePlatformsRootsWithSSLCertFile(t *testing.T) {
	exports := make(chan struct{}, 8)
	srv := httptest.NewUnstartedServer(signalExports(exports))
	// The refused handshakes are expected; they'd only clutter the output.
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	cert := writeFile(t, "endpoint.pem", string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})))
	config := writeOpsConfig(t, tokenConfig(t, srv.URL+"/v1/metrics"))

	lines := startCommand(t, buildCommand(t), []string{"SSL_CERT_FILE=" + cert},
		"-port", "0", "-data", t.TempDir(), "-ops-config", config)

	switch runtime.GOOS {
	case "windows", "darwin":
		awaitUntrusted(t, lines, exports)
	default:
		bound := waitLimit(t)
		select {
		case <-exports:
		case <-time.After(bound.limit):
			t.Fatalf("no export came within %v", bound)
		}
	}
}

// The built command's DefaultGODEBUG holds x509sslcertoverrideplatform=0, from
// its //go:debug line, which the test reads from the binary itself, so the
// line is tested on every system, not only those whose platform store it
// keeps.
func TestTheBuiltCommandCarriesThePlatformRootsSetting(t *testing.T) {
	settings := defaultGODEBUGSettings(t, buildCommand(t))
	if !slices.Contains(settings, platformRootsSetting) {
		t.Errorf("the command's DefaultGODEBUG settings %q, want %s among them", settings, platformRootsSetting)
	}
}

// Every command under prototypes/cmd that runs the ingest service, importing
// it directly or through another package, is built with the platform roots
// setting its //go:debug line gives, so its ops metrics keep the platform's
// certificate store as this one's do; prototypes/README.md asks it of a new
// command. go list reads the commands as the go command builds them, its
// overlays included, but with the files of the system the test runs on: an
// import only in another system's files is checked when the test runs there.
func TestEveryIngestCommandKeepsThePlatformRoots(t *testing.T) {
	checked := 0
	for _, pkg := range listCommands(t) {
		if pkg.Name != "main" || !slices.Contains(pkg.Deps, ingestPackage) {
			continue
		}
		checked++
		if !slices.Contains(strings.Split(pkg.DefaultGODEBUG, ","), platformRootsSetting) {
			t.Errorf("the command %s runs the ingest service with DefaultGODEBUG %q, want %s among its settings, from the line %s",
				pkg.ImportPath, pkg.DefaultGODEBUG, platformRootsSetting, platformRootsDirective)
		}
	}
	if checked == 0 {
		t.Error("no command runs the ingest package, want at least cmd/ingest")
	}
}

// listedPackage is what the test reads of go list's account of a package.
type listedPackage struct {
	ImportPath, Name string
	// Deps holds every package it imports, directly or not.
	Deps []string
	// DefaultGODEBUG holds the godebug settings a main package is built with.
	DefaultGODEBUG string
}

// listCommands returns go list's account of every package under
// prototypes/cmd.
func listCommands(t *testing.T) []listedPackage {
	t.Helper()
	list := exec.CommandContext(t.Context(), goTool(t), "list", "-json=ImportPath,Name,Deps,DefaultGODEBUG", commandsPattern) //nolint:gosec // G204: the go command on PATH, listing this module's commands.
	var stderr strings.Builder
	list.Stderr = &stderr
	out, err := list.Output()
	if err != nil {
		t.Fatalf("list the commands: %v\n%s", err, stderr.String())
	}
	var pkgs []listedPackage
	// go list writes one JSON object per package, one after another.
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var pkg listedPackage
		err := dec.Decode(&pkg)
		if errors.Is(err, io.EOF) {
			return pkgs
		}
		if err != nil {
			t.Fatalf("read go list's account of the commands: %v", err)
		}
		pkgs = append(pkgs, pkg)
	}
}

// waitBound is how long a wait on the command may take.
type waitBound struct {
	limit time.Duration
	// byDeadline is whether the test's deadline, not waitTimeout, set limit.
	byDeadline bool
}

// String gives the limit, saying when the test's deadline set it, so a wait
// that gives up names the -timeout as the cause.
func (b waitBound) String() string {
	if b.byDeadline {
		return fmt.Sprintf("%v, cut short by the test's -timeout", b.limit)
	}
	return b.limit.String()
}

// waitLimit returns how long a wait on the command, starting now, may take, as
// waitBoundAt decides from the test's deadline, so a -timeout fails the test
// through t.Fatalf, and its cleanup stops the command. It fails the test when
// the deadline leaves no time to wait.
func waitLimit(t *testing.T) waitBound {
	t.Helper()
	deadline, ok := t.Deadline()
	bound, err := waitBoundAt(time.Now(), deadline, ok)
	if err != nil {
		t.Fatal(err)
	}
	return bound
}

// waitBoundAt returns how long a wait on the command starting at now may take:
// waitTimeout, or, with a deadline that comes sooner, the time left to it less
// deadlineMargin, but never less than half the time left, so a short -timeout
// still gives the wait a share as well as the cleanup. It returns an error
// when the deadline leaves no time to wait.
func waitBoundAt(now, deadline time.Time, hasDeadline bool) (waitBound, error) {
	if !hasDeadline {
		return waitBound{limit: waitTimeout}, nil
	}
	left := deadline.Sub(now)
	limit := max(left-deadlineMargin, left/2)
	switch {
	case limit >= waitTimeout:
		return waitBound{limit: waitTimeout}, nil
	case limit <= 0:
		return waitBound{}, errors.New("the test's -timeout leaves no time to wait on the command; raise -timeout")
	}
	return waitBound{limit: limit, byDeadline: true}, nil
}

// The SDK still parses the OTLP headers variables, and logs a malformed pair,
// credential and all, through its own logger, which writes to stderr unless
// the service gives it another. The built command's stderr, holding both its
// own logs and whatever the SDK's logger writes, holds neither pair, up to
// the line saying export is on, which comes once the exporter is built. One
// variable has a pair with no "=", the other an invalid % escape.
func TestTheBuiltCommandKeepsMalformedOTLPHeadersOffStderr(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	config := writeOpsConfig(t, map[string]string{"endpoint": srv.URL + "/v1/metrics"})
	env := []string{
		"OTEL_EXPORTER_OTLP_HEADERS=Authorization: Basic ZmFrZQ",
		"OTEL_EXPORTER_OTLP_METRICS_HEADERS=Authorization=Basic%2Gfake",
	}

	lines := startCommand(t, buildCommand(t), env, "-port", "0", "-data", t.TempDir(), "-ops-config", config)
	stderr := strings.Join(awaitLine(t, lines, `msg="ops metrics export on, over OTLP/HTTP"`), "\n")
	for _, s := range []string{"ZmFrZQ", "%2G"} {
		if strings.Contains(stderr, s) {
			t.Errorf("stderr holds %q:\n%s", s, stderr)
		}
	}
	if !strings.Contains(stderr, `sdk_message="parse headers"`) {
		t.Errorf("stderr:\n%s\nwant the SDK's message logged as fixed text", stderr)
	}
}

// netdnsDebugValue is a netdns setting with a debug level, 1, at which the
// resolver prints its choices.
const netdnsDebugValue = "go+1"

// A production build whose own godebug settings turn on debug output, here
// netdns's from a //go:debug line, refuses to start with the export on, as it
// does for the GODEBUG variable: its DefaultGODEBUG counts too. It refuses
// with GODEBUG unset, and with GODEBUG holding only a setting that turns on
// nothing, which adds to the binary's DefaultGODEBUG rather than replacing
// it. It names the switch but not its value, and sends nothing. The binary
// is the build that ships, so it must carry the platform roots setting too.
func TestTheProductionBuildRefusesDebugOutputItsBuildTurnsOn(t *testing.T) {
	bin := buildWithNetdnsDebug(t, "-tags", "production")
	settings := defaultGODEBUGSettings(t, bin)
	if !slices.Contains(settings, platformRootsSetting) {
		t.Errorf("the production command's DefaultGODEBUG settings %q, want %s among them", settings, platformRootsSetting)
	}
	if want := "netdns=" + netdnsDebugValue; !slices.Contains(settings, want) {
		t.Fatalf("the command's DefaultGODEBUG settings %q, want %s among them", settings, want)
	}
	for _, r := range []struct {
		desc string
		env  []string
	}{
		{"GODEBUG unset", emptyEnv()},
		// HTTP/2's client is on by default, so this turns on nothing.
		{"GODEBUG holding an unrelated setting", []string{"GODEBUG=http2client=1"}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			requireRefusedNamingNetdns(t, bin, r.env)
		})
	}
}

// requireRefusedNamingNetdns runs bin, a production build whose
// DefaultGODEBUG gives netdns a debug level, with the export on and env as
// its whole environment, and fails the test unless it refuses to start,
// naming netdns but not its value, and sends nothing.
func requireRefusedNamingNetdns(t *testing.T, bin string, env []string) {
	t.Helper()
	exports := make(chan struct{}, 1)
	srv := httptest.NewServer(signalExports(exports))
	t.Cleanup(srv.Close)
	config := writeOpsConfig(t, map[string]string{"endpoint": srv.URL + "/v1/metrics"})

	stderr, code := runUntilExit(t, bin, env, "-port", "0", "-data", t.TempDir(), "-ops-config", config)
	if code == 0 {
		t.Errorf("the command exited with 0, want it refused; it logged:\n%s", stderr)
	}
	if want := "GODEBUG turns on debug output (netdns)"; !strings.Contains(stderr, want) || strings.Contains(stderr, netdnsDebugValue) {
		t.Errorf("stderr:\n%s\nwant %q, without the value", stderr, want)
	}
	if n := len(exports); n != 0 {
		t.Errorf("the endpoint took %d exports, want none", n)
	}
}

// A build without the production tag, with the same //go:debug line, starts
// with the export on, warning of netdns's debug output by name. The endpoint
// is a loopback address, not a name, so the resolver never runs, and prints
// nothing. The empty -tags overrides any tags the developer's GOFLAGS sets,
// which the build would otherwise take up, production among them.
func TestThePlainBuildWarnsOfDebugOutputItsBuildTurnsOn(t *testing.T) {
	bin := buildWithNetdnsDebug(t, "-tags=")
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	config := writeOpsConfig(t, map[string]string{"endpoint": srv.URL + "/v1/metrics"})

	lines := startCommand(t, bin, emptyEnv(), "-port", "0", "-data", t.TempDir(), "-ops-config", config)
	seen := awaitLine(t, lines, `msg="ingest listening on the loopback interface"`)
	warning := func(line string) bool {
		return strings.Contains(line, `level=WARN msg="GODEBUG turns on debug output`) && strings.HasSuffix(line, " switches=netdns")
	}
	if !slices.ContainsFunc(seen, warning) {
		t.Errorf("the command logged:\n%s\nwant the debug output warning with switches=netdns before it listened", strings.Join(seen, "\n"))
	}
}

// The built command's -probe exits with 0 while the service accepts
// connections, logging nothing, and with 1 at a port nothing listens on.
func TestTheBuiltCommandsProbeExitsAsThePortAnswers(t *testing.T) {
	bin := buildCommand(t)
	lines := startCommand(t, bin, emptyEnv(), "-port", "0", "-data", t.TempDir())
	_, port := awaitListening(t, lines, `msg="ingest listening on the loopback interface"`)

	requireProbePasses(t, bin, "-port", port)
	if stderr, code := runUntilExit(t, bin, emptyEnv(), "-probe", "-port", "1"); code != 1 || !strings.Contains(stderr, "probe: dial ") {
		t.Errorf("the probe of a port nothing listens on exited with %d, want 1 for its dial; it logged:\n%s", code, stderr)
	}
}

// With -listen 0.0.0.0 the built command accepts a connection on an address
// of this machine that isn't loopback, none over IPv6, and warns, naming the
// address it was given. A probe finds it with the same -listen, or with none,
// as a container's health check runs it.
func TestTheBuiltCommandListensBeyondLoopbackWhenAsked(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("a Windows or macOS firewall can ask about each new program that listens beyond loopback, and each run builds one; CI's Linux job runs this")
	}
	host := nonLoopbackAddress(t)
	bin := buildCommand(t)
	lines := startCommand(t, bin, emptyEnv(), "-listen", "0.0.0.0", "-port", "0", "-data", t.TempDir())
	line, port := awaitListening(t, lines, `level=WARN msg="ingest listening beyond the loopback interface`)
	if !strings.Contains(line, " address=0.0.0.0 ") {
		t.Errorf("the command logged %q, want the address it listens on named", line)
	}

	if err := dial(t, host, port); err != nil {
		t.Errorf("connect to the service at %s: %v", host, err)
	}
	if err := dial(t, "::1", port); err == nil {
		t.Error("the service took a connection over IPv6, want only the IPv4 addresses 0.0.0.0 means")
	}
	requireProbePasses(t, bin, "-port", port)
	requireProbePasses(t, bin, "-listen", "0.0.0.0", "-port", port)
}

// awaitListening returns the first line the command logs that holds want, its
// line saying it listens, and the port on it.
func awaitListening(t *testing.T, lines <-chan string, want string) (line, port string) {
	t.Helper()
	seen := awaitLine(t, lines, want)
	line = seen[len(seen)-1]
	match := regexp.MustCompile(` port=([0-9]+) `).FindStringSubmatch(line)
	if match == nil {
		t.Fatalf("the command logged %q, want its port", line)
	}
	return line, match[1]
}

// requireProbePasses fails the test unless bin's -probe with args exits with
// 0, logging nothing.
func requireProbePasses(t *testing.T, bin string, args ...string) {
	t.Helper()
	stderr, code := runUntilExit(t, bin, emptyEnv(), append(args, "-probe")...)
	if code != 0 || stderr != "" {
		t.Errorf("the probe with %q exited with %d, want 0 and nothing logged; it logged:\n%s", args, code, stderr)
	}
}

// nonLoopbackAddress returns an IPv4 address of this machine that isn't
// loopback, skipping the test when it has none.
func nonLoopbackAddress(t *testing.T) string {
	t.Helper()
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatalf("list this machine's addresses: %v", err)
	}
	for _, addr := range addrs {
		ipNet, ok := addr.(*net.IPNet)
		if ok && ipNet.IP.To4() != nil && !ipNet.IP.IsLoopback() {
			return ipNet.IP.String()
		}
	}
	t.Skip("this machine has no IPv4 address but loopback's")
	return ""
}

// dial connects to port of host and hangs up, or returns why it couldn't.
func dial(t *testing.T, host, port string) error {
	t.Helper()
	conn, err := net.DialTimeout("tcp", net.JoinHostPort(host, port), waitLimit(t).limit)
	if err != nil {
		return err
	}
	return conn.Close()
}

// awaitUntrusted fails the test unless the command logs, within waitLimit,
// that the endpoint's certificate isn't trusted, before exports gets one.
func awaitUntrusted(t *testing.T, lines <-chan string, exports <-chan struct{}) {
	t.Helper()
	const want = `reason="the endpoint's certificate isn't trusted"`
	bound := waitLimit(t)
	deadline := time.After(bound.limit)
	var seen []string
	for {
		select {
		case line := <-lines:
			if strings.Contains(line, want) {
				return
			}
			seen = append(seen, line)
		case <-exports:
			t.Fatalf("the endpoint took an export, so SSL_CERT_FILE replaced the platform's store; the command logged:\n%s", strings.Join(seen, "\n"))
		case <-deadline:
			t.Fatalf("no line holding %q within %v; the command logged:\n%s", want, bound, strings.Join(seen, "\n"))
		}
	}
}

// writeFile writes content to a file called name in a directory of its own,
// and returns its path.
func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
	return path
}

// tokenConfig returns an ops config that exports to endpoint every 100 ms with
// a fake token.
func tokenConfig(t *testing.T, endpoint string) map[string]string {
	return map[string]string{
		"endpoint":    endpoint,
		"instance_id": "000000",
		"token_file":  writeFile(t, "metrics-write.token", "test-only-not-a-token"),
		"interval":    "100ms",
	}
}

// writeOpsConfig writes cfg as an ops config file, and returns its path.
func writeOpsConfig(t *testing.T, cfg map[string]string) string {
	t.Helper()
	b, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("encode the ops config: %v", err)
	}
	return writeFile(t, "ops-metrics.json", string(b))
}

// goTool returns the path of the go command on PATH.
func goTool(t *testing.T) string {
	t.Helper()
	path, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("find the go command: %v", err)
	}
	return path
}

// buildCommand builds this command, as go build does with the test's own
// settings and flags, and returns the binary's path.
func buildCommand(t *testing.T, flags ...string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "ingest")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	args := slices.Concat([]string{"build", "-o", bin}, flags, []string{"."})
	build := exec.CommandContext(t.Context(), goTool(t), args...) //nolint:gosec // G204: the go command on PATH, building this package.
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build the command: %v\n%s", err, out)
	}
	return bin
}

// buildWithNetdnsDebug builds this command with flags, and with a file of
// this package, there only in the build, through an overlay, whose //go:debug
// line sets netdns to netdnsDebugValue, and returns the binary's path. The
// setting reaches the binary's DefaultGODEBUG, not the GODEBUG variable.
func buildWithNetdnsDebug(t *testing.T, flags ...string) string {
	t.Helper()
	// In this package's directory, where the test runs.
	virtual, err := filepath.Abs("netdns_debug_overlay.go")
	if err != nil {
		t.Fatalf("name the overlay's file: %v", err)
	}
	source := writeFile(t, "netdns_debug.go", "//go:debug netdns="+netdnsDebugValue+"\n\npackage main\n")
	overlay, err := json.Marshal(struct{ Replace map[string]string }{map[string]string{virtual: source}})
	if err != nil {
		t.Fatalf("encode the overlay: %v", err)
	}
	return buildCommand(t, slices.Concat(flags, []string{"-overlay", writeFile(t, "overlay.json", string(overlay))})...)
}

// defaultGODEBUGSettings returns the settings in the DefaultGODEBUG of bin's
// build info, or none.
func defaultGODEBUGSettings(t *testing.T, bin string) []string {
	t.Helper()
	info, err := buildinfo.ReadFile(bin)
	if err != nil {
		t.Fatalf("read the command's build info: %v", err)
	}
	for _, s := range info.Settings {
		if s.Key == "DefaultGODEBUG" {
			return strings.Split(s.Value, ",")
		}
	}
	return nil
}

// signalExports returns a handler that signals on exports, without waiting,
// for each request it takes.
func signalExports(exports chan<- struct{}) http.Handler {
	return http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		select {
		case exports <- struct{}{}:
		default:
		}
	})
}

// emptyEnv returns an environment holding none of the test's variables,
// GODEBUG among them: os/exec adds only SYSTEMROOT, on Windows. A nil one
// would be the test's own.
func emptyEnv() []string {
	return []string{}
}

// runUntilExit runs bin with args and env as its whole environment, and
// returns what it logged and its exit code, failing the test unless it exits
// by itself within waitLimit.
func runUntilExit(t *testing.T, bin string, env []string, args ...string) (stderr string, code int) {
	t.Helper()
	bound := waitLimit(t)
	ctx, cancel := context.WithTimeout(t.Context(), bound.limit)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, args...) //nolint:gosec // G204: bin is the command this test built.
	cmd.Env = env
	var logs strings.Builder
	cmd.Stderr = &logs
	err := cmd.Run()
	if ctx.Err() != nil {
		t.Fatalf("the command didn't exit within %v; it logged:\n%s", bound, logs.String())
	}
	if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
		return logs.String(), exitErr.ExitCode()
	}
	if err != nil {
		t.Fatalf("run the command: %v", err)
	}
	return logs.String(), 0
}

// startCommand starts bin with args and env as its whole environment, and
// returns the lines it logs. The test's cleanup stops it.
func startCommand(t *testing.T, bin string, env []string, args ...string) <-chan string {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	cmd := exec.CommandContext(ctx, bin, args...) //nolint:gosec // G204: bin is the command this test built.
	cmd.Env = env
	stderr, err := cmd.StderrPipe()
	if err != nil {
		cancel()
		t.Fatalf("pipe the command's logs: %v", err)
	}
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatalf("start the command: %v", err)
	}
	lines := make(chan string, 64)
	// done is closed once the logs reach their end, as the command exits,
	// with scanErr set by then.
	done := make(chan struct{})
	var scanErr error
	go func() {
		defer close(done)
		scanner := bufio.NewScanner(stderr)
		for scanner.Scan() {
			select {
			case lines <- scanner.Text():
			case <-ctx.Done():
			}
		}
		scanErr = scanner.Err()
	}()
	t.Cleanup(func() {
		cancel()
		<-done
		if scanErr != nil {
			t.Errorf("read the command's logs: %v", scanErr)
		}
		// Its error says only that it was killed, which the cancel did.
		_ = cmd.Wait()
	})
	return lines
}

// awaitLine returns the lines the command logs up to and including the first
// that holds want, failing the test unless one comes within waitLimit.
func awaitLine(t *testing.T, lines <-chan string, want string) []string {
	t.Helper()
	bound := waitLimit(t)
	deadline := time.After(bound.limit)
	var seen []string
	for {
		select {
		case line := <-lines:
			seen = append(seen, line)
			if strings.Contains(line, want) {
				return seen
			}
		case <-deadline:
			t.Fatalf("no line holding %q within %v; the command logged:\n%s", want, bound, strings.Join(seen, "\n"))
		}
	}
}

// A wait on the command takes waitTimeout, 30 s, at most, and less when the
// test's deadline comes sooner: the time left less deadlineMargin, 5 s, but
// at least half the time left, never zero or less. With no time left there's
// no wait, but an error.
func TestWaitBoundAtSharesTheTimeLeftWithTheCleanup(t *testing.T) {
	now := time.Date(2026, time.November, 15, 0, 0, 0, 0, time.UTC)
	for _, r := range []struct {
		desc        string
		left        time.Duration
		hasDeadline bool
		// want is the bound, or the zero bound for an error.
		want waitBound
	}{
		{"no deadline", 0, false, waitBound{limit: 30 * time.Second}},
		{"an hour left", time.Hour, true, waitBound{limit: 30 * time.Second}},
		{"35 s left, the most the deadline can cut", 35 * time.Second, true, waitBound{limit: 30 * time.Second}},
		{"34 s left", 34 * time.Second, true, waitBound{limit: 29 * time.Second, byDeadline: true}},
		{"12 s left", 12 * time.Second, true, waitBound{limit: 7 * time.Second, byDeadline: true}},
		{"10 s left, where the margin is half", 10 * time.Second, true, waitBound{limit: 5 * time.Second, byDeadline: true}},
		// Under twice the margin, the wait gets half: the -timeout 8s that
		// failed with a negative wait before.
		{"8 s left", 8 * time.Second, true, waitBound{limit: 4 * time.Second, byDeadline: true}},
		{"1 s left", time.Second, true, waitBound{limit: 500 * time.Millisecond, byDeadline: true}},
		{"2 ns left", 2 * time.Nanosecond, true, waitBound{limit: time.Nanosecond, byDeadline: true}},
		{"1 ns left, whose half is 0", time.Nanosecond, true, waitBound{}},
		{"none left", 0, true, waitBound{}},
		{"the deadline passed", -time.Second, true, waitBound{}},
	} {
		got, err := waitBoundAt(now, now.Add(r.left), r.hasDeadline)
		wantErr := r.want == waitBound{}
		if got != r.want || (err != nil) != wantErr {
			t.Errorf("waitBoundAt(%s) = %+v, %v; want %+v, error: %t", r.desc, got, err, r.want, wantErr)
		}
	}
}

// A bound the deadline set says so, so a wait that gives up names the
// -timeout as its cause; waitTimeout is given as it is.
func TestWaitBoundSaysWhenTheDeadlineSetIt(t *testing.T) {
	for _, r := range []struct {
		bound waitBound
		want  string
	}{
		{waitBound{limit: 30 * time.Second}, "30s"},
		{waitBound{limit: 4 * time.Second, byDeadline: true}, "4s, cut short by the test's -timeout"},
	} {
		if got := fmt.Sprint(r.bound); got != r.want {
			t.Errorf("%+v printed %q, want %q", r.bound, got, r.want)
		}
	}
}
