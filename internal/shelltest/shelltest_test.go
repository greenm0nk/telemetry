package shelltest

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// recorder stands in for a test, recording each error and fatal error it's
// given; a fatal one ends its goroutine, as testing's does.
type recorder struct {
	testing.TB
	errors, fatals []string
}

func (r *recorder) Helper() {}

func (r *recorder) Errorf(format string, args ...any) {
	r.errors = append(r.errors, fmt.Sprintf(format, args...))
}

func (r *recorder) Fatalf(format string, args ...any) {
	r.fatals = append(r.fatals, fmt.Sprintf(format, args...))
	runtime.Goexit()
}

// Start stats the script from Go, so go test's cache keys on it, and fails
// the test, naming the script, when there's none: bash alone would start,
// and exit 127 later.
func TestStartFailsOnAMissingScript(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.sh")
	r := &recorder{TB: t}
	done := make(chan struct{})
	go func() {
		defer close(done)
		Start(r, Script{Path: missing})
	}()
	<-done
	if len(r.fatals) != 1 || !strings.Contains(r.fatals[0], "missing.sh") {
		t.Errorf("Start with no script: fatal errors %q, want one naming missing.sh", r.fatals)
	}
}

// killScript sends its own bash SIGKILL, with bash's builtin, so bash ends
// as a crash would end it, with no exit status of the script's.
const killScript = "kill -KILL $$\n"

// Wait fails the test when bash itself ends abnormally, as when it's killed
// or its runtime crashes, since no exit of the script gives that end.
func TestWaitReportsAnAbnormalEnd(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "kill.sh")
	if err := os.WriteFile(script, []byte(killScript), 0o600); err != nil {
		t.Fatalf("write %s: %v", script, err)
	}
	r := &recorder{TB: t}
	Run(r, Script{Path: script, Dir: dir})
	if len(r.errors) != 1 || !strings.Contains(r.errors[0], "bash itself") {
		t.Errorf("a killed bash: errors %q, want one saying bash itself ended abnormally", r.errors)
	}
}

func TestAbnormalEnd(t *testing.T) {
	tests := []struct {
		code int
		want string
		ok   bool
	}{
		{0, "", false},
		{3, "", false},
		{255, "", false},
		{-1, "was killed by a signal", true},
		{0x900, "ended abnormally, with status 0x900", true},
		{0x80000004, "ended abnormally, with status 0x80000004", true},
	}
	for _, tt := range tests {
		if got, ok := abnormalEnd(tt.code); got != tt.want || ok != tt.ok {
			t.Errorf("abnormalEnd(%#x) = %q, %t; want %q, %t", tt.code, got, ok, tt.want, tt.ok)
		}
	}
}

// echoScript prints its arguments, a line each, then its one variable, then
// its input, to stdout, and a line to stderr, and exits with its first
// argument. It uses only bash's builtins, so it needs no PATH.
const echoScript = `printf '%s\n' "$@"
printf 'ECHO=%s\n' "${ECHO-unset}"
while IFS= read -r line; do printf 'in:%s\n' "$line"; done
printf 'to stderr\n' >&2
exit "$1"
`

// Run passes the script its arguments, the environment it's given and no
// other variable, and its input, and returns its output and exit status.
func TestRunGivesTheScriptItsArgumentsEnvironmentAndInput(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "echo.sh")
	if err := os.WriteFile(script, []byte(echoScript), 0o600); err != nil {
		t.Fatalf("write %s: %v", script, err)
	}
	got := Run(t, Script{Path: script, Args: []string{"3", "two words"}, Dir: dir, Env: []string{"ECHO=x"}, Stdin: "a\nb\n"})
	if want := "3\ntwo words\nECHO=x\nin:a\nin:b\n"; got.Stdout != want {
		t.Errorf("stdout %q, want %q", got.Stdout, want)
	}
	if got.Stderr != "to stderr\n" || got.ExitCode != 3 {
		t.Errorf("stderr %q, exit status %d; want %q and 3", got.Stderr, got.ExitCode, "to stderr\n")
	}
	// Set in the test's own environment, so a script handed it would print it.
	t.Setenv("ECHO", "from the test")
	if got := Run(t, Script{Path: script, Args: []string{"0"}}); got.ExitCode != 0 || got.Stdout != "0\nECHO=unset\n" {
		t.Errorf("with no environment: stdout %q, exit status %d; want no variable passed, and 0", got.Stdout, got.ExitCode)
	}
}

// requireFakeFound fails the test unless a script finds a fake uname, a
// command bash's own folders hold, before the real one, and gets none of
// fakesFirst's variables.
func requireFakeFound(t *testing.T) {
	t.Helper()
	dir, fakes := t.TempDir(), t.TempDir()
	script := filepath.Join(dir, "uname.sh")
	if err := os.WriteFile(script, []byte("uname\nprintf '%s\\n' \"${BASH_ENV-unset} ${SHELLTEST_SETUP-unset} ${SHELLTEST_FAKES-unset}\"\n"), 0o600); err != nil {
		t.Fatalf("write %s: %v", script, err)
	}
	if err := os.WriteFile(filepath.Join(fakes, "uname"), []byte("#!/bin/sh\nprintf 'the fake\\n'\n"), 0o700); err != nil { //nolint:gosec // G306: the fake must be executable.
		t.Fatalf("write the fake uname: %v", err)
	}
	got := Run(t, Script{Path: script, Dir: dir, Env: []string{"PATH=" + os.Getenv("PATH")}, Fakes: fakes})
	if want := "the fake\nunset unset unset\n"; got.ExitCode != 0 || got.Stdout != want || got.Stderr != "" {
		t.Errorf("with %s: exit status %d, stdout %q, stderr %q; want 0, %q and nothing", Bash(t), got.ExitCode, got.Stdout, got.Stderr, want)
	}
}

// gitCmd returns the cmd folder of the Git for Windows install whose bash the
// tests run, the one folder of Git's that a plain PowerShell window has on
// PATH.
func gitCmd(t *testing.T) string {
	t.Helper()
	bash := Bash(t)
	for dir := filepath.Dir(bash); dir != filepath.Dir(dir); dir = filepath.Dir(dir) {
		cmd := filepath.Join(dir, "cmd")
		if _, err := os.Stat(filepath.Join(cmd, "git.exe")); err == nil {
			return cmd
		}
	}
	t.Fatalf("no cmd\\git.exe in a folder above %s, want a Git for Windows install", bash)
	return ""
}

// A script finds its test's fakes before the real commands, whichever bash
// runs it: on Windows, from Git Bash, and from a plain PowerShell window too,
// where it's bin\bash.exe, which puts Git's own folders first on PATH. So does
// the script of a test with a $ in its name, which Go keeps in the path of the
// test's temporary folder.
func TestAScriptFindsItsFakesFirst(t *testing.T) {
	requireFakeFound(t)
	t.Run("a $ in the name", requireFakeFound)
	if runtime.GOOS == "windows" {
		t.Setenv("PATH", gitCmd(t))
		requireFakeFound(t)
	}
}

// With no folder of fakes to put first, the script doesn't run at all, since
// it would run the real commands.
func TestAScriptDoesntRunWithoutItsFakes(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "ran.sh")
	if err := os.WriteFile(script, []byte("printf 'ran\\n'\n"), 0o600); err != nil {
		t.Fatalf("write %s: %v", script, err)
	}
	got := Run(t, Script{Path: script, Dir: dir, Env: []string{"PATH=" + os.Getenv("PATH")}, Fakes: filepath.Join(dir, "missing")})
	if got.ExitCode == 0 || got.Stdout != "" {
		t.Errorf("exit status %d, stdout %q; want a failure, and nothing", got.ExitCode, got.Stdout)
	}
}

// waitScript waits, with bash's builtins alone, for the file its first
// argument names, and exits 0 once it's there, or 1 if it never comes.
const waitScript = `for ((i = 0; i < 200000; i++)); do
  if [[ -e $1 ]]; then exit 0; fi
done
exit 1
`

// Start returns while the script runs, so the test can act on it meanwhile,
// and Wait returns what it did: here the script waits for a file the test
// makes after Start returns.
func TestStartReturnsWhileTheScriptRuns(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "wait.sh")
	if err := os.WriteFile(script, []byte(waitScript), 0o600); err != nil {
		t.Fatalf("write %s: %v", script, err)
	}
	flag := filepath.Join(dir, "flag")
	running := Start(t, Script{Path: script, Args: []string{filepath.ToSlash(flag)}, Dir: dir})
	if err := os.WriteFile(flag, nil, 0o600); err != nil {
		t.Fatalf("write %s: %v", flag, err)
	}
	if got := running.Wait(); got.ExitCode != 0 {
		t.Errorf("exit status %d, stderr %q; want 0, the file seen while the script ran", got.ExitCode, got.Stderr)
	}
}

func TestIsWSLBash(t *testing.T) {
	tests := []struct {
		path string
		want bool
	}{
		{`C:\WINDOWS\system32\bash.exe`, true},
		{`C:\Users\someone\AppData\Local\Microsoft\WindowsApps\bash.exe`, true},
		{`C:\Program Files\Git\usr\bin\bash.exe`, false},
		{`C:\Program Files\Git\bin\bash.exe`, false},
	}
	for _, tt := range tests {
		if got := isWSLBash(tt.path); got != tt.want {
			t.Errorf("isWSLBash(%q) = %t, want %t", tt.path, got, tt.want)
		}
	}
}

// install lays out a Git for Windows install under a new directory with the
// files named, and returns the install's root.
func install(t *testing.T, files ...string) string {
	t.Helper()
	root := filepath.Join(t.TempDir(), "Git")
	for _, f := range files {
		path := filepath.Join(root, f)
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatalf("make %s: %v", filepath.Dir(path), err)
		}
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}
	return root
}

// Git Bash is found beside git: bin\bash.exe first, then usr\bin\bash.exe.
func TestGitBashBeside(t *testing.T) {
	git := filepath.Join("cmd", "git.exe")
	both := install(t, git, filepath.Join("bin", "bash.exe"), filepath.Join("usr", "bin", "bash.exe"))
	if got, ok := gitBashBeside(filepath.Join(both, git)); !ok || got != filepath.Join(both, "bin", "bash.exe") {
		t.Errorf("gitBashBeside with both = %q, %t; want bin\\bash.exe", got, ok)
	}
	usrOnly := install(t, git, filepath.Join("usr", "bin", "bash.exe"))
	if got, ok := gitBashBeside(filepath.Join(usrOnly, git)); !ok || got != filepath.Join(usrOnly, "usr", "bin", "bash.exe") {
		t.Errorf("gitBashBeside with usr\\bin only = %q, %t; want usr\\bin\\bash.exe", got, ok)
	}
	none := install(t, git)
	if got, ok := gitBashBeside(filepath.Join(none, git)); ok {
		t.Errorf("gitBashBeside with no bash = %q, want none found", got)
	}
}
