// Package shelltest finds the bash that tests run the repository's shell
// scripts with, and runs them. On Windows that's Git Bash, which Git for
// Windows installs: WSL's bash, which PowerShell and cmd often find first, runs
// scripts in another file system.
package shelltest

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// Script is a run of one of the repository's shell scripts: its path, its
// arguments, the folder it runs in, its whole environment, its input, and, if
// the test fakes any command, the folder of those fakes, which the script
// finds before every other command. Callers build Env by hand, never from the
// test's own environment, which holds secrets no script has a use for.
type Script struct {
	Path  string
	Args  []string
	Dir   string
	Env   []string
	Stdin string
	Fakes string
}

// Result is what a run of a script did.
type Result struct {
	ExitCode       int
	Stdout, Stderr string
}

// Run runs s with Bash and returns what it did, failing the test if it can't
// run or ends other than with an exit status.
func Run(t testing.TB, s Script) Result {
	t.Helper()
	return Start(t, s).Wait()
}

// Running is a run of a script that Start started and Wait ends.
type Running struct {
	t              testing.TB
	path           string
	cmd            *exec.Cmd
	stdout, stderr bytes.Buffer
}

// Start starts s with Bash, so a test can run scripts at the same time, and
// returns it running, failing the test if it can't start.
func Start(t testing.TB, s Script) *Running {
	t.Helper()
	path, err := filepath.Abs(s.Path)
	if err != nil {
		t.Fatalf("find %s: %v", s.Path, err)
	}
	// Only bash reads the script, where go test's cache can't see it, so a
	// stat from Go makes the cache key on it: otherwise a script-only edit
	// would rerun nothing. Scripts it runs in turn aren't covered.
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("run %s: %v", s.Path, err)
	}
	r := &Running{t: t, path: s.Path}
	r.cmd = exec.CommandContext(t.Context(), Bash(t), append([]string{filepath.ToSlash(path)}, s.Args...)...) //nolint:gosec // G204: bash is the test's shell, running the repository's own script.
	r.cmd.Dir = s.Dir
	// Never nil, which would hand the script the test's whole environment.
	r.cmd.Env = append([]string{}, s.Env...)
	if s.Fakes != "" {
		r.cmd.Env = append(r.cmd.Env, fakesFirst(t, s.Fakes)...)
	}
	r.cmd.Stdin = strings.NewReader(s.Stdin)
	r.cmd.Stdout, r.cmd.Stderr = &r.stdout, &r.stderr
	if err := r.cmd.Start(); err != nil {
		t.Fatalf("run %s: %v", s.Path, err)
	}
	return r
}

// fakesSetup puts the folder SHELLTEST_FAKES names first on PATH, and leaves
// none of fakesFirst's variables to the script. It ends bash if it can't,
// since the script would then run the real commands.
const fakesSetup = `fakes=$(cd "$SHELLTEST_FAKES" && pwd) || exit 1
PATH=$fakes:$PATH
unset fakes BASH_ENV SHELLTEST_SETUP SHELLTEST_FAKES
`

// fakesFirst returns the variables that have bash run fakesSetup before the
// script. A PATH that starts with fakes isn't enough: Git for Windows'
// bin\bash.exe puts its own folders before whatever PATH it's given. BASH_ENV
// names the file through a variable, since bash expands a $ in its value, as a
// test's name can put in the path, and runs the script without a word if it
// then finds no file.
func fakesFirst(t testing.TB, fakes string) []string {
	t.Helper()
	setup := filepath.Join(t.TempDir(), "fakes-first.sh")
	if err := os.WriteFile(setup, []byte(fakesSetup), 0o600); err != nil {
		t.Fatalf("write %s: %v", setup, err)
	}
	return []string{"BASH_ENV=$SHELLTEST_SETUP", "SHELLTEST_SETUP=" + filepath.ToSlash(setup), "SHELLTEST_FAKES=" + filepath.ToSlash(fakes)}
}

// Wait waits for the script to end and returns what it did, failing the test
// if it ends other than with an exit status, or if bash itself ended
// abnormally, which no exit of the script gives. Like any call that can fail
// the test, it belongs on the test's own goroutine.
func (r *Running) Wait() Result {
	r.t.Helper()
	var result Result
	if err := r.cmd.Wait(); err != nil {
		exitErr, ok := errors.AsType[*exec.ExitError](err)
		if !ok {
			r.t.Fatalf("run %s: %v", r.path, err)
		}
		result.ExitCode = exitErr.ExitCode()
	}
	if how, ok := abnormalEnd(result.ExitCode); ok {
		r.t.Errorf("run %s: bash itself %s, which no exit of the script gives", r.path, how)
	}
	result.Stdout, result.Stderr = r.stdout.String(), r.stderr.String()
	return result
}

// abnormalEnd says how bash ended, given the exit code os/exec reports, when
// that isn't an exit's 0 to 255: -1 is a death by a signal on Unix, and on
// Windows Git Bash reports a signal as its number times 256, and a crash of
// its runtime as the Windows status, such as 0x80000004.
func abnormalEnd(code int) (string, bool) {
	switch {
	case code < 0:
		return "was killed by a signal", true
	case code > 255:
		return fmt.Sprintf("ended abnormally, with status %#x", code), true
	}
	return "", false
}

// Bash returns the path of the bash to run shell scripts with, failing the
// test if there's none: the scripts are the repository's, so a test that
// can't run them mustn't pass. It's bash on PATH unless that's WSL's, or, on
// Windows, Git Bash, found beside git.
func Bash(t testing.TB) string {
	t.Helper()
	path, err := exec.LookPath("bash")
	if err == nil && (runtime.GOOS != "windows" || !isWSLBash(path)) {
		return path
	}
	if runtime.GOOS == "windows" {
		if git, err := exec.LookPath("git"); err == nil {
			if bash, ok := gitBashBeside(git); ok {
				return bash
			}
		}
	}
	t.Fatalf("no bash to run the repository's shell scripts with (bash on PATH: %q); on Windows, install Git for Windows", path)
	return ""
}

// isWSLBash reports whether path, a Windows path, is WSL's bash: in System32,
// or the WindowsApps alias.
func isWSLBash(path string) bool {
	lower := strings.ToLower(path)
	return strings.Contains(lower, `\windows\system32\`) || strings.Contains(lower, `\windowsapps\`)
}

// gitBashBeside returns Git Bash in the Git for Windows install whose git is
// at git, such as ...\Git\cmd\git.exe: ...\Git\bin\bash.exe, or else
// ...\Git\usr\bin\bash.exe.
func gitBashBeside(git string) (string, bool) {
	root := filepath.Dir(filepath.Dir(git))
	for _, candidate := range []string{filepath.Join(root, "bin", "bash.exe"), filepath.Join(root, "usr", "bin", "bash.exe")} {
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			return candidate, true
		}
	}
	return "", false
}
