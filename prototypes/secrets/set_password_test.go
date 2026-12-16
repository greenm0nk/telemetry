package secrets

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/internal/shelltest"
)

// setPasswordFile is the script that sets the viewer's password, in this
// package's folder.
const setPasswordFile = "set-password.sh"

// The lines set-password.sh ends with.
const (
	savedLine    = "Saved the viewer's password. Sign in to Grafana as viewer.\n"
	restartLine  = "Grafana is running: restart it to use the new password: docker compose --project-directory . -f prototypes/compose.yaml restart grafana\n"
	mismatchLine = "The passwords don't match. Nothing was changed.\n"
	tooShortLine = "Too short: use at least 4 characters. Nothing was changed.\n"
)

// noEngine is what docker prints when no engine is running.
const noEngine = "Cannot connect to the Docker daemon. Is the docker daemon running?"

// The ways a fake docker answers compose ps, set-password.sh's check for a
// running Grafana, each the end of the fake's ps branch: with nothing, as
// for a Grafana that isn't running; with a container's ID, as for one that
// is; and failing, as with no engine running.
const (
	grafanaStopped = "  exit 0\n"
	grafanaRunning = "  printf '%s\\n' 4f1c2b3a5d6e\n  exit 0\n"
	psFailing      = "  printf '%s\\n' '" + noEngine + "' >&2\n  exit 1\n"
)

// dockerAnswering returns a fake docker that answers compose ps, whose
// subcommand follows compose's five global arguments, with ps, one of the
// answers above, after it records ps's arguments, a line each, in
// docker-ps-args in its working folder, the checkout's root. Its ps reads no
// stdin, which at a terminal would wait for what's typed. It records any
// other call's arguments in docker-args there, and its stdin in docker-stdin.
func dockerAnswering(ps string) string {
	return `#!/bin/bash
if [[ $6 == ps ]]; then
  printf '%s\n' "$@" > docker-ps-args
` + ps + `fi
printf '%s\n' "$@" > docker-args
cat > docker-stdin
`
}

// recordingDocker stands in for docker, with this checkout's Grafana not
// running.
var recordingDocker = dockerAnswering(grafanaStopped)

// failingDocker is recordingDocker, but its other calls fail as docker's do
// with no engine running.
var failingDocker = recordingDocker + "printf '%s\\n' '" + noEngine + "' >&2\nexit 1\n"

// wantDockerArgs are the arguments set-password.sh runs docker with, a line
// each: the secrets service's set, on this checkout's Compose project, from
// the repository's root, which names no password.
const wantDockerArgs = "compose\n--project-directory\n.\n-f\nprototypes/compose.yaml\nrun\n--rm\n-T\n--no-deps\nsecrets\nset\ngrafana-viewer\n"

// wantPSArgs are the arguments set-password.sh runs docker's ps with, a line
// each: the IDs of this checkout's running Grafana containers, with no
// profile named.
const wantPSArgs = "compose\n--project-directory\n.\n-f\nprototypes/compose.yaml\nps\n--status\nrunning\n--quiet\ngrafana\n"

// passwordRun is what a run of set-password.sh did: its exit status and
// output, docker's arguments and stdin, whether docker ran, and ps's
// arguments.
type passwordRun struct {
	shelltest.Result
	dockerArgs, dockerStdin, psArgs string
	dockerRan                       bool
}

// setPassword runs set-password.sh with args from root, with stdin as its
// input, no terminal, and docker, a fake, in docker's place, and returns what
// it did.
func setPassword(t *testing.T, root, docker, stdin string, args ...string) passwordRun {
	t.Helper()
	result := shelltest.Run(t, shelltest.Script{
		Path:  setPasswordFile,
		Args:  args,
		Dir:   root,
		Env:   []string{"PATH=" + os.Getenv("PATH")},
		Stdin: stdin,
		Fakes: fakeFolder(t, "docker", docker),
	})
	run := passwordRun{Result: result}
	run.dockerArgs, run.dockerRan = readRecord(t, filepath.Join(root, "docker-args"))
	run.dockerStdin, _ = readRecord(t, filepath.Join(root, "docker-stdin"))
	run.psArgs, _ = readRecord(t, filepath.Join(root, "docker-ps-args"))
	return run
}

// readRecord returns what the file at path, one a fake wrote, holds, and
// whether it's there.
func readRecord(t *testing.T, path string) (string, bool) {
	t.Helper()
	data, err := os.ReadFile(path) //nolint:gosec // G304: a file in the test's own temporary folder.
	if errors.Is(err, fs.ErrNotExist) {
		return "", false
	}
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(data), true
}

// requireRefused fails the test unless run exited 1 with want alone on
// stderr, nothing on stdout, and never ran docker.
func requireRefused(t *testing.T, run passwordRun, want string) {
	t.Helper()
	if run.ExitCode != 1 || run.Stdout != "" || run.Stderr != want {
		t.Errorf("exit status %d, stdout %q, stderr %q; want 1, nothing and %q", run.ExitCode, run.Stdout, run.Stderr, want)
	}
	if run.dockerRan {
		t.Error("docker ran, want nothing changed")
	}
}

// A password typed twice the same reaches the secrets service's set on
// docker's stdin, byte for byte, with nothing added, never on its command
// line, and the script prints the one line that says so. With no terminal it
// reads the two from stdin, a line each, the last with or without its LF,
// and keeps every character of each line: spaces, one at each end, quotes, a
// backslash, a $ and letters beyond ASCII.
func TestSetPasswordSavesAMatchingPassword(t *testing.T) {
	for _, tt := range []struct{ desc, password, end string }{
		{"4 characters", "abcd", "\n"},
		{"a last line with no LF", "secret-pass", ""},
		{"spaces, quotes, \\ and $", ` a "b" 'c' \d $e `, "\n"},
		{"letters past ASCII", "pässwörd-日本", "\n"},
	} {
		run := setPassword(t, checkout(t, "telemetry"), recordingDocker, tt.password+"\n"+tt.password+tt.end, "viewer")
		if run.ExitCode != 0 || run.Stdout != savedLine || run.Stderr != "" {
			t.Errorf("%s: exit status %d, stdout %q, stderr %q; want 0, %q and nothing", tt.desc, run.ExitCode, run.Stdout, run.Stderr, savedLine)
		}
		if run.dockerArgs != wantDockerArgs {
			t.Errorf("%s: docker ran with %q, want %q", tt.desc, run.dockerArgs, wantDockerArgs)
		}
		if run.dockerStdin != tt.password {
			t.Errorf("%s: docker's stdin held %d bytes, the password's %t, want the password's %d", tt.desc, len(run.dockerStdin), run.dockerStdin == tt.password, len(tt.password))
		}
		if strings.Contains(run.Stdout+run.Stderr, tt.password) {
			t.Errorf("%s: the output holds the password", tt.desc)
		}
	}
}

// Two passwords that differ change nothing, however little they differ: a
// space at the end, or a second line left out.
func TestSetPasswordRefusesPasswordsThatDiffer(t *testing.T) {
	for _, stdin := range []string{"first-pass\nother-pass\n", "first-pass\nfirst-pass \n", "first-pass\n"} {
		requireRefused(t, setPassword(t, checkout(t, "telemetry"), recordingDocker, stdin, "viewer"), mismatchLine)
	}
}

// A password of 3 characters or fewer, which Grafana refuses, changes
// nothing, nor does no password at all, typed twice or not at all.
func TestSetPasswordRefusesAShortPassword(t *testing.T) {
	for _, stdin := range []string{"abc\nabc\n", "ab\nab\n", "a\na\n", "\n\n", ""} {
		requireRefused(t, setPassword(t, checkout(t, "telemetry"), recordingDocker, stdin, "viewer"), tooShortLine)
	}
}

// set-password.sh sets the viewer's password alone, so any argument but
// viewer, or none, changes nothing, and the refusal doesn't repeat it, since
// it could be the password typed in the wrong place. Nor does it run from
// any folder but a checkout's root, where its docker command finds
// compose.yaml.
func TestSetPasswordRefusesOtherArguments(t *testing.T) {
	const want = "set-password.sh takes one argument, viewer, the one account whose password it sets\n"
	for _, args := range [][]string{nil, {"admin"}, {"hunter2-typed-here"}, {"viewer", "extra"}, {"Viewer"}} {
		requireRefused(t, setPassword(t, checkout(t, "telemetry"), recordingDocker, "secret-pass\nsecret-pass\n", args...), want)
	}
	requireRefused(t, setPassword(t, t.TempDir(), recordingDocker, "secret-pass\nsecret-pass\n", "viewer"),
		"set-password.sh runs from the repository's root, where prototypes/compose.yaml is: nothing was changed\n")
}

// When docker fails, as with no engine running, the script fails with what
// docker printed, and never says it saved the password.
func TestSetPasswordReportsDockersFailure(t *testing.T) {
	run := setPassword(t, checkout(t, "telemetry"), failingDocker, "secret-pass\nsecret-pass\n", "viewer")
	const want = noEngine + "\n"
	if run.ExitCode != 1 || run.Stdout != "" || run.Stderr != want {
		t.Errorf("exit status %d, stdout %q, stderr %q; want 1, nothing and %q", run.ExitCode, run.Stdout, run.Stderr, want)
	}
}

// Once the password is saved, set-password.sh asks Compose whether this
// checkout's Grafana is running, and only if it is adds the line saying to
// restart it. A ps that fails, as with no engine running, adds nothing and
// shows none of its error, and the script still succeeds: the password is
// saved, and the docs say to restart Grafana anyway.
func TestSetPasswordSaysToRestartARunningGrafana(t *testing.T) {
	for _, tt := range []struct{ desc, ps, want string }{
		{"running", grafanaRunning, savedLine + restartLine},
		{"not running", grafanaStopped, savedLine},
		{"ps failing", psFailing, savedLine},
	} {
		run := setPassword(t, checkout(t, "telemetry"), dockerAnswering(tt.ps), "secret-pass\nsecret-pass\n", "viewer")
		if run.ExitCode != 0 || run.Stdout != tt.want || run.Stderr != "" {
			t.Errorf("Grafana %s: exit status %d, stdout %q, stderr %q; want 0, %q and nothing", tt.desc, run.ExitCode, run.Stdout, run.Stderr, tt.want)
		}
		if run.dockerArgs != wantDockerArgs || run.psArgs != wantPSArgs {
			t.Errorf("Grafana %s: docker ran with %q, then ps with %q; want %q, then %q", tt.desc, run.dockerArgs, run.psArgs, wantDockerArgs, wantPSArgs)
		}
	}
}

// typedPassword is the password TestSetPasswordHidesWhatsTypedAtATerminal
// types.
const typedPassword = "typed-at-a-terminal" //nolint:gosec // G101: a fake password, to check that the terminal never shows it.

// terminalDeadline bounds a run of set-password.sh at a terminal: script is
// killed after it, so a prompt that never comes fails the test rather than
// hanging it.
const terminalDeadline = 30 * time.Second

// utilLinuxScript returns util-linux's script, which runs a command on a
// pseudo-terminal, or skips the test: Git Bash has no script, and macOS's
// BSD one takes other options.
func utilLinuxScript(t *testing.T) string {
	t.Helper()
	path, err := exec.LookPath("script")
	if err == nil {
		version, err := exec.CommandContext(t.Context(), path, "--version").Output() //nolint:gosec // G204: script on PATH, asked its version.
		if err == nil && strings.Contains(string(version), "util-linux") {
			return path
		}
	}
	t.Skip("needs util-linux's script to give set-password.sh a terminal; CI's Linux jobs have it")
	return ""
}

// shellQuoted returns s quoted for sh, which script runs its command with.
func shellQuoted(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// withoutPassword returns s with typedPassword hidden, for a failure message.
func withoutPassword(s string) string {
	return strings.ReplaceAll(s, typedPassword, "<password>")
}

// atTerminal is a run of set-password.sh viewer under util-linux's script,
// which gives it a pseudo-terminal with echo on, as a real one has: script,
// its input and output, all the terminal has shown so far, and how much of
// that waitFor has passed.
type atTerminal struct {
	t     *testing.T
	cmd   *exec.Cmd
	in    io.WriteCloser
	out   io.Reader
	shown []byte
	seen  int
}

// startAtTerminal starts set-password.sh viewer under script, from root, a
// checkout, with recordingDocker first on PATH, and kills script after
// terminalDeadline.
func startAtTerminal(t *testing.T, script, root string) *atTerminal {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), terminalDeadline)
	t.Cleanup(cancel)
	path, err := filepath.Abs(setPasswordFile)
	if err != nil {
		t.Fatalf("find %s: %v", setPasswordFile, err)
	}
	// -E always keeps the terminal's echo on, as a real terminal has it, though
	// script's own input is a pipe.
	command := shellQuoted(shelltest.Bash(t)) + " " + shellQuoted(path) + " viewer"
	cmd := exec.CommandContext(ctx, script, "-q", "-e", "-E", "always", "-c", command, "/dev/null") //nolint:gosec // G204: script on PATH, running the repository's own script.
	cmd.Dir = root
	cmd.Env = []string{"PATH=" + fakeFolder(t, "docker", recordingDocker) + string(os.PathListSeparator) + os.Getenv("PATH")}
	s := &atTerminal{t: t, cmd: cmd}
	if s.in, err = cmd.StdinPipe(); err != nil {
		t.Fatalf("make script's input: %v", err)
	}
	if s.out, err = cmd.StdoutPipe(); err != nil {
		t.Fatalf("make script's output: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start script: %v", err)
	}
	return s
}

// waitFor reads what the terminal shows until it shows prompt, past the last
// prompt waitFor found, failing the test with all it showed if script ends
// first.
func (s *atTerminal) waitFor(prompt string) {
	s.t.Helper()
	chunk := make([]byte, 512)
	for {
		if i := bytes.Index(s.shown[s.seen:], []byte(prompt)); i >= 0 {
			s.seen += i + len(prompt)
			return
		}
		n, err := s.out.Read(chunk)
		s.shown = append(s.shown, chunk[:n]...)
		if err != nil {
			s.t.Fatalf("script ended, or was killed after %v, before the terminal showed %q: %v; it showed %q", terminalDeadline, prompt, err, withoutPassword(string(s.shown)))
		}
	}
}

// typeLine types line, then Enter, at once. bash's read -s turns the
// terminal's echo off before it shows its prompt, so a line typed once the
// prompt shows is never echoed, however soon: no wait, and no race.
func (s *atTerminal) typeLine(line string) {
	s.t.Helper()
	if _, err := io.WriteString(s.in, line+"\n"); err != nil {
		s.t.Fatalf("type into the terminal: %v", err)
	}
}

// end reads what the terminal shows until script ends, and returns all it
// showed and script's exit status, set-password.sh's.
func (s *atTerminal) end() (string, int) {
	s.t.Helper()
	rest, err := io.ReadAll(s.out)
	s.shown = append(s.shown, rest...)
	if err != nil {
		s.t.Fatalf("read the terminal: %v; it showed %q", err, withoutPassword(string(s.shown)))
	}
	err = s.cmd.Wait()
	if _, exited := errors.AsType[*exec.ExitError](err); err != nil && !exited {
		s.t.Fatalf("run script: %v", err)
	}
	return string(s.shown), s.cmd.ProcessState.ExitCode()
}

// At a real terminal, which echoes what's typed, set-password.sh shows its
// prompts and its Saved line, and never the password typed at either prompt,
// which still reaches docker's stdin: the test types it as a person would,
// once each prompt shows.
func TestSetPasswordHidesWhatsTypedAtATerminal(t *testing.T) {
	script := utilLinuxScript(t)
	root := checkout(t, "telemetry")
	session := startAtTerminal(t, script, root)
	session.waitFor("Enter password: ")
	session.typeLine(typedPassword)
	session.waitFor("Re-enter password: ")
	session.typeLine(typedPassword)
	shown, status := session.end()
	if status != 0 {
		t.Errorf("exit status %d, want 0; the terminal showed %q", status, withoutPassword(shown))
	}
	for _, want := range []string{"Enter password: ", "Re-enter password: ", strings.TrimSuffix(savedLine, "\n")} {
		if !strings.Contains(shown, want) {
			t.Errorf("the terminal showed %q, want it to show %q", withoutPassword(shown), want)
		}
	}
	if n := strings.Count(shown, typedPassword); n > 0 {
		t.Errorf("the terminal showed the password %d times, want never", n)
	}
	if stdin, _ := readRecord(t, filepath.Join(root, "docker-stdin")); stdin != typedPassword {
		t.Errorf("docker's stdin held %d bytes, the password's %t, want the password's %d", len(stdin), stdin == typedPassword, len(typedPassword))
	}
}
