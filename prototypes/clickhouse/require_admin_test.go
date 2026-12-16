package clickhouse

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/greenm0nk/telemetry/internal/shelltest"
)

// requireAdminArgs are the arguments require-admin.sh is given after the
// command it runs, one holding a space, each of which must reach the command
// as it is.
var requireAdminArgs = []string{"--first", "two words"}

// requireAdminCopy is the file require-admin.sh copies the admin's password
// it checked to, in the folder TELEMETRY_ADMIN_COPY_DIR names.
const requireAdminCopy = "admin-password"

// goodAdminPassword is an admin's password make-secrets.sh would make.
var goodAdminPassword = strings.Repeat("0123456789abcdef", 3)

// requireAdminRun is what a run of require-admin.sh did: its exit status and
// stderr, whether the command ran, the arguments it got, a line each, and
// what it got in CLICKHOUSE_PASSWORD_FILE and CLICKHOUSE_PASSWORD, "" for
// either unset; and the copy of the admin's password: where it goes, whether
// it's there after the run, and what it holds.
type requireAdminRun struct {
	exitCode     int
	stderr       string
	ran          bool
	argv         string
	passwordFile string
	password     string
	copyPath     string
	copied       bool
	copyValue    string
}

// runRequireAdmin runs require-admin.sh with bash, with secrets as
// ClickHouse's folder of the secrets volume and copyDir as the copy's folder,
// on the fake client, which records what it gets, as the command, then
// requireAdminArgs.
func runRequireAdmin(t *testing.T, secrets, copyDir string) requireAdminRun {
	t.Helper()
	fakeDir := fakeClientDir(t)
	command := filepath.ToSlash(filepath.Join(fakeDir, "clickhouse"))
	result := shelltest.Run(t, shelltest.Script{
		Path: "require-admin.sh",
		Args: append([]string{command}, requireAdminArgs...),
		Dir:  t.TempDir(),
		Env: []string{
			"PATH=" + os.Getenv("PATH"),
			"TELEMETRY_SECRETS_DIR=" + filepath.ToSlash(secrets),
			"TELEMETRY_ADMIN_COPY_DIR=" + filepath.ToSlash(copyDir),
		},
	})
	run := requireAdminRun{exitCode: result.ExitCode, stderr: result.Stderr, copyPath: filepath.Join(copyDir, requireAdminCopy)}
	run.argv, run.ran = readOptional(t, filepath.Join(fakeDir, "argv"))
	run.passwordFile, _ = readOptional(t, filepath.Join(fakeDir, "password-file"))
	run.password, _ = readOptional(t, filepath.Join(fakeDir, "password"))
	run.copyValue, run.copied = readOptional(t, run.copyPath)
	return run
}

// requireAdminLine is the one line require-admin.sh refuses the admin's
// password at file with.
func requireAdminLine(file string) string {
	return "require-admin.sh: ClickHouse's admin password, " + file + ", is missing, empty or not 48 lowercase hex digits: " +
		"start ClickHouse with docker compose --project-directory . -f prototypes/compose.yaml --profile clickhouse up, which runs the secrets service first\n"
}

// require-admin.sh refuses ClickHouse's admin password when its file is
// missing, or holds anything but 48 lowercase hex digits, as each of
// badAdminPasswords does: it exits 1 without running the command, writes no
// copy of the password, and prints exactly the one line that names the file,
// so never the value.
func TestRequireAdminRefusesABadPassword(t *testing.T) {
	secrets := t.TempDir()
	file := filepath.ToSlash(filepath.Join(secrets, "admin"))
	requireCheckRefused(t, "missing", runRequireAdmin(t, secrets, t.TempDir()), file)
	for desc, password := range badAdminPasswords {
		writeSecret(t, secrets, "admin", password)
		requireCheckRefused(t, desc, runRequireAdmin(t, secrets, t.TempDir()), file)
	}
}

// requireCheckRefused fails the test unless run, of require-admin.sh with the
// admin's password at file as desc says, exited 1 without running the
// command, with requireAdminLine alone on stderr, and left no copy. It never
// prints stderr or the copy.
func requireCheckRefused(t *testing.T, desc string, run requireAdminRun, file string) {
	t.Helper()
	if run.exitCode != 1 || run.ran {
		t.Errorf("require-admin.sh with the admin's password %s: exit status %d, command ran: %t; want 1 and not run", desc, run.exitCode, run.ran)
	}
	if want := requireAdminLine(file); run.stderr != want {
		t.Errorf("require-admin.sh with the admin's password %s: stderr of %d bytes, want exactly %q", desc, len(run.stderr), want)
	}
	if run.copied {
		t.Errorf("require-admin.sh with the admin's password %s: left a copy of %d bytes, want none", desc, len(run.copyValue))
	}
}

// With an admin's password make-secrets.sh would make, require-admin.sh runs
// the command with its arguments as given, the one holding a space among
// them, and prints nothing on stderr. The command gets the path of a copy of
// exactly the bytes checked in CLICKHOUSE_PASSWORD_FILE, and nothing in
// CLICKHOUSE_PASSWORD.
func TestRequireAdminRunsTheCommand(t *testing.T) {
	secrets := t.TempDir()
	writeSecret(t, secrets, "admin", goodAdminPassword)
	run := runRequireAdmin(t, secrets, t.TempDir())
	want := strings.Join(requireAdminArgs, "\n") + "\n"
	if run.exitCode != 0 || !run.ran || run.argv != want || run.stderr != "" {
		t.Errorf("exit status %d, command ran: %t, with its arguments as given: %t, stderr of %d bytes; want 0, run with %q, and no stderr",
			run.exitCode, run.ran, run.argv == want, len(run.stderr), requireAdminArgs)
	}
	requireCheckedCopy(t, run, goodAdminPassword)
}

// A copy an earlier start of the container left, holding other bytes and
// readable by others, is replaced: the command gets a copy of the bytes this
// start checked, its owner's alone.
func TestRequireAdminReplacesAnEarlierCopy(t *testing.T) {
	secrets, copyDir := t.TempDir(), t.TempDir()
	writeSecret(t, secrets, "admin", goodAdminPassword)
	earlier := filepath.Join(copyDir, requireAdminCopy)
	if err := os.WriteFile(earlier, []byte(strings.Repeat("f", 48)), 0o600); err != nil {
		t.Fatalf("write the earlier copy: %v", err)
	}
	if err := os.Chmod(earlier, 0o644); err != nil { //nolint:gosec // G302: the earlier copy, readable by others, which the script must replace.
		t.Fatalf("open the earlier copy to others: %v", err)
	}
	run := runRequireAdmin(t, secrets, copyDir)
	if run.exitCode != 0 || !run.ran {
		t.Errorf("exit status %d, command ran: %t; want 0 and run", run.exitCode, run.ran)
	}
	requireCheckedCopy(t, run, goodAdminPassword)
}

// When it can't write the copy, as when the copy's folder is missing,
// require-admin.sh exits 1 without running the command, and prints exactly
// one line, which names the copy, so never the value.
func TestRequireAdminStopsWhenItCantWriteTheCopy(t *testing.T) {
	secrets := t.TempDir()
	writeSecret(t, secrets, "admin", goodAdminPassword)
	run := runRequireAdmin(t, secrets, filepath.Join(t.TempDir(), "missing"))
	if run.exitCode != 1 || run.ran {
		t.Errorf("exit status %d, command ran: %t; want 1 and not run", run.exitCode, run.ran)
	}
	want := "require-admin.sh: couldn't write " + filepath.ToSlash(run.copyPath) + ", the copy of ClickHouse's checked admin password that the image's entrypoint reads\n"
	if run.stderr != want {
		t.Errorf("stderr of %d bytes, want exactly %q", len(run.stderr), want)
	}
}

// requireCheckedCopy fails the test unless run, of require-admin.sh on the
// admin's password checked, handed the command its copy's path in
// CLICKHOUSE_PASSWORD_FILE and nothing in CLICKHOUSE_PASSWORD, which the
// server would inherit, and the copy holds exactly checked, its owner's
// alone where the host reports Unix modes. It reports paths, lengths and
// whether they matched, never a value.
func requireCheckedCopy(t *testing.T, run requireAdminRun, checked string) {
	t.Helper()
	if want := filepath.ToSlash(run.copyPath); run.passwordFile != want {
		t.Errorf("the command got CLICKHOUSE_PASSWORD_FILE %q, want %q, the copy", run.passwordFile, want)
	}
	if run.password != "" {
		t.Errorf("the command got %d bytes in CLICKHOUSE_PASSWORD, want none: the server would inherit them", len(run.password))
	}
	if !run.copied || run.copyValue != checked {
		t.Errorf("the copy: present %t, %d bytes, the bytes checked %t; want exactly the %d bytes checked", run.copied, len(run.copyValue), run.copyValue == checked, len(checked))
		return
	}
	requireOwnerOnly(t, run.copyPath)
}

// requireOwnerOnly fails the test unless the file at path is -rw-------, its
// owner's alone. Windows reports no Unix modes, so there it checks nothing.
func requireOwnerOnly(t *testing.T, path string) {
	t.Helper()
	if runtime.GOOS == "windows" {
		return
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if mode := info.Mode().Perm(); mode != 0o600 {
		t.Errorf("%s is %v, want -rw-------, its owner's alone", path, mode)
	}
}
