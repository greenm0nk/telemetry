//go:build postgresstack || googlestack

package postgres_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/secrets"
)

// The helpers here run docker, and throwaway Compose projects of
// compose.yaml, for the stack tests of both tags, postgresstack's and
// googlestack's.

// containerTimeout bounds one docker command: a throwaway Postgres's initdb
// and init SQL, which the guard stops at its start, one up of the secrets
// service, or one of Grafana, which waits while it migrates its database.
const containerTimeout = 3 * time.Minute

// dockerRun is what a docker command did: its exit status, and what it
// printed, which may hold a secret, so a test prints neither stream unless it
// knows it holds none.
type dockerRun struct {
	exitCode       int
	stdout, stderr string
}

// runDocker runs docker with args, bounded by containerTimeout, with only the
// environment secrets.DockerEnv gives it, so Compose reads no COMPOSE_*
// setting from the test's own, and returns what it did. It returns an error
// only when docker couldn't run, or didn't end with an exit status.
func runDocker(args ...string) (dockerRun, error) {
	return runDockerWithInput("", args...)
}

// runDockerWithInput runs docker with args as runDocker does, with input as
// its stdin.
func runDockerWithInput(input string, args ...string) (dockerRun, error) {
	ctx, cancel := context.WithTimeout(context.Background(), containerTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", args...) //nolint:gosec // G204: docker on PATH, with the test's own arguments.
	cmd.Env = secrets.DockerEnv(os.LookupEnv)
	cmd.Stdin = strings.NewReader(input)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	var run dockerRun
	if err := cmd.Run(); err != nil {
		exitErr, ok := errors.AsType[*exec.ExitError](err)
		if !ok {
			return run, fmt.Errorf("run docker %s: %w", args[0], err)
		}
		run.exitCode = exitErr.ExitCode()
	}
	run.stdout, run.stderr = stdout.String(), stderr.String()
	return run, nil
}

// requireDocker runs docker with args, as runDocker does, and fails the test
// unless it exits 0, naming what failed, as what, and its stderr, which a
// caller passes here only if it holds no secret.
func requireDocker(t *testing.T, what string, args ...string) dockerRun {
	t.Helper()
	return requireDockerWithInput(t, what, "", args...)
}

// requireDockerWithInput runs docker as requireDocker does, with input as its
// stdin.
func requireDockerWithInput(t *testing.T, what, input string, args ...string) dockerRun {
	t.Helper()
	run, err := runDockerWithInput(input, args...)
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
	if run.exitCode != 0 {
		t.Fatalf("%s: docker %s exited with status %d, stderr %q", what, args[0], run.exitCode, run.stderr)
	}
	return run
}

// composeProject is a throwaway Compose project of compose.yaml, run from
// the repository's root as prototypes/README.md runs it, by name, with no
// .env read, so its commands give Compose nothing the test's shell sets.
type composeProject struct {
	name  string
	flags []string
}

// newComposeProject returns the throwaway project named name; nothing of it
// exists until a command makes it.
func newComposeProject(t *testing.T, name string) composeProject {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("find the repository's root: %v", err)
	}
	emptyEnv := filepath.Join(t.TempDir(), "empty.env")
	if err := os.WriteFile(emptyEnv, nil, 0o600); err != nil {
		t.Fatalf("write an empty env file: %v", err)
	}
	return composeProject{name: name, flags: []string{
		"compose", "--project-directory", root, "-f", filepath.Join(root, "prototypes", "compose.yaml"),
		"-p", name, "--env-file", emptyEnv,
	}}
}

// args returns the project's flags, then args.
func (p composeProject) args(args ...string) []string {
	return append(slices.Clone(p.flags), args...)
}

// withFile returns the project with yaml, written to a file of the test's
// own, as a Compose file after compose.yaml, so it changes only what it sets.
func (p composeProject) withFile(t *testing.T, yaml string) composeProject {
	t.Helper()
	file := filepath.Join(t.TempDir(), "compose.override.yaml")
	if err := os.WriteFile(file, []byte(yaml), 0o600); err != nil {
		t.Fatalf("write the throwaway Compose file: %v", err)
	}
	return composeProject{name: p.name, flags: p.args("-f", file)}
}

// upSecrets runs project's secrets service, attached, until it exits,
// failing the test unless it exits 0. Compose's stderr, which requireDocker
// prints then, holds no value: the service's log, which names files and
// counts only, goes to its stdout.
func upSecrets(t *testing.T, project composeProject) {
	t.Helper()
	requireDocker(t, "up the secrets service", project.args("--profile", "postgres", "up", "--pull", "never", "--exit-code-from", "secrets", "secrets")...)
}

// setSetting pipes value into project's secrets service as
// prototypes/README.md does, `run --rm -T --no-deps secrets set <setting>`,
// with --pull never, failing the test unless it exits 0. Neither of its
// streams holds the value: make-secrets.sh names files only.
func setSetting(t *testing.T, project composeProject, setting, value string) {
	t.Helper()
	requireDockerWithInput(t, "set "+setting, value, project.args("run", "--rm", "-T", "--no-deps", "--pull", "never", "secrets", "set", setting)...)
}

// removeProject takes project down, every profile's services, with the
// volumes Compose made for it, and removes its secrets volume, volume, which
// is external, so down keeps it, reporting what fails without stopping, so
// each step runs.
func removeProject(t *testing.T, project composeProject, volume string) {
	t.Helper()
	for _, step := range []struct {
		what string
		args []string
	}{
		{"take the throwaway project down", project.args("--profile", "*", "down", "--volumes")},
		{"remove the throwaway secrets volume", []string{"volume", "rm", volume}},
	} {
		run, err := runDocker(step.args...)
		if err != nil {
			t.Errorf("%s: %v", step.what, err)
			continue
		}
		if run.exitCode != 0 {
			t.Errorf("%s: docker exited with status %d, stderr %q", step.what, run.exitCode, run.stderr)
		}
	}
}

// requireStatus fails the test unless got, a status Grafana answered with
// when what says, is want.
func requireStatus(t *testing.T, what, got, want string) {
	t.Helper()
	if got != want {
		t.Errorf("%s: Grafana answered %q, want %s", what, got, want)
	}
}
