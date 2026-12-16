//go:build citest

package citest

import (
	"cmp"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// defaultActImage runs the job unless ACT_IMAGE names another image. It's
// pinned by digest, and act runs with --pull=false, so it must already be
// pulled.
const defaultActImage = "node@sha256:b7087bc4d973034b30854b378ba107f9fab622b47514cb7e2592e41b8bab8d49"

const (
	// actTimeout bounds one act run, so a stalled download or container fails
	// the test instead of hanging it.
	actTimeout = 5 * time.Minute
	// dockerTimeout bounds the docker commands that check Docker before act.
	dockerTimeout = 30 * time.Second
	// waitDelay bounds the wait for act's output after it exits or is killed,
	// in case a child process still holds the pipe.
	waitDelay = 10 * time.Second
)

// How act's output names the secrets job's steps: "Main" marks a step's main
// phase, and a step that never ran isn't named at all.
const (
	installStep = "Main Install gitleaks"
	scanStep    = "Main gitleaks over the full git history"
)

// TestSecretsJobChecksGitleaksHash runs ci.yml's secrets job with act: with
// gitleaks' pinned SHA-256 it must pass, and with a wrong one it must stop at
// the install step, before gitleaks runs.
func TestSecretsJobChecksGitleaksHash(t *testing.T) {
	act := actBinary(t)
	image := cmp.Or(os.Getenv("ACT_IMAGE"), defaultActImage)
	requireDocker(t, image)
	workflow := readWorkflow(t, workflowFile)

	t.Run("pinned hash", func(t *testing.T) {
		out, err := runSecretsJob(t, act, image, workflow)
		if err != nil {
			t.Fatalf("act: %v, want the secrets job to succeed", err)
		}
		requireOutput(t, out, ".tar.gz: OK", "Success - "+installStep, "Success - "+scanStep, "Job succeeded")
	})

	t.Run("wrong hash", func(t *testing.T) {
		out, err := runSecretsJob(t, act, image, withGitleaksHash(t, workflow, strings.Repeat("0", 64)))
		if _, ok := errors.AsType[*exec.ExitError](err); !ok {
			t.Fatalf("act: %v, want it to exit with the secrets job's failure", err)
		}
		requireOutput(t, out, ".tar.gz: FAILED", "computed checksum did NOT match", "Failure - "+installStep, "Job failed")
		if strings.Contains(out, scanStep) {
			t.Errorf("act output names %q, want gitleaks never to run after a failed install", scanStep)
		}
	})
}

// actBinary returns the act binary ACT names, or else act on PATH. The citest
// tag is the request to run this test, so a missing act fails it rather than
// skipping: a skip would print the same "ok" as a pass.
func actBinary(t *testing.T) string {
	t.Helper()
	path, err := exec.LookPath(cmp.Or(os.Getenv("ACT"), "act"))
	if err != nil {
		t.Fatalf("no act binary: set ACT to one, or put act on PATH: %v", err)
	}
	return path
}

// requireDocker fails the test unless Docker is reachable and image is already
// pulled, since act runs with --pull=false.
func requireDocker(t *testing.T, image string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), dockerTimeout)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "docker", "version", "--format", "{{.Server.Version}}").CombinedOutput(); err != nil {
		t.Fatalf("Docker isn't reachable: %v\n%s", err, out)
	}
	inspect := exec.CommandContext(ctx, "docker", "image", "inspect", "--format", "{{.Id}}", image) //nolint:gosec // G204: image is the runner image ACT_IMAGE or the test pins.
	if out, err := inspect.CombinedOutput(); err != nil {
		t.Fatalf("image %s isn't pulled, and act runs with --pull=false: %v\n%s", image, err, out)
	}
}

// runSecretsJob runs the secrets job of workflow with act, in a scratch git
// repository, and returns act's output and its error.
func runSecretsJob(t *testing.T, act, image, workflow string) (string, error) {
	t.Helper()
	repo := scratchRepo(t, workflow)
	ctx, cancel := context.WithTimeout(t.Context(), actTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, act, "push", //nolint:gosec // G204: act and image are what the person running the test chose.
		"-j", "secrets",
		"-W", ".github/workflows/ci.yml",
		// Setting -P also stops act asking which default image to use.
		"-P", "ubuntu-latest="+image,
		// act must never download an image; the pinned one is already pulled.
		"--pull=false",
		// A failed job's container would otherwise be left running.
		"--rm",
		// The job runs a downloaded binary: keep the host's Docker socket out
		// of its container.
		"--container-daemon-socket=-",
		// The job caches nothing, and the cache server would listen on the
		// host's network address.
		"--no-cache-server",
	)
	cmd.Dir = repo
	// act otherwise asks api.nektosact.com for notices about its version.
	cmd.Env = append(os.Environ(), "ACT_DISABLE_VERSION_CHECK=1")
	cmd.WaitDelay = waitDelay
	out, err := cmd.CombinedOutput()
	t.Logf("act output:\n%s", out)
	if ctx.Err() != nil {
		t.Fatalf("act didn't finish within %v: %v", actTimeout, ctx.Err())
	}
	return string(out), err
}

// scratchRepo returns a new git repository with workflow committed as
// .github/workflows/ci.yml: gitleaks scans the history, not the files.
func scratchRepo(t *testing.T, workflow string) string {
	t.Helper()
	repo := t.TempDir()
	dir := filepath.Join(repo, ".github", "workflows")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatalf("create workflows directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "ci.yml"), []byte(workflow), 0o600); err != nil {
		t.Fatalf("write workflow: %v", err)
	}
	git(t, repo, "init", "--initial-branch=main")
	git(t, repo, "config", "user.name", "citest")
	git(t, repo, "config", "user.email", "citest@example.invalid")
	// A signing setup in the user's global config would otherwise prompt or fail.
	git(t, repo, "config", "commit.gpgsign", "false")
	git(t, repo, "add", ".")
	git(t, repo, "commit", "--message", "Add the CI workflow")
	return repo
}

// git runs git with args in repo, failing the test if it fails.
func git(t *testing.T, repo string, args ...string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "git", append([]string{"-C", repo}, args...)...) //nolint:gosec // G204: the args are this file's own git commands.
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
}

// withGitleaksHash returns workflow with the Install gitleaks step's SHA256
// replaced by hash.
func withGitleaksHash(t *testing.T, workflow, hash string) string {
	t.Helper()
	lines := strings.Split(workflow, "\n")
	i := lineAfter(t, lines, stepHeader(t, lines, "Install gitleaks"), "SHA256:")
	key, _, _ := strings.Cut(lines[i], "SHA256:")
	lines[i] = key + "SHA256: " + hash
	return strings.Join(lines, "\n")
}

// requireOutput fails the test unless act's output contains every one of want.
func requireOutput(t *testing.T, out string, want ...string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(out, w) {
			t.Errorf("act output doesn't contain %q", w)
		}
	}
}
