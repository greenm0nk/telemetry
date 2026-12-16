package secretstest

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/secrets"
)

// dockerTimeout bounds one of RunDocker's commands.
const dockerTimeout = 90 * time.Second

// RunDocker runs docker with args, with the environment secrets.DockerEnv
// gives it, and returns its stdout and stderr together. It fails the test,
// naming args[0] and the exit status, never the output, if docker fails,
// since a caller's output may hold a secret. A test's cleanup may call it too.
func RunDocker(t testing.TB, args ...string) []byte {
	t.Helper()
	// The test's context is done by the time its cleanup runs.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), dockerTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", args...) //nolint:gosec // G204: docker on PATH, with the test's own arguments.
	cmd.Env = secrets.DockerEnv(os.LookupEnv)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("docker %s: %v", args[0], err)
	}
	return out
}

// ComposeArgs returns docker's arguments to run Compose with args on the
// project f reads, this checkout's own, from the repository's root as
// prototypes/README.md runs it, with no .env read, for a test in one of the
// folders of prototypes/.
func ComposeArgs(t testing.TB, f *secrets.Fetcher, args ...string) []string {
	t.Helper()
	project, err := f.Project()
	if err != nil {
		t.Fatalf("%v", err)
	}
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("find the repository's root: %v", err)
	}
	emptyEnv := filepath.Join(t.TempDir(), "empty.env")
	if err := os.WriteFile(emptyEnv, nil, 0o600); err != nil {
		t.Fatalf("write an empty env file: %v", err)
	}
	return slices.Concat([]string{
		"compose", "--project-directory", root, "-f", filepath.Join(root, "prototypes", "compose.yaml"),
		"-p", project, "--env-file", emptyEnv,
	}, args)
}

// CAMount returns docker compose run's arguments to bind ca, a CA's
// certificate, over a client's own copy of ClickHouse's CA's, where
// compose.yaml's grafana, collector and kafka-setup read it.
func CAMount(t testing.TB, ca string) []string {
	t.Helper()
	return mountCA(writeCA(t, ca))
}

// writeCA writes ca to a new file of the test's own, and returns its path.
func writeCA(t testing.TB, ca string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(file, []byte(ca), 0o644); err != nil { //nolint:gosec // G306: a certificate, no secret, which the container's own user reads.
		t.Fatalf("write the CA's certificate: %v", err)
	}
	return file
}

// mountCA returns CAMount's arguments for file.
func mountCA(file string) []string {
	return []string{"--volume", file + ":/run/secrets/clickhouse-ca.crt:ro"}
}

// Container is a throwaway container a test started.
type Container struct {
	Name string
	// Port is the port of 127.0.0.1 that the container's is published on.
	Port string
	// CAFile is the test's file that StartClient bound as the CA's certificate.
	// The container sees what's written into it, but not a file renamed over it.
	CAFile string
}

// throwaway returns a new name for a throwaway container of service, and the
// flags docker run and docker compose run both take to start it so named, in
// the background, pulling nothing, with port published on a random port of
// 127.0.0.1. It removes the container, and its anonymous volumes, as the test
// ends, so a caller makes the files it binds first, which then outlive it.
func throwaway(t testing.TB, service string, port int) (name string, flags []string) {
	t.Helper()
	name = fmt.Sprintf("%s-ca-test-%d", service, time.Now().UnixNano())
	t.Cleanup(func() { RunDocker(t, "rm", "--force", "--volumes", name) })
	return name, []string{"--detach", "--pull", "never", "--name", name, "--publish", "127.0.0.1::" + strconv.Itoa(port)}
}

// publishedPort returns the port of 127.0.0.1 that the container name's port
// is published on.
func publishedPort(t testing.TB, name string, port int) string {
	t.Helper()
	address := strings.TrimSpace(string(RunDocker(t, "port", name, strconv.Itoa(port))))
	_, published, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatalf("the throwaway container %s's port %d is published at %q: %v", name, port, address, err)
	}
	return published
}

// StartContainer starts a throwaway container with docker run, apart from any
// Compose project, its network and its volumes, with args, docker run's own,
// the image last. Its name starts with service, and port, which it listens on,
// is published on a random port of 127.0.0.1. It's removed, with its anonymous
// volumes, as the test ends.
func StartContainer(t testing.TB, service string, port int, args ...string) Container {
	t.Helper()
	name, flags := throwaway(t, service, port)
	RunDocker(t, slices.Concat([]string{"run"}, flags, args)...)
	return Container{Name: name, Port: publishedPort(t, name, port)}
}

// Client is a throwaway container to start of one of compose.yaml's clients of
// ClickHouse.
type Client struct {
	Service string
	// CA is the certificate of the CA it trusts, in place of ClickHouse's, or
	// "" for an empty file.
	CA string
	// Port is the port it listens on in the container.
	Port int
	// Env holds the settings it adds to compose.yaml's, each NAME=value.
	Env []string
}

// StartClient starts c in the project f reads, as compose.yaml runs its
// service but for what c sets, with its port published on a random port of
// 127.0.0.1. The container is removed as the test ends.
func StartClient(t testing.TB, f *secrets.Fetcher, c Client) Container {
	t.Helper()
	file := writeCA(t, c.CA)
	name, flags := throwaway(t, c.Service, c.Port)
	run := slices.Concat([]string{"--profile", "*", "run", "--no-deps"}, flags, mountCA(file))
	for _, setting := range c.Env {
		run = append(run, "--env", setting)
	}
	RunDocker(t, ComposeArgs(t, f, append(run, c.Service)...)...)
	return Container{Name: name, Port: publishedPort(t, name, c.Port), CAFile: file}
}
