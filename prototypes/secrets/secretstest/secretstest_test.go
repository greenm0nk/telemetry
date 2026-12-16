package secretstest

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/greenm0nk/telemetry/prototypes/secrets"
)

// fakeModeFile, in a DOCKER_CONFIG folder, makes the test binary a fake
// docker, as the secrets package's tests make theirs: its contents say what
// the fake's exec of awk prints, echo for the name of each variable docker
// exec -e set, as a program reading the environment docker exec gives
// prints a canary's, anything else for nothing.
const fakeModeFile = "fake-docker-mode"

func TestMain(m *testing.M) {
	if dir, ok := os.LookupEnv("DOCKER_CONFIG"); ok {
		if mode, err := os.ReadFile(filepath.Join(dir, fakeModeFile)); err == nil { //nolint:gosec // G304: the fake's own folder, which its test made.
			os.Exit(fakeDocker(string(mode), os.Args[1:]))
		}
	}
	os.Exit(m.Run())
}

// fakeDocker answers args as docker would for one running container whose
// environment holds no secret: ps prints its ID, and exec prints, by mode,
// the name of each variable its -e flags set, or nothing.
func fakeDocker(mode string, args []string) int {
	switch {
	case len(args) > 0 && args[0] == "ps":
		fmt.Println(strings.Repeat("c0", 32))
		return 0
	case len(args) > 0 && args[0] == "exec":
		if mode == "echo" {
			printSetNames(args)
		}
		return 0
	}
	return 125
}

// printSetNames prints the name of each variable that a -e flag among args,
// docker exec's, sets.
func printSetNames(args []string) {
	for i, arg := range args[:len(args)-1] {
		if arg == "-e" {
			name, _, _ := strings.Cut(args[i+1], "=")
			fmt.Println(name)
		}
	}
}

// fakeFetcher returns a Fetcher that runs the fake docker in mode, from a
// checkout of its own.
func fakeFetcher(t *testing.T, mode string) *secrets.Fetcher {
	t.Helper()
	docker, err := os.Executable()
	if err != nil {
		t.Fatalf("find the test binary, the fake docker: %v", err)
	}
	config, checkout := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(config, fakeModeFile), []byte(mode), 0o600); err != nil {
		t.Fatalf("write the fake's mode: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(checkout, "prototypes"), 0o700); err != nil {
		t.Fatalf("make a checkout: %v", err)
	}
	if err := os.WriteFile(filepath.Join(checkout, "prototypes", "compose.yaml"), nil, 0o600); err != nil {
		t.Fatalf("write the checkout's compose.yaml: %v", err)
	}
	lookup := func(name string) (string, bool) {
		if name == "DOCKER_CONFIG" {
			return config, true
		}
		return "", false
	}
	return secrets.NewFetcher(docker, checkout, lookup, slog.New(slog.DiscardHandler))
}

// errorsTB is a testing.TB that keeps the errors a helper reports, so a test
// can check what the helper would report.
type errorsTB struct {
	testing.TB
	errors []string
}

func (e *errorsTB) Helper() {}

func (e *errorsTB) Errorf(format string, args ...any) {
	e.errors = append(e.errors, fmt.Sprintf(format, args...))
}

// The variable check passes a container whose environment holds no secret
// when its canary comes back, and fails, naming the canary, when it doesn't:
// a check that can't see the canary can't see a secret either.
func TestTheVariableCheckNeedsItsCanary(t *testing.T) {
	passed := &errorsTB{TB: t}
	requireNoSecretVariables(passed, fakeFetcher(t, "echo"), "postgres")
	if len(passed.errors) != 0 {
		t.Errorf("with the canary back, the check reported %q, want nothing", passed.errors)
	}
	failed := &errorsTB{TB: t}
	requireNoSecretVariables(failed, fakeFetcher(t, "silent"), "postgres")
	if len(failed.errors) != 1 || !strings.Contains(failed.errors[0], canary+" set by docker exec -e, holds [], without it") {
		t.Errorf("with the canary gone, the check reported %q, want that the canary didn't come back", failed.errors)
	}
}

// Redact replaces every copy of each secret, the longest first, so a secret
// that holds another is replaced whole, and passes over an empty one.
func TestRedactReplacesEachSecretWhole(t *testing.T) {
	const password = "pw-0000000000"
	got := Redact("dial host:9000 as ingest with "+password+" (retry "+password+")", []string{"", "host", password, "host:9000"})
	if want := "dial " + Redacted + " as ingest with " + Redacted + " (retry " + Redacted + ")"; got != want {
		t.Errorf("Redact = %q, want %q", got, want)
	}
}

// The files RequireOwnSecrets expects in each service's container are the
// ones make-secrets.sh and make-certs.sh make in that service's folder of an
// empty volume, and they make no other folder but ca/, the CAs', which no
// service but theirs mounts.
func TestFilesAreThoseTheScriptsMake(t *testing.T) {
	volume := MakeVolume(t, "../make-secrets.sh", "../make-certs.sh")
	folders, err := os.ReadDir(volume)
	if err != nil {
		t.Fatalf("list the volume: %v", err)
	}
	if len(folders) == 0 || folders[0].Name() != "ca" {
		t.Fatalf("the scripts make the folders %v, want ca first", folders)
	}
	folders = folders[1:]
	for _, folder := range folders {
		entries, err := os.ReadDir(filepath.Join(volume, folder.Name()))
		if err != nil {
			t.Fatalf("list the %s folder: %v", folder.Name(), err)
		}
		var made []string
		for _, entry := range entries {
			made = append(made, entry.Name())
		}
		if want, ok := files(folder.Name()); !ok || !slices.Equal(made, want) {
			t.Errorf("the scripts make %q in the %s folder, want files(%s), %q, known %t", made, folder.Name(), folder.Name(), want, ok)
		}
	}
	if len(folders) != 6 {
		t.Errorf("the scripts make %d folders beside ca, want 6: postgres, clickhouse, grafana, collector, kafka and kafka-setup", len(folders))
	}
}
