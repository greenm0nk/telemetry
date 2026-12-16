// Package secretstest helps the prototypes' tests keep secrets to
// themselves. For the stack tests, it checks that a running service's
// container holds only its own secrets: none in its environment, and only its
// own folder of the secrets volume at /run/secrets, gives the TLS settings to
// dial ClickHouse with, and starts throwaway containers, such as a client of
// ClickHouse that trusts another CA. For any test, it redacts the secrets an
// error may hold before the test prints it, makes a throwaway volume as the
// secrets and certs services make the real one, and makes a CA of the test's
// own.
package secretstest

import (
	"cmp"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/greenm0nk/telemetry/internal/shelltest"
	"github.com/greenm0nk/telemetry/prototypes/secrets"
)

// canary is the variable RequireOwnSecrets has docker exec set, to a value
// that's no secret, with a name that says it holds a token, so the check must
// find it.
const canary = "SECRETSTEST_CANARY_TOKEN"

// files returns the name of each file make-secrets.sh and make-certs.sh make
// in service's folder of the secrets volume, sorted, as ls lists them, and
// whether service has a folder.
func files(service string) ([]string, bool) {
	switch service {
	case "postgres":
		return []string{"grafana", "superuser", "writer"}, true
	case "clickhouse":
		return []string{"admin", "ca.crt", "grafana", "ingest", "kafka_setup", "otel_reader", "otel_writer", "tls.pem"}, true
	case "grafana":
		return []string{"admin", "clickhouse", "clickhouse-ca.crt", "clickhouse-otel", "google-client-id", "google-client-secret", "google-email",
			"grafana-cloud-token", "grafana-cloud-url", "grafana-cloud-user", "postgres", "secret-key", "viewer"}, true
	case "collector":
		return []string{"clickhouse", "clickhouse-ca.crt"}, true
	case "kafka":
		return []string{"clickhouse", "ingest"}, true
	case "kafka-setup":
		return []string{"clickhouse", "clickhouse-ca.crt", "kafka"}, true
	}
	return nil, false
}

// RequireOwnSecrets fails the test unless the running container of service,
// in the Compose project f reads, holds no variable whose name says it holds
// a password, a key or a token, a *_FILE setting's aside, and one whose whole
// value is Grafana's read of a file in /run/secrets through $__file{}, in
// the environment docker exec gives its processes, which holds what docker
// inspect shows, and holds at /run/secrets exactly the files make-secrets.sh
// and make-certs.sh make in service's folder. It reports names only, never a
// value.
func RequireOwnSecrets(t testing.TB, f *secrets.Fetcher, service string) {
	t.Helper()
	want, ok := files(service)
	if !ok {
		t.Fatalf("the %s service has no folder of the secrets volume", service)
	}
	requireNoSecretVariables(t, f, service)
	got, err := f.SecretFiles(t.Context(), service)
	if err != nil {
		t.Fatalf("%v", err)
	}
	if !slices.Equal(got, want) {
		t.Errorf("the %s container's /run/secrets holds %q, want %q, its own folder of the secrets volume", service, got, want)
	}
}

// requireNoSecretVariables fails the test unless the environment docker exec
// gives a process in service's running container holds no variable named as
// a secret, and unless canary, set there with docker exec -e, comes back, so
// the check reads that environment and finding none means something.
func requireNoSecretVariables(t testing.TB, f *secrets.Fetcher, service string) {
	t.Helper()
	variables, err := f.SecretVariables(t.Context(), service)
	if err != nil {
		t.Fatalf("%v", err)
	}
	if len(variables) > 0 {
		t.Errorf("the %s container's environment holds %q, want no password, key or token: each is a file in /run/secrets", service, variables)
	}
	withCanary, err := f.SecretVariables(t.Context(), service, canary)
	if err != nil {
		t.Fatalf("%v", err)
	}
	if !slices.Contains(withCanary, canary) {
		t.Errorf("the %s container's environment, with %s set by docker exec -e, holds %q, without it: the check doesn't read the environment docker exec gives the container's processes, so its finding no secret there proves nothing",
			service, canary, withCanary)
	}
}

// MakeVolume returns a new folder that scripts, make-secrets.sh and, if the
// test reads the certificates, make-certs.sh, by their paths from the test's
// folder, each run with bash in turn, filled as the services that run them
// fill the real volume: a folder for each service, with each file they make,
// so a test reads the files by the names they give them, holding values in
// the form they make them.
func MakeVolume(t testing.TB, scripts ...string) string {
	t.Helper()
	volume := t.TempDir()
	for _, script := range scripts {
		FillVolume(t, volume, script)
	}
	return volume
}

// FillVolume runs script, one of MakeVolume's, on volume, a folder MakeVolume
// made, as a later up does. It fails the test if the script fails, printing
// its stderr, which names files, counts and dates only.
func FillVolume(t testing.TB, volume, script string) {
	t.Helper()
	run := shelltest.Run(t, shelltest.Script{Path: script, Dir: t.TempDir(), Env: []string{
		"PATH=" + os.Getenv("PATH"),
		"TELEMETRY_SECRETS_DIR=" + filepath.ToSlash(volume),
	}})
	if run.ExitCode != 0 {
		t.Fatalf("%s on a throwaway volume exited with status %d, stderr %q, want 0", script, run.ExitCode, run.Stderr)
	}
}

// Redacted is what Redact puts in place of a secret.
const Redacted = "[redacted]"

// Redact returns text with each of held that isn't empty replaced by
// Redacted, the longest first, so a secret that holds another is replaced
// whole.
func Redact(text string, held []string) string {
	byLength := slices.Clone(held)
	slices.SortFunc(byLength, func(a, b string) int { return cmp.Compare(len(b), len(a)) })
	for _, secret := range byLength {
		if secret != "" {
			text = strings.ReplaceAll(text, secret, Redacted)
		}
	}
	return text
}
