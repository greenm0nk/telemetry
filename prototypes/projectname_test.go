package prototypes

import (
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/greenm0nk/telemetry/prototypes/secrets"
)

// The host's programs find their containers in the Compose project Compose
// itself names for the README's commands: for a checkout in each of these
// folders, the Fetcher's project, found from the checkout's prototypes
// folder with no COMPOSE_PROJECT_NAME, is the name Compose's own model of
// compose.yaml gives the project, run with --project-directory on that
// folder and docker given only secrets.DockerEnv's variables. The names are
// ones Compose keeps as they are, one with upper case and a dot, and one
// whose leading - and _ Compose drops.
func TestFetcherNamesTheProjectAsComposeDoes(t *testing.T) {
	compose := readFile(t, composeFile)
	for _, folder := range []string{"telemetry", "Tel.Probe_U16", "-_Lead.Trim", "docker-passwords"} {
		t.Run(folder, func(t *testing.T) {
			checkout := filepath.Join(t.TempDir(), folder)
			if err := os.MkdirAll(filepath.Join(checkout, "prototypes"), 0o700); err != nil {
				t.Fatalf("make the checkout: %v", err)
			}
			path := writeFile(t, filepath.Join(checkout, "prototypes"), composeFile, compose)
			want := composeModelOf(t, checkout, path).Name
			fetcher := secrets.NewFetcher("docker", filepath.Join(checkout, "prototypes"), func(string) (string, bool) { return "", false },
				slog.New(slog.DiscardHandler))
			if got, err := fetcher.Project(); err != nil || got != want {
				t.Errorf("the Fetcher's project is %q, %v; want Compose's, %q", got, err, want)
			}
		})
	}
}
