package kafka

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

const (
	// group is names.sh's, written out here, so a change there fails these
	// tests too; the topic is the sink's, which a test holds to names.sh's.
	group = "clickhouse-telemetry-events"
	// composeUp is the command the scripts' refusals name.
	composeUp = "docker compose --project-directory . -f prototypes/compose.yaml --profile kafka up"
)

// Passwords in make-secrets.sh's form, 48 lowercase hex digits, plain so none
// can be taken for a real one.
var (
	ingestPassword     = strings.Repeat("ab", 24)
	clickhousePassword = strings.Repeat("cd", 24)
	setupPassword      = strings.Repeat("ef", 24)
)

// refusedPassword is a password file the scripts refuse: its contents, and
// whether it's there at all.
type refusedPassword struct {
	desc, value string
	missing     bool
}

// refusedPasswords are the files the scripts refuse, each not in
// make-secrets.sh's form.
var refusedPasswords = []refusedPassword{
	{desc: "missing", missing: true},
	{desc: "empty"},
	{desc: "short", value: strings.Repeat("a", 47)},
	{desc: "long", value: strings.Repeat("a", 49)},
	{desc: "upper case", value: strings.Repeat("A", 48)},
	{desc: "not hex", value: strings.Repeat("a", 47) + "g"},
	{desc: "two lines", value: strings.Repeat("a", 48) + "\n" + strings.Repeat("a", 48)},
}

// replayPrefix returns names.sh's kafka_replay_prefix, which begins the name
// of each replay's consumer group.
func replayPrefix(t *testing.T) string {
	t.Helper()
	text, err := os.ReadFile("names.sh")
	if err != nil {
		t.Fatalf("read names.sh: %v", err)
	}
	m := regexp.MustCompile(`(?m)^kafka_replay_prefix=(\S+)$`).FindSubmatch(text)
	if m == nil {
		t.Fatal("names.sh sets no kafka_replay_prefix")
	}
	return string(m[1])
}

// The replay prefix is ClickHouse's consumer group's name, a dash, and more,
// so the prefixed ACL start-kafka.sh adds for it lets the clickhouse user
// read only groups named for replays, not any group whose name is shorter.
func TestReplayPrefixIsNamedForTheGroup(t *testing.T) {
	prefix := replayPrefix(t)
	if rest, ok := strings.CutPrefix(prefix, group+"-"); !ok || rest == "" {
		t.Errorf("names.sh's kafka_replay_prefix is %q, want %s, a dash and a word naming the replays", prefix, group)
	}
}

// writeFile writes contents to name in dir, executable, as the fakes must be.
func writeFile(t *testing.T, dir, name, contents string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(contents), 0o700); err != nil { //nolint:gosec // G306: the fakes must be executable.
		t.Fatalf("write %s: %v", name, err)
	}
}

// writeSecrets returns a new secrets folder holding each of secrets, a value
// by file name.
func writeSecrets(t *testing.T, secrets map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, value := range secrets {
		writeFile(t, dir, name, value)
	}
	return filepath.ToSlash(dir)
}

// readOptional returns the contents of the file at path, and whether it
// exists.
func readOptional(t *testing.T, path string) (string, bool) {
	t.Helper()
	b, err := os.ReadFile(path) //nolint:gosec // G304: a file in the test's own temporary folder.
	if errors.Is(err, fs.ErrNotExist) {
		return "", false
	}
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(b), true
}

// requireNoValue fails the test if any of texts, by name, holds one of
// values, naming where by its length only.
func requireNoValue(t *testing.T, texts map[string]string, values ...string) {
	t.Helper()
	for where, text := range texts {
		for _, value := range values {
			if value != "" && strings.Contains(text, value) {
				t.Errorf("%s holds a password of %d bytes, want none", where, len(value))
			}
		}
	}
}
