package postgres

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// datasourceFile is the Postgres prototype's provisioned Grafana datasource,
// relative to this package's directory, where go test runs its tests. Grafana
// reads it only when its container starts, so the stack tests don't see a
// change to it until then; these tests do.
const datasourceFile = "../grafana/provisioning/datasources/postgres.yaml"

// rolesFile is the SQL that creates the database's roles.
const rolesFile = "initdb/01-roles.sql"

// grafanaRole is the role the datasource must log in as, the one
// initdb/01-roles.sql lets read the scorecard views and nothing else.
const grafanaRole = "telemetry_grafana"

// How deep postgres.yaml indents a datasource's list item, its keys, and its
// jsonData's keys: two spaces a level.
const (
	datasourceIndent    = 2
	datasourceKeyIndent = 4
	jsonDataKeyIndent   = 6
)

// grafanaConnLimit matches the statement in initdb/01-roles.sql that sets
// grafanaRole's connection limit, with the limit.
var grafanaConnLimit = regexp.MustCompile(`(?m)^ALTER ROLE ` + grafanaRole + ` CONNECTION LIMIT ([0-9]+);$`)

// datasource is what the tests read of postgres.yaml's datasource, each value
// as written.
type datasource struct {
	uid          string
	user         string
	maxOpenConns string
}

// parseDatasource returns the one datasource in postgres.yaml's lines. It
// reads the file as text, as this repository writes it: two spaces an indent
// level, the datasource an item of the datasources list, and its jsonData a
// block of keys.
func parseDatasource(lines []string) (datasource, error) {
	items := 0
	for _, line := range lines {
		if indent(line) == datasourceIndent && strings.HasPrefix(strings.TrimSpace(line), "- ") {
			items++
		}
	}
	// With one, every key at its indent is that datasource's.
	if items != 1 {
		return datasource{}, fmt.Errorf("found %d datasources, want 1", items)
	}
	var d datasource
	d.uid, _, _ = keyAt(lines, datasourceKeyIndent, "uid")
	d.user, _, _ = keyAt(lines, datasourceKeyIndent, "user")
	if _, i, ok := keyAt(lines, datasourceKeyIndent, "jsonData"); ok {
		block := lines[i+1 : blockEnd(lines, i+1, datasourceKeyIndent)]
		d.maxOpenConns, _, _ = keyAt(block, jsonDataKeyIndent, "maxOpenConns")
	}
	return d, nil
}

// checkDatasource returns an error for each rule the datasource in
// postgres.yaml's lines breaks: it names a uid, which the dashboards name it
// by; it logs in as grafanaRole; and its pool opens at least one connection
// and fewer than connLimit, grafanaRole's own limit, so Grafana can't hold
// every connection the role may have.
func checkDatasource(lines []string, connLimit int) error {
	d, err := parseDatasource(lines)
	if err != nil {
		return err
	}
	var errs []error
	if d.uid == "" {
		errs = append(errs, errors.New("the datasource has no uid, which the dashboards name it by"))
	}
	if d.user != grafanaRole {
		errs = append(errs, fmt.Errorf("the datasource's user is %q, want %s, the role that may read only the scorecard views", d.user, grafanaRole))
	}
	if n, err := strconv.Atoi(d.maxOpenConns); err != nil || n < 1 || n >= connLimit {
		errs = append(errs, fmt.Errorf("the datasource's maxOpenConns is %q, want 1 to %d, under %s's connection limit of %d",
			d.maxOpenConns, connLimit-1, grafanaRole, connLimit))
	}
	return errors.Join(errs...)
}

// readDatasource returns postgres.yaml's datasource.
func readDatasource(t *testing.T) datasource {
	t.Helper()
	d, err := parseDatasource(readLines(t, datasourceFile))
	if err != nil {
		t.Fatalf("%s: %v", datasourceFile, err)
	}
	return d
}

// grafanaConnectionLimit returns grafanaRole's connection limit, as
// initdb/01-roles.sql sets it.
func grafanaConnectionLimit(t *testing.T) int {
	t.Helper()
	sql, err := os.ReadFile(rolesFile)
	if err != nil {
		t.Fatalf("read the roles' SQL: %v", err)
	}
	matches := grafanaConnLimit.FindAllSubmatch(sql, -1)
	if len(matches) != 1 {
		t.Fatalf("%s sets %s's connection limit %d times, want once", rolesFile, grafanaRole, len(matches))
	}
	limit, err := strconv.Atoi(string(matches[0][1]))
	if err != nil {
		t.Fatalf("%s's connection limit for %s: %v", rolesFile, grafanaRole, err)
	}
	return limit
}

func TestDatasourceLogsInAsGrafanasRoleWithinItsLimit(t *testing.T) {
	if err := checkDatasource(readLines(t, datasourceFile), grafanaConnectionLimit(t)); err != nil {
		t.Errorf("%s: %v", datasourceFile, err)
	}
}

func TestCheckDatasourceRejectsEachBrokenRule(t *testing.T) {
	connLimit := grafanaConnectionLimit(t)
	atLimit := strconv.Itoa(connLimit)
	check := func(lines []string) error { return checkDatasource(lines, connLimit) }
	requireEachCaught(t, datasourceFile, check, []mutation{
		{"uid removed", func(t *testing.T, lines []string) []string {
			return deleteFirst(t, lines, "uid:")
		}, "no uid"},
		{"the writer's role", func(t *testing.T, lines []string) []string {
			return editFirst(t, lines, "user:", func(line string) string {
				return strings.Replace(line, grafanaRole, "telemetry_writer", 1)
			})
		}, `user is "telemetry_writer"`},
		{"maxOpenConns at the role's limit", withMaxOpenConns(atLimit), `maxOpenConns is "` + atLimit + `"`},
		{"maxOpenConns 0", withMaxOpenConns("0"), `maxOpenConns is "0"`},
		{"maxOpenConns removed", func(t *testing.T, lines []string) []string {
			return deleteFirst(t, lines, "maxOpenConns:")
		}, `maxOpenConns is ""`},
		{"a second datasource", func(_ *testing.T, lines []string) []string {
			return append(slices.Clone(lines), "  - name: Another")
		}, "found 2 datasources"},
	})
}

// withMaxOpenConns returns a mutation that sets jsonData's maxOpenConns to
// value.
func withMaxOpenConns(value string) func(t *testing.T, lines []string) []string {
	return func(t *testing.T, lines []string) []string {
		return editFirst(t, lines, "maxOpenConns:", func(line string) string {
			key, _, _ := strings.Cut(line, ":")
			return key + ": " + value
		})
	}
}
