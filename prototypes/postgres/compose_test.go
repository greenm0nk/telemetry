package postgres

import (
	"errors"
	"fmt"
	"net"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// composeFile is the prototypes' compose.yaml, relative to this package's
// directory, where go test runs its tests.
const composeFile = "../compose.yaml"

// serviceIndent and keyIndent are how deep compose.yaml indents a service's
// name and its keys: two spaces a level.
const (
	serviceIndent = 2
	keyIndent     = 4
)

var (
	// pinnedImage matches an image named by tag and digest,
	// <name>:<tag>@sha256:<digest>.
	pinnedImage = regexp.MustCompile(`^[a-z0-9]+([._/-][a-z0-9]+)*:[A-Za-z0-9_][A-Za-z0-9_.-]*@sha256:[0-9a-f]{64}$`)
	// loopbackPort matches a port published on 127.0.0.1 only.
	loopbackPort = regexp.MustCompile(`^"127\.0\.0\.1:[0-9]+:[0-9]+"$`)
)

// composeService is one service of compose.yaml: its name and the lines of
// its block.
type composeService struct {
	name      string
	firstLine int // compose.yaml's 1-based line number of lines[0]
	lines     []string
}

// checkCompose checks every service in compose.yaml's lines: its image is
// named by tag and digest, its pull_policy is never, it names its profiles,
// its logging caps its log's size, and each port it publishes is on 127.0.0.1
// only. It returns how many services it found, so a caller can tell a pass
// from a check that found nothing, and an error for each rule a service
// breaks.
//
// It reads the file as text, as this repository writes it: two spaces an
// indent level, and ports as a block list, one "127.0.0.1:<host>:<container>"
// a line, but postgres's, which checkPostgresPorts checks. Ports written
// another way fail the check.
func checkCompose(lines []string) (int, error) {
	services := composeServices(lines)
	var errs []error
	for _, s := range services {
		errs = append(errs, checkService(s)...)
	}
	return len(services), errors.Join(errs...)
}

// checkService returns an error for each rule of checkCompose's that s breaks.
func checkService(s composeService) []error {
	var errs []error
	image, i, ok := serviceKey(s, "image")
	switch {
	case !ok:
		errs = append(errs, fmt.Errorf("service %s: no image", s.name))
	case !pinnedImage.MatchString(image):
		errs = append(errs, fmt.Errorf("line %d: service %s: image %s isn't named by tag and digest, <name>:<tag>@sha256:<digest>",
			s.firstLine+i, s.name, image))
	}
	if policy, _, _ := serviceKey(s, "pull_policy"); policy != "never" {
		errs = append(errs, fmt.Errorf("service %s: pull_policy is %q, want never, so nothing is pulled behind the scan", s.name, policy))
	}
	if _, _, ok := serviceKey(s, "profiles"); !ok {
		errs = append(errs, fmt.Errorf("service %s: no profiles, want its prototype's, so it starts only with that profile", s.name))
	}
	if err := checkLogging(s); err != nil {
		errs = append(errs, err)
	}
	return append(errs, checkPorts(s)...)
}

// checkLogging returns an error unless s has a logging block that sets
// max-size, so its container's log can't grow without bound.
func checkLogging(s composeService) error {
	_, i, ok := serviceKey(s, "logging")
	if !ok {
		return fmt.Errorf("service %s: no logging, want one that sets max-size, so its log can't grow without bound", s.name)
	}
	block := s.lines[i+1 : blockEnd(s.lines, i+1, keyIndent)]
	if !slices.ContainsFunc(block, func(line string) bool { return strings.HasPrefix(strings.TrimSpace(line), "max-size:") }) {
		return fmt.Errorf("line %d: service %s: logging sets no max-size, so its log can grow without bound", s.firstLine+i, s.name)
	}
	return nil
}

// grafanaSettings are the settings compose.yaml's grafana service must have,
// each with its value, or with any value but an empty one where want is
// empty: those that keep Grafana from fetching anything from grafana.com but
// the plugins GF_PLUGINS_PREINSTALL_SYNC pins, from answering for a host other
// than localhost, and from acting on a request another site's page sends;
// those that turn off Explore and alerting, so neither Explore nor the alert
// rule editor, the pages known to run a query their URL holds, runs one that
// a redirect from another site's page plants; and those that let no one
// without a password view the dashboards, end a session that's unused or
// old, and let no signed-in user install a plugin, or publish a dashboard or
// a snapshot for anyone to open with no sign-in.
// prototypes/compose_test.go checks that each of those plugins is pinned to
// one release, and that each password is required.
var grafanaSettings = []struct{ name, want string }{
	{"GF_AUTH_ANONYMOUS_ENABLED", "false"},
	{"GF_USERS_LOGIN_HINT", "viewer"},
	{"GF_AUTH_LOGIN_MAXIMUM_INACTIVE_LIFETIME_DURATION", "1d"},
	{"GF_AUTH_LOGIN_MAXIMUM_LIFETIME_DURATION", "7d"},
	{"GF_PLUGINS_PLUGIN_ADMIN_ENABLED", "false"},
	{"GF_PUBLIC_DASHBOARDS_ENABLED", "false"},
	{"GF_SNAPSHOTS_ENABLED", "false"},
	{"GF_PLUGINS_PREINSTALL_AUTO_UPDATE", "false"},
	{"GF_PLUGINS_DISABLE_PLUGINS", ""},
	{"GF_ANALYTICS_REPORTING_ENABLED", "false"},
	{"GF_ANALYTICS_CHECK_FOR_UPDATES", "false"},
	{"GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES", "false"},
	{"GF_NEWS_NEWS_FEED_ENABLED", "false"},
	{"GF_PLUGINS_PUBLIC_KEY_RETRIEVAL_DISABLED", "true"},
	{"GF_SECURITY_DISABLE_GRAVATAR", "true"},
	{"GF_METRICS_ENABLED", "false"},
	{"GF_SERVER_DOMAIN", "localhost"},
	{"GF_SERVER_ENFORCE_DOMAIN", "true"},
	{"GF_SECURITY_COOKIE_SAMESITE", "strict"},
	{"GF_SECURITY_CSRF_ALWAYS_CHECK", "true"},
	{"GF_EXPLORE_ENABLED", "false"},
	{"GF_UNIFIED_ALERTING_ENABLED", "false"},
}

// checkGrafanaSettings returns an error for each of grafanaSettings that
// compose.yaml's grafana service, in lines, leaves out or sets otherwise.
func checkGrafanaSettings(lines []string) error {
	services := composeServices(lines)
	i := slices.IndexFunc(services, func(s composeService) bool { return s.name == "grafana" })
	if i < 0 {
		return errors.New("compose.yaml has no grafana service")
	}
	env := serviceEnvironment(services[i])
	var errs []error
	for _, setting := range grafanaSettings {
		got, ok := env[setting.name]
		switch {
		case !ok:
			errs = append(errs, fmt.Errorf("service grafana doesn't set %s", setting.name))
		case setting.want == "" && got == "":
			errs = append(errs, fmt.Errorf("service grafana sets %s empty, want a value", setting.name))
		case setting.want != "" && got != setting.want:
			errs = append(errs, fmt.Errorf("service grafana sets %s to %q, want %q", setting.name, got, setting.want))
		}
	}
	return errors.Join(errs...)
}

// serviceEnvironment returns the settings in s's environment block, written
// as a map, one NAME: value a line, each value without the double quotes
// around it.
func serviceEnvironment(s composeService) map[string]string {
	env := make(map[string]string)
	_, i, ok := serviceKey(s, "environment")
	if !ok {
		return env
	}
	for _, line := range s.lines[i+1 : blockEnd(s.lines, i+1, keyIndent)] {
		name, value, ok := strings.Cut(strings.TrimSpace(line), ":")
		if !ok || isComment(line) {
			continue
		}
		env[name] = strings.Trim(strings.TrimSpace(value), `"`)
	}
	return env
}

// checkPorts returns an error for each port s publishes other than as
// "127.0.0.1:<host>:<container>" in a block list, or, for postgres, other
// than as checkPostgresPorts wants.
func checkPorts(s composeService) []error {
	if s.name == "postgres" {
		return checkPostgresPorts(s)
	}
	value, i, ok := serviceKey(s, "ports")
	if !ok {
		return nil
	}
	if value != "" {
		return []error{fmt.Errorf("line %d: service %s: ports must be a block list, one \"127.0.0.1:<host>:<container>\" a line",
			s.firstLine+i, s.name)}
	}
	var errs []error
	end := blockEnd(s.lines, i+1, keyIndent)
	for j := i + 1; j < end; j++ {
		port, isItem := strings.CutPrefix(strings.TrimSpace(s.lines[j]), "- ")
		if isItem && !loopbackPort.MatchString(port) {
			errs = append(errs, fmt.Errorf("line %d: service %s publishes %s, want \"127.0.0.1:<host>:<container>\"",
				s.firstLine+j, s.name, port))
		}
	}
	return errs
}

// checkPostgresPorts returns an error unless the ports of s, the postgres
// service, are exactly one, comments and blank lines aside, in the long form,
// which lets TELEMETRY_PG_PORT set the host port but not the address. The
// address and the port's default are defaultAddr's, so Compose's defaults and
// the sink's can't drift apart.
func checkPostgresPorts(s composeService) []error {
	host, port, err := net.SplitHostPort(defaultAddr)
	if err != nil {
		return []error{fmt.Errorf("the sink's default address: %w", err)}
	}
	want := []string{
		"    ports:",
		"      - host_ip: " + host,
		"        published: ${TELEMETRY_PG_PORT:-" + port + "}",
		"        target: 5432",
	}
	var got []string
	_, i, ok := serviceKey(s, "ports")
	if ok {
		got = slices.DeleteFunc(slices.Clone(s.lines[i:blockEnd(s.lines, i+1, keyIndent)]), func(line string) bool {
			return strings.TrimSpace(line) == "" || isComment(line)
		})
	}
	if !slices.Equal(got, want) {
		return []error{fmt.Errorf("line %d: service %s's ports are written %q, want exactly %q", s.firstLine+i, s.name, got, want)}
	}
	return nil
}

// composeServices returns the services under compose.yaml's services: key.
func composeServices(lines []string) []composeService {
	start := slices.Index(lines, "services:")
	if start < 0 {
		return nil
	}
	var services []composeService
	end := blockEnd(lines, start+1, 0)
	for i := start + 1; i < end; i++ {
		name, ok := strings.CutSuffix(lines[i], ":")
		if !ok || indent(lines[i]) != serviceIndent || isComment(lines[i]) {
			continue
		}
		services = append(services, composeService{
			name:      strings.TrimSpace(name),
			firstLine: i + 2,
			lines:     lines[i+1 : blockEnd(lines, i+1, serviceIndent)],
		})
	}
	return services
}

// serviceKey returns the value of s's key and the index of its line in
// s.lines, and whether s has the key.
func serviceKey(s composeService, key string) (value string, index int, ok bool) {
	return keyAt(s.lines, keyIndent, key)
}

// keyAt returns the value of the first key among lines that's indented column
// deep, the index of its line, and whether there's one.
func keyAt(lines []string, column int, key string) (value string, index int, ok bool) {
	for i, line := range lines {
		if indent(line) != column {
			continue
		}
		if value, ok := strings.CutPrefix(strings.TrimSpace(line), key+":"); ok {
			return strings.TrimSpace(value), i, true
		}
	}
	return "", 0, false
}

// blockEnd returns the index of the first line from start that isn't blank or
// a comment and is indented no deeper than column: where the block of a key at
// that column ends.
func blockEnd(lines []string, start, column int) int {
	for i, line := range lines[start:] {
		if strings.TrimSpace(line) == "" || isComment(line) {
			continue
		}
		if indent(line) <= column {
			return start + i
		}
	}
	return len(lines)
}

// indent returns how many spaces line starts with.
func indent(line string) int {
	return len(line) - len(strings.TrimLeft(line, " "))
}

// isComment reports whether line holds only a comment.
func isComment(line string) bool {
	return strings.HasPrefix(strings.TrimSpace(line), "#")
}

// readLines returns the lines of the file at path.
func readLines(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path) //nolint:gosec // G304: path is one of this package's file constants, a file in the repository.
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return strings.Split(string(data), "\n")
}

func TestComposeServicesFollowEveryRule(t *testing.T) {
	lines := readLines(t, composeFile)
	services, err := checkCompose(lines)
	if err != nil {
		t.Fatalf("compose.yaml: %v", err)
	}
	// Every service names an image, so fewer services than image: keys means
	// the parser missed one, and the pass above checked less than it claims.
	images := 0
	for _, line := range lines {
		if strings.HasPrefix(strings.TrimSpace(line), "image:") {
			images++
		}
	}
	if services == 0 || services != images {
		t.Errorf("compose.yaml: found %d services and %d image: keys, want one service for each, and at least one", services, images)
	}
}

func TestCheckComposeRejectsEachBrokenRule(t *testing.T) {
	check := func(lines []string) error {
		_, err := checkCompose(lines)
		return err
	}
	requireEachCaught(t, composeFile, check, []mutation{
		{"an image without its digest", func(t *testing.T, lines []string) []string {
			return editFirst(t, lines, "image:", func(line string) string {
				named, _, _ := strings.Cut(line, "@")
				return named
			})
		}, "isn't named by tag and digest"},
		{"pull_policy removed", func(t *testing.T, lines []string) []string {
			return deleteFirst(t, lines, "pull_policy:")
		}, `pull_policy is ""`},
		{"profiles removed", func(t *testing.T, lines []string) []string {
			return deleteFirst(t, lines, "profiles:")
		}, "no profiles"},
		{"logging removed", func(t *testing.T, lines []string) []string {
			i := firstKeyLine(t, lines, "logging:")
			return slices.Delete(slices.Clone(lines), i, blockEnd(lines, i+1, keyIndent))
		}, "no logging"},
		{"max-size removed", func(t *testing.T, lines []string) []string {
			return deleteFirst(t, lines, "max-size:")
		}, "logging sets no max-size"},
		{"pull_policy always", func(t *testing.T, lines []string) []string {
			return editFirst(t, lines, "pull_policy:", func(line string) string {
				return strings.Replace(line, "never", "always", 1)
			})
		}, `pull_policy is "always"`},
		{"a port on every interface", func(t *testing.T, lines []string) []string {
			return editFirst(t, lines, `- "127.0.0.1:`, func(line string) string {
				return strings.Replace(line, "127.0.0.1:", "", 1)
			})
		}, "publishes"},
		{"ports written inline", func(t *testing.T, lines []string) []string {
			return replacePorts(t, lines, "clickhouse", `    ports: ["0.0.0.0:3000:3000"]`)
		}, "ports must be a block list"},
		{"postgres's host_ip changed", func(t *testing.T, lines []string) []string {
			return editFirst(t, lines, "- host_ip:", func(line string) string {
				return strings.Replace(line, "127.0.0.1", "0.0.0.0", 1)
			})
		}, "service postgres's ports are written"},
		{"postgres's host_ip removed", func(t *testing.T, lines []string) []string {
			return editFirst(t, deleteFirst(t, lines, "- host_ip:"), "published:", func(line string) string {
				return strings.Replace(line, "  published:", "- published:", 1)
			})
		}, "service postgres's ports are written"},
		{"postgres's default port changed", func(t *testing.T, lines []string) []string {
			return editFirst(t, lines, "published:", func(line string) string {
				return strings.Replace(line, ":-5432}", ":-15432}", 1)
			})
		}, "service postgres's ports are written"},
		{"a second port on postgres", func(t *testing.T, lines []string) []string {
			i := firstKeyLine(t, lines, "target: 5432")
			return slices.Insert(slices.Clone(lines), i+1, `      - "127.0.0.1:5433:5433"`)
		}, "service postgres's ports are written"},
		{"postgres's port in the short form", func(t *testing.T, lines []string) []string {
			return replacePorts(t, lines, "postgres", "    ports:", `      - "`+defaultAddr+`:5432"`)
		}, "service postgres's ports are written"},
		{"the long form on another service", func(t *testing.T, lines []string) []string {
			return replacePorts(t, lines, "clickhouse", "    ports:",
				"      - host_ip: 127.0.0.1", "        published: ${TELEMETRY_PG_PORT:-5432}", "        target: 5432")
		}, "service clickhouse publishes host_ip: 127.0.0.1,"},
	})
}

// replacePorts returns a copy of lines, compose.yaml's, with block in place of
// service's ports key and all under it.
func replacePorts(t *testing.T, lines []string, service string, block ...string) []string {
	t.Helper()
	start := firstKeyLine(t, lines, service+":")
	i := start + firstKeyLine(t, lines[start:], "ports:")
	return slices.Replace(slices.Clone(lines), i, blockEnd(lines, i+1, keyIndent), block...)
}

func TestGrafanaKeepsItsLocalOnlySettings(t *testing.T) {
	if err := checkGrafanaSettings(readLines(t, composeFile)); err != nil {
		t.Errorf("compose.yaml: %v", err)
	}
}

func TestCheckGrafanaSettingsRejectsAMissingOrChangedSetting(t *testing.T) {
	requireEachCaught(t, composeFile, checkGrafanaSettings, []mutation{
		{"a setting removed", func(t *testing.T, lines []string) []string {
			return deleteFirst(t, lines, "GF_PLUGINS_PUBLIC_KEY_RETRIEVAL_DISABLED:")
		}, "doesn't set GF_PLUGINS_PUBLIC_KEY_RETRIEVAL_DISABLED"},
		{"a setting changed", func(t *testing.T, lines []string) []string {
			return editFirst(t, lines, "GF_SERVER_ENFORCE_DOMAIN:", func(line string) string {
				return strings.Replace(line, "true", "false", 1)
			})
		}, `sets GF_SERVER_ENFORCE_DOMAIN to "false"`},
		{"anonymous access turned back on", func(t *testing.T, lines []string) []string {
			return editFirst(t, lines, "GF_AUTH_ANONYMOUS_ENABLED:", func(line string) string {
				return strings.Replace(line, "false", "true", 1)
			})
		}, `sets GF_AUTH_ANONYMOUS_ENABLED to "true"`},
		{"snapshots turned back on", func(t *testing.T, lines []string) []string {
			return deleteFirst(t, lines, "GF_SNAPSHOTS_ENABLED:")
		}, "doesn't set GF_SNAPSHOTS_ENABLED"},
	})
}

// mutation breaks one rule on the first line of a file it applies to;
// wantInMsg names the rule that should catch it, so a broken rule can't pass
// on another's error.
type mutation struct {
	desc      string
	mutate    func(t *testing.T, lines []string) []string
	wantInMsg string
}

// requireEachCaught fails the test unless check, run on the lines of file with
// each mutation applied, returns an error that names the mutation's rule.
func requireEachCaught(t *testing.T, file string, check func(lines []string) error, mutations []mutation) {
	t.Helper()
	lines := readLines(t, file)
	for _, m := range mutations {
		t.Run(m.desc, func(t *testing.T) {
			err := check(m.mutate(t, lines))
			if err == nil {
				t.Fatalf("check of the mutated %s = nil, want an error", file)
			}
			if !strings.Contains(err.Error(), m.wantInMsg) {
				t.Errorf("check of the mutated %s = %q, want it to contain %q", file, err, m.wantInMsg)
			}
		})
	}
}

// firstKeyLine returns the index of the first line that starts with prefix
// after its indent, so a comment that quotes it doesn't count.
func firstKeyLine(t *testing.T, lines []string, prefix string) int {
	t.Helper()
	i := slices.IndexFunc(lines, func(line string) bool { return strings.HasPrefix(strings.TrimSpace(line), prefix) })
	if i < 0 {
		t.Fatalf("the file has no line starting %q, so the mutation has nothing to break", prefix)
	}
	return i
}

// deleteFirst returns a copy of lines without the first line that starts with
// prefix after its indent.
func deleteFirst(t *testing.T, lines []string, prefix string) []string {
	t.Helper()
	i := firstKeyLine(t, lines, prefix)
	return slices.Delete(slices.Clone(lines), i, i+1)
}

// editFirst returns a copy of lines with edit applied to the first line that
// starts with prefix after its indent.
func editFirst(t *testing.T, lines []string, prefix string, edit func(string) string) []string {
	t.Helper()
	i := firstKeyLine(t, lines, prefix)
	out := slices.Clone(lines)
	out[i] = edit(out[i])
	return out
}
