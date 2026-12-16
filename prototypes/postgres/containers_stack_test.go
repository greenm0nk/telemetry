//go:build postgresstack

package postgres_test

import (
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/greenm0nk/telemetry/prototypes/secrets/secretstest"
)

// The tests here each run throwaway containers of compose.yaml's pinned
// images, with no network and no published port, so they need Docker but not
// the stack, and touch no other project's containers or volumes.

// image returns the image compose.yaml pins for service, as Compose's own
// model holds it, read with its variables left as written; config creates
// nothing.
func (p composeProject) image(t *testing.T, service string) string {
	t.Helper()
	run := requireDocker(t, "read compose.yaml's images", p.args("--profile", "*", "config", "--no-interpolate", "--format", "json")...)
	var model struct {
		Services map[string]struct {
			Image string `json:"image"`
		} `json:"services"`
	}
	if err := json.Unmarshal([]byte(run.stdout), &model); err != nil {
		t.Fatalf("decode Compose's model of compose.yaml: %v", err)
	}
	image := model.Services[service].Image
	if image == "" {
		t.Fatalf("compose.yaml's %s service names no image", service)
	}
	return image
}

// madePostgresSecrets returns Postgres's folder of a new secrets volume that
// make-secrets.sh filled, as secretstest.MakeVolume makes it, each file
// readable by the container's postgres user, as in the volume.
func madePostgresSecrets(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(secretstest.MakeVolume(t, filepath.Join("..", "secrets", "make-secrets.sh")), "postgres")
	if err := os.Chmod(dir, 0o755); err != nil { //nolint:gosec // G302: the container's postgres user reads the throwaway folder, as it does its folder of the volume.
		t.Fatalf("open Postgres's folder to the container: %v", err)
	}
	for _, name := range []string{"superuser", "writer", "grafana"} {
		if err := os.Chmod(filepath.Join(dir, name), 0o644); err != nil { //nolint:gosec // G302: as the folder, for the throwaway values.
			t.Fatalf("open %s to the container: %v", name, err)
		}
	}
	return dir
}

// removeContainer removes the container name, and its anonymous volumes, if
// it's still there: each test's containers run with --rm, so this is for one
// a timeout left running.
func removeContainer(t *testing.T, name string) {
	t.Helper()
	run, err := runDocker("rm", "--force", "--volumes", name)
	if err != nil {
		t.Errorf("remove the container %s: %v", name, err)
		return
	}
	if run.exitCode != 0 && !strings.Contains(run.stderr, "No such container") {
		t.Errorf("remove the container %s: docker rm exited with status %d, stderr %q", name, run.exitCode, run.stderr)
	}
}

// The roles' SQL, initdb/01-roles.sql, stops the database's creation before
// it makes any role when a login role's password isn't one make-secrets.sh
// makes, naming the file: run in a throwaway container of the pinned Postgres
// image on initdb/ and a secrets folder make-secrets.sh made, once with the
// writer's password missing and once with grafana's not 48 lowercase hex
// digits. The container's log is read only for the guard's message, and
// never printed.
func TestRolesSQLRefusesAPasswordMakeSecretsWouldNotMake(t *testing.T) {
	image := newComposeProject(t, "initdb-guard-test-"+randomSuffix(t)).image(t, "postgres")
	initdb, err := filepath.Abs("initdb")
	if err != nil {
		t.Fatalf("find initdb: %v", err)
	}
	tests := []struct {
		desc, file string
		spoil      func(dir string) error
	}{
		{"the writer's password missing", "writer", func(dir string) error { return os.Remove(filepath.Join(dir, "writer")) }},
		{"grafana's password in upper case", "grafana", func(dir string) error {
			return os.WriteFile(filepath.Join(dir, "grafana"), []byte(strings.Repeat("A", 48)), 0o644) //nolint:gosec // G306: as madePostgresSecrets's files.
		}},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			dir := madePostgresSecrets(t)
			if err := tt.spoil(dir); err != nil {
				t.Fatalf("spoil %s: %v", tt.file, err)
			}
			name := "initdb-guard-test-" + randomSuffix(t)
			t.Cleanup(func() { removeContainer(t, name) })
			run, err := runDocker("run", "--rm", "--pull", "never", "--network", "none", "--name", name,
				"-e", "POSTGRES_DB=telemetry", "-e", "POSTGRES_PASSWORD_FILE=/run/secrets/superuser",
				"-v", initdb+":/docker-entrypoint-initdb.d:ro", "-v", dir+":/run/secrets:ro", image)
			if err != nil {
				t.Fatalf("run the throwaway Postgres: %v", err)
			}
			guard := "01-roles.sql: /run/secrets/" + tt.file + ", the " + tt.file + " role password, is missing, empty or not 48 lowercase hex digits"
			named := strings.Contains(run.stdout+run.stderr, guard)
			if run.exitCode == 0 || !named {
				t.Errorf("the throwaway Postgres, with %s: exit status %d, its log holds the guard's message for %s: %t; want a non-zero status and the message", tt.desc, run.exitCode, tt.file, named)
			}
		})
	}
}

// The secrets service, run again, makes only what the volume lacks: a file
// deleted between two ups comes back with a new value, and every other keeps
// its own. It runs compose.yaml's own service, with --pull never, in a
// throwaway project with its own secrets volume, which the test makes and
// removes, so it pins that Compose runs the exited one-shot service again on
// each up. Values are read through throwaway containers of the pinned
// Grafana image, the secrets service's, and compared in memory only.
func TestSecretsServiceRemakesOnlyWhatsMissing(t *testing.T) {
	project := newComposeProject(t, "secrets-rerun-test-"+randomSuffix(t))
	grafana := project.image(t, "grafana")
	volume := project.name + "-secrets"
	requireDocker(t, "make the throwaway secrets volume", "volume", "create", volume)
	t.Cleanup(func() { removeProject(t, project, volume) })

	upSecrets(t, project)
	before := volumeValues(t, grafana, volume, project.name+"-read-1")
	deleteSecret(t, grafana, volume, "postgres/writer")
	upSecrets(t, project)
	after := volumeValues(t, grafana, volume, project.name+"-read-2")
	requireRemadeOnly(t, before, after, "postgres/writer")
}

// deleteSecret deletes file, a path in volume, a throwaway secrets volume,
// through a throwaway container of image, the pinned Grafana image, the
// secrets service's, as root, with no network.
func deleteSecret(t *testing.T, image, volume, file string) {
	t.Helper()
	requireDocker(t, "delete "+file, "run", "--rm", "--pull", "never", "--network", "none", "--user", "0",
		"--name", volume+"-delete", "-v", volume+":/s", "--entrypoint", "rm", image, "/s/"+file)
}

// valuesScript prints each file in each folder of the volume at /s, as its
// path in the volume then its contents, each ended by a NUL, which no value
// holds.
const valuesScript = `for f in /s/*/*; do printf '%s\0' "${f#/s/}"; cat "$f"; printf '\0'; done`

// volumeValues returns each file of each folder of volume, by its path in
// the volume, with its value, read through a throwaway container, name, of
// image with no network. The values stay in memory: nothing here prints
// them.
func volumeValues(t *testing.T, image, volume, name string) map[string]string {
	t.Helper()
	run := requireDocker(t, "read the throwaway secrets volume", "run", "--rm", "--pull", "never", "--network", "none", "--user", "0",
		"--name", name, "-v", volume+":/s:ro", "--entrypoint", "/bin/sh", image, "-c", valuesScript)
	fields := strings.Split(run.stdout, "\x00")
	if len(fields)%2 != 1 || fields[len(fields)-1] != "" {
		t.Fatalf("read the throwaway secrets volume: %d NUL-ended fields, want a path and a value for each file", len(fields)-1)
	}
	values := make(map[string]string)
	for i := 0; i+1 < len(fields); i += 2 {
		values[fields[i]] = fields[i+1]
	}
	if len(values) == 0 {
		t.Fatal("read the throwaway secrets volume: no file, want those make-secrets.sh makes")
	}
	return values
}

// requireRemadeOnly fails the test unless after holds the files before does,
// remade among them with a new value of the length make-secrets.sh makes,
// and each other with its value unchanged. It reports names and lengths
// only.
func requireRemadeOnly(t *testing.T, before, after map[string]string, remade string) {
	t.Helper()
	if got, want := slices.Sorted(maps.Keys(after)), slices.Sorted(maps.Keys(before)); !slices.Equal(got, want) {
		t.Errorf("the volume holds %q after the second up, want %q, those of the first", got, want)
	}
	if value, ok := after[remade]; !ok || len(value) != 48 || value == before[remade] {
		t.Errorf("%s after the second up: present %t, %d bytes, the same as before %t; want it made again, 48 bytes, new", remade, ok, len(value), value == before[remade])
	}
	for _, file := range slices.Sorted(maps.Keys(before)) {
		if file != remade && after[file] != before[file] {
			t.Errorf("%s changed between the ups, want every file but %s kept", file, remade)
		}
	}
}

// The Grafana Cloud settings as the test sets them: plain, so they can't be
// taken for real ones.
const (
	// fakeCloudURL is a query URL on a name that never resolves.
	fakeCloudURL = "https://prometheus-test.invalid/api/prom"
	// fakeCloudUser is a metrics instance ID.
	fakeCloudUser = "123456"
	// utf8BOM is the UTF-8 byte order mark, which a PowerShell 5.1 pipe into
	// a program sends before the value.
	utf8BOM = "\xef\xbb\xbf"
)

// fakeCloudToken is a token of plain letters.
var fakeCloudToken = strings.Repeat("faketoken", 4)

// isolatedGrafana is a Compose file, after compose.yaml, for a throwaway
// Grafana: no published port, since the stack's own are another's to use, no
// network, and no plugin installed, so it fetches nothing, and anonymous
// access on, as an admin, so the test reads the datasource's API with no
// password, from inside the container, which nothing else can reach.
const isolatedGrafana = `services:
  grafana:
    ports: !reset []
    network_mode: none
    environment:
      GF_PLUGINS_PREINSTALL_DISABLED: "true"
      GF_AUTH_ANONYMOUS_ENABLED: "true"
      GF_AUTH_ANONYMOUS_ORG_ROLE: Admin
`

// signedInGrafana is isolatedGrafana with compose.yaml's own sign-in: no
// anonymous access.
const signedInGrafana = `services:
  grafana:
    ports: !reset []
    network_mode: none
    environment:
      GF_PLUGINS_PREINSTALL_DISABLED: "true"
`

// cloudDatasource is what Grafana's API shows of the Grafana Cloud
// datasource: its query URL, its user, and which of its secrets are set,
// never their values.
type cloudDatasource struct {
	URL              string          `json:"url"`
	BasicAuthUser    string          `json:"basicAuthUser"`
	SecureJSONFields map[string]bool `json:"secureJsonFields"`
}

// The Grafana Cloud settings reach Grafana's datasource, each piped through
// Compose into the secrets service's set: the query URL with a leading byte
// order mark and a trailing CR LF, as PowerShell 5.1 pipes it, which set
// strips, and the user and the token as they are. A URL holding a $, piped in
// after the first, set refuses with its one line, keeping the first, which the
// datasource then shows. Set empty again, with Grafana recreated, the
// datasource drops the token but keeps the URL and user it was given. It runs
// compose.yaml's own secrets and grafana services, with --pull never, in a
// throwaway project with its own secrets volume, which the test makes and
// removes, and a Compose file that keeps Grafana off every port and network,
// so it touches no other project and fetches nothing. Grafana's API is read
// from inside its container, and the fake values are compared in memory only.
func TestGrafanaCloudSettingsReachTheDatasource(t *testing.T) {
	project := newComposeProject(t, "cloud-settings-test-"+randomSuffix(t)).withFile(t, isolatedGrafana)
	volume := project.name + "-secrets"
	requireDocker(t, "make the throwaway secrets volume", "volume", "create", volume)
	t.Cleanup(func() { removeProject(t, project, volume) })

	upSecrets(t, project)
	setSetting(t, project, "grafana-cloud-url", utf8BOM+fakeCloudURL+"\r\n")
	requireSettingRefused(t, project, "grafana-cloud-url", "https://example.invalid/$X",
		"make-secrets: the value for grafana/grafana-cloud-url holds a $, which Grafana would expand as a variable\n")
	setSetting(t, project, "grafana-cloud-user", fakeCloudUser)
	setSetting(t, project, "grafana-cloud-token", fakeCloudToken)
	upGrafana(t, project)
	requireCloudDatasource(t, "set", readCloudDatasource(t, project), cloudDatasource{fakeCloudURL, fakeCloudUser, map[string]bool{"basicAuthPassword": true}})

	for _, setting := range []string{"grafana-cloud-url", "grafana-cloud-user", "grafana-cloud-token"} {
		setSetting(t, project, setting, "")
	}
	upGrafana(t, project)
	requireCloudDatasource(t, "set empty", readCloudDatasource(t, project), cloudDatasource{fakeCloudURL, fakeCloudUser, map[string]bool{"basicAuthPassword": false}})
}

// requireSettingRefused pipes value into project's secrets service as
// setSetting does, and fails the test unless set exits 1 with refusal,
// set's one line, the only one of set's on stderr, beside Compose's own lines
// there. set's streams name files only, never a value.
func requireSettingRefused(t *testing.T, project composeProject, setting, value, refusal string) {
	t.Helper()
	run, err := runDockerWithInput(value, project.args("run", "--rm", "-T", "--no-deps", "--pull", "never", "secrets", "set", setting)...)
	if err != nil {
		t.Fatalf("set %s to a value holding a $: %v", setting, err)
	}
	if run.exitCode != 1 || !slices.Equal(setLines(run.stderr), []string{refusal}) {
		t.Errorf("set %s to a value holding a $: exit status %d, stderr %q; want 1 and set's one line %q", setting, run.exitCode, run.stderr, refusal)
	}
}

// setLines returns the lines of stderr that make-secrets.sh wrote, those
// starting "make-secrets: ", in order, each with its line ending: docker
// compose run writes its own lines to stderr too, before and after set's.
func setLines(stderr string) []string {
	var lines []string
	for line := range strings.Lines(stderr) {
		if strings.HasPrefix(line, "make-secrets: ") {
			lines = append(lines, line)
		}
	}
	return lines
}

// upGrafana starts project's grafana service, after its secrets service, or
// recreates it, as prototypes/README.md does to have it read new settings,
// with --pull never, and waits until it's healthy.
func upGrafana(t *testing.T, project composeProject) {
	t.Helper()
	requireDocker(t, "up grafana", project.args("--profile", "postgres", "up", "--pull", "never", "--detach", "--wait", "--force-recreate", "grafana")...)
}

// readCloudDatasource returns the Grafana Cloud datasource as project's
// Grafana's API shows it, read with curl inside the container, which has no
// network, retrying while Grafana starts.
func readCloudDatasource(t *testing.T, project composeProject) cloudDatasource {
	t.Helper()
	run := requireDocker(t, "read the Grafana Cloud datasource", project.args("--profile", "postgres", "exec", "-T", "grafana",
		"curl", "-fsS", "--retry", "60", "--retry-connrefused", "--retry-delay", "1", "http://localhost:3000/api/datasources/uid/"+cloudDatasourceUID)...)
	var datasource cloudDatasource
	if err := json.Unmarshal([]byte(run.stdout), &datasource); err != nil {
		t.Fatalf("decode the Grafana Cloud datasource, %d bytes: %v", len(run.stdout), err)
	}
	return datasource
}

// requireCloudDatasource fails the test unless got, the Grafana Cloud
// datasource as Grafana showed it once the settings were as when says, has
// want's URL and user, and its token set or not as want's is. It reports
// what matched, never a value.
func requireCloudDatasource(t *testing.T, when string, got, want cloudDatasource) {
	t.Helper()
	if got.URL != want.URL {
		t.Errorf("settings %s: the datasource's URL isn't the one wanted; it's the one set first %t, empty %t", when, got.URL == fakeCloudURL, got.URL == "")
	}
	if got.BasicAuthUser != want.BasicAuthUser {
		t.Errorf("settings %s: the datasource's user isn't the one wanted; it's the one set first %t, empty %t", when, got.BasicAuthUser == fakeCloudUser, got.BasicAuthUser == "")
	}
	if got.SecureJSONFields["basicAuthPassword"] != want.SecureJSONFields["basicAuthPassword"] {
		t.Errorf("settings %s: the datasource's token is set %t, want %t", when, got.SecureJSONFields["basicAuthPassword"], want.SecureJSONFields["basicAuthPassword"])
	}
}

// isolatedClickHouse is a Compose file, after compose.yaml, for a throwaway
// ClickHouse: no published port, since the stack's own are another's to use,
// and no network.
const isolatedClickHouse = `services:
  clickhouse:
    ports: !reset []
    network_mode: none
`

// upSkippingSecrets starts project's service, one of profile's, as a start
// that skips the secrets service does, with up --no-deps and --pull never,
// attached until it exits, and returns its exit status and its container's
// log, which a caller only searches, since it may hold a secret.
func upSkippingSecrets(t *testing.T, project composeProject, profile, service string) (int, string) {
	t.Helper()
	up, err := runDocker(project.args("--profile", profile, "up", "--pull", "never", "--no-deps", "--exit-code-from", service, service)...)
	if err != nil {
		t.Fatalf("up %s without the secrets service: %v", service, err)
	}
	logs, err := runDocker(project.args("--profile", profile, "logs", "--no-color", service)...)
	if err != nil || logs.exitCode != 0 {
		t.Fatalf("read %s's log: %v, exit status %d", service, err, logs.exitCode)
	}
	return up.exitCode, logs.stdout + logs.stderr
}

// A ClickHouse started without the secrets service, as up --no-deps or docker
// start starts it, with its folder of the secrets volume lacking the admin's
// password, stops: require-admin.sh refuses the missing file, naming it,
// before the image's entrypoint would make admin with an empty password. It
// runs compose.yaml's own services, with --pull never, in a throwaway project
// with its own secrets volume, which the test makes and removes, the file
// deleted through a throwaway container, and a Compose file that keeps
// ClickHouse off every port and network. The log is searched for the check's
// line, never printed.
func TestClickHouseStopsWithoutItsAdminPassword(t *testing.T) {
	project := newComposeProject(t, "clickhouse-admin-test-"+randomSuffix(t)).withFile(t, isolatedClickHouse)
	volume := project.name + "-secrets"
	requireDocker(t, "make the throwaway secrets volume", "volume", "create", volume)
	t.Cleanup(func() { removeProject(t, project, volume) })

	upSecrets(t, project)
	deleteSecret(t, project.image(t, "grafana"), volume, "clickhouse/admin")
	exitCode, log := upSkippingSecrets(t, project, "clickhouse", "clickhouse")
	named := strings.Contains(log, "require-admin.sh: ClickHouse's admin password, /run/secrets/admin, is missing, empty or not 48 lowercase hex digits")
	if exitCode == 0 || !named {
		t.Errorf("ClickHouse without its admin's password: exit status %d, its log holds require-admin.sh's line: %t; want a non-zero status and the line", exitCode, named)
	}
}

// A Grafana started without the secrets service, as up --no-deps or docker
// start starts it, on a new grafana-data volume, with its folder of the
// secrets volume lacking its admin's password, stops before it makes its
// default admin: its own $__file{} can't read the file. It runs
// compose.yaml's own services, with --pull never, in a throwaway project with
// its own secrets volume, which the test makes and removes, the file deleted
// through a throwaway container, and isolatedGrafana, which keeps Grafana off
// every port and network and installs no plugin. The log is searched for
// Grafana's error and its default admin's creation, never printed.
func TestGrafanaStopsWithoutItsAdminPassword(t *testing.T) {
	project := newComposeProject(t, "grafana-admin-test-"+randomSuffix(t)).withFile(t, isolatedGrafana)
	volume := project.name + "-secrets"
	requireDocker(t, "make the throwaway secrets volume", "volume", "create", volume)
	t.Cleanup(func() { removeProject(t, project, volume) })

	upSecrets(t, project)
	deleteSecret(t, project.image(t, "grafana"), volume, "grafana/admin")
	exitCode, log := upSkippingSecrets(t, project, "postgres", "grafana")
	expanding, created := strings.Contains(log, "error while expanding security.admin_password"), strings.Contains(log, "Created default admin")
	if exitCode == 0 || !expanding || created {
		t.Errorf("Grafana without its admin's password: exit status %d, its log holds the expansion's error: %t, its default admin's creation: %t; want a non-zero status, the error, and no admin made", exitCode, expanding, created)
	}
}

// On a new, empty secrets volume, as a checkout's first up finds it, up
// --wait grafana starts Grafana healthy, holding at /run/secrets only its own
// folder's files. Compose creates Grafana's container before the secrets
// service, its dependency, makes the folder it mounts, and Docker looks for a
// volume's subpath only as it starts a container. It runs compose.yaml's own
// services, with --pull never and without --no-deps, so Compose starts the
// secrets service itself, in a throwaway project with its own secrets volume,
// which the test makes empty and removes, and isolatedGrafana, which keeps
// Grafana off every port and network and installs no plugin. up --wait exits
// 0 only once Grafana's health check passes; its files and its environment
// are checked by name, never a value.
func TestGrafanaStartsOnANewSecretsVolume(t *testing.T) {
	project := newComposeProject(t, "new-secrets-test-"+randomSuffix(t)).withFile(t, isolatedGrafana)
	volume := project.name + "-secrets"
	requireDocker(t, "make the throwaway secrets volume", "volume", "create", volume)
	t.Cleanup(func() { removeProject(t, project, volume) })

	requireDocker(t, "up grafana on the new secrets volume", project.args("--profile", "postgres", "up", "--pull", "never", "--detach", "--wait", "grafana")...)
	// newFetcher's fetcher finds the throwaway project's containers by its name.
	t.Setenv("COMPOSE_PROJECT_NAME", project.name)
	secretstest.RequireOwnSecrets(t, newFetcher(), "grafana")
}

// The viewer's passwords as the test sets them: plain, so they can't be taken
// for real ones. The second holds what JSON, curl's config or a shell would
// read as their own, quotes, a backslash, a $ and spaces, one at each end,
// and a letter beyond ASCII.
const (
	firstViewerPassword  = "first-viewer-password"
	secondViewerPassword = ` a "quoted" \back$slash é ` //nolint:gosec // G101: a fake password, for a throwaway Grafana.
)

// viewerSession is the file, in the throwaway Grafana's container, where curl
// keeps viewer's session's cookie.
const viewerSession = "/tmp/viewer-session"

// curlQuoted escapes s for a quoted value in curl's config, which reads \\
// and \" as \ and ".
var curlQuoted = strings.NewReplacer(`\`, `\\`, `"`, `\"`)

// grafana/sync-viewer.sh makes viewer as compose.yaml's grafana service
// starts, and keeps it in step with the viewer file on each start after, as
// prototypes/README.md has people start, restart and recreate Grafana: after
// the first up --wait, a query with no session gets a 401, and viewer signs
// in with the password set wrote before it; a restart keeps its session, and a recreation its password; after a
// new password and a restart, the new one signs in, the old one doesn't, and
// the old session has ended; and after down -v, which deletes Grafana's
// database, the next up makes viewer again. It runs compose.yaml's own
// secrets and grafana services, with --pull never, in a throwaway project
// with its own secrets volume, which the test makes and removes, and
// signedInGrafana, which keeps Grafana off every port and network. Each
// request is sent with curl inside the container, the password in a config
// on curl's stdin, and only its status comes back.
func TestGrafanaSyncsTheViewerOnEachStart(t *testing.T) {
	project := newComposeProject(t, "viewer-sync-test-"+randomSuffix(t)).withFile(t, signedInGrafana)
	volume := project.name + "-secrets"
	requireDocker(t, "make the throwaway secrets volume", "volume", "create", volume)
	t.Cleanup(func() { removeProject(t, project, volume) })

	upSecrets(t, project)
	setViewerPassword(t, project, firstViewerPassword)
	upGrafana(t, project)
	requireStatus(t, "first up: a query with no session", grafanaStatus(t, project, `data-binary = "{}"`+"\n", "-H", "Content-Type: application/json", "http://localhost:3000/api/ds/query"), "401")
	requireStatus(t, "first up: viewer's sign-in", viewerSignIn(t, project, firstViewerPassword), "200")
	restartGrafana(t, project)
	requireStatus(t, "restart: viewer's session", sessionStatus(t, project), "200")
	upGrafana(t, project)
	requireStatus(t, "recreation: viewer's sign-in", viewerSignIn(t, project, firstViewerPassword), "200")

	setViewerPassword(t, project, secondViewerPassword)
	restartGrafana(t, project)
	requireStatus(t, "new password: the old session", sessionStatus(t, project), "401")
	requireStatus(t, "new password: the old one's sign-in", viewerSignIn(t, project, firstViewerPassword), "401")
	requireStatus(t, "new password: its sign-in", viewerSignIn(t, project, secondViewerPassword), "200")

	requireDocker(t, "take the throwaway project down with its volumes", project.args("--profile", "postgres", "down", "--volumes")...)
	upGrafana(t, project)
	requireStatus(t, "new database: viewer's sign-in", viewerSignIn(t, project, secondViewerPassword), "200")
}

// setViewerPassword pipes password into project's secrets service's set, as
// secrets/set-password.sh does, with --pull never, failing the test unless it
// exits 0. Neither of its streams holds the password: make-secrets.sh names
// files only.
func setViewerPassword(t *testing.T, project composeProject, password string) {
	t.Helper()
	requireDockerWithInput(t, "set the viewer's password", password, project.args("run", "--rm", "-T", "--no-deps", "--pull", "never", "secrets", "set", "grafana-viewer")...)
}

// restartGrafana restarts project's grafana container, as prototypes/README.md
// does to have Grafana take a new viewer's password, then waits until it's
// healthy again, as up --wait does, with --pull never, creating nothing.
func restartGrafana(t *testing.T, project composeProject) {
	t.Helper()
	requireDocker(t, "restart grafana", project.args("--profile", "postgres", "restart", "grafana")...)
	requireDocker(t, "wait for grafana", project.args("--profile", "postgres", "up", "--pull", "never", "--detach", "--wait", "--no-recreate", "grafana")...)
}

// grafanaStatus returns the status project's Grafana answers a request with,
// sent with curl inside its container, with config, curl's config, on curl's
// stdin, never on a command line, and args, curl's arguments after its own.
// curl prints the status alone, never the answer.
func grafanaStatus(t *testing.T, project composeProject, config string, args ...string) string {
	t.Helper()
	curl := []string{"--profile", "postgres", "exec", "-T", "grafana", "curl", "-q", "-s", "-K", "-", "-o", "/dev/null", "-w", "%{http_code}"}
	return requireDockerWithInput(t, "ask Grafana", config, project.args(append(curl, args...)...)...).stdout
}

// viewerSignIn returns the status project's Grafana answers viewer's sign-in
// with password with, as its sign-in page sends it, keeping the session's
// cookie in viewerSession.
func viewerSignIn(t *testing.T, project composeProject, password string) string {
	t.Helper()
	body, err := json.Marshal(map[string]string{"user": "viewer", "password": password})
	if err != nil {
		t.Fatalf("encode the sign-in: %v", err)
	}
	config := `data-binary = "` + curlQuoted.Replace(string(body)) + "\"\n"
	return grafanaStatus(t, project, config, "-c", viewerSession, "-H", "Content-Type: application/json", "http://localhost:3000/login")
}

// sessionStatus returns the status project's Grafana answers a request for
// the signed-in user with, sent with viewer's session's cookie from
// viewerSession.
func sessionStatus(t *testing.T, project composeProject) string {
	t.Helper()
	return grafanaStatus(t, project, "", "-b", viewerSession, "http://localhost:3000/api/user")
}
