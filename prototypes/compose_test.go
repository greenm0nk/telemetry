// Package prototypes tests the files every prototype shares: compose.yaml's
// services, as Compose itself reads them, run from the repository's root as
// prototypes/README.md runs it, must each be pinned by digest, never pulled
// by Compose, start only with their profiles, publish their ports on the
// loopback address only, stay off the host's network and cap their logs;
// none may hold a password or a key in its environment, nor have Compose
// read one, from a variable or an env_file, and each *_FILE setting, and each
// file a setting reads through Grafana's $__file{}, must name a file in the
// service's own /run/secrets, where it mounts its folder of the secrets
// volume, the stores' and Grafana's passwords and Grafana's key each its own
// file; compose.yaml must name no project, so Compose names it after
// the checkout's folder, as the host's programs do, and read no variable but
// COMPOSE_PROJECT_NAME and, as postgres's published host port alone,
// TELEMETRY_PG_PORT, a token's least of all; the shared Grafana, and the
// collector, which also dials a store by its one-label name with a password,
// must keep such names off the host's resolver; the shared Grafana must start
// with every profile, pin each plugin it installs, read each file its
// provisioning, in plain block YAML, names, into secureJsonData, but the
// Grafana Cloud datasource's URL and
// user, which aren't secret, from its own folder of the secrets volume, and
// only one make-secrets.sh always makes, be the one service to read the
// Grafana Cloud datasource's settings, set none of volumes_from, pid, ipc and
// network_mode, nor a key grafanaServiceKeys leaves out, name only the
// environment variables grafanaEnvironment lists, bind only paths in
// prototypes/grafana, mount exactly what grafanaMounts lists, and run
// grafana/sync-viewer.sh, bound read-only, as its entrypoint, healthy only
// once the viewer account it makes signs in; and, so the token goes only to
// the URL set, the Grafana Cloud datasource must be a prometheus one, with
// proxy access and only the keys cloudDatasourceKeys lists. ClickHouse must
// open and publish one port, in TLS, and each client's config must dial that,
// check the certificate, and trust the local CA alone. The secrets
// service, which makes the secrets, must run secrets/make-secrets.sh, bound
// read-only, on Grafana's image, as root, with no network, with the whole
// secrets volume, writable, as its one volume, and set only the keys
// secretsServiceKeys lists, and the certs service, which makes ClickHouse's
// certificate and its CA, secrets/make-certs.sh, on ClickHouse's image,
// otherwise alike, with certsServiceKeys. Every other service may set only
// the keys otherServiceKeys lists, those postgres, clickhouse, prometheus, collector,
// kafka and kafka-setup set today, the one command serviceCommands allows it,
// prometheus's alone, and the one entrypoint serviceEntrypoints allows it,
// clickhouse's, kafka's and kafka-setup's alone, each checked to share
// nothing with Grafana, depend on nothing but the secrets service's
// finishing, the certs service's, for those certsReaders lists, and, for
// kafka-setup alone, clickhouse's and kafka's being healthy, as
// healthyDependencies says, and join only Compose's default network, with
// nothing under it; mount only volumes, none of them Grafana's by its Docker name
// and, of the secrets volume, only its own folder, read-only, and binds,
// read-only and in its own profile's folder, prototypes/<profile>, each mount
// holding only the keys mountKeys lists. Each service mounting the secrets
// volume, Grafana included, mounts its own folder, read-only, at
// /run/secrets. The top-level volumes, secrets, configs and networks may hold
// only the keys topLevelKeys lists, but the secrets volume, external and
// named ${COMPOSE_PROJECT_NAME}-secrets alone. No service may mount anything
// with a variable in its source, as the file writes it, or in its target,
// which Compose reads before it parses the mount and resolves its path, and
// a secret's or a config's file, as the file
// writes it, may name a variable only as one whole ${NAME:-default} whose
// default holds no $ and no .. element. compose.google.yaml, the optional
// Google sign-in overlay, may change nothing but the shared Grafana's
// environment, where it adds only googleoverlay_test.go's googleSettings and
// sets the cookies' SameSite to lax, each pinned, and compose.yaml with it
// follows every rule above. Unchecked: the rules compare path
// text, so they follow no symlink, and a link in a prototype's folder can
// lead anywhere, Grafana's folder included, but in the local Prometheus's
// folder and in Grafana's provisioning and dashboards folders, each at any
// depth, the folder itself included, where the rules refuse any entry that's
// neither a regular file nor a folder; a variable in a short-syntax
// mount's mode, as in :ro,${MODE-rw}, Compose's model drops, holding
// read_only, so the rules can't see it; and of what a key the lists allow
// holds, only what the other rules check.
package prototypes

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode"

	"github.com/greenm0nk/telemetry/prototypes/secrets"
)

// writeFile writes contents to name in dir, and returns its path.
func writeFile(t *testing.T, dir, name, contents string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
	return path
}

// readFile returns the contents of the file at path: one in the test's own
// temporary directory, or one of this package's file constants.
func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path) //nolint:gosec // G304: the path is in the test's own temporary directory, or a file in the repository this package names.
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(b)
}

// composeFile is the prototypes' Compose file, in this package's directory.
const composeFile = "compose.yaml"

// sharedService is the service every prototype's profile shares. Compose's
// model must hold it, so a Compose that leaves out services with profiles
// can't pass the rules by giving them nothing to check.
const sharedService = "grafana"

// composeModel is what the test reads of Compose's model of a Compose file,
// as docker compose config --format json prints it. Every string is as
// written, ${...} and all, since the test asks Compose not to interpolate,
// but for a relative path, such as a bind's source, which Compose still joins
// to the file's folder and cleans, so a .. after a variable cancels it,
// unless the test asks Compose not to resolve paths too.
type composeModel struct {
	// Name is the project's name, as Compose named it: from the file's
	// top-level name:, or else from the project's folder.
	Name     string                    `json:"name"`
	Services map[string]composeService `json:"services"`
	Secrets  map[string]composeSource  `json:"secrets"`
	Configs  map[string]composeSource  `json:"configs"`
	Volumes  map[string]composeVolume  `json:"volumes"`
	// raw is the whole model, decoded a second time, for the rule that reads
	// every string in it.
	raw map[string]any
}

// composeService is what the test reads of one service in Compose's model.
type composeService struct {
	Profiles    []string           `json:"profiles"`
	Image       string             `json:"image"`
	PullPolicy  string             `json:"pull_policy"`
	Ports       []composePort      `json:"ports"`
	NetworkMode string             `json:"network_mode"`
	Logging     composeLogging     `json:"logging"`
	Environment composeEnvironment `json:"environment"`
	DNSOpt      []string           `json:"dns_opt"`
	DNSSearch   composeStrings     `json:"dns_search"`
	// User is the user the service runs as, and Entrypoint what it runs, as
	// written: Compose's model holds a string entrypoint as a list of one.
	User       string         `json:"user"`
	Entrypoint composeStrings `json:"entrypoint"`
	// Healthcheck is the service's health check: Test is what it runs.
	Healthcheck struct {
		Test composeStrings `json:"test"`
	} `json:"healthcheck"`
	// VolumesFrom names each service or container whose volumes the service
	// mounts, as written: a service's name or container:name, then :ro or :rw.
	VolumesFrom []string `json:"volumes_from"`
	// Volumes are the volumes the service mounts, in the long syntax, which
	// Compose's model holds whichever syntax the file wrote.
	Volumes []composeServiceVolume `json:"volumes"`
	// PID and IPC name the process and IPC namespaces the service joins, if
	// set, such as host, service:name or container:name.
	PID string `json:"pid"`
	IPC string `json:"ipc"`
	// EnvFile is set when the service reads variables from a file.
	EnvFile any `json:"env_file"`
	// raw is the whole service, decoded a second time, for the rule that
	// reads every string in it.
	raw any
}

// UnmarshalJSON decodes the fields s reads, and the whole service again as
// raw.
func (s *composeService) UnmarshalJSON(data []byte) error {
	// fields has composeService's fields but not this method, which it would
	// call again.
	type fields composeService
	if err := json.Unmarshal(data, (*fields)(s)); err != nil {
		return err
	}
	return json.Unmarshal(data, &s.raw)
}

// composeEnvironment is a service's environment, by name. A value is as
// written; a variable named without one is nil, which Compose takes from the
// shell it runs in, or leaves unset.
type composeEnvironment map[string]*string

// UnmarshalJSON decodes an environment in either of Compose's forms: a list
// of NAME=value or a bare NAME, or a map whose values are each a string, a
// number, a boolean or null.
func (e *composeEnvironment) UnmarshalJSON(data []byte) error {
	var list []string
	if err := json.Unmarshal(data, &list); err == nil {
		*e = environmentOfList(list)
		return nil
	}
	var values map[string]any
	if err := json.Unmarshal(data, &values); err != nil {
		return fmt.Errorf("environment is neither a list of strings nor a map: %w", err)
	}
	env := make(composeEnvironment, len(values))
	for name, value := range values {
		if value == nil {
			env[name] = nil
			continue
		}
		text, ok := scalarText(value)
		if !ok {
			return fmt.Errorf("environment variable %s is a %T, want a string, a number, a boolean or null", name, value)
		}
		env[name] = &text
	}
	*e = env
	return nil
}

// environmentOfList returns the environment list holds, each item NAME=value
// or a bare NAME.
func environmentOfList(list []string) composeEnvironment {
	env := make(composeEnvironment, len(list))
	for _, item := range list {
		name, value, found := strings.Cut(item, "=")
		if !found {
			env[name] = nil
			continue
		}
		env[name] = &value
	}
	return env
}

// scalarText returns v, a decoded JSON scalar, as Compose's YAML wrote it,
// and whether it's a string, a number or a boolean.
func scalarText(v any) (string, bool) {
	switch v := v.(type) {
	case string:
		return v, true
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64), true
	case bool:
		return strconv.FormatBool(v), true
	}
	return "", false
}

// composeStrings is a value Compose keeps as written, one string or a list of
// them, such as dns_search.
type composeStrings []string

// UnmarshalJSON decodes a string as a list of one, or a list of strings.
func (s *composeStrings) UnmarshalJSON(data []byte) error {
	var one string
	if err := json.Unmarshal(data, &one); err == nil {
		*s = composeStrings{one}
		return nil
	}
	var list []string
	if err := json.Unmarshal(data, &list); err != nil {
		return fmt.Errorf("neither a string nor a list of strings: %w", err)
	}
	*s = list
	return nil
}

// composePort is a port a service publishes, as Published on the host. HostIP
// is empty when the port is published on every interface.
type composePort struct {
	HostIP    string `json:"host_ip"`
	Published string `json:"published"`
	Target    int    `json:"target"`
}

// composeLogging is a service's logging driver and its options, each a
// string or, written unquoted, a number.
type composeLogging struct {
	Driver  string         `json:"driver"`
	Options map[string]any `json:"options"`
}

// capped reports whether l is the json-file driver keeping at most three
// files of 10 MB.
func (l composeLogging) capped() bool {
	return l.Driver == "json-file" && l.option("max-size") == "10m" && l.option("max-file") == "3"
}

// option returns l's option name as text, or "" if it isn't set to a
// scalar.
func (l composeLogging) option(name string) string {
	text, _ := scalarText(l.Options[name])
	return text
}

// composeSource is a top-level secret or config. Environment, if set, names
// the variable Compose reads it from; File, if set, is the file Compose
// mounts, as written after the project's folder, ${...} and all, but
// cleaned, as composeModel says.
type composeSource struct {
	Environment string `json:"environment"`
	File        string `json:"file"`
}

// composeVolume is a top-level volume. Name is the Docker volume it is, which
// Compose's model sets to <project>_<key> unless the volume's name: sets
// another, as an external volume's may.
type composeVolume struct {
	Name string `json:"name"`
}

// composeServiceVolume is a volume a service mounts, at the path Target in
// its containers. Type volume is a named or an anonymous volume, whose Source
// is as written: the named one's key among the top-level volumes, empty for
// an anonymous one, or, written as a variable such as ${V:-grafana-data},
// neither, since the test asks Compose not to interpolate. Type bind's Source
// is a path on the host, which Compose makes absolute, as composeModel says,
// unless asked not to resolve paths; another type's is no volume's. ReadOnly
// is set by :ro in the short syntax, and by read_only: true in the long one.
// A volume's Subpath is the folder of the volume it mounts, or "" for the
// whole volume.
type composeServiceVolume struct {
	Type     string `json:"type"`
	Source   string `json:"source"`
	Target   string `json:"target"`
	ReadOnly bool   `json:"read_only"`
	Volume   struct {
		Subpath string `json:"subpath"`
	} `json:"volume"`
}

// runDocker runs docker, at path, with args and secrets.DockerEnv's
// environment, the variables docker needs copied from the test's own by
// name, in a new empty folder, and returns what it printed, or an error
// holding what it printed as an error. Compose reads a .env in its working
// folder for its own COMPOSE_* settings, so one in the package's folder or
// the repository's root stays unread. docker compose config needs nothing
// else: the test gives docker's path, and config doesn't contact the engine.
func runDocker(t *testing.T, docker string, args ...string) ([]byte, error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), docker, args...) //nolint:gosec // G204: docker is the one on PATH, with the test's own arguments.
	cmd.Dir = t.TempDir()
	cmd.Env = secrets.DockerEnv(os.LookupEnv)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("%w, stderr %q", err, stderr.String())
	}
	return stdout.Bytes(), nil
}

// dockerCompose returns the path of docker, failing the test if there's none
// on PATH or it has no Docker Compose plugin: CI's runner has both, and a
// check that can't run mustn't pass.
func dockerCompose(t *testing.T) string {
	t.Helper()
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatalf("no docker on PATH: %v; this test runs docker compose config, so it needs the Docker CLI with Docker Compose 5.7.0 or later", err)
	}
	if _, err := runDocker(t, docker, "compose", "version"); err != nil {
		t.Fatalf("docker at %s has no Docker Compose plugin, 5.7.0 or later, which this test runs: docker compose version: %v", docker, err)
	}
	return docker
}

// composeModelOf returns Compose's own model of path, a Compose file, with
// every profile's services, its project in projectDir, from which Compose
// resolves relative paths and names the project, adding extra, if any, to
// config's flags, such as --no-path-resolution. Compose leaves its variables
// as written, and reads no env file but an empty one, so no .env is read.
func composeModelOf(t *testing.T, projectDir, path string, extra ...string) composeModel {
	t.Helper()
	return composeFilesModel(t, projectDir, []string{path}, extra...)
}

// composeFilesModel returns Compose's own model of files, Compose files that
// Compose merges in order, each a -f before config, which takes none after
// it, as composeModelOf returns one file's.
func composeFilesModel(t *testing.T, projectDir string, files []string, extra ...string) composeModel {
	t.Helper()
	docker := dockerCompose(t)
	emptyEnv := writeFile(t, t.TempDir(), "empty.env", "")
	args := []string{"compose", "--project-directory", projectDir}
	for _, file := range files {
		args = append(args, "-f", file)
	}
	args = append(args, "--env-file", emptyEnv, "--profile", "*", "config", "--no-interpolate", "--format", "json")
	out, err := runDocker(t, docker, append(args, extra...)...)
	if err != nil {
		t.Fatalf("docker compose config on %q: %v", files, err)
	}
	return decodeModel(t, out)
}

// decodeModel returns the model data holds, Compose's model as JSON.
func decodeModel(t *testing.T, data []byte) composeModel {
	t.Helper()
	var model composeModel
	if err := json.Unmarshal(data, &model); err != nil {
		t.Fatalf("decode Compose's model: %v", err)
	}
	if err := json.Unmarshal(data, &model.raw); err != nil {
		t.Fatalf("decode Compose's model a second time, whole: %v", err)
	}
	return model
}

// composeProblems returns what's wrong with model: no services at all, no
// shared service, each service's problems, by service name, then the
// problems of the rest of the model.
func composeProblems(model composeModel) []string {
	if len(model.Services) == 0 {
		return []string{"Compose's model has no services, want every prototype's"}
	}
	var problems []string
	if _, ok := model.Services[sharedService]; !ok {
		problems = append(problems, fmt.Sprintf("Compose's model has no %s service, which every prototype shares: was it left out with the services that have profiles?", sharedService))
	}
	for _, name := range slices.Sorted(maps.Keys(model.Services)) {
		problems = append(problems, serviceProblems(name, model.Services[name])...)
	}
	return append(problems, topLevelProblems(model)...)
}

// secretSuffixes end the name of each variable that would hold a secret: a
// password, or a key, such as Grafana's secret_key, a client's secret or an
// API's key; secretNames are such variables whatever their suffix, such as
// libpq's PGPASSWORD. No service holds one in its environment, where docker
// inspect shows it, and Compose reads none: each service reads its secrets
// from files in its own folder of the secrets volume, which make-secrets.sh
// fills, and which compose.yaml mounts at secretsMount. Neither matches a
// *_FILE setting, which names a file. A token, whose variable's name ends in
// _TOKEN, has rules of its own, tokenProblems'.
var (
	secretSuffixes = []string{"_PASSWORD", "_SECRET_KEY", "_CLIENT_SECRET", "_SECRET_ACCESS_KEY", "_API_KEY"}
	secretNames    = []string{"PGPASSWORD"}
)

// isSecret reports whether name, a variable's, is one of secretNames or ends
// in one of secretSuffixes.
func isSecret(name string) bool {
	return slices.Contains(secretNames, name) ||
		slices.ContainsFunc(secretSuffixes, func(suffix string) bool { return strings.HasSuffix(name, suffix) })
}

// topLevelProblems returns what's wrong with model outside its services: a
// secret or a config read from a secret's variable, and, in each top-level
// key but services, each read of one.
func topLevelProblems(model composeModel) []string {
	problems := sourceProblems("secret", model.Secrets)
	problems = append(problems, sourceProblems("config", model.Configs)...)
	for _, key := range slices.Sorted(maps.Keys(model.raw)) {
		if key != "services" {
			problems = append(problems, referenceProblems("top-level "+key, "", model.raw[key])...)
		}
	}
	return problems
}

// sourceProblems returns a problem for each of sources, secrets or configs by
// name as kind says, that Compose reads from a variable that holds a secret,
// as isSecret reads its name.
func sourceProblems(kind string, sources map[string]composeSource) []string {
	var problems []string
	for _, name := range slices.Sorted(maps.Keys(sources)) {
		if variable := sources[name].Environment; isSecret(variable) {
			problems = append(problems, fmt.Sprintf("%s %s is read from %s, want no secret in a variable: each is made inside Docker, into the secrets volume", kind, name, variable))
		}
	}
	return problems
}

// pinnedImage is an image named by tag and digest, <name>:<tag>@sha256:<digest>.
var pinnedImage = regexp.MustCompile(`^[^\s@]+:\w[\w.-]*@sha256:[0-9a-f]{64}$`)

// serviceProblems returns what's wrong with s, the service name: it needs a
// profile, an image named by tag and digest, pull_policy never, only ports on
// 127.0.0.1, not the host's network, a capped log, no env_file, no secret in
// its environment or read anywhere, and each *_FILE setting in its own
// folder of the secrets volume.
func serviceProblems(name string, s composeService) []string {
	var problems []string
	if len(s.Profiles) == 0 {
		problems = append(problems, fmt.Sprintf("service %s has no profiles, want at least one, so it starts only with its prototypes", name))
	}
	if !pinnedImage.MatchString(s.Image) {
		problems = append(problems, fmt.Sprintf("service %s image %q, want <name>:<tag>@sha256:<64 hex digits>, so the image that runs is the one scanned", name, s.Image))
	}
	if s.PullPolicy != "never" {
		problems = append(problems, fmt.Sprintf("service %s pull_policy %q, want never, so Compose pulls nothing behind the scan", name, s.PullPolicy))
	}
	if s.NetworkMode == "host" {
		problems = append(problems, fmt.Sprintf("service %s uses the host's network, which publishes every port on every interface", name))
	}
	if !s.Logging.capped() {
		problems = append(problems, fmt.Sprintf("service %s logging driver %q options %v, want driver json-file with options max-size 10m and max-file 3, so its log on the host's disk stays capped", name, s.Logging.Driver, s.Logging.Options))
	}
	for _, port := range s.Ports {
		if port.HostIP != "127.0.0.1" {
			problems = append(problems, fmt.Sprintf("service %s publishes container port %d on host address %q, want 127.0.0.1 only", name, port.Target, port.HostIP))
		}
	}
	if s.EnvFile != nil {
		problems = append(problems, fmt.Sprintf("service %s has env_file, which passes each variable a file sets, a secret's included, into the container's environment, want none", name))
	}
	problems = append(problems, secretEnvironmentProblems(name, s.Environment)...)
	problems = append(problems, fileSettingProblems(name, s)...)
	return append(problems, referenceProblems("service "+name, "", s.raw)...)
}

// secretEnvironmentProblems returns a problem for each variable env, the
// service name's environment, names that holds a secret, as isSecret reads
// its name, whatever its value, which no problem repeats, but one whose whole
// value reads a file through Grafana's $__file{}, as isFileRead finds it,
// which holds no secret, and whose file fileSettingProblems checks: with a
// value, the secret is in the container's environment and docker inspect,
// and with none, Compose passes it from its shell.
func secretEnvironmentProblems(name string, env composeEnvironment) []string {
	var problems []string
	for _, key := range slices.Sorted(maps.Keys(env)) {
		if isSecret(key) && !isFileRead(env[key]) {
			problems = append(problems, fmt.Sprintf("service %s sets %s in its environment, where docker inspect shows it, want it in a file in its own folder of the secrets volume, read through a *_FILE setting or Grafana's $__file{}", name, key))
		}
	}
	return problems
}

// settingFileReads returns the path of each file value, a setting's as
// Compose's model holds it, its variables as written, reads through Grafana's
// $__file{}, as fileRead finds them, or none if it has no value. Compose's
// model holds such a read as $$__file{<path>}, whose $$ Compose passes on as
// the one $ Grafana reads; Grafana reads the file as it loads its settings.
func settingFileReads(value *string) []string {
	if value == nil {
		return nil
	}
	var paths []string
	for _, m := range fileRead.FindAllStringSubmatch(*value, -1) {
		paths = append(paths, m[1])
	}
	return paths
}

// isFileRead reports whether value, a setting's as Compose's model holds it,
// is one read through $__file{}, $$__file{<path>}, and nothing else.
func isFileRead(value *string) bool {
	paths := settingFileReads(value)
	return len(paths) == 1 && *value == "$$__file{"+paths[0]+"}"
}

// fileSettingProblems returns a problem for each variable that s, the service
// name, sets in its environment whose name ends in _FILE, as an image's
// *_FILE settings and Grafana's *__FILE ones do, unless s mounts its own
// folder of the secrets volume at secretsMount, and the variable names a file
// in that folder, written out: one anywhere else could be a file the service
// mustn't read, or hold no secret, and one Compose takes from its shell, or
// with a variable in it, could be either. Then, held to the same rule, a
// problem for each file a variable reads through Grafana's $__file{}, as
// settingFileReads finds them, whatever its name.
func fileSettingProblems(name string, s composeService) []string {
	mounted := mountsOwnSecrets(name, s)
	var problems []string
	for _, key := range slices.Sorted(maps.Keys(s.Environment)) {
		value := s.Environment[key]
		if strings.HasSuffix(key, "_FILE") && (!mounted || !inSecretsMount(value)) {
			problems = append(problems, fmt.Sprintf("service %s sets %s to %s, want a file in %s, where the service mounts its own folder of the secrets volume, written out, so it reads only its own secrets", name, key, settingText(value), secretsMount))
		}
		for _, file := range settingFileReads(value) {
			if !mounted || !inSecretsMount(&file) {
				problems = append(problems, fmt.Sprintf("service %s reads %s through $__file{} in %s, want a file in %s, where the service mounts its own folder of the secrets volume, written out, so it reads only its own secrets", name, file, key, secretsMount))
			}
		}
	}
	return problems
}

// mountsOwnSecrets reports whether s, the service name, mounts its own
// folder of the secrets volume, the one named for it, at secretsMount.
func mountsOwnSecrets(name string, s composeService) bool {
	return slices.ContainsFunc(s.Volumes, func(v composeServiceVolume) bool {
		return v.Type == "volume" && v.Source == secretsVolume && v.Volume.Subpath == name && v.Target == secretsMount
	})
}

// inSecretsMount reports whether value, a setting's, names a file directly in
// secretsMount, written out: with no variable and no . or .. element.
func inSecretsMount(value *string) bool {
	if value == nil || strings.Contains(*value, "$") {
		return false
	}
	return path.Clean(*value) == *value && path.Dir(*value) == secretsMount
}

// settingText returns value, a setting's, as a problem shows it.
func settingText(value *string) string {
	if value == nil {
		return "no value, which Compose takes from its shell"
	}
	return strconv.Quote(*value)
}

// referenceProblems returns a problem for each variable holding a secret, as
// isSecret reads its name, that v, a part of Compose's model at path within
// owner, such as a service, refers to anywhere: in each string it holds, at
// any depth.
func referenceProblems(owner, path string, v any) []string {
	var problems []string
	visitStrings(path, v, func(at, value string) {
		for _, secret := range secretReferences(value) {
			problems = append(problems, fmt.Sprintf("%s reads %s at %s, want no secret read by Compose: each is made inside Docker, into the secrets volume", owner, secret, at))
		}
	})
	return problems
}

// visitStrings calls visit with each string that v, a part of Compose's model
// at path, holds, at any depth, and the path to it.
func visitStrings(path string, v any, visit func(path, value string)) {
	switch v := v.(type) {
	case string:
		visit(path, v)
	case []any:
		for i, item := range v {
			visitStrings(fmt.Sprintf("%s[%d]", path, i), item, visit)
		}
	case map[string]any:
		for _, key := range slices.Sorted(maps.Keys(v)) {
			visitStrings(strings.TrimPrefix(path+"."+key, "."), v[key], visit)
		}
	}
}

// variableName is a Compose variable's name, at the start of a string.
var variableName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*`)

// variableReference is a reference to a variable, and whether it reads it as
// ${NAME:-default}.
type variableReference struct {
	name      string
	defaulted bool
}

// variableReferences returns each reference that value, a string of Compose's
// model as written, makes to a variable whose name ends in suffix, such as
// _TOKEN, or, with an empty suffix, to any variable. $$ is an escaped dollar
// sign, which starts no reference, and a $ with no name after it names no
// variable.
func variableReferences(value, suffix string) []variableReference {
	var refs []variableReference
	rest := value
	for {
		_, after, found := strings.Cut(rest, "$")
		if !found {
			return refs
		}
		if escaped, ok := strings.CutPrefix(after, "$"); ok {
			rest = escaped
			continue
		}
		inner, braced := strings.CutPrefix(after, "{")
		name := variableName.FindString(inner)
		rest = inner[len(name):]
		if name != "" && strings.HasSuffix(name, suffix) {
			refs = append(refs, variableReference{name: name, defaulted: braced && strings.HasPrefix(rest, ":-")})
		}
	}
}

// secretReferences returns the name of each variable holding a secret, as
// isSecret reads its name, that value, a string of Compose's model as
// written, refers to, whatever the form, ${NAME:?message} included.
func secretReferences(value string) []string {
	var names []string
	for _, ref := range variableReferences(value, "") {
		if isSecret(ref.name) {
			names = append(names, ref.name)
		}
	}
	return names
}

// requireProblems fails the test unless problems are one for each of want, in
// order, each holding its want.
func requireProblems(t *testing.T, problems []string, want ...string) {
	t.Helper()
	if len(problems) != len(want) {
		t.Errorf("problems %q, want one holding each of %q", problems, want)
		return
	}
	for i, fragment := range want {
		if !strings.Contains(problems[i], fragment) {
			t.Errorf("problem %q, want it holding %q", problems[i], fragment)
		}
	}
}

// Every service of compose.yaml, as Compose reads it with every profile,
// starts only with a prototype's profile, names its image by tag and digest,
// is never pulled by Compose, publishes each port on 127.0.0.1 only, stays
// off the host's network, caps its log, holds no secret in its environment
// and reads none, and reads each *_FILE setting from its own folder of the
// secrets volume; kafka mounts its data volume where start-kafka.sh's broker
// keeps its log, healthy only once the script's marker is there, as
// kafkaDataAndHealthProblems says; and clickhouse is healthy only once its
// real server takes connections on its network address, as
// clickhouseHealthProblems says, and publishes only its port in TLS, as
// clickhousePortProblems says.
func TestComposeServicesFollowTheRules(t *testing.T) {
	model := prototypesModel(t)
	problems := slices.Concat(composeProblems(model), kafkaDataAndHealthProblems(model.Services[kafkaService]),
		clickhouseHealthProblems(model.Services[clickhouseService]), clickhousePortProblems(model.Services[clickhouseService]))
	for _, problem := range problems {
		t.Error(problem)
	}
}

// prototypesModel returns Compose's own model of compose.yaml, with every
// profile's services, its project in the repository's root, as every
// command in prototypes/README.md runs it, with --project-directory ., so its
// paths resolve as they do there.
func prototypesModel(t *testing.T) composeModel {
	t.Helper()
	root := repositoryRoot(t)
	return composeModelOf(t, root, filepath.Join(root, "prototypes", composeFile))
}

// repositoryRoot returns the repository's root, this package's folder's
// parent.
func repositoryRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("find the repository's root: %v", err)
	}
	return root
}

// testDigest is a well-formed digest, for the rules' tests.
const testDigest = "@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// testImage is an image named by tag and digest, for the rules' tests.
const testImage = "web:1" + testDigest

// cappedLog is the logging every service needs, as Compose's model holds it.
const cappedLog = `"logging": {"driver": "json-file", "options": {"max-file": "3", "max-size": "10m"}}`

// ruleFields are the fields of a service, as Compose's model holds them, that
// break no rule.
const ruleFields = `"profiles": ["a"], "image": "` + testImage + `", "pull_policy": "never", ` + cappedLog

// ownSecrets is a service's mount of its own folder of the secrets volume, as
// Compose's model holds it, for a service named name.
func ownSecrets(name string) string {
	return `{"type": "volume", "source": "secrets", "target": "/run/secrets", "read_only": true, "volume": {"subpath": "` + name + `"}}`
}

// rulesModel is Compose's model, as docker compose config --format json
// prints it, of grafana, which breaks no rule, and then of a service for each
// way to break one, breaking it alone.
var rulesModel = `{"services": {
"grafana": {` + ruleFields + `,
	"ports": [{"host_ip": "127.0.0.1", "mode": "ingress", "protocol": "tcp", "published": "3000", "target": 3000}],
	"environment": {"ESCAPED": "$${B_PASSWORD}", "TOKEN": "${C_TOKEN}", "MESSAGE": "${D:?set it, not $E_TOKEN}",
		"FROM_SHELL": null, "PLAIN": "x", "NUMBER": 1, "FLAG": false, "A_PASSWORD_FILE": "/run/secrets/a", "GF_B__FILE": "/run/secrets/b",
		"PGPASSWORD_FILE": "/run/secrets/c", "D_CLIENT_SECRET_FILE": "/run/secrets/d", "E_SECRET_ACCESS_KEY_FILE": "/run/secrets/e",
		"F_API_KEY_FILE": "/run/secrets/f", "PGPASSWORDS": "x", "XPGPASSWORD": "x", "G_PASSWORD": "$$__file{/run/secrets/g}"},
	"volumes": [` + ownSecrets("grafana") + `],
	"command": ["--password-file", "/run/secrets/a"], "networks": {"default": null}},
"listed": {` + ruleFields + `, "environment": ["PW_FILE=/run/secrets/pw", "FROM_SHELL", "PLAIN=x", "LISTED_PASSWORD"], "volumes": [` + ownSecrets("listed") + `]},
"nullpassword": {` + ruleFields + `, "environment": {"X_PASSWORD": null}},
"literal": {` + ruleFields + `, "environment": {"X_PASSWORD": "changeme"}},
"required": {` + ruleFields + `, "environment": {"X_PASSWORD": "${X_PASSWORD:?set it in prototypes/.env}"}},
"listedempty": {` + ruleFields + `, "environment": ["X_PASSWORD="]},
"key": {` + ruleFields + `, "environment": {"GF_SECURITY_SECRET_KEY": "x"}},
"widened": {` + ruleFields + `, "environment": {"PGPASSWORD": "x", "A_CLIENT_SECRET": "x", "B_SECRET_ACCESS_KEY": "x", "C_API_KEY": "x"}},
"widenedread": {` + ruleFields + `, "command": ["${PGPASSWORD}", "${D_API_KEY:-}"]},
"incommand": {` + ruleFields + `, "command": ["--requirepass", "${X_PASSWORD:?set it}"]},
"inhealthcheck": {` + ruleFields + `, "healthcheck": {"test": ["CMD", "check", "${X_PASSWORD}"]}},
"fromfile": {` + ruleFields + `, "env_file": [{"path": "/x/.env", "required": true}]},
"filesettings": {` + ruleFields + `, "volumes": [` + ownSecrets("filesettings") + `], "environment": {"A_FILE": "/etc/a",
	"B_FILE": "/run/secrets/b/c", "C_FILE": "/run/secrets/../c", "D__FILE": null, "E_FILE": "/run/secrets/${N:-e}", "F_FILE": "/run/secrets/f",
	"G_PASSWORD": "$$__file{/etc/g}", "H_SECRET_KEY": "$$__file{/run/secrets/../h}", "I_PASSWORD": "x$$__file{/run/secrets/i}"}},
"unmounted": {` + ruleFields + `, "environment": {"X_FILE": "/run/secrets/x", "Y_PASSWORD": "$$__file{/run/secrets/y}"}},
"othersfolder": {` + ruleFields + `, "volumes": [` + ownSecrets("grafana") + `], "environment": {"X_FILE": "/run/secrets/x"}},
"elsewhere": {` + ruleFields + `, "volumes": [{"type": "volume", "source": "secrets", "target": "/secrets", "read_only": true, "volume": {"subpath": "elsewhere"}}],
	"environment": {"X_FILE": "/secrets/x"}},
"open": {` + ruleFields + `, "ports": [{"host_ip": "0.0.0.0", "published": "2", "target": 2}]},
"anyaddress": {` + ruleFields + `, "ports": [{"published": "4", "target": 4}]},
"unprofiled": {"image": "` + testImage + `", "pull_policy": "never", ` + cappedLog + `},
"unpinned": {"profiles": ["a"], "image": "web:latest", "pull_policy": "never", ` + cappedLog + `},
"untagged": {"profiles": ["a"], "image": "web` + testDigest + `", "pull_policy": "never", ` + cappedLog + `},
"pulled": {"profiles": ["a"], "image": "` + testImage + `", ` + cappedLog + `},
"host": {` + ruleFields + `, "network_mode": "host"},
"unlogged": {"profiles": ["a"], "image": "` + testImage + `", "pull_policy": "never"},
"locallog": {"profiles": ["a"], "image": "` + testImage + `", "pull_policy": "never", "logging": {"driver": "local", "options": {"max-file": "3", "max-size": "10m"}}},
"largelog": {"profiles": ["a"], "image": "` + testImage + `", "pull_policy": "never", "logging": {"driver": "json-file", "options": {"max-file": "3", "max-size": "100m"}}},
"manylogs": {"profiles": ["a"], "image": "` + testImage + `", "pull_policy": "never", "logging": {"driver": "json-file", "options": {"max-file": "30", "max-size": "10m"}}},
"bare": {` + ruleFields + `, "environment": {"PW": "${X_PASSWORD}"}},
"defaulted": {` + ruleFields + `, "environment": {"PW": "${X_PASSWORD:-local-only}"}},
"unbraced": {` + ruleFields + `, "environment": {"PW": "$X_PASSWORD"}},
"unsetonly": {` + ruleFields + `, "environment": {"PW": "${X_PASSWORD?set it}"}},
"nested": {` + ruleFields + `, "environment": {"PW": "${X_TOKEN:-${X_PASSWORD}}"}}
}}`

// Each rule finds the service that breaks it alone, naming the service, and
// finds nothing in a service that breaks none: an escaped dollar sign, a
// variable that holds no secret, a reference in a message, a value from the
// shell that holds no secret, values that are numbers or booleans, each
// *_FILE or *__FILE setting naming a file in the service's own folder of the
// secrets volume, in either form of environment, and a secret's variable
// whose whole value reads such a file through Grafana's $__file{}, are all
// allowed. A secret's variable in the environment, with a value or without,
// in either form, is a problem, as is one read anywhere in the service,
// required or not, one whose value holds more than a read through $__file{},
// an env_file, and a *_FILE setting, or a read through $__file{}, naming
// anything but a file, written out, in the service's own folder of the
// secrets volume, mounted at /run/secrets.
func TestComposeRulesFindEachProblem(t *testing.T) {
	model := decodeModel(t, []byte(rulesModel))
	want := map[string][]string{
		"grafana":      nil,
		"listed":       {"service listed sets LISTED_PASSWORD in its environment"},
		"nullpassword": {"service nullpassword sets X_PASSWORD in its environment"},
		"literal":      {"service literal sets X_PASSWORD in its environment"},
		"required": {
			"service required sets X_PASSWORD in its environment",
			"service required reads X_PASSWORD at environment.X_PASSWORD,",
		},
		"listedempty": {"service listedempty sets X_PASSWORD in its environment"},
		"key":         {"service key sets GF_SECURITY_SECRET_KEY in its environment"},
		"widened": {
			"service widened sets A_CLIENT_SECRET in its environment",
			"service widened sets B_SECRET_ACCESS_KEY in its environment",
			"service widened sets C_API_KEY in its environment",
			"service widened sets PGPASSWORD in its environment",
		},
		"widenedread":   {"service widenedread reads PGPASSWORD at command[0],", "service widenedread reads D_API_KEY at command[1],"},
		"incommand":     {"service incommand reads X_PASSWORD at command[1],"},
		"inhealthcheck": {"service inhealthcheck reads X_PASSWORD at healthcheck.test[2],"},
		"fromfile":      {"service fromfile has env_file"},
		"filesettings": {
			"service filesettings sets I_PASSWORD in its environment",
			`service filesettings sets A_FILE to "/etc/a", want a file in /run/secrets`,
			`service filesettings sets B_FILE to "/run/secrets/b/c",`,
			`service filesettings sets C_FILE to "/run/secrets/../c",`,
			"service filesettings sets D__FILE to no value,",
			`service filesettings sets E_FILE to "/run/secrets/${N:-e}",`,
			"service filesettings reads /etc/g through $__file{} in G_PASSWORD, want a file in /run/secrets",
			"service filesettings reads /run/secrets/../h through $__file{} in H_SECRET_KEY,",
		},
		"unmounted": {
			`service unmounted sets X_FILE to "/run/secrets/x",`,
			"service unmounted reads /run/secrets/y through $__file{} in Y_PASSWORD,",
		},
		"othersfolder": {`service othersfolder sets X_FILE to "/run/secrets/x",`},
		"elsewhere":    {`service elsewhere sets X_FILE to "/secrets/x",`},
		"open":         {`service open publishes container port 2 on host address "0.0.0.0"`},
		"anyaddress":   {`service anyaddress publishes container port 4 on host address ""`},
		"unprofiled":   {"service unprofiled has no profiles"},
		"unpinned":     {`service unpinned image "web:latest"`},
		"untagged":     {`service untagged image "web@sha256:`},
		"pulled":       {`service pulled pull_policy ""`},
		"host":         {"service host uses the host's network"},
		"unlogged":     {`service unlogged logging driver "" options map[]`},
		"locallog":     {`service locallog logging driver "local"`},
		"largelog":     {"service largelog logging driver \"json-file\" options map[max-file:3 max-size:100m]"},
		"manylogs":     {"service manylogs logging driver \"json-file\" options map[max-file:30 max-size:10m]"},
		"bare":         {"service bare reads X_PASSWORD at environment.PW,"},
		"defaulted":    {"service defaulted reads X_PASSWORD at environment.PW,"},
		"unbraced":     {"service unbraced reads X_PASSWORD at environment.PW,"},
		"unsetonly":    {"service unsetonly reads X_PASSWORD at environment.PW,"},
		"nested":       {"service nested reads X_PASSWORD at environment.PW,"},
	}
	if got, wantNames := slices.Sorted(maps.Keys(model.Services)), slices.Sorted(maps.Keys(want)); !slices.Equal(got, wantNames) {
		t.Fatalf("decoded services %q, want %q", got, wantNames)
	}
	for name, fragments := range want {
		requireProblems(t, serviceProblems(name, model.Services[name]), fragments...)
	}
}

// A model with no services, or without the shared one, is a problem, so a
// Compose that read too little can't pass.
func TestComposeRulesNeedTheServices(t *testing.T) {
	requireProblems(t, composeProblems(decodeModel(t, []byte(`{}`))), "Compose's model has no services")
	requireProblems(t, composeProblems(decodeModel(t, []byte(`{"services": {"web": {`+ruleFields+`}}}`))), "Compose's model has no grafana service")
}

// topLevelModel is Compose's model of grafana, which breaks no rule, and of
// a secret and a config each read from a secret's variable, a secret read
// from a token's, which tokenProblems checks, and volumes whose driver
// options read a password, unrequired and required.
const topLevelModel = `{"services": {"grafana": {` + ruleFields + `}},
"secrets": {"fromenv": {"environment": "S_PASSWORD", "name": "p_fromenv"}, "token": {"environment": "S_TOKEN"}},
"configs": {"cfgenv": {"environment": "C_SECRET_KEY", "name": "p_cfgenv"}},
"volumes": {"share": {"driver_opts": {"o": "username=u,password=${V_PASSWORD}", "type": "cifs"}, "name": "p_share"},
	"required": {"driver_opts": {"o": "password=${W_PASSWORD:?set it}"}, "name": "p_required"}},
"name": "p"}`

// Outside the services, a secret or a config read from a secret's variable
// is a problem, naming it and the variable, as is a secret read anywhere else
// in the model, required or not.
func TestComposeRulesFindSecretsOutsideServices(t *testing.T) {
	requireProblems(t, composeProblems(decodeModel(t, []byte(topLevelModel))),
		"secret fromenv is read from S_PASSWORD",
		"config cfgenv is read from C_SECRET_KEY",
		"top-level volumes reads W_PASSWORD at required.driver_opts.o,",
		"top-level volumes reads V_PASSWORD at share.driver_opts.o,",
	)
}

// tokenProblems returns a problem for each secret or config of model read
// from a token's variable, one whose name ends in _TOKEN, then for each
// token's variable a service's environment names, then for each reference
// anywhere in model to a token's variable, whatever the form. Unlike a
// password, which make-secrets.sh makes, a token is set by hand, into
// Grafana's folder of the secrets volume: read through a variable, it would
// be in .env or a shell, and in a service's environment, docker inspect or
// Compose's config. The rules for secrets, which secretSuffixes names, don't
// see it, so these find it, a reference read as ${NAME:-default} included.
func tokenProblems(model composeModel) []string {
	problems := tokenSourceProblems("secret", model.Secrets)
	problems = append(problems, tokenSourceProblems("config", model.Configs)...)
	for _, name := range slices.Sorted(maps.Keys(model.Services)) {
		problems = append(problems, tokenEnvironmentProblems(name, model.Services[name].Environment)...)
	}
	visitStrings("", model.raw, func(at, value string) {
		for _, ref := range variableReferences(value, "_TOKEN") {
			problems = append(problems, fmt.Sprintf("Compose's model reads %s at %s, want each token in Grafana's folder of the secrets volume, never in a variable", ref.name, at))
		}
	})
	return problems
}

// tokenSourceProblems returns a problem for each of sources, secrets or
// configs by name as kind says, that Compose reads from a token's variable.
func tokenSourceProblems(kind string, sources map[string]composeSource) []string {
	var problems []string
	for _, name := range slices.Sorted(maps.Keys(sources)) {
		if variable := sources[name].Environment; strings.HasSuffix(variable, "_TOKEN") {
			problems = append(problems, fmt.Sprintf("%s %s is read from %s, want each token in Grafana's folder of the secrets volume, never in a variable", kind, name, variable))
		}
	}
	return problems
}

// tokenEnvironmentProblems returns a problem for each variable whose name
// ends in _TOKEN that env, the service name's environment, names, whatever
// its value, which the reference rule never sees when there's none: named
// with no value, Compose passes the token from its shell, and with one, the
// token is in the container's environment and docker inspect.
func tokenEnvironmentProblems(name string, env composeEnvironment) []string {
	var problems []string
	for _, key := range slices.Sorted(maps.Keys(env)) {
		if strings.HasSuffix(key, "_TOKEN") {
			problems = append(problems, fmt.Sprintf("service %s passes %s in its environment, want each token in Grafana's folder of the secrets volume, never in a variable", name, key))
		}
	}
	return problems
}

// compose.yaml reads no token from a variable, so no token is in .env, a
// service's environment, docker inspect or Compose's config.
func TestComposeReadsNoTokenFromAVariable(t *testing.T) {
	for _, problem := range tokenProblems(prototypesModel(t)) {
		t.Error(problem)
	}
}

// tokenModel is Compose's model of a service reading a token in its
// environment and another in its command, naming one in its environment with
// no value and setting another there to a value, beside an escaped reference
// and a variable naming a token's file, read in a value and named in the
// environment, of a secret and a config each read from a token's variable,
// and of a secret read from a token's file.
//
//nolint:gosec // G101: Compose's model naming variables, with no token in it.
const tokenModel = `{"services": {"grafana": {
	"environment": {"T": "${A_TOKEN:-}", "ESCAPED": "$${B_TOKEN}", "TOKEN_AT": "${C_TOKEN_FILE:-x}", "C_TOKEN_FILE": "${C_TOKEN_FILE:-x}",
		"G_TOKEN": null, "H_TOKEN": "x"},
	"command": ["--token", "$D_TOKEN"]}},
"secrets": {"fromenv": {"environment": "E_TOKEN"}, "fromfile": {"file": "/p/${C_TOKEN_FILE:-./none}"}},
"configs": {"cfgenv": {"environment": "F_TOKEN"}}}`

// The token rule finds a secret and a config read from a token's variable, a
// token's variable a service's environment names, with a value or without,
// and a token read anywhere else, naming where; an escaped reference and a
// variable naming a token's file, read or named in the environment, pass.
func TestTokenRuleFindsEachTokenVariable(t *testing.T) {
	requireProblems(t, tokenProblems(decodeModel(t, []byte(tokenModel))),
		"secret fromenv is read from E_TOKEN",
		"config cfgenv is read from F_TOKEN",
		"service grafana passes G_TOKEN in its environment",
		"service grafana passes H_TOKEN in its environment",
		"reads D_TOKEN at services.grafana.command[1],",
		"reads A_TOKEN at services.grafana.environment.T,",
	)
}

// composeProjectName is the one variable compose.yaml may read anywhere:
// Compose sets it itself, from -p, from the variable or from the project's
// folder, so it is never unset, holds no secret, and needs no default.
const composeProjectName = "COMPOSE_PROJECT_NAME"

// postgresPort is the one other variable compose.yaml may read, and only as
// the whole of postgresPortAt, the host port postgres is published on, so the
// profile starts where 5432 is taken. It holds no secret, and can't move the
// address: host_ip is a key of its own, which must be 127.0.0.1, written out.
const (
	postgresPortAt = "services.postgres.ports[0].published"
	postgresPort   = "${TELEMETRY_PG_PORT:-5432}"
)

// optionalSettingProblems returns a problem for each reference anywhere in
// model to a setting, a variable that holds no secret, as isSecret reads its
// name, read any way but ${NAME:-default}, an empty default allowed, but
// COMPOSE_PROJECT_NAME. A setting is optional, so every profile must start
// with no .env and nothing set in the shell: ${NAME:?message} and
// ${NAME?message} stop Compose without it; $NAME and ${NAME} make Compose
// warn of it; and ${NAME-default} reads an empty NAME= line as empty, rather
// than take its default. A secret's variable, read at all, is the secret
// rules' problem, and any setting but postgresPort variableProblems'.
func optionalSettingProblems(model composeModel) []string {
	var problems []string
	visitStrings("", model.raw, func(at, value string) {
		for _, ref := range variableReferences(value, "") {
			// Compose always sets it, so it needs no default.
			if ref.name == composeProjectName {
				continue
			}
			if !isSecret(ref.name) && !ref.defaulted {
				problems = append(problems, fmt.Sprintf("Compose's model reads %s at %s, want ${%s:-default}, an empty default allowed, so every profile starts without the setting", ref.name, at, ref.name))
			}
		}
	})
	return problems
}

// compose.yaml reads each setting, each variable but a secret's, as
// ${NAME:-default}, so every profile starts without it.
func TestComposeKeepsEachSettingOptional(t *testing.T) {
	for _, problem := range optionalSettingProblems(prototypesModel(t)) {
		t.Error(problem)
	}
}

// settingModel is Compose's model of a secret's file read with no default,
// and of a service reading settings each way but ${NAME:-default}, $U2:-x
// among them, which Compose reads as $U2 then the text :-x, then one that
// way, one with an empty default, a password and a key, which the secret
// rules check, an escaped reference, dollar signs with no name after them,
// and COMPOSE_PROJECT_NAME with no default, and of a volume named with it.
const settingModel = `{"services": {"grafana": {"environment": {
	"REQUIRED": "${R:?set it}", "UNSET_ONLY": "${Q?set it}", "BRACED": "${B}", "BARE": "$U", "DASH": "${D-x}", "UNBRACED": "$U2:-x",
	"DEFAULTED": "${O:-x}", "EMPTY": "${E:-}", "PASSWORD": "${P_PASSWORD:?set it}", "KEY": "${K_SECRET_KEY}", "ESCAPED": "$${N}", "COST": "$5 ${} grep -q 'ok$'",
	"PROJECT": "${COMPOSE_PROJECT_NAME}-x"}}},
"secrets": {"cloud": {"file": "/p/${F_FILE?set it}"}},
"volumes": {"secrets": {"external": true, "name": "${COMPOSE_PROJECT_NAME}-secrets"}}}`

// The optional-setting rule finds each setting read any way but
// ${NAME:-default}, naming where; ${NAME-default}, with no colon, and
// $NAME:-default, with no braces, are among them. ${NAME:-default}, an empty
// default, a password, a key, an escaped reference, a $ with no name after
// it, and COMPOSE_PROJECT_NAME, which Compose always sets, pass.
func TestOptionalSettingRuleFindsEachProblem(t *testing.T) {
	requireProblems(t, optionalSettingProblems(decodeModel(t, []byte(settingModel))),
		"reads F_FILE at secrets.cloud.file,",
		"reads U at services.grafana.environment.BARE,",
		"reads B at services.grafana.environment.BRACED,",
		"reads D at services.grafana.environment.DASH,",
		"reads R at services.grafana.environment.REQUIRED,",
		"reads U2 at services.grafana.environment.UNBRACED,",
		"reads Q at services.grafana.environment.UNSET_ONLY,",
	)
}

// serviceRules are the lines of a service in a Compose file that break no
// rule.
const serviceRules = `
    profiles: [a]
    image: ` + testImage + `
    pull_policy: never
    logging:
      driver: json-file
      options:
        max-size: "10m"
        max-file: "3"`

// shapesCompose publishes a port on every interface in three ways a reader
// of the file's lines can miss: in a sequence written at its key's indent, in
// a service whose name line has a comment, and through a merge key from an
// extension's anchor. It reads passwords in two ways the secret rules must
// see as Compose writes them: a bare name in a list-form environment, beside
// a required reference, and a reference in a command. It passes a token as a
// bare name in that list too, which holds no $ for the token rule's reference
// walk to see. It reads a *_FILE setting from its own folder of a volume,
// mounted in the long syntax, which breaks no rule. And it writes a log's
// options and environment values unquoted, which Compose keeps as numbers and
// booleans, and which break no rule.
const shapesCompose = `name: shapes

x-open: &open
  ports:
    - "0.0.0.0:9:9"

services:
  grafana:` + serviceRules + `
  indentless:` + serviceRules + `
    ports:
    - "0.0.0.0:3:3"
  commented: # A comment.` + serviceRules + `
    ports:
      - "0.0.0.0:1:1"
  merged:
    <<: *open` + serviceRules + `
  listed:` + serviceRules + `
    environment:
      - PW=${A_PASSWORD:?set it}
      - LISTED_PASSWORD
      - LISTED_TOKEN
  incommand:` + serviceRules + `
    command: ["--requirepass", "${X_PASSWORD}"]
  filed:` + serviceRules + `
    environment:
      X_FILE: /run/secrets/x
    volumes:
      - type: volume
        source: secrets
        target: /run/secrets
        read_only: true
        volume:
          subpath: filed
  unquoted:
    profiles: [a]
    image: ` + testImage + `
    pull_policy: never
    logging:
      driver: json-file
      options:
        max-size: 10m
        max-file: 3
    environment:
      NUMBER: 1
      FLAG: false

volumes:
  secrets:
`

// The rules see what Compose sees, whatever the file's layout: each port the
// shapes publish on every interface is found, in its service, as are the
// password named with no value, the one read required beside it and the one
// read in a command, and the token passed by name, and the *_FILE setting in
// the service's own folder and the unquoted values decode and pass.
func TestComposeRulesSeeWhatComposeReads(t *testing.T) {
	dir := t.TempDir()
	model := composeModelOf(t, dir, writeFile(t, dir, "compose.yaml", shapesCompose))
	requireProblems(t, composeProblems(model),
		`service commented publishes container port 1 on host address "0.0.0.0"`,
		"service incommand reads X_PASSWORD at command[1],",
		`service indentless publishes container port 3 on host address "0.0.0.0"`,
		"service listed sets LISTED_PASSWORD in its environment",
		"service listed reads A_PASSWORD at environment[0],",
		`service merged publishes container port 9 on host address "0.0.0.0"`,
	)
	requireProblems(t, tokenProblems(model), "service listed passes LISTED_TOKEN in its environment")
}

// sharedProfileProblems returns a problem for each profile a service of model
// starts with that the shared service's profiles don't list: that profile
// would start without Grafana, and so without its dashboards.
func sharedProfileProblems(model composeModel) []string {
	shared, ok := model.Services[sharedService]
	if !ok {
		return []string{fmt.Sprintf("Compose's model has no %s service", sharedService)}
	}
	var problems []string
	for _, name := range slices.Sorted(maps.Keys(model.Services)) {
		for _, profile := range model.Services[name].Profiles {
			if !slices.Contains(shared.Profiles, profile) {
				problems = append(problems, fmt.Sprintf("service %s starts with profile %s, which %s's profiles %q don't list, so that profile starts without it", name, profile, sharedService, shared.Profiles))
			}
		}
	}
	return problems
}

// pinnedPlugin is a plugin Grafana installs as it starts, pinned to one
// release, plugin_id@major.minor.patch, with no range and no URL to fetch it
// from.
var pinnedPlugin = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*@[0-9]+\.[0-9]+\.[0-9]+$`)

// pluginLists are the variables Grafana reads a list of plugins to install
// from, each plugin_id@version, or plugin_id@version@url: the list it installs
// before it starts, then the one it installs once started.
var pluginLists = []string{"GF_PLUGINS_PREINSTALL_SYNC", "GF_PLUGINS_PREINSTALL"}

// imagePluginInstalls are the image's own variables for installing plugins:
// its run.sh installs GF_INSTALL_PLUGINS, which Grafana also moves into its
// sync list, and GF_INSTALL_PLUGINS_FORCE changes how.
var imagePluginInstalls = []string{"GF_INSTALL_PLUGINS", "GF_INSTALL_PLUGINS_FORCE"}

// pluginProblems returns a problem for each of imagePluginInstalls that s,
// the shared service, sets, then for each plugin a list of pluginLists names
// without pinning it to the one release scanned.
func pluginProblems(s composeService) []string {
	var problems []string
	for _, name := range imagePluginInstalls {
		if _, ok := s.Environment[name]; ok {
			problems = append(problems, fmt.Sprintf("%s sets %s, the image's own plugin install, want each plugin in GF_PLUGINS_PREINSTALL_SYNC, pinned", sharedService, name))
		}
	}
	for _, name := range pluginLists {
		problems = append(problems, pluginListProblems(s.Environment, name)...)
	}
	return problems
}

// pluginListProblems returns a problem if env names the plugin list name with
// no value, which Compose takes from its shell, or else for each plugin the
// list names without pinning it. Grafana splits the list at commas and spaces.
func pluginListProblems(env composeEnvironment, name string) []string {
	list, ok := env[name]
	if !ok {
		return nil
	}
	if list == nil {
		return []string{fmt.Sprintf("%s names %s with no value, which Compose takes from its shell, want its plugins written in compose.yaml, each pinned", sharedService, name)}
	}
	var problems []string
	for _, plugin := range strings.FieldsFunc(*list, func(r rune) bool { return r == ',' || unicode.IsSpace(r) }) {
		if !pinnedPlugin.MatchString(plugin) {
			problems = append(problems, fmt.Sprintf("%s installs %q from %s, want plugin_id@<major>.<minor>.<patch>, the one release scanned", sharedService, plugin, name))
		}
	}
	return problems
}

// oneLabelDialers are the services that dial another by its one-label
// service name with a password, so each needs dnsProblems' settings: the
// shared Grafana, whose datasources dial each store, whichever profile
// started it; collector, whose exporter dials clickhouse as otel_writer,
// and keeps dialing while ClickHouse is stopped or removed; clickhouse, whose
// Kafka table, under the kafka profile, dials kafka as the clickhouse user;
// and kafka-setup, which dials clickhouse as kafka_setup.
var oneLabelDialers = []string{sharedService, collectorService, clickhouseService, kafkaSetupService}

// dnsProblems returns what's wrong with the DNS settings of s, the service
// name: it needs ndots:1 in dns_opt, so Docker's DNS answers a one-label
// name it can't resolve, such as the service name of a store that isn't
// running, itself, rather than ask the host's resolver; and dns_search ".",
// so no search domain of the host's makes such a name one that resolver
// answers.
func dnsProblems(name string, s composeService) []string {
	var problems []string
	if !slices.Contains(s.DNSOpt, "ndots:1") {
		problems = append(problems, fmt.Sprintf("%s's dns_opt %q, want ndots:1, so a one-label name Docker's DNS can't resolve isn't sent to the host's resolver", name, s.DNSOpt))
	}
	if !slices.Equal(s.DNSSearch, composeStrings{"."}) {
		problems = append(problems, fmt.Sprintf("%s's dns_search %q, want \".\", so no search domain of the host's is added to a one-label name", name, s.DNSSearch))
	}
	return problems
}

// dialerDNSProblems returns dnsProblems' problems with each of
// oneLabelDialers in model, in order; a dialer model lacks has neither
// setting.
func dialerDNSProblems(model composeModel) []string {
	var problems []string
	for _, name := range oneLabelDialers {
		problems = append(problems, dnsProblems(name, model.Services[name])...)
	}
	return problems
}

// The shared Grafana starts with every profile another service starts with,
// pins each plugin it installs, and syncs viewer on every start, healthy only
// once viewer signs in; it sets only the keys grafanaServiceKeys lists, and
// names in its environment only the names grafanaEnvironment lists, so
// compose.yaml can't point it at settings or provisioning the rules don't
// read, nor name a proxy for it: one the Docker CLI's own config hands every
// container isn't in Compose's model, and TLS verification, which ops.yaml
// can't turn off, keeps the token from it.
func TestSharedGrafanaFollowsItsRules(t *testing.T) {
	model := prototypesModel(t)
	shared := model.Services[sharedService]
	problems := slices.Concat(sharedProfileProblems(model), pluginProblems(shared), grafanaStartProblems(shared),
		serviceKeyProblems(sharedService, shared.raw), grafanaEnvironmentProblems(shared.Environment, grafanaEnvironment))
	for _, problem := range problems {
		t.Error(problem)
	}
}

// Each service that dials another by its one-label name with a password,
// oneLabelDialers, keeps that name off the host's resolver when its owner
// isn't running: whatever answered would get the password.
func TestPasswordDialersKeepOneLabelNamesOffTheHostResolver(t *testing.T) {
	for _, problem := range dialerDNSProblems(prototypesModel(t)) {
		t.Error(problem)
	}
}

const (
	// sharedRulesModel is Compose's model of a grafana that breaks each of its
	// rules, beside a store with a profile grafana lacks.
	sharedRulesModel = `{"services": {
"grafana": {"profiles": ["a"], "dns_opt": ["ndots:0"], "dns_search": ["example.com"],
	"environment": {"GF_PLUGINS_PREINSTALL_SYNC": "x-app@1.2.3,y-datasource, z-panel@^1.0.0 w-app@1.0.0@https://example.com/w.zip",
		"GF_PLUGINS_PREINSTALL": "v-app@2.0.0 u-panel", "GF_INSTALL_PLUGINS": "t-app 1.0.0", "GF_INSTALL_PLUGINS_FORCE": "true"}},
"store": {"profiles": ["a", "b"]}
}}`
	// sharedShellModel is Compose's model of a grafana that names both plugin
	// lists with no value, so Compose takes them from its shell.
	sharedShellModel = `{"services": {"grafana": {"environment": {"GF_PLUGINS_PREINSTALL_SYNC": null, "GF_PLUGINS_PREINSTALL": null}}}}`
	// sharedGoodModel is Compose's model of a grafana that breaks none of
	// them, with dns_search written as one string.
	sharedGoodModel = `{"services": {
"grafana": {"profiles": ["a", "b"], "dns_opt": ["ndots:1"], "dns_search": ".",
	"environment": {"GF_PLUGINS_PREINSTALL_SYNC": "x-app@1.2.3, y-datasource@10.0.2", "GF_PLUGINS_PREINSTALL": "z-panel@1.0.0"}},
"store": {"profiles": ["b"]}
}}`
)

// Each of the shared Grafana's rules finds what breaks it, naming it: a
// profile it lacks; the image's own plugin installs; in either plugin list, a
// plugin with no version, a range or a URL, or the list taken from the shell;
// and DNS settings that would send a one-label name to the host's resolver. A
// grafana that breaks none has no problems.
func TestSharedGrafanaRulesFindEachProblem(t *testing.T) {
	model := decodeModel(t, []byte(sharedRulesModel))
	grafana := model.Services[sharedService]
	requireProblems(t, sharedProfileProblems(model), "service store starts with profile b")
	requireProblems(t, pluginProblems(grafana), "sets GF_INSTALL_PLUGINS,", "sets GF_INSTALL_PLUGINS_FORCE,",
		`"y-datasource" from GF_PLUGINS_PREINSTALL_SYNC,`, `"z-panel@^1.0.0" from GF_PLUGINS_PREINSTALL_SYNC,`,
		`"w-app@1.0.0@https://example.com/w.zip" from GF_PLUGINS_PREINSTALL_SYNC,`, `"u-panel" from GF_PLUGINS_PREINSTALL,`)
	requireProblems(t, pluginProblems(decodeModel(t, []byte(sharedShellModel)).Services[sharedService]),
		"names GF_PLUGINS_PREINSTALL_SYNC with no value", "names GF_PLUGINS_PREINSTALL with no value")
	requireProblems(t, dnsProblems(sharedService, grafana), `grafana's dns_opt ["ndots:0"]`, `grafana's dns_search ["example.com"]`)

	good := decodeModel(t, []byte(sharedGoodModel))
	problems := append(sharedProfileProblems(good), pluginProblems(good.Services[sharedService])...)
	requireProblems(t, append(problems, dnsProblems(sharedService, good.Services[sharedService])...))
	requireProblems(t, sharedProfileProblems(decodeModel(t, []byte(`{"services": {"store": {"profiles": ["a"]}}}`))), "no grafana service")
}

// guardedDNS is the DNS settings dnsProblems wants, as Compose's model holds
// them.
const guardedDNS = `"dns_opt": ["ndots:1"], "dns_search": "."`

// writtenDialers are oneLabelDialers, written out here rather than read from
// that list, so a change to it fails the DNS rule's test too.
var writtenDialers = []string{"grafana", "collector", "clickhouse", "kafka-setup"}

// dialersModel returns Compose's model of each of writtenDialers with both of
// dnsProblems' settings, but unguarded, with neither, and absent, left out.
func dialersModel(t *testing.T, unguarded, absent string) composeModel {
	t.Helper()
	var services []string
	for _, name := range writtenDialers {
		switch name {
		case absent:
		case unguarded:
			services = append(services, `"`+name+`": {}`)
		default:
			services = append(services, `"`+name+`": {`+guardedDNS+`}`)
		}
	}
	return decodeModel(t, []byte(`{"services": {`+strings.Join(services, ", ")+`}}`))
}

// The DNS rule holds for each of oneLabelDialers: any one of them without
// either setting, beside the others with both, breaks it, naming each
// setting, as does a model without one of them; with both settings on each,
// it passes.
func TestDialerDNSRuleFindsEachDialerWithoutTheGuard(t *testing.T) {
	for _, r := range []struct {
		desc, unguarded, absent string
		want                    []string
	}{
		{"an unguarded grafana", "grafana", "", []string{"grafana's dns_opt [], want ndots:1", `grafana's dns_search [], want "."`}},
		{"an unguarded collector", "collector", "", []string{"collector's dns_opt [], want ndots:1", `collector's dns_search [], want "."`}},
		{"an unguarded clickhouse", "clickhouse", "", []string{"clickhouse's dns_opt [], want ndots:1", `clickhouse's dns_search [], want "."`}},
		{"an unguarded kafka-setup", "kafka-setup", "", []string{"kafka-setup's dns_opt [], want ndots:1", `kafka-setup's dns_search [], want "."`}},
		{"no collector", "", "collector", []string{"collector's dns_opt []", "collector's dns_search []"}},
		{"no kafka-setup", "", "kafka-setup", []string{"kafka-setup's dns_opt []", "kafka-setup's dns_search []"}},
		{"all guarded", "", "", nil},
	} {
		t.Run(r.desc, func(t *testing.T) {
			requireProblems(t, dialerDNSProblems(dialersModel(t, r.unguarded, r.absent)), r.want...)
		})
	}
}

// variableProblems returns a problem for each variable but
// COMPOSE_PROJECT_NAME, and postgresPort at postgresPortAt, that model,
// Compose's model of a Compose file, reads, anywhere and whatever the form,
// then for each that a service's environment names with no value, which
// Compose takes from its shell. compose.yaml takes nothing from a shell or a
// .env file but the project's name and postgres's host port, so nothing else
// set in either can change what it runs, and no checkout needs a setting.
func variableProblems(model composeModel) []string {
	var problems []string
	visitStrings("", model.raw, func(at, value string) {
		if at == postgresPortAt && value == postgresPort {
			return
		}
		for _, ref := range variableReferences(value, "") {
			if ref.name != composeProjectName {
				problems = append(problems, fmt.Sprintf("Compose's model reads %s at %s, want no variable but %s, the project's name, and TELEMETRY_PG_PORT, postgres's host port, so a shell or a .env file sets nothing else", ref.name, at, composeProjectName))
			}
		}
	})
	for _, name := range slices.Sorted(maps.Keys(model.Services)) {
		env := model.Services[name].Environment
		for _, key := range slices.Sorted(maps.Keys(env)) {
			if env[key] == nil {
				problems = append(problems, fmt.Sprintf("service %s names %s with no value, which Compose takes from its shell, want no variable but %s read", name, key, composeProjectName))
			}
		}
	}
	return problems
}

// compose.yaml reads no variable but COMPOSE_PROJECT_NAME and postgresPort,
// which has a default, so it needs no .env file and nothing set in the shell.
func TestComposeReadsNoVariableButTheProjectNameAndPostgresPort(t *testing.T) {
	for _, problem := range variableProblems(prototypesModel(t)) {
		t.Error(problem)
	}
}

// variableModel is Compose's model of a service reading a setting, a
// password and a token, naming a variable with no value, and reading
// COMPOSE_PROJECT_NAME and an escaped reference, a read through Grafana's
// $__file{}, escaped as compose.yaml writes it, and settings read as $NAME,
// as ${NAME} and as $NAME after an escaped dollar sign, of a volume named
// with COMPOSE_PROJECT_NAME, and of a secret's file read from a variable.
const variableModel = `{"services": {"one": {"environment": {"U": "${A_URL:-}", "P": "${B_PASSWORD:?set it}", "T": "${C_TOKEN:-}",
	"N": "${COMPOSE_PROJECT_NAME}-x", "S": null, "E": "$${D}", "F": "$$__file{/run/secrets/f}", "G": "$G_URL", "H": "${H_URL}", "I": "$$$I_URL"}}},
"volumes": {"secrets": {"external": true, "name": "${COMPOSE_PROJECT_NAME}-secrets"}},
"secrets": {"cloud": {"file": "/p/${D_FILE:-./none}"}}}`

// The variable rule finds each variable a model reads but
// COMPOSE_PROJECT_NAME, with a default or not, as $NAME or ${NAME}, after an
// escaped dollar sign or not, a password's and a token's among them, naming
// where, and a variable an environment names with no value;
// COMPOSE_PROJECT_NAME, an escaped reference and an escaped read through
// $__file{} pass, the $$ taken for no variable.
func TestVariableRuleFindsEachProblem(t *testing.T) {
	requireProblems(t, variableProblems(decodeModel(t, []byte(variableModel))),
		"Compose's model reads D_FILE at secrets.cloud.file,",
		"Compose's model reads G_URL at services.one.environment.G,",
		"Compose's model reads H_URL at services.one.environment.H,",
		"Compose's model reads I_URL at services.one.environment.I,",
		"Compose's model reads B_PASSWORD at services.one.environment.P,",
		"Compose's model reads C_TOKEN at services.one.environment.T,",
		"Compose's model reads A_URL at services.one.environment.U,",
		"service one names S with no value,",
	)
}

// The variable rule passes postgresPort at postgresPortAt, and finds its
// variable anywhere else, and any other string there: another variable,
// another default or none, or a default that reads a variable.
func TestVariableRuleAllowsPostgresPortInOnePlace(t *testing.T) {
	port := func(hostIP, published string) string {
		return `{"host_ip": "` + hostIP + `", "published": "` + published + `", "target": 5432}`
	}
	service := func(name string, ports ...string) string {
		return `{"services": {"` + name + `": {"ports": [` + strings.Join(ports, ", ") + `]}}}`
	}
	published := func(value string) string { return service("postgres", port("127.0.0.1", value)) }
	allowed := port("127.0.0.1", postgresPort)
	for _, r := range []struct {
		desc, model string
		want        []string
	}{
		{"postgres's published port", service("postgres", allowed), nil},
		{"its host_ip", service("postgres", port(postgresPort, "5432")), []string{"reads TELEMETRY_PG_PORT at services.postgres.ports[0].host_ip,"}},
		{"postgres's second port", service("postgres", allowed, allowed), []string{"reads TELEMETRY_PG_PORT at services.postgres.ports[1].published,"}},
		{"another service's published port", service("store", allowed), []string{"reads TELEMETRY_PG_PORT at services.store.ports[0].published,"}},
		{"postgres's environment", `{"services": {"postgres": {"environment": {"TELEMETRY_PG_PORT": "` + postgresPort + `"}}}}`,
			[]string{"reads TELEMETRY_PG_PORT at services.postgres.environment.TELEMETRY_PG_PORT,"}},
		{"postgres's environment, with no value", `{"services": {"postgres": {"environment": {"TELEMETRY_PG_PORT": null}}}}`,
			[]string{"service postgres names TELEMETRY_PG_PORT with no value,"}},
		{"a top-level volume's name", `{"volumes": {"postgres-data": {"name": "` + postgresPort + `"}}}`,
			[]string{"reads TELEMETRY_PG_PORT at volumes.postgres-data.name,"}},
		{"another variable", published("${OTHER_PORT:-5432}"), []string{"reads OTHER_PORT at " + postgresPortAt + ","}},
		{"another default", published("${TELEMETRY_PG_PORT:-15432}"), []string{"reads TELEMETRY_PG_PORT at " + postgresPortAt + ","}},
		{"no default", published("${TELEMETRY_PG_PORT}"), []string{"reads TELEMETRY_PG_PORT at " + postgresPortAt + ","}},
		{"a variable in the default", published("${TELEMETRY_PG_PORT:-${OTHER:-5432}}"),
			[]string{"reads TELEMETRY_PG_PORT at " + postgresPortAt + ",", "reads OTHER at " + postgresPortAt + ","}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			requireProblems(t, variableProblems(decodeModel(t, []byte(r.model))), r.want...)
		})
	}
	// decodeModel takes only a number as a target, so a variable there already
	// fails each test of compose.yaml; the rule finds it too.
	t.Run("its target", func(t *testing.T) {
		ports := []any{map[string]any{"host_ip": "127.0.0.1", "published": "5432", "target": postgresPort}}
		model := composeModel{raw: map[string]any{"services": map[string]any{"postgres": map[string]any{"ports": ports}}}}
		requireProblems(t, variableProblems(model), "reads TELEMETRY_PG_PORT at services.postgres.ports[0].target,")
	})
}

// With postgres's port published as the variable rule allows, the port rule
// still finds any address but 127.0.0.1, written out.
func TestPortRuleFindsEachAddressBesidePostgresPort(t *testing.T) {
	for _, r := range []struct {
		desc, hostIP string
		want         []string
	}{
		{"127.0.0.1", `"host_ip": "127.0.0.1", `, nil},
		{"every interface", `"host_ip": "0.0.0.0", `, []string{`service postgres publishes container port 5432 on host address "0.0.0.0"`}},
		{"no address", "", []string{`service postgres publishes container port 5432 on host address ""`}},
		{"a variable", `"host_ip": "${HOST:-127.0.0.1}", `, []string{`service postgres publishes container port 5432 on host address "${HOST:-127.0.0.1}"`}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			model := decodeModel(t, []byte(`{"services": {"postgres": {`+ruleFields+`, "ports": [{`+r.hostIP+`"published": "`+postgresPort+`", "target": 5432}]}}}`))
			requireProblems(t, serviceProblems("postgres", model.Services["postgres"]), r.want...)
		})
	}
}

// projectNameProblems returns a problem unless model, Compose's model of a
// Compose file whose project is in a folder named folder, a name Compose
// keeps as it is, names the project after that folder. A Compose file that
// names its project gives every checkout the same one, and so the same
// stacks and secrets volume, under a name the host's programs, which name the
// project after the checkout's folder, don't look for.
func projectNameProblems(model composeModel, folder string) []string {
	if model.Name == folder {
		return nil
	}
	return []string{fmt.Sprintf("Compose's model names the project %q, from a project in the folder %s, want %q, the folder's: name no project in the Compose file, so each checkout's is its own",
		model.Name, folder, folder)}
}

// compose.yaml names no project, so Compose names it after the folder its
// commands give it as --project-directory, the checkout's.
func TestComposeNamesNoProject(t *testing.T) {
	const folder = "nameless"
	project := filepath.Join(t.TempDir(), folder)
	if err := os.Mkdir(project, 0o700); err != nil {
		t.Fatalf("make the project's folder: %v", err)
	}
	model := composeModelOf(t, project, filepath.Join(repositoryRoot(t), "prototypes", composeFile))
	for _, problem := range projectNameProblems(model, folder) {
		t.Error(problem)
	}
}

// The project-name rule finds a model that names its project otherwise than
// after its folder, and passes one named after it.
func TestProjectNameRuleFindsEachProblem(t *testing.T) {
	requireProblems(t, projectNameProblems(decodeModel(t, []byte(`{"name": "telemetry-prototypes"}`)), "nameless"),
		`Compose's model names the project "telemetry-prototypes", from a project in the folder nameless, want "nameless"`)
	requireProblems(t, projectNameProblems(decodeModel(t, []byte(`{"name": "nameless"}`)), "nameless"))
}
