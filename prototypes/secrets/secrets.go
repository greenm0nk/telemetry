// Package secrets fetches the prototypes' local passwords for the programs
// and tests that run on the host. compose.yaml's secrets service makes them
// inside Docker, with make-secrets.sh, into the secrets volume, and each
// service mounts only its own folder of it, at /run/secrets. A program on the
// host reads a password from the running container that holds it, in its own
// checkout's Compose project, which is named after the checkout's folder,
// through docker exec, so the value is in no host file, command line or shell
// history (prototypes/README.md). The certificate of ClickHouse's CA, which
// make-certs.sh makes, is no secret, but comes the same way, so a program
// trusts the CA of the ClickHouse it dials. Nothing here prints a value.
package secrets

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
)

// Secret is one of the local passwords a program on the host fetches, or
// ClickHouse's CA's certificate, named by the environment variable that, set,
// overrides it. The override is an
// escape hatch for a host where only sudo runs docker, so a program can't
// run it itself: TELEMETRY_PG_WRITER_PASSWORD="$(sudo docker exec ...)" keeps
// the value off the command line and out of the shell's history.
type Secret string

const (
	// PostgresWriter is the password of telemetry_writer, the role the
	// Postgres sink writes with.
	PostgresWriter Secret = "TELEMETRY_PG_WRITER_PASSWORD"
	// PostgresGrafana is the password of telemetry_grafana, the role Grafana
	// reads Postgres's scorecard views with.
	PostgresGrafana Secret = "TELEMETRY_PG_GRAFANA_PASSWORD"
	// ClickHouseAdmin is the password of ClickHouse's admin user.
	ClickHouseAdmin Secret = "CLICKHOUSE_ADMIN_PASSWORD"
	// ClickHouseIngest is the password of ClickHouse's ingest user, which the
	// ClickHouse sink writes with.
	ClickHouseIngest Secret = "CLICKHOUSE_INGEST_PASSWORD"
	// ClickHouseGrafana is the password of ClickHouse's grafana user, which
	// Grafana reads ClickHouse's scorecard views with.
	ClickHouseGrafana Secret = "CLICKHOUSE_GRAFANA_PASSWORD"
	// ClickHouseOtelWriter is the password of ClickHouse's otel_writer user,
	// which the Collector example's exporter inserts with.
	ClickHouseOtelWriter Secret = "CLICKHOUSE_OTEL_WRITER_PASSWORD"
	// ClickHouseOtelReader is the password of ClickHouse's otel_reader user,
	// which the Collector example's Grafana datasource reads with.
	ClickHouseOtelReader Secret = "CLICKHOUSE_OTEL_READER_PASSWORD"
	// ClickHouseCA is the certificate of the CA that signed ClickHouse's, as
	// PEM: the only one a client of ClickHouse on the host trusts.
	ClickHouseCA Secret = "CLICKHOUSE_CA_CERT"
	// KafkaIngest is the SCRAM password of Kafka's ingest user, which the
	// Kafka sink produces with.
	KafkaIngest Secret = "KAFKA_INGEST_PASSWORD"
	// KafkaClickHouse is the SCRAM password of Kafka's clickhouse user, which
	// ClickHouse's Kafka table reads with; only the stack tests fetch it.
	KafkaClickHouse Secret = "KAFKA_CLICKHOUSE_PASSWORD"
	// GrafanaViewer is the password of Grafana's viewer user, the account
	// people and the tests sign in as, which may be one the person chose.
	GrafanaViewer Secret = "GRAFANA_VIEWER_PASSWORD"
)

// location returns the Compose service whose container holds s, and its file
// in that container's /run/secrets, as make-secrets.sh and make-certs.sh name
// them, or false for a Secret this package doesn't name.
func (s Secret) location() (service, file string, ok bool) {
	switch s {
	case PostgresWriter:
		return "postgres", "writer", true
	case PostgresGrafana:
		return "postgres", "grafana", true
	case ClickHouseAdmin:
		return "clickhouse", "admin", true
	case ClickHouseIngest:
		return "clickhouse", "ingest", true
	case ClickHouseGrafana:
		return "clickhouse", "grafana", true
	case ClickHouseOtelWriter:
		return "clickhouse", "otel_writer", true
	case ClickHouseOtelReader:
		return "clickhouse", "otel_reader", true
	case ClickHouseCA:
		return "clickhouse", "ca.crt", true
	case KafkaIngest:
		return "kafka", "ingest", true
	case KafkaClickHouse:
		return "kafka", "clickhouse", true
	case GrafanaViewer:
		return "grafana", "viewer", true
	}
	return "", "", false
}

// forms returns the form s's file must hold, as Fetch reads it from its
// container, and the form an override of s must take: for the viewer's
// password, which the person may choose, any value make-secrets.sh's set
// writes, whichever way it comes; for the CA's certificate, certificates and
// nothing else, whichever way too; for every other, the form make-secrets.sh
// makes it in, and an override of 16 or more letters and digits.
func (s Secret) forms() (fetched, override valueForm) {
	switch s {
	case GrafanaViewer:
		return chosenForm, chosenForm
	case ClickHouseCA:
		return certificateForm, certificateForm
	}
	return generatedForm, overrideForm
}

const (
	// composeFile is compose.yaml, by its path in a checkout. Every command
	// runs from the checkout's folder with --project-directory .
	// (prototypes/README.md), so Compose names the project after that folder.
	composeFile = "prototypes/compose.yaml"
	// mountDir is where each service mounts its folder of the secrets volume.
	mountDir = "/run/secrets"
	// secretVariables is an awk program that prints the name of each variable
	// in its environment whose name says it holds a secret, and never a value:
	// PGPASSWORD, or a name ending in _PASSWORD, _SECRET_KEY, _TOKEN,
	// _CLIENT_SECRET, _SECRET_ACCESS_KEY or _API_KEY. A *_FILE or *__FILE
	// variable, which names a file, doesn't match, and nor does one whose
	// whole value is Grafana's read of a file in mountDir,
	// $__file{/run/secrets/<name>}, as Grafana's admin password and
	// secret_key are, which holds no secret: the program compares the value
	// with that form, in its own memory, and prints only names. The form is a
	// string, which awk reads as a pattern, so no slash in it ends one.
	secretVariables = `BEGIN { for (name in ENVIRON) if ((name == "PGPASSWORD" || name ~ /(_PASSWORD|_SECRET_KEY|_TOKEN|_CLIENT_SECRET|_SECRET_ACCESS_KEY|_API_KEY)$/) && ENVIRON[name] !~ "^[$]__file[{]/run/secrets/[0-9A-Za-z_-]+[}]$") print name }` //nolint:gosec // G101: an awk program that prints variables' names, with no credential in it.
	// canaryValue is what SecretVariables sets each canary to: no secret.
	canaryValue = "canary"
)

// valueForm is a form a secret's value must take: its pattern, and what it
// says of the value, for an error.
type valueForm struct {
	pattern *regexp.Regexp
	says    string
}

var (
	// generatedForm is the form make-secrets.sh makes every value in: 48
	// lowercase hex digits, and nothing after them.
	generatedForm = valueForm{regexp.MustCompile(`^[0-9a-f]{48}$`), "48 lowercase hex digits, the form make-secrets.sh makes"}
	// overrideForm is the least an override must be: 16 or more letters and
	// digits, as clickhouse/initdb/02-users.sh requires of its passwords.
	overrideForm = valueForm{regexp.MustCompile(`^[A-Za-z0-9]{16,}$`), "16 or more letters and digits"}
	// chosenForm is the form of a password the person chooses, as
	// make-secrets.sh's set writes it: one or more characters on one line,
	// with no CR or LF.
	chosenForm = valueForm{regexp.MustCompile(`^[^\r\n]+$`), "one line of one or more characters, the form make-secrets.sh's set writes"}
	// certificateForm is one or more PEM certificates and nothing else, so a
	// private key pasted or put in its place is refused.
	certificateForm = valueForm{regexp.MustCompile(`^(?:-----BEGIN CERTIFICATE-----\r?\n[A-Za-z0-9+/=\r\n]+-----END CERTIFICATE-----(?:\r?\n|$))+$`),
		"PEM certificates and nothing else"}
	// containerID is a container's full ID, as docker ps --no-trunc prints it.
	containerID = regexp.MustCompile(`^[0-9a-f]{64}$`)
	// projectNameChars are the characters Compose keeps of a folder's name,
	// lower-cased, to name a project after it.
	projectNameChars = regexp.MustCompile(`[a-z0-9_-]`)
)

// Fetcher fetches secrets from the running containers of a checkout's
// Compose project, through docker. It keeps nothing it fetched.
type Fetcher struct {
	// docker is the docker command: a name exec looks up on PATH, or a path.
	docker string
	// workDir is the folder the Fetcher finds the checkout from, and so its
	// Compose project, unless COMPOSE_PROJECT_NAME names one.
	workDir string
	// lookupEnv reads the environment: each secret's override,
	// COMPOSE_PROJECT_NAME, and the variables DockerEnv passes docker.
	lookupEnv func(string) (string, bool)
	logger    *slog.Logger
}

// NewFetcher returns a Fetcher that runs docker, a name exec looks up on
// PATH, such as "docker", or a path; finds its Compose project from workDir,
// a folder in the checkout, such as ".", the process's working directory;
// reads the environment through lookupEnv, such as os.LookupEnv; and logs to
// logger.
func NewFetcher(docker, workDir string, lookupEnv func(string) (string, bool), logger *slog.Logger) *Fetcher {
	return &Fetcher{docker: docker, workDir: workDir, lookupEnv: lookupEnv, logger: logger}
}

// Fetch returns s: its override, if the variable s names is set, which it
// logs by name; or else what its file holds in its service's one running
// container, if that's in the form its script writes it in, as forms says. Its
// errors name s and the service, never a value or anything docker
// printed.
func (f *Fetcher) Fetch(ctx context.Context, s Secret) (string, error) {
	service, file, ok := s.location()
	if !ok {
		return "", fmt.Errorf("fetch %s: no such secret", s)
	}
	if value, ok := f.lookupEnv(string(s)); ok {
		return f.override(s, service, value)
	}
	out, err := f.exec(ctx, service, nil, "cat", mountDir+"/"+file)
	if err != nil {
		return "", fmt.Errorf("fetch %s: %w", s, err)
	}
	if form, _ := s.forms(); !form.pattern.Match(out) {
		return "", fmt.Errorf("fetch %s: the %s service's %s/%s holds %d bytes that aren't %s",
			s, service, mountDir, file, len(out), form.says)
	}
	return string(out), nil
}

// override returns value, the override of s, the service's own value, if it's
// in s's override form, as forms says, logging that by s's name.
func (f *Fetcher) override(s Secret, service, value string) (string, error) {
	if _, form := s.forms(); !form.pattern.MatchString(value) {
		return "", fmt.Errorf("%s is set, overriding the %s service's own, but isn't %s: unset it to fetch the one in the container",
			s, service, form.says)
	}
	f.logger.Info("value from the environment, not its container", "variable", string(s), "service", service)
	return value, nil
}

// Getenv fetches each of wanted, and returns a getenv, as a sink's Open
// takes, that answers each one's variable with its value, and any other
// variable with getenv.
func (f *Fetcher) Getenv(ctx context.Context, getenv func(string) string, wanted ...Secret) (func(string) string, error) {
	values := make(map[string]string, len(wanted))
	for _, s := range wanted {
		value, err := f.Fetch(ctx, s)
		if err != nil {
			return nil, err
		}
		values[string(s)] = value
	}
	return func(name string) string {
		if value, ok := values[name]; ok {
			return value
		}
		return getenv(name)
	}, nil
}

// SecretVariables returns, sorted, the name of each variable whose name says
// it holds a secret, PGPASSWORD or one ending in _PASSWORD, _SECRET_KEY,
// _TOKEN, _CLIENT_SECRET, _SECRET_ACCESS_KEY or _API_KEY, but one whose
// whole value is Grafana's read of a file in /run/secrets through
// $__file{}, in the environment docker exec gives a process in the service's
// running container, which holds what docker inspect shows. It fetches no
// value: the program compares each in the container. Each of canaries, a
// variable's name, is set there first, to a value that's no secret, with
// docker exec -e, so a caller can check that the program reads that
// environment: a canary whose name says it holds a secret comes back.
func (f *Fetcher) SecretVariables(ctx context.Context, service string, canaries ...string) ([]string, error) {
	env := make([]string, len(canaries))
	for i, name := range canaries {
		env[i] = name + "=" + canaryValue
	}
	out, err := f.exec(ctx, service, env, "awk", secretVariables)
	if err != nil {
		return nil, fmt.Errorf("list the secret variables: %w", err)
	}
	return sortedFields(out), nil
}

// SecretFiles returns, sorted, the name of each file in the service's running
// container's /run/secrets, its folder of the secrets volume, dot files
// included. It reads no file.
func (f *Fetcher) SecretFiles(ctx context.Context, service string) ([]string, error) {
	out, err := f.exec(ctx, service, nil, "ls", "-A", mountDir)
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", mountDir, err)
	}
	return sortedFields(out), nil
}

// sortedFields returns the fields of out, a line each, sorted.
func sortedFields(out []byte) []string {
	fields := strings.Fields(string(out))
	slices.Sort(fields)
	return fields
}

// exec runs args in the service's one running container, as docker exec,
// with each of env, NAME=value, set in the command's environment, and returns
// what the command printed. Its errors name the service, never anything
// docker or the command printed.
func (f *Fetcher) exec(ctx context.Context, service string, env []string, args ...string) ([]byte, error) {
	id, err := f.container(ctx, service)
	if err != nil {
		return nil, err
	}
	dockerArgs := []string{"exec"}
	for _, e := range env {
		dockerArgs = append(dockerArgs, "-e", e)
	}
	out, err := f.run(ctx, slices.Concat(dockerArgs, []string{id}, args)...)
	if err != nil {
		return nil, fmt.Errorf("docker exec in the %s service's container: %w", service, err)
	}
	return out, nil
}

// container returns the ID of the service's one running container in the
// project, as Compose labels it: one docker compose run started is left out.
func (f *Fetcher) container(ctx context.Context, service string) (string, error) {
	project, err := f.Project()
	if err != nil {
		return "", fmt.Errorf("find the %s service's container: %w", service, err)
	}
	out, err := f.run(ctx, "ps", "--quiet", "--no-trunc",
		"--filter", "label=com.docker.compose.project="+project,
		"--filter", "label=com.docker.compose.service="+service,
		"--filter", "label=com.docker.compose.oneoff=False")
	if err != nil {
		return "", fmt.Errorf("find the %s service's container: docker ps: %w: is Docker running?", service, err)
	}
	ids := strings.Fields(string(out))
	switch {
	case len(ids) == 0:
		return "", fmt.Errorf("the %s service of the Compose project %s isn't running: start its profile from the repository's root, "+
			"`docker compose --project-directory . -f prototypes/compose.yaml --profile <profile> up --detach --wait`, as prototypes/README.md shows, "+
			"or a COMPOSE_PROJECT_NAME in a .env at the repository's root names another project",
			service, project)
	case len(ids) > 1:
		return "", fmt.Errorf("the %s service of the Compose project %s has %d running containers, want one", service, project, len(ids))
	case !containerID.MatchString(ids[0]):
		return "", fmt.Errorf("find the %s service's container: docker ps printed something other than a container's ID", service)
	}
	return ids[0], nil
}

// Project returns the Compose project whose containers f reads, as Compose
// names it for the commands prototypes/README.md runs: COMPOSE_PROJECT_NAME,
// if that's set and not empty, or else the checkout's folder, the nearest at
// or above f's working folder that holds prototypes/compose.yaml, by its name
// as Compose normalizes it. An empty COMPOSE_PROJECT_NAME, as a shell can
// leave it, is unset to Compose too.
func (f *Fetcher) Project() (string, error) {
	if project, ok := f.lookupEnv("COMPOSE_PROJECT_NAME"); ok && project != "" {
		return project, nil
	}
	dir, err := filepath.Abs(f.workDir)
	if err != nil {
		return "", fmt.Errorf("find the Compose project: %w", err)
	}
	checkout, ok := checkoutOf(dir)
	if !ok {
		return "", fmt.Errorf("find the Compose project: no folder at or above %s holds %s: run it inside the repository's checkout, or set COMPOSE_PROJECT_NAME",
			dir, composeFile)
	}
	name := filepath.Base(checkout)
	project := normalizeProjectName(name)
	if project == "" {
		return "", fmt.Errorf("find the Compose project: the checkout's folder, %q, leaves no project name once Compose keeps only its letters, digits, - and _: "+
			"rename the folder, or set COMPOSE_PROJECT_NAME", name)
	}
	return project, nil
}

// checkoutOf returns the nearest folder at or above dir, an absolute path,
// that holds composeFile, and whether there's one.
func checkoutOf(dir string) (string, bool) {
	for {
		if info, err := os.Stat(filepath.Join(dir, filepath.FromSlash(composeFile))); err == nil && info.Mode().IsRegular() {
			return dir, true
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", false
		}
		dir = parent
	}
}

// normalizeProjectName returns name, a folder's, as Compose names a project
// after it, as compose-go's NormalizeProjectName does: lower-cased, with each
// character but a-z, 0-9, _ and - dropped, then each _ and - it starts with.
func normalizeProjectName(name string) string {
	kept := strings.Join(projectNameChars.FindAllString(strings.ToLower(name), -1), "")
	return strings.TrimLeft(kept, "_-")
}

// run runs docker with args and DockerEnv's environment, and returns what it
// printed to stdout. Its errors hold docker's exit status, never its output:
// its stdout can be a secret, and its stderr is left out with it.
func (f *Fetcher) run(ctx context.Context, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, f.docker, args...) //nolint:gosec // G204: docker, as the caller named it, with this package's own arguments.
	cmd.Env = DockerEnv(f.lookupEnv)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	if err := cmd.Run(); err != nil {
		if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
			return nil, fmt.Errorf("docker exited with status %d", exitErr.ExitCode())
		}
		return nil, fmt.Errorf("run docker: %w", err)
	}
	return stdout.Bytes(), nil
}

// DockerEnv returns the environment docker runs with, read through
// lookupEnv: the variables docker needs, copied by name, never the whole
// environment, which holds secrets docker has no use for. docker finds its
// config, its contexts and the plugins a user installed in DOCKER_CONFIG when
// it's set, or else in .docker in the home directory: HOME, or USERPROFILE on
// Windows. On Windows the system's plugins, Docker Desktop's Compose among
// them, are under ProgramData and ProgramFiles, and with any of USERPROFILE,
// ProgramData and ProgramFiles unset, docker looks in a folder relative to its
// working directory instead. DOCKER_HOST, DOCKER_CONTEXT, DOCKER_TLS_VERIFY
// and DOCKER_CERT_PATH reach the engine the user's shell would. os/exec adds
// SYSTEMROOT on Windows itself.
func DockerEnv(lookupEnv func(string) (string, bool)) []string {
	names := []string{"DOCKER_CONFIG", "HOME"}
	if runtime.GOOS == "windows" {
		names = []string{"DOCKER_CONFIG", "USERPROFILE", "ProgramData", "ProgramFiles"}
	}
	names = append(names, "DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_TLS_VERIFY", "DOCKER_CERT_PATH")
	// Never nil, which would hand docker the caller's whole environment.
	env := []string{}
	for _, name := range names {
		if value, ok := lookupEnv(name); ok {
			env = append(env, name+"="+value)
		}
	}
	return env
}
