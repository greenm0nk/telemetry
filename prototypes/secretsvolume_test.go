package prototypes

import (
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/greenm0nk/telemetry/prototypes/secrets/secretstest"
)

// The secrets volume holds every local password, Grafana's secret_key and the
// Grafana Cloud token, a folder for each service that reads them, and
// ClickHouse's certificate, its CA's beside each client's password, and the
// CA itself in a folder no service mounts alone. The secrets service makes
// the passwords and settings it lacks, then exits, and the certs service then
// the certificates. Each other service mounts its own folder, read-only, once
// what it reads there is made.
const (
	// secretsService is the service that runs make-secrets.sh.
	secretsService = "secrets"
	// secretsVolume is the secrets volume's key among compose.yaml's
	// top-level volumes, and the source of each mount of it.
	secretsVolume = "secrets"
	// secretsVolumeName is the secrets volume's name, as written: the
	// project's own volume, which Compose neither makes nor removes, named
	// after the project, which Compose fills in itself, so each checkout's
	// project has its own.
	secretsVolumeName = "${" + composeProjectName + "}-secrets"
	// secretsMount is where a service mounts its folder of the secrets volume,
	// and each of volumeWriters the whole volume.
	secretsMount = "/run/secrets"
	// secretsScript is make-secrets.sh, by its path in the prototypes folder,
	// and secretsScriptTarget where the secrets service binds it.
	secretsScript       = "secrets/make-secrets.sh"
	secretsScriptTarget = "/make-secrets.sh"
	// certsService is the service that runs make-certs.sh, certsScript by its
	// path in the prototypes folder, bound at certsScriptTarget.
	certsService      = "certs"
	certsScript       = "secrets/make-certs.sh"
	certsScriptTarget = "/make-certs.sh"
)

// volumeWriter is a service that fills the secrets volume, so it can write
// every secret: its name, the script it runs, by its path in the prototypes
// folder, where it binds that, the service whose image it runs on, and why
// that one, for a problem.
type volumeWriter struct {
	service, script, target string
	imageOf, why            string
}

// volumeWriters are the services that mount the whole secrets volume,
// writable, each held to volumeWriterProblems' rules, and no other.
var volumeWriters = []volumeWriter{
	{secretsService, secretsScript, secretsScriptTarget, sharedService, "which every profile has already"},
	{certsService, certsScript, certsScriptTarget, clickhouseService, "which its profiles have already, for its openssl"},
}

// isVolumeWriter reports whether the service name is one of volumeWriters.
func isVolumeWriter(name string) bool {
	return slices.ContainsFunc(volumeWriters, func(w volumeWriter) bool { return w.service == name })
}

// madeSecrets returns the name of each file make-secrets.sh makes in an empty
// volume, by folder, the folder named for the service that mounts it: the
// files there whichever profile starts. It reads only names, never a value.
func madeSecrets(t *testing.T) map[string][]string {
	t.Helper()
	return madeBy(t, secretsScript)
}

// madeWithCerts returns, as madeSecrets does, each file make-secrets.sh and
// then make-certs.sh make: the files there under a profile that starts
// ClickHouse, and the CA's folder.
func madeWithCerts(t *testing.T) map[string][]string {
	t.Helper()
	return madeBy(t, secretsScript, certsScript)
}

// madeBy returns the name of each file that scripts, run in turn, make in an
// empty volume, by folder.
func madeBy(t *testing.T, scripts ...string) map[string][]string {
	t.Helper()
	volume := secretstest.MakeVolume(t, scripts...)
	folders, err := os.ReadDir(volume)
	if err != nil {
		t.Fatalf("list the volume %q made: %v", scripts, err)
	}
	made := make(map[string][]string)
	for _, folder := range folders {
		files, err := os.ReadDir(filepath.Join(volume, folder.Name()))
		if err != nil {
			t.Fatalf("list the volume's %s folder: %v", folder.Name(), err)
		}
		for _, file := range files {
			made[folder.Name()] = append(made[folder.Name()], file.Name())
		}
	}
	return made
}

// secretsMountProblem returns the problem with v, a mount of the secrets
// volume by the service name, or "" if it's that service's own folder,
// named for it, read-only, at secretsMount: any other folder holds another
// service's secrets, the whole volume every service's, and a writable one
// lets the service change what another reads.
func secretsMountProblem(name string, v composeServiceVolume) string {
	if v.Volume.Subpath == name && v.ReadOnly && v.Target == secretsMount {
		return ""
	}
	return fmt.Sprintf("service %s mounts the secrets volume's folder %q at %s, read-only %t, want its own folder, %s, read-only, at %s, so it reads only its own secrets and changes none", name, v.Volume.Subpath, v.Target, v.ReadOnly, name, secretsMount)
}

// mounts returns the mounts w has, as Compose's model holds them, of a
// Compose file in dir: the whole secrets volume, writable, at secretsMount,
// and its script, bound read-only.
func (w volumeWriter) mounts(dir string) []composeServiceVolume {
	return []composeServiceVolume{
		{Type: "volume", Source: secretsVolume, Target: secretsMount},
		{Type: "bind", Source: filepath.Join(dir, filepath.FromSlash(w.script)), Target: w.target, ReadOnly: true},
	}
}

// allVolumeWriterProblems returns volumeWriterProblems' problems with each of
// volumeWriters.
func allVolumeWriterProblems(model composeModel, dir string) []string {
	var problems []string
	for _, w := range volumeWriters {
		problems = append(problems, volumeWriterProblems(model, dir, w)...)
	}
	return problems
}

// volumeWriterProblems returns what's wrong with w in model, Compose's model
// of a Compose file in dir. It can write every secret, so it runs its script,
// by /bin/sh, on the image of a service that starts with each of its
// profiles, so none has to pull another, runs as root, since a new volume's
// folder is root's, with no network, and mounts only the whole secrets
// volume, writable, and the script, read-only. Its other keys
// secretsServiceKeys and certsServiceKeys limit, the rules for every service
// check its image's pin, its pull_policy and its log, and
// writerProfileProblems the profiles it must start with.
func volumeWriterProblems(model composeModel, dir string, w volumeWriter) []string {
	s, ok := model.Services[w.service]
	if !ok {
		return []string{fmt.Sprintf("Compose's model has no %s service, which runs %s to make what other services read from the secrets volume", w.service, w.script)}
	}
	owner := model.Services[w.imageOf]
	var problems []string
	if s.Image != owner.Image {
		problems = append(problems, fmt.Sprintf("service %s image %q, want %s's, %q, %s", w.service, s.Image, w.imageOf, owner.Image, w.why))
	}
	for _, profile := range unlisted(slices.Clone(s.Profiles), owner.Profiles) {
		problems = append(problems, fmt.Sprintf("service %s starts with profile %s, which %s's profiles %q don't list, so that profile would need an image it has no other use for", w.service, profile, w.imageOf, owner.Profiles))
	}
	if s.User != "0" {
		problems = append(problems, fmt.Sprintf("service %s user %q, want \"0\", root, since a new volume's folder is root's", w.service, s.User))
	}
	if s.NetworkMode != "none" {
		problems = append(problems, fmt.Sprintf("service %s network_mode %q, want none, so a service that can write every secret reaches no network", w.service, s.NetworkMode))
	}
	if want := []string{"/bin/sh", w.target}; !slices.Equal(s.Entrypoint, want) {
		problems = append(problems, fmt.Sprintf("service %s entrypoint %q, want %q, so it runs %s and nothing else", w.service, s.Entrypoint, want, w.script))
	}
	if want := w.mounts(dir); !slices.Equal(s.Volumes, want) {
		problems = append(problems, fmt.Sprintf("service %s mounts %+v, want only %+v: the whole secrets volume, writable, and %s, bound read-only, so it reaches nothing else", w.service, s.Volumes, want, w.script))
	}
	return problems
}

// requires reports whether s's depends_on, as Compose's model holds it, names
// the service other, whatever the condition, and doesn't say required: false,
// with which s starts where other's profiles leave it out.
func requires(s composeService, other string) bool {
	raw, _ := s.raw.(map[string]any)
	dependsOn, _ := raw["depends_on"].(map[string]any)
	dependency, ok := dependsOn[other]
	settings, _ := dependency.(map[string]any)
	return ok && settings["required"] != false
}

// writerProfileProblems returns a problem for each profile of each service of
// model that requires one of volumeWriters, as requires finds it, that the
// writer's own profiles don't list: up with that profile alone would leave
// out the service it waits for, and so couldn't start it.
func writerProfileProblems(model composeModel) []string {
	var problems []string
	for _, w := range volumeWriters {
		profiles := model.Services[w.service].Profiles
		for _, name := range slices.Sorted(maps.Keys(model.Services)) {
			s := model.Services[name]
			if !requires(s, w.service) {
				continue
			}
			for _, profile := range unlisted(slices.Clone(s.Profiles), profiles) {
				problems = append(problems, fmt.Sprintf("service %s waits for the %s service, but starts with profile %s, which the %s service's profiles %q don't list, so up with that profile alone can't start it: want each profile of a service that waits for it among them", name, w.service, profile, w.service, profiles))
			}
		}
	}
	return problems
}

// finished is a depends_on's entry, as Compose's model holds it, for a
// service that must have finished first, or, if it isn't required, must have
// if the profiles up names start it at all.
func finished(required bool) map[string]any {
	return map[string]any{"condition": "service_completed_successfully", "required": required}
}

// certsReaders are the services that read a file make-certs.sh makes, each
// with whether it requires the certs service. Grafana doesn't: it starts with
// the profiles that have no ClickHouse too, and no certs service.
var certsReaders = map[string]bool{clickhouseService: true, collectorService: true, kafkaSetupService: true, sharedService: false}

// healthyDependencies are the services that a service mounting the secrets
// volume also waits for to be healthy, by service: kafka-setup signs in to
// ClickHouse, which is healthy once its server takes connections on the
// network, and makes a table that reads the topic as the clickhouse user,
// which Kafka is healthy once it has made.
var healthyDependencies = map[string][]string{kafkaSetupService: {clickhouseService, kafkaService}}

// wantedDependsOn returns the depends_on, as Compose's model holds it, that
// the service name, which mounts the secrets volume, must have: the secrets
// service's finishing, the certs service's, as certsReaders says, and each of
// its healthyDependencies being healthy.
func wantedDependsOn(name string) map[string]any {
	want := map[string]any{secretsService: finished(true)}
	if required, ok := certsReaders[name]; ok {
		want[certsService] = finished(required)
	}
	for _, other := range healthyDependencies[name] {
		want[other] = map[string]any{"condition": "service_healthy", "required": true}
	}
	return want
}

// dependsOnProblems returns the problem dependsOnProblem finds with each
// service of model, by name.
func dependsOnProblems(model composeModel) []string {
	var problems []string
	for _, name := range slices.Sorted(maps.Keys(model.Services)) {
		if problem := dependsOnProblem(name, model.Services[name]); problem != "" {
			problems = append(problems, problem)
		}
	}
	return problems
}

// dependsOnProblem returns the problem with the depends_on of s, the service
// name, or "" if there's none: a service that mounts the secrets volume, but
// the secrets service, depends on the secrets service's finishing, so its
// secrets are there when it starts, and on nothing else but the certs
// service's, if it's one of certsReaders, and its healthyDependencies being
// healthy; any other service depends on nothing.
// The secrets service may set no depends_on, which secretsServiceKeys
// doesn't list.
func dependsOnProblem(name string, s composeService) string {
	raw, _ := s.raw.(map[string]any)
	dependsOn, set := raw["depends_on"]
	mounts := slices.ContainsFunc(s.Volumes, func(v composeServiceVolume) bool { return v.Type == "volume" && v.Source == secretsVolume })
	switch {
	case name == secretsService:
		return ""
	case mounts && !reflect.DeepEqual(dependsOn, wantedDependsOn(name)):
		return fmt.Sprintf("service %s mounts the secrets volume, but its depends_on is %v, want only %v: %s's finishing, so it starts once make-secrets.sh has made its secrets, the certs service's, as certsReaders lists it, and what healthyDependencies lists for it being healthy", name, dependsOn, wantedDependsOn(name), secretsService)
	case !mounts && set:
		return fmt.Sprintf("service %s sets depends_on but mounts no folder of the secrets volume, want none: depends_on is for waiting on the secrets alone", name)
	}
	return ""
}

// projectSecretsVolume returns the Docker volume secretsVolumeName names in
// model's project, as Compose fills it in from the project's name.
func projectSecretsVolume(model composeModel) string {
	return strings.ReplaceAll(secretsVolumeName, "${"+composeProjectName+"}", model.Name)
}

// secretsVolumeProblems returns what's wrong with model's top-level secrets
// volume: it must be external, named exactly secretsVolumeName, and hold
// nothing else, so Compose neither makes nor removes it, down -v keeps the
// secrets, and each checkout's project has its own; and no other top-level
// volume may be the same Docker volume, as volumeName finds it, which the
// mount rules, reading each mount of it by its key, wouldn't see.
func secretsVolumeProblems(model composeModel) []string {
	volumes, _ := model.raw["volumes"].(map[string]any)
	var problems []string
	if want := map[string]any{"external": true, "name": secretsVolumeName}; !reflect.DeepEqual(volumes[secretsVolume], want) {
		problems = append(problems, fmt.Sprintf("top-level volume %s is %v, want external: true and name: %s alone, so Compose neither makes nor removes it, and each checkout's project has its own", secretsVolume, volumes[secretsVolume], secretsVolumeName))
	}
	shared := projectSecretsVolume(model)
	for _, key := range keysOf(volumes) {
		if key != secretsVolume && volumeName(model, key) == shared {
			problems = append(problems, fmt.Sprintf("top-level volume %s is Docker's %s, the secrets volume, under another key, want it mounted as %s alone, so the mount rules see each mount of it", key, shared, secretsVolume))
		}
	}
	return problems
}

// madeFileProblems returns the problems serviceMadeFileProblems finds with
// each service of model, by name, made holding the files make-secrets.sh
// makes, by folder.
func madeFileProblems(model composeModel, made map[string][]string) []string {
	var problems []string
	for _, name := range slices.Sorted(maps.Keys(model.Services)) {
		problems = append(problems, serviceMadeFileProblems(name, model.Services[name], made[name])...)
	}
	return problems
}

// serviceMadeFileProblems returns a problem for each *_FILE setting of s, the
// service name, that names a file in secretsMount, written out, that isn't
// one of made, the files make-secrets.sh makes in its folder: the service
// would stop, or start without its secret. Then, held to the same rule, a
// problem for each such file a setting reads through Grafana's $__file{}, as
// settingFileReads finds them, whatever its name. A setting naming any other
// file fileSettingProblems finds.
func serviceMadeFileProblems(name string, s composeService, made []string) []string {
	var problems []string
	for _, key := range slices.Sorted(maps.Keys(s.Environment)) {
		value := s.Environment[key]
		if strings.HasSuffix(key, "_FILE") && inSecretsMount(value) && !slices.Contains(made, path.Base(*value)) {
			problems = append(problems, fmt.Sprintf("service %s sets %s to %s, a file make-secrets.sh doesn't make in its folder of the secrets volume, which holds %q, want one it always makes", name, key, *value, made))
		}
		for _, file := range settingFileReads(value) {
			if inSecretsMount(&file) && !slices.Contains(made, path.Base(file)) {
				problems = append(problems, fmt.Sprintf("service %s reads %s through $__file{} in %s, a file make-secrets.sh doesn't make in its folder of the secrets volume, which holds %q, want one it always makes", name, file, key, made))
			}
		}
	}
	return problems
}

// fileSettingPins are the settings that must each name one file, by service
// and setting: the stores' *_FILE ones, and Grafana's two that it reads
// through $__file{}, as Compose's model holds them, $$ and all. Pointed at
// another file of its folder, a setting would give its user another's
// password, and misspelt, it would be ignored, leaving Grafana on its
// published default key; either way the setting could still name a file
// make-secrets.sh makes, which is all madeFileProblems checks, and the stack
// tests sign in as neither Postgres's superuser nor with Grafana's key.
var fileSettingPins = map[string]map[string]string{
	"postgres":   {"POSTGRES_PASSWORD_FILE": "/run/secrets/superuser"},
	"clickhouse": {"CLICKHOUSE_PASSWORD_FILE": "/run/secrets/admin"},                                                                            //nolint:gosec // G101: a setting's name and a file's path, not a password.
	"grafana":    {"GF_SECURITY_ADMIN_PASSWORD": "$$__file{/run/secrets/admin}", "GF_SECURITY_SECRET_KEY": "$$__file{/run/secrets/secret-key}"}, //nolint:gosec // G101: settings' names and reads of files, not secrets.
}

// fileSettingPinProblems returns a problem for each of fileSettingPins that
// its service in model doesn't set, or sets to another file.
func fileSettingPinProblems(model composeModel) []string {
	var problems []string
	for _, name := range slices.Sorted(maps.Keys(fileSettingPins)) {
		env, pins := model.Services[name].Environment, fileSettingPins[name]
		for _, key := range slices.Sorted(maps.Keys(pins)) {
			value, ok := env[key]
			switch {
			case !ok:
				problems = append(problems, fmt.Sprintf("service %s doesn't set %s, want it %s, so the service reads that secret from its file", name, key, pins[key]))
			case value == nil || *value != pins[key]:
				problems = append(problems, fmt.Sprintf("service %s sets %s to %s, want %s, so the service reads that secret and no other", name, key, settingText(value), pins[key]))
			}
		}
	}
	return problems
}

// compose.yaml's secrets service runs make-secrets.sh as it must, and its
// certs service make-certs.sh, each starting with each profile of every
// service that requires it; each service mounting the secrets volume waits
// for the one, and for the other if it reads a certificate, and no other
// waits for anything;
// the secrets volume is external, named as it must be, and under no other
// key; each *_FILE setting, and each file a setting reads through Grafana's
// $__file{}, names a file make-secrets.sh always makes in the service's own
// folder, and each of fileSettingPins its own.
func TestSecretsVolumeFollowsItsRules(t *testing.T) {
	dir, err := filepath.Abs(".")
	if err != nil {
		t.Fatalf("find the prototypes folder: %v", err)
	}
	model := prototypesModel(t)
	problems := allVolumeWriterProblems(model, dir)
	problems = append(problems, writerProfileProblems(model)...)
	problems = append(problems, dependsOnProblems(model)...)
	problems = append(problems, secretsVolumeProblems(model)...)
	problems = append(problems, fileSettingPinProblems(model)...)
	for _, problem := range append(problems, madeFileProblems(model, madeSecrets(t))...) {
		t.Error(problem)
	}
}

// pinsModel is Compose's model of the services fileSettingPins names, each
// breaking a pin: postgres's superuser reading the writer's file, clickhouse
// setting no admin's file, and grafana naming its admin's with no value and
// its key's in the image's __FILE form, which Grafana reads through no
// $__file{}.
const pinsModel = `{"services": {
"postgres": {"environment": {"POSTGRES_PASSWORD_FILE": "/run/secrets/writer"}},
"clickhouse": {"environment": {"CLICKHOUSE_PASSWORD": "x"}},
"grafana": {"environment": {"GF_SECURITY_ADMIN_PASSWORD": null, "GF_SECURITY_SECRET_KEY__FILE": "/run/secrets/secret-key"}}
}}`

// The pin rule finds each setting fileSettingPins names that's pointed at
// another file, unset, named with no value, or set in the image's __FILE
// form in place of Grafana's $__file{}, and passes the settings as they must
// be.
func TestFileSettingPinRuleFindsEachProblem(t *testing.T) {
	requireProblems(t, fileSettingPinProblems(decodeModel(t, []byte(pinsModel))),
		"service clickhouse doesn't set CLICKHOUSE_PASSWORD_FILE, want it /run/secrets/admin,",
		"service grafana sets GF_SECURITY_ADMIN_PASSWORD to no value, which Compose takes from its shell, want $$__file{/run/secrets/admin},",
		"service grafana doesn't set GF_SECURITY_SECRET_KEY, want it $$__file{/run/secrets/secret-key},",
		`service postgres sets POSTGRES_PASSWORD_FILE to "/run/secrets/writer", want /run/secrets/superuser,`,
	)
	good := composeModel{Services: map[string]composeService{}}
	for name, pins := range fileSettingPins {
		env := composeEnvironment{}
		for key, value := range pins {
			env[key] = &value
		}
		good.Services[name] = composeService{Environment: env}
	}
	requireProblems(t, fileSettingPinProblems(good))
}

// secretsFileRead matches a file a script or a config reads from its service's
// folder of the secrets volume, and holds its name: /run/secrets/<name>, or
// <name> after a variable naming the folder, as
// ${TELEMETRY_SECRETS_DIR:-/run/secrets}/<name> and $users_secrets/<name>
// write it.
var secretsFileRead = regexp.MustCompile(`secrets\}?/([A-Za-z0-9_.-]+)`)

// secretsReadProblems returns a problem for each file that the files under
// folder, the service's scripts or configs, or folder itself if it's one,
// read from its folder of the secrets volume, as secretsFileRead finds them,
// that isn't one of made, the files made in its folder, then one unless they
// read each of want, so a scan that finds nothing can't pass.
func secretsReadProblems(t *testing.T, service, folder string, made, want []string) []string {
	t.Helper()
	var reads []string
	err := filepath.WalkDir(folder, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		for _, m := range secretsFileRead.FindAllStringSubmatch(readFile(t, path), -1) {
			reads = append(reads, m[1])
		}
		return nil
	})
	if err != nil {
		t.Fatalf("read %s: %v", folder, err)
	}
	slices.Sort(reads)
	reads = slices.Compact(reads)
	var problems []string
	for _, name := range reads {
		if !slices.Contains(made, name) {
			problems = append(problems, fmt.Sprintf("%s reads %s from the %s service's folder of the secrets volume, a file neither script makes there, which holds %q", folder, name, service, made))
		}
	}
	if !slices.Equal(reads, want) {
		problems = append(problems, fmt.Sprintf("%s reads %q from the %s service's folder of the secrets volume, want %q", folder, reads, service, want))
	}
	return problems
}

// Each file the stores' init scripts read from their folder of the secrets
// volume is one make-secrets.sh makes in that folder, so a file renamed in
// one but not the other fails here, not only in the stack tests, which CI
// doesn't run: postgres/initdb's role passwords, and clickhouse/initdb's
// users' and its admin's, the Collector example's two users' and the kafka
// profile's kafka_setup among them.
func TestInitScriptsReadFilesMakeSecretsMakes(t *testing.T) {
	made := madeSecrets(t)
	for service, want := range map[string][]string{"postgres": {"grafana", "writer"}, "clickhouse": {"admin", "grafana", "ingest", "kafka_setup", "otel_reader", "otel_writer"}} {
		for _, problem := range secretsReadProblems(t, service, filepath.Join(service, "initdb"), made[service], want) {
			t.Error(problem)
		}
	}
}

// Each certificate ClickHouse's server and its own clients read, and
// kafka-setup.sh, is a file the two scripts make in that service's folder.
// The Collector's TestCollectorConfigFollowsItsRules checks, and Grafana's
// TestGrafanaReadsEachFileFromItsOwnSecrets.
func TestTLSConfigsReadFilesTheScriptsMake(t *testing.T) {
	made := madeWithCerts(t)
	for _, r := range []struct {
		service, files string
		want           []string
	}{
		{clickhouseService, "clickhouse/config.d", []string{"tls.pem"}},
		{clickhouseService, "clickhouse/client", []string{"ca.crt"}},
		{kafkaSetupService, kafkaSetup.file, []string{"clickhouse", "clickhouse-ca.crt", "kafka"}},
	} {
		for _, problem := range secretsReadProblems(t, r.service, filepath.FromSlash(r.files), made[r.service], r.want) {
			t.Error(problem)
		}
	}
}

// The read rule finds a file read from the secrets folder, in each way the
// scripts write it, that isn't made there, and reads that aren't the ones
// wanted; a script reading the files it's made passes.
func TestSecretsReadRuleFindsEachProblem(t *testing.T) {
	folder := t.TempDir()
	writeFile(t, folder, "01-a.sql", "\\set a `cat /run/secrets/writer`\n\\set b `cat /run/secrets/writr`\n")
	writeFile(t, folder, "02-b.sh", `x="$(<"${TELEMETRY_SECRETS_DIR:-/run/secrets}/admn")"`+"\n"+`y=$(<"$users_secrets/ingest")`+"\n")
	requireProblems(t, secretsReadProblems(t, "store", folder, []string{"admin", "ingest", "writer"}, []string{"admin", "ingest", "writer"}),
		"reads admn from the store service's folder of the secrets volume, a file neither script makes there,",
		"reads writr from the store service's folder",
		`reads ["admn" "ingest" "writer" "writr"] from the store service's folder of the secrets volume, want ["admin" "ingest" "writer"]`,
	)
	writeFile(t, folder, "01-a.sql", "\\set a `cat /run/secrets/writer`\n")
	writeFile(t, folder, "02-b.sh", `x="$(<"${TELEMETRY_SECRETS_DIR:-/run/secrets}/admin")"`+"\n"+`y=$(<"$users_secrets/ingest")`+"\n")
	requireProblems(t, secretsReadProblems(t, "store", folder, []string{"admin", "ingest", "writer"}, []string{"admin", "ingest", "writer"}))
}

// make-secrets.sh makes a folder for each service that mounts the secrets
// volume, volumeWriters, which mount it whole, aside, and only those, so each
// service has its folder whichever profile starts.
func TestMakeSecretsMakesAFolderForEachService(t *testing.T) {
	model := prototypesModel(t)
	var want []string
	for _, name := range slices.Sorted(maps.Keys(model.Services)) {
		if !isVolumeWriter(name) && slices.ContainsFunc(model.Services[name].Volumes, func(v composeServiceVolume) bool { return v.Source == secretsVolume }) {
			want = append(want, name)
		}
	}
	if got := slices.Sorted(maps.Keys(madeSecrets(t))); !slices.Equal(got, want) {
		t.Errorf("make-secrets.sh makes the folders %q, want one for each service that mounts the secrets volume, %q", got, want)
	}
}

// writersModel returns Compose's model, of a Compose file in /p/prototypes, of
// a grafana, a clickhouse, and each of volumeWriters as it must be.
func writersModel() composeModel {
	model := composeModel{Services: map[string]composeService{
		sharedService:     {Image: testImage, Profiles: []string{"a", "b"}},
		clickhouseService: {Image: "store:1" + testDigest, Profiles: []string{"a"}},
	}}
	for _, w := range volumeWriters {
		owner := model.Services[w.imageOf]
		model.Services[w.service] = composeService{
			Image: owner.Image, Profiles: owner.Profiles, User: "0", NetworkMode: "none",
			Entrypoint: composeStrings{"/bin/sh", w.target}, Volumes: w.mounts("/p/prototypes"),
		}
	}
	return model
}

// The volume writer rule finds, in the secrets service and in the certs
// service, another image than the one it must run on, a profile that image's
// service lacks, another user, a network, something run but its script by
// /bin/sh, and any mount but the whole volume, writable, and the script,
// read-only; and a model without the service. Each as it must be passes.
func TestVolumeWriterRuleFindsEachProblem(t *testing.T) {
	requireProblems(t, allVolumeWriterProblems(writersModel(), "/p/prototypes"))
	for _, w := range volumeWriters {
		t.Run(w.service, func(t *testing.T) {
			broken := writersModel()
			broken.Services[w.service] = composeService{
				Image: "other:1" + testDigest, Profiles: []string{"a", "c"}, User: "472", NetworkMode: "bridge",
				Entrypoint: composeStrings{w.target},
				Volumes:    []composeServiceVolume{{Type: "volume", Source: secretsVolume, Target: secretsMount, ReadOnly: true}},
			}
			requireProblems(t, volumeWriterProblems(broken, "/p/prototypes", w),
				"service "+w.service+` image "other:1@sha256:`,
				"service "+w.service+" starts with profile c, which "+w.imageOf+"'s profiles ",
				"service "+w.service+` user "472", want "0",`,
				"service "+w.service+` network_mode "bridge", want none,`,
				"service "+w.service+` entrypoint ["`+w.target+`"], want ["/bin/sh" "`+w.target+`"],`,
				"service "+w.service+" mounts [",
			)
			requireProblems(t, volumeWriterProblems(composeModel{}, "/p/prototypes", w), "Compose's model has no "+w.service+" service,")
		})
	}
}

// waitingServicesModel is Compose's model of a secrets service and of
// services that wait for it: a grafana with one profile beyond the secrets
// service's, as grafana's prometheus once was, a new store under a new
// profile, and one with only one of the secrets service's profiles; of a
// certs service, which a service with one profile beyond its own requires,
// and which grafana, with more of them, doesn't; and of a service under
// another profile that waits for nothing.
const waitingServicesModel = `{"services": {
"secrets": {"profiles": ["a", "b"]},
"certs": {"profiles": ["a"], "depends_on": {"secrets": {"condition": "service_completed_successfully", "required": true}}},
"grafana": {"profiles": ["a", "b", "c"], "depends_on": {"secrets": {"condition": "service_completed_successfully", "required": true},
	"certs": {"condition": "service_completed_successfully", "required": false}}},
"reader": {"profiles": ["a", "b"], "depends_on": {"certs": {"condition": "service_completed_successfully", "required": true}}},
"store": {"profiles": ["d"], "depends_on": {"secrets": {"condition": "service_completed_successfully", "required": true}}},
"waits": {"profiles": ["b"], "depends_on": {"secrets": {"condition": "service_completed_successfully", "required": true}}},
"loner": {"profiles": ["e"]}
}}`

// The writer profile rule finds each profile of a service that requires the
// secrets service, or the certs service, that the writer's profiles don't
// list, naming the service and the profile: grafana's one beyond the secrets
// service's, the new store's, and the reader's one beyond the certs
// service's. With those profiles added, nothing fails; a service waiting with
// only the writer's profiles, one waiting for the certs service without
// requiring it, and one under another profile that waits for nothing, pass
// either way.
func TestWriterProfileRuleFindsEachProblem(t *testing.T) {
	requireProblems(t, writerProfileProblems(decodeModel(t, []byte(waitingServicesModel))),
		`service grafana waits for the secrets service, but starts with profile c, which the secrets service's profiles ["a" "b"] don't list,`,
		"service store waits for the secrets service, but starts with profile d,",
		`service reader waits for the certs service, but starts with profile b, which the certs service's profiles ["a"] don't list,`,
	)
	fixed := strings.NewReplacer(`"secrets": {"profiles": ["a", "b"]}`, `"secrets": {"profiles": ["a", "b", "c", "d"]}`,
		`"certs": {"profiles": ["a"]`, `"certs": {"profiles": ["a", "b"]`).Replace(waitingServicesModel)
	requireProblems(t, writerProfileProblems(decodeModel(t, []byte(fixed))))
}

// dependsOnModel is Compose's model of services that mount the secrets
// volume, one waiting for the secrets service as it must, one with no
// depends_on, one waiting for it only to start, one also waiting for
// another, and of services that don't, one with no depends_on, one waiting
// for the secrets service, and of the secrets service itself.
var dependsOnModel = `{"services": {
"waits": {"volumes": [` + ownSecrets("waits") + `], "depends_on": {"secrets": {"condition": "service_completed_successfully", "required": true}}},
"nowait": {"volumes": [` + ownSecrets("nowait") + `]},
"started": {"volumes": [` + ownSecrets("started") + `], "depends_on": {"secrets": {"condition": "service_started", "required": true}}},
"more": {"volumes": [` + ownSecrets("more") + `], "depends_on": {"secrets": {"condition": "service_completed_successfully", "required": true},
	"grafana": {"condition": "service_started", "required": true}}},
"plain": {},
"needless": {"depends_on": {"secrets": {"condition": "service_completed_successfully", "required": true}}},
"secrets": {"volumes": [{"type": "volume", "source": "secrets", "target": "/run/secrets"}]}
}}`

// The depends_on rule finds a service mounting the secrets volume that
// doesn't wait for the secrets service's finishing alone, and one that
// mounts none but waits; a service waiting as it must, one with no secrets
// and no depends_on, and the secrets service pass.
func TestDependsOnRuleFindsEachProblem(t *testing.T) {
	requireProblems(t, dependsOnProblems(decodeModel(t, []byte(dependsOnModel))),
		"service more mounts the secrets volume, but its depends_on is map[",
		"service needless sets depends_on but mounts no folder of the secrets volume,",
		"service nowait mounts the secrets volume, but its depends_on is <nil>,",
		"service started mounts the secrets volume, but its depends_on is map[",
	)
}

// The depends_on rule lets kafka-setup alone wait for clickhouse and kafka
// beside the secrets, and only for both to be healthy: kafka-setup waiting
// for both passes; waiting for one, for one only to start, or for neither
// fails, as does another service waiting for both.
func TestDependsOnRuleAllowsKafkaSetupItsHealthyServices(t *testing.T) {
	// made waits for the secrets and certificates to be made, and healthy for
	// both services.
	const made = `"secrets": {"condition": "service_completed_successfully", "required": true}, "certs": {"condition": "service_completed_successfully", "required": true}`
	const healthy = `"clickhouse": {"condition": "service_healthy", "required": true}, "kafka": {"condition": "service_healthy", "required": true}`
	for _, r := range []struct {
		desc, service, dependsOn string
		want                     []string
	}{
		{"kafka-setup waiting for both", "kafka-setup", made + ", " + healthy, nil},
		{"kafka-setup waiting for clickhouse alone", "kafka-setup", made + `, "clickhouse": {"condition": "service_healthy", "required": true}`,
			[]string{"service kafka-setup mounts the secrets volume, but its depends_on is map["}},
		{"kafka-setup waiting for kafka only to start", "kafka-setup",
			made + `, "clickhouse": {"condition": "service_healthy", "required": true}, "kafka": {"condition": "service_started", "required": true}`,
			[]string{"service kafka-setup mounts the secrets volume, but its depends_on is map["}},
		{"kafka-setup waiting for the secrets alone", "kafka-setup", made, []string{"service kafka-setup mounts the secrets volume, but its depends_on is map["}},
		{"another service waiting for both", "clickhouse", made + ", " + healthy, []string{"service clickhouse mounts the secrets volume, but its depends_on is map["}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			model := `{"services": {"` + r.service + `": {"volumes": [` + ownSecrets(r.service) + `], "depends_on": {` + r.dependsOn + `}}}}`
			requireProblems(t, dependsOnProblems(decodeModel(t, []byte(model))), r.want...)
		})
	}
}

// The depends_on rule has each service that reads a certificate wait for the
// certs service's finishing, and no other: clickhouse and the collector
// requiring it, and grafana not, pass. Grafana requiring it, which would stop
// it under a profile without ClickHouse, fails, and so does clickhouse not
// requiring it, the collector waiting for the secrets alone, postgres waiting
// for it, and the certs service waiting for itself.
func TestDependsOnRuleAsksCertsOfTheirReaders(t *testing.T) {
	const made = `"secrets": {"condition": "service_completed_successfully", "required": true}`
	const certs = made + `, "certs": {"condition": "service_completed_successfully", "required": %t}`
	for _, r := range []struct {
		service, dependsOn string
		passes             bool
	}{
		{"clickhouse", fmt.Sprintf(certs, true), true},
		{"clickhouse", fmt.Sprintf(certs, false), false},
		{"collector", fmt.Sprintf(certs, true), true},
		{"collector", made, false},
		{"grafana", fmt.Sprintf(certs, false), true},
		{"grafana", fmt.Sprintf(certs, true), false},
		{"postgres", made, true},
		{"postgres", fmt.Sprintf(certs, true), false},
		{"certs", made, true},
		{"certs", fmt.Sprintf(certs, true), false},
	} {
		model := `{"services": {"` + r.service + `": {"volumes": [` + ownSecrets(r.service) + `], "depends_on": {` + r.dependsOn + `}}}}`
		var want []string
		if !r.passes {
			want = []string{"service " + r.service + " mounts the secrets volume, but its depends_on is map["}
		}
		requireProblems(t, dependsOnProblems(decodeModel(t, []byte(model))), want...)
	}
}

// The secrets volume rule finds a secrets volume that isn't external, one
// with another name, the project's name written out, one shared by every
// checkout or a variable a shell or .env sets among them, or with a driver,
// and none at all; and another key naming the same Docker volume, by the
// project's name written out or by the variable. The secrets volume as it
// must be passes.
func TestSecretsVolumeRuleFindsEachProblem(t *testing.T) {
	good := `{"external": true, "name": "` + secretsVolumeName + `"}`
	for entry, want := range map[string][]string{
		good:                                    nil,
		`{"name": "` + secretsVolumeName + `"}`: {"top-level volume secrets is map[name:"},
		`{"external": true, "name": "p-secrets"}`:                                                 {"top-level volume secrets is map[external:true name:p-secrets],"},
		`{"external": true, "name": "telemetry-prototypes-secrets"}`:                              {"top-level volume secrets is map[external:true name:telemetry-prototypes-secrets],"},
		`{"external": true, "name": "${TELEMETRY_SECRETS_VOLUME:-telemetry-prototypes-secrets}"}`: {"top-level volume secrets is map[external:true name:${TELEMETRY_SECRETS_VOLUME"},
		`{"external": true, "name": "${COMPOSE_PROJECT_NAME:-telemetry}-secrets"}`:                {"top-level volume secrets is map[external:true name:${COMPOSE_PROJECT_NAME:-telemetry}-secrets],"},
		`{"external": true, "name": "` + secretsVolumeName + `", "driver": "x"}`:                  {"top-level volume secrets is map[driver:x"},
	} {
		requireProblems(t, secretsVolumeProblems(decodeModel(t, []byte(`{"name": "p", "volumes": {"secrets": `+entry+`}}`))), want...)
	}
	requireProblems(t, secretsVolumeProblems(decodeModel(t, []byte(`{"volumes": {"other": {"name": "p_other"}}}`))), "top-level volume secrets is <nil>,")
	aliased := `{"name": "p", "volumes": {"secrets": ` + good + `, "alias": {"name": "p-secrets"}, "copy": {"external": true, "name": "` + secretsVolumeName + `"}}}`
	requireProblems(t, secretsVolumeProblems(decodeModel(t, []byte(aliased))),
		"top-level volume alias is Docker's p-secrets, the secrets volume, under another key,",
		"top-level volume copy is Docker's p-secrets,",
	)
}

// madeFileModel is Compose's model of a service whose *_FILE settings name a
// file make-secrets.sh makes in its folder and one it doesn't, beside one
// naming a file elsewhere, which fileSettingProblems finds, and whose
// settings read through Grafana's $__file{} a file it makes and one it
// doesn't, and of a service with no folder of its own.
const madeFileModel = `{"services": {
"store": {"environment": {"A_FILE": "/run/secrets/admin", "B__FILE": "/run/secrets/missing", "C_FILE": "/etc/c", "PLAIN": "/run/secrets/x",
	"D_PASSWORD": "$$__file{/run/secrets/admin}", "E_SECRET_KEY": "$$__file{/run/secrets/secret-key}"}},
"other": {"environment": {"X_FILE": "/run/secrets/admin"}}
}}`

// The made-file rule finds a *_FILE setting, or a setting reading through
// $__file{}, naming a file in /run/secrets that make-secrets.sh doesn't make
// in the service's folder, and one for a service it makes no folder for; one
// it makes, by either, one naming a file elsewhere, and a setting that's
// neither pass.
func TestMadeFileRuleFindsEachProblem(t *testing.T) {
	requireProblems(t, madeFileProblems(decodeModel(t, []byte(madeFileModel)), map[string][]string{"store": {"admin"}}),
		`service other sets X_FILE to /run/secrets/admin, a file make-secrets.sh doesn't make in its folder of the secrets volume, which holds [],`,
		`service store sets B__FILE to /run/secrets/missing, a file make-secrets.sh doesn't make`,
		`service store reads /run/secrets/secret-key through $__file{} in E_SECRET_KEY, a file make-secrets.sh doesn't make in its folder of the secrets volume, which holds ["admin"],`,
	)
}

// secretsMountModel is Compose's model, of a Compose file in /p/prototypes,
// of services mounting the secrets volume: one its own folder, read-only, at
// /run/secrets, then one another service's folder, one a folder in its own,
// one the whole volume, one its own folder writable, one its own folder
// elsewhere, and a grafana mounting another's folder; and of the secrets and
// certs services, each mounting the whole volume, writable, and its script,
// which the volume writer rule checks instead.
var secretsMountModel = `{"services": {
"own": {"profiles": ["own"], "volumes": [` + ownSecrets("own") + `]},
"others": {"profiles": ["others"], "volumes": [` + ownSecrets("grafana") + `]},
"inner": {"profiles": ["inner"], "volumes": [` + ownSecrets("inner/x") + `]},
"whole": {"profiles": ["whole"], "volumes": [{"type": "volume", "source": "secrets", "target": "/run/secrets", "read_only": true}]},
"writable": {"profiles": ["writable"], "volumes": [{"type": "volume", "source": "secrets", "target": "/run/secrets", "volume": {"subpath": "writable"}}]},
"elsewhere": {"profiles": ["elsewhere"], "volumes": [{"type": "volume", "source": "secrets", "target": "/s", "read_only": true, "volume": {"subpath": "elsewhere"}}]},
"grafana": {"profiles": ["own"], "volumes": [` + ownSecrets("own") + `]},
"secrets": {"profiles": ["own"], "volumes": [{"type": "volume", "source": "secrets", "target": "/run/secrets"},
	{"type": "bind", "source": "/p/prototypes/secrets/make-secrets.sh", "target": "/make-secrets.sh", "read_only": true}]},
"certs": {"profiles": ["own"], "volumes": [{"type": "volume", "source": "secrets", "target": "/run/secrets"},
	{"type": "bind", "source": "/p/prototypes/secrets/make-certs.sh", "target": "/make-certs.sh", "read_only": true}]}
}}`

// The mount rule finds each mount of the secrets volume but a service's own
// folder, read-only, at /run/secrets, grafana's included, and lets each such
// mount hold volume.subpath; the secrets and certs services' mounts pass it.
func TestMountRuleFindsEachSecretsMountProblem(t *testing.T) {
	model := decodeModel(t, []byte(secretsMountModel))
	requireProblems(t, mountProblems(model, model, "/p/prototypes"),
		`service elsewhere mounts the secrets volume's folder "elsewhere" at /s, read-only true, want its own folder,`,
		`service grafana mounts the secrets volume's folder "own" at /run/secrets, read-only true,`,
		`service inner mounts the secrets volume's folder "inner/x" at /run/secrets,`,
		`service others mounts the secrets volume's folder "grafana" at /run/secrets,`,
		`service whole mounts the secrets volume's folder "" at /run/secrets,`,
		`service writable mounts the secrets volume's folder "writable" at /run/secrets, read-only false,`,
	)
}

// sharedSecretsModel is Compose's model of a grafana mounting its own folder
// of the secrets volume, and of services mounting the volume: one its own
// folder, one grafana's, one a folder within grafana's, one the whole volume,
// one a folder whose name only starts like grafana's, one grafana's by
// another key naming the same Docker volume, written out from the project's
// name, and the secrets service, which mounts the whole volume.
var sharedSecretsModel = `{"name": "p", "services": {
"grafana": {"volumes": [` + ownSecrets("grafana") + `]},
"own": {"volumes": [` + ownSecrets("own") + `]},
"same": {"volumes": [` + ownSecrets("grafana") + `]},
"within": {"volumes": [` + ownSecrets("grafana/x") + `]},
"whole": {"volumes": [{"type": "volume", "source": "secrets", "target": "/run/secrets", "read_only": true}]},
"lookalike": {"volumes": [` + ownSecrets("grafana2") + `]},
"aliased": {"volumes": [{"type": "volume", "source": "alias", "target": "/run/secrets", "read_only": true, "volume": {"subpath": "grafana"}}]},
"secrets": {"volumes": [{"type": "volume", "source": "secrets", "target": "/run/secrets"}]}},
"volumes": {"secrets": {"external": true, "name": "` + secretsVolumeName + `"}, "alias": {"name": "p-secrets"}}}`

// The Grafana Cloud settings rule finds a service mounting a part of the
// secrets volume that overlaps grafana's folder: that folder, a folder
// within it, the whole volume, or that folder by another key naming the same
// Docker volume. A service's own folder, one whose name only starts like
// grafana's, and the secrets service pass it.
func TestSharedVolumeRuleComparesFolders(t *testing.T) {
	model := decodeModel(t, []byte(sharedSecretsModel))
	shared := sharedServiceVolumes(model)
	var problems []string
	for _, name := range slices.Sorted(maps.Keys(model.Services)) {
		if name != sharedService && !isVolumeWriter(name) {
			problems = append(problems, sharedVolumeProblems(model, name, shared)...)
		}
	}
	requireProblems(t, problems,
		`service aliased mounts volume alias, Docker's p-secrets, folder "grafana", at /run/secrets, which grafana mounts too,`,
		`service same mounts volume secrets, Docker's p-secrets, folder "grafana",`,
		`service whole mounts volume secrets, Docker's p-secrets, folder "",`,
		`service within mounts volume secrets, Docker's p-secrets, folder "grafana/x",`,
	)
}
