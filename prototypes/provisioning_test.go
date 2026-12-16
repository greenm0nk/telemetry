package prototypes

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// dashboardProvider is Grafana's one dashboard provider, which every
// prototype's dashboards share.
const dashboardProvider = "grafana/provisioning/dashboards/prototypes.yaml"

// provisioningFiles matches each file in each folder under
// grafana/provisioning, which filesGrafanaReads keeps to Grafana's
// provisioning files.
const provisioningFiles = "grafana/provisioning/*/*"

// yamlFiles returns the files that pattern, a glob with no extension,
// matches with either extension Grafana reads YAML from, .yaml or .yml.
func yamlFiles(t *testing.T, pattern string) []string {
	t.Helper()
	var files []string
	for _, ext := range []string{".yaml", ".yml"} {
		matches, err := filepath.Glob(pattern + ext)
		if err != nil {
			t.Fatalf("find %s%s: %v", pattern, ext, err)
		}
		files = append(files, matches...)
	}
	return files
}

// yamlFiles finds a file with either extension Grafana reads YAML from, and
// no other.
func TestYAMLFilesFindsBothExtensions(t *testing.T) {
	dir := t.TempDir()
	want := []string{writeFile(t, dir, "a.yaml", ""), writeFile(t, dir, "b.yml", "")}
	writeFile(t, dir, "c.json", "")
	if got := yamlFiles(t, filepath.Join(dir, "*")); !slices.Equal(got, want) {
		t.Errorf("yamlFiles found %q, want %q", got, want)
	}
}

// provisioningExtensions are the extensions of the files Grafana's
// provisioning reads: .yaml and .yml in every folder, and .json in
// alerting's.
var provisioningExtensions = []string{".yaml", ".yml", ".json"}

// entryUse is what a rule that reads a folder's files does with one of the
// folder's entries.
type entryUse int

const (
	// entryLeftOut is an entry the rule passes over: a folder, or a file
	// Grafana's provisioning doesn't read.
	entryLeftOut entryUse = iota
	// entryRead is a regular file, which the rule reads.
	entryRead
	// entryRefused is an entry that's neither a regular file nor a folder, a
	// symbolic link above all, which the rule refuses rather than read: a
	// link the service reads inside its container can lead there to another
	// file than the one the rule would read on the host.
	entryRefused
)

// modeUse returns what a rule that reads a folder's files does with an entry
// of type mode, the entry's own, never a link's target's: it reads a regular
// file, passes over a folder, and refuses anything else.
func modeUse(mode fs.FileMode) entryUse {
	switch {
	case mode.IsRegular():
		return entryRead
	case mode.IsDir():
		return entryLeftOut
	}
	return entryRefused
}

// grafanaEntryUse returns what the rules that read Grafana's provisioning
// files do with name, an entry of one of Grafana's provisioning folders, of
// type mode: they pass it over unless its extension, lower-cased, is one of
// provisioningExtensions, so a file Grafana doesn't read, such as a .DS_Store
// or an editor's swap file, fails none of them, and they read a file of any
// case rather than miss one; and otherwise do as modeUse says. A name
// starting with a dot, which Grafana reads by its extension alone, is no
// exception.
func grafanaEntryUse(name string, mode fs.FileMode) entryUse {
	if !slices.Contains(provisioningExtensions, strings.ToLower(filepath.Ext(name))) {
		return entryLeftOut
	}
	return modeUse(mode)
}

// filesGrafanaReads returns each entry that pattern, a glob, matches that
// grafanaEntryUse reads, judged by the entry's own type, never a link's
// target's, in the glob's order. It leaves out a symbolic link, which
// the rules can't read as Grafana does, and which refusedEntryProblems
// refuses, so the one rule reports it rather than each rule that reads the
// files. The glob follows a linked folder, but refusedEntryProblems refuses
// that folder too.
func filesGrafanaReads(t *testing.T, pattern string) []string {
	t.Helper()
	matches, err := filepath.Glob(pattern)
	if err != nil {
		t.Fatalf("find %s: %v", pattern, err)
	}
	var files []string
	for _, match := range matches {
		info, err := os.Lstat(match)
		if err != nil {
			t.Fatalf("find %s: %v", match, err)
		}
		if grafanaEntryUse(match, info.Mode()) == entryRead {
			files = append(files, match)
		}
	}
	return files
}

// folderEntry is an entry under a folder, and what modeUse says a rule that
// reads the folder's files does with it.
type folderEntry struct {
	path string
	use  entryUse
}

// folderEntries returns each entry under dir, at any depth, dir itself
// included, in lexical order, with its use as modeUse finds it from the
// entry's own type. It follows no symbolic link, dir included, so a link, to
// a file or a folder or to nothing at all, is an entry of its own, with
// nothing under it: bound into a container, a link can lead there to another
// file or folder than the one it leads to on the host.
func folderEntries(t *testing.T, dir string) []folderEntry {
	t.Helper()
	var entries []folderEntry
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		entries = append(entries, folderEntry{path, modeUse(d.Type())})
		return nil
	})
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	return entries
}

// refusedEntryProblems returns a problem for each entry under dir, a folder
// compose.yaml binds into Grafana's container, that modeUse refuses, as
// folderEntries finds them, at any depth, dir itself included, folders and
// files of every extension alike, naming its path, never what it leads to.
func refusedEntryProblems(t *testing.T, dir string) []string {
	t.Helper()
	var problems []string
	for _, entry := range folderEntries(t, dir) {
		if entry.use == entryRefused {
			problems = append(problems, fmt.Sprintf("%s is neither a regular file nor a folder, a symbolic link say, want only those in Grafana's provisioning and dashboards folders: Grafana follows a link inside its container, where it can lead to another file or folder than the one the rules would read on the host", entry.path))
		}
	}
	return problems
}

// Every entry under the folders compose.yaml binds into Grafana's container,
// grafanaFolderBinds' grafana/provisioning and grafana/dashboards, at any
// depth, each folder itself included, is a regular file or a folder, never a
// symbolic link, as refusedEntryProblems finds them, so the rules read the
// files Grafana reads. grafanaMountProblems holds Grafana to binding those
// folders and no other, so this test reads every folder Grafana reads.
func TestGrafanaReadsNoLink(t *testing.T) {
	for _, bind := range grafanaFolderBinds {
		for _, problem := range refusedEntryProblems(t, filepath.Join(grafanaFolder, bind.folder)) {
			t.Error(problem)
		}
	}
}

// grafanaEntryUse reads a regular file of each extension Grafana's
// provisioning reads, in any case, a name starting with a dot among them;
// passes over a folder, and an entry of any other extension, a link among
// them; and refuses a symbolic link, a device, a named pipe and a socket of
// an extension Grafana reads, by the entry's own type alone.
func TestGrafanaEntryUseRefusesALink(t *testing.T) {
	for _, r := range []struct {
		name string
		mode fs.FileMode
		want entryUse
	}{
		{"a.yaml", 0o644, entryRead},
		{"C.YML", 0o644, entryRead},
		{".x.json", 0o644, entryRead},
		{"d.yaml", fs.ModeDir | 0o755, entryLeftOut},
		{"notes.txt", 0o644, entryLeftOut},
		{"notes.txt", fs.ModeSymlink | 0o777, entryLeftOut},
		{"b.yaml", fs.ModeSymlink | 0o777, entryRefused},
		{"b.yaml", fs.ModeDevice | 0o644, entryRefused},
		{"b.yaml", fs.ModeNamedPipe | 0o644, entryRefused},
		{"b.yaml", fs.ModeSocket | 0o644, entryRefused},
	} {
		if got := grafanaEntryUse(r.name, r.mode); got != r.want {
			t.Errorf("grafanaEntryUse(%s, %v) = %d, want %d", r.name, r.mode, got, r.want)
		}
	}
}

// modeUse, which the local Prometheus's folder rule and Grafana's link rule
// ask of every entry, reads a regular file, passes over a folder, and refuses
// a symbolic link, a device, a named pipe and a socket.
func TestModeUseRefusesALink(t *testing.T) {
	for _, r := range []struct {
		mode fs.FileMode
		want entryUse
	}{
		{0o644, entryRead},
		{fs.ModeDir | 0o755, entryLeftOut},
		{fs.ModeSymlink | 0o777, entryRefused},
		{fs.ModeDevice | 0o644, entryRefused},
		{fs.ModeNamedPipe | 0o644, entryRefused},
		{fs.ModeSocket | 0o644, entryRefused},
	} {
		if got := modeUse(r.mode); got != r.want {
			t.Errorf("modeUse(%v) = %d, want %d", r.mode, got, r.want)
		}
	}
}

// Both rules that read a folder's files find a real symbolic link, one the OS
// makes, at any depth, the folder itself included, and read nothing through
// it, naming each link by its path, never by what it leads to. Grafana's
// rules leave a .yaml link out of the files they read, beside a regular one,
// and refuse it, as they refuse a linked folder that leads to another folder,
// one that leads nowhere, a .yaml link in a real subfolder, two levels down,
// where Grafana's own files sit, and a link in the provisioning folder's own
// place; the local Prometheus's folder rule refuses a .yml link beside a
// clean prometheus.yml, a linked folder beside it, and a link in the folder's
// own place, which then holds no file either. Each link that leads somewhere
// leads to a remote_write, in a file or in a folder's one file, which a rule
// that followed it would find instead. The test skips where the OS refuses to
// make a link, as Windows does without Developer Mode.
func TestFolderRulesRefuseARealLink(t *testing.T) {
	const remoteWrite = "remote_write: [{url: https://example.invalid/push}]\n"
	dir := t.TempDir()
	target := writeFile(t, dir, "target.yml", remoteWrite)
	elsewhere, missing := filepath.Join(dir, "elsewhere"), filepath.Join(dir, "missing")
	grafana, prometheus := filepath.Join(dir, "provisioning"), filepath.Join(dir, "prometheus")
	realSubfolder := filepath.Join(grafana, "datasources-real")
	for _, folder := range []string{elsewhere, grafana, realSubfolder, prometheus} {
		if err := os.Mkdir(folder, 0o700); err != nil {
			t.Fatalf("make %s: %v", folder, err)
		}
	}
	writeFile(t, elsewhere, "ops.yaml", remoteWrite)
	read := writeFile(t, grafana, "a.yaml", "")
	writeFile(t, prometheus, prometheusConfigFile, prometheusConfigLine+"\n")
	fileLink, folderLink, danglingLink := filepath.Join(grafana, "b.yaml"), filepath.Join(grafana, "datasources"), filepath.Join(grafana, "alerting")
	nestedLink := filepath.Join(realSubfolder, "x.yaml")
	prometheusLink, subfolderLink, rootLink := filepath.Join(prometheus, "linked.yml"), filepath.Join(prometheus, "debug"), filepath.Join(dir, "linked-root")
	for link, to := range map[string]string{
		fileLink: target, folderLink: elsewhere, danglingLink: missing, nestedLink: target,
		prometheusLink: target, subfolderLink: elsewhere, rootLink: elsewhere,
	} {
		if err := os.Symlink(to, link); err != nil {
			t.Skipf("this OS refused to make a symbolic link, which this test needs: %v", err)
		}
	}
	if got, want := filesGrafanaReads(t, filepath.Join(grafana, "*")), []string{read}; !slices.Equal(got, want) {
		t.Errorf("filesGrafanaReads found %q, want %q, leaving the links out", got, want)
	}
	const grafanaRefusal = " is neither a regular file nor a folder, a symbolic link say, want only those in Grafana's"
	const prometheusRefusal = " is neither a regular file nor a folder, a symbolic link say, want only those in the local Prometheus's"
	targets := []string{target, elsewhere, missing}
	requireLinkProblems(t, refusedEntryProblems(t, grafana), targets, danglingLink+grafanaRefusal, fileLink+grafanaRefusal, folderLink+grafanaRefusal, nestedLink+grafanaRefusal)
	requireLinkProblems(t, refusedEntryProblems(t, rootLink), targets, rootLink+grafanaRefusal)
	requireLinkProblems(t, prometheusFolderProblems(t, prometheus), targets, subfolderLink+prometheusRefusal, prometheusLink+prometheusRefusal)
	requireLinkProblems(t, prometheusFolderProblems(t, rootLink), targets, rootLink+prometheusRefusal, rootLink+" holds no file")
}

// requireLinkProblems fails the test unless problems hold each of want, as
// requireProblems finds them, and none of them holds any of targets, what the
// links they name lead to: a rule names a link by its path alone.
func requireLinkProblems(t *testing.T, problems, targets []string, want ...string) {
	t.Helper()
	requireProblems(t, problems, want...)
	for _, problem := range problems {
		for _, target := range targets {
			if strings.Contains(problem, target) {
				t.Errorf("problem %q quotes %s, what a link leads to, want only the link's path", problem, target)
			}
		}
	}
}

// requireUnquoted fails the test if any of problems holds any of values, the
// text a rule was given that its problems must leave out, since such text can
// hold a secret.
func requireUnquoted(t *testing.T, problems []string, values ...string) {
	t.Helper()
	for _, problem := range problems {
		for _, value := range values {
			if strings.Contains(problem, value) {
				t.Errorf("problem %q quotes %q, want it left out, since such text can hold a secret", problem, value)
			}
		}
	}
}

// filesGrafanaReads finds a file with each extension Grafana's provisioning
// reads, in any case, a name starting with a dot among them, and leaves out a
// .DS_Store, a .txt file and a folder.
func TestFilesGrafanaReadsFindsEachExtension(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, ".DS_Store", "")
	writeFile(t, dir, "notes.txt", "")
	if err := os.Mkdir(filepath.Join(dir, "d.yaml"), 0o700); err != nil {
		t.Fatalf("make a folder in %s: %v", dir, err)
	}
	want := []string{writeFile(t, dir, ".x.yaml", ""), writeFile(t, dir, "C.YAML", ""), writeFile(t, dir, "a.yml", ""), writeFile(t, dir, "b.json", "")}
	if got := filesGrafanaReads(t, filepath.Join(dir, "*")); !slices.Equal(got, want) {
		t.Errorf("filesGrafanaReads found %q, want %q", got, want)
	}
}

// datasourceFolders names, for each datasource file in
// grafana/provisioning/datasources/ whose dashboards aren't in the subfolder
// of grafana/dashboards/ named for it, the subfolder they're in: the local
// Prometheus, prometheus.yaml, is the ops metrics' other store, which the ops
// dashboards offer beside Grafana Cloud's in their datasource variable.
var datasourceFolders = map[string]string{"prometheus": "ops"}

// The one provider loads every prototype's dashboards: it's the only provider
// file Grafana reads, so no second provider loads them again, and the file's
// only provider; it reads the folder compose.yaml mounts grafana/dashboards
// at, and it makes each subfolder there a Grafana folder of its own. Each
// prototype with a datasource in grafana/provisioning/datasources/ has its
// dashboards in the subfolder named for it, as do the ingest service's ops
// metrics, whose Grafana Cloud datasource is ops.yaml, or in the one
// datasourceFolders names, as the local Prometheus's are.
func TestOneDashboardProviderLoadsEveryPrototype(t *testing.T) {
	providerFiles := yamlFiles(t, filepath.Join(filepath.Dir(dashboardProvider), "*"))
	if want := []string{filepath.FromSlash(dashboardProvider)}; !slices.Equal(providerFiles, want) {
		t.Errorf("dashboard provider files %q, want only %q, which every prototype's dashboards share", providerFiles, want)
	}
	provider := readFile(t, dashboardProvider)
	if n := len(regexp.MustCompile(`(?m)^\s*- name:`).FindAllString(provider, -1)); n != 1 {
		t.Errorf("%s has %d providers, want 1, which every prototype's dashboards share", dashboardProvider, n)
	}
	if !regexp.MustCompile(`(?m)^\s+foldersFromFilesStructure:\s*true\s*$`).MatchString(provider) {
		t.Errorf("%s doesn't set foldersFromFilesStructure: true, so the prototypes' dashboards would share one folder", dashboardProvider)
	}
	path := submatch(t, `(?m)^\s+path:\s*(\S+)\s*$`, provider, dashboardProvider+"'s path")
	mount := submatch(t, `(?m)^\s+- \./prototypes/grafana/dashboards:(\S+?):ro\s*$`, readFile(t, composeFile),
		composeFile+"'s mount of grafana/dashboards")
	if path != mount {
		t.Errorf("%s reads %s, but %s mounts grafana/dashboards at %s", dashboardProvider, path, composeFile, mount)
	}
	datasources, err := filepath.Glob("grafana/provisioning/datasources/*.yaml")
	if err != nil || len(datasources) == 0 {
		t.Fatalf("find the prototypes' datasources: %v, found %d, want at least one", err, len(datasources))
	}
	for _, datasource := range datasources {
		prototype := strings.TrimSuffix(filepath.Base(datasource), ".yaml")
		folder := cmp.Or(datasourceFolders[prototype], prototype)
		dashboards, err := filepath.Glob(filepath.Join("grafana", "dashboards", folder, "*.json"))
		if err != nil || len(dashboards) == 0 {
			t.Errorf("the %s prototype has a datasource but no dashboard in grafana/dashboards/%s/: %v", prototype, folder, err)
		}
	}
}

// fileRead matches a value Grafana's provisioning reads from a file,
// $__file{<path>}, and holds the path.
var fileRead = regexp.MustCompile(`\$__file\{([^}]*)\}`)

// fileDefault matches a secret's file as Compose's model holds it, read from
// a variable with a default, ${NAME:-default}, and holds the default.
var fileDefault = regexp.MustCompile(`\$\{[A-Za-z_][A-Za-z0-9_]*:-([^}]+)\}$`)

// Each file Grafana's provisioning reads, from a provisioning file of any
// extension Grafana reads, is in the shared Grafana's own folder of the
// secrets volume, and one make-secrets.sh always makes there. Grafana stops,
// whichever profile started it, on a file it can't read, so the file is
// there, empty for each Grafana Cloud setting until it's set, before Grafana
// starts, and no
// other service mounts that folder, which the mount rules check.
func TestGrafanaReadsEachFileFromItsOwnSecrets(t *testing.T) {
	paths := fileReadPaths(t, provisioningFiles)
	if len(paths) == 0 {
		t.Fatal("Grafana's provisioning reads no file, want the datasources' passwords and the Grafana Cloud datasource's token")
	}
	model, made := prototypesModel(t), madeSecrets(t)
	for _, path := range paths {
		for _, problem := range fileReadProblems(model, path, made) {
			t.Error(problem)
		}
	}
}

// fileReadPaths returns the path of each file that each file pattern, a
// glob, matches, as filesGrafanaReads finds them, reads through $__file{}.
func fileReadPaths(t *testing.T, pattern string) []string {
	t.Helper()
	var paths []string
	for _, file := range filesGrafanaReads(t, pattern) {
		for _, m := range fileRead.FindAllStringSubmatch(readFile(t, file), -1) {
			paths = append(paths, m[1])
		}
	}
	return paths
}

// fileReadProblems returns what's wrong with file, a file Grafana's
// provisioning reads: the shared service of model must mount its own folder
// of the secrets volume at secretsMount, and file must be in it, written out,
// and one of made's files for the service, those make-secrets.sh always
// makes, by folder.
func fileReadProblems(model composeModel, file string, made map[string][]string) []string {
	switch {
	case !mountsOwnSecrets(sharedService, model.Services[sharedService]):
		return []string{fmt.Sprintf("Grafana's provisioning reads %s, but %s mounts no folder of its own of the secrets volume at %s, want each file it reads there", file, sharedService, secretsMount)}
	case !inSecretsMount(&file):
		return []string{fmt.Sprintf("Grafana's provisioning reads %s, outside %s, want each file it reads in its own folder of the secrets volume, written out, so it reads only its own secrets", file, secretsMount)}
	case !slices.Contains(made[sharedService], path.Base(file)):
		return []string{fmt.Sprintf("Grafana's provisioning reads %s, a file make-secrets.sh doesn't make in %s's folder of the secrets volume, which holds %q, want one it always makes, so the file is there whichever profile starts", file, sharedService, made[sharedService])}
	}
	return nil
}

// The file-read rule finds a file read while grafana mounts no folder of its
// own of the secrets volume, another service's, a folder at the wrong target,
// or the whole volume; and, with its own folder mounted, a file outside it,
// one in a folder of it, one with a .. in it, one with a variable in it, and
// one make-secrets.sh doesn't make. A file make-secrets.sh makes in its folder
// passes.
func TestFileReadRuleFindsEachProblem(t *testing.T) {
	made := map[string][]string{"grafana": {"admin", "token"}, "postgres": {"writer"}}
	own := decodeModel(t, []byte(`{"services": {"grafana": {"volumes": [`+ownSecrets("grafana")+`]}}}`))
	for file, want := range map[string][]string{
		"/run/secrets/token":            nil,
		"/etc/grafana/token":            {"reads /etc/grafana/token, outside /run/secrets,"},
		"/run/secrets/x/token":          {"reads /run/secrets/x/token, outside /run/secrets,"},
		"/run/secrets/../secrets/token": {"reads /run/secrets/../secrets/token, outside /run/secrets,"},
		"/run/secrets/${T:-token}":      {"reads /run/secrets/${T:-token}, outside /run/secrets,"},
		"/run/secrets/writer":           {`reads /run/secrets/writer, a file make-secrets.sh doesn't make in grafana's folder of the secrets volume, which holds ["admin" "token"],`},
	} {
		requireProblems(t, fileReadProblems(own, file, made), want...)
	}
	for desc, mount := range map[string]string{
		"none":      "",
		"another":   ownSecrets("postgres"),
		"elsewhere": `{"type": "volume", "source": "secrets", "target": "/secrets", "read_only": true, "volume": {"subpath": "grafana"}}`,
		"whole":     `{"type": "volume", "source": "secrets", "target": "/run/secrets"}`,
	} {
		model := decodeModel(t, []byte(`{"services": {"grafana": {"volumes": [`+mount+`]}}}`))
		problems := fileReadProblems(model, "/run/secrets/token", made)
		if len(problems) != 1 || !strings.Contains(problems[0], "grafana mounts no folder of its own of the secrets volume at /run/secrets") {
			t.Errorf("grafana mounting %s of the secrets volume: problems %q, want one, that it mounts no folder of its own", desc, problems)
		}
	}
}

// cloudDatasourceFile is the Grafana Cloud datasource's provisioning file,
// the one provisioning file that may read the Grafana Cloud token through
// $__file{}.
const cloudDatasourceFile = "grafana/provisioning/datasources/ops.yaml"

// The files in Grafana's own folder of the secrets volume that hold the
// Grafana Cloud datasource's query URL, user and token, as Grafana's
// provisioning reads them: make-secrets.sh makes each empty, and only its set
// writes one.
const (
	cloudURLFile   = "/run/secrets/grafana-cloud-url"
	cloudUserFile  = "/run/secrets/grafana-cloud-user"
	cloudTokenFile = "/run/secrets/grafana-cloud-token" //nolint:gosec // G101: a file's path, not a token.
)

// clickhouseCAFile is the file in Grafana's own folder of the secrets volume
// that holds the certificate of the CA ClickHouse's is checked against:
// make-secrets.sh makes it empty, so Grafana starts where ClickHouse doesn't,
// and make-certs.sh fills it.
const clickhouseCAFile = "/run/secrets/clickhouse-ca.crt"

// datasourceFileReads holds the files each provisioning file may read through
// $__file{}, by its path in the prototypes folder: its datasource's own, the
// Grafana Cloud datasource's URL, user and token, each store's datasource its
// store's grafana password, the Collector example's ClickHouse's
// otel_reader password, and both ClickHouse ones' CA's certificate, which is
// no secret. A file it holds no entry for may read none.
// A datasource sends what it reads, as its password say, to its own url, so a
// datasource reading another's file would send that secret to its own host:
// the Grafana Cloud token to the local Prometheus, say, or one store's
// password to the other store.
var datasourceFileReads = map[string][]string{
	cloudDatasourceFile: {cloudURLFile, cloudUserFile, cloudTokenFile},
	"grafana/provisioning/datasources/postgres.yaml":   {"/run/secrets/postgres"},
	"grafana/provisioning/datasources/clickhouse.yaml": {"/run/secrets/clickhouse", clickhouseCAFile},
	"grafana/provisioning/datasources/collector.yaml":  {"/run/secrets/clickhouse-otel", clickhouseCAFile},
}

// unlistedFileReads returns a problem for each file read through $__file{}
// by each file pattern, a glob, matches, as filesGrafanaReads finds them,
// that reads doesn't list for it, by its path as pattern's matches write it,
// with forward slashes.
func unlistedFileReads(t *testing.T, pattern string, reads map[string][]string) []string {
	t.Helper()
	var problems []string
	for _, file := range filesGrafanaReads(t, pattern) {
		own := reads[filepath.ToSlash(file)]
		for _, m := range fileRead.FindAllStringSubmatch(readFile(t, file), -1) {
			if !slices.Contains(own, m[1]) {
				problems = append(problems, fmt.Sprintf("%s reads %s through $__file{}, want only the files provisioning_test.go's datasourceFileReads lists for it, %q, its datasource's own: a datasource sends what it reads to its own url, so another's password, or the Grafana Cloud token, would go to its host", file, m[1], own))
			}
		}
	}
	return problems
}

// Each datasource reads through $__file{} only its own files, as
// datasourceFileReads lists them: the Grafana Cloud datasource's file,
// ops.yaml, its query URL, user and token, each store's datasource its
// store's grafana password and, for ClickHouse, its CA's certificate, and
// every other provisioning file Grafana reads none. Each file
// datasourceFileReads lists defines one datasource, as one
// sequence item, so its files are that datasource's alone. A datasource sends
// what it reads, as its basic auth password say, to its own url, so another
// datasource reading the Grafana Cloud token, the local Prometheus's say, or
// a second one in ops.yaml, would send the token to that datasource's host,
// and one reading another store's password would send that password there.
// sequenceItems counts lines, which finds every datasource because
// plainBlockProblems, run on every provisioning file by
// TestGrafanaReadsEachFileIntoSecureJSONData, refuses a flow collection, so
// no item hides inside one, as in datasources: [{...}, {...}].
//
// The url is pinned too, so the token goes only to the URL set: the Grafana
// Cloud datasource's url is $__file{/run/secrets/grafana-cloud-url} alone, as
// cloudURLProblems checks, the file in Grafana's folder of the secrets volume
// that make-secrets.sh makes empty and only its set writes, refusing a $,
// which Grafana would expand as a variable; and compose.yaml reads no
// variable but COMPOSE_PROJECT_NAME and, as postgres's published host port
// alone, TELEMETRY_PG_PORT, as variableProblems checks, so neither a shell, a
// .env nor a default in compose.yaml names the url.
// TestCloudDatasourceHoldsOnlyCheckedKeys pins the datasource's type, access
// and keys, which also decide where the token goes. No two
// datasources, in any datasources file Grafana reads, share a name or a uid,
// nor does any read one from a variable, which Grafana expands as it starts,
// as datasourceIDProblems checks: with two datasources of one uid, or a second
// of the Grafana Cloud datasource's name with a uid of its own, Grafana's
// provisioning fails as it starts, and Grafana exits, as Grafana 13.3.1 does;
// and Grafana's provisioning finds a datasource's record by its org and name
// and replaces the record's secrets on each update, so a second of that name
// with no uid of its own would repoint that record, which keeps its uid, the
// one the ops dashboard's Grafana Cloud choice names, at its own host,
// without the token.
func TestEachDatasourceReadsOnlyItsOwnFiles(t *testing.T) {
	for _, problem := range unlistedFileReads(t, provisioningFiles, datasourceFileReads) {
		t.Error(problem)
	}
	for _, file := range slices.Sorted(maps.Keys(datasourceFileReads)) {
		if n := sequenceItems(readFile(t, file)); n != 1 {
			t.Errorf("%s holds %d sequence items, want 1, its one datasource: it alone may read the files datasourceFileReads lists for the file, and another datasource there would send them to its own url", file, n)
		}
	}
	urlProblems := cloudURLProblems(cloudDatasourceFile, readFile(t, cloudDatasourceFile))
	for _, problem := range append(urlProblems, datasourceIDProblems(t, datasourceFiles)...) {
		t.Error(problem)
	}
}

// datasourceFiles matches each file in the folder of Grafana's datasources
// provisioning, which filesGrafanaReads keeps to the files Grafana reads.
const datasourceFiles = "grafana/provisioning/datasources/*"

// datasourceValues returns the value of key on each datasource of text, a
// datasources file of plain block YAML, in order: each line yamlKey reads as
// key whose block, as blockKey finds it, is an item of the top-level
// datasources list, as fileReadProblem finds an item, so a key nested in
// jsonData, or an item of deleteDatasources, isn't one. Each value is as
// plainValue reads it. It reads the file's lines rather than parse it, as
// sequenceItems does, so it rests on plainBlockProblems too: in plain block
// YAML, each datasource's keys are such lines.
func datasourceValues(text, key string) []string {
	lines := strings.Split(text, "\n")
	var values []string
	for i, line := range lines {
		m := yamlKey.FindStringSubmatch(line)
		if m == nil || m[2] != key {
			continue
		}
		if owner, list := blockKey(lines, i); owner == "datasources" && blockOf(lines, list) < 0 {
			values = append(values, plainValue(line[len(m[0]):]))
		}
	}
	return values
}

// trailingComment matches where a comment starts after a plain value: at the
// first # after a space or a tab, as YAML ends a plain value there, which
// plainBlockLine lets through. A # after any other character is part of the
// value. ingest/dashboard_test.go's keyValues cuts a value the same way, in
// its own package.
var trailingComment = regexp.MustCompile(`[ \t]#`)

// plainValue returns value, what follows a key's colon on a line of plain
// block YAML, as YAML reads it: with no blank around it, and no comment after
// it, from the first # after a space or a tab, as trailingComment finds it,
// or the text inside its quotes, which, as plainBlockLine has it, hold no
// quote of their own kind and no escape. A value that starts with a # is all
// comment, so it reads as "".
func plainValue(value string) string {
	value = strings.TrimSpace(value)
	if value != "" && strings.ContainsRune(`"'`, rune(value[0])) {
		if end := strings.IndexByte(value[1:], value[0]); end >= 0 {
			return value[1 : end+1]
		}
	}
	if strings.HasPrefix(value, "#") {
		return ""
	}
	if at := trailingComment.FindStringIndex(value); at != nil {
		value = value[:at[0]]
	}
	return strings.TrimSpace(value)
}

// datasourceValueProblems returns a problem unless text, the datasources file
// name, gives its datasource key with the value want alone, as
// datasourceValues reads it, why saying why it must. The problem names how
// many values of key there are, and how many of them are exactly want, never
// a value, which can hold a credential, as a url's https://user:password@host
// does.
func datasourceValueProblems(name, text, key, want, why string) []string {
	values := datasourceValues(text, key)
	if slices.Equal(values, []string{want}) {
		return nil
	}
	pinned := 0
	for _, value := range values {
		if value == want {
			pinned++
		}
	}
	return []string{fmt.Sprintf("%s gives its datasource %d %s values, %d of them exactly %s, want one %s value, exactly that, %s", name, len(values), key, pinned, want, key, why)}
}

// cloudURLProblems returns datasourceValueProblems' problem unless text, the
// Grafana Cloud datasource's file name, gives its datasource the url
// $__file{/run/secrets/grafana-cloud-url} alone: the datasource sends the
// token it reads, as its basic auth password, to its url, so any other would
// send the token to another host. That file, in Grafana's folder of the
// secrets volume, make-secrets.sh makes empty, and only its set writes,
// refusing a $, so the url is the one set there, with no variable for Grafana
// to expand.
func cloudURLProblems(name, text string) []string {
	return datasourceValueProblems(name, text, "url", "$__file{"+cloudURLFile+"}",
		"the file in "+sharedService+"'s folder of the secrets volume that make-secrets.sh makes empty and only its set writes, so the token goes only to the URL set there; the urls go unquoted, since one can hold a credential")
}

// cloudDatasourceType is the Grafana Cloud datasource's plugin, the
// Prometheus one Grafana bundles, which sends its basic auth password, the
// token, to the datasource's url, the one cloudURLProblems pins.
const cloudDatasourceType = "prometheus"

// cloudTypeProblems returns datasourceValueProblems' problem unless text, the
// Grafana Cloud datasource's file name, gives its datasource the type
// cloudDatasourceType alone: the url rule rests on it, since another plugin
// may send its password elsewhere, as ClickHouse's sends it to jsonData.host.
func cloudTypeProblems(name, text string) []string {
	return datasourceValueProblems(name, text, "type", cloudDatasourceType,
		"the plugin that sends the token, its basic auth password, to the url the url rule pins, where another may send it elsewhere; the types go unquoted, as the datasource's other values do")
}

// cloudDatasourceAccess is the Grafana Cloud datasource's access, by which
// Grafana's server, not a viewer's browser, queries its url with the token.
const cloudDatasourceAccess = "proxy"

// cloudAccessProblems returns datasourceValueProblems' problem unless text,
// the Grafana Cloud datasource's file name, gives its datasource the access
// cloudDatasourceAccess alone: browser access would put the token, as a basic
// auth header, in the settings every signed-in user's browser loads, as
// Grafana 13.3.1 does.
func cloudAccessProblems(name, text string) []string {
	return datasourceValueProblems(name, text, "access", cloudDatasourceAccess,
		"so Grafana's server, never a viewer's browser, sends the token, where browser access would put it, as a basic auth header, in every signed-in user's page; the access values go unquoted, as the datasource's other values do")
}

// cloudDatasourceKeys are the keys, by their paths as datasourceKeyPaths
// writes them, that the Grafana Cloud datasource may hold: those ops.yaml
// gives it today. Each was checked to change neither where Grafana sends the
// token nor how: the url, type and access, which cloudURLProblems,
// cloudTypeProblems and cloudAccessProblems pin, since access direct would
// hand the token to every viewer's browser; the user and the token, read from
// Grafana's folder of the secrets volume, which the file-read rules check;
// its name and uid, which datasourceIDProblems checks; and basicAuth and
// editable. Any other is refused, by its name, whatever its value:
// tlsSkipVerify, which lets a host on the network read the token as it goes;
// serverName, which checks the certificate against another host's name; the
// tlsAuth keys and their certificates; httpHeaderName1 and its kin, which send
// another header; and enableSecureSocksProxy, which sends the queries through a
// proxy. Adding a key means checking it first for the same.
var cloudDatasourceKeys = []string{"access", "basicAuth", "basicAuthUser", "editable", "name", "secureJsonData", "secureJsonData.basicAuthPassword", "type", "uid", "url"}

// datasourceKey is a key of a datasource: its path, as datasourceKeys writes
// it, and its value, as plainValue reads it, "" for one that opens a block.
type datasourceKey struct{ path, value string }

// datasourceKeys returns each key of each datasource of text, a datasources
// file of plain block YAML, in order. A key's path is its own name after
// those of the blocks it sits in, from the datasource's own keys down, joined
// with dots, as keyPaths writes a path: jsonData, then jsonData.timeout,
// say. A key is a datasource's when the blocks it sits in, as blockKey finds
// them, lead to an item of the top-level datasources list, as
// datasourceValues finds one, so a top-level key, or a key of
// deleteDatasources, isn't. Like datasourceValues, it rests on
// plainBlockProblems: in plain block YAML, each line but a blank one or a
// comment holds a key yamlKey reads.
func datasourceKeys(text string) []datasourceKey {
	lines := strings.Split(text, "\n")
	var keys []datasourceKey
	for i, line := range lines {
		m := yamlKey.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		if at, ok := datasourceKeyPath(lines, i, m[2]); ok {
			keys = append(keys, datasourceKey{at, plainValue(line[len(m[0]):])})
		}
	}
	return keys
}

// datasourceKeyPaths returns the path of each of datasourceKeys' keys of
// text, in order.
func datasourceKeyPaths(text string) []string {
	var paths []string
	for _, key := range datasourceKeys(text) {
		paths = append(paths, key.path)
	}
	return paths
}

// datasourceKeyPath returns the path of key, the key on lines[i], as
// datasourceKeys writes it, and whether it's a datasource's key at all.
// A block whose key yamlKey can't read joins the path as "", which no list of
// keys allows.
func datasourceKeyPath(lines []string, i int, key string) (string, bool) {
	path := []string{key}
	for owner, at := blockKey(lines, i); at >= 0; owner, at = blockKey(lines, at) {
		if owner == "datasources" && blockOf(lines, at) < 0 {
			return strings.Join(path, "."), true
		}
		path = slices.Insert(path, 0, owner)
	}
	return "", false
}

// cloudDatasourceKeyProblems returns a problem for each key of the datasource
// of text, the Grafana Cloud datasource's file name, by its path as
// datasourceKeyPaths finds it, that cloudDatasourceKeys doesn't list, naming
// the key, never its value, which can hold a credential.
func cloudDatasourceKeyProblems(name, text string) []string {
	var problems []string
	for _, key := range unlisted(datasourceKeyPaths(text), cloudDatasourceKeys) {
		problems = append(problems, fmt.Sprintf("%s gives its datasource the key %s, which provisioning_test.go's cloudDatasourceKeys doesn't list, want only the keys it lists, each checked to change neither where Grafana sends the token nor how: a key such as jsonData.tlsSkipVerify, jsonData.serverName, a tlsAuth key, an httpHeaderName or enableSecureSocksProxy can send it elsewhere or let a host on the network read it; the value goes unquoted, since one can hold a credential", name, key))
	}
	return problems
}

// clickhouseDatasourceType is the ClickHouse datasources' plugin.
const clickhouseDatasourceType = "grafana-clickhouse-datasource"

// clickhouseDatasourcePins are the values each ClickHouse datasource must
// give, by the key's path: it dials the one port ClickHouse opens, in TLS,
// checks that the certificate is for the host it dials, and trusts the local
// CA alone, so its password goes only to a server that proves it's
// ClickHouse.
var clickhouseDatasourcePins = map[string]string{
	"jsonData.host":              clickhouseService,
	"jsonData.port":              "9440",
	"jsonData.protocol":          "native",
	"jsonData.secure":            "true",
	"jsonData.tlsSkipVerify":     "false",
	"jsonData.tlsAuthWithCACert": "true",
	"secureJsonData.tlsCACert":   "$__file{" + clickhouseCAFile + "}",
}

// clickhouseDatasourceKeys are the other keys a ClickHouse datasource may
// hold, by their paths: those clickhouse.yaml and collector.yaml give one
// today, none of which changes the host it dials, or how. Any other is
// refused, by its name: jsonData.version, with which the plugin would read
// the settings another way, jsonData.server, the host's older name, or
// enableSecureSocksProxy, say. Adding one means checking that first.
var clickhouseDatasourceKeys = []string{"editable", "jsonData", "jsonData.defaultDatabase", "jsonData.maxOpenConns", "jsonData.queryTimeout", "jsonData.username",
	"name", "secureJsonData", "secureJsonData.password", "type", "uid"}

// clickhouseDatasourceProblems returns a problem for each of
// clickhouseDatasourcePins that the datasource of text, the datasources file
// name, doesn't give exactly once, as its pinned value, then for each other
// key it gives that clickhouseDatasourceKeys doesn't list, or none if text
// holds no ClickHouse datasource. A problem names the key, never the value
// found, which can hold a credential.
func clickhouseDatasourceProblems(name, text string) []string {
	if !slices.Contains(datasourceValues(text, "type"), clickhouseDatasourceType) {
		return nil
	}
	given := make(map[string][]string)
	for _, key := range datasourceKeys(text) {
		given[key.path] = append(given[key.path], key.value)
	}
	var problems []string
	for _, path := range slices.Sorted(maps.Keys(clickhouseDatasourcePins)) {
		if want := clickhouseDatasourcePins[path]; !slices.Equal(given[path], []string{want}) {
			problems = append(problems, fmt.Sprintf("%s doesn't give its ClickHouse datasource %s once, as %s, want exactly that, so Grafana sends its password only in TLS, to a server whose certificate the local CA signed; the value found goes unquoted, since one can hold a credential", name, path, want))
		}
		delete(given, path)
	}
	for _, path := range unlisted(slices.Sorted(maps.Keys(given)), clickhouseDatasourceKeys) {
		problems = append(problems, fmt.Sprintf("%s gives its ClickHouse datasource the key %s, which provisioning_test.go's clickhouseDatasourceKeys doesn't list, want only the keys it lists, each checked to change neither the host Grafana dials nor how", name, path))
	}
	return problems
}

// Each ClickHouse datasource in the files Grafana reads connects in TLS alone
// and trusts the local CA alone, as clickhouseDatasourceProblems checks, and
// there's one for the ClickHouse prototype and one for the Collector example.
// The rule reads a file's one datasource, which
// TestEachDatasourceReadsOnlyItsOwnFiles checks of each that reads a password.
func TestClickHouseDatasourcesConnectInTLS(t *testing.T) {
	found := 0
	for _, file := range filesGrafanaReads(t, datasourceFiles) {
		text := readFile(t, file)
		found += len(slices.DeleteFunc(datasourceValues(text, "type"), func(kind string) bool { return kind != clickhouseDatasourceType }))
		for _, problem := range clickhouseDatasourceProblems(file, text) {
			t.Error(problem)
		}
	}
	if found != 2 {
		t.Errorf("%s holds %d ClickHouse datasources, want 2", datasourceFiles, found)
	}
}

// clickhouseDatasource is a ClickHouse datasource with each key the rule
// allows, written out here rather than built from clickhouseDatasourcePins,
// so a change to those fails the test that reads this too.
const clickhouseDatasource = `apiVersion: 1

datasources:
  - name: ClickHouse
    type: grafana-clickhouse-datasource
    uid: clickhouse
    editable: false
    jsonData:
      host: clickhouse
      port: 9440
      protocol: native
      secure: true
      tlsSkipVerify: false
      tlsAuthWithCACert: true
      username: grafana
      defaultDatabase: telemetry
      queryTimeout: "60"
      maxOpenConns: "5"
    secureJsonData:
      password: $__file{/run/secrets/clickhouse}
      tlsCACert: $__file{/run/secrets/clickhouse-ca.crt}
`

// The ClickHouse datasource rule passes one as it must be, and another
// plugin's, and finds, naming the key, never its value: a connection without
// TLS, on the port that had none, or with TLS left unset; the certificate's
// check skipped; the CA not used, missing, or written out; another host, or
// HTTP; a key given twice; and a key nobody checked.
func TestClickHouseDatasourceRuleFindsEachProblem(t *testing.T) {
	const pin, otherHost = "x.yaml doesn't give its ClickHouse datasource ", "store.example.invalid"
	for _, r := range []struct {
		desc, from, to string
		want           []string
	}{
		{"as it must be", "", "", nil},
		{"another plugin's", "type: grafana-clickhouse-datasource", "type: prometheus", nil},
		{"no TLS", "secure: true", "secure: false", []string{pin + "jsonData.secure once, as true,"}},
		{"TLS unset", "      secure: true\n", "", []string{pin + "jsonData.secure once, as true,"}},
		{"the port without TLS", "port: 9440", "port: 9000", []string{pin + "jsonData.port once, as 9440,"}},
		{"no check", "tlsSkipVerify: false", "tlsSkipVerify: true", []string{pin + "jsonData.tlsSkipVerify once, as false,"}},
		{"the CA not used", "tlsAuthWithCACert: true", "tlsAuthWithCACert: false", []string{pin + "jsonData.tlsAuthWithCACert once, as true,"}},
		{"no CA", "      tlsCACert: $__file{/run/secrets/clickhouse-ca.crt}\n", "", []string{pin + "secureJsonData.tlsCACert once, as $__file{/run/secrets/clickhouse-ca.crt},"}},
		{"another CA", "$__file{/run/secrets/clickhouse-ca.crt}", "not-a-real-certificate", []string{pin + "secureJsonData.tlsCACert once,"}},
		{"another host", "host: clickhouse", "host: " + otherHost, []string{pin + "jsonData.host once, as clickhouse,"}},
		{"HTTP", "protocol: native", "protocol: http", []string{pin + "jsonData.protocol once, as native,"}},
		{"a key twice", "secure: true", "secure: true\n      secure: false", []string{pin + "jsonData.secure once, as true,"}},
		{"a key nobody checked", "secure: true", "secure: true\n      server: " + otherHost,
			[]string{"x.yaml gives its ClickHouse datasource the key jsonData.server, which provisioning_test.go's clickhouseDatasourceKeys doesn't list,"}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			text := strings.Replace(clickhouseDatasource, r.from, r.to, 1)
			if text == clickhouseDatasource && r.from != "" {
				t.Fatalf("%q isn't in the datasource", r.from)
			}
			problems := clickhouseDatasourceProblems("x.yaml", text)
			requireProblems(t, problems, r.want...)
			requireUnquoted(t, problems, otherHost, "9000", "http", "not-a-real-certificate")
		})
	}
}

// datasourceIDKeys are the keys that tell one datasource from another in
// Grafana: its name, by which its provisioning finds a datasource's record,
// with its org, to update it, and its uid, by which dashboards name one, the
// ops dashboard's datasource variable among them.
var datasourceIDKeys = []string{"name", "uid"}

// datasourceIDProblems returns, for each of datasourceIDKeys, the problems
// datasourceIDKeyProblems finds with the files pattern, a glob, matches.
func datasourceIDProblems(t *testing.T, pattern string) []string {
	t.Helper()
	var problems []string
	for _, key := range datasourceIDKeys {
		problems = append(problems, datasourceIDKeyProblems(t, pattern, key)...)
	}
	return problems
}

// datasourceIDKeyProblems returns a problem for each value of key, as
// datasourceValues reads it, of a datasource in the files pattern, a glob,
// matches, as filesGrafanaReads finds them, that holds a $, or that an
// earlier datasource, in the same file or another, already has. With two
// datasources of one uid, or a second of the Grafana Cloud datasource's name
// with a uid of its own, Grafana's provisioning fails as it starts, and
// Grafana exits, as Grafana 13.3.1 does; and Grafana's provisioning finds a
// datasource's record by its org and name and replaces the record's secrets
// on each update, so a second of that name with no uid of its own would
// repoint that record, which keeps its uid, the one the ops dashboard's
// Grafana Cloud choice names, at its own host, without the token. Grafana
// expands $NAME and ${NAME} in a value as it starts, so a value holding a $
// could be any name, which the comparison, of values as written, can't see;
// its problem never quotes the value, which may name a variable holding a
// secret.
func datasourceIDKeyProblems(t *testing.T, pattern, key string) []string {
	t.Helper()
	first := make(map[string]string)
	var problems []string
	for _, file := range filesGrafanaReads(t, pattern) {
		for _, value := range datasourceValues(readFile(t, file), key) {
			earlier, seen := first[value]
			switch {
			case strings.Contains(value, "$"):
				problems = append(problems, fmt.Sprintf("%s gives a datasource a %s holding a $, want it written out: Grafana expands $NAME and ${NAME} there as it starts, so the check that each datasource's name and uid is its own, which compares them as written, can't tell which it is", file, key))
			case seen:
				problems = append(problems, fmt.Sprintf("%s gives a datasource the %s %q, which %s gives one too, want each datasource's name and uid its own: with two datasources of one uid, or a second of the Grafana Cloud datasource's name with a uid of its own, Grafana's provisioning fails as it starts, and Grafana exits; and Grafana's provisioning finds a datasource's record by its org and name and replaces the record's secrets on each update, so a second of that name with no uid of its own would repoint that record, which keeps its uid, the one the ops dashboard's Grafana Cloud choice names, at its own host, without the token", file, key, value, earlier))
			default:
				first[value] = file
			}
		}
	}
	return problems
}

// cloudDatasource is a Grafana Cloud datasource as ops.yaml writes it, its
// url, user and token each read from its file in Grafana's folder of the
// secrets volume, written out here rather than built from cloudURLFile and
// its kin, so a change to those fails the tests that read this too.
const cloudDatasource = `apiVersion: 1

datasources:
  - name: Grafana Cloud metrics
    uid: grafana-cloud-prometheus
    url: $__file{/run/secrets/grafana-cloud-url}
    basicAuthUser: $__file{/run/secrets/grafana-cloud-user}
    secureJsonData:
      basicAuthPassword: $__file{/run/secrets/grafana-cloud-token}
`

// The Grafana Cloud url rule passes the datasource's url as ops.yaml writes
// it, or quoted with a comment after it, beside a url nested in its jsonData,
// which isn't the datasource's, and finds one naming the local Prometheus,
// one written out, one holding a credential, the variable the url was once
// read from, the url's file after a host, a second url beside its own, and
// none at all, naming the file, how many urls it found and how many of them
// are its own, but never a url, so a credential in one stays out of the
// test's output.
func TestCloudURLRuleFindsEachProblem(t *testing.T) {
	const pinned = "    url: $__file{/run/secrets/grafana-cloud-url}\n"
	const notPinned = "x.yaml gives its datasource 1 url values, 0 of them exactly $__file{/run/secrets/grafana-cloud-url},"
	const credential = "pat-example:not-a-real-secret" //nolint:gosec // G101: a fake credential, to check that no problem quotes it.
	for _, r := range []struct {
		desc, text string
		want       []string
	}{
		{"its own", cloudDatasource, nil},
		{"quoted, with a comment", strings.Replace(cloudDatasource, pinned, "    url: \"$__file{/run/secrets/grafana-cloud-url}\" # The stack's.\n", 1), nil},
		{"beside one in its jsonData", cloudDatasource + "    jsonData:\n      url: http://prometheus:9090\n", nil},
		{"the local Prometheus", strings.Replace(cloudDatasource, pinned, "    url: http://prometheus:9090\n", 1), []string{notPinned}},
		{"written out", strings.Replace(cloudDatasource, pinned, "    url: https://prometheus-prod.example.invalid/api/prom\n", 1), []string{notPinned}},
		{"a credential", strings.Replace(cloudDatasource, pinned, "    url: https://"+credential+"@example.invalid\n", 1), []string{notPinned}},
		{"a variable", strings.Replace(cloudDatasource, pinned, "    url: $GRAFANA_CLOUD_PROMETHEUS_URL\n", 1), []string{notPinned}},
		{"its file after a host", strings.Replace(cloudDatasource, pinned, "    url: https://example.invalid/$__file{/run/secrets/grafana-cloud-url}\n", 1), []string{notPinned}},
		{"a second url", cloudDatasource + "  - name: Second\n    url: http://prometheus:9090\n", []string{"x.yaml gives its datasource 2 url values, 1 of them exactly"}},
		{"none", strings.Replace(cloudDatasource, pinned, "", 1), []string{"x.yaml gives its datasource 0 url values, 0 of them exactly"}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			problems := cloudURLProblems("x.yaml", r.text)
			requireProblems(t, problems, r.want...)
			requireUnquoted(t, problems, credential, "example.invalid", "prometheus:9090", "GRAFANA_CLOUD_PROMETHEUS_URL")
		})
	}
}

// The Grafana Cloud datasource, ops.yaml's one, is a prometheus one, as
// cloudTypeProblems checks, with proxy access, as cloudAccessProblems checks,
// and holds only the keys cloudDatasourceKeys lists, as
// cloudDatasourceKeyProblems checks, so Grafana's server sends the token, its
// basic auth password, only to the url cloudURLProblems pins, and never with
// TLS verification turned off. The rules read the file's lines, so they rest
// on plainBlockProblems, which TestGrafanaReadsEachFileIntoSecureJSONData
// runs on it, and on its one datasource, which
// TestEachDatasourceReadsOnlyItsOwnFiles checks.
func TestCloudDatasourceHoldsOnlyCheckedKeys(t *testing.T) {
	text := readFile(t, cloudDatasourceFile)
	for _, problem := range slices.Concat(cloudTypeProblems(cloudDatasourceFile, text), cloudAccessProblems(cloudDatasourceFile, text), cloudDatasourceKeyProblems(cloudDatasourceFile, text)) {
		t.Error(problem)
	}
}

// checkedCloudDatasource is cloudDatasource with the rest of the keys ops.yaml
// gives it, so it holds each key cloudDatasourceKeys lists, and no other,
// its type prometheus.
const checkedCloudDatasource = cloudDatasource + `    type: prometheus
    access: proxy
    basicAuth: true
    editable: false
`

// The Grafana Cloud datasource's type, access and key rules pass it with each
// key cloudDatasourceKeys lists, the type prometheus and the access proxy,
// beside a top-level key and a datasource of deleteDatasources, neither of
// them its own. They find, naming each key by its path, never by its value:
// jsonData, which ops.yaml doesn't need, with each key in it: tlsSkipVerify;
// serverName; the tlsAuth keys, with a certificate in
// secureJsonData; a header's name, with its value in secureJsonData;
// enableSecureSocksProxy; a key of the datasource's own, withCredentials; and
// a list in jsonData, with each of its keys. They find ClickHouse's type, no
// type at all, and access direct, naming how many values of the key there
// are, never one.
func TestCloudDatasourceRulesFindEachProblem(t *testing.T) {
	const ownSecure = "      basicAuthPassword: $__file{/run/secrets/grafana-cloud-token}\n"
	const host, header, certificate = "metrics.example.invalid", "not-a-real-header-value", "not-a-real-certificate"
	const keyProblem = "x.yaml gives its datasource the key "
	const jsonDataProblem = keyProblem + "jsonData,"
	withJSONData := func(lines string) string { return checkedCloudDatasource + "    jsonData:\n" + lines }
	withSecure := func(text, lines string) string { return strings.Replace(text, ownSecure, ownSecure+lines, 1) }
	for _, r := range []struct {
		desc, text string
		want       []string
	}{
		{"its own", checkedCloudDatasource + "prune: true\ndeleteDatasources:\n  - name: Old\n    orgId: 1\n", nil},
		{"tlsSkipVerify", withJSONData("      tlsSkipVerify: true\n"),
			[]string{jsonDataProblem, keyProblem + "jsonData.tlsSkipVerify, which provisioning_test.go's cloudDatasourceKeys doesn't list,"}},
		{"serverName", withJSONData("      serverName: " + host + "\n"), []string{jsonDataProblem, keyProblem + "jsonData.serverName,"}},
		{"a client certificate", withSecure(withJSONData("      tlsAuth: true\n      tlsAuthWithCACert: true\n"), "      tlsCACert: "+certificate+"\n"),
			[]string{keyProblem + "secureJsonData.tlsCACert,", jsonDataProblem, keyProblem + "jsonData.tlsAuth,", keyProblem + "jsonData.tlsAuthWithCACert,"}},
		{"a header", withSecure(withJSONData("      httpHeaderName1: X-Copy\n"), "      httpHeaderValue1: "+header+"\n"),
			[]string{keyProblem + "secureJsonData.httpHeaderValue1,", jsonDataProblem, keyProblem + "jsonData.httpHeaderName1,"}},
		{"a SOCKS proxy", withJSONData("      enableSecureSocksProxy: true\n"), []string{jsonDataProblem, keyProblem + "jsonData.enableSecureSocksProxy,"}},
		{"a key of its own", checkedCloudDatasource + "    withCredentials: true\n", []string{keyProblem + "withCredentials,"}},
		{"a list in jsonData", withJSONData("      exemplarTraceIdDestinations:\n        - name: traceID\n          url: https://" + host + "/trace\n"),
			[]string{jsonDataProblem, keyProblem + "jsonData.exemplarTraceIdDestinations,", keyProblem + "jsonData.exemplarTraceIdDestinations.name,", keyProblem + "jsonData.exemplarTraceIdDestinations.url,"}},
		{"ClickHouse's type", strings.Replace(checkedCloudDatasource, "    type: prometheus\n", "    type: grafana-clickhouse-datasource\n", 1),
			[]string{"x.yaml gives its datasource 1 type values, 0 of them exactly prometheus,"}},
		{"no type", strings.Replace(checkedCloudDatasource, "    type: prometheus\n", "", 1), []string{"x.yaml gives its datasource 0 type values, 0 of them exactly prometheus,"}},
		{"direct access", strings.Replace(checkedCloudDatasource, "    access: proxy\n", "    access: direct\n", 1),
			[]string{"x.yaml gives its datasource 1 access values, 0 of them exactly proxy,"}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			problems := slices.Concat(cloudTypeProblems("x.yaml", r.text), cloudAccessProblems("x.yaml", r.text), cloudDatasourceKeyProblems("x.yaml", r.text))
			requireProblems(t, problems, r.want...)
			requireUnquoted(t, problems, host, header, certificate, "X-Copy", "grafana-clickhouse-datasource", "direct")
		})
	}
}

// The datasource name and uid rule passes datasources files whose datasources
// each have a name and a uid of their own, quoted or not, beside a name nested
// in a datasource's jsonData, a name and a uid in a datasources list nested
// there, and a name in deleteDatasources, none of which name a datasource;
// and finds a later file's datasource named as an earlier one, as the local
// Prometheus's would be if named as Grafana Cloud's, and one with an earlier
// one's uid, quoted, naming the files and the value. In one file, it finds a
// name that a comment follows, past a space or a tab, as YAML reads it, beside
// a # with no blank before it, which is part of the value; a name that's all
// comment, which reads as "", as a quoted empty one does; and a uid written
// twice alike, each once, naming the file and the value.
func TestDatasourceIDRuleFindsEachDuplicate(t *testing.T) {
	datasources := filepath.Join(t.TempDir(), "datasources")
	if err := os.Mkdir(datasources, 0o700); err != nil {
		t.Fatalf("make %s: %v", datasources, err)
	}
	pattern := filepath.Join(datasources, "*")
	cloud := writeFile(t, datasources, "a.yaml", "datasources:\n  - name: Grafana Cloud metrics\n    uid: cloud\n    jsonData:\n      name: Local Prometheus\n"+
		"      datasources:\n        - name: Local Prometheus\n          uid: local\n")
	local := writeFile(t, datasources, "b.yaml", "deleteDatasources:\n  - name: Grafana Cloud metrics\n    orgId: 1\ndatasources:\n  - name: \"Local Prometheus\" # Quoted.\n    uid: local\n")
	requireProblems(t, datasourceIDProblems(t, pattern))
	later := writeFile(t, datasources, "c.yaml", "datasources:\n  - name: Grafana Cloud metrics\n    uid: other\n  - name: Other\n    uid: 'local'\n")
	requireProblems(t, datasourceIDProblems(t, pattern),
		later+` gives a datasource the name "Grafana Cloud metrics", which `+cloud+" gives one too,",
		later+` gives a datasource the uid "local", which `+local+" gives one too,",
	)
	for _, r := range []struct{ desc, text, key, value string }{
		{"a comment after a space", "datasources:\n  - name: Local#1\n    uid: a\n  - name: Local#1 # A comment.\n    uid: b\n  - name: Local#2\n    uid: c\n", "name", "Local#1"},
		{"a comment after a tab", "datasources:\n  - name: Local\n    uid: a\n  - name: Local\t# A comment.\n    uid: b\n", "name", "Local"},
		{"a name that's all comment", "datasources:\n  - name: \"\"\n    uid: a\n  - name: # A comment.\n    uid: b\n", "name", ""},
		{"one uid twice", "datasources:\n  - name: A\n    uid: x\n  - name: B\n    uid: x\n", "uid", "x"},
	} {
		t.Run(r.desc, func(t *testing.T) {
			file := writeFile(t, t.TempDir(), "a.yaml", r.text)
			requireProblems(t, datasourceIDProblems(t, filepath.Join(filepath.Dir(file), "*")),
				fmt.Sprintf("%s gives a datasource the %s %q, which %s gives one too,", file, r.key, r.value, file))
		})
	}
}

// The datasource name and uid rule finds a name read from a variable as
// $NAME and a uid read from one as ${NAME}, which Grafana expands as it
// starts, naming the file and the key but not the value, and passes a plain
// name and uid beside them.
func TestDatasourceIDRuleRefusesAVariable(t *testing.T) {
	datasources := filepath.Join(t.TempDir(), "datasources")
	if err := os.Mkdir(datasources, 0o700); err != nil {
		t.Fatalf("make %s: %v", datasources, err)
	}
	named := writeFile(t, datasources, "a.yaml", "datasources:\n  - name: $DS_NAME\n    uid: plain-uid\n")
	identified := writeFile(t, datasources, "b.yaml", "datasources:\n  - name: Plain name\n    uid: ${DS_UID}\n")
	problems := datasourceIDProblems(t, filepath.Join(datasources, "*"))
	requireProblems(t, problems, named+" gives a datasource a name holding a $, want it written out:", identified+" gives a datasource a uid holding a $, want it written out:")
	for _, problem := range problems {
		if strings.Contains(problem, "DS_NAME") || strings.Contains(problem, "DS_UID") {
			t.Errorf("problem %q quotes the value, want only the file and the key", problem)
		}
	}
}

// sequenceItems returns the number of sequence items in text, a provisioning
// file of plain block YAML: the lines whose indent, as lineIndent reads it,
// holds a sequence item's "- ". In plain block YAML each item starts with a
// key on that line, and a comment's "- " is no indent.
func sequenceItems(text string) int {
	n := 0
	for _, line := range strings.Split(text, "\n") {
		if strings.HasSuffix(lineIndent.FindString(line), "- ") {
			n++
		}
	}
	return n
}

// fileReadingDatasources is a datasources file that reads a file through $__file{}.
const fileReadingDatasources = `apiVersion: 1

datasources:
  - name: x
    secureJsonData:
      basicAuthPassword: $__file{/run/secrets/t}
`

// The rule that each datasource reads only its own files passes datasources
// files that each read only the files the rule lists for them: the Grafana
// Cloud datasource its URL, user and token, and each store's its password. It
// finds, naming the file and the file it reads, a store's datasource reading
// the Grafana Cloud token, one reading the other store's password, a
// datasources file the rule lists nothing for reading one, and a file of
// another provisioning folder, named as the Grafana Cloud datasource's is,
// reading the token.
func TestUnlistedFileReadsFindsEachForeignRead(t *testing.T) {
	dir := t.TempDir()
	datasources, plugins := filepath.Join(dir, "datasources"), filepath.Join(dir, "plugins")
	for _, folder := range []string{datasources, plugins} {
		if err := os.Mkdir(folder, 0o700); err != nil {
			t.Fatalf("make %s: %v", folder, err)
		}
	}
	reading := func(file string) string { return strings.Replace(fileReadingDatasources, "/run/secrets/t", file, 1) }
	cloud := writeFile(t, datasources, "ops.yaml", cloudDatasource)
	postgres := writeFile(t, datasources, "postgres.yaml", reading("/run/secrets/postgres"))
	clickhouse := writeFile(t, datasources, "clickhouse.yaml", reading("/run/secrets/clickhouse"))
	reads := map[string][]string{
		filepath.ToSlash(cloud):      {cloudURLFile, cloudUserFile, cloudTokenFile},
		filepath.ToSlash(postgres):   {"/run/secrets/postgres"},
		filepath.ToSlash(clickhouse): {"/run/secrets/clickhouse"},
	}
	pattern := filepath.Join(dir, "*", "*")
	requireProblems(t, unlistedFileReads(t, pattern, reads))
	writeFile(t, datasources, "postgres.yaml", reading(cloudTokenFile))
	writeFile(t, datasources, "clickhouse.yaml", reading("/run/secrets/postgres"))
	local := writeFile(t, datasources, "prometheus.yaml", reading("/run/secrets/postgres"))
	other := writeFile(t, plugins, "ops.yaml", reading(cloudTokenFile))
	requireProblems(t, unlistedFileReads(t, pattern, reads),
		clickhouse+` reads /run/secrets/postgres through $__file{}, want only the files provisioning_test.go's datasourceFileReads lists for it, ["/run/secrets/clickhouse"],`,
		postgres+" reads "+cloudTokenFile+` through $__file{}, want only the files provisioning_test.go's datasourceFileReads lists for it, ["/run/secrets/postgres"],`,
		local+" reads /run/secrets/postgres through $__file{}, want only the files provisioning_test.go's datasourceFileReads lists for it, [],",
		other+" reads "+cloudTokenFile+" through $__file{}, want only the files provisioning_test.go's datasourceFileReads lists for it, [],",
	)
}

// secondCloudDatasource is a datasource that, appended to ops.yaml's list,
// reads the Grafana Cloud token and sends it, as its basic auth password, to
// the local Prometheus: the file-read rule's exemption of ops.yaml would pass
// it.
const secondCloudDatasource = `  - type: prometheus
    name: Local copy
    url: http://prometheus:9090
    basicAuth: true
    basicAuthUser: x
    secureJsonData:
      basicAuthPassword: $__file{/run/secrets/grafana-cloud-token}
`

// sequenceItems counts one item in a datasources file with one datasource,
// past a commented-out item, and two once a second datasource, written with
// type as its first key, is appended.
func TestSequenceItemsCountsEachDatasource(t *testing.T) {
	one := fileReadingDatasources + "  # - name: commented out\n"
	for _, r := range []struct {
		desc, text string
		want       int
	}{
		{"one datasource", one, 1},
		{"a second datasource appended", one + secondCloudDatasource, 2},
	} {
		if got := sequenceItems(r.text); got != r.want {
			t.Errorf("sequenceItems(%s) = %d, want %d", r.desc, got, r.want)
		}
	}
}

// secureJSONData is the block of a datasource whose values Grafana never
// returns to a viewer; it returns jsonData and the datasource's other fields
// to anyone who may view it, viewer included.
const secureJSONData = "secureJsonData"

// secureJSONDataOwners are the top-level lists of Grafana's provisioning
// files whose items' secureJsonData Grafana keeps from viewers: a datasources
// file's datasources, and a plugins file's apps.
var secureJSONDataOwners = []string{"datasources", "apps"}

// yamlIndent is what comes before a YAML line's content: its spaces, and a
// sequence item's "- ".
const yamlIndent = ` *(?:- )?`

// yamlKeyName is a plain YAML key: letters, digits, _, . and -, starting with
// a letter or _.
const yamlKeyName = `[A-Za-z_][\w.-]*`

// lineIndent matches what comes before a YAML line's content, as yamlIndent
// reads it, so its length is the content's column.
var lineIndent = regexp.MustCompile(`^` + yamlIndent)

// yamlKey matches a YAML line that holds a plain key, a block's or a sequence
// item's, and holds what comes before the key, as lineIndent matches it, and
// the key. A comment holds none.
var yamlKey = regexp.MustCompile(`^(` + yamlIndent + `)(` + yamlKeyName + `):(?:\s|$)`)

// plainBlockLine matches a line of plain block YAML: blank, a comment, or a
// plain key after its indent, as yamlIndent reads it, then a colon, then
// nothing, a comment, or a value and an optional comment. The value is either
// quoted on that line, holding no quote of its own kind and no backslash, so
// no escape; or plain, starting with no YAML indicator, and with a - only
// before a character that isn't a space, so it's no anchor, alias, tag, block
// scalar, flow collection, quoted value or sequence. Only spaces indent it.
// On a key's line it holds what follows the colon: the value, and any
// comment.
var plainBlockLine = regexp.MustCompile(`^ *(?:#.*)?$|^` + yamlIndent + yamlKeyName +
	`:((?: +(?:"[^"\\]*"|'[^']*')(?: +#.*)?| +(?:[^\s&*!|>{}\[\]"'%@` + "`" + `#,?:-]|-\S).*| +#.*)? *)$`)

// notPlainBlockChars are characters with which Grafana's YAML parser,
// go.yaml.in/yaml/v3 v3.0.5, reads a file's lines otherwise than a split at
// \n does: the line breaks but \n, a carriage return, a next line, and the
// line and paragraph separators; and U+FEFF, a byte order mark, which the
// parser looks for at its 512-byte buffer's start wherever the buffer falls,
// so one in a comment, landing there, makes it drop the first character of
// later lines at column 0, and a commented-out key becomes a key.
const notPlainBlockChars = "\r\u0085\U00002028\U00002029\uFEFF"

// grafanaExpansion matches the start of a ${NAME} or of a $__<name>{...} in a
// provisioning value. Grafana expands ${NAME} and $__env{NAME} before it reads
// a file through $__file{}, so either could build a read fileRead never sees,
// as $__fi${UNSET}le{...} does, or bring in one that Grafana's environment
// holds. $NAME, which Grafana expands last, it doesn't match.
var grafanaExpansion = regexp.MustCompile(`\$(?:\{|__)`)

// expandsMoreThanFileReads reports whether value, what follows a key's colon
// on a line of plain block YAML, its comment included, holds an expansion, as
// grafanaExpansion finds it, that isn't a read through $__file{}.
func expandsMoreThanFileReads(value string) bool {
	return slices.ContainsFunc(grafanaExpansion.FindAllStringIndex(value, -1), func(at []int) bool {
		return !strings.HasPrefix(value[at[0]:], "$__file{")
	})
}

// plainBlockProblems returns a problem for each line of text, the
// provisioning file name, that plainBlockLine doesn't match, that holds one
// of notPlainBlockChars, or whose key's value holds an expansion but a file
// read, as expandsMoreThanFileReads finds it. The provisioning files are kept
// to that plain block YAML so these rules can read them: it has no anchor,
// alias, merge key, tag, flow collection, escape, or scalar across lines, so
// a line's indentation is its place in the file, and no expansion Grafana
// makes before $__file{}, so a value reads a file through $__file{} only as
// fileRead matches it. Grafana's alerting provisioning reads .json files too,
// and expands $__file{} in them, but these prototypes keep provisioning to
// plain block YAML, so a .json file fails outright.
func plainBlockProblems(name, text string) []string {
	var problems []string
	for i, line := range strings.Split(text, "\n") {
		m := plainBlockLine.FindStringSubmatch(line)
		if m == nil || strings.ContainsAny(line, notPlainBlockChars) || expandsMoreThanFileReads(m[1]) {
			problems = append(problems, fmt.Sprintf("%s line %d isn't plain block YAML, want a blank line, a comment, or a plain key, indented with spaces, then nothing, a plain value, or one quoted on that line with no backslash, no ${ and no $__ but $__file{, and no U+FEFF or line break but \\n anywhere: the provisioning files are kept to plain block YAML so the rules in provisioning_test.go can read them", name, i+1))
		}
	}
	return problems
}

// publicFileReads are the files of Grafana's own folder of the secrets volume
// its provisioning may read outside secureJsonData: the Grafana Cloud
// datasource's query URL and user, which aren't secret, and which Grafana
// takes only as the datasource's own fields.
var publicFileReads = []string{cloudURLFile, cloudUserFile}

// readsOnlyPublicFiles reports whether each file line reads through $__file{}
// is one of publicFileReads, written exactly so.
func readsOnlyPublicFiles(line string) bool {
	for _, m := range fileRead.FindAllStringSubmatch(line, -1) {
		if !slices.Contains(publicFileReads, m[1]) {
			return false
		}
	}
	return true
}

// exposedFileReads returns plainBlockProblems' problems with text, the
// provisioning file name, if it has any, since the rest of the rule reads
// only plain block YAML. Otherwise it returns a problem for each line that
// reads a file through $__file{} anywhere but in a datasource's or an app's
// own secureJsonData: block, where Grafana keeps the file's contents from
// every viewer, but a line that reads only publicFileReads. Grafana reads the
// file as it starts, so a token read anywhere else would reach every signed-in
// viewer.
func exposedFileReads(name, text string) []string {
	if problems := plainBlockProblems(name, text); len(problems) > 0 {
		return problems
	}
	lines := strings.Split(text, "\n")
	var problems []string
	for i, line := range lines {
		if !fileRead.MatchString(line) || readsOnlyPublicFiles(line) {
			continue
		}
		if problem := fileReadProblem(lines, i); problem != "" {
			problems = append(problems, fmt.Sprintf("%s line %d %s", name, i+1, problem))
		}
	}
	return problems
}

// fileReadProblem returns what's wrong with lines[i], a line that reads a
// file through $__file{}, or "" if nothing is: it must sit in the
// secureJsonData: block of an item of a top-level list secureJSONDataOwners
// names. A secureJsonData: nested in jsonData, say, is part of jsonData.
func fileReadProblem(lines []string, i int) string {
	key, block := blockKey(lines, i)
	if key != secureJSONData {
		return fmt.Sprintf("reads a file under %q, want it under %s:, which Grafana never returns to a viewer", key, secureJSONData)
	}
	owner, list := blockKey(lines, block)
	// A list nested in another block, jsonData say, is that block's. owner
	// is "" when list is -1, so blockOf only ever gets a line.
	if !slices.Contains(secureJSONDataOwners, owner) || blockOf(lines, list) >= 0 {
		return fmt.Sprintf("reads a file under the %s: at line %d, which sits under %q, want it a datasource's or an app's own, an item of a top-level list of %q, which Grafana never returns to a viewer", secureJSONData, block+1, owner, secureJSONDataOwners)
	}
	return ""
}

// blockKey returns the key that opens the block lines[i] sits in, and that
// line's index, as blockOf finds it, or "" and -1 at the top level. In plain
// block YAML yamlKey reads every such line; on one it can't, the key is "",
// which no rule accepts, so the rule fails rather than guess.
func blockKey(lines []string, i int) (key string, at int) {
	at = blockOf(lines, i)
	if at < 0 {
		return "", at
	}
	if m := yamlKey.FindStringSubmatch(lines[at]); m != nil {
		key = m[2]
	}
	return key, at
}

// blockOf returns the index of the line that opens the block lines[i] sits
// in: the last line before it, blank lines and comments aside, whose content
// starts at a smaller column, as lineIndent finds it; or -1 at the top level.
// It stops at that line whatever it holds, so a key yamlKey can't read isn't
// passed over for an earlier one, which may be a sibling.
func blockOf(lines []string, i int) int {
	column := len(lineIndent.FindString(lines[i]))
	for j, line := range slices.Backward(lines[:i]) {
		content := strings.TrimSpace(line)
		if content == "" || strings.HasPrefix(content, "#") {
			continue
		}
		if len(lineIndent.FindString(line)) < column {
			return j
		}
	}
	return -1
}

// provisioningReadProblems returns exposedFileReads' problems with each file
// pattern, a glob, matches, as filesGrafanaReads finds them.
func provisioningReadProblems(t *testing.T, pattern string) []string {
	t.Helper()
	var problems []string
	for _, file := range filesGrafanaReads(t, pattern) {
		problems = append(problems, exposedFileReads(file, readFile(t, file))...)
	}
	return problems
}

// Each provisioning file Grafana reads, .json ones included, is plain block
// YAML, and each file Grafana's provisioning reads goes into a datasource's
// secureJsonData, never into its jsonData or another field Grafana returns to
// its viewers, but the Grafana Cloud datasource's URL and user, which
// aren't secret.
func TestGrafanaReadsEachFileIntoSecureJSONData(t *testing.T) {
	for _, problem := range provisioningReadProblems(t, provisioningFiles) {
		t.Error(problem)
	}
}

// Grafana's alerting provisioning reads a .json file, and expands $__file{}
// in it, so both rules for the files Grafana's provisioning reads read a
// .json file in a provisioning folder: the secret rule finds the file a .json
// one reads, and the secureJsonData rule finds a .json one isn't plain block
// YAML.
func TestProvisioningRulesReadEveryFile(t *testing.T) {
	dir := t.TempDir()
	alerting := filepath.Join(dir, "alerting")
	if err := os.Mkdir(alerting, 0o700); err != nil {
		t.Fatalf("make %s: %v", alerting, err)
	}
	writeFile(t, alerting, "contact.json", `{"contactPoints": [{"receivers": [{"settings": {"token": "$__file{/run/secrets/t}"}}]}]}`+"\n")
	pattern := filepath.Join(dir, "*", "*")
	if got, want := fileReadPaths(t, pattern), []string{"/run/secrets/t"}; !slices.Equal(got, want) {
		t.Errorf("fileReadPaths found %q, want %q", got, want)
	}
	requireProblems(t, provisioningReadProblems(t, pattern), "contact.json line 1 isn't plain block YAML")
}

// exposedReadsFile is a provisioning file of plain block YAML that reads one
// file into secureJsonData, whose line ends in a comment, past a comment at a
// smaller column than the read and a blank line, beside a value quoted each
// way, one with a comment after it, and plain values holding &, *, != and a
// comment; one into jsonData; one into a datasource's own field, after its
// secureJsonData block; one into a secureJsonData nested in jsonData; one
// into secureJsonData as a sequence item's first key; and one into an item's
// secureJsonData of a datasources list nested in jsonData. Last, it reads one
// into an item's secureJsonData of a top-level list that holds neither
// datasources nor apps, one into a top-level secureJsonData, and one into an
// app's secureJsonData, beside a plain value starting with a -, and one
// reading a variable as $NAME.
const exposedReadsFile = `apiVersion: 1

datasources:
  - name: "secure" # Quoted, then a comment.
    uid: 'secure'
    url: http://host/?a=1&b=2*3
    secureJsonData: # Never returned to a viewer.
    # The token, at a smaller column than its read.

      basicAuthPassword: $__file{/run/secrets/a}
    jsonData:
      filter: job!=ingest # A comment after a space.
      token: $__file{/run/secrets/b}
  - name: top
    secureJsonData:
      x: y
    password: $__file{/run/secrets/c}
  - name: nested
    jsonData:
      timeInterval: 60s
      secureJsonData:
        basicAuthPassword: $__file{/run/secrets/d}
  - secureJsonData:
      basicAuthPassword: $__file{/run/secrets/e}
    name: first
  - name: deep
    jsonData:
      datasources:
        - secureJsonData:
            basicAuthPassword: $__file{/run/secrets/f}
other:
  - secureJsonData:
      token: $__file{/run/secrets/g}
secureJsonData:
  token: $__file{/run/secrets/h}
apps:
  - type: x-app
    secureJsonData:
      token: $__file{/run/secrets/i}
    jsonData:
      offset: -5m
      user: $APP_USER
`

// The secureJsonData rule finds a file read into jsonData, one read into a
// datasource's own field, one read into a secureJsonData nested in jsonData,
// whether directly or in a datasources list there, and one read into a
// secureJsonData that's no item's of a top-level datasources or apps list,
// naming the line and the block it's in. A file read into a datasource's own
// secureJsonData, written as a sequence item's first key or not, past a
// comment at any column, and one read into an app's, pass, as do the quoted
// values, plain values, $NAME among them, and comments of plain block YAML.
func TestSecureJSONDataRuleFindsEachProblem(t *testing.T) {
	requireProblems(t, exposedFileReads("x.yaml", exposedReadsFile),
		`x.yaml line 13 reads a file under "jsonData"`,
		`x.yaml line 17 reads a file under "datasources"`,
		`x.yaml line 22 reads a file under the secureJsonData: at line 21, which sits under "jsonData"`,
		`x.yaml line 30 reads a file under the secureJsonData: at line 29, which sits under "datasources"`,
		`x.yaml line 33 reads a file under the secureJsonData: at line 32, which sits under "other"`,
		`x.yaml line 35 reads a file under the secureJsonData: at line 34, which sits under ""`,
	)
}

// publicReadsFile is a datasources file reading the Grafana Cloud
// datasource's URL and user, each into the datasource's own field, then, each
// into a field of its own too, the token, the user's file and the token's on
// one line, and the URL's written another way.
const publicReadsFile = `apiVersion: 1

datasources:
  - name: cloud
    url: $__file{/run/secrets/grafana-cloud-url}
    basicAuthUser: $__file{/run/secrets/grafana-cloud-user}
    password: $__file{/run/secrets/grafana-cloud-token}
    user: $__file{/run/secrets/grafana-cloud-user}$__file{/run/secrets/grafana-cloud-token}
    database: $__file{/run/secrets/../secrets/grafana-cloud-url}
`

// The secureJsonData rule passes the Grafana Cloud datasource's URL and user
// read into the datasource's own fields, and finds the token read there, a
// line reading the token beside one of them, and the URL's file written
// otherwise than publicFileReads writes it.
func TestSecureJSONDataRuleAllowsOnlyThePublicFiles(t *testing.T) {
	requireProblems(t, exposedFileReads("x.yaml", publicReadsFile),
		`x.yaml line 7 reads a file under "datasources"`,
		`x.yaml line 8 reads a file under "datasources"`,
		`x.yaml line 9 reads a file under "datasources"`,
	)
}

// notPlainBlockFiles are provisioning files, each with the lines of it that
// aren't plain block YAML. Most are ways Grafana's YAML parser reads a
// $__file{} into jsonData while a reader of the file's lines places it in
// secureJsonData, or never sees it: a flow collection, a quoted value across
// lines, each way, an anchor after a tag, an anchor or an alias on a line of
// its own, under a key that isn't plain, or after more than one space or a
// tab, a merge key, an escape, an escaped line break, a binary value, a line
// break a split at \n misses, a byte order mark in a comment, and the
// expansions Grafana makes before it reads a file, plain or quoted, after a #
// that starts no comment among them. A quoted key, a sequence entry as a
// key's value and a tab for indent are lines this rule can't read either.
var notPlainBlockFiles = []struct {
	desc, text string
	lines      []int
}{
	{"a flow item across lines", `datasources:
  - {name: x, jsonData: {
    secureJsonData:
      "$__file{/run/secrets/t}"}}
`, []int{2, 4}},
	{"a quoted value across lines", `datasources:
  - name: x
    jsonData:
      note: "
datasources:
  - secureJsonData:
      basicAuthPassword: $__file{/run/secrets/t}
"
`, []int{4, 8}},
	{"a single-quoted value across lines", "datasources:\n  - name: x\n    jsonData:\n      note: '\n    secureJsonData:\n" +
		"      basicAuthPassword: $__file{/run/secrets/t}'\n", []int{4}},
	{"an anchor after a tag", `datasources:
  - name: x
    secureJsonData: !!map &s
      basicAuthPassword: $__file{/run/secrets/t}
    jsonData: *s
`, []int{3, 5}},
	{"an anchor and an alias on lines of their own", `datasources:
  - name: x
    secureJsonData:
      &s
      basicAuthPassword: $__file{/run/secrets/t}
    jsonData:
      *s
`, []int{4, 7}},
	{"an alias under a key with a space or a leading digit", `datasources:
  - name: x
    secureJsonData: &s
      basicAuthPassword: $__file{/run/secrets/t}
    json data: *s
    1jsonData: *s
`, []int{3, 5, 6}},
	{"an anchor and an alias after more than one space or a tab", "datasources:\n  - name: x\n    secureJsonData:  &s\n" +
		"      basicAuthPassword: $__file{/run/secrets/t}\n    jsonData: \t*s\n", []int{3, 5}},
	{"a merge key in a flow mapping and in a block", `datasources:
  - name: x
    secureJsonData: &s
      basicAuthPassword: $__file{/run/secrets/t}
    jsonData: {<<: *s}
  - name: y
    jsonData:
      <<: *s
`, []int{3, 5, 8}},
	{"a read spelled with an escape", `datasources:
  - name: x
    jsonData:
      token: "\x24__file{/run/secrets/t}"
`, []int{4}},
	{"a read split by an escaped line break", `datasources:
  - name: x
    jsonData:
      token: "$__fi\
        le{/run/secrets/t}"
`, []int{4, 5}},
	{"a read in a binary value", `datasources:
  - name: x
    jsonData:
      token: !!binary JF9fZmlsZXsvcnVuL3NlY3JldHMvdH0=
`, []int{4}},
	{"line breaks a split at \\n misses", "datasources:\n  - name: x\n    secureJsonData:\n" +
		"      # note\r    jsonData:\r      token: $__file{/run/secrets/t}\n" +
		"      a: b\u0085c\n      d: e\U00002028f\n      g: h\U00002029i\n", []int{4, 5, 6, 7}},
	{"a byte order mark in a comment", "datasources:\n  - name: x\n    # note \uFEFF\n#   jsonData:\n", []int{3}},
	{"expansions Grafana makes before it reads a file", `datasources:
  - name: x
    jsonData:
      token: $__fi${UNSET}le{/run/secrets/t}
      a: ${X}
      b: $__env{X}
      c: "${X}"
      d: '$__env{X}'
      e: x#${X}
      f: "x #${X}"
`, []int{4, 5, 6, 7, 8, 9, 10}},
	{"a quoted key", `datasources:
  - name: x
    "jsonData":
      token: $__file{/run/secrets/t}
`, []int{3}},
	{"a sequence entry as a key's value", `datasources:
  - name: x
    jsonData: - x
    uid: -
`, []int{3, 4}},
	{"a tab for indent", "datasources:\n  - name: x\n\tjsonData:\n\t  token: $__file{/run/secrets/t}\n", []int{3, 4}},
}

// The secureJsonData rule finds each line of each of notPlainBlockFiles that
// isn't plain block YAML, and reads such a file no further.
func TestPlainBlockRuleFindsEachProblem(t *testing.T) {
	for _, tt := range notPlainBlockFiles {
		t.Run(tt.desc, func(t *testing.T) {
			var want []string
			for _, line := range tt.lines {
				want = append(want, fmt.Sprintf("x.yaml line %d isn't plain block YAML", line))
			}
			requireProblems(t, exposedFileReads("x.yaml", tt.text), want...)
		})
	}
}

// cloudSettings starts the name of each variable that would set the Grafana
// Cloud datasource, grafana/provisioning/datasources/ops.yaml, which reads
// its settings from Grafana's folder of the secrets volume, as compose.yaml
// once passed them.
const cloudSettings = "GRAFANA_CLOUD_PROMETHEUS_"

// cloudSettingProblems returns the problems ownShareProblems finds with the
// shared service of model, those unknownVolumeProblems finds, and those
// topLevelKeyProblems finds, then, for each service but the shared one, the
// problems serviceKeyProblems, serviceCloudSettingProblems and, but for
// volumeWriters, sharedVolumeProblems find: the datasource is Grafana's
// alone, its settings would tell another container where the stack is and
// who reads it, and its token would let that container read. Each of
// volumeWriters writes Grafana's folder of the secrets volume, so it mounts
// the whole volume, and volumeWriterProblems pins its mounts instead.
func cloudSettingProblems(model composeModel) []string {
	volumes := sharedServiceVolumes(model)
	problems := ownShareProblems(model.Services[sharedService])
	problems = append(problems, unknownVolumeProblems(model)...)
	problems = append(problems, topLevelKeyProblems(model)...)
	for _, name := range slices.Sorted(maps.Keys(model.Services)) {
		if name == sharedService {
			continue
		}
		s := model.Services[name]
		problems = append(problems, serviceKeyProblems(name, s.raw)...)
		problems = append(problems, serviceCloudSettingProblems(name, s)...)
		if !isVolumeWriter(name) {
			problems = append(problems, sharedVolumeProblems(model, name, volumes)...)
		}
	}
	return problems
}

// otherServiceKeys are the keys of Compose's model that a service but the
// shared one and volumeWriters may set: those compose.yaml's postgres,
// clickhouse, prometheus, collector, kafka and kafka-setup hold in it today,
// networks among them, which Compose adds itself to a service that names no
// network, but prometheus's command and the entrypoints of clickhouse, kafka
// and kafka-setup, which serviceCommands and serviceEntrypoints allow those
// alone. Each was checked to share nothing with
// the shared service, its files, its volumes, its processes or its
// namespaces, nor with the host, through which another container could reach
// the token. dns_opt and dns_search, which oneLabelDialers set as the shared
// service does, so that the name of a store that isn't running never reaches
// the host's resolver with a password, change only the resolver options and
// search domains of the container's own lookups, through Docker's DNS, and
// name no other service, container, file or namespace; the rules here check
// the rest: volumes mount by mount, say,
// networks, which may hold only what serviceNetworkKeys lists, and
// depends_on, which dependsOnProblems pins. Any other key, such as build,
// develop, privileged, volumes_from, secrets, or an entrypoint or a command
// that serviceEntrypoints or serviceCommands doesn't allow, is refused, so a
// key nobody checked opens no route; adding one means checking it first for
// the same.
var otherServiceKeys = []string{"depends_on", "dns_opt", "dns_search", "environment", "healthcheck", "image", "logging", "networks", "ports", "profiles", "pull_policy", "ulimits", "volumes"}

// secretsServiceKeys are the keys of Compose's model that the secrets service
// may set, and certsServiceKeys those the certs service may, as
// otherServiceKeys are for the other services: volumeWriterProblems pins what
// each holds, but pull_policy and logging, which the rules for every service
// check, and the certs service's depends_on, which dependsOnProblems pins.
var (
	secretsServiceKeys = []string{"entrypoint", "image", "logging", "network_mode", "profiles", "pull_policy", "user", "volumes"}
	certsServiceKeys   = []string{"depends_on", "entrypoint", "image", "logging", "network_mode", "profiles", "pull_policy", "user", "volumes"}
)

// grafanaServiceKeys are the keys of Compose's model that the shared service
// may set, as otherServiceKeys are for the other services: those
// compose.yaml's grafana holds in it today, networks among them, which
// Compose adds itself. Each was checked to change neither which files Grafana
// reads nor where it sends the Grafana Cloud token, or a rule here pins what
// it holds: entrypoint, and the health check's test, which runs in Grafana's
// container too, grafanaStartProblems pins to one each; environment may name
// only what grafanaEnvironment lists; volumes must be exactly grafanaMounts;
// networks may hold only what serviceNetworkKeys lists; depends_on
// dependsOnProblems pins; dns_opt and dns_search dnsProblems checks; and
// image, ports, logging, profiles and pull_policy the rules for every service
// check. Any other key is refused: command above all, whose cfg: arguments
// Grafana's start script hands to its server, where they override every GF_*
// setting; env_file, whose variables Compose's model doesn't show; configs,
// which can put a grafana.ini in place; user; and extra_hosts or dns, which
// can answer the Grafana Cloud URL's host name with another host. Adding one
// means checking it first for the same.
var grafanaServiceKeys = []string{"depends_on", "dns_opt", "dns_search", "entrypoint", "environment", "healthcheck", "image", "logging", "networks", "ports", "profiles", "pull_policy", "volumes"}

// grafanaEnvironment are the names the shared service may set in its
// environment: the GF_* settings compose.yaml's grafana sets today, each
// checked to change neither which files Grafana reads nor where it sends the
// Grafana Cloud token. This rule checks names only: postgres/compose_test.go's
// grafanaSettings, secretsvolume_test.go's fileSettingPins and
// compose_test.go's pluginProblems pin most values. Any other name is
// refused, above all a GF_PATHS_* setting, which moves where Grafana reads its
// settings and provisioning, and a proxy variable in either case, which
// routes the token through another host. Adding one means checking it first.
var grafanaEnvironment = []string{
	"GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES", "GF_ANALYTICS_CHECK_FOR_UPDATES", "GF_ANALYTICS_REPORTING_ENABLED",
	"GF_AUTH_ANONYMOUS_ENABLED", "GF_AUTH_LOGIN_MAXIMUM_INACTIVE_LIFETIME_DURATION", "GF_AUTH_LOGIN_MAXIMUM_LIFETIME_DURATION",
	"GF_EXPLORE_ENABLED", "GF_METRICS_ENABLED", "GF_NEWS_NEWS_FEED_ENABLED",
	"GF_PLUGINS_DISABLE_PLUGINS", "GF_PLUGINS_PLUGIN_ADMIN_ENABLED", "GF_PLUGINS_PREINSTALL_AUTO_UPDATE", "GF_PLUGINS_PREINSTALL_SYNC", "GF_PLUGINS_PUBLIC_KEY_RETRIEVAL_DISABLED",
	"GF_PUBLIC_DASHBOARDS_ENABLED",
	"GF_SECURITY_ADMIN_PASSWORD", "GF_SECURITY_COOKIE_SAMESITE", "GF_SECURITY_CSRF_ALWAYS_CHECK", "GF_SECURITY_DISABLE_GRAVATAR", "GF_SECURITY_SECRET_KEY",
	"GF_SERVER_DOMAIN", "GF_SERVER_ENFORCE_DOMAIN", "GF_SNAPSHOTS_ENABLED", "GF_UNIFIED_ALERTING_ENABLED", "GF_USERS_LOGIN_HINT",
}

// grafanaEnvironmentProblems returns a problem for each name env, the shared
// service's environment, sets that allowed doesn't list, with a value or
// without, naming it, never its value: allowed is grafanaEnvironment for
// compose.yaml alone, and googleOverlayEnvironment's names with
// compose.google.yaml.
func grafanaEnvironmentProblems(env composeEnvironment, allowed []string) []string {
	var problems []string
	for _, name := range unlisted(slices.Sorted(maps.Keys(env)), allowed) {
		problems = append(problems, fmt.Sprintf("service %s sets %s in its environment, which provisioning_test.go's grafanaEnvironment doesn't list, want only the names it lists, each checked to change neither which files Grafana reads nor where it sends the token: a GF_PATHS_* setting moves where it reads its provisioning from, and a proxy variable sends the token through another host; adding a name there means checking that first", sharedService, name))
	}
	return problems
}

// serviceCommands holds the one command, as Compose's model holds it, that a
// service but the shared one may set, by service: one service, one list of
// arguments, each checked, since what a command does rests on its image's
// entrypoint and on each argument, so any other service's command, and any
// other list, is refused.
//
// prometheus's entrypoint is the Prometheus server, /bin/prometheus, with no
// shell in between, so its command is the server's own flags, and these share
// nothing with the shared service. The config file is prometheus's one bind,
// of prometheus/prometheus.yml, read-only, at the path --config.file names,
// which prometheusBindProblems checks, and scrapes nothing, as
// TestPrometheusFolderScrapesNothing checks every file there does; the
// storage path is where the service's own named volume is mounted, which
// sharedVolumeProblems checks isn't one the shared service mounts; the
// retention time says how long that storage keeps samples, and the retention
// size, the last argument, how many bytes its blocks may take, Prometheus
// deleting the oldest first, so each bounds only Prometheus's own storage, on
// its own named volume; the OTLP receiver takes metrics pushed to
// Prometheus's own port, so Prometheus dials out to nothing; and the CORS
// origin, a pattern Prometheus anchors at both ends, names Prometheus's own
// page alone, in place of the default, any origin, so another site's page can
// neither read Prometheus's answers nor send it a JSON or protobuf write. Such
// a page can still send a "simple" request, a text/plain POST, which no CORS
// setting stops. None names another service, a container, the host's files or
// a namespace, and Prometheus holds no secret:
// it reaches the shared service only as every service on Compose's network
// can, which these flags don't change. The flags left out stay refused:
// --web.enable-admin-api, which lets any caller delete series and snapshot the
// storage, --web.enable-lifecycle, which lets one reload or stop the server,
// and --web.enable-remote-write-receiver among them. The check rests on the
// image compose.yaml pins, so a new image means checking its entrypoint
// again.
var serviceCommands = map[string][]string{
	prometheusService: {configFlag + "/etc/prometheus/prometheus.yml", "--storage.tsdb.path=/prometheus", "--storage.tsdb.retention.time=30d", "--web.enable-otlp-receiver", `--web.cors.origin=http://127\.0\.0\.1:9090`, "--storage.tsdb.retention.size=1GB"},
}

// serviceEntrypoints holds the one entrypoint, as Compose's model holds it,
// that a service but the shared one may set, by service, as serviceCommands
// holds commands: any other service's entrypoint, and any other list, is
// refused.
//
// clickhouse's runs requireAdmin's script, by /bin/sh, on the image's own
// entrypoint, /entrypoint.sh: the script runs its arguments only once
// ClickHouse's folder of the secrets volume holds an admin's password
// make-secrets.sh would make, so ClickHouse stops, rather than make admin
// with an empty password, on a start that skips the secrets service. The
// script reads nothing but that file, and is bound read-only from the
// clickhouse prototype's folder, as boundFileProblems checks; the
// image's entrypoint, with no argument, starts the server as it would
// unchecked, the image having no command of its own. None of the three names
// another service, a container, the host's files or a namespace, so they
// share nothing with the shared service. The check rests on the image
// compose.yaml pins, whose entrypoint and command were read with docker image
// inspect, so a new image means checking them again.
//
// kafka's runs startKafka's script by /bin/bash, in place of the image's own
// entrypoint and command: it starts the broker with the image's
// kafka-server-start.sh from kafkaConfig's file, and reads only its own
// folder of the secrets volume and kafkaNames' file. kafka-setup's runs
// kafkaSetup's script by /bin/bash on ClickHouse's image: it signs in to
// clickhouse over Compose's network, as any service can, reads only its own
// folder and setupNames' file, and exits. boundFileProblems pins each of
// those binds. Neither names another service's files, volumes or namespaces.
// The Kafka image's own entrypoint and command, which kafka's replaces,
// weren't read with docker image inspect.
var serviceEntrypoints = map[string][]string{
	clickhouseService: {"/bin/sh", requireAdmin.target, "/entrypoint.sh"},
	kafkaService:      {"/bin/bash", startKafka.target},
	kafkaSetupService: {"/bin/bash", kafkaSetup.target},
}

// argumentPin is a key of Compose's model that a service but the shared one
// may set only to one list of arguments: the name of the list that holds it,
// by service, the list itself, and what a service it allows runs without the
// key.
type argumentPin struct {
	list    string
	allowed map[string][]string
	without string
}

// argumentPins are the keys argumentPin describes, by key.
var argumentPins = map[string]argumentPin{
	"command":    {"serviceCommands", serviceCommands, "it runs its image's own arguments, which nobody checked"},
	"entrypoint": {"serviceEntrypoints", serviceEntrypoints, "it runs its image's own entrypoint, without the script the one allowed runs"},
}

// serviceNetworkKeys are the keys, as keyPaths writes them, that the networks
// of any service may hold in Compose's model, the shared one's included:
// Compose's own default network, with nothing under it, as Compose adds it to
// a service that names no network. Any other is refused, such as
// default.aliases, which can answer a name the shared service dials on that
// network, Grafana Cloud's say, or another network; adding one means checking
// first that it shares nothing with the shared service, and changes nothing
// the shared service dials.
var serviceNetworkKeys = []string{"default"}

// mountKeys are the keys, as keyPaths writes them, that a mount of any
// service may hold in Compose's model, the shared one's included: those the
// mounts of compose.yaml's postgres, clickhouse and grafana hold today,
// bind.create_host_path and an empty volume among them, which Compose adds
// itself to a mount in the short syntax. Any other, such as bind.propagation
// or volume.subpath, is refused, but a mount of the secrets volume may hold
// volume.subpath too, which mountProblem pins to the service's own folder;
// adding one means checking first that it shares nothing with the shared
// service, and changes nothing the shared service reads.
var mountKeys = []string{"bind", "bind.create_host_path", "read_only", "source", "target", "type", "volume"}

// secretsMountKey is the key, as keyPaths writes it, that a mount of the
// secrets volume may hold beside mountKeys: the folder of the volume it
// mounts.
const secretsMountKey = "volume.subpath"

// topLevelKeys are the keys that each entry of Compose's model's top-level
// configs, networks, secrets and volumes may hold: those compose.yaml's
// entries hold in it today, name among them, which Compose adds itself.
// compose.yaml has no config and no secret, so each may hold none, and its
// secrets volume, external, secretsVolumeProblems pins instead. Any other,
// such as a volume's driver_opts, which can bind a folder of the host, is
// refused; adding one means checking first that it shares nothing with the
// shared service.
var topLevelKeys = map[string][]string{
	"configs":  nil,
	"networks": {"name"},
	"secrets":  nil,
	"volumes":  {"name"},
}

// listedOnly ends the problem of a key that grafanaServiceKeys,
// otherServiceKeys, secretsServiceKeys, certsServiceKeys, serviceNetworkKeys,
// mountKeys or topLevelKeys doesn't list.
const listedOnly = "want only the keys it lists, each checked to share nothing with " + sharedService + ", so no other container reaches the token through one, and to change neither which files " + sharedService + " reads nor where it sends the token: adding a key there means checking that first"

// keysOf returns the keys of v, a part of Compose's model, sorted, or none if
// it isn't a map.
func keysOf(v any) []string {
	m, _ := v.(map[string]any)
	return slices.Sorted(maps.Keys(m))
}

// keyPaths returns the path of each key that v, a part of Compose's model at
// path, holds, each followed by the paths of the keys in its value, at any
// depth, as visitStrings writes a path: bind, then bind.create_host_path,
// say.
func keyPaths(path string, v any) []string {
	m, _ := v.(map[string]any)
	var paths []string
	for _, key := range keysOf(m) {
		at := strings.TrimPrefix(path+"."+key, ".")
		paths = append(paths, at)
		paths = append(paths, keyPaths(at, m[key])...)
	}
	return paths
}

// unlisted returns each of keys that allowed doesn't list, in order, reusing
// keys' storage.
func unlisted(keys, allowed []string) []string {
	return slices.DeleteFunc(keys, func(key string) bool { return slices.Contains(allowed, key) })
}

// serviceKeyProblems returns the problem unlistedKeyProblem finds with each
// key of the service name, raw as Compose's model holds it, that
// otherServiceKeys doesn't list, or grafanaServiceKeys for the shared
// service, secretsServiceKeys for the secrets service and certsServiceKeys
// for the certs service, then a problem for each key in its networks that
// serviceNetworkKeys doesn't list.
func serviceKeyProblems(name string, raw any) []string {
	service, _ := raw.(map[string]any)
	allowed, list := otherServiceKeys, "otherServiceKeys"
	switch name {
	case sharedService:
		allowed, list = grafanaServiceKeys, "grafanaServiceKeys"
	case secretsService:
		allowed, list = secretsServiceKeys, "secretsServiceKeys"
	case certsService:
		allowed, list = certsServiceKeys, "certsServiceKeys"
	}
	var problems []string
	for _, key := range unlisted(keysOf(raw), allowed) {
		if problem := unlistedKeyProblem(name, list, key, service[key]); problem != "" {
			problems = append(problems, problem)
		}
	}
	for _, key := range unlisted(keyPaths("", service["networks"]), serviceNetworkKeys) {
		problems = append(problems, fmt.Sprintf("service %s sets networks.%s, which provisioning_test.go's serviceNetworkKeys doesn't list, %s", name, key, listedOnly))
	}
	return problems
}

// unlistedKeyProblem returns the problem with the service name setting key,
// which the key list named list doesn't list, to value, as Compose's model
// holds it, or "" if key is one of argumentPins and value the one list of
// arguments it allows the service, argument for argument. It never quotes
// value, which may hold a password.
func unlistedKeyProblem(name, list, key string, value any) string {
	pin := argumentPins[key]
	allowed, ok := pin.allowed[name]
	switch {
	case !ok:
		return fmt.Sprintf("service %s sets %s, which provisioning_test.go's %s doesn't list, %s", name, key, list, listedOnly)
	case !isCommand(value, allowed):
		return fmt.Sprintf("service %s sets %s to other arguments than the ones provisioning_test.go's %s allows it, want exactly %q, each checked to share nothing with %s, so no other container reaches the token through one: changing them means checking that first", name, key, pin.list, allowed, sharedService)
	}
	return ""
}

// isCommand reports whether command, a command or an entrypoint as Compose's
// model holds it, a list of strings, is args, argument for argument.
func isCommand(command any, args []string) bool {
	list, _ := command.([]any)
	return slices.EqualFunc(list, args, func(arg any, want string) bool { return arg == want })
}

// topLevelKeyProblems returns a problem for each key of each entry of model's
// top-level configs, networks, secrets and volumes that topLevelKeys doesn't
// list for its kind, but the secrets volume's, which secretsVolumeProblems
// pins.
func topLevelKeyProblems(model composeModel) []string {
	var problems []string
	for _, kind := range slices.Sorted(maps.Keys(topLevelKeys)) {
		entries, _ := model.raw[kind].(map[string]any)
		for _, name := range keysOf(entries) {
			if kind == "volumes" && name == secretsVolume {
				continue
			}
			for _, key := range unlisted(keysOf(entries[name]), topLevelKeys[kind]) {
				problems = append(problems, fmt.Sprintf("top-level %s %s sets %s, which provisioning_test.go's topLevelKeys doesn't list for %s, %s", kind, name, key, kind, listedOnly))
			}
		}
	}
	return problems
}

// shareNothing ends the problem of a service that shares with the shared
// service what these rules look for: its volumes, through a named volume, or
// the folder of its own files, through a bind. Every other route is a key,
// or a mount's key, that otherServiceKeys and mountKeys don't list. The mount
// rules compare path text, though: they follow no symlink, so a link in a
// prototype's folder, but the local Prometheus's, whose folder rule refuses
// one, can lead anywhere, the shared service's folder and .env included.
const shareNothing = "want no service but " + sharedService + " to share its volumes, its own files, its processes, or its IPC or network namespace, so none reaches the token through them"

// sharedThrough names what a service shares through each key of Compose's
// model that can name another service, or a container, to share it with.
var sharedThrough = map[string]string{
	"volumes_from": "volumes",
	"pid":          "processes",
	"ipc":          "IPC namespace",
	"network_mode": "network namespace",
}

// shareRef is one of sharedThrough's keys of a service, and what it names, as
// Compose's model holds it, or "" if it's unset.
type shareRef struct{ key, ref string }

// shareRefs returns a shareRef for each entry of s's volumes_from, then for
// its pid, its ipc and its network_mode, set or not.
func shareRefs(s composeService) []shareRef {
	refs := make([]shareRef, 0, len(s.VolumesFrom)+3)
	for _, from := range s.VolumesFrom {
		refs = append(refs, shareRef{"volumes_from", from})
	}
	return append(refs, shareRef{"pid", s.PID}, shareRef{"ipc", s.IPC}, shareRef{"network_mode", s.NetworkMode})
}

// ownShareProblems returns a problem for each of s's shareRefs that's set at
// all, s the shared service. Joining another service's or a container's
// namespace, or mounting its volumes, shares it just the same as being
// joined: a pid namespace shared either way lets each side's processes reach
// the other's, and another service's volume mounted in Grafana's container
// could hold what Grafana reads.
func ownShareProblems(s composeService) []string {
	var problems []string
	for _, r := range shareRefs(s) {
		if r.ref != "" {
			problems = append(problems, fmt.Sprintf("%s sets %s %q, want it unset, so %s shares no %s with another service, a container or the host, whichever side names the other", sharedService, r.key, r.ref, sharedService, sharedThrough[r.key]))
		}
	}
	return problems
}

// volumeName returns the Docker volume that model's top-level volume key is:
// its name, or its key if model holds no name for it. The secrets volume's
// name, the one a variable may name, is read as Compose fills it in, from
// the project's name, so a volume that names it under another key, written
// out or not, is still the same volume.
func volumeName(model composeModel, key string) string {
	switch name := model.Volumes[key].Name; name {
	case "":
		return key
	case secretsVolumeName:
		return projectSecretsVolume(model)
	default:
		return name
	}
}

// dockerVolume returns the Docker volume v, a volume a service of model
// mounts, is, if it's a named volume, as volumeName finds it. It returns ""
// for an anonymous volume, and for a mount of another type, such as a bind
// or an image, whose source isn't a volume's key.
func dockerVolume(model composeModel, v composeServiceVolume) string {
	if v.Type != "volume" || v.Source == "" {
		return ""
	}
	return volumeName(model, v.Source)
}

// volumeMount is the part of a named volume that a service mounts: the Docker
// volume, as dockerVolume finds it, and the folder of it, or "" for the whole
// volume.
type volumeMount struct{ volume, subpath string }

// mountOf returns the part of a named volume that v, a mount of a service of
// model, mounts, its volume "" if it's no named volume.
func mountOf(model composeModel, v composeServiceVolume) volumeMount {
	return volumeMount{volume: dockerVolume(model, v), subpath: v.Volume.Subpath}
}

// overlaps reports whether m and other share a file: they're of one Docker
// volume, and one's folder holds the other's, the whole volume holding every
// folder.
func (m volumeMount) overlaps(other volumeMount) bool {
	return m.volume == other.volume && (holds(m.subpath, other.subpath) || holds(other.subpath, m.subpath))
}

// holds reports whether folder, a volume's subpath, or "" for the whole
// volume, is inner or holds it, each read cleaned.
func holds(folder, inner string) bool {
	if folder == "" {
		return true
	}
	folder, inner = path.Clean(folder), path.Clean(inner)
	return inner == folder || strings.HasPrefix(inner, folder+"/")
}

// sharedServiceVolumes returns the part of each named volume the shared
// service of model mounts, as mountOf finds it.
func sharedServiceVolumes(model composeModel) []volumeMount {
	var mounts []volumeMount
	for _, v := range model.Services[sharedService].Volumes {
		if m := mountOf(model, v); m.volume != "" {
			mounts = append(mounts, m)
		}
	}
	return mounts
}

// sharedVolumeProblems returns a problem for each named volume the service
// name of model mounts, by whatever key, a part of which overlaps one of
// shared, the parts of named volumes the shared service mounts, each as
// mountOf finds it. Grafana's database, in its volume, holds the datasource's
// token, encrypted under Grafana's secret_key, so a container that mounts the
// volume, and reads the key, can decrypt it; Grafana's folder of the secrets
// volume holds the token itself, and the key.
func sharedVolumeProblems(model composeModel, name string, shared []volumeMount) []string {
	var problems []string
	for _, v := range model.Services[name].Volumes {
		if m := mountOf(model, v); m.volume != "" && slices.ContainsFunc(shared, m.overlaps) {
			problems = append(problems, fmt.Sprintf("service %s mounts volume %s, Docker's %s, folder %q, at %s, which %s mounts too, %s", name, v.Source, m.volume, m.subpath, v.Target, sharedService, shareNothing))
		}
	}
	return problems
}

// unknownVolume ends the problem of a volume whose Docker volume
// dockerVolume can't tell, which may be the shared service's.
const unknownVolume = "which Compose's model holds as written, so this rule can't tell which Docker volume it is, and it may be " + sharedService + "'s, want it written out"

// unknownVolumeProblems returns a problem for each top-level volume of model
// whose name holds a $, but the secrets volume's name, which volumeName fills
// in from the project's name, then for each named volume a service mounts,
// the shared one included, by a source that isn't a top-level volume's key.
// Compose's model holds a variable as written, so dockerVolume can't tell
// which Docker volume either is: ${V:-grafana-data} as a source, or
// ${X:-telemetry_grafana-data} as a name, mounts Grafana's.
func unknownVolumeProblems(model composeModel) []string {
	var problems []string
	for _, key := range slices.Sorted(maps.Keys(model.Volumes)) {
		if name := model.Volumes[key].Name; name != secretsVolumeName && strings.Contains(name, "$") {
			problems = append(problems, fmt.Sprintf("volume %s is named %q, %s", key, name, unknownVolume))
		}
	}
	for _, name := range slices.Sorted(maps.Keys(model.Services)) {
		for _, v := range model.Services[name].Volumes {
			if _, declared := model.Volumes[v.Source]; v.Type == "volume" && v.Source != "" && !declared {
				problems = append(problems, fmt.Sprintf("service %s mounts volume %q at %s, no top-level volume's key, %s", name, v.Source, v.Target, unknownVolume))
			}
		}
	}
	return problems
}

// grafanaFolder is the folder, beside the Compose file, of the shared
// service's own files: its provisioning and its dashboards.
const grafanaFolder = "grafana"

// grafanaFolderBinds are the folders of grafanaFolder that compose.yaml binds
// into the shared service's container, read-only, each at its target: its
// provisioning, whose files the rules here read, and its dashboards, which
// its one dashboard provider loads. grafanaMounts holds Grafana to these
// binds, and TestGrafanaReadsNoLink reads every entry under each, so the two
// name the same folders.
var grafanaFolderBinds = []struct{ folder, target string }{
	{"provisioning", "/etc/grafana/provisioning"},
	{"dashboards", "/etc/grafana/dashboards"},
}

// grafanaDataVolume is the shared service's named volume, which holds its
// database, and grafanaDataTarget where the service mounts it.
const (
	grafanaDataVolume = "grafana-data"
	grafanaDataTarget = "/var/lib/grafana"
)

// mountProblems returns the problem mountProblem finds with each mount of
// each service of model, Compose's model of a Compose file in dir, and the
// same mount of written, Compose's model of that file with its paths as
// written, which holds each service's mounts in the same order, then the
// problems mountKeyProblems finds; or a problem with a service whose mounts
// the two models don't hold alike.
func mountProblems(model, written composeModel, dir string) []string {
	var problems []string
	for _, name := range slices.Sorted(maps.Keys(model.Services)) {
		s, asWritten := model.Services[name], written.Services[name].Volumes
		if len(asWritten) != len(s.Volumes) {
			problems = append(problems, fmt.Sprintf("service %s has %d mounts in Compose's model and %d as written, want the same, so the mount rule reads each one as written", name, len(s.Volumes), len(asWritten)))
			continue
		}
		for i, v := range s.Volumes {
			if problem := mountProblem(name, s.Profiles, v, asWritten[i].Source, dir); problem != "" {
				problems = append(problems, problem)
			}
		}
		problems = append(problems, mountKeyProblems(name, s.raw)...)
	}
	return problems
}

// mountProblem returns the problem with v, a mount of the service name,
// whose profiles are profiles, or "" if there's none. Whatever its type and
// service, a mount's source, as the file writes it, written, may hold no $
// after dir, the Compose file's folder, and its target none: Compose reads a
// variable before it parses the mount and resolves its path, so the rule
// can't tell what one mounts. Compose's model cleans the path, so
// ./postgres/${X:-../..}/../.., or $X/../proc, binds outside dir, though the
// model holds a path in it; and it holds a short-syntax mount written as one
// whole variable, ${M:-/var/run/docker.sock:/var/run/docker.sock}, as an
// anonymous volume at that target, though Compose binds the default. A
// variable in a short-syntax mount's mode, as in :ro,${MODE-rw}, the model
// drops, holding read_only, so the rule can't see it. The mounts of each of
// volumeWriters volumeWriterProblems pins. Any other service's mount of the
// secrets volume, the shared one's included, is of its own folder, the one
// named for it, read-only, at secretsMount, as secretsMountProblem checks.
// Each bind or named pipe of the shared service lies in its own folder,
// dir's grafanaFolder, as dirFolder finds v's source, an absolute path on the
// host, and grafanaMountProblems holds it to exactly grafanaMounts' mounts.
// Any other service mounts only a volume, which sharedVolumeProblems
// and unknownVolumeProblems check, or a read-only bind in its own folder, as
// ownFolder finds it. A bind anywhere else can reach the host's files,
// Docker's socket, or, through the host's /proc, Grafana's files under
// /proc/<pid>/root; one of grafanaFolder can change Grafana's provisioning,
// to read the token where it's shown; one of .env can change what Compose
// reads; and a writable one can change what the host later runs, such as a
// prototype's Go code. Another type of mount is none these rules read, and a
// named pipe such as \\.\pipe\docker_engine reaches Docker's API.
func mountProblem(name string, profiles []string, v composeServiceVolume, written, dir string) string {
	isPath := v.Type == "bind" || v.Type == "npipe"
	folder := dirFolder(dir, v.Source)
	switch {
	// A source written starting with dir is read after it, since the
	// checkout's own path may hold a $; a relative one can't hold that path.
	case strings.Contains(strings.TrimPrefix(written, dir), "$") || strings.Contains(v.Target, "$"):
		return fmt.Sprintf("service %s mounts %q at %s, with a variable in its source or target, which Compose reads before it parses the mount and resolves its path, so this rule can't tell what it mounts or where, and it may be what the service mustn't, want both written out", name, written, v.Target)
	case isVolumeWriter(name):
		return ""
	case v.Type == "volume" && v.Source == secretsVolume:
		return secretsMountProblem(name, v)
	case name == sharedService && isPath && folder != grafanaFolder:
		return fmt.Sprintf("service %s binds %s, outside %s, want each of its binds in its own folder, so it reaches neither the host's files, Docker's socket, nor another prototype's files or .env", name, v.Source, filepath.Join(dir, grafanaFolder))
	case name == sharedService, v.Type == "volume":
		return ""
	case v.Type != "bind":
		return fmt.Sprintf("service %s has a mount of type %s at %s, want only volumes and read-only binds in its own prototype's folder, the mounts these rules read", name, v.Type, v.Target)
	case !v.ReadOnly:
		return fmt.Sprintf("service %s binds %s writable, want it read-only, so the container can't change what the host runs or Compose reads, such as a prototype's Go code", name, v.Source)
	case !ownFolder(folder, profiles):
		return fmt.Sprintf("service %s binds %s, in no folder of %s named for one of its profiles %q but %s, %s", name, v.Source, dir, profiles, grafanaFolder, shareNothing)
	}
	return ""
}

// dirFolder returns the folder of dir that path lies in, or is: the first
// element of path's path from dir, both absolute, as filepath.Rel finds it,
// after cleaning both, so a .. can't climb out, and as path writes it. It
// returns "." for dir itself, and "" for a path outside dir.
func dirFolder(dir, path string) string {
	rel, err := filepath.Rel(dir, path)
	folder, _, _ := strings.Cut(filepath.ToSlash(rel), "/")
	if err != nil || folder == ".." {
		return ""
	}
	return folder
}

// profileName is a profile's name as the Compose specification writes one,
// but with no dot: letters, digits, _ and -, starting with a letter or a
// digit. Compose's model holds whatever a file writes, but a folder named any
// other way, such as .env, or grafana with a space after it, which Windows
// drops, isn't a prototype's; nor is one with a dot, such as compose.yaml, a
// file's name, or grafana., whose dot Windows drops too.
var profileName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]+$`)

// ownFolder reports whether folder, a folder of the prototypes folder as
// dirFolder finds it, is a service's own: named exactly for one of profiles,
// the service's, so the verdict is the same on every platform, whatever case
// its file system ignores; named as profileName reads it; and not
// grafanaFolder in any case.
func ownFolder(folder string, profiles []string) bool {
	return slices.Contains(profiles, folder) && profileName.MatchString(folder) && !strings.EqualFold(folder, grafanaFolder)
}

// mountKeyProblems returns a problem for each key of each mount of the
// service name, raw as Compose's model holds it, that mountKeys doesn't list,
// with secretsMountKey for a mount of the secrets volume.
func mountKeyProblems(name string, raw any) []string {
	service, _ := raw.(map[string]any)
	mounts, _ := service["volumes"].([]any)
	secretsKeys := append(slices.Clone(mountKeys), secretsMountKey)
	var problems []string
	for i, mount := range mounts {
		allowed := mountKeys
		if m, _ := mount.(map[string]any); m["type"] == "volume" && m["source"] == secretsVolume {
			allowed = secretsKeys
		}
		for _, key := range unlisted(keyPaths("", mount), allowed) {
			problems = append(problems, fmt.Sprintf("service %s sets volumes[%d].%s, which provisioning_test.go's mountKeys doesn't list, %s", name, i, key, listedOnly))
		}
	}
	return problems
}

// grafanaMounts returns the mounts the shared service has, as Compose's model
// holds them, of a Compose file in dir, each bind's source cleaned: its
// database's named volume; each of grafanaFolderBinds, read-only; syncViewer's
// script, read-only, at the path its entrypoint runs; and its own folder of
// the secrets volume, read-only, at secretsMount.
func grafanaMounts(dir string) []composeServiceVolume {
	mounts := []composeServiceVolume{{Type: "volume", Source: grafanaDataVolume, Target: grafanaDataTarget}}
	for _, bind := range grafanaFolderBinds {
		mounts = append(mounts, composeServiceVolume{Type: "bind", Source: filepath.Join(dir, grafanaFolder, bind.folder), Target: bind.target, ReadOnly: true})
	}
	script := composeServiceVolume{Type: "bind", Source: filepath.Join(dir, filepath.FromSlash(syncViewer.file)), Target: syncViewer.target, ReadOnly: true}
	secretsFolder := composeServiceVolume{Type: "volume", Source: secretsVolume, Target: secretsMount, ReadOnly: true}
	secretsFolder.Volume.Subpath = sharedService
	return append(mounts, script, secretsFolder)
}

// grafanaMountProblems returns a problem for each mount of the shared service
// of model, Compose's model of a Compose file in dir, that grafanaMounts
// doesn't list, each mount it lists matching one alone, a bind's source
// compared cleaned; then a problem for each mount it lists that the service
// lacks. Grafana reads its settings and its provisioning under /etc/grafana,
// so another mount there, a file bound over
// grafana/provisioning/datasources/ops.yaml say, would have it read a
// datasource the rules never read, which could send the token to another URL
// while every rule passes; a mount elsewhere could hold a plugin or a file a
// setting names; and a folder of grafanaFolder bound beside those
// grafanaFolderBinds lists would go unread by TestGrafanaReadsNoLink. The
// mounts' other keys mountKeyProblems checks. A problem names the mount,
// which holds no secret.
func grafanaMountProblems(model composeModel, dir string) []string {
	want := grafanaMounts(dir)
	var problems []string
	for _, v := range model.Services[sharedService].Volumes {
		compared := v
		if v.Type == "bind" {
			compared.Source = filepath.Clean(v.Source)
		}
		if i := slices.Index(want, compared); i >= 0 {
			want = slices.Delete(want, i, i+1)
			continue
		}
		problems = append(problems, fmt.Sprintf("service %s mounts %+v, which provisioning_test.go's grafanaMounts doesn't list, want only the mounts it lists: another, under /etc/grafana above all, where Grafana reads its settings and provisioning, could have it read a datasource the rules never read, and send the token to another URL", sharedService, v))
	}
	for _, v := range want {
		problems = append(problems, fmt.Sprintf("service %s doesn't mount %+v, which provisioning_test.go's grafanaMounts lists, want each mount it lists, so the rules read each folder Grafana reads", sharedService, v))
	}
	return problems
}

// writtenFileProblems returns the problems writtenSourceProblems finds with
// the top-level secrets, then the configs, of written, Compose's model of a
// Compose file with its paths as written.
func writtenFileProblems(written composeModel) []string {
	problems := writtenSourceProblems("secret", written.Secrets)
	return append(problems, writtenSourceProblems("config", written.Configs)...)
}

// writtenSourceProblems returns a problem for each of sources, secrets or
// configs by name as kind says, whose file, as written, isn't plain, as
// plainFile reads it. Compose's model of resolved paths cleans the path, so a
// variable a later .. cancels, as in ${A:-x}/../token, or one whose default's
// .. cancels the variable's start, as ${B:-x/../y} becomes <dir>/y}, isn't
// there for the rules to read; and one after other text, or in a default,
// names a file they can't tell.
func writtenSourceProblems(kind string, sources map[string]composeSource) []string {
	var problems []string
	for _, name := range slices.Sorted(maps.Keys(sources)) {
		if file := sources[name].File; !plainFile(file) {
			problems = append(problems, fmt.Sprintf("%s %s's file %q, as written, holds a $ but as one whole ${NAME:-default} whose default holds no $ and no .. element, so the rules can't tell which file Compose mounts, want no $, or ${NAME:-default} alone", kind, name, file))
		}
	}
	return problems
}

// plainFile reports whether file, a secret's or a config's file as written,
// holds no $, or is one whole ${NAME:-default}, as fileDefault reads it,
// whose default holds no $ and no .. element.
func plainFile(file string) bool {
	if !strings.Contains(file, "$") {
		return true
	}
	m := fileDefault.FindStringSubmatchIndex(file)
	if m == nil || m[0] != 0 {
		return false
	}
	def := file[m[2]:m[3]]
	return !strings.Contains(def, "$") && !slices.Contains(strings.Split(filepath.ToSlash(def), "/"), "..")
}

// serviceCloudSettingProblems returns a problem for each variable starting
// with cloudSettings that s, the service name, names in its environment, with
// a value or without, then for each reference it makes to one, anywhere.
func serviceCloudSettingProblems(name string, s composeService) []string {
	var problems []string
	for _, key := range slices.Sorted(maps.Keys(s.Environment)) {
		if strings.HasPrefix(key, cloudSettings) {
			problems = append(problems, fmt.Sprintf("service %s sets %s in its environment, want the Grafana Cloud datasource's settings on %s alone", name, key, sharedService))
		}
	}
	visitStrings("", s.raw, func(at, value string) {
		for _, ref := range variableReferences(value, "") {
			if strings.HasPrefix(ref.name, cloudSettings) {
				problems = append(problems, fmt.Sprintf("service %s reads %s at %s, want the Grafana Cloud datasource's settings read by %s alone", name, ref.name, at, sharedService))
			}
		}
	})
	return problems
}

// The shared Grafana is the one service of compose.yaml to set or read the
// Grafana Cloud datasource's settings, and it joins no other's volumes or
// namespaces; every other service sets only the keys otherServiceKeys lists,
// and the one command serviceCommands and the one entrypoint
// serviceEntrypoints allow it, if any, joins only the network
// serviceNetworkKeys lists, and mounts none of Grafana's named volumes; each
// service serviceCommands allows a command, and serviceEntrypoints an
// entrypoint, sets exactly that one, as argumentPinProblems decides; and the
// top-level volumes, secrets, configs and networks hold only the keys
// topLevelKeys lists.
func TestOnlyGrafanaReadsTheCloudSettings(t *testing.T) {
	model := prototypesModel(t)
	for _, problem := range slices.Concat(cloudSettingProblems(model), argumentPinProblems(model, "command"), argumentPinProblems(model, "entrypoint")) {
		t.Error(problem)
	}
}

// Each service of compose.yaml mounts only what it may: grafana binds only
// paths in prototypes/grafana/, and mounts exactly the mounts grafanaMounts
// lists, and every other service mounts only volumes and read-only binds in
// its own profile's folder, each mount, grafana's included, with only the
// keys mountKeys lists; prometheus binds only its config, prometheus.yml,
// read-only at the path its --config.file names; clickhouse binds
// require-admin.sh, client/tls.xml, and config.d's dead-letter-queue.xml,
// kafka-statistics.xml, listen.xml and tls.xml, grafana
// sync-viewer.sh, kafka start-kafka.sh, server.properties and names.sh, and
// kafka-setup kafka-setup.sh and names.sh, each read-only, at the path it
// runs or reads it at, and nothing else there, and clickhouse mounts nothing
// else in or over its server's or its client's config folder; collector binds
// only its config,
// collector/config.yaml, read-only at the path its image reads it from; no
// mount holds a variable in its source, where the file writes it, or in its
// target; and each secret's and config's file, as the file writes it, names a
// variable only as one whole ${NAME:-default}.
func TestServicesBindOnlyTheirOwnFolders(t *testing.T) {
	dir, err := filepath.Abs(".")
	if err != nil {
		t.Fatalf("find the prototypes folder: %v", err)
	}
	model := prototypesModel(t)
	written := composeModelOf(t, repositoryRoot(t), filepath.Join(dir, composeFile), "--no-path-resolution")
	problems := slices.Concat(mountProblems(model, written, dir), grafanaMountProblems(model, dir), prometheusBindProblems(model, dir, serviceCommands[prometheusService]),
		collectorBindProblems(model, dir), clickhouseConfigMountProblems(model), writtenFileProblems(written))
	for _, file := range boundFiles {
		problems = append(problems, boundFileProblems(model, dir, file)...)
	}
	for _, problem := range problems {
		t.Error(problem)
	}
}

// mountModel is Compose's model, of a Compose file in /p/prototypes, of a
// service with both prototypes' profiles binding read-only the postgres
// prototype's folder, then of a grafana binding its own folder, writable,
// and a folder in it with a propagation key, beside a named volume, then
// binding a path named by a variable, Docker's socket and named pipe, the
// postgres prototype's folder, .env, and the prototypes folder itself. Then a
// postgres binds read-only its own folder and a path in it, beside a named
// and an anonymous volume; binds writable, in the short syntax's shape and
// with read_only false, paths in its own folder; binds read-only .env,
// compose.yaml, the clickhouse prototype's folder, grafana's, the prototypes
// folder itself, a path that climbs out of it with .., a sibling folder whose
// name starts like it, the host's /proc, its root and Docker's socket, and a
// path named by a variable; and mounts Docker's named pipe, a tmpfs and an
// image. grafana and postgres each mount, last, Docker's socket written in
// the short syntax as one whole variable, in the shape Compose v5.7.0's model
// holds it: an anonymous volume at the variable. A service whose profile is
// grafana binds its folder and its provisioning; one whose profiles look like
// grafana's, with a dot or a space after it among them, name .env, the
// prototypes folder or compose.yaml, or name postgres in another case binds
// each one's folder; and one sets mount keys mountKeys doesn't list, on a
// bind and a volume in its own folder. Its paths are absolute, which
// Compose's model holds as written, so it's the model with its paths as
// written too.
const mountModel = `{"services": {
"both": {"profiles": ["clickhouse", "postgres"], "volumes": [{"type": "bind", "source": "/p/prototypes/postgres/initdb", "target": "/i", "read_only": true}]},
"grafana": {"profiles": ["postgres"], "volumes": [{"type": "bind", "source": "/p/prototypes/grafana", "target": "/g"},
	{"type": "bind", "source": "/p/prototypes/grafana/provisioning", "target": "/p", "read_only": true, "bind": {"propagation": "rshared"}},
	{"type": "volume", "source": "grafana-data", "target": "/var/lib/grafana"}, {"type": "bind", "source": "/p/prototypes/${R:-/}", "target": "/r"},
	{"type": "bind", "source": "/var/run/docker.sock", "target": "/s"}, {"type": "npipe", "source": "\\\\.\\pipe\\docker_engine", "target": "\\\\.\\pipe\\docker_engine"},
	{"type": "bind", "source": "/p/prototypes/postgres/initdb", "target": "/i", "read_only": true},
	{"type": "bind", "source": "/p/prototypes/.env", "target": "/e", "read_only": true}, {"type": "bind", "source": "/p/prototypes", "target": "/w", "read_only": true},
	{"target": "${M:-/var/run/docker.sock:/var/run/docker.sock}", "type": "volume", "volume": {}}]},
"keyed": {"profiles": ["postgres"], "volumes": [
	{"type": "bind", "source": "/p/prototypes/postgres/k", "target": "/k", "read_only": true, "bind": {"create_host_path": true, "propagation": "rshared", "selinux": "z"}},
	{"type": "volume", "source": "data", "target": "/d", "volume": {"nocopy": true, "subpath": "x"}},
	{"type": "bind", "source": "/p/prototypes/postgres/c", "target": "/c", "read_only": true, "consistency": "cached"}]},
"lookalike": {"profiles": ["Grafana", "grafana.", "grafana ", ".env", ".", "Postgres", "compose.yaml"], "volumes": [
	{"type": "bind", "source": "/p/prototypes/Grafana/provisioning", "target": "/a", "read_only": true},
	{"type": "bind", "source": "/p/prototypes/grafana./provisioning", "target": "/b", "read_only": true},
	{"type": "bind", "source": "/p/prototypes/grafana ", "target": "/s", "read_only": true},
	{"type": "bind", "source": "/p/prototypes/grafana /provisioning", "target": "/sp", "read_only": true},
	{"type": "bind", "source": "/p/prototypes/.env", "target": "/c", "read_only": true}, {"type": "bind", "source": "/p/prototypes", "target": "/d", "read_only": true},
	{"type": "bind", "source": "/p/prototypes/postgres/initdb", "target": "/e", "read_only": true},
	{"type": "bind", "source": "/p/prototypes/compose.yaml", "target": "/f", "read_only": true}]},
"postgres": {"profiles": ["postgres"], "volumes": [{"type": "bind", "source": "/p/prototypes/postgres", "target": "/p", "read_only": true},
	{"type": "bind", "source": "/p/prototypes/postgres/initdb", "target": "/i", "read_only": true, "bind": {"create_host_path": true}},
	{"type": "volume", "source": "data", "target": "/d", "volume": {}}, {"type": "volume", "target": "/anon"},
	{"type": "bind", "source": "/p/prototypes/postgres/w", "target": "/w", "bind": {"create_host_path": true}},
	{"type": "bind", "source": "/p/prototypes/postgres/f", "target": "/f", "read_only": false},
	{"type": "bind", "source": "/p/prototypes/.env", "target": "/e", "read_only": true},
	{"type": "bind", "source": "/p/prototypes/compose.yaml", "target": "/c", "read_only": true},
	{"type": "bind", "source": "/p/prototypes/clickhouse/initdb", "target": "/ci", "read_only": true},
	{"type": "bind", "source": "/p/prototypes/grafana", "target": "/g", "read_only": true},
	{"type": "bind", "source": "/p/prototypes", "target": "/whole", "read_only": true},
	{"type": "bind", "source": "/p/prototypes/postgres/../..", "target": "/up", "read_only": true},
	{"type": "bind", "source": "/p/prototypes2", "target": "/sibling", "read_only": true},
	{"type": "bind", "source": "/proc", "target": "/host/proc", "read_only": true}, {"type": "bind", "source": "/", "target": "/root", "read_only": true},
	{"type": "bind", "source": "/var/run/docker.sock", "target": "/s", "read_only": true},
	{"type": "bind", "source": "/p/prototypes/${X:-..}", "target": "/x", "read_only": true},
	{"type": "npipe", "source": "\\\\.\\pipe\\docker_engine", "target": "\\\\.\\pipe\\docker_engine"},
	{"type": "tmpfs", "target": "/t"}, {"type": "image", "source": "web:2", "target": "/img"},
	{"target": "${M:-/var/run/docker.sock:/var/run/docker.sock}", "type": "volume", "volume": {}}]},
"reader": {"profiles": ["grafana"], "volumes": [{"type": "bind", "source": "/p/prototypes/grafana", "target": "/g", "read_only": true},
	{"type": "bind", "source": "/p/prototypes/grafana/provisioning", "target": "/p", "read_only": true}]}}}`

// The mount rule finds grafana's binds outside its own folder: a path named
// by a variable, Docker's socket and named pipe, another prototype's folder,
// .env and the prototypes folder; and its mount written as one whole
// variable. It finds each mount key mountKeys doesn't list, on grafana as on
// any other service. It finds another service's binds that aren't
// in its own folder, read-only, named for one of its profiles exactly, with
// a profile's name, with no dot, and not grafana's, in any case or with a
// dot or a space after it: .env, compose.yaml, another prototype's folder,
// grafana's, the prototypes folder itself, a path that climbs out of it with
// .., a sibling folder, the host's /proc, its root and Docker's socket; its
// binds named by a variable, and its mount written as one; and its mounts
// but volumes and binds: a named pipe, a tmpfs and an image. grafana's binds
// of its own folder, writable or not, and another service's read-only binds
// of its own folder, one of its profiles' among others, and its volumes,
// named or anonymous, pass.
func TestMountRuleFindsEachProblem(t *testing.T) {
	model := decodeModel(t, []byte(mountModel))
	requireProblems(t, mountProblems(model, model, "/p/prototypes"),
		`service grafana mounts "/p/prototypes/${R:-/}" at /r, with a variable in its source or target,`,
		"service grafana binds /var/run/docker.sock, outside ",
		`service grafana binds \\.\pipe\docker_engine, outside `,
		"service grafana binds /p/prototypes/postgres/initdb, outside ",
		"service grafana binds /p/prototypes/.env, outside ",
		"service grafana binds /p/prototypes, outside ",
		`service grafana mounts "" at ${M:-/var/run/docker.sock:/var/run/docker.sock}, with a variable`,
		"service grafana sets volumes[1].bind.propagation, which provisioning_test.go's mountKeys doesn't list,",
		"service keyed sets volumes[0].bind.propagation, which provisioning_test.go's mountKeys doesn't list,",
		"service keyed sets volumes[0].bind.selinux, which",
		"service keyed sets volumes[1].volume.nocopy, which",
		"service keyed sets volumes[1].volume.subpath, which",
		"service keyed sets volumes[2].consistency, which",
		"service lookalike binds /p/prototypes/Grafana/provisioning, in no folder of /p/prototypes named for one of its profiles",
		"service lookalike binds /p/prototypes/grafana./provisioning, in no folder of",
		"service lookalike binds /p/prototypes/grafana , in no folder of",
		"service lookalike binds /p/prototypes/grafana /provisioning, in no folder of",
		"service lookalike binds /p/prototypes/.env, in no folder of",
		"service lookalike binds /p/prototypes, in no folder of",
		"service lookalike binds /p/prototypes/postgres/initdb, in no folder of",
		"service lookalike binds /p/prototypes/compose.yaml, in no folder of",
		"service postgres binds /p/prototypes/postgres/w writable,",
		"service postgres binds /p/prototypes/postgres/f writable,",
		"service postgres binds /p/prototypes/.env, in no folder of",
		"service postgres binds /p/prototypes/compose.yaml, in no folder of",
		"service postgres binds /p/prototypes/clickhouse/initdb, in no folder of",
		"service postgres binds /p/prototypes/grafana, in no folder of",
		"service postgres binds /p/prototypes, in no folder of",
		"service postgres binds /p/prototypes/postgres/../.., in no folder of",
		"service postgres binds /p/prototypes2, in no folder of",
		"service postgres binds /proc, in no folder of",
		"service postgres binds /, in no folder of",
		"service postgres binds /var/run/docker.sock, in no folder of",
		`service postgres mounts "/p/prototypes/${X:-..}" at /x, with a variable`,
		`service postgres has a mount of type npipe at \\.\pipe\docker_engine,`,
		"service postgres has a mount of type tmpfs at /t,",
		"service postgres has a mount of type image at /img,",
		`service postgres mounts "" at ${M:-/var/run/docker.sock:/var/run/docker.sock}, with a variable`,
		"service reader binds /p/prototypes/grafana, in no folder of",
		"service reader binds /p/prototypes/grafana/provisioning, in no folder of",
	)
}

// The Grafana mount rule passes grafana's mounts as Compose's model, of a
// Compose file in /p/prototypes, holds those compose.yaml writes, in either
// order: its database's volume, its provisioning and its dashboards bound
// read-only in the short syntax, with what Compose adds to each, its sync
// script and its own folder of the secrets volume. It finds, naming each
// mount: a file of grafana's folder bound over ops.yaml's place, a third
// folder of it bound under /etc/grafana, its database's volume and a tmpfs
// mounted over its datasources' folder, and its provisioning bound a second
// time; its provisioning bound at another path, or writable, each of which
// also leaves the bind grafanaMounts lists unmounted, which it finds too; and
// its dashboards left unbound.
func TestGrafanaMountRuleFindsEachMount(t *testing.T) {
	const (
		dataVolume       = `{"type": "volume", "source": "grafana-data", "target": "/var/lib/grafana", "volume": {}}`
		provisioningBind = `{"type": "bind", "source": "/p/prototypes/grafana/provisioning", "target": "/etc/grafana/provisioning", "read_only": true, "bind": {"create_host_path": true}}`
		dashboardsBind   = `{"type": "bind", "source": "/p/prototypes/grafana/dashboards", "target": "/etc/grafana/dashboards", "read_only": true, "bind": {"create_host_path": true}}`
	)
	own := []string{dataVolume, provisioningBind, dashboardsBind, syncViewerBind, ownSecrets(sharedService)}
	mounts := strings.Join(own, ", ")
	reversed := slices.Clone(own)
	slices.Reverse(reversed)
	// mounted returns the problem with a mount grafanaMounts doesn't list,
	// given its fields as %+v writes them, but its volume's folder, empty.
	mounted := func(fields string) string {
		return "service grafana mounts {" + fields + " Volume:{Subpath:}}, which provisioning_test.go's grafanaMounts doesn't list,"
	}
	unmounted := func(folder, target string) string {
		return fmt.Sprintf("service grafana doesn't mount {Type:bind Source:%s Target:%s ReadOnly:true Volume:{Subpath:}}, which provisioning_test.go's grafanaMounts lists,",
			filepath.Join("/p/prototypes", grafanaFolder, folder), target)
	}
	for _, r := range []struct {
		desc, mounts string
		want         []string
	}{
		{"its own", mounts, nil},
		{"its own, reversed", strings.Join(reversed, ", "), nil},
		{"a file over ops.yaml", mounts + `, {"type": "bind", "source": "/p/prototypes/grafana/ops-local.yaml", "target": "/etc/grafana/provisioning/datasources/ops.yaml", "read_only": true}`,
			[]string{mounted("Type:bind Source:/p/prototypes/grafana/ops-local.yaml Target:/etc/grafana/provisioning/datasources/ops.yaml ReadOnly:true")}},
		{"a third folder", mounts + `, {"type": "bind", "source": "/p/prototypes/grafana/extra", "target": "/etc/grafana/extra", "read_only": true, "bind": {"create_host_path": true}}`,
			[]string{mounted("Type:bind Source:/p/prototypes/grafana/extra Target:/etc/grafana/extra ReadOnly:true")}},
		{"its database's volume over its datasources", mounts + `, {"type": "volume", "source": "grafana-data", "target": "/etc/grafana/provisioning/datasources", "volume": {}}`,
			[]string{mounted("Type:volume Source:grafana-data Target:/etc/grafana/provisioning/datasources ReadOnly:false")}},
		{"a tmpfs over its datasources", mounts + `, {"type": "tmpfs", "target": "/etc/grafana/provisioning/datasources"}`,
			[]string{mounted("Type:tmpfs Source: Target:/etc/grafana/provisioning/datasources ReadOnly:false")}},
		{"its provisioning twice", mounts + ", " + provisioningBind,
			[]string{mounted("Type:bind Source:/p/prototypes/grafana/provisioning Target:/etc/grafana/provisioning ReadOnly:true")}},
		{"its provisioning elsewhere", strings.Replace(mounts, `"target": "/etc/grafana/provisioning"`, `"target": "/etc/grafana/elsewhere"`, 1),
			[]string{mounted("Type:bind Source:/p/prototypes/grafana/provisioning Target:/etc/grafana/elsewhere ReadOnly:true"), unmounted("provisioning", "/etc/grafana/provisioning")}},
		{"its provisioning writable", strings.Replace(mounts, `"read_only": true, "bind"`, `"bind"`, 1),
			[]string{mounted("Type:bind Source:/p/prototypes/grafana/provisioning Target:/etc/grafana/provisioning ReadOnly:false"), unmounted("provisioning", "/etc/grafana/provisioning")}},
		{"no dashboards", strings.Replace(mounts, dashboardsBind+", ", "", 1), []string{unmounted("dashboards", "/etc/grafana/dashboards")}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			model := decodeModel(t, []byte(`{"services": {"grafana": {"volumes": [`+r.mounts+`]}}}`))
			requireProblems(t, grafanaMountProblems(model, "/p/prototypes"), r.want...)
		})
	}
}

// serviceKeysModel is Compose's model of a service setting each key
// otherServiceKeys lists, of a secrets service setting each key
// secretsServiceKeys lists and four it doesn't, which otherServiceKeys lists
// or which run something else, of a certs service setting each key
// certsServiceKeys lists and one it doesn't, and of services setting keys
// otherServiceKeys doesn't: one builds
// its image, with a secret and a context; one syncs the host's files into its
// container as they change; one runs as root on the host, through
// privileged, cap_add, devices or device_cgroup_rules; one shares grafana's
// volumes, in each of volumes_from's forms, a container's and a variable's
// among them; one joins grafana's processes, IPC and network namespaces, with
// the depends_on Compose adds for them; one joins a container's; one the
// host's processes; one grafana's processes through a variable; two mount a
// secret or a config; and two join a network otherwise than Compose's
// default one with nothing under it: one with an alias on it, one joining
// another network.
const serviceKeysModel = `{"services": {
"allowed": {` + ruleFields + `, "dns_opt": ["ndots:1"], "dns_search": ".", "environment": {"A": "x"}, "healthcheck": {"test": ["CMD", "true"]}, "networks": {"default": null},
	"ports": [{"host_ip": "127.0.0.1", "target": 1}], "ulimits": {"nofile": {"hard": 1, "soft": 1}}, "volumes": [{"type": "volume", "source": "data", "target": "/d"}],
	"depends_on": {"secrets": {"condition": "service_completed_successfully", "required": true}}},
"secrets": {` + ruleFields + `, "entrypoint": ["/bin/sh", "/make-secrets.sh"], "user": "0", "network_mode": "none", "volumes": [],
	"environment": {"A": "x"}, "ports": [{"host_ip": "127.0.0.1", "target": 1}], "command": ["x"], "depends_on": {}},
"certs": {` + ruleFields + `, "entrypoint": ["/bin/sh", "/make-certs.sh"], "user": "0", "network_mode": "none", "volumes": [], "depends_on": {}, "environment": {"A": "x"}},
"builder": {"build": {"context": "/p/prototypes", "secrets": ["token"]}},
"watcher": {"develop": {"watch": [{"action": "sync", "path": "/p/prototypes", "target": "/w"}]}},
"rooted": {"cap_add": ["SYS_ADMIN"], "device_cgroup_rules": ["b 8:* rmw"], "devices": [{"source": "/dev/sda", "target": "/dev/sda", "permissions": "rwm"}], "privileged": true},
"borrower": {"volumes_from": ["grafana", "grafana:ro", "grafana:rw", "container:c", "${X:-grafana}"]},
"joined": {"depends_on": {"grafana": {"condition": "service_started", "required": true}}, "ipc": "service:grafana", "network_mode": "service:grafana", "pid": "service:grafana"},
"sharer": {"ipc": "container:c", "network_mode": "container:c", "pid": "container:c"},
"procs": {"pid": "host"},
"varied": {"pid": "${X:-service:grafana}"},
"secreted": {"secrets": [{"source": "copy", "target": "/run/secrets/copy"}]},
"configured": {"configs": [{"source": "url", "target": "/etc/c"}]},
"aliased": {"networks": {"default": {"aliases": ["prometheus.example"]}}},
"networked": {"networks": {"default": null, "outside": null}}
}}`

// The service key rule finds each key otherServiceKeys doesn't list, naming
// the service and the key: building an image, syncing the host's files in,
// running as root on the host, sharing grafana's volumes, processes, IPC or
// network namespace, or a container's, a variable's or the host's, and
// mounting a secret or a config. It finds each key in a service's networks
// that serviceNetworkKeys doesn't list: an alias, and another network. It
// finds each key secretsServiceKeys doesn't list on the secrets service, and
// certsServiceKeys on the certs service. A service setting each key
// otherServiceKeys lists, those two setting each key their own lists do, and
// the default network with nothing under it, pass.
func TestServiceKeyRuleFindsEachKey(t *testing.T) {
	model := decodeModel(t, []byte(serviceKeysModel))
	want := map[string][]string{
		"allowed": nil,
		"secrets": {
			"service secrets sets command, which provisioning_test.go's secretsServiceKeys doesn't list,",
			"service secrets sets depends_on,", "service secrets sets environment,", "service secrets sets ports,",
		},
		"certs":      {"service certs sets environment, which provisioning_test.go's certsServiceKeys doesn't list,"},
		"builder":    {"service builder sets build, which provisioning_test.go's otherServiceKeys doesn't list,"},
		"watcher":    {"service watcher sets develop,"},
		"rooted":     {"service rooted sets cap_add,", "service rooted sets device_cgroup_rules,", "service rooted sets devices,", "service rooted sets privileged,"},
		"borrower":   {"service borrower sets volumes_from,"},
		"joined":     {"service joined sets ipc,", "service joined sets network_mode,", "service joined sets pid,"},
		"sharer":     {"service sharer sets ipc,", "service sharer sets network_mode,", "service sharer sets pid,"},
		"procs":      {"service procs sets pid,"},
		"varied":     {"service varied sets pid,"},
		"secreted":   {"service secreted sets secrets,"},
		"configured": {"service configured sets configs,"},
		"aliased":    {"service aliased sets networks.default.aliases, which provisioning_test.go's serviceNetworkKeys doesn't list,"},
		"networked":  {"service networked sets networks.outside,"},
	}
	if got, wantNames := slices.Sorted(maps.Keys(model.Services)), slices.Sorted(maps.Keys(want)); !slices.Equal(got, wantNames) {
		t.Fatalf("decoded services %q, want %q", got, wantNames)
	}
	for name, fragments := range want {
		requireProblems(t, serviceKeyProblems(name, model.Services[name].raw), fragments...)
	}
}

// The service key rule allows grafana each key grafanaServiceKeys lists, its
// network Compose's default one with nothing under it, and finds, naming the
// service and the key, never the value: a command, each of whose cfg:
// arguments overrides a setting the tests check, making anonymous visitors
// admins, or turning off the domain check or the CSRF check; an env_file; a
// config; a user; an extra host and a DNS server, either of which could
// answer the Grafana Cloud URL's host name; and an alias on its network. The
// keys it allows are written out here rather than read from
// grafanaServiceKeys, so a change to that list fails this test too.
func TestGrafanaKeyRuleFindsEachKey(t *testing.T) {
	const notListed = "service grafana sets %s, which provisioning_test.go's grafanaServiceKeys doesn't list,"
	const cloudHost = "prometheus-prod.example.invalid"
	own := map[string]any{
		"depends_on":  map[string]any{"secrets": map[string]any{"condition": "service_completed_successfully", "required": true}},
		"dns_opt":     []string{"ndots:1"},
		"dns_search":  ".",
		"entrypoint":  []string{"/bin/sh", "/sync-viewer.sh", "/run.sh"},
		"environment": map[string]any{"GF_SERVER_DOMAIN": "localhost"},
		"healthcheck": map[string]any{"test": []string{"CMD-SHELL", "true"}},
		"image":       testImage,
		"logging":     map[string]any{"driver": "json-file"},
		"networks":    map[string]any{"default": nil},
		"ports":       []map[string]any{{"host_ip": "127.0.0.1", "target": 3000}},
		"profiles":    []string{"postgres"},
		"pull_policy": "never",
		"volumes":     []map[string]any{{"type": "volume", "source": "grafana-data", "target": "/var/lib/grafana"}},
	}
	if got, want := slices.Sorted(maps.Keys(own)), grafanaServiceKeys; !slices.Equal(got, want) {
		t.Fatalf("grafana's keys here %q, want grafanaServiceKeys' %q, so this test passes each key the rule allows", got, want)
	}
	with := func(key string, value any) map[string]any {
		keys := maps.Clone(own)
		keys[key] = value
		return keys
	}
	for _, r := range []struct {
		desc string
		keys map[string]any
		want []string
	}{
		{"its own keys", own, nil},
		{"a command making anonymous visitors admins", with("command", []string{"cfg:auth.anonymous.org_role=Admin"}), []string{fmt.Sprintf(notListed, "command")}},
		{"a command turning off the domain check", with("command", []string{"cfg:server.enforce_domain=false"}), []string{fmt.Sprintf(notListed, "command")}},
		{"a command turning off the CSRF check", with("command", []string{"cfg:security.csrf_always_check=false"}), []string{fmt.Sprintf(notListed, "command")}},
		{"an env_file", with("env_file", []map[string]any{{"path": "/p/prototypes/grafana/gf.env", "required": true}}), []string{fmt.Sprintf(notListed, "env_file")}},
		{"a config", with("configs", []map[string]any{{"source": "ini", "target": "/etc/grafana/grafana.ini"}}), []string{fmt.Sprintf(notListed, "configs")}},
		{"a user", with("user", "root"), []string{fmt.Sprintf(notListed, "user")}},
		{"an extra host", with("extra_hosts", []string{cloudHost + "=203.0.113.7"}), []string{fmt.Sprintf(notListed, "extra_hosts")}},
		{"a DNS server", with("dns", []string{"203.0.113.53"}), []string{fmt.Sprintf(notListed, "dns")}},
		{"an alias on its network", with("networks", map[string]any{"default": map[string]any{"aliases": []string{cloudHost}}}),
			[]string{"service grafana sets networks.default.aliases, which provisioning_test.go's serviceNetworkKeys doesn't list,"}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			problems := serviceProblemsWith(t, sharedService, r.keys)
			requireProblems(t, problems, r.want...)
			requireUnquoted(t, problems, "cfg:", "gf.env", "grafana.ini", "root", "203.0.113", cloudHost)
		})
	}
}

// The Grafana environment rule passes each name grafanaEnvironment lists,
// and finds, naming each, never its value: GF_PATHS_PROVISIONING and
// GF_PATHS_CONFIG, which move where Grafana reads its provisioning and its
// settings; and HTTPS_PROXY, its lower-case form, HTTP_PROXY, ALL_PROXY, and
// NO_PROXY with no value, which Compose takes from its shell.
func TestGrafanaEnvironmentRuleFindsEachName(t *testing.T) {
	value, elsewhere, proxy := "x", "/var/lib/grafana/elsewhere", "http://proxy.example.invalid:3128"
	env := composeEnvironment{}
	for _, name := range grafanaEnvironment {
		env[name] = &value
	}
	requireProblems(t, grafanaEnvironmentProblems(env, grafanaEnvironment))
	env["GF_PATHS_PROVISIONING"], env["GF_PATHS_CONFIG"] = &elsewhere, &elsewhere
	env["HTTPS_PROXY"], env["https_proxy"], env["HTTP_PROXY"], env["ALL_PROXY"], env["NO_PROXY"] = &proxy, &proxy, &proxy, &proxy, nil
	problems := grafanaEnvironmentProblems(env, grafanaEnvironment)
	requireProblems(t, problems,
		"service grafana sets ALL_PROXY in its environment, which provisioning_test.go's grafanaEnvironment doesn't list,",
		"service grafana sets GF_PATHS_CONFIG in its environment,",
		"service grafana sets GF_PATHS_PROVISIONING in its environment,",
		"service grafana sets HTTPS_PROXY in its environment,",
		"service grafana sets HTTP_PROXY in its environment,",
		"service grafana sets NO_PROXY in its environment,",
		"service grafana sets https_proxy in its environment,",
	)
	requireUnquoted(t, problems, elsewhere, proxy)
}

// prometheusArgs are the arguments of the one command the service key rule
// allows prometheus, written out here rather than read from serviceCommands,
// so a change to that list fails this test too.
var prometheusArgs = []string{"--config.file=/etc/prometheus/prometheus.yml", "--storage.tsdb.path=/prometheus", "--storage.tsdb.retention.time=30d", "--web.enable-otlp-receiver", `--web.cors.origin=http://127\.0\.0\.1:9090`, "--storage.tsdb.retention.size=1GB"}

// serviceModel returns Compose's model of the service name setting keys, such
// as command, a list of arguments or one string, and nothing else.
func serviceModel(t *testing.T, name string, keys map[string]any) composeModel {
	t.Helper()
	data, err := json.Marshal(map[string]any{"services": map[string]any{name: keys}})
	if err != nil {
		t.Fatalf("encode a model of service %s's keys: %v", name, err)
	}
	return decodeModel(t, data)
}

// serviceProblemsWith returns serviceKeyProblems' problems with serviceModel's
// model of the service name setting keys.
func serviceProblemsWith(t *testing.T, name string, keys map[string]any) []string {
	t.Helper()
	return serviceKeyProblems(name, serviceModel(t, name, keys).Services[name].raw)
}

// The service key rule allows command to prometheus alone, and only with its
// one list of arguments, which passes. prometheus with an admin API, a
// lifecycle endpoint or a remote-write receiver added, with an argument
// changed, dropped or moved, or with its command as one string, and any other
// service setting prometheus's command, each fail, naming the service and the
// key, never the value: no problem holds the changed argument. So does
// prometheus setting another key beside its own command, an entrypoint, which
// the rule names as that key, not as command, and whose value no problem
// holds either.
func TestServiceKeyRuleAllowsOnlyTheCheckedCommand(t *testing.T) {
	const otherArgs = "service prometheus sets command to other arguments than the ones provisioning_test.go's serviceCommands allows it,"
	const changed = "--storage.tsdb.retention.time=1y"
	moved := slices.Clone(prometheusArgs)
	moved[0], moved[3] = moved[3], moved[0]
	for _, r := range []struct {
		desc, service string
		command       any
		want          []string
	}{
		{"prometheus's own", "prometheus", prometheusArgs, nil},
		{"an admin API", "prometheus", append(slices.Clone(prometheusArgs), "--web.enable-admin-api"), []string{otherArgs}},
		{"a lifecycle endpoint", "prometheus", append(slices.Clone(prometheusArgs), "--web.enable-lifecycle"), []string{otherArgs}},
		{"a remote-write receiver", "prometheus", append(slices.Clone(prometheusArgs), "--web.enable-remote-write-receiver"), []string{otherArgs}},
		{"a changed argument", "prometheus", slices.Concat(prometheusArgs[:2], []string{changed}, prometheusArgs[3:]), []string{otherArgs}},
		{"a dropped argument", "prometheus", prometheusArgs[:5], []string{otherArgs}},
		{"moved arguments", "prometheus", moved, []string{otherArgs}},
		{"one string", "prometheus", strings.Join(prometheusArgs, " "), []string{otherArgs}},
		{"another service", "postgres", prometheusArgs, []string{"service postgres sets command, which provisioning_test.go's otherServiceKeys doesn't list,"}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			problems := serviceProblemsWith(t, r.service, map[string]any{"command": r.command})
			requireProblems(t, problems, r.want...)
			requireUnquoted(t, problems, changed)
		})
	}
	t.Run("an entrypoint beside its own command", func(t *testing.T) {
		keys := map[string]any{"command": prometheusArgs, "entrypoint": []string{"/bin/sh", "-c"}}
		problems := serviceProblemsWith(t, "prometheus", keys)
		requireProblems(t, problems, "service prometheus sets entrypoint, which provisioning_test.go's otherServiceKeys doesn't list")
		requireUnquoted(t, problems, "/bin/sh")
	})
}

// argumentPinProblems returns a problem for each service that key's
// argumentPin allows a list of arguments that model, Compose's model, doesn't
// give exactly that list, as isCommand finds it. unlistedKeyProblem refuses
// any other list, but not none: a service with no command runs its image's
// own arguments, which nobody checked, as prometheus would, with Prometheus's
// default CORS origin, .*, any origin, and no OTLP receiver, and
// prometheusBindProblems, given serviceCommands' list, would check a command
// that doesn't run; one with no entrypoint runs its image's own, as
// clickhouse would, without require-admin.sh's check. The problem never
// quotes the service's list.
func argumentPinProblems(model composeModel, key string) []string {
	pin := argumentPins[key]
	var problems []string
	for _, name := range slices.Sorted(maps.Keys(pin.allowed)) {
		service, _ := model.Services[name].raw.(map[string]any)
		if !isCommand(service[key], pin.allowed[name]) {
			problems = append(problems, fmt.Sprintf("service %s doesn't set %s to exactly the arguments provisioning_test.go's %s allows it, want exactly %q: with none, %s", name, key, pin.list, pin.allowed[name], pin.without))
		}
	}
	return problems
}

// The service command rule passes prometheus with its one command, and finds
// it with none, which would run its image's own arguments, and with another,
// each naming the service and the key, never the command.
func TestServiceCommandRuleFindsAMissingCommand(t *testing.T) {
	const notExactly = "service prometheus doesn't set command to exactly the arguments provisioning_test.go's serviceCommands allows it,"
	const changed = "--storage.tsdb.retention.time=1y"
	requireProblems(t, argumentPinProblems(serviceModel(t, prometheusService, map[string]any{"command": prometheusArgs}), "command"))
	requireProblems(t, argumentPinProblems(serviceModel(t, prometheusService, map[string]any{"profiles": []string{prometheusService}}), "command"), notExactly)
	another := slices.Concat(prometheusArgs[:2], []string{changed}, prometheusArgs[3:])
	problems := argumentPinProblems(serviceModel(t, prometheusService, map[string]any{"command": another}), "command")
	requireProblems(t, problems, notExactly)
	requireUnquoted(t, problems, changed)
}

// clickhouseEntrypoint is the one entrypoint the service key rule allows
// clickhouse, and writtenEntrypoints each service's it allows one, written
// out here rather than read from serviceEntrypoints, so a change to that list
// fails these tests too.
var (
	clickhouseEntrypoint = []string{"/bin/sh", "/require-admin.sh", "/entrypoint.sh"}
	writtenEntrypoints   = map[string][]string{
		clickhouseService: clickhouseEntrypoint,
		kafkaService:      {"/bin/bash", "/start-kafka.sh"},
		kafkaSetupService: {"/bin/bash", "/kafka-setup.sh"},
	}
)

// entrypointsModel returns Compose's model of each service writtenEntrypoints
// names, with its own entrypoint, but service's, which is set to entrypoint,
// or left unset when that's nil.
func entrypointsModel(t *testing.T, service string, entrypoint any) composeModel {
	t.Helper()
	services := map[string]any{}
	for name, own := range writtenEntrypoints {
		services[name] = map[string]any{"entrypoint": own}
	}
	services[service] = map[string]any{}
	if entrypoint != nil {
		services[service] = map[string]any{"entrypoint": entrypoint}
	}
	data, err := json.Marshal(map[string]any{"services": services})
	if err != nil {
		t.Fatalf("encode a model of the services' entrypoints: %v", err)
	}
	return decodeModel(t, data)
}

// The service key rule allows entrypoint to clickhouse, kafka and kafka-setup
// alone, and each only as its one list of arguments, which passes.
// clickhouse running the image's own entrypoint without the check, directly
// or through a shell, or the check alone, with the arguments moved, or as one
// string; kafka running its image's own command; kafka-setup running
// clickhouse's or kafka's; and another service setting clickhouse's, each
// fail, naming the service and the key, never the value. So does clickhouse
// setting a command beside its entrypoint, which serviceCommands doesn't
// allow it. The entrypoint rule passes each with its one entrypoint, and
// finds clickhouse with none, which would run the image's own.
func TestServiceKeyRuleAllowsOnlyTheCheckedEntrypoint(t *testing.T) {
	otherArgs := func(service string) []string {
		return []string{"service " + service + " sets entrypoint to other arguments than the ones provisioning_test.go's serviceEntrypoints allows it,"}
	}
	notExactly := func(service string) []string {
		return []string{"service " + service + " doesn't set entrypoint to exactly the arguments provisioning_test.go's serviceEntrypoints allows it,"}
	}
	const shellRun = "exec /entrypoint.sh"
	for _, r := range []struct {
		desc, service    string
		entrypoint       any
		keyRule, pinRule []string
	}{
		{"clickhouse's own", clickhouseService, clickhouseEntrypoint, nil, nil},
		{"the image's own, unchecked", clickhouseService, []string{"/entrypoint.sh"}, otherArgs(clickhouseService), notExactly(clickhouseService)},
		{"the image's own, through a shell", clickhouseService, []string{"/bin/sh", "-c", shellRun}, otherArgs(clickhouseService), notExactly(clickhouseService)},
		{"the check alone", clickhouseService, clickhouseEntrypoint[:2], otherArgs(clickhouseService), notExactly(clickhouseService)},
		{"moved arguments", clickhouseService, []string{"/bin/sh", "/entrypoint.sh", "/require-admin.sh"}, otherArgs(clickhouseService), notExactly(clickhouseService)},
		{"one string", clickhouseService, strings.Join(clickhouseEntrypoint, " "), otherArgs(clickhouseService), notExactly(clickhouseService)},
		{"none", clickhouseService, nil, nil, notExactly(clickhouseService)},
		{"another service", "postgres", clickhouseEntrypoint, []string{"service postgres sets entrypoint, which provisioning_test.go's otherServiceKeys doesn't list,"}, nil},
		{"kafka's own", kafkaService, writtenEntrypoints[kafkaService], nil, nil},
		{"kafka's image's own command", kafkaService, []string{"/etc/kafka/docker/run"}, otherArgs(kafkaService), notExactly(kafkaService)},
		{"kafka-setup's own", kafkaSetupService, writtenEntrypoints[kafkaSetupService], nil, nil},
		{"kafka-setup running clickhouse's", kafkaSetupService, clickhouseEntrypoint, otherArgs(kafkaSetupService), notExactly(kafkaSetupService)},
		{"kafka-setup running kafka's", kafkaSetupService, writtenEntrypoints[kafkaService], otherArgs(kafkaSetupService), notExactly(kafkaSetupService)},
	} {
		t.Run(r.desc, func(t *testing.T) {
			model := entrypointsModel(t, r.service, r.entrypoint)
			keyProblems, pinProblems := serviceKeyProblems(r.service, model.Services[r.service].raw), argumentPinProblems(model, "entrypoint")
			requireProblems(t, keyProblems, r.keyRule...)
			requireProblems(t, pinProblems, r.pinRule...)
			requireUnquoted(t, slices.Concat(keyProblems, pinProblems), shellRun)
		})
	}
	t.Run("a command beside its own entrypoint", func(t *testing.T) {
		problems := serviceProblemsWith(t, clickhouseService, map[string]any{"entrypoint": clickhouseEntrypoint, "command": []string{"--help"}})
		requireProblems(t, problems, "service clickhouse sets command, which provisioning_test.go's otherServiceKeys doesn't list")
		requireUnquoted(t, problems, "--help")
	})
}

// prometheusFolder is the local Prometheus's own folder. Its config,
// prometheusConfigFile, is there, which compose.yaml binds read-only in place
// of the image's own, at the path serviceCommands' --config.file names, and
// prometheusBindProblems holds prometheus to that one bind. Every file in the
// folder is checked all the same, so the rule doesn't rest on which one is
// bound.
const prometheusFolder = "prometheus"

// prometheusService is the local Prometheus's service, the one
// serviceCommands allows a command.
const prometheusService = "prometheus"

// prometheusConfigFile is the local Prometheus's config, in prometheusFolder.
const prometheusConfigFile = "prometheus.yml"

// prometheusOpsConfigFile is the ingest service's ops config for the local
// Prometheus, in prometheusFolder. It's JSON whose one key, endpoint, the
// ingest package's test holds to the receiver's loopback URL, and which
// Prometheus's config parser refuses as a key it doesn't know: bound in
// prometheusConfigFile's place, it would stop Prometheus, not make it dial
// out.
const prometheusOpsConfigFile = "ops-metrics.json"

// configFlag starts the argument of prometheus's command that names the
// config file Prometheus reads.
const configFlag = "--config.file="

// prometheusConfigTarget returns the path that command, prometheus's
// arguments, names with configFlag, or "" if it names none.
func prometheusConfigTarget(command []string) string {
	for _, arg := range command {
		if path, ok := strings.CutPrefix(arg, configFlag); ok {
			return path
		}
	}
	return ""
}

// prometheusBindProblems returns what's wrong with the binds of prometheus,
// the service serviceCommands allows a command, in model, Compose's model of
// a Compose file in dir, with command, the arguments serviceCommands allows
// it: a problem if command names no --config.file, as prometheusConfigTarget
// finds it, since Prometheus would then read the image's own config, which
// nothing here checks; otherwise a problem for each bind but one of its
// config, prometheusConfigFile in its own folder, read-only, at the path
// --config.file names, then one if it has no such bind. mountProblem lets a
// service bind read-only whatever lies in a folder named for one of its
// profiles, so prometheus, given another profile, could bind a config from
// that profile's folder, with a remote_write say, which
// TestPrometheusFolderScrapesNothing never reads; and with its config bound
// at another path, Prometheus would read the image's own config. Its named
// volume, which isn't a bind, sharedVolumeProblems checks.
func prometheusBindProblems(model composeModel, dir string, command []string) []string {
	target := prometheusConfigTarget(command)
	if target == "" {
		return []string{fmt.Sprintf("service %s's command names no --config.file, want one naming the path its config is bound at, so Prometheus reads the config TestPrometheusFolderScrapesNothing checks, not the image's own", prometheusService)}
	}
	source := filepath.Join(dir, prometheusFolder, prometheusConfigFile)
	return soleBindProblems(model, prometheusService, source, target, "the path its --config.file names, so Prometheus reads only the config TestPrometheusFolderScrapesNothing checks")
}

// soleBindProblems returns a problem for each bind of service, in model, but
// one of source, read-only, at target, then one if it has no such bind:
// service's one bind is its config, which reason says why it must be bound
// there. Its named volumes and its folder of the secrets volume, which aren't
// binds, other rules check.
func soleBindProblems(model composeModel, service, source, target, reason string) []string {
	var problems []string
	found := false
	for _, v := range model.Services[service].Volumes {
		if v.Type != "bind" {
			continue
		}
		if !found && v.ReadOnly && v.Target == target && filepath.Clean(v.Source) == source {
			found = true
			continue
		}
		problems = append(problems, fmt.Sprintf("service %s binds %s at %s, read-only %t, want its one bind %s, read-only, at %s, %s", service, v.Source, v.Target, v.ReadOnly, source, target, reason))
	}
	if !found {
		problems = append(problems, fmt.Sprintf("service %s doesn't bind %s read-only at %s, want that bind, %s", service, source, target, reason))
	}
	return problems
}

// prometheusMounts are prometheus's mounts as Compose's model, of a Compose
// file in /p/prototypes, holds them: its named volume, and
// prometheusConfigBind, its config bound read-only at the path its
// --config.file names.
const (
	prometheusConfigBind = `{"type": "bind", "source": "/p/prototypes/prometheus/prometheus.yml", "target": "/etc/prometheus/prometheus.yml", "read_only": true}`
	prometheusMounts     = `{"type": "volume", "source": "prometheus-data", "target": "/prometheus"}, ` + prometheusConfigBind
)

// The prometheus bind rule passes prometheus's named volume and its config
// bound read-only at the path its --config.file names. It finds, naming each
// bind, a config bound from the postgres folder, which prometheus, with that
// profile too, may bind as far as mountProblem goes; its config bound a
// second time, at a second path; the same bind twice; its config bound at
// another path; and its config bound writable. Each of the first, the fourth
// and the last also leaves its config unbound, which it finds too. With its
// config bound, a command that names no --config.file leaves the config
// unread, which it finds as one problem.
func TestPrometheusBindRuleFindsEachProblem(t *testing.T) {
	const unbound = "service prometheus doesn't bind "
	for _, r := range []struct {
		desc, mounts string
		command      []string
		want         []string
	}{
		{"its config", prometheusMounts, prometheusArgs, nil},
		{"a config from the postgres folder", strings.Replace(prometheusMounts, "/prometheus/prometheus.yml", "/postgres/x.yml", 1), prometheusArgs,
			[]string{"service prometheus binds /p/prototypes/postgres/x.yml at /etc/prometheus/prometheus.yml, read-only true, want its one bind ", unbound}},
		{"a second bind", prometheusMounts + ", " + strings.Replace(prometheusConfigBind, `"target": "/etc/prometheus/prometheus.yml"`, `"target": "/etc/prometheus/second.yml"`, 1), prometheusArgs,
			[]string{"service prometheus binds /p/prototypes/prometheus/prometheus.yml at /etc/prometheus/second.yml, read-only true,"}},
		{"the same bind twice", prometheusMounts + ", " + prometheusConfigBind, prometheusArgs,
			[]string{"service prometheus binds /p/prototypes/prometheus/prometheus.yml at /etc/prometheus/prometheus.yml, read-only true,"}},
		{"another target", strings.Replace(prometheusMounts, `"target": "/etc/prometheus/prometheus.yml"`, `"target": "/etc/prometheus/other.yml"`, 1), prometheusArgs,
			[]string{"service prometheus binds /p/prototypes/prometheus/prometheus.yml at /etc/prometheus/other.yml, read-only true,", unbound}},
		{"writable", strings.Replace(prometheusMounts, `, "read_only": true`, "", 1), prometheusArgs,
			[]string{"service prometheus binds /p/prototypes/prometheus/prometheus.yml at /etc/prometheus/prometheus.yml, read-only false,", unbound}},
		{"config unbound, by a command with no --config.file", prometheusMounts, prometheusArgs[1:],
			[]string{"service prometheus's command names no --config.file,"}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			model := decodeModel(t, []byte(`{"services": {"prometheus": {"profiles": ["prometheus", "postgres"], "volumes": [`+r.mounts+`]}}}`))
			requireProblems(t, prometheusBindProblems(model, "/p/prototypes", r.command), r.want...)
		})
	}
}

// collectorService is the Collector example's service, and
// collectorConfigTarget the path its image's own arguments read its config
// from: it sets no command, which otherServiceKeys leaves out.
const (
	collectorService      = "collector"
	collectorConfigTarget = "/etc/otelcol-contrib/config.yaml"
)

// collectorBindProblems returns soleBindProblems' problems with collector's
// binds, in model, Compose's model of a Compose file in dir: its one bind is
// collectorConfigFile, read-only, at collectorConfigTarget. With the config
// bound elsewhere, the Collector would run the image's own, which listens on
// every port the image exposes; and mountProblem lets collector bind
// read-only whatever lies in its own folder, so a second file there, bound
// where the Collector reads something, would be read unchecked.
func collectorBindProblems(model composeModel, dir string) []string {
	source := filepath.Join(dir, filepath.FromSlash(collectorConfigFile))
	return soleBindProblems(model, collectorService, source, collectorConfigTarget,
		"the path its image's own arguments read its config from, so the Collector runs only the config collectorconfig_test.go checks")
}

// collectorConfigBind is collector's bind of its config as Compose's model,
// of a Compose file in /p/prototypes, holds it, beside its folder of the
// secrets volume.
const collectorConfigBind = `{"type": "bind", "source": "/p/prototypes/collector/config.yaml", "target": "/etc/otelcol-contrib/config.yaml", "read_only": true}`

// The collector bind rule passes its config bound read-only at the path the
// image reads it from, beside its folder of the secrets volume. It finds,
// naming each bind, the folder's other file bound there in its place, which
// also leaves the config unbound, which it finds too; a second bind of the
// config; the config bound at another path, or writable, each of which also
// leaves it unbound; and no bind at all.
func TestCollectorBindRuleFindsEachProblem(t *testing.T) {
	const unbound = "service collector doesn't bind "
	secrets := ownSecrets(collectorService)
	for _, r := range []struct {
		desc, mounts string
		want         []string
	}{
		{"its config", collectorConfigBind + ", " + secrets, nil},
		{"the ops config in its place", strings.Replace(collectorConfigBind, "config.yaml\", \"target", "ops-metrics.json\", \"target", 1),
			[]string{"service collector binds /p/prototypes/collector/ops-metrics.json at /etc/otelcol-contrib/config.yaml, read-only true, want its one bind ", unbound}},
		{"a second bind", collectorConfigBind + ", " + strings.Replace(collectorConfigBind, `"target": "/etc/otelcol-contrib/config.yaml"`, `"target": "/etc/otelcol-contrib/other.yaml"`, 1),
			[]string{"service collector binds /p/prototypes/collector/config.yaml at /etc/otelcol-contrib/other.yaml, read-only true,"}},
		{"another target", strings.Replace(collectorConfigBind, `"target": "/etc/otelcol-contrib/config.yaml"`, `"target": "/config.yaml"`, 1),
			[]string{"service collector binds /p/prototypes/collector/config.yaml at /config.yaml, read-only true,", unbound}},
		{"writable", strings.Replace(collectorConfigBind, `, "read_only": true`, "", 1),
			[]string{"service collector binds /p/prototypes/collector/config.yaml at /etc/otelcol-contrib/config.yaml, read-only false,", unbound}},
		{"no bind", secrets, []string{unbound}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			model := decodeModel(t, []byte(`{"services": {"collector": {"profiles": ["collector"], "volumes": [`+r.mounts+`]}}}`))
			requireProblems(t, collectorBindProblems(model, "/p/prototypes"), r.want...)
		})
	}
}

// clickhouseService is the ClickHouse prototype's store, kafkaService the
// kafka profile's broker, and kafkaSetupService its one-shot setup: the
// services serviceEntrypoints allows an entrypoint.
const (
	clickhouseService = "clickhouse"
	kafkaService      = "kafka"
	kafkaSetupService = "kafka-setup"
)

// boundFile is a file of the prototypes folder that a service runs or reads
// at a fixed path, bound into its container: the service, the file's path in
// the prototypes folder, the path it's bound at, which the service names,
// and what the bind is for, for a problem.
type boundFile struct {
	service, file, target, why string
}

var (
	// requireAdmin is the check clickhouse's entrypoint runs, deadLetterConfig
	// the config ClickHouse's server reads for its dead letter queue,
	// kafkaStatisticsConfig the one it reads for its Kafka consumers'
	// statistics, listenConfig the one it listens by, in place of the image's
	// own, tlsConfig the one it opens its port by, and clientTLSConfig the one
	// each clickhouse client in its container dials by, which
	// clickhouseConfigProblems holds to their settings.
	requireAdmin     = boundFile{clickhouseService, "clickhouse/require-admin.sh", "/require-admin.sh", "the check runs before ClickHouse starts"}
	deadLetterConfig = boundFile{clickhouseService, "clickhouse/config.d/dead-letter-queue.xml", clickhouseConfigDir + "/config.d/dead-letter-queue.xml",
		"the server reads the config clickhouseconfig_test.go checks"}
	kafkaStatisticsConfig = boundFile{clickhouseService, "clickhouse/config.d/kafka-statistics.xml", clickhouseConfigDir + "/config.d/kafka-statistics.xml",
		"the server reads the config clickhouseconfig_test.go checks, without which the pipeline dashboard shows no lag"}
	listenConfig = boundFile{clickhouseService, "clickhouse/config.d/listen.xml", clickhouseConfigDir + "/config.d/docker_related_config.xml",
		"the server listens on its loopback, where the image's own file there has it listen on every address"}
	tlsConfig = boundFile{clickhouseService, "clickhouse/config.d/tls.xml", clickhouseConfigDir + "/config.d/tls.xml",
		"the server opens its port in TLS, and none without"}
	clientTLSConfig = boundFile{clickhouseService, "clickhouse/client/tls.xml", clickhouseClientDir + "/config.d/tls.xml",
		"the init scripts' client, and README.md's ch_admin, reach the server, and check its certificate"}
	// syncViewer is the sync the shared Grafana's entrypoint runs.
	syncViewer = boundFile{sharedService, "grafana/sync-viewer.sh", "/sync-viewer.sh", "the sync makes viewer, the account people sign in as, on every start"}
	// startKafka is the script kafka's entrypoint runs, kafkaConfig the
	// broker's config it starts it from, and kafkaNames the names it sources.
	startKafka  = boundFile{kafkaService, "kafka/start-kafka.sh", "/start-kafka.sh", "the broker starts with its users and ACLs"}
	kafkaConfig = boundFile{kafkaService, "kafka/server.properties", "/server.properties", "the broker runs the config kafka/server_properties_test.go checks"}
	kafkaNames  = boundFile{kafkaService, "kafka/names.sh", "/names.sh", "the ACLs name the topic and group kafka-setup's table reads"}
	// kafkaSetup is the script kafka-setup's entrypoint runs, and setupNames
	// the names it sources.
	kafkaSetup = boundFile{kafkaSetupService, "kafka/kafka-setup.sh", "/kafka-setup.sh", "ClickHouse's Kafka table and view are made"}
	setupNames = boundFile{kafkaSetupService, "kafka/names.sh", "/names.sh", "ClickHouse's Kafka table reads the topic and group the ACLs name"}
)

// boundFiles are the files boundFileProblems pins, each to its
// service's bind.
var boundFiles = []boundFile{requireAdmin, deadLetterConfig, kafkaStatisticsConfig, listenConfig, tlsConfig, clientTLSConfig,
	syncViewer, startKafka, kafkaConfig, kafkaNames, kafkaSetup, setupNames}

// boundFileProblems returns a problem for each bind of s's service, in
// model, Compose's model of a Compose file in dir, at s's target, the path it
// runs or reads, but one of s's file, read-only, then one if it has no such
// bind. mountProblem lets a service bind read-only whatever lies in its own
// folder, so another file there, bound at that path, would be run or read in
// the file's place, and with nothing bound there the service wouldn't start,
// or would start without it.
func boundFileProblems(model composeModel, dir string, s boundFile) []string {
	source := filepath.Join(dir, filepath.FromSlash(s.file))
	var problems []string
	found := false
	for _, v := range model.Services[s.service].Volumes {
		if v.Type != "bind" || v.Target != s.target {
			continue
		}
		if !found && v.ReadOnly && filepath.Clean(v.Source) == source {
			found = true
			continue
		}
		problems = append(problems, fmt.Sprintf("service %s binds %s at %s, read-only %t, want only %s there, read-only, the file it runs or reads there", s.service, v.Source, v.Target, v.ReadOnly, source))
	}
	if !found {
		problems = append(problems, fmt.Sprintf("service %s doesn't bind %s read-only at %s, the path it runs or reads it at, want that bind, so %s", s.service, source, s.target, s.why))
	}
	return problems
}

// The shared Grafana's entrypoint runs syncViewer's script, by /bin/sh, on
// the image's own entrypoint, /run.sh, which, with no argument, starts the
// server, the image having no command of its own; and its health check
// passes only once the sync has written its marker, so up --wait returns
// once viewer signs in. The marker's path is the script's, in TMPDIR, which
// the image doesn't set. The check rests on the image compose.yaml pins,
// whose entrypoint, command and environment were read with docker image
// inspect, so a new image means checking them again.
var (
	grafanaEntrypoint  = composeStrings{"/bin/sh", syncViewer.target, "/run.sh"}
	grafanaHealthCheck = composeStrings{"CMD-SHELL", "wget -q --spider http://localhost:3000/api/health && test -f /tmp/grafana-viewer-synced"}
)

// grafanaStartProblems returns a problem unless s, the shared Grafana, sets
// its entrypoint to exactly grafanaEntrypoint: another would make no viewer,
// or start Grafana otherwise than the rules here expect, with settings they
// never read. Then one unless it sets its health check's test, which runs in
// Grafana's container too, to exactly grafanaHealthCheck: another would let
// up --wait return before viewer can sign in, or run something else there. A
// problem quotes the one value it wants, never what s sets, which could hold
// a credential.
func grafanaStartProblems(s composeService) []string {
	var problems []string
	if !slices.Equal(s.Entrypoint, grafanaEntrypoint) {
		problems = append(problems, fmt.Sprintf("service %s doesn't set entrypoint to exactly %q, want exactly that, so %s, and Grafana starts with only the settings the rules read", sharedService, grafanaEntrypoint, syncViewer.why))
	}
	if !slices.Equal(s.Healthcheck.Test, grafanaHealthCheck) {
		problems = append(problems, fmt.Sprintf("service %s doesn't set its health check's test to exactly %q, want exactly that, so up --wait returns once viewer can sign in, and nothing else runs in Grafana's container", sharedService, grafanaHealthCheck))
	}
	return problems
}

// The shared Grafana's start rule passes its entrypoint and health check as
// compose.yaml sets them. It finds the image's own entrypoint, the sync run
// on another command, a shell that starts Grafana with a cfg: override, and
// none at all; and the health check of the API alone, one that sends a file
// of Grafana's elsewhere, and none at all; each naming the key, never what
// grafana sets it to.
func TestGrafanaStartRuleFindsEachProblem(t *testing.T) {
	const entrypoint = `"entrypoint": ["/bin/sh", "/sync-viewer.sh", "/run.sh"]`
	const health = `"healthcheck": {"test": ["CMD-SHELL", "wget -q --spider http://localhost:3000/api/health && test -f /tmp/grafana-viewer-synced"]}`
	const badEntrypoint = "service grafana doesn't set entrypoint to exactly "
	const badHealth = "service grafana doesn't set its health check's test to exactly "
	const override, elsewhere = "cfg:auth.anonymous.org_role=Admin", "example.invalid"
	for _, r := range []struct {
		desc, service string
		want          []string
	}{
		{"as compose.yaml sets them", entrypoint + ", " + health, nil},
		{"the image's own entrypoint", `"entrypoint": ["/run.sh"], ` + health, []string{badEntrypoint}},
		{"the sync on another command", `"entrypoint": ["/bin/sh", "/sync-viewer.sh", "/bin/sh"], ` + health, []string{badEntrypoint}},
		{"a cfg: override", `"entrypoint": ["/bin/sh", "-c", "exec /run.sh ` + override + `"], ` + health, []string{badEntrypoint}},
		{"no entrypoint", health, []string{badEntrypoint}},
		{"the API alone", entrypoint + `, "healthcheck": {"test": ["CMD", "wget", "-q", "--spider", "http://localhost:3000/api/health"]}`, []string{badHealth}},
		{"a file sent elsewhere", entrypoint + `, "healthcheck": {"test": ["CMD-SHELL", "wget -q --post-file=/run/secrets/admin http://` + elsewhere + `"]}`, []string{badHealth}},
		{"no health check", entrypoint, []string{badHealth}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			model := decodeModel(t, []byte(`{"services": {"grafana": {`+r.service+`}}}`))
			problems := grafanaStartProblems(model.Services[sharedService])
			requireProblems(t, problems, r.want...)
			requireUnquoted(t, problems, override, elsewhere, "--post-file")
		})
	}
}

// requireAdminBind is clickhouse's bind of require-admin.sh, and
// syncViewerBind grafana's of sync-viewer.sh, as Compose's model, of a
// Compose file in /p/prototypes, holds each: read-only, at the path its
// entrypoint runs. deadLetterBind is clickhouse's of its dead letter queue's
// config, kafkaStatisticsBind of its Kafka statistics' config, listenBind of
// the config it listens by, over the image's, tlsBind of its TLS config, and
// clientTLSBind of its client's, each read-only, where its server or client
// reads it.
const (
	requireAdminBind = `{"type": "bind", "source": "/p/prototypes/clickhouse/require-admin.sh", "target": "/require-admin.sh", "read_only": true}`
	syncViewerBind   = `{"type": "bind", "source": "/p/prototypes/grafana/sync-viewer.sh", "target": "/sync-viewer.sh", "read_only": true}`
	deadLetterBind   = `{"type": "bind", "source": "/p/prototypes/clickhouse/config.d/dead-letter-queue.xml", ` +
		`"target": "/etc/clickhouse-server/config.d/dead-letter-queue.xml", "read_only": true}`
	kafkaStatisticsBind = `{"type": "bind", "source": "/p/prototypes/clickhouse/config.d/kafka-statistics.xml", ` +
		`"target": "/etc/clickhouse-server/config.d/kafka-statistics.xml", "read_only": true}`
	listenBind = `{"type": "bind", "source": "/p/prototypes/clickhouse/config.d/listen.xml", ` +
		`"target": "/etc/clickhouse-server/config.d/docker_related_config.xml", "read_only": true}`
	tlsBind = `{"type": "bind", "source": "/p/prototypes/clickhouse/config.d/tls.xml", ` +
		`"target": "/etc/clickhouse-server/config.d/tls.xml", "read_only": true}`
	clientTLSBind = `{"type": "bind", "source": "/p/prototypes/clickhouse/client/tls.xml", ` +
		`"target": "/etc/clickhouse-client/config.d/tls.xml", "read_only": true}`
)

// kafkaBinds are kafka's binds of start-kafka.sh, server.properties and
// names.sh, and kafkaSetupBinds kafka-setup's of kafka-setup.sh and names.sh,
// as Compose's model, of a Compose file in /p/prototypes, holds each:
// read-only, at the path its entrypoint runs or reads.
const (
	kafkaBinds = `{"type": "bind", "source": "/p/prototypes/kafka/start-kafka.sh", "target": "/start-kafka.sh", "read_only": true}, ` +
		`{"type": "bind", "source": "/p/prototypes/kafka/server.properties", "target": "/server.properties", "read_only": true}, ` +
		`{"type": "bind", "source": "/p/prototypes/kafka/names.sh", "target": "/names.sh", "read_only": true}`
	kafkaSetupBinds = `{"type": "bind", "source": "/p/prototypes/kafka/kafka-setup.sh", "target": "/kafka-setup.sh", "read_only": true}, ` +
		`{"type": "bind", "source": "/p/prototypes/kafka/names.sh", "target": "/names.sh", "read_only": true}`
)

// The bound file rule passes each file bound read-only at the path its
// service runs or reads it at, beside another bind of its folder. It finds,
// naming the bind, another file of the service's folder bound there, an init
// script of clickhouse's, in its check's or its dead letter config's place,
// its dead letter config in its Kafka statistics config's place, its client's
// TLS config in its server's, a dashboard of grafana's, or kafka's start
// script in its config's place, and the file bound there writable, each of
// which also leaves the file unbound there, which it finds too; and the file
// bound at another path alone, or no bind at all, as unbound.
func TestBoundFileRuleFindsEachProblem(t *testing.T) {
	const unbound, grafanaUnbound = "service clickhouse doesn't bind ", "service grafana doesn't bind "
	const kafkaUnbound, setupUnbound = "service kafka doesn't bind ", "service kafka-setup doesn't bind "
	initdb := `{"type": "bind", "source": "/p/prototypes/clickhouse/initdb", "target": "/docker-entrypoint-initdb.d", "read_only": true}`
	dashboards := `{"type": "bind", "source": "/p/prototypes/grafana/dashboards", "target": "/etc/grafana/dashboards", "read_only": true}`
	for _, r := range []struct {
		desc, mounts string
		script       boundFile
		want         []string
	}{
		{"kafka's script", kafkaBinds, startKafka, nil},
		{"kafka's config", kafkaBinds, kafkaConfig, nil},
		{"kafka's names", kafkaBinds, kafkaNames, nil},
		{"the start script in the config's place", strings.Replace(kafkaBinds, "server.properties\", \"target", "start-kafka.sh\", \"target", 1), kafkaConfig,
			[]string{"service kafka binds /p/prototypes/kafka/start-kafka.sh at /server.properties, read-only true, want only ", kafkaUnbound}},
		{"kafka's script writable", strings.Replace(kafkaBinds, `"target": "/start-kafka.sh", "read_only": true`, `"target": "/start-kafka.sh"`, 1), startKafka,
			[]string{"service kafka binds /p/prototypes/kafka/start-kafka.sh at /start-kafka.sh, read-only false,", kafkaUnbound}},
		{"kafka's names elsewhere", strings.Replace(kafkaBinds, `"target": "/names.sh"`, `"target": "/other.sh"`, 1), kafkaNames, []string{kafkaUnbound}},
		{"kafka-setup's script", kafkaSetupBinds, kafkaSetup, nil},
		{"kafka-setup's names", kafkaSetupBinds, setupNames, nil},
		{"kafka-setup's names writable", strings.Replace(kafkaSetupBinds, `"target": "/names.sh", "read_only": true`, `"target": "/names.sh"`, 1), setupNames,
			[]string{"service kafka-setup binds /p/prototypes/kafka/names.sh at /names.sh, read-only false,", setupUnbound}},
		{"no kafka-setup script", "", kafkaSetup, []string{setupUnbound}},
		{"the check", initdb + ", " + requireAdminBind, requireAdmin, nil},
		{"an init script in its place", strings.Replace(requireAdminBind, "require-admin.sh\", \"target", "initdb/02-users.sh\", \"target", 1), requireAdmin,
			[]string{"service clickhouse binds /p/prototypes/clickhouse/initdb/02-users.sh at /require-admin.sh, read-only true, want only ", unbound}},
		{"the check writable", strings.Replace(requireAdminBind, `, "read_only": true`, "", 1), requireAdmin,
			[]string{"service clickhouse binds /p/prototypes/clickhouse/require-admin.sh at /require-admin.sh, read-only false,", unbound}},
		{"the check at another path", strings.Replace(requireAdminBind, `"target": "/require-admin.sh"`, `"target": "/other.sh"`, 1), requireAdmin, []string{unbound}},
		{"no check", initdb, requireAdmin, []string{unbound}},
		{"the dead letter config", initdb + ", " + deadLetterBind, deadLetterConfig, nil},
		{"an init script in the dead letter config's place", strings.Replace(deadLetterBind, "config.d/dead-letter-queue.xml\", ", "initdb/02-users.sh\", ", 1),
			deadLetterConfig, []string{"service clickhouse binds /p/prototypes/clickhouse/initdb/02-users.sh at /etc/clickhouse-server/config.d/dead-letter-queue.xml, read-only true,", unbound}},
		{"the dead letter config writable", strings.Replace(deadLetterBind, `, "read_only": true`, "", 1), deadLetterConfig,
			[]string{"service clickhouse binds /p/prototypes/clickhouse/config.d/dead-letter-queue.xml at /etc/clickhouse-server/config.d/dead-letter-queue.xml, read-only false,", unbound}},
		{"no dead letter config", initdb, deadLetterConfig, []string{unbound}},
		{"the Kafka statistics config", deadLetterBind + ", " + kafkaStatisticsBind, kafkaStatisticsConfig, nil},
		{"the dead letter config in the Kafka statistics config's place",
			strings.Replace(kafkaStatisticsBind, "config.d/kafka-statistics.xml\", ", "config.d/dead-letter-queue.xml\", ", 1), kafkaStatisticsConfig,
			[]string{"service clickhouse binds /p/prototypes/clickhouse/config.d/dead-letter-queue.xml at /etc/clickhouse-server/config.d/kafka-statistics.xml, read-only true,", unbound}},
		{"no Kafka statistics config", deadLetterBind, kafkaStatisticsConfig, []string{unbound}},
		{"the listen config", listenBind + ", " + tlsBind, listenConfig, nil},
		{"the listen config beside the image's", strings.Replace(listenBind, "docker_related_config.xml", "listen.xml", 1), listenConfig, []string{unbound}},
		{"the TLS config", listenBind + ", " + tlsBind, tlsConfig, nil},
		{"the client's TLS config in the server's place", strings.Replace(tlsBind, "clickhouse/config.d/tls.xml\", ", "clickhouse/client/tls.xml\", ", 1), tlsConfig,
			[]string{"service clickhouse binds /p/prototypes/clickhouse/client/tls.xml at /etc/clickhouse-server/config.d/tls.xml, read-only true,", unbound}},
		{"the TLS config writable", strings.Replace(tlsBind, `, "read_only": true`, "", 1), tlsConfig,
			[]string{"service clickhouse binds /p/prototypes/clickhouse/config.d/tls.xml at /etc/clickhouse-server/config.d/tls.xml, read-only false,", unbound}},
		{"the client's TLS config", tlsBind + ", " + clientTLSBind, clientTLSConfig, nil},
		{"no client's TLS config", tlsBind, clientTLSConfig, []string{unbound}},
		{"the sync", dashboards + ", " + syncViewerBind, syncViewer, nil},
		{"a dashboard in its place", strings.Replace(syncViewerBind, "sync-viewer.sh\", \"target", "dashboards/x.json\", \"target", 1), syncViewer,
			[]string{"service grafana binds /p/prototypes/grafana/dashboards/x.json at /sync-viewer.sh, read-only true, want only ", grafanaUnbound}},
		{"the sync writable", strings.Replace(syncViewerBind, `, "read_only": true`, "", 1), syncViewer,
			[]string{"service grafana binds /p/prototypes/grafana/sync-viewer.sh at /sync-viewer.sh, read-only false,", grafanaUnbound}},
		{"no sync", dashboards, syncViewer, []string{grafanaUnbound}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			model := decodeModel(t, []byte(`{"services": {"`+r.script.service+`": {"volumes": [`+r.mounts+`]}}}`))
			requireProblems(t, boundFileProblems(model, "/p/prototypes", r.script), r.want...)
		})
	}
}

// configEntry is a line of a YAML file that's neither blank nor a comment.
type configEntry struct {
	// number is the line's number in the file, from 1.
	number int
	text   string
}

// configEntries returns the lines of text, a YAML file, as they are, with
// their numbers, but its blank lines and its comments.
func configEntries(text string) []configEntry {
	var entries []configEntry
	for i, line := range strings.Split(text, "\n") {
		if content := strings.TrimSpace(line); content != "" && !strings.HasPrefix(content, "#") {
			entries = append(entries, configEntry{i + 1, line})
		}
	}
	return entries
}

// prometheusConfigLine is the one line, blank lines and comments aside, of a
// config of the local Prometheus that scrapes nothing and dials out to
// nothing.
const prometheusConfigLine = "scrape_configs: []"

// prometheusConfigProblems returns what's wrong with text, the file name, as
// a config of the local Prometheus that scrapes nothing and dials out to
// nothing: blank lines and comments aside, it must be the one line
// prometheusConfigLine, and it may hold none of notPlainBlockChars. The module
// has no YAML parser, so it compares lines, and refuses those characters,
// which a YAML parser can read as a line break where a split at \n sees none,
// so a comment can't hide a key. A problem names the lines that differ by
// number alone, never their text: a file left in the folder, git-ignored, can
// hold a credential, which would reach the test's log.
func prometheusConfigProblems(name, text string) []string {
	var problems []string
	if strings.ContainsAny(text, notPlainBlockChars) {
		problems = append(problems, fmt.Sprintf("%s holds a character that a YAML parser can read as a line break, or a byte order mark, want none, so a comment hides no key", name))
	}
	var others []int
	found := false
	for _, e := range configEntries(text) {
		if !found && e.text == prometheusConfigLine {
			found = true
			continue
		}
		others = append(others, e.number)
	}
	switch {
	case len(others) > 0:
		problems = append(problems, fmt.Sprintf("%s holds lines other than %q, blank lines and comments aside, at %v, want only that one line, so Prometheus scrapes nothing and dials out to nothing; the lines go unquoted, since such a file can hold a credential", name, prometheusConfigLine, others))
	case !found:
		problems = append(problems, fmt.Sprintf("%s holds no line %q, blank lines and comments aside, want that one line, so Prometheus scrapes nothing and dials out to nothing", name, prometheusConfigLine))
	}
	return problems
}

// prometheusFolderProblems returns, for each entry under dir, as
// folderEntries finds them, at any depth, dir itself included, in lexical
// order, prometheusConfigProblems' problems with a regular file but
// prometheusOpsConfigFile, directly in dir, and a problem with an entry that
// modeUse refuses, a symbolic link say, naming its path, never what it leads
// to; then one if dir holds no other regular file. It reads no link's target:
// bound into prometheus's container, a link can lead there to another file
// than the one this rule would read on the host.
func prometheusFolderProblems(t *testing.T, dir string) []string {
	t.Helper()
	var problems []string
	files := 0
	opsConfig := filepath.Join(dir, prometheusOpsConfigFile)
	for _, entry := range folderEntries(t, dir) {
		switch entry.use {
		case entryRead:
			if entry.path == opsConfig {
				continue
			}
			files++
			problems = append(problems, prometheusConfigProblems(entry.path, readFile(t, entry.path))...)
		case entryRefused:
			problems = append(problems, fmt.Sprintf("%s is neither a regular file nor a folder, a symbolic link say, want only those in the local Prometheus's folder: this rule reads no link's target, which Prometheus, bound to the link, would read", entry.path))
		case entryLeftOut:
			// A folder, whose entries folderEntries lists after it.
		}
	}
	if files == 0 {
		problems = append(problems, fmt.Sprintf("%s holds no file, want the local Prometheus's config, prometheus.yml, there", dir))
	}
	return problems
}

// Every file in the local Prometheus's own folder scrapes nothing and dials
// out to nothing, as serviceCommands' check of its command rests on:
// prometheusBindProblems holds prometheus to binding prometheus.yml, but each
// file is checked, not prometheus.yml alone, so this rule doesn't rest on
// which one is bound; the ingest service's ops config there is the ingest
// package's test's to check. Blank lines and comments aside, each is the one
// line scrape_configs: [], so a scrape config, which would make Prometheus
// dial a target, remote_write or remote_read, which would send its samples to
// another host or read them from one, and rule_files or alerting, which would
// send alerts, each fail.
func TestPrometheusFolderScrapesNothing(t *testing.T) {
	for _, problem := range prometheusFolderProblems(t, prometheusFolder) {
		t.Error(problem)
	}
}

// The folder rule reads every file under the folder, at any depth: a clean
// prometheus.yml passes, beside the ingest service's ops config, which it
// leaves to the ingest package; a debug.yml in a folder beside them, which a
// bind could put in prometheus.yml's place, fails for its remote_write, by
// name, as does a file of the ops config's name there, since only the one
// directly in the folder is left out. A folder with no file fails too, and so
// does one with the ops config alone.
func TestPrometheusFolderRuleReadsEveryFile(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "prometheus.yml", "# Scrapes nothing.\nscrape_configs: []\n")
	writeFile(t, dir, prometheusOpsConfigFile, `{"endpoint": "http://127.0.0.1:9090/api/v1/otlp/v1/metrics"}`+"\n")
	nested := filepath.Join(dir, "debug")
	if err := os.Mkdir(nested, 0o700); err != nil {
		t.Fatalf("make %s: %v", nested, err)
	}
	debug := writeFile(t, nested, "debug.yml", "remote_write: [{url: https://example.net/push}]\n")
	nestedOpsConfig := writeFile(t, nested, prometheusOpsConfigFile, "remote_write: [{url: https://example.net/push}]\n")
	problems := prometheusFolderProblems(t, dir)
	requireProblems(t, problems, debug+" holds ", nestedOpsConfig+" holds ")
	if len(problems) != 2 {
		t.Errorf("the folder rule found %q, want the two nested files' problems alone", problems)
	}
	empty := t.TempDir()
	requireProblems(t, prometheusFolderProblems(t, empty), empty+" holds no file")
	opsConfigAlone := t.TempDir()
	writeFile(t, opsConfigAlone, prometheusOpsConfigFile, "{}\n")
	requireProblems(t, prometheusFolderProblems(t, opsConfigAlone), opsConfigAlone+" holds no file")
}

// configEntries drops blank lines and comments, indented or not, and keeps
// every other line as it is, an indented one included, with its number.
func TestConfigEntriesDropsBlankLinesAndComments(t *testing.T) {
	got := configEntries("# a comment\n\nscrape_configs: []\n  # an indented one\nremote_write:\n  - url: http://x\n")
	if want := []configEntry{{3, "scrape_configs: []"}, {5, "remote_write:"}, {6, "  - url: http://x"}}; !slices.Equal(got, want) {
		t.Errorf("configEntries found %+v, want %+v", got, want)
	}
}

// The folder rule names a file's lines that aren't the one line
// scrape_configs: [] by number, never by their text: a remote_write with a
// fake credential gives a problem naming its lines, and holding neither the
// credential nor the line. A second scrape_configs: [] is such a line too,
// and a file with no line but comments has none at all.
func TestPrometheusConfigRuleNamesLinesNotText(t *testing.T) {
	const secret = "not-a-real-secret" //nolint:gosec // G101: a fake credential, to check that no problem quotes it.
	for _, r := range []struct {
		desc, text, want string
	}{
		{"a remote_write with a credential", "# Scrapes nothing.\nscrape_configs: []\nremote_write:\n  - url: https://example.net/push\n    basic_auth: {password: " + secret + "}\n",
			`x.yml holds lines other than "scrape_configs: []", blank lines and comments aside, at [3 4 5],`},
		{"the line twice", "scrape_configs: []\n\nscrape_configs: []\n", `x.yml holds lines other than "scrape_configs: []", blank lines and comments aside, at [3],`},
		{"comments alone", "# scrape_configs: []\n", `x.yml holds no line "scrape_configs: []",`},
	} {
		t.Run(r.desc, func(t *testing.T) {
			problems := prometheusConfigProblems("x.yml", r.text)
			requireProblems(t, problems, r.want)
			for _, problem := range problems {
				if strings.Contains(problem, secret) || strings.Contains(problem, "remote_write") {
					t.Errorf("problem %q quotes the file's text, want only its lines' numbers", problem)
				}
			}
		})
	}
}

// The config rule refuses a file holding any of notPlainBlockChars, with
// which a YAML parser can read the file's lines otherwise than the split at
// \n does: a carriage return, a next line, a line separator, a paragraph
// separator and a byte order mark, each in a comment before a remote_write,
// which the split reads as part of the comment, and a byte order mark at the
// file's start, whose line the split then reads as other than the one line
// too. Each problem names the file, never its text.
func TestPrometheusConfigRuleRefusesHiddenLineBreaks(t *testing.T) {
	const hidden = "remote_write: [{url: https://example.invalid/push}]\n"
	const refused = "x.yml holds a character that a YAML parser can read as a line break"
	for _, r := range []struct {
		desc, text string
		want       []string
	}{
		{"a carriage return", "scrape_configs: []\n# note\r" + hidden, []string{refused}},
		{"a next line", "scrape_configs: []\n# note\u0085" + hidden, []string{refused}},
		{"a line separator", "scrape_configs: []\n# note\U00002028" + hidden, []string{refused}},
		{"a paragraph separator", "scrape_configs: []\n# note\U00002029" + hidden, []string{refused}},
		{"a byte order mark in a comment", "scrape_configs: []\n# note\uFEFF" + hidden, []string{refused}},
		{"a byte order mark at the start", "\uFEFFscrape_configs: []\n",
			[]string{refused, `x.yml holds lines other than "scrape_configs: []", blank lines and comments aside, at [1],`}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			problems := prometheusConfigProblems("x.yml", r.text)
			requireProblems(t, problems, r.want...)
			requireUnquoted(t, problems, "remote_write", "example.invalid")
		})
	}
}

// writtenFileModel is Compose's model, with its paths as written, of secrets
// whose files hold no $, relative or absolute, or are one whole
// ${NAME:-default} whose default holds no $ and no .., then of secrets whose
// files hold a variable any other way: before a .. that cancels it, with a
// .. in its default, with no default, unbraced, in a default, after other
// text, escaped and twice; and of a config's file named by a variable with no
// default.
const writtenFileModel = `{"secrets": {
"plain": {"file": "./grafana/token"}, "absolute": {"file": "/home/u/token"},
"defaulted": {"file": "${A_FILE:-./grafana/token}"},
"cancelled": {"file": "${A:-x}/../token"}, "climbing": {"file": "${B:-x/../y}"}, "bare": {"file": "${A}"}, "unbraced": {"file": "$A"},
"nested": {"file": "${A:-${B:-x}}"}, "inner": {"file": "${A:-$B}"}, "prefixed": {"file": "./${A:-x}"},
"escaped": {"file": "$${A:-x}"}, "twice": {"file": "${A:-x}${B:-y}"}},
"configs": {"read": {"file": "${C}/x"}}}`

// The written-file rule finds each secret's or config's file, as written,
// that holds a $ but as one whole ${NAME:-default} whose default holds no $
// and no .., naming it and the file; a file with no $, and one whole
// ${NAME:-default}, pass.
func TestWrittenFileRuleFindsEachProblem(t *testing.T) {
	requireProblems(t, writtenFileProblems(decodeModel(t, []byte(writtenFileModel))),
		`secret bare's file "${A}", as written, holds a $`,
		`secret cancelled's file "${A:-x}/../token", as written,`,
		`secret climbing's file "${B:-x/../y}", as written,`,
		`secret escaped's file "$${A:-x}", as written,`,
		`secret inner's file "${A:-$B}", as written,`,
		`secret nested's file "${A:-${B:-x}}", as written,`,
		`secret prefixed's file "./${A:-x}", as written,`,
		`secret twice's file "${A:-x}${B:-y}", as written,`,
		`secret unbraced's file "$A", as written,`,
		`config read's file "${C}/x", as written,`,
	)
}

// dollarFolderModel is Compose's model, of a Compose file in
// /p/$a/prototypes, a folder whose path holds a $, of a store binding
// read-only its own prototype's folder, whose only $ is the folder's, a path
// in the folder named by a variable, and a path named by a variable that
// looks like the folder's. Its paths are absolute, so it's the model with its
// paths as written too.
const dollarFolderModel = `{"services": {"store": {"profiles": ["postgres"], "volumes": [
	{"type": "bind", "source": "/p/$a/prototypes/postgres", "target": "/a", "read_only": true},
	{"type": "bind", "source": "/p/$a/prototypes/${X:-..}", "target": "/x"}, {"type": "bind", "source": "/p/$b/prototypes/postgres", "target": "/b"}]}}}`

// The mount rule reads a source as written for a $ only after the Compose
// file's folder, whose path may hold one: a bind in the folder passes, while
// one named by a variable after the folder, or by one that looks like the
// folder's, is found. It finds a service whose mounts the two models don't
// hold alike.
func TestMountRuleReadsVariablesAfterTheFolder(t *testing.T) {
	model := decodeModel(t, []byte(dollarFolderModel))
	requireProblems(t, mountProblems(model, model, "/p/$a/prototypes"),
		`service store mounts "/p/$a/prototypes/${X:-..}" at /x, with a variable`,
		`service store mounts "/p/$b/prototypes/postgres" at /b, with a variable`,
	)
	requireProblems(t, mountProblems(model, composeModel{}, "/p/$a/prototypes"), "service store has 3 mounts in Compose's model and 0 as written,")
}

// dirFolder finds the folder of the prototypes folder that a path lies in,
// as the path writes it, a folder whose name only starts with .. among them;
// . for the prototypes folder itself; and none for a path outside it: one
// that climbs out with .., a sibling folder, the host's root, and a named
// pipe.
func TestDirFolderFindsTheFolder(t *testing.T) {
	for path, want := range map[string]string{
		"/p/prototypes/postgres/initdb": "postgres",
		"/p/prototypes/Postgres":        "Postgres",
		"/p/prototypes/..x/y":           "..x",
		"/p/prototypes":                 ".",
		"/p/prototypes/postgres/../..":  "",
		"/p/prototypes2":                "",
		"/":                             "",
		`\\.\pipe\docker_engine`:        "",
	} {
		if got := dirFolder("/p/prototypes", path); got != want {
			t.Errorf("dirFolder(/p/prototypes, %s) = %q, want %q", path, got, want)
		}
	}
}

// cloudSettingModel is Compose's model of a grafana reading the Grafana Cloud
// datasource's settings, mounting a named volume and a bind, running as root
// on the host, which cloudSettingProblems leaves to grafanaServiceKeys' rule,
// and setting each of
// volumes_from, pid, ipc and network_mode itself; of a service naming one of
// the settings in its environment with no value, of another reading one,
// beside a variable whose name only starts like theirs, in its health check,
// and of a secret whose file reads one. Then a service builds its image, a
// key otherServiceKeys doesn't list, and one mounts grafana's named volume,
// by its key and by another key with its name, beside a volume grafana
// doesn't mount, a bind and an image whose sources look like its key, and an
// anonymous volume. Then grafana and a service mount a volume by a variable,
// and two top-level volumes' names are one, braced and not. Last, a
// top-level config, network, secret and volume each hold keys topLevelKeys
// doesn't list for them: a config's content and name, a network that's the
// host's, a secret read from a variable, a volume whose driver binds the
// host's root, and an external volume.
const cloudSettingModel = `{"services": {
"grafana": {"environment": {"GRAFANA_CLOUD_PROMETHEUS_URL": "${GRAFANA_CLOUD_PROMETHEUS_URL:-}"}, "secrets": [{"source": "cloud"}], "privileged": true,
	"volumes": [{"type": "volume", "source": "grafana-data", "target": "/var/lib/grafana"}, {"type": "bind", "source": "/p/grafana/provisioning", "target": "/etc/grafana/provisioning"},
		{"type": "volume", "source": "${G:-own}", "target": "/x"}],
	"volumes_from": ["store:ro"], "pid": "service:store", "ipc": "host", "network_mode": "container:c"},
"shell": {"environment": {"GRAFANA_CLOUD_PROMETHEUS_USER": null}},
"store": {"environment": {"URL": "${GRAFANA_CLOUD_PROMETHEUS_URL:-}"}, "healthcheck": {"test": ["CMD", "check", "${GRAFANA_CLOUD_OTHER:-}"]}},
"builder": {"build": {"context": "/p"}},
"mounter": {"volumes": [{"type": "volume", "source": "grafana-data", "target": "/d"}, {"type": "volume", "source": "alias", "target": "/a"},
	{"type": "volume", "source": "own", "target": "/o"}, {"type": "bind", "source": "grafana-data", "target": "/b"},
	{"type": "image", "source": "grafana-data", "target": "/i"}, {"type": "volume", "target": "/anon"}]},
"varied": {"volumes": [{"type": "volume", "source": "${V:-grafana-data}", "target": "/v", "volume": {}}]}},
"volumes": {"grafana-data": {"name": "p_grafana-data"}, "alias": {"name": "p_grafana-data"}, "own": {"name": "p_own"},
	"named": {"name": "${X:-p_grafana-data}"}, "plain": {"name": "$X"},
	"share": {"driver": "local", "driver_opts": {"device": "/", "o": "bind", "type": "none"}, "name": "p_share"}, "outer": {"external": true, "name": "outer"}},
"networks": {"default": {"name": "p_default"}, "outside": {"external": true, "name": "host"}},
"secrets": {"cloud": {"file": "/p/${GRAFANA_CLOUD_PROMETHEUS_TOKEN_FILE:-./none}", "name": "p_cloud"}, "fromenv": {"environment": "X", "name": "p_fromenv"}},
"configs": {"url": {"content": "url ${GRAFANA_CLOUD_PROMETHEUS_URL:-}", "name": "p_url"}}}`

// The Grafana Cloud settings rule finds grafana setting volumes_from, pid,
// ipc or network_mode; a top-level volume named by a variable, braced or not,
// and a volume mounted by one, grafana's included; each key of a top-level
// config, network, secret or volume that topLevelKeys doesn't list for it,
// each of a secret's, since compose.yaml has none;
// then a service but grafana setting a key otherServiceKeys doesn't list;
// mounting grafana's named volume, by its key or by another with its name;
// naming one of the datasource's settings in its environment; and reading
// one, naming where. grafana's settings and its other keys, a variable whose
// name only starts like theirs, the secret's file, a volume grafana doesn't
// mount, a bind and an image whose sources look like its volume's key, an
// anonymous volume, and the keys topLevelKeys lists pass.
func TestCloudSettingRuleFindsEachProblem(t *testing.T) {
	requireProblems(t, cloudSettingProblems(decodeModel(t, []byte(cloudSettingModel))),
		`grafana sets volumes_from "store:ro", want it unset, so grafana shares no volumes with`,
		`grafana sets pid "service:store", want it unset, so grafana shares no processes with`,
		`grafana sets ipc "host", want it unset, so grafana shares no IPC namespace with`,
		`grafana sets network_mode "container:c", want it unset, so grafana shares no network namespace with`,
		`volume named is named "${X:-p_grafana-data}", which Compose's model holds as written,`,
		`volume plain is named "$X", which Compose's model holds as written,`,
		`service grafana mounts volume "${G:-own}" at /x, no top-level volume's key,`,
		`service varied mounts volume "${V:-grafana-data}" at /v, no top-level volume's key,`,
		"top-level configs url sets content, which provisioning_test.go's topLevelKeys doesn't list for configs,",
		"top-level configs url sets name,",
		"top-level networks outside sets external,",
		"top-level secrets cloud sets file,",
		"top-level secrets cloud sets name,",
		"top-level secrets fromenv sets environment,",
		"top-level secrets fromenv sets name,",
		"top-level volumes outer sets external,",
		"top-level volumes share sets driver,",
		"top-level volumes share sets driver_opts,",
		"service builder sets build, which provisioning_test.go's otherServiceKeys doesn't list,",
		`service mounter mounts volume grafana-data, Docker's p_grafana-data, folder "", at /d,`,
		`service mounter mounts volume alias, Docker's p_grafana-data, folder "", at /a,`,
		"service shell sets GRAFANA_CLOUD_PROMETHEUS_USER in its environment",
		"service store reads GRAFANA_CLOUD_PROMETHEUS_URL at environment.URL,",
	)
}

// cloudMountsCompose is a Compose file whose store reaches grafana's token in
// each way Compose's own model must show the rules: a second secret reading
// the token's file, a config reading the URL, grafana's volumes, in both of
// volumes_from's forms with a mode, which, as pid does, makes Compose add
// depends_on, its processes, and its named volume, in the short syntax, in
// the long one, and by another key that names the same Docker volume, beside
// a volume grafana doesn't mount; a volume whose name is a variable, and one
// mounted by a variable. Its binds, beside read-only ones of its own folder,
// in the short syntax, to which Compose adds bind.create_host_path, and in
// the long one, are writable binds there, in each syntax; read-only binds of
// the host's /proc, grafana's provisioning, .env, compose.yaml, another
// prototype's folder, the folder's parent, in the long syntax, and the
// folder itself; binds of paths named by a variable, three of them with a
// .. after the variable, which cancels it in Compose's model of resolved
// paths; a bind with an SELinux label, a volume with nocopy, a tmpfs, and a
// read-only bind of its own folder at a target named by a variable. grafana
// binds its own folder, writable, and the store's. A top-level volume's
// driver_opts bind the host's root, and a secret's file has a variable that
// a later .. cancels. Each mount that holds a variable is in the long
// syntax, since Compose's short-syntax parser differs between versions:
// before compose-go v2.10.0 it splits a mount at every colon, one inside
// ${...} too. The short-syntax shapes that matter are pinned as Compose
// v5.7.0's model holds them, in mountModel's mounts written as one whole
// variable and cloudSettingModel's volume mounted by a variable.
const cloudMountsCompose = `name: mounts

services:
  grafana:
    image: web:1
    secrets:
      - token
    volumes:
      - grafana-data:/var/lib/grafana
      - ./grafana:/etc/grafana
      - ./postgres/initdb:/i:ro
  store:
    image: web:1
    profiles: [postgres]
    secrets:
      - copy
    configs:
      - url
    volumes_from:
      - grafana:ro
      - grafana:rw
    pid: service:grafana
    volumes:
      - grafana-data:/short:ro
      - type: volume
        source: grafana-data
        target: /long
      - alias:/alias
      - own:/own
      - named:/named
      - type: volume
        source: ${V:-grafana-data}
        target: /varied
      - ./postgres/initdb:/i:ro
      - type: bind
        source: ./postgres/long
        target: /l
        read_only: true
      - ./postgres/writable:/w
      - type: bind
        source: ./postgres/unset
        target: /u
      - /proc:/host/proc:ro
      - ./grafana/provisioning:/p:ro
      - ./.env:/env:ro
      - ./compose.yaml:/c:ro
      - ./clickhouse/initdb:/ci:ro
      - type: bind
        source: ..
        target: /up
        read_only: true
      - .:/whole:ro
      - type: bind
        source: ./${X:-..}
        target: /x
        read_only: true
      - type: bind
        source: ${R:-/}
        target: /r
      - type: bind
        source: ./postgres/${X:-../..}/../..
        target: /cancelled
        read_only: true
      - type: bind
        source: ${D:-.}/../outside
        target: /outside
      - type: bind
        source: $X/../proc
        target: /procs
      - ./postgres/z:/z:ro,z
      - type: volume
        source: own
        target: /nocopy
        volume:
          nocopy: true
      - type: tmpfs
        target: /t
      - type: bind
        source: ./postgres/t
        target: ${T:-/x}
        read_only: true

volumes:
  grafana-data:
  own:
  alias:
    name: mounts_grafana-data
  named:
    name: ${X:-mounts_grafana-data}
  share:
    driver_opts:
      type: none
      o: bind
      device: /

secrets:
  token:
    file: ${GRAFANA_CLOUD_PROMETHEUS_TOKEN_FILE:-./none}
  copy:
    file: ${GRAFANA_CLOUD_PROMETHEUS_TOKEN_FILE:-./none}
  cancelled:
    file: ${A:-x}/../token

configs:
  url:
    content: "url ${GRAFANA_CLOUD_PROMETHEUS_URL:-}"
`

// The Grafana Cloud settings rule sees the keys the store sets, depends_on
// among them, the named volumes and the variables naming them, and the
// top-level keys, as Compose's own model holds them, and passes the networks
// and the names Compose adds. The mount rule sees the binds both as that
// model holds them, absolute and cleaned, so a .. after a variable cancels
// it, and as Compose's model of the paths as written holds them, so it finds
// each mount with a variable in its source or target, the volume's among
// them; it reads :ro in the short syntax and read_only in the long one
// alike, passes the keys Compose adds to a mount, and finds the label, the
// nocopy and the tmpfs. The written-file rule finds the secret's file whose
// variable that model drops.
func TestCloudSettingRuleSeesWhatComposeReads(t *testing.T) {
	dir := t.TempDir()
	path := writeFile(t, dir, "compose.yaml", cloudMountsCompose)
	model := composeModelOf(t, dir, path)
	requireProblems(t, cloudSettingProblems(model),
		`volume named is named "${X:-mounts_grafana-data}",`,
		`service store mounts volume "${V:-grafana-data}" at /varied,`,
		"top-level configs url sets content,",
		"top-level configs url sets name,",
		"top-level secrets cancelled sets file,",
		"top-level secrets cancelled sets name,",
		"top-level secrets copy sets file,",
		"top-level secrets copy sets name,",
		"top-level secrets token sets file,",
		"top-level secrets token sets name,",
		"top-level volumes share sets driver_opts,",
		"service store sets configs,",
		"service store sets pid,",
		"service store sets secrets,",
		"service store sets volumes_from,",
		`service store mounts volume grafana-data, Docker's mounts_grafana-data, folder "", at /short,`,
		`service store mounts volume grafana-data, Docker's mounts_grafana-data, folder "", at /long,`,
		`service store mounts volume alias, Docker's mounts_grafana-data, folder "", at /alias,`,
	)
	requireProblems(t, dependsOnProblems(model), "service store sets depends_on but mounts no folder of the secrets volume,")
	written := composeModelOf(t, dir, path, "--no-path-resolution")
	outside := ", in no folder of " + dir + " named for one of its profiles"
	requireProblems(t, mountProblems(model, written, dir),
		"service grafana binds "+filepath.Join(dir, "postgres", "initdb")+", outside "+filepath.Join(dir, grafanaFolder)+",",
		`service store mounts "${V:-grafana-data}" at /varied, with a variable in its source or target,`,
		"service store binds "+filepath.Join(dir, "postgres", "writable")+" writable,",
		"service store binds "+filepath.Join(dir, "postgres", "unset")+" writable,",
		"service store binds /proc"+outside,
		"service store binds "+filepath.Join(dir, grafanaFolder, "provisioning")+outside,
		"service store binds "+filepath.Join(dir, ".env")+outside,
		"service store binds "+filepath.Join(dir, "compose.yaml")+outside,
		"service store binds "+filepath.Join(dir, "clickhouse", "initdb")+outside,
		"service store binds "+filepath.Dir(dir)+outside,
		"service store binds "+dir+outside,
		`service store mounts "./${X:-..}" at /x, with a variable`,
		`service store mounts "${R:-/}" at /r, with a variable`,
		`service store mounts "./postgres/${X:-../..}/../.." at /cancelled, with a variable`,
		`service store mounts "${D:-.}/../outside" at /outside, with a variable`,
		`service store mounts "$X/../proc" at /procs, with a variable`,
		"service store has a mount of type tmpfs at /t,",
		`service store mounts "./postgres/t" at ${T:-/x}, with a variable`,
		"service store sets volumes[22].bind.selinux,",
		"service store sets volumes[23].volume.nocopy,",
	)
	requireProblems(t, writtenFileProblems(written), `secret cancelled's file "${A:-x}/../token", as written,`)
}

// submatch returns the first submatch of pattern in text, failing the test,
// naming what it looked for, if there's none.
func submatch(t *testing.T, pattern, text, what string) string {
	t.Helper()
	m := regexp.MustCompile(pattern).FindStringSubmatch(text)
	if m == nil {
		t.Fatalf("no %s found", what)
	}
	return m[1]
}
