package prototypes

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// collectorConfigFile is the Collector example's config, by its path in the
// prototypes folder, which compose.yaml binds over the image's own.
const collectorConfigFile = "collector/config.yaml"

// collectorKeySeparator joins a key's path, as the Collector's config does:
// "exporters::clickhouse::password". A plain key holds no colon, so no path
// reads as two.
const collectorKeySeparator = "::"

// collectorConfig is the Collector's config as readCollectorConfig reads it:
// each key's value, "" for one that opens a block, and each sequence's items,
// by the path of the key that holds them.
type collectorConfig struct {
	values map[string]string
	items  map[string][]string
}

// collectorItem matches a line of a block sequence: its indent, then "- " and
// an item that's a component's name or a value quoted on that line, holding
// no quote of its own kind and no backslash, so no escape.
var collectorItem = regexp.MustCompile(`^( *)- ("[^"\\]*"|'[^']*'|[A-Za-z_][\w./-]*)(?: +#.*)?$`)

// collectorParent is a key that opens a block, at its column.
type collectorParent struct {
	column int
	path   string
}

// readCollectorConfig reads text, the Collector config name, as plain block
// YAML: blank lines and comments; keys, with a value as plainBlockLine allows
// it or none, indented with spaces; and sequence items as collectorItem reads
// them, each indented past its key. It returns a problem for each other line,
// and for a key it reads twice, which the Collector's parser refuses, so a
// line it reads one way can't reach the Collector another.
func readCollectorConfig(name, text string) (collectorConfig, []string) {
	cfg := collectorConfig{values: map[string]string{}, items: map[string][]string{}}
	var parents []collectorParent
	var problems []string
	for i, line := range strings.Split(text, "\n") {
		if problem := cfg.readLine(&parents, line); problem != "" {
			problems = append(problems, fmt.Sprintf("%s line %d %s", name, i+1, problem))
		}
	}
	return cfg, problems
}

// readLine reads line into cfg, under the last of parents that opens a block
// at a smaller column, and returns what's wrong with it, or "".
func (cfg collectorConfig) readLine(parents *[]collectorParent, line string) string {
	if content := strings.TrimSpace(line); content == "" || strings.HasPrefix(content, "#") {
		return ""
	}
	if strings.ContainsAny(line, notPlainBlockChars) {
		return "holds a line break but \\n, or a U+FEFF"
	}
	if m := collectorItem.FindStringSubmatch(line); m != nil {
		owner, ok := ownerAt(parents, len(m[1]))
		if !ok {
			return "is an item of no key"
		}
		cfg.items[owner] = append(cfg.items[owner], plainValue(m[2]))
		return ""
	}
	m := yamlKey.FindStringSubmatch(line)
	if m == nil || strings.Contains(m[1], "-") || !plainBlockLine.MatchString(line) {
		return "isn't plain block YAML, want a blank line, a comment, a plain key indented with spaces, then nothing, a plain value or one quoted on that line, or a sequence's item, a name or a quoted value, indented past its key"
	}
	owner, _ := ownerAt(parents, len(m[1]))
	path := m[2]
	if owner != "" {
		path = owner + collectorKeySeparator + path
	}
	if _, ok := cfg.values[path]; ok {
		return "repeats the key " + path
	}
	cfg.values[path] = plainValue(line[len(m[0]):])
	*parents = append(*parents, collectorParent{column: len(m[1]), path: path})
	return ""
}

// ownerAt drops from parents each key at column or past it, and returns the
// path of the last one left, the key a line at column sits under, or false if
// none is.
func ownerAt(parents *[]collectorParent, column int) (string, bool) {
	for len(*parents) > 0 && (*parents)[len(*parents)-1].column >= column {
		*parents = (*parents)[:len(*parents)-1]
	}
	if len(*parents) == 0 {
		return "", false
	}
	return (*parents)[len(*parents)-1].path, true
}

// children returns the keys directly under path, "" for the top level,
// sorted.
func (cfg collectorConfig) children(path string) []string {
	prefix := ""
	if path != "" {
		prefix = path + collectorKeySeparator
	}
	var keys []string
	for key := range cfg.values {
		rest, ok := strings.CutPrefix(key, prefix)
		if ok && !strings.Contains(rest, collectorKeySeparator) {
			keys = append(keys, rest)
		}
	}
	slices.Sort(keys)
	return keys
}

// collectorPassword is the exporter's password as the config gives it: the
// Collector reads the file, a copy of otel_writer's password in its own
// folder of the secrets volume, as it starts.
const collectorPassword = "${file:/run/secrets/clickhouse}" //nolint:gosec // G101: a read of a file, by its path, not a password.

// collectorPasswordPath is where the config gives the exporter's password.
const collectorPasswordPath = "exporters::clickhouse::password"

// collectorCAFile is the file the exporter reads its CA's certificate from,
// a copy of ClickHouse's in the Collector's own folder of the secrets volume.
const collectorCAFile = "/run/secrets/clickhouse-ca.crt"

// collectorChildren are the keys the config has, and no others, under each
// path that lists them, "" for the top level: one OTLP receiver, over HTTP
// alone; the memory limiter and the transform processor; the ClickHouse and
// debug exporters; and one pipeline, of metrics. No extension, no gRPC, no
// batch or filter processor, and no other receiver or exporter. The
// ClickHouse exporter has no connection_params, which could dial another way,
// and its tls block only a CA: no insecure, which turns TLS off, and no
// insecure_skip_verify, which turns the certificate's check off.
var collectorChildren = map[string][]string{
	"":                                 {"exporters", "processors", "receivers", "service"},
	"receivers":                        {"otlp"},
	"receivers::otlp":                  {"protocols"},
	"receivers::otlp::protocols":       {"http"},
	"receivers::otlp::protocols::http": {"endpoint"},
	"processors":                       {"memory_limiter", "transform"},
	"processors::transform":            {"error_mode", "metric_statements"},
	"exporters":                        {"clickhouse", "debug"},
	"exporters::clickhouse":            {"create_schema", "database", "endpoint", "password", "sending_queue", "tls", "username"},
	"exporters::clickhouse::tls":       {"ca_file"},
	"exporters::debug":                 {"verbosity"},
	"service":                          {"pipelines"},
	"service::pipelines":               {"metrics"},
	"service::pipelines::metrics":      {"exporters", "processors", "receivers"},
}

// collectorPins are the values the config must give, by path: the receiver
// on port 4318 of every address in the container, which compose.yaml
// publishes on 127.0.0.1 alone; the ClickHouse exporter writing into the otel
// database as otel_writer, in TLS, trusting the CA in its file alone, with its
// password from its file, and sending no SQL but INSERTs; and the debug
// exporter's one line per batch.
var collectorPins = map[string]string{
	"receivers::otlp::protocols::http::endpoint": "0.0.0.0:4318",
	"processors::transform::error_mode":          "ignore",
	"exporters::clickhouse::endpoint":            "tcp://clickhouse:9440?secure=true",
	"exporters::clickhouse::tls::ca_file":        collectorCAFile,
	"exporters::clickhouse::database":            "otel",
	"exporters::clickhouse::username":            "otel_writer",
	collectorPasswordPath:                        collectorPassword,
	"exporters::clickhouse::create_schema":       "false",
	"exporters::debug::verbosity":                "basic",
}

// conversion returns the transform statement that converts the exponential
// histogram metric to explicit buckets with bounds, the ones the service uses
// for it otherwise, deterministically.
func conversion(metric, bounds string) string {
	return `convert_exponential_histogram_to_histogram("upper", [` + bounds + `]) where metric.name == "` + metric + `"`
}

// collectorItems are the config's sequences, by path, and no other: the
// pipeline's components, the memory limiter first, as the Collector's docs
// ask; and a conversion for each of the service's histograms, with the bounds
// ingest/metrics_test.go and ingest/sinkmetrics_test.go pin for them.
var collectorItems = map[string][]string{
	"service::pipelines::metrics::receivers":  {"otlp"},
	"service::pipelines::metrics::processors": {"memory_limiter", "transform"},
	"service::pipelines::metrics::exporters":  {"clickhouse", "debug"},
	"processors::transform::metric_statements": {
		conversion("http.server.request.duration", "0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0"),
		conversion("db.client.operation.duration", "0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0"),
	},
}

// collectorBatch is the exporter's batching in its own queue, which must hold
// a setting, since the queue batches nothing without it.
const collectorBatch = "exporters::clickhouse::sending_queue::batch"

// collectorConfigProblems returns what's wrong with text, the Collector
// config name: readCollectorConfig's problems, then a problem for each path
// collectorChildren lists that holds other keys, each value collectorPins
// pins that the config gives otherwise, each sequence that isn't
// collectorItems', the exporter's queue that doesn't batch, and each value
// but the password that reads anything through ${...}, as ${env:NAME} or
// another provider would, or names a variable.
func collectorConfigProblems(name, text string) []string {
	cfg, problems := readCollectorConfig(name, text)
	for _, path := range slices.Sorted(maps.Keys(collectorChildren)) {
		if got, want := cfg.children(path), collectorChildren[path]; !slices.Equal(got, want) {
			problems = append(problems, fmt.Sprintf("%s has the keys %q under %q, want %q alone", name, got, path, want))
		}
	}
	for _, path := range slices.Sorted(maps.Keys(collectorPins)) {
		if got, ok := cfg.values[path]; !ok || got != collectorPins[path] {
			problems = append(problems, fmt.Sprintf("%s gives %s %q, set %t, want %q", name, path, got, ok, collectorPins[path]))
		}
	}
	problems = append(problems, collectorItemProblems(name, cfg)...)
	if len(cfg.children(collectorBatch)) == 0 {
		problems = append(problems, fmt.Sprintf("%s sets nothing under %s, want the exporter's queue to batch, in place of a batch processor", name, collectorBatch))
	}
	return append(problems, collectorExpansionProblems(name, cfg)...)
}

// collectorItemProblems returns a problem for each sequence of cfg, the
// Collector config name, that isn't the one collectorItems lists at its path,
// then one for each sequence collectorItems lists that cfg lacks.
func collectorItemProblems(name string, cfg collectorConfig) []string {
	var problems []string
	for _, path := range slices.Sorted(maps.Keys(cfg.items)) {
		if got, want := cfg.items[path], collectorItems[path]; !slices.Equal(got, want) {
			problems = append(problems, fmt.Sprintf("%s lists %q under %s, want %q", name, got, path, want))
		}
	}
	for _, path := range slices.Sorted(maps.Keys(collectorItems)) {
		if _, ok := cfg.items[path]; !ok {
			problems = append(problems, fmt.Sprintf("%s lists nothing under %s, want %q", name, path, collectorItems[path]))
		}
	}
	return problems
}

// collectorExpansionProblems returns a problem for each value and item of
// cfg, the Collector config name, that holds a $ but the password, as
// collectorPins gives it: the Collector expands ${NAME}, ${env:NAME} and each
// other provider's ${<scheme>:...} as it starts, so a value holding one could
// read a variable, a file or a URL, and $$ escapes one.
func collectorExpansionProblems(name string, cfg collectorConfig) []string {
	var problems []string
	for _, path := range slices.Sorted(maps.Keys(cfg.values)) {
		if value := cfg.values[path]; strings.Contains(value, "$") && (path != collectorPasswordPath || value != collectorPassword) {
			problems = append(problems, fmt.Sprintf("%s gives %s a value holding a $, want none but %s, %s", name, path, collectorPasswordPath, collectorPassword))
		}
	}
	for _, path := range slices.Sorted(maps.Keys(cfg.items)) {
		if slices.ContainsFunc(cfg.items[path], func(item string) bool { return strings.Contains(item, "$") }) {
			problems = append(problems, fmt.Sprintf("%s lists an item holding a $ under %s, want none", name, path))
		}
	}
	return problems
}

// The Collector example's config, which compose.yaml binds over the image's
// own, is plain block YAML that receives OTLP over HTTP alone, on port 4318,
// and sends to ClickHouse and the debug log alone, through the memory
// limiter first and the transform processor's conversions, batching in the
// exporter's queue, as otel_writer, in TLS, with no schema made and the
// password and the CA read from files make-secrets.sh and make-certs.sh make
// in the Collector's own folder of the secrets volume, and reads nothing else
// through ${...}.
func TestCollectorConfigFollowsItsRules(t *testing.T) {
	for _, problem := range collectorConfigProblems(collectorConfigFile, readFile(t, collectorConfigFile)) {
		t.Error(problem)
	}
	password, _ := strings.CutPrefix(strings.TrimSuffix(collectorPassword, "}"), "${file:"+secretsMount+"/")
	ca, _ := strings.CutPrefix(collectorCAFile, secretsMount+"/")
	made := madeWithCerts(t)["collector"]
	for _, file := range []string{password, ca} {
		if !slices.Contains(made, file) {
			t.Errorf("%s reads %s from the collector folder of the secrets volume, want a file one of the scripts makes there, which holds %q", collectorConfigFile, file, made)
		}
	}
}

// collectorProfiles are the profiles the collector service starts with, and
// no others: its own. Its receiver has no sign-in, so with another
// prototype's profile, such as clickhouse, it would start for every user of
// that prototype, who never asked for it.
var collectorProfiles = []string{"collector"}

// collectorProfileProblems returns what's wrong with the collector service's
// profiles in model: a problem naming them unless they're collectorProfiles
// alone, then one for each that clickhouse's profiles don't list, since the
// Collector waits for no service but secrets, so a profile without
// ClickHouse, the store its exporter writes into, would start it with nowhere
// to write.
func collectorProfileProblems(model composeModel) []string {
	var problems []string
	profiles := model.Services[collectorService].Profiles
	if !slices.Equal(profiles, collectorProfiles) {
		problems = append(problems, fmt.Sprintf("service %s starts with the profiles %q, want %q alone, so its receiver, which has no sign-in, starts only for the Collector example",
			collectorService, profiles, collectorProfiles))
	}
	stores := model.Services[clickhouseService].Profiles
	for _, profile := range profiles {
		if !slices.Contains(stores, profile) {
			problems = append(problems, fmt.Sprintf("service %s starts with profile %s, which %s's profiles %q don't list, want each, since its exporter writes to %s",
				collectorService, profile, clickhouseService, stores, collectorPins["exporters::clickhouse::endpoint"]))
		}
	}
	return problems
}

// The Collector starts with its own profile alone, and that profile starts
// ClickHouse too, as collectorProfileProblems says.
func TestCollectorProfilesStartClickHouse(t *testing.T) {
	for _, problem := range collectorProfileProblems(prototypesModel(t)) {
		t.Error(problem)
	}
}

// The Collector's profile rule finds a collector that also starts with
// clickhouse's profile, naming its profiles, and a collector profile that
// clickhouse's profiles don't list; a collector with its own profile alone,
// which clickhouse's list, passes.
func TestCollectorProfileRuleFindsEachProblem(t *testing.T) {
	for _, r := range []struct {
		desc, services string
		want           []string
	}{
		{"clickhouse's profile beside its own", `"collector": {"profiles": ["collector", "clickhouse"]}, "clickhouse": {"profiles": ["clickhouse", "collector"]}`,
			[]string{`service collector starts with the profiles ["collector" "clickhouse"], want ["collector"] alone`}},
		{"a profile clickhouse lacks", `"collector": {"profiles": ["collector"]}, "clickhouse": {"profiles": ["clickhouse"]}`,
			[]string{`service collector starts with profile collector, which clickhouse's profiles ["clickhouse"] don't list`}},
		{"its own profile, which clickhouse lists", `"collector": {"profiles": ["collector"]}, "clickhouse": {"profiles": ["clickhouse", "collector"]}`, nil},
	} {
		t.Run(r.desc, func(t *testing.T) {
			requireProblems(t, collectorProfileProblems(decodeModel(t, []byte(`{"services": {`+r.services+`}}`))), r.want...)
		})
	}
}

// The Collector config rule passes the config, and finds, naming each, a gRPC
// protocol beside HTTP; the receiver on another port; a batch processor in
// the pipeline; the memory limiter after the transform processor; another
// exporter; ClickHouse dialed on the port without TLS, or on its own with TLS
// not asked for; another CA's file, or none; TLS turned off, its check skipped,
// or the connection changed, by other keys; a schema made; the password from
// a variable; a value read from a variable elsewhere; detailed logging; an
// extension; the pipeline's receivers as a flow sequence, which it can't
// read; a key given twice; and the exporter's queue left unbatched.
func TestCollectorConfigRulesFindEachProblem(t *testing.T) {
	config := readFile(t, collectorConfigFile)
	const (
		file      = "c.yaml"
		protocols = `has the keys ["grpc" "http"] under "receivers::otlp::protocols", want ["http"] alone`
		caFile    = "      ca_file: " + collectorCAFile + "\n"
	)
	for _, r := range []struct {
		desc, old, new string
		want           []string
	}{
		{"the config", "", "", nil},
		{"gRPC beside HTTP", "      http:\n", "      grpc:\n        endpoint: 0.0.0.0:4317\n      http:\n", []string{protocols}},
		{"another port", "endpoint: 0.0.0.0:4318", "endpoint: 0.0.0.0:4319",
			[]string{`gives receivers::otlp::protocols::http::endpoint "0.0.0.0:4319", set true, want "0.0.0.0:4318"`}},
		{"a batch processor", "        - transform\n", "        - transform\n        - batch\n",
			[]string{`lists ["memory_limiter" "transform" "batch"] under service::pipelines::metrics::processors`}},
		{"the memory limiter second", "        - memory_limiter\n        - transform\n", "        - transform\n        - memory_limiter\n",
			[]string{`lists ["transform" "memory_limiter"] under service::pipelines::metrics::processors`}},
		{"another exporter", "  debug:\n", "  otlphttp:\n    endpoint: https://example.invalid\n  debug:\n",
			[]string{`has the keys ["clickhouse" "debug" "otlphttp"] under "exporters"`}},
		{"the port without TLS", "tcp://clickhouse:9440?secure=true", "tcp://clickhouse:9000",
			[]string{`gives exporters::clickhouse::endpoint "tcp://clickhouse:9000", set true, want "tcp://clickhouse:9440?secure=true"`}},
		{"TLS not asked for", "?secure=true", "", []string{`gives exporters::clickhouse::endpoint "tcp://clickhouse:9440", set true,`}},
		{"another CA's file", collectorCAFile, "/etc/ssl/certs/ca-certificates.crt",
			[]string{`gives exporters::clickhouse::tls::ca_file "/etc/ssl/certs/ca-certificates.crt", set true,`}},
		{"no CA", "    tls:\n" + caFile, "", []string{`has the keys ["create_schema" "database" "endpoint" "password" "sending_queue" "username"] under "exporters::clickhouse"`,
			`has the keys [] under "exporters::clickhouse::tls"`, `gives exporters::clickhouse::tls::ca_file "", set false,`}},
		{"TLS turned off", caFile, caFile + "      insecure: true\n", []string{`has the keys ["ca_file" "insecure"] under "exporters::clickhouse::tls"`}},
		{"the check skipped", caFile, caFile + "      insecure_skip_verify: true\n", []string{`has the keys ["ca_file" "insecure_skip_verify"] under "exporters::clickhouse::tls"`}},
		{"the connection changed", "    create_schema: false\n", "    create_schema: false\n    connection_params:\n      secure: \"false\"\n",
			[]string{`has the keys ["connection_params" "create_schema" `}},
		{"a schema made", "create_schema: false", "create_schema: true",
			[]string{`gives exporters::clickhouse::create_schema "true", set true, want "false"`}},
		{"the password from a variable", collectorPassword, "${env:CLICKHOUSE_PASSWORD}",
			[]string{`gives exporters::clickhouse::password "${env:CLICKHOUSE_PASSWORD}", set true,`, "gives exporters::clickhouse::password a value holding a $"}},
		{"a variable elsewhere", "database: otel", "database: ${OTEL_DATABASE}",
			[]string{`gives exporters::clickhouse::database "${OTEL_DATABASE}", set true,`, "gives exporters::clickhouse::database a value holding a $"}},
		{"detailed logging", "verbosity: basic", "verbosity: detailed",
			[]string{`gives exporters::debug::verbosity "detailed", set true, want "basic"`}},
		{"an extension", "\nservice:\n", "\nextensions:\n  health_check:\n\nservice:\n",
			[]string{`has the keys ["exporters" "extensions" "processors" "receivers" "service"] under ""`}},
		{"a flow sequence", "      receivers:\n        - otlp\n", "      receivers: [otlp]\n", []string{
			file + " line ", `has the keys ["exporters" "processors"] under "service::pipelines::metrics"`,
			"lists nothing under service::pipelines::metrics::receivers",
		}},
		{"a key twice", "    database: otel\n", "    database: otel\n    database: default\n", []string{"repeats the key exporters::clickhouse::database"}},
		{"unbatched", "    sending_queue:\n      batch:\n        flush_timeout: 5s\n", "",
			[]string{`has the keys ["create_schema" "database" "endpoint" "password" "tls" "username"] under "exporters::clickhouse"`, "sets nothing under " + collectorBatch}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			changed := strings.Replace(config, r.old, r.new, 1)
			if r.old != "" && changed == config {
				t.Fatalf("%s holds no %q to change", collectorConfigFile, r.old)
			}
			requireProblems(t, collectorConfigProblems(file, changed), r.want...)
		})
	}
}
