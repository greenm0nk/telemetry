package prototypes

import (
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// What compose.yaml's kafka service, kafka/start-kafka.sh's defaults and
// kafka/server.properties must agree on. kafkaDataDir is server.properties'
// log.dirs, where the broker keeps the events it acknowledges, and
// compose.yaml mounts kafkaDataVolume there: elsewhere, they'd be in the
// container's own filesystem, lost at down and up. kafkaReadyMarker is the
// file start-kafka.sh writes once the broker is set up, which kafka's health
// check tests.
const (
	kafkaDataDir     = "/var/lib/kafka/data"
	kafkaDataVolume  = "kafka-data"
	kafkaReadyMarker = "/tmp/kafka-ready"
)

// kafkaHealthCheck is kafka's health check's test: healthy once the marker
// is there.
var kafkaHealthCheck = composeStrings{"CMD-SHELL", "test -f " + kafkaReadyMarker}

// kafkaDataAndHealthProblems returns a problem unless s, the kafka service,
// mounts kafkaDataVolume at kafkaDataDir, then one unless its health check's
// test is exactly kafkaHealthCheck: another would let kafka-setup start
// before the topic, the users and the ACLs are made, or run something else in
// Kafka's container. A problem quotes the one value it wants, never what s
// sets.
func kafkaDataAndHealthProblems(s composeService) []string {
	var problems []string
	mountsData := slices.ContainsFunc(s.Volumes, func(v composeServiceVolume) bool {
		return v.Type == "volume" && v.Source == kafkaDataVolume && v.Target == kafkaDataDir
	})
	if !mountsData {
		problems = append(problems, fmt.Sprintf("service %s doesn't mount volume %s at %s, want it there, server.properties' log.dirs, so the events Kafka acknowledged outlive the container",
			kafkaService, kafkaDataVolume, kafkaDataDir))
	}
	if !slices.Equal(s.Healthcheck.Test, kafkaHealthCheck) {
		problems = append(problems, fmt.Sprintf("service %s doesn't set its health check's test to exactly %q, want exactly that, so kafka is healthy only once start-kafka.sh has made the topic, the users and the ACLs, and nothing else runs in Kafka's container",
			kafkaService, kafkaHealthCheck))
	}
	return problems
}

// kafkaDataMount is kafka's mount of its data volume, as Compose's model
// holds it.
const kafkaDataMount = `{"type": "volume", "source": "kafka-data", "target": "/var/lib/kafka/data", "volume": {}}`

// The kafka data and health rule passes the data volume and the health check
// as compose.yaml sets them. It finds the volume at another path, another
// volume or a bind at that path, and no mount at all; and a health check of
// another file, one that passes before the setup, and none at all; each
// naming the key, never what kafka sets it to.
func TestKafkaDataAndHealthRuleFindsEachProblem(t *testing.T) {
	const health = `"healthcheck": {"test": ["CMD-SHELL", "test -f /tmp/kafka-ready"]}`
	const badData = "service kafka doesn't mount volume kafka-data at /var/lib/kafka/data,"
	const badHealth = "service kafka doesn't set its health check's test to exactly "
	const elsewhere, otherFile, otherCheck = "/var/lib/kafka/logs", "/tmp/ready", "nc -z 127.0.0.1 9092"
	const data = `"volumes": [` + kafkaDataMount + `]`
	for _, r := range []struct {
		desc, service string
		want          []string
	}{
		{"as compose.yaml sets them", data + ", " + health, nil},
		{"the volume elsewhere", strings.Replace(data, kafkaDataDir, elsewhere, 1) + ", " + health, []string{badData}},
		{"another volume there", strings.Replace(data, `"source": "kafka-data"`, `"source": "clickhouse-data"`, 1) + ", " + health, []string{badData}},
		{"a bind there", `"volumes": [{"type": "bind", "source": "/p/prototypes/kafka", "target": "/var/lib/kafka/data", "read_only": true}], ` + health, []string{badData}},
		{"no mount", health, []string{badData}},
		{"another marker", data + `, "healthcheck": {"test": ["CMD-SHELL", "test -f ` + otherFile + `"]}`, []string{badHealth}},
		{"healthy before the setup", data + `, "healthcheck": {"test": ["CMD-SHELL", "` + otherCheck + `"]}`, []string{badHealth}},
		{"no health check", data, []string{badHealth}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			model := decodeModel(t, []byte(`{"services": {"kafka": {`+r.service+`}}}`))
			problems := kafkaDataAndHealthProblems(model.Services[kafkaService])
			requireProblems(t, problems, r.want...)
			requireUnquoted(t, problems, elsewhere, otherFile, otherCheck)
		})
	}
}

// defaultExpansion matches a shell expansion with a default, ${NAME:-default},
// and holds the default.
var defaultExpansion = regexp.MustCompile(`\$\{[A-Za-z_][A-Za-z0-9_]*:-([^}]*)\}`)

// assignedValue returns the value of text's first line name=value, a shell
// assignment or a properties setting, or "" if it has none.
func assignedValue(text, name string) string {
	for line := range strings.Lines(text) {
		if value, ok := strings.CutPrefix(strings.TrimSuffix(line, "\n"), name+"="); ok {
			return value
		}
	}
	return ""
}

// scriptDefault returns the value script's line name=value gives name with
// none of the variables it reads set: each ${NAME:-default} as its default.
func scriptDefault(script, name string) string {
	return defaultExpansion.ReplaceAllString(assignedValue(script, name), "$1")
}

// localListener returns the address of the LOCAL listener in listeners, a
// listener list of server.properties', or "" if it names none.
func localListener(listeners string) string {
	for listener := range strings.SplitSeq(listeners, ",") {
		if addr, ok := strings.CutPrefix(listener, "LOCAL://"); ok {
			return addr
		}
	}
	return ""
}

// kafkaDefaultsProblems returns what's wrong with script, start-kafka.sh, and
// properties, server.properties, as compose.yaml's kafka service runs them,
// with the script's test variables unset: a problem unless the script's data
// folder and log.dirs are kafkaDataDir, where kafka-data is mounted; unless
// its marker is kafkaReadyMarker, which the health check tests; and unless
// the LOCAL listener it sets the broker up through is the one listeners and
// advertised.listeners name.
func kafkaDefaultsProblems(script, properties string) []string {
	var problems []string
	if data := scriptDefault(script, "data"); data != kafkaDataDir {
		problems = append(problems, fmt.Sprintf("%s's data folder is %q with TELEMETRY_KAFKA_DATA unset, want %s, where compose.yaml mounts %s",
			startKafka.file, data, kafkaDataDir, kafkaDataVolume))
	}
	if dirs := assignedValue(properties, "log.dirs"); dirs != kafkaDataDir {
		problems = append(problems, fmt.Sprintf("%s' log.dirs is %q, want %s, where compose.yaml mounts %s, so the events Kafka acknowledged outlive the container",
			kafkaConfig.file, dirs, kafkaDataDir, kafkaDataVolume))
	}
	if marker := scriptDefault(script, "marker"); marker != kafkaReadyMarker {
		problems = append(problems, fmt.Sprintf("%s's marker is %q with TMPDIR unset, want %s, the file kafka's health check tests", startKafka.file, marker, kafkaReadyMarker))
	}
	local := scriptDefault(script, "local_listener")
	for _, key := range []string{"listeners", "advertised.listeners"} {
		if listener := localListener(assignedValue(properties, key)); listener == "" || listener != local {
			problems = append(problems, fmt.Sprintf("%s' %s has LOCAL listener %q, want %s's, %q with TELEMETRY_KAFKA_LOCAL unset, which it sets the broker up through",
				kafkaConfig.file, key, listener, startKafka.file, local))
		}
	}
	return problems
}

// start-kafka.sh's defaults, which the kafka service runs it with, and
// server.properties agree with compose.yaml's kafka service and with each
// other: the broker keeps its log where kafka-data is mounted, the marker is
// the file the health check tests, and the script sets the broker up through
// the LOCAL listener the broker listens on and advertises.
func TestStartKafkasDefaultsAreTheStacks(t *testing.T) {
	script := readFile(t, filepath.FromSlash(startKafka.file))
	properties := readFile(t, filepath.FromSlash(kafkaConfig.file))
	for _, problem := range kafkaDefaultsProblems(script, properties) {
		t.Error(problem)
	}
}

// pinnedStartDefaults and pinnedBrokerDefaults are the lines of
// start-kafka.sh and server.properties that kafkaDefaultsProblems reads, as
// they must be.
const (
	pinnedStartDefaults = "data=${TELEMETRY_KAFKA_DATA:-/var/lib/kafka/data}\n" +
		"local_listener=${TELEMETRY_KAFKA_LOCAL:-127.0.0.1:9094}\n" +
		"marker=${TMPDIR:-/tmp}/kafka-ready\n"
	pinnedBrokerDefaults = "listeners=HOST://0.0.0.0:9092,LOCAL://127.0.0.1:9094\n" +
		"advertised.listeners=HOST://127.0.0.1:9092,LOCAL://127.0.0.1:9094\n" +
		"log.dirs=/var/lib/kafka/data\n"
)

// The Kafka defaults rule passes the lines as they must be, and finds a
// change to any one of them: the script's data folder or log.dirs
// elsewhere; the script's marker in another folder or under another name;
// the script's LOCAL listener on another port, which neither list names; the
// broker listening on or advertising LOCAL on another; and no LOCAL listener.
func TestKafkaDefaultsRuleFindsEachProblem(t *testing.T) {
	const listening, advertising = `server.properties' listeners has LOCAL listener `, `server.properties' advertised.listeners has LOCAL listener `
	for _, r := range []struct {
		desc, from, to string
		want           []string
	}{
		{"as they must be", "", "", nil},
		{"the script's data elsewhere", "DATA:-/var/lib/kafka/data", "DATA:-/var/lib/kafka/logs", []string{`kafka/start-kafka.sh's data folder is "/var/lib/kafka/logs"`}},
		{"log.dirs elsewhere", "log.dirs=/var/lib/kafka/data", "log.dirs=/tmp/kafka-logs", []string{`kafka/server.properties' log.dirs is "/tmp/kafka-logs"`}},
		{"the marker in another folder", "TMPDIR:-/tmp}", "TMPDIR:-/var/tmp}", []string{`kafka/start-kafka.sh's marker is "/var/tmp/kafka-ready"`}},
		{"the marker renamed", "}/kafka-ready", "}/kafka-up", []string{`kafka/start-kafka.sh's marker is "/tmp/kafka-up"`}},
		{"the script's LOCAL elsewhere", "LOCAL:-127.0.0.1:9094", "LOCAL:-127.0.0.1:9095", []string{listening + `"127.0.0.1:9094"`, advertising + `"127.0.0.1:9094"`}},
		{"LOCAL listening elsewhere", "0.0.0.0:9092,LOCAL://127.0.0.1:9094", "0.0.0.0:9092,LOCAL://127.0.0.1:9095", []string{listening + `"127.0.0.1:9095"`}},
		{"LOCAL advertised elsewhere", "127.0.0.1:9092,LOCAL://127.0.0.1:9094", "127.0.0.1:9092,LOCAL://127.0.0.1:9095", []string{advertising + `"127.0.0.1:9095"`}},
		{"no LOCAL listener", ",LOCAL://127.0.0.1:9094\nadvertised", "\nadvertised", []string{listening + `""`}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			script := strings.Replace(pinnedStartDefaults, r.from, r.to, 1)
			properties := strings.Replace(pinnedBrokerDefaults, r.from, r.to, 1)
			if script+properties == pinnedStartDefaults+pinnedBrokerDefaults && r.from != "" {
				t.Fatalf("%q isn't in the pinned lines", r.from)
			}
			requireProblems(t, kafkaDefaultsProblems(script, properties), r.want...)
		})
	}
}
