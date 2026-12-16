package kafka

// Besides the sink's, the package's tests check the kafka profile's own
// files: the broker's config, server.properties; start-kafka.sh, which
// compose.yaml's kafka service runs as its entrypoint, against fake Kafka
// tools; and kafka-setup.sh, which its kafka-setup service runs, against a
// fake ClickHouse client.

import (
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"
)

// scramLogin is the JAAS entry of each SASL listener: SCRAM's login module,
// with no credentials, since the users' are in the cluster's metadata.
const scramLogin = "org.apache.kafka.common.security.scram.ScramLoginModule required;"

// brokerPins are the settings of server.properties that keep the broker
// closed, each to its one value: the plain-text listeners, whose principal is
// ANONYMOUS, the super user, bound to the container's loopback alone; the
// others needing SCRAM-SHA-512, with no credentials in their JAAS entries;
// what no ACL allows denied; and only start-kafka.sh making topics.
var brokerPins = map[string]string{
	"listeners":                                             "HOST://0.0.0.0:9092,INTERNAL://0.0.0.0:19092,CONTROLLER://127.0.0.1:9093,LOCAL://127.0.0.1:9094",
	"advertised.listeners":                                  "HOST://127.0.0.1:9092,INTERNAL://kafka:19092,LOCAL://127.0.0.1:9094",
	"listener.security.protocol.map":                        "HOST:SASL_PLAINTEXT,INTERNAL:SASL_PLAINTEXT,CONTROLLER:PLAINTEXT,LOCAL:PLAINTEXT",
	"inter.broker.listener.name":                            "LOCAL",
	"controller.listener.names":                             "CONTROLLER",
	"sasl.enabled.mechanisms":                               "SCRAM-SHA-512",
	"listener.name.host.scram-sha-512.sasl.jaas.config":     scramLogin,
	"listener.name.internal.scram-sha-512.sasl.jaas.config": scramLogin,
	"authorizer.class.name":                                 "org.apache.kafka.metadata.authorizer.StandardAuthorizer",
	"allow.everyone.if.no.acl.found":                        "false",
	"super.users":                                           "User:ANONYMOUS",
	"auto.create.topics.enable":                             "false",
}

// brokerSettings returns the settings of text, a properties file, by key, and
// a problem for each line that isn't a comment, blank or key=value, and for
// each key set twice, which Java's Properties would take the last of.
func brokerSettings(text string) (map[string]string, []string) {
	settings := map[string]string{}
	var problems []string
	for line := range strings.Lines(text) {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if _, set := settings[key]; set || !ok {
			problems = append(problems, fmt.Sprintf("line %q isn't a key=value setting of a key set once", line))
			continue
		}
		settings[key] = value
	}
	return settings, problems
}

// brokerConfigProblems returns what's wrong with text, server.properties: a
// problem from brokerSettings, then one for each of brokerPins it doesn't
// set to its value, then one for each listener.name. setting it holds that
// brokerPins doesn't, which could set a listener's own mechanisms or JAAS
// entry.
func brokerConfigProblems(text string) []string {
	settings, problems := brokerSettings(text)
	for _, key := range slices.Sorted(maps.Keys(brokerPins)) {
		if got, ok := settings[key]; !ok || got != brokerPins[key] {
			problems = append(problems, fmt.Sprintf("%s is %q, set %t, want %q", key, got, ok, brokerPins[key]))
		}
	}
	for _, key := range slices.Sorted(maps.Keys(settings)) {
		if _, pinned := brokerPins[key]; strings.HasPrefix(key, "listener.name.") && !pinned {
			problems = append(problems, fmt.Sprintf("%s is set, want only brokerPins' listener.name. settings", key))
		}
	}
	return problems
}

// server.properties keeps the broker closed, as brokerPins says.
func TestBrokerConfigKeepsTheBrokerClosed(t *testing.T) {
	text, err := os.ReadFile("server.properties")
	if err != nil {
		t.Fatalf("read server.properties: %v", err)
	}
	for _, problem := range brokerConfigProblems(string(text)) {
		t.Error(problem)
	}
}

// pinnedConfig is a config that sets each of brokerPins, and nothing else.
func pinnedConfig() string {
	var config strings.Builder
	for _, key := range slices.Sorted(maps.Keys(brokerPins)) {
		config.WriteString(key + "=" + brokerPins[key] + "\n")
	}
	return config.String()
}

// The config rule passes a config with each pin, and finds a plain-text
// listener on every address, the plain-text protocol on a listener that
// needs SCRAM, another mechanism beside SCRAM-SHA-512, a credential in a JAAS
// entry, ACLs open to all, a super user who signs in with a password,
// topics made on use, a pin set twice, and a listener's own setting.
func TestBrokerConfigRuleFindsEachProblem(t *testing.T) {
	for _, r := range []struct {
		desc, from, to string
		want           []string
	}{
		{"pinned", "", "", nil},
		{"LOCAL on every address", "CONTROLLER://127.0.0.1:9093,LOCAL://127.0.0.1:9094", "CONTROLLER://127.0.0.1:9093,LOCAL://0.0.0.0:9094",
			[]string{`listeners is "HOST://0.0.0.0:9092,`}},
		{"HOST in plain text", "HOST:SASL_PLAINTEXT", "HOST:PLAINTEXT", []string{"listener.security.protocol.map is "}},
		{"PLAIN beside SCRAM", "mechanisms=SCRAM-SHA-512", "mechanisms=SCRAM-SHA-512,PLAIN", []string{"sasl.enabled.mechanisms is "}},
		{"a credential in a JAAS entry", "host.scram-sha-512.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;",
			`host.scram-sha-512.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="x";`,
			[]string{"listener.name.host.scram-sha-512.sasl.jaas.config is "}},
		{"ACLs open to all", "found=false", "found=true", []string{"allow.everyone.if.no.acl.found is "}},
		{"a SCRAM super user", "super.users=User:ANONYMOUS", "super.users=User:ANONYMOUS;User:ingest", []string{"super.users is "}},
		{"topics made on use", "auto.create.topics.enable=false", "auto.create.topics.enable=true", []string{"auto.create.topics.enable is "}},
		{"a pin set twice", "super.users=User:ANONYMOUS\n", "super.users=User:ANONYMOUS\nsuper.users=User:ingest\n",
			[]string{`line "super.users=User:ingest" isn't a key=value setting of a key set once`}},
		{"a listener's own mechanisms", "super.users=", "listener.name.host.sasl.enabled.mechanisms=PLAIN\nsuper.users=",
			[]string{"listener.name.host.sasl.enabled.mechanisms is set,"}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			config := strings.Replace(pinnedConfig(), r.from, r.to, 1)
			if config == pinnedConfig() && r.want != nil {
				t.Fatalf("%q isn't in the pinned config", r.from)
			}
			requireProblems(t, brokerConfigProblems(config), r.want...)
		})
	}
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
