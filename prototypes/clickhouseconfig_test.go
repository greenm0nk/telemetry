package prototypes

import (
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// clickhouseConfigDir is the folder ClickHouse's server reads its config
// from, config.d and users.d among it, and clickhouseClientDir the one a
// clickhouse client in its container does. A file there can change any
// setting, so clickhouse mounts nothing there but clickhouseConfigs' files.
const (
	clickhouseConfigDir = "/etc/clickhouse-server"
	clickhouseClientDir = "/etc/clickhouse-client"
)

// deadLetterSettings are the settings deadLetterConfig's file holds, as
// configReader reads them: the dead letter queue's table, its partitions, a
// TTL of 30 days and its flush interval, and nothing else.
var deadLetterSettings = []string{
	"clickhouse/dead_letter_queue/database=system",
	"clickhouse/dead_letter_queue/table=dead_letter_queue",
	"clickhouse/dead_letter_queue/partition_by=toYYYYMM(event_date)",
	"clickhouse/dead_letter_queue/ttl=event_date + INTERVAL 30 DAY DELETE",
	"clickhouse/dead_letter_queue/flush_interval_milliseconds=7500",
	"clickhouse/dead_letter_queue=",
	"clickhouse=",
}

// kafkaStatisticsSettings are the settings kafkaStatisticsConfig's file
// holds: librdkafka's statistics every 3 s for each Kafka table's consumer,
// which the pipeline dashboard reads its lag from, and nothing else.
var kafkaStatisticsSettings = []string{
	"clickhouse/kafka/statistics_interval_ms=3000",
	"clickhouse/kafka=",
	"clickhouse=",
}

// listenSettings are the settings listenConfig's file holds: the loopback
// address, for every port that names no address of its own, and nothing else.
var listenSettings = []string{
	"clickhouse/listen_host=127.0.0.1",
	"clickhouse=",
}

// tlsSettings are the settings tlsConfig's file holds: each port that speaks
// without TLS to more than the loopback removed; the native protocol in TLS,
// on port 9440 of every address, the one port that names an address, over a
// layer with no port of its own; the server's certificate and key, from its
// own folder of the secrets volume; and each version before TLS 1.2 refused;
// and nothing else.
var tlsSettings = []string{
	"clickhouse/tcp_port" + removed + "=",
	"clickhouse/mysql_port" + removed + "=",
	"clickhouse/postgresql_port" + removed + "=",
	"clickhouse/interserver_http_port" + removed + "=",
	"clickhouse/protocols/native/type=tcp",
	"clickhouse/protocols/native=",
	"clickhouse/protocols/native_tls/type=tls",
	"clickhouse/protocols/native_tls/impl=native",
	"clickhouse/protocols/native_tls/host=0.0.0.0",
	"clickhouse/protocols/native_tls/port=9440",
	"clickhouse/protocols/native_tls=",
	"clickhouse/protocols=",
	"clickhouse/openSSL/server/certificateFile=/run/secrets/tls.pem",
	"clickhouse/openSSL/server/privateKeyFile=/run/secrets/tls.pem",
	"clickhouse/openSSL/server/disableProtocols=sslv2,sslv3,tlsv1,tlsv1_1",
	"clickhouse/openSSL/server=",
	"clickhouse/openSSL=",
	"clickhouse=",
}

// clientTLSSettings are the settings clientTLSConfig's file holds: TLS, on
// the one port ClickHouse opens, the local CA alone trusted, the certificate
// checked, and checked to be for the host dialed, which is what
// extendedVerification does, and each version before TLS 1.2 refused; and
// nothing else.
var clientTLSSettings = []string{
	"config/secure=1",
	"config/port=9440",
	"config/openSSL/client/caConfig=/run/secrets/ca.crt",
	"config/openSSL/client/loadDefaultCAFile=false",
	"config/openSSL/client/verificationMode=strict",
	"config/openSSL/client/extendedVerification=true",
	"config/openSSL/client/disableProtocols=sslv2,sslv3,tlsv1,tlsv1_1",
	"config/openSSL/client=",
	"config/openSSL=",
	"config=",
}

// clickhouseConfig is a config file compose.yaml binds for ClickHouse's
// server, or for the clients in its container: its bind, the settings it must
// hold, as configReader reads them, by their variable's name, and what it
// configures, for a problem.
type clickhouseConfig struct {
	bound        boundFile
	settingsName string
	settings     []string
	configures   string
}

// The config files clickhouse may mount in clickhouseConfigDir and
// clickhouseClientDir, each held to its settings.
var (
	deadLetterServerConfig      = clickhouseConfig{deadLetterConfig, "deadLetterSettings", deadLetterSettings, "ClickHouse's dead letter queue"}
	kafkaStatisticsServerConfig = clickhouseConfig{kafkaStatisticsConfig, "kafkaStatisticsSettings", kafkaStatisticsSettings,
		"how often each Kafka consumer reports its statistics"}
	listenServerConfig = clickhouseConfig{listenConfig, "listenSettings", listenSettings, "ClickHouse to listen on the loopback"}
	tlsServerConfig    = clickhouseConfig{tlsConfig, "tlsSettings", tlsSettings, "ClickHouse's one port in TLS, and none without"}
	tlsClientConfig    = clickhouseConfig{clientTLSConfig, "clientTLSSettings", clientTLSSettings, "how a client checks ClickHouse's certificate"}
	clickhouseConfigs  = []clickhouseConfig{deadLetterServerConfig, kafkaStatisticsServerConfig, listenServerConfig, tlsServerConfig, tlsClientConfig}
)

// removed ends the name of an element that remove="1" marks, in a setting's
// path: ClickHouse then drops the setting its own config gives. No element's
// name can hold a bracket, so no path reads as both.
const removed = "[removed]"

// configReader reads a ClickHouse XML config, a token at a time: each
// element, as it ends, as a setting, its path from the root, then = and its
// text, trimmed, with removed after the name of one that remove="1" alone
// marks; and a problem for what could set a value the settings don't show:
// any other attribute, such as from_env or incl, a directive, which can
// define entities, a processing instruction but the XML declaration, and text
// beside an element. Comments are passed over.
type configReader struct {
	path     []string
	text     strings.Builder
	settings []string
	problems []string
}

// take reads tok, the config's next token.
func (r *configReader) take(tok xml.Token) {
	switch tok := tok.(type) {
	case xml.StartElement:
		r.start(tok)
	case xml.CharData:
		r.text.Write(tok)
	case xml.EndElement:
		r.settings = append(r.settings, strings.Join(r.path, "/")+"="+strings.TrimSpace(r.text.String()))
		r.text.Reset()
		r.path = r.path[:len(r.path)-1]
	case xml.Directive:
		r.problems = append(r.problems, "a directive, such as a DOCTYPE, which can define entities")
	case xml.ProcInst:
		if tok.Target != "xml" {
			r.problems = append(r.problems, "a processing instruction "+tok.Target)
		}
	}
}

// start reads tok, an element's start.
func (r *configReader) start(tok xml.StartElement) {
	name, attributes := tok.Name.Local, tok.Attr
	if slices.Equal(attributes, []xml.Attr{{Name: xml.Name{Local: "remove"}, Value: "1"}}) {
		name, attributes = name+removed, nil
	}
	r.path = append(r.path, name)
	at := strings.Join(r.path, "/")
	if strings.TrimSpace(r.text.String()) != "" {
		r.problems = append(r.problems, "text beside the element "+at)
	}
	r.text.Reset()
	if len(attributes) > 0 || tok.Name.Space != "" {
		r.problems = append(r.problems, "an attribute or a namespace on "+at)
	}
}

// readClickHouseConfig returns text's settings and problems, as configReader
// reads them, with a problem if text isn't well-formed XML.
func readClickHouseConfig(text string) (settings, problems []string) {
	var r configReader
	d := xml.NewDecoder(strings.NewReader(text))
	for {
		tok, err := d.Token()
		if errors.Is(err, io.EOF) {
			return r.settings, r.problems
		}
		if err != nil {
			return r.settings, append(r.problems, "XML that isn't well-formed")
		}
		r.take(tok)
	}
}

// settingPaths returns each of settings' paths, without its value.
func settingPaths(settings []string) []string {
	paths := make([]string, len(settings))
	for i, setting := range settings {
		paths[i], _, _ = strings.Cut(setting, "=")
	}
	return paths
}

// clickhouseConfigProblems returns what's wrong with text, the file name, as
// c: a problem for each of configReader's, then one unless it holds exactly
// c's settings, in that order. A problem names paths, never a value, which a
// config can hold a credential in.
func clickhouseConfigProblems(c clickhouseConfig, name, text string) []string {
	settings, found := readClickHouseConfig(text)
	var problems []string
	for _, problem := range found {
		problems = append(problems, fmt.Sprintf("%s holds %s, want none, so the file sets only what it shows", name, problem))
	}
	if !slices.Equal(settings, c.settings) {
		problems = append(problems, fmt.Sprintf("%s holds settings at %q, want exactly %s, values and all, so it configures %s and nothing else",
			name, settingPaths(settings), c.settingsName, c.configures))
	}
	return problems
}

// Each config compose.yaml binds for ClickHouse's server or its client
// configures what it's for and nothing else: the dead letter queue's, that
// queue; the Kafka statistics', the interval the pipeline dashboard's lag
// needs; the listen config, the loopback; the server's TLS config, its one
// port in TLS and none without; and the client's, how it dials that port.
func TestClickHouseConfigsHoldOnlyTheirSettings(t *testing.T) {
	for _, c := range clickhouseConfigs {
		for _, problem := range clickhouseConfigProblems(c, c.bound.file, readFile(t, filepath.FromSlash(c.bound.file))) {
			t.Error(problem)
		}
	}
}

// pinnedDeadLetterConfig is the dead letter queue's config, as it must be.
const pinnedDeadLetterConfig = `<!-- A comment. -->
<clickhouse>
    <dead_letter_queue>
        <database>system</database>
        <table>dead_letter_queue</table>
        <partition_by>toYYYYMM(event_date)</partition_by>
        <ttl>event_date + INTERVAL 30 DAY DELETE</ttl>
        <flush_interval_milliseconds>7500</flush_interval_milliseconds>
    </dead_letter_queue>
</clickhouse>
`

// The dead letter config rule passes the config as it must be, with or
// without an XML declaration, and finds another setting beside the queue, an
// include, a value read from the environment, a changed TTL, the TTL removed,
// removed as ClickHouse doesn't read it or beside another attribute, a
// DOCTYPE, text beside an element and XML that isn't well-formed, never
// quoting a value.
func TestDeadLetterConfigRuleFindsEachProblem(t *testing.T) {
	const settingsAt = `x.xml holds settings at [`
	for _, r := range []struct {
		desc, from, to string
		want           []string
	}{
		{"as it must be", "", "", nil},
		{"with an XML declaration", "<!-- A comment. -->", `<?xml version="1.0"?>`, nil},
		{"another setting", "</clickhouse>", "<logger><level>trace</level></logger></clickhouse>", []string{settingsAt}},
		{"an include", "<clickhouse>", "<clickhouse><include_from>/run/secrets/x.xml</include_from>", []string{settingsAt}},
		{"a value from the environment", "<ttl>event_date + INTERVAL 30 DAY DELETE</ttl>", `<ttl from_env="DLQ_TTL"/>`,
			[]string{"x.xml holds an attribute or a namespace on clickhouse/dead_letter_queue/ttl,", settingsAt}},
		{"a changed TTL", "30 DAY", "3650 DAY", []string{settingsAt}},
		{"the TTL removed", "<ttl>", `<ttl remove="1">`, []string{settingsAt}},
		{"the TTL removed another way", "<ttl>", `<ttl remove="true">`, []string{"x.xml holds an attribute or a namespace on clickhouse/dead_letter_queue/ttl,"}},
		{"the TTL removed beside another attribute", "<ttl>", `<ttl remove="1" from_env="DLQ_TTL">`,
			[]string{"x.xml holds an attribute or a namespace on clickhouse/dead_letter_queue/ttl,"}},
		{"a DOCTYPE", "<!-- A comment. -->", `<!DOCTYPE clickhouse [<!ENTITY t "3650">]>`, []string{"x.xml holds a directive,"}},
		{"text beside an element", "<dead_letter_queue>", "<dead_letter_queue>stray", []string{"x.xml holds text beside the element clickhouse/dead_letter_queue/database,"}},
		{"not well-formed", "</clickhouse>", "", []string{"x.xml holds XML that isn't well-formed,", settingsAt}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			text := strings.Replace(pinnedDeadLetterConfig, r.from, r.to, 1)
			if text == pinnedDeadLetterConfig && r.from != "" {
				t.Fatalf("%q isn't in the pinned config", r.from)
			}
			problems := clickhouseConfigProblems(deadLetterServerConfig, "x.xml", text)
			requireProblems(t, problems, r.want...)
			requireUnquoted(t, problems, "trace", "/run/secrets", "DLQ_TTL", "3650", "stray")
		})
	}
}

// pinnedKafkaStatisticsConfig is the Kafka statistics' config, as it must be.
const pinnedKafkaStatisticsConfig = `<!-- A comment. -->
<clickhouse>
    <kafka>
        <statistics_interval_ms>3000</statistics_interval_ms>
    </kafka>
</clickhouse>
`

// The Kafka statistics config rule passes the config as it must be, and
// finds statistics turned off, another interval, another Kafka setting beside
// it, and a value read from the environment, never quoting a value.
func TestKafkaStatisticsConfigRuleFindsEachProblem(t *testing.T) {
	const settingsAt = `x.xml holds settings at [`
	for _, r := range []struct {
		desc, from, to string
		want           []string
	}{
		{"as it must be", "", "", nil},
		{"statistics off", ">3000<", ">0<", []string{settingsAt}},
		{"another interval", ">3000<", ">60000<", []string{settingsAt}},
		{"another Kafka setting", "</kafka>", "<debug>cgrp</debug></kafka>", []string{settingsAt}},
		{"a value from the environment", "<statistics_interval_ms>3000</statistics_interval_ms>", `<statistics_interval_ms from_env="KAFKA_STATS"/>`,
			[]string{"x.xml holds an attribute or a namespace on clickhouse/kafka/statistics_interval_ms,", settingsAt}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			text := strings.Replace(pinnedKafkaStatisticsConfig, r.from, r.to, 1)
			if text == pinnedKafkaStatisticsConfig && r.from != "" {
				t.Fatalf("%q isn't in the pinned config", r.from)
			}
			problems := clickhouseConfigProblems(kafkaStatisticsServerConfig, "x.xml", text)
			requireProblems(t, problems, r.want...)
			requireUnquoted(t, problems, "60000", "cgrp", "KAFKA_STATS")
		})
	}
}

// The listen and TLS config rules pass the files as they are, and find, never
// quoting a value: in the listen config, every address in the loopback's
// place, or beside it; in the server's, a port without TLS left in, emptied
// rather than removed, or opened on the layer under the TLS one, HTTP opened
// beside it, the TLS layer without TLS, another certificate, and TLS 1.1 taken;
// and in the client's, TLS turned off, the port that had none, the check
// relaxed, the check of the host left out, the image's own CAs trusted too,
// certificates taken without asking, and TLS 1.1 taken.
func TestTLSConfigRulesFindEachProblem(t *testing.T) {
	for _, r := range []struct {
		desc, from, to string
		config         clickhouseConfig
	}{
		{"every address", ">127.0.0.1<", ">0.0.0.0<", listenServerConfig},
		{"every address too", "</listen_host>", "</listen_host><listen_host>::</listen_host>", listenServerConfig},
		{"the port without TLS kept", `<tcp_port remove="1"/>`, "", tlsServerConfig},
		{"the port without TLS emptied", `<tcp_port remove="1"/>`, "<tcp_port/>", tlsServerConfig},
		{"MySQL's port kept", `<mysql_port remove="1"/>`, "", tlsServerConfig},
		{"a port on the layer under TLS", "<type>tcp</type>", "<type>tcp</type><port>9000</port>", tlsServerConfig},
		{"HTTP beside it", "<protocols>", "<protocols><web><type>http</type><host>0.0.0.0</host><port>8123</port></web>", tlsServerConfig},
		{"no TLS layer", "<type>tls</type>", "<type>tcp</type>", tlsServerConfig},
		{"another certificate", "<certificateFile>/run/secrets/tls.pem", "<certificateFile>/etc/clickhouse-server/server.crt", tlsServerConfig},
		{"TLS 1.1 taken", ",tlsv1_1<", "<", tlsServerConfig},
		{"TLS off", "<secure>1</secure>", "<secure>0</secure>", tlsClientConfig},
		{"the port without TLS dialed", "<port>9440</port>", "<port>9000</port>", tlsClientConfig},
		{"the check relaxed", ">strict<", ">none<", tlsClientConfig},
		{"the host unchecked", "<extendedVerification>true</extendedVerification>", "", tlsClientConfig},
		{"the image's CAs too", "<loadDefaultCAFile>false", "<loadDefaultCAFile>true", tlsClientConfig},
		{"any certificate taken", "</client>", "<invalidCertificateHandler><name>AcceptCertificateHandler</name></invalidCertificateHandler></client>", tlsClientConfig},
		{"TLS 1.1 taken by the client", ",tlsv1_1<", "<", tlsClientConfig},
	} {
		t.Run(r.desc, func(t *testing.T) {
			file := readFile(t, filepath.FromSlash(r.config.bound.file))
			requireProblems(t, clickhouseConfigProblems(r.config, "x.xml", file))
			text := strings.Replace(file, r.from, r.to, 1)
			if text == file {
				t.Fatalf("%q isn't in %s", r.from, r.config.bound.file)
			}
			problems := clickhouseConfigProblems(r.config, "x.xml", text)
			requireProblems(t, problems, "x.xml holds settings at [")
			requireUnquoted(t, problems, "0.0.0.0", "::", "9000", "8123", "server.crt", "none<", "AcceptCertificateHandler", "sslv3")
		})
	}
}

// clickhouseHealthCheck is clickhouse's health check's test: healthy once the
// container's first process is the server, and the service's own name takes a
// connection on its port. On a new volume, the image runs initdb/ under a
// temporary server, which answers on that port too, since the port names its
// own address; but the first process is then still the image's entrypoint,
// which the real server replaces once initdb/02-users.sh has made
// kafka_setup, which kafka-setup signs in as.
var clickhouseHealthCheck = composeStrings{"CMD", "bash", "-c", "grep -q '^clickhouse' /proc/1/comm && exec 3<>/dev/tcp/" + clickhouseService + "/9440"}

// clickhouseHealthProblems returns a problem unless s, the clickhouse
// service, sets its health check's test to exactly clickhouseHealthCheck: one
// that only dials would pass under the temporary server, and let kafka-setup
// start before kafka_setup is made. A problem quotes the one value it wants,
// never what s sets.
func clickhouseHealthProblems(s composeService) []string {
	if slices.Equal(s.Healthcheck.Test, clickhouseHealthCheck) {
		return nil
	}
	return []string{fmt.Sprintf("service %s doesn't set its health check's test to exactly %q, want exactly that, so it's healthy only once its real server takes connections on its network address, after initdb/ has run, and kafka-setup waits for initdb/02-users.sh to make kafka_setup",
		clickhouseService, clickhouseHealthCheck)}
}

// The ClickHouse health rule passes the health check as compose.yaml sets it,
// and finds one that only dials, which the temporary server initdb/ runs
// under answers, one that only looks at the first process, one dialing the
// port without TLS, which nothing answers, and none at all, never quoting
// what clickhouse sets.
func TestClickHouseHealthRuleFindsEachProblem(t *testing.T) {
	const test = `"healthcheck": {"test": ["CMD", "bash", "-c", "%s"]}`
	const process, dial = "grep -q '^clickhouse' /proc/1/comm", "exec 3<>/dev/tcp/clickhouse/"
	const badHealth = "service clickhouse doesn't set its health check's test to exactly "
	for _, r := range []struct {
		desc, service string
		want          []string
	}{
		{"as compose.yaml sets it", fmt.Sprintf(test, process+" && "+dial+"9440"), nil},
		{"only a dial", fmt.Sprintf(test, dial+"9440"), []string{badHealth}},
		{"only the process", fmt.Sprintf(test, process), []string{badHealth}},
		{"the port without TLS", fmt.Sprintf(test, process+" && "+dial+"9000"), []string{badHealth}},
		{"no health check", "", []string{badHealth}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			model := decodeModel(t, []byte(`{"services": {"clickhouse": {`+r.service+`}}}`))
			problems := clickhouseHealthProblems(model.Services[clickhouseService])
			requireProblems(t, problems, r.want...)
			requireUnquoted(t, problems, "9000")
		})
	}
}

// clickhousePort is the one port clickhouse publishes: the native protocol in
// TLS, on this machine's loopback alone.
var clickhousePort = composePort{HostIP: "127.0.0.1", Published: "9440", Target: 9440}

// clickhousePortProblems returns a problem unless s, the clickhouse service,
// publishes clickhousePort and nothing else, so no port a setting left open
// without TLS reaches the host.
func clickhousePortProblems(s composeService) []string {
	if slices.Equal(s.Ports, []composePort{clickhousePort}) {
		return nil
	}
	return []string{fmt.Sprintf("service %s publishes %+v, want %+v alone, the port it serves in TLS", clickhouseService, s.Ports, clickhousePort)}
}

// The ClickHouse port rule passes the port in TLS alone, and finds the port
// without it, HTTP's beside it, the port on every address, the port under
// another number on the host, which no README names, and none at all.
func TestClickHousePortRuleFindsEachProblem(t *testing.T) {
	const tls = `{"host_ip": "127.0.0.1", "published": "9440", "target": 9440}`
	for _, r := range []struct {
		desc, ports string
		passes      bool
	}{
		{"the port in TLS", tls, true},
		{"the port without", strings.ReplaceAll(tls, "9440", "9000"), false},
		{"HTTP's beside it", tls + ", " + strings.ReplaceAll(tls, "9440", "8123"), false},
		{"on every address", strings.Replace(tls, `"host_ip": "127.0.0.1", `, "", 1), false},
		{"another number on the host", strings.Replace(tls, `"9440"`, `"9000"`, 1), false},
		{"none", "", false},
	} {
		t.Run(r.desc, func(t *testing.T) {
			model := decodeModel(t, []byte(`{"services": {"clickhouse": {"ports": [`+r.ports+`]}}}`))
			var want []string
			if !r.passes {
				want = []string{"service clickhouse publishes ["}
			}
			requireProblems(t, clickhousePortProblems(model.Services[clickhouseService]), want...)
		})
	}
}

// configMountProblem returns the problem with v, a mount of clickhouse, or ""
// if there's none: a mount in or over clickhouseConfigDir or
// clickhouseClientDir but at one of clickhouseConfigs' targets, which
// boundFileProblems holds to its file.
func configMountProblem(v composeServiceVolume) string {
	dirs := []string{clickhouseConfigDir, clickhouseClientDir}
	at := slices.IndexFunc(dirs, func(dir string) bool { return holds(dir, v.Target) || holds(v.Target, dir) })
	if at < 0 || slices.ContainsFunc(clickhouseConfigs, func(c clickhouseConfig) bool { return v.Target == c.bound.target }) {
		return ""
	}
	targets := make([]string, len(clickhouseConfigs))
	for i, c := range clickhouseConfigs {
		targets[i] = c.bound.target
	}
	return fmt.Sprintf("service %s mounts a %s at %s, in or over %s, a config folder of its server's or its client's, want nothing there but %q, which the rules hold to their settings",
		clickhouseService, v.Type, v.Target, dirs[at], targets)
}

// clickhouseConfigMountProblems returns configMountProblem's problem with
// each of clickhouse's mounts in model.
func clickhouseConfigMountProblems(model composeModel) []string {
	var problems []string
	for _, v := range model.Services[clickhouseService].Volumes {
		if problem := configMountProblem(v); problem != "" {
			problems = append(problems, problem)
		}
	}
	return problems
}

// The config mount rule passes each of clickhouseConfigs' binds and mounts
// elsewhere, and finds a bind into users.d, a bind of the whole config
// folder, a client's config beside its own, and a volume over /etc.
func TestClickHouseConfigMountRuleFindsEachProblem(t *testing.T) {
	binds := strings.Join([]string{deadLetterBind, kafkaStatisticsBind, listenBind, tlsBind, clientTLSBind, requireAdminBind}, ", ")
	model := decodeModel(t, []byte(`{"services": {"clickhouse": {"volumes": [`+binds+`,
	{"type": "volume", "source": "clickhouse-data", "target": "/var/lib/clickhouse"},
	{"type": "bind", "source": "/p/prototypes/clickhouse/initdb/x.xml", "target": "/etc/clickhouse-server/users.d/x.xml", "read_only": true},
	{"type": "bind", "source": "/p/prototypes/clickhouse", "target": "/etc/clickhouse-server", "read_only": true},
	{"type": "bind", "source": "/p/prototypes/clickhouse/client/x.xml", "target": "/etc/clickhouse-client/config.d/x.xml", "read_only": true},
	{"type": "volume", "source": "clickhouse-data", "target": "/etc"}]}}}`))
	requireProblems(t, clickhouseConfigMountProblems(model),
		"service clickhouse mounts a bind at /etc/clickhouse-server/users.d/x.xml, in or over /etc/clickhouse-server,",
		"service clickhouse mounts a bind at /etc/clickhouse-server, in or over",
		"service clickhouse mounts a bind at /etc/clickhouse-client/config.d/x.xml, in or over /etc/clickhouse-client,",
		"service clickhouse mounts a volume at /etc, in or over",
	)
}
