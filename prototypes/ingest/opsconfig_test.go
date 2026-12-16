package ingest

import (
	"encoding/base64"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// checkOpsEndpoint takes https to any host and http to a loopback address,
// each with the full metrics path.
func TestCheckOpsEndpointTakesHTTPSAndLoopbackHTTP(t *testing.T) {
	for _, endpoint := range []string{
		"https://otlp-gateway-prod-REGION.grafana.net/otlp/v1/metrics",
		"https://otlp.example:4318/v1/metrics",
		"http://127.0.0.1:4318/v1/metrics",
		"http://[::1]:4318/v1/metrics",
	} {
		if _, err := checkOpsEndpoint(endpoint); err != nil {
			t.Errorf("checkOpsEndpoint(%q) = %v, want nil", endpoint, err)
		}
	}
}

// The example config holds only the keys the service reads, with an endpoint
// and an interval it takes, longer than the default, since the example sends to
// Grafana Cloud. Its instance ID is a placeholder the service refuses, so a copy
// left unfilled won't start, and says which key to fill in.
func TestTheExampleOpsConfigHoldsOnlyKnownKeys(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "ops-metrics.example.json"))
	if err != nil {
		t.Fatalf("read the example: %v", err)
	}
	f, err := decodeOpsConfigFile(b)
	if err != nil {
		t.Fatalf("decode the example: %v", err)
	}
	if _, err := checkOpsEndpoint(f.Endpoint); err != nil {
		t.Errorf("the example's endpoint: %v", err)
	}
	if got, err := opsInterval(f.Interval); err != nil || got <= defaultExportInterval {
		t.Errorf("the example's interval = %v, %v; want one over the default, %v", got, err, defaultExportInterval)
	}
	if f.TokenFile == "" {
		t.Errorf("the example leaves out token_file: %+v", f)
	}
	const want = "instance_id must be the stack's numeric instance ID"
	if _, err := parseOpsConfig(b); err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("parseOpsConfig(the example) = %v, want the placeholder refused: %q", err, want)
	}
}

// collectorEndpoint is the Collector's OTLP/HTTP receiver, as compose.yaml
// publishes it and collector/ops-metrics.json names it.
const collectorEndpoint = "http://127.0.0.1:4318/v1/metrics"

// The Collector example's ops config, which prototypes/README.md runs the
// service with, loads as the service loads -ops-config: it exports to the
// Collector's receiver, at the port compose.yaml publishes, with no token,
// every defaultExportInterval, with explicit histograms, which the Collector
// passes on to ClickHouse unconverted.
func TestTheCollectorOpsConfigExportsToTheCollector(t *testing.T) {
	cfg, err := loadOpsConfig(filepath.Join("..", "collector", "ops-metrics.json"))
	if err != nil {
		t.Fatalf("loadOpsConfig(the Collector's ops config): %v", err)
	}
	explicit := cfg.histograms == explicitHistograms
	if cfg.endpoint != collectorEndpoint || len(cfg.headers) != 0 || cfg.interval != defaultExportInterval || !explicit {
		t.Errorf("the Collector's ops config exports to %s, with %d headers, every %v, explicit histograms %t; want %s, with none, every %v, explicit histograms true",
			cfg.endpoint, len(cfg.headers), cfg.interval, explicit, collectorEndpoint, defaultExportInterval)
	}
}

// prometheusOTLPEndpoint is the local Prometheus's OTLP receiver, as
// compose.yaml publishes it and prometheusOpsConfig names it.
const prometheusOTLPEndpoint = "http://127.0.0.1:9090/api/v1/otlp/v1/metrics"

// prometheusOpsConfig is the local Prometheus's ops config, by its path from
// this package's folder.
const prometheusOpsConfig = "../prometheus/ops-metrics.json"

// The local Prometheus's ops config, which is in git and which
// prototypes/README.md runs the service with, holds the receiver's endpoint,
// over http to the loopback address, and nothing else: no token, no instance
// ID, no token file and no other key, so a copy committed with a credential
// fails here. It loads as the service loads -ops-config, with no token.
func TestThePrometheusOpsConfigHoldsOnlyTheLoopbackEndpoint(t *testing.T) {
	b, err := os.ReadFile(prometheusOpsConfig)
	if err != nil {
		t.Fatalf("read the local Prometheus's ops config: %v", err)
	}
	// Strict, so a key the service doesn't know, such as a token, fails too.
	f, err := decodeOpsConfigFile(b)
	if err != nil {
		t.Fatalf("decode the local Prometheus's ops config: %v", err)
	}
	if want := (opsConfigFile{Endpoint: prometheusOTLPEndpoint}); f != want {
		t.Errorf("the local Prometheus's ops config holds %+v, want only the endpoint %s", f, prometheusOTLPEndpoint)
	}
	cfg, err := loadOpsConfig(prometheusOpsConfig)
	if err != nil {
		t.Fatalf("loadOpsConfig(the local Prometheus's ops config): %v", err)
	}
	if len(cfg.headers) != 0 {
		t.Errorf("the local Prometheus's ops config sends %d headers, want none", len(cfg.headers))
	}
}

// readToken takes the token as editors and shells save it: with a final
// newline, CRLF or not, blanks around it, or a UTF-8 byte order mark.
func TestReadTokenTakesWhatEditorsAdd(t *testing.T) {
	for _, r := range []struct{ desc, content string }{
		{"the token alone", fakeToken},
		{"a final newline", fakeToken + "\n"},
		{"a final CRLF", fakeToken + "\r\n"},
		{"blanks around it", " \t" + fakeToken + " \r\n"},
		{"a UTF-8 byte order mark", "\xef\xbb\xbf" + fakeToken + "\r\n"},
	} {
		got, err := readToken(writeFile(t, "metrics-write.token", r.content))
		if err != nil || got != fakeToken {
			t.Errorf("readToken(%s) = %q, %v; want the token", r.desc, got, err)
		}
	}
}

// A token file that can't be read is refused with an error that keeps its
// cause, so a missing file is still fs.ErrNotExist, but not its path.
func TestReadTokenDoesntQuoteThePath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.token")
	_, err := readToken(path)
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("readToken(a missing file) = %v, want fs.ErrNotExist", err)
	}
	if err != nil && strings.Contains(err.Error(), filepath.Dir(path)) {
		t.Errorf("readToken(a missing file) = %v, which quotes the path", err)
	}
}

// A config of exactly 64 KiB, the limit, is read whole.
func TestLoadOpsConfigTakesAFileOfExactly64KiB(t *testing.T) {
	const endpoint = "http://127.0.0.1:4318/v1/metrics"
	cfg := `{"endpoint": "` + endpoint + `"}`
	path := writeFile(t, "ops-metrics.json", cfg+strings.Repeat(" ", maxSettingsFileSize-len(cfg)))
	got, err := loadOpsConfig(path)
	if err != nil || got.endpoint != endpoint {
		t.Errorf("loadOpsConfig(64 KiB) = %+v, %v; want endpoint %s", got, err, endpoint)
	}
}

// A config saved with a UTF-8 byte order mark, as some editors save it, is
// read as if it had none.
func TestLoadOpsConfigSkipsAByteOrderMark(t *testing.T) {
	const endpoint = "http://127.0.0.1:4318/v1/metrics"
	path := writeFile(t, "ops-metrics.json", "\xef\xbb\xbf"+`{"endpoint": "`+endpoint+`"}`)
	got, err := loadOpsConfig(path)
	if err != nil || got.endpoint != endpoint {
		t.Errorf("loadOpsConfig(with a BOM) = %+v, %v; want endpoint %s", got, err, endpoint)
	}
}

// The histograms key gives exponential histograms when it's left out, empty,
// as omitempty leaves it, or exponential, and explicit ones when it's
// explicit. TestRunRefusesAnUnusableOpsConfigBeforeListening has the values
// it refuses.
func TestParseOpsConfigReadsTheHistogramsKey(t *testing.T) {
	const endpoint = `"endpoint": "http://127.0.0.1:4318/v1/metrics"`
	for _, r := range []struct {
		desc, config string
		want         histogramFormat
	}{
		{"left out", `{` + endpoint + `}`, exponentialHistograms},
		{"empty", `{` + endpoint + `, "histograms": ""}`, exponentialHistograms},
		{"exponential", `{` + endpoint + `, "histograms": "exponential"}`, exponentialHistograms},
		{"explicit", `{` + endpoint + `, "histograms": "explicit"}`, explicitHistograms},
	} {
		if got, err := parseOpsConfig([]byte(r.config)); err != nil || got.histograms != r.want {
			t.Errorf("parseOpsConfig(histograms %s) = %v, %v; want format %v", r.desc, got.histograms, err, r.want)
		}
	}
}

// opsHeaders takes an instance ID of ASCII digits only, and builds basic auth
// from it and the token.
func TestOpsHeadersTakesOnlyANumericInstanceID(t *testing.T) {
	endpoint, err := checkOpsEndpoint("https://otlp.example/v1/metrics")
	if err != nil {
		t.Fatalf("checkOpsEndpoint: %v", err)
	}
	token := writeFile(t, "metrics-write.token", fakeToken)
	headers, err := opsHeaders(opsConfigFile{InstanceID: "0123456789", TokenFile: token}, endpoint)
	want := "Basic " + base64.StdEncoding.EncodeToString([]byte("0123456789:"+fakeToken))
	if err != nil || headers["Authorization"] != want {
		t.Errorf("opsHeaders(0123456789) = %v, %v; want Authorization %q", headers, err, want)
	}
	// A colon would end basic auth's user early; Arabic-Indic digits aren't
	// ASCII ones.
	for _, id := range []string{"12:34", "\xd9\xa1\xd9\xa2\xd9\xa3", "1/2"} {
		_, err := opsHeaders(opsConfigFile{InstanceID: id, TokenFile: token}, endpoint)
		if err == nil || err.Error() != "instance_id must be the stack's numeric instance ID" {
			t.Errorf("opsHeaders(instance_id %q) = %v, want it refused as not numeric", id, err)
		}
	}
}

// A token is printable ASCII without spaces: '!' and '~', its ends, are in,
// and a letter outside ASCII or a DEL is out.
func TestIsTokenTextTakesPrintableASCIIOnly(t *testing.T) {
	for _, r := range []struct {
		desc, token string
		want        bool
	}{
		{"'!'", "!", true},
		{"'~'", "~", true},
		{"the fake token", fakeToken, true},
		{"an o with an umlaut", "test-only-n\xc3\xb6t-a-token", false},
		{"a DEL", "test-only\x7fnot-a-token", false},
	} {
		if got := isTokenText(r.token); got != r.want {
			t.Errorf("isTokenText(%s) = %t, want %t", r.desc, got, r.want)
		}
	}
}
