package ingest

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// opsConfigFlag is the flag naming the ops metrics' config file.
const opsConfigFlag = "ops-config"

// defaultExportInterval is the export interval when the config gives none:
// short, so a local run's charts move. The ops dashboard falls back to the same
// number.
const defaultExportInterval = 10 * time.Second

// opsConfigFile is the JSON file -ops-config names, as written. It holds no
// secret: the token stays in a file of its own, outside the repository.
type opsConfigFile struct {
	// Endpoint is the full URL exports are sent to, its path ending in
	// /v1/metrics.
	Endpoint string `json:"endpoint"`
	// InstanceID, the stack's numeric instance ID, and TokenFile, the
	// absolute path of a file holding the token, are the endpoint's basic auth
	// credentials. Both are left out for a collector with no auth.
	InstanceID string `json:"instance_id,omitempty"`
	TokenFile  string `json:"token_file,omitempty"`
	// Interval is the time between exports, as a Go duration such as 60s;
	// defaultExportInterval when left out.
	Interval string `json:"interval,omitempty"`
	// Histograms is the format of the request and database histograms:
	// "exponential", the default when left out, or "explicit", the semantic
	// conventions' bucket bounds, for a store or SQL that needs fixed buckets.
	Histograms string `json:"histograms,omitempty"`
}

// opsConfig is an ops metrics config loadOpsConfig has checked: export to
// endpoint, with headers, every interval, the histograms in their format.
type opsConfig struct {
	endpoint string
	// headers hold the Authorization header, and so the token, when the config
	// gives one; it's empty otherwise.
	headers    map[string]string
	interval   time.Duration
	histograms histogramFormat
}

// histogramFormat is the format of the ops metrics' two histograms,
// http.server.request.duration and db.client.operation.duration, as the
// config's histograms key names it.
type histogramFormat int

const (
	// exponentialHistograms, the zero value and the default, counts durations
	// in base-2 exponential buckets, which have no top bound.
	exponentialHistograms histogramFormat = iota
	// explicitHistograms keeps each instrument's own bucket bounds, the
	// semantic conventions', whose top bound is 10 s.
	explicitHistograms
)

// maxSettingsFileSize bounds the config and token files, far above what
// either holds.
const maxSettingsFileSize = 64 << 10

// utf8BOM is the UTF-8 byte order mark, which some editors write at the start
// of a text file.
const utf8BOM = "\xef\xbb\xbf"

// errNotRegularFile and errFileTooLarge are why readSettingsFile refuses a
// file.
var (
	errNotRegularFile = errors.New("not a regular file")
	errFileTooLarge   = errors.New("larger than 64 KiB")
)

// loadOpsConfig reads the config file at path, and the token file it names,
// and checks them. Its errors name the config's keys, never their values, the
// token or token_file's path. A read error for the config file itself may
// name path, which the operator typed as -ops-config.
func loadOpsConfig(path string) (opsConfig, error) {
	b, err := readSettingsFile(path)
	if err != nil {
		return opsConfig{}, fmt.Errorf("read -%s: %w", opsConfigFlag, err)
	}
	cfg, err := parseOpsConfig(b)
	if err != nil {
		return opsConfig{}, fmt.Errorf("-%s: %w", opsConfigFlag, err)
	}
	return cfg, nil
}

// parseOpsConfig decodes and checks b, a config file's content, reading the
// token file it names.
func parseOpsConfig(b []byte) (opsConfig, error) {
	f, err := decodeOpsConfigFile(b)
	if err != nil {
		return opsConfig{}, err
	}
	endpoint, err := checkOpsEndpoint(f.Endpoint)
	if err != nil {
		return opsConfig{}, err
	}
	headers, err := opsHeaders(f, endpoint)
	if err != nil {
		return opsConfig{}, err
	}
	interval, err := opsInterval(f.Interval)
	if err != nil {
		return opsConfig{}, err
	}
	histograms, err := opsHistograms(f.Histograms)
	if err != nil {
		return opsConfig{}, err
	}
	return opsConfig{endpoint: f.Endpoint, headers: headers, interval: interval, histograms: histograms}, nil
}

// decodeOpsConfigFile decodes b as one JSON object of opsConfigFile's keys
// only, so a misspelt key fails rather than leaving its setting out. A
// leading UTF-8 byte order mark, which some editors write, is skipped.
func decodeOpsConfigFile(b []byte) (opsConfigFile, error) {
	dec := json.NewDecoder(bytes.NewReader(bytes.TrimPrefix(b, []byte(utf8BOM))))
	dec.DisallowUnknownFields()
	var f opsConfigFile
	if err := dec.Decode(&f); err != nil {
		return opsConfigFile{}, fmt.Errorf("decode: %w", err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return opsConfigFile{}, errors.New("holds more than one JSON value")
	}
	return f, nil
}

// checkOpsEndpoint parses endpoint and fails unless it's an https URL, or an
// http one to a loopback address, with a host, no user, no query or fragment,
// and a path ending in /v1/metrics. The SDK would keep the environment's
// endpoint, or its default, for a URL it can't parse, sends to the path as
// given, adding nothing, and drops a query or a fragment, so the endpoint
// wouldn't be the one written. http would carry the token in cleartext, so
// it's for a local collector only, and by address, since a name could resolve
// anywhere. The errors don't quote endpoint, nor url.Parse's error, which
// does.
func checkOpsEndpoint(endpoint string) (*url.URL, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return nil, errors.New("endpoint isn't a URL")
	}
	if u.Scheme != "https" && u.Scheme != "http" {
		return nil, errors.New("endpoint needs a URL starting https:// or http://")
	}
	// The host without its port: http://:4318 would dial this machine.
	if u.Hostname() == "" {
		return nil, errors.New("endpoint names no host")
	}
	if u.User != nil {
		return nil, errors.New("endpoint mustn't hold a user: the token goes in token_file")
	}
	// From the text, since url.URL keeps no sign of an empty fragment, "#"
	// alone. Neither character can appear in a URL otherwise.
	if strings.ContainsAny(endpoint, "?#") {
		return nil, errors.New("endpoint mustn't have a query or a fragment")
	}
	if !strings.HasSuffix(u.Path, "/v1/metrics") {
		return nil, errors.New("endpoint must end in /v1/metrics")
	}
	if u.Scheme == "http" && !isLoopbackAddress(u.Hostname()) {
		return nil, errors.New("endpoint may use http only to a loopback address, such as 127.0.0.1")
	}
	return u, nil
}

// isLoopbackAddress reports whether host is a loopback IP address.
func isLoopbackAddress(host string) bool {
	addr, err := netip.ParseAddr(host)
	return err == nil && addr.IsLoopback()
}

// opsHeaders returns the headers f asks for: the Authorization header, basic
// auth built from the instance ID and the token in f's token file, or none.
// It fails on an instance ID without a token file, one that isn't a number,
// or a token that would go to endpoint over http.
func opsHeaders(f opsConfigFile, endpoint *url.URL) (map[string]string, error) {
	if f.TokenFile == "" {
		if f.InstanceID != "" {
			return nil, errors.New("instance_id and token_file go together: give both, or neither for a collector with no auth")
		}
		return map[string]string{}, nil
	}
	// Grafana Cloud's OTLP instance ID, the basic auth user, is a number:
	// https://docs.onehouse.ai/product/monitor/grafana-cloud ("The Instance ID
	// is a number, not your stack name or your email address"), and
	// https://grafana.com/docs/learning-paths/connect-agent-to-agent-observability/copy-api-url-and-instance-id/
	// ("the numeric Grafana Cloud stack ID").
	if !isDigits(f.InstanceID) {
		return nil, errors.New("instance_id must be the stack's numeric instance ID")
	}
	if endpoint.Scheme != "https" {
		return nil, errors.New("token_file needs an https endpoint: the token never goes in cleartext")
	}
	token, err := readToken(f.TokenFile)
	if err != nil {
		return nil, err
	}
	credentials := base64.StdEncoding.EncodeToString([]byte(f.InstanceID + ":" + token))
	return map[string]string{"Authorization": "Basic " + credentials}, nil
}

// isDigits reports whether s is one or more of the ASCII digits.
func isDigits(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool { return r < '0' || r > '9' })
}

// readToken returns the token in the file at path, an absolute path, without
// what editors add around it: a UTF-8 byte order mark, and blanks such as a
// final newline. It fails on a token holding anything but printable ASCII
// without spaces, as one saved as UTF-16 does. Its errors never quote the
// token or path.
func readToken(path string) (string, error) {
	if !filepath.IsAbs(path) {
		return "", errors.New("token_file must be an absolute path")
	}
	b, err := readSettingsFile(path)
	if err != nil {
		return "", fmt.Errorf("read token_file: %w", withoutPath(err))
	}
	token := strings.TrimSpace(strings.TrimPrefix(string(b), utf8BOM))
	if token == "" {
		return "", errors.New("token_file is empty")
	}
	if !isTokenText(token) {
		return "", errors.New("token_file holds characters a token can't; save it as plain text")
	}
	return token, nil
}

// isTokenText reports whether s is all printable ASCII, without spaces, as a
// token is.
func isTokenText(s string) bool {
	return !strings.ContainsFunc(s, func(r rune) bool { return r <= ' ' || r > '~' })
}

// readSettingsFile returns the content of the file at path, which must be a
// regular file, as the name resolves, symbolic links followed, of at most
// maxSettingsFileSize. It checks before it opens, since opening a FIFO waits
// for a writer and reading a console waits for a person, and checks the file
// it opened again. The first check can't stop a path swapped between it and
// the open from making the open wait, but whoever can swap the path can
// already rewrite the file. Its errors from the file system are
// *fs.PathError, which names path.
func readSettingsFile(path string) (_ []byte, err error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errNotRegularFile
	}
	//nolint:gosec // G304: the operator names the file, in -ops-config or the config, to have it read.
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	opened, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !opened.Mode().IsRegular() {
		return nil, errNotRegularFile
	}
	b, err := io.ReadAll(io.LimitReader(f, maxSettingsFileSize+1))
	if err != nil {
		return nil, err
	}
	if len(b) > maxSettingsFileSize {
		return nil, errFileTooLarge
	}
	return b, nil
}

// withoutPath returns the cause of err, a *fs.PathError, which names the path,
// so errors.Is still finds fs.ErrNotExist in it, or err itself if it's of any
// other type.
func withoutPath(err error) error {
	if pathErr, ok := errors.AsType[*fs.PathError](err); ok {
		return pathErr.Err
	}
	return err
}

// opsInterval parses interval, a Go duration, or gives defaultExportInterval
// for "". It fails on one of 0 or less.
func opsInterval(interval string) (time.Duration, error) {
	if interval == "" {
		return defaultExportInterval, nil
	}
	d, err := time.ParseDuration(interval)
	if err != nil {
		return 0, errors.New("interval isn't a duration, such as 60s")
	}
	if d <= 0 {
		return 0, errors.New("interval must be above 0")
	}
	return d, nil
}

// opsHistograms returns the format histograms names: exponentialHistograms
// for "exponential", or for "", as when the key is left out, and
// explicitHistograms for "explicit". It fails on any other value, naming the
// values it takes, never the one given.
func opsHistograms(histograms string) (histogramFormat, error) {
	switch histograms {
	case "", "exponential":
		return exponentialHistograms, nil
	case "explicit":
		return explicitHistograms, nil
	}
	return 0, errors.New(`histograms must be "exponential", the default, or "explicit"`)
}
