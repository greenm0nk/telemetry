package prototypes

import (
	"encoding/json"
	"fmt"
	"maps"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// googleOverlayFile is the optional Google sign-in overlay, in this package's
// folder, which each command that uses it names after composeFile.
const googleOverlayFile = "compose.google.yaml"

// googleSettings are the settings googleOverlayFile sets on the shared
// service, each with its value as Compose's model holds it, $$ and all: the
// eight GF_AUTH_GOOGLE_* names and the session cookie's own name, the only
// names it may add, and the one it may change, the session cookie's SameSite,
// to lax, never none or strict, which compose.yaml alone keeps. The cookie's
// own name keeps Grafana without the overlay from reading that Lax cookie.
// Each is pinned exactly, so neither Compose file
// holds a client's id, its secret or an email: Grafana reads the three from
// files that make-secrets.sh's set writes in its own folder of the secrets
// volume, through $__file{}. Left out, so at Grafana's defaults, are
// auth_url, token_url, api_url and jwk_set_url, Google's own addresses, and
// validate_id_token, off, as googleOverlayFile says.
var googleSettings = map[string]string{ //nolint:gosec // G101: settings' names and reads of files, not secrets.
	"GF_AUTH_GOOGLE_ENABLED":               "true",
	"GF_AUTH_GOOGLE_CLIENT_ID":             "$$__file{/run/secrets/google-client-id}",
	"GF_AUTH_GOOGLE_CLIENT_SECRET":         "$$__file{/run/secrets/google-client-secret}",
	"GF_AUTH_GOOGLE_ALLOW_SIGN_UP":         "true",
	"GF_AUTH_GOOGLE_SKIP_ORG_ROLE_SYNC":    "false",
	"GF_AUTH_GOOGLE_ROLE_ATTRIBUTE_PATH":   "email == '$$__file{/run/secrets/google-email}' && 'Viewer'",
	"GF_AUTH_GOOGLE_ROLE_ATTRIBUTE_STRICT": "true",
	"GF_AUTH_GOOGLE_LOGIN_PROMPT":          "consent",
	"GF_SECURITY_COOKIE_SAMESITE":          "lax",
	"GF_AUTH_LOGIN_COOKIE_NAME":            "grafana_session_google",
}

// googleOverlayEnvironment returns the names the shared service may set with
// googleOverlayFile: grafanaEnvironment's, then googleSettings'.
func googleOverlayEnvironment() []string {
	return slices.Concat(grafanaEnvironment, slices.Sorted(maps.Keys(googleSettings)))
}

// googleModel returns Compose's own model of compose.yaml with
// googleOverlayFile after it, as prototypesModel returns compose.yaml's and
// prototypes/README.md runs the two, adding extra, if any, to config's flags.
func googleModel(t *testing.T, extra ...string) composeModel {
	t.Helper()
	root := repositoryRoot(t)
	files := []string{filepath.Join(root, "prototypes", composeFile), filepath.Join(root, "prototypes", googleOverlayFile)}
	return composeFilesModel(t, root, files, extra...)
}

// unionKeys returns the keys of a and of b, sorted, each once.
func unionKeys[V any](a, b map[string]V) []string {
	keys := slices.AppendSeq(slices.Collect(maps.Keys(a)), maps.Keys(b))
	slices.Sort(keys)
	return slices.Compact(keys)
}

// overlayChangeProblems returns a problem for each top-level key of merged,
// Compose's model with googleOverlayFile, that base, compose.yaml's alone,
// doesn't hold alike, then for each key of each service, but the shared
// service's environment, which googleEnvironmentProblems checks: the overlay
// changes nothing else, so each rule compose.yaml's model passes for anything
// else still holds. A problem names the key, never its value.
func overlayChangeProblems(base, merged composeModel) []string {
	var problems []string
	for _, key := range unionKeys(base.raw, merged.raw) {
		if key != "services" && !reflect.DeepEqual(base.raw[key], merged.raw[key]) {
			problems = append(problems, fmt.Sprintf("%s changes the top-level %s, want it to change only %s's environment", googleOverlayFile, key, sharedService))
		}
	}
	baseServices, _ := base.raw["services"].(map[string]any)
	mergedServices, _ := merged.raw["services"].(map[string]any)
	for _, name := range unionKeys(baseServices, mergedServices) {
		problems = append(problems, serviceChangeProblems(name, baseServices[name], mergedServices[name])...)
	}
	return problems
}

// serviceChangeProblems returns a problem for each key of the service name
// that merged, as Compose's model holds it with googleOverlayFile, and base,
// with compose.yaml alone, don't hold alike, but the shared service's
// environment.
func serviceChangeProblems(name string, base, merged any) []string {
	was, _ := base.(map[string]any)
	now, _ := merged.(map[string]any)
	var problems []string
	for _, key := range unionKeys(was, now) {
		if name == sharedService && key == "environment" {
			continue
		}
		if !reflect.DeepEqual(was[key], now[key]) {
			problems = append(problems, fmt.Sprintf("%s changes service %s's %s, want it to change only %s's environment", googleOverlayFile, name, key, sharedService))
		}
	}
	return problems
}

// googleEnvironmentProblems returns a problem for each of googleSettings that
// merged, the shared service's environment with googleOverlayFile, doesn't
// set to its value, then for each other name that merged and base, its
// environment with compose.yaml alone, don't set alike, as environmentChange
// finds it. A problem names the setting, never the value found, which could
// be a client's id or an email written in place of its file.
func googleEnvironmentProblems(base, merged composeEnvironment) []string {
	var problems []string
	for _, name := range slices.Sorted(maps.Keys(googleSettings)) {
		if value := merged[name]; value == nil || *value != googleSettings[name] {
			problems = append(problems, fmt.Sprintf("with %s, service %s doesn't set %s to %q, want exactly that, so no client id, secret or email is written in a Compose file, the SameSite is lax, never none or strict, and each check the overlay turns on stays on", googleOverlayFile, sharedService, name, googleSettings[name]))
		}
	}
	for _, name := range unionKeys(base, merged) {
		if _, pinned := googleSettings[name]; pinned {
			continue
		}
		if change := environmentChange(base, merged, name); change != "" {
			problems = append(problems, fmt.Sprintf("with %s, service %s %s %s in its environment, want only googleSettings' names added, and every other setting as compose.yaml sets it: the overlay leaves Google's addresses and Grafana's other settings at what the rules check", googleOverlayFile, sharedService, change, name))
		}
	}
	return problems
}

// environmentChange returns how merged sets name against base, "adds",
// "drops" or "changes", or "" if both set it alike.
func environmentChange(base, merged composeEnvironment, name string) string {
	was, inBase := base[name]
	now, inMerged := merged[name]
	switch {
	case !inBase:
		return "adds"
	case !inMerged:
		return "drops"
	case settingText(was) != settingText(now):
		return "changes"
	}
	return ""
}

// overlayRuleProblems returns the problems that each rule of compose.yaml's
// own model finds with model, Compose's model with googleOverlayFile, and
// written, that model with its paths as written, of Compose files in dir, the
// prototypes folder: the rules the tests from TestComposeServicesFollowTheRules
// on run on compose.yaml alone, with googleSettings' names allowed in the
// shared service's environment. The project-name rule and the check that
// make-secrets.sh makes a folder for each service aren't run: they read
// what overlayChangeProblems holds unchanged, the project's name and each
// service's mounts.
func overlayRuleProblems(t *testing.T, model, written composeModel, dir string) []string {
	t.Helper()
	shared, made := model.Services[sharedService], madeSecrets(t)
	var reads []string
	for _, file := range fileReadPaths(t, provisioningFiles) {
		reads = append(reads, fileReadProblems(model, file, made)...)
	}
	var bound []string
	for _, file := range boundFiles {
		bound = append(bound, boundFileProblems(model, dir, file)...)
	}
	return slices.Concat(
		composeProblems(model), kafkaDataAndHealthProblems(model.Services[kafkaService]), clickhouseHealthProblems(model.Services[clickhouseService]),
		clickhousePortProblems(model.Services[clickhouseService]), tokenProblems(model), optionalSettingProblems(model), variableProblems(model), dialerDNSProblems(model),
		sharedProfileProblems(model), pluginProblems(shared), grafanaStartProblems(shared), serviceKeyProblems(sharedService, shared.raw),
		grafanaEnvironmentProblems(shared.Environment, googleOverlayEnvironment()), reads,
		cloudSettingProblems(model), argumentPinProblems(model, "command"), argumentPinProblems(model, "entrypoint"),
		mountProblems(model, written, dir), grafanaMountProblems(model, dir), prometheusBindProblems(model, dir, serviceCommands[prometheusService]),
		collectorBindProblems(model, dir), clickhouseConfigMountProblems(model), writtenFileProblems(written), bound,
		collectorProfileProblems(model),
		allVolumeWriterProblems(model, dir), writerProfileProblems(model), dependsOnProblems(model), secretsVolumeProblems(model),
		fileSettingPinProblems(model), madeFileProblems(model, made),
	)
}

// compose.yaml with compose.google.yaml, as Compose reads them with every
// profile and prototypes/README.md runs them, changes nothing but the shared
// Grafana's environment, where it adds exactly googleSettings' names, each at
// its pinned value, and sets the SameSite to lax; and it follows every rule
// compose.yaml alone follows, with those names allowed there alone. So the
// files the Google settings read are each in Grafana's own folder of the
// secrets volume, and one make-secrets.sh always makes.
func TestGoogleOverlayFollowsEveryRule(t *testing.T) {
	dir, err := filepath.Abs(".")
	if err != nil {
		t.Fatalf("find the prototypes folder: %v", err)
	}
	base, merged := prototypesModel(t), googleModel(t)
	problems := slices.Concat(overlayChangeProblems(base, merged),
		googleEnvironmentProblems(base.Services[sharedService].Environment, merged.Services[sharedService].Environment),
		overlayRuleProblems(t, merged, googleModel(t, "--no-path-resolution"), dir))
	for _, problem := range problems {
		t.Error(problem)
	}
}

// environmentOf returns values, each setting's value by name, as Compose's
// model holds an environment.
func environmentOf(values map[string]string) composeEnvironment {
	env := make(composeEnvironment, len(values))
	for name, value := range values {
		env[name] = &value
	}
	return env
}

// googleRuleBase is the shared service's environment, for the Google rules'
// tests, as compose.yaml alone sets it: two of its settings, its Strict
// SameSite among them.
var googleRuleBase = map[string]string{"GF_SECURITY_COOKIE_SAMESITE": "strict", "GF_SERVER_DOMAIN": "localhost"}

// overlaidEnvironment returns googleRuleBase with googleSettings over it, then
// set's settings, and without each of dropped.
func overlaidEnvironment(set map[string]string, dropped ...string) composeEnvironment {
	values := maps.Clone(googleRuleBase)
	maps.Copy(values, googleSettings)
	maps.Copy(values, set)
	for _, name := range dropped {
		delete(values, name)
	}
	return environmentOf(values)
}

// The Google environment rule passes the overlay's settings as they are, and
// finds, naming each, never the value found: Google's addresses or the
// id_token's check set, which only the stack tests may point at a stand-in;
// SameSite none, or still strict, which drops the sign-in's state; the session
// cookie under the name Grafana without the overlay reads, or none; role sync
// skipped, or roles not strict, either of which lets another account in; a
// client's id or an email written in place of the file it's read from; a
// secret read from a file outside Grafana's folder; a Google setting left
// out; and another setting changed or dropped.
func TestGoogleEnvironmentRuleFindsEachProblem(t *testing.T) {
	const (
		literalID    = "123456789012-abcdefghijklmnop.apps.googleusercontent.com"
		literalEmail = "someone@example.test"
		outside      = "$$__file{/etc/google-client-secret}"
	)
	unpinned := func(name string) string {
		return fmt.Sprintf("doesn't set %s to %q, want exactly that", name, googleSettings[name])
	}
	for _, r := range []struct {
		desc    string
		set     map[string]string
		dropped []string
		want    []string
	}{
		{"the overlay as it is", nil, nil, nil},
		{"Google's addresses and the id_token's check", map[string]string{"GF_AUTH_GOOGLE_AUTH_URL": "http://localhost:5556/dex/auth", "GF_AUTH_GOOGLE_TOKEN_URL": "http://dex:5556/dex/token", //nolint:gosec // G101: settings' names and addresses, not secrets.
			"GF_AUTH_GOOGLE_API_URL": "http://dex:5556/dex/userinfo", "GF_AUTH_GOOGLE_JWK_SET_URL": "http://dex:5556/dex/keys", "GF_AUTH_GOOGLE_VALIDATE_ID_TOKEN": "true"}, nil,
			[]string{"service grafana adds GF_AUTH_GOOGLE_API_URL in its environment,", "adds GF_AUTH_GOOGLE_AUTH_URL", "adds GF_AUTH_GOOGLE_JWK_SET_URL",
				"adds GF_AUTH_GOOGLE_TOKEN_URL", "adds GF_AUTH_GOOGLE_VALIDATE_ID_TOKEN"}},
		{"SameSite none", map[string]string{"GF_SECURITY_COOKIE_SAMESITE": "none"}, nil, []string{unpinned("GF_SECURITY_COOKIE_SAMESITE")}},
		{"SameSite still strict", map[string]string{"GF_SECURITY_COOKIE_SAMESITE": "strict"}, nil, []string{unpinned("GF_SECURITY_COOKIE_SAMESITE")}},
		{"the session cookie's default name", map[string]string{"GF_AUTH_LOGIN_COOKIE_NAME": "grafana_session"}, nil, []string{unpinned("GF_AUTH_LOGIN_COOKIE_NAME")}},
		{"the session cookie's own name left out", nil, []string{"GF_AUTH_LOGIN_COOKIE_NAME"}, []string{unpinned("GF_AUTH_LOGIN_COOKIE_NAME")}},
		{"role sync skipped", map[string]string{"GF_AUTH_GOOGLE_SKIP_ORG_ROLE_SYNC": "true"}, nil, []string{unpinned("GF_AUTH_GOOGLE_SKIP_ORG_ROLE_SYNC")}},
		{"roles not strict", map[string]string{"GF_AUTH_GOOGLE_ROLE_ATTRIBUTE_STRICT": "false"}, nil, []string{unpinned("GF_AUTH_GOOGLE_ROLE_ATTRIBUTE_STRICT")}},
		{"a client id written in", map[string]string{"GF_AUTH_GOOGLE_CLIENT_ID": literalID}, nil, []string{unpinned("GF_AUTH_GOOGLE_CLIENT_ID")}},
		{"an email written in", map[string]string{"GF_AUTH_GOOGLE_ROLE_ATTRIBUTE_PATH": "email == '" + literalEmail + "' && 'Viewer'"}, nil,
			[]string{unpinned("GF_AUTH_GOOGLE_ROLE_ATTRIBUTE_PATH")}},
		{"a secret read from outside Grafana's folder", map[string]string{"GF_AUTH_GOOGLE_CLIENT_SECRET": outside}, nil, []string{unpinned("GF_AUTH_GOOGLE_CLIENT_SECRET")}},
		{"a Google setting left out", nil, []string{"GF_AUTH_GOOGLE_ENABLED"}, []string{unpinned("GF_AUTH_GOOGLE_ENABLED")}},
		{"another setting changed", map[string]string{"GF_SERVER_DOMAIN": "rebound.example"}, nil, []string{"service grafana changes GF_SERVER_DOMAIN in its environment,"}},
		{"another setting dropped", nil, []string{"GF_SERVER_DOMAIN"}, []string{"service grafana drops GF_SERVER_DOMAIN in its environment,"}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			problems := googleEnvironmentProblems(environmentOf(googleRuleBase), overlaidEnvironment(r.set, r.dropped...))
			requireProblems(t, problems, r.want...)
			requireUnquoted(t, problems, literalID, literalEmail, "/etc/google-client-secret", "rebound.example")
		})
	}
}

// The Grafana environment rule allows googleSettings' names with the overlay
// alone: compose.yaml's list refuses each name the overlay adds, rather than
// changes, as googleRuleBase holds compose.yaml's values, and the overlay's
// an auth_url beside them.
func TestGoogleSettingsAreAllowedWithTheOverlayAlone(t *testing.T) {
	var refused []string
	for _, name := range slices.Sorted(maps.Keys(googleSettings)) {
		if _, changes := googleRuleBase[name]; !changes {
			refused = append(refused, "service grafana sets "+name+" in its environment, which provisioning_test.go's grafanaEnvironment doesn't list,")
		}
	}
	requireProblems(t, grafanaEnvironmentProblems(overlaidEnvironment(nil), googleOverlayEnvironment()))
	requireProblems(t, grafanaEnvironmentProblems(overlaidEnvironment(nil), grafanaEnvironment), refused...)
	requireProblems(t, grafanaEnvironmentProblems(overlaidEnvironment(map[string]string{"GF_AUTH_GOOGLE_AUTH_URL": "http://localhost:5556/dex/auth"}), googleOverlayEnvironment()),
		"service grafana sets GF_AUTH_GOOGLE_AUTH_URL in its environment,")
}

// overlayBase is Compose's model, as docker compose config --format json
// prints it, of a grafana and a postgres, a top-level volume and the
// project's name, as compose.yaml alone gives them, for the overlay change
// rule's test.
const overlayBase = `{"name": "p", "services": {
"grafana": {"image": "` + testImage + `", "environment": {"GF_SERVER_DOMAIN": "localhost"}, "ports": [{"host_ip": "127.0.0.1", "target": 3000}]},
"postgres": {"image": "` + testImage + `", "ports": [{"host_ip": "127.0.0.1", "target": 5432}]}},
"volumes": {"grafana-data": {"name": "p_grafana-data"}}}`

// The overlay change rule passes a model whose shared service's environment
// alone differs, in a list where compose.yaml's is a map, as Compose's merge
// writes it; and finds, naming each, another key of grafana's changed, its
// image, another service's key, a service added, and a top-level volume, the
// project's name or a top-level key changed or added.
func TestOverlayChangeRuleFindsEachProblem(t *testing.T) {
	base := decodeModel(t, []byte(overlayBase))
	for _, r := range []struct {
		desc, old, new string
		want           []string
	}{
		{"grafana's environment alone", `{"GF_SERVER_DOMAIN": "localhost"}`, `["GF_SERVER_DOMAIN=localhost", "GF_AUTH_GOOGLE_ENABLED=true"]`, nil},
		{"another key of grafana's", `"target": 3000}`, `"target": 3000}, {"host_ip": "127.0.0.1", "target": 3001}`,
			[]string{"compose.google.yaml changes service grafana's ports, want it to change only grafana's environment"}},
		{"grafana's image", `"grafana": {"image": "` + testImage, `"grafana": {"image": "grafana/grafana:13.3.2` + testDigest, []string{"changes service grafana's image,"}},
		{"another service", `"target": 5432}`, `"target": 5433}`, []string{"changes service postgres's ports,"}},
		{"a service added", `"postgres": {`, `"dex": {"image": "` + testImage + `"}, "postgres": {`, []string{"changes service dex's image,"}},
		{"a top-level volume", `"p_grafana-data"`, `"other_grafana-data"`, []string{"changes the top-level volumes,"}},
		{"the project's name", `"name": "p",`, `"name": "other",`, []string{"changes the top-level name,"}},
		{"a top-level key added", `"volumes": {`, `"secrets": {"x": {"file": "/p/x"}}, "volumes": {`, []string{"changes the top-level secrets,"}},
	} {
		t.Run(r.desc, func(t *testing.T) {
			if !strings.Contains(overlayBase, r.old) {
				t.Fatalf("overlayBase holds no %q, so the change has nothing to change", r.old)
			}
			merged := decodeModel(t, []byte(strings.Replace(overlayBase, r.old, r.new, 1)))
			requireProblems(t, overlayChangeProblems(base, merged), r.want...)
		})
	}
}

// googleGrafanaModel returns Compose's model of a grafana that breaks none of
// the rules for every service, mounting its own folder of the secrets volume,
// with googleSettings in its environment, then set's settings.
func googleGrafanaModel(t *testing.T, set map[string]string) composeModel {
	t.Helper()
	env := maps.Clone(googleSettings)
	maps.Copy(env, set)
	data, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("encode grafana's environment: %v", err)
	}
	return decodeModel(t, []byte(`{"services": {"grafana": {`+ruleFields+`, "volumes": [`+ownSecrets(sharedService)+`], "environment": `+string(data)+`}}}`))
}

// The rules for every service, and the made-file rule, which overlayRuleProblems
// runs on the overlay, hold the Google settings' files as they hold any
// other: the overlay's own files, in Grafana's folder and made there, pass
// both; a secret read from outside that folder breaks the first, and an email
// read from a file make-secrets.sh doesn't make there the second.
func TestGoogleSettingFilesFollowTheFileRules(t *testing.T) {
	made := map[string][]string{sharedService: {"google-client-id", "google-client-secret", "google-email"}}
	own := googleGrafanaModel(t, nil)
	requireProblems(t, append(composeProblems(own), madeFileProblems(own, made)...))
	outside := googleGrafanaModel(t, map[string]string{"GF_AUTH_GOOGLE_CLIENT_SECRET": "$$__file{/etc/google-client-secret}"}) //nolint:gosec // G101: a setting's name and a read of a file, not a secret.
	requireProblems(t, append(composeProblems(outside), madeFileProblems(outside, made)...),
		"service grafana reads /etc/google-client-secret through $__file{} in GF_AUTH_GOOGLE_CLIENT_SECRET, want a file in /run/secrets,")
	unmade := googleGrafanaModel(t, map[string]string{"GF_AUTH_GOOGLE_ROLE_ATTRIBUTE_PATH": "email == '$$__file{/run/secrets/other-email}' && 'Viewer'"})
	requireProblems(t, append(composeProblems(unmade), madeFileProblems(unmade, made)...),
		"service grafana reads /run/secrets/other-email through $__file{} in GF_AUTH_GOOGLE_ROLE_ATTRIBUTE_PATH, a file make-secrets.sh doesn't make in its folder of the secrets volume,")
}
