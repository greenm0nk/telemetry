//go:build postgresstack || googlestack

package postgres_test

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/cookiejar"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/grafana/grafanatest"
	"github.com/greenm0nk/telemetry/prototypes/secrets"
)

// The helpers here ask Grafana over HTTP, and check the guards it keeps,
// for the stack tests of both tags: postgresstack's, on the stack
// prototypes/README.md starts, and googlestack's, on the Google sign-in
// overlay.

// grafanaSessionCookie is the cookie that holds a signed-in user's session,
// by Grafana's default name.
const grafanaSessionCookie = "grafana_session"

// viewerUser is the Grafana account people and the tests sign in as, which
// grafana/sync-viewer.sh makes, with the Viewer role.
const viewerUser = "viewer"

const (
	// grafanaURL is the shared Grafana service, as compose.yaml publishes it,
	// by the one name it answers for.
	grafanaURL = "http://localhost:3000"
	// grafanaDatasource is the uid of the provisioned Postgres datasource.
	grafanaDatasource = "telemetry-postgres"
	// dashboardUID is the scorecard dashboard's, from its JSON file.
	dashboardUID = "telemetry-postgres-scorecard"
	// requestTimeout bounds one request to Grafana.
	requestTimeout = 30 * time.Second
	// cloudDatasourceUID is the Grafana Cloud datasource's uid, as
	// grafana/provisioning/datasources/ops.yaml provisions it.
	cloudDatasourceUID = "grafana-cloud-prometheus"
)

// sessionLifetime is how long a session lasts from its sign-in, as
// compose.yaml's GF_AUTH_LOGIN_MAXIMUM_LIFETIME_DURATION sets it, in seconds,
// as the session's cookie's Max-Age says it.
const sessionLifetime = 7 * 24 * 60 * 60

// newFetcher returns the fetcher the tests read their passwords with, as the
// commands read theirs: from the containers of this checkout's Compose
// project, which it finds from the package's folder, unless an override is
// set, which it logs by name.
func newFetcher() *secrets.Fetcher {
	return secrets.NewFetcher("docker", ".", os.LookupEnv, slog.New(slog.NewTextHandler(os.Stderr, nil)))
}

// fetchSecret returns s, as newFetcher's fetcher fetches it, failing the test
// if it can't.
func fetchSecret(t *testing.T, s secrets.Secret) string {
	t.Helper()
	value, err := newFetcher().Fetch(t.Context(), s)
	if err != nil {
		t.Fatalf("%v", err)
	}
	return value
}

// randomSuffix returns 8 random hex digits, so each run writes its own events.
func randomSuffix(t *testing.T) string {
	t.Helper()
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("random suffix: %v", err)
	}
	return hex.EncodeToString(b[:])
}

// dashboard is the part of Grafana's dashboard API answer the test reads.
type dashboard struct {
	Dashboard struct {
		Links  []grafanatest.Link `json:"links"`
		Panels []panel            `json:"panels"`
	} `json:"dashboard"`
}

type panel struct {
	Title string `json:"title"`
	// Targets are the panel's queries, sent to Grafana as they are.
	Targets []json.RawMessage `json:"targets"`
}

// queryResponse is the part of Grafana's /api/ds/query answer the test reads.
type queryResponse struct {
	Results map[string]struct {
		Error  string  `json:"error"`
		Frames []frame `json:"frames"`
	} `json:"results"`
}

type frame struct {
	Schema struct {
		Fields []frameField `json:"fields"`
	} `json:"schema"`
	Data struct {
		Values [][]any `json:"values"`
	} `json:"data"`
}

type frameField struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// currentUserSQL asks for the role its session connects as, in the field who.
const currentUserSQL = "SELECT current_user AS who"

// currentUserQuery returns the body of a query API request, as a signed-in
// viewer can send it, that asks the provisioned datasource for the role it
// connects as, in the field who of its result A.
func currentUserQuery(t *testing.T) []byte {
	t.Helper()
	return datasourceQuery(t, currentUserSQL)
}

// datasourceQuery returns the body of a query API request, as a signed-in
// viewer can send it, that runs rawSQL on the provisioned datasource, as a
// table in its result A.
func datasourceQuery(t *testing.T, rawSQL string) []byte {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"from":    "now-5m",
		"to":      "now",
		"queries": []map[string]any{sqlQuery(rawSQL)},
	})
	if err != nil {
		t.Fatalf("encode the query: %v", err)
	}
	return body
}

// sqlQuery returns a query, A, of the provisioned datasource, that runs rawSQL
// as a table, in the shape a panel's query takes.
func sqlQuery(rawSQL string) map[string]any {
	return map[string]any{
		"refId":      "A",
		"datasource": map[string]string{"uid": grafanaDatasource},
		"rawSql":     rawSQL,
		"format":     "table",
	}
}

// firstValue returns the first value of the field name in the first frame of
// resp's result refID.
func firstValue(t *testing.T, resp queryResponse, refID, name string) any {
	t.Helper()
	values := fieldValues(t, resp, refID, name)
	if len(values) == 0 {
		t.Fatalf("query %s: no value for %s", refID, name)
	}
	return values[0]
}

// fieldValues returns the values of the field name in the first frame of
// resp's result refID, failing the test if the query failed or the frame has
// no such field.
func fieldValues(t *testing.T, resp queryResponse, refID, name string) []any {
	t.Helper()
	result, ok := resp.Results[refID]
	if !ok || result.Error != "" || len(result.Frames) == 0 {
		t.Fatalf("query %s: no frame, error %q", refID, result.Error)
	}
	f := result.Frames[0]
	i := slices.IndexFunc(f.Schema.Fields, func(field frameField) bool { return field.Name == name })
	if i < 0 || i >= len(f.Data.Values) {
		t.Fatalf("query %s: no field %s", refID, name)
	}
	return f.Data.Values[i]
}

// saveBody is the body of a request to save a new dashboard, which no test
// expects Grafana to take.
var saveBody = []byte(`{"dashboard": {"title": "save-test"}, "overwrite": false}`)

// signInHint ends the error of a sign-in as viewer that fails.
const signInHint = "grafana/sync-viewer.sh sets the viewer file's password as Grafana starts, so after set-password.sh, restart grafana; " +
	"after five wrong passwords in 5 minutes Grafana refuses viewer's sign-in, the right password's too, for 5 minutes"

// newRequest returns a request of method to url, with body as JSON if it's
// not nil.
func newRequest(t *testing.T, method, url string, body []byte) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return req
}

// fromAnotherSite returns req with the Origin of another site, as a page there
// makes a visitor's browser send it.
func fromAnotherSite(req *http.Request) *http.Request {
	req.Header.Set("Origin", "http://evil.example")
	return req
}

// sessionClient returns a client with a cookie jar of its own, which keeps
// the session's cookie once it signs in, as a browser does, and sends it with
// each request after.
func sessionClient(t *testing.T) *http.Client {
	t.Helper()
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatalf("make a cookie jar: %v", err)
	}
	return &http.Client{Timeout: requestTimeout, Jar: jar}
}

// requireNoSessionRefused fails the test unless Grafana answers a query of
// its datasource from client, which hasn't signed in, with a 401: with
// anonymous access on, it would run the query for any caller on the host.
// Each test that signs in checks it first, so each fails with anonymous
// access back on.
func requireNoSessionRefused(t *testing.T, client *http.Client) {
	t.Helper()
	if status, answer := send(t, client, newRequest(t, http.MethodPost, grafanaURL+"/api/ds/query", currentUserQuery(t))); status != http.StatusUnauthorized {
		t.Fatalf("a query with no session: %d %s\n%s, want 401, so a caller with no password reads no datasource", status, http.StatusText(status), answer)
	}
}

// signInAsViewer signs client in to Grafana as viewer, with POST /login as
// its sign-in page sends it, with the password fetched from the grafana
// container, and returns Grafana's answer, which sets the session's cookie,
// failing the test unless it's a 200. Sent from Go, the sign-in carries no
// Origin, so Grafana's CSRF check lets it through.
func signInAsViewer(t *testing.T, client *http.Client) *http.Response {
	t.Helper()
	body, err := json.Marshal(map[string]string{"user": viewerUser, "password": fetchSecret(t, secrets.GrafanaViewer)})
	if err != nil {
		t.Fatalf("encode the sign-in: %v", err)
	}
	resp, answer := roundTrip(t, client, newRequest(t, http.MethodPost, grafanaURL+"/login", body))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("sign in as %s with %s: %d %s\n%s; %s", viewerUser, secrets.GrafanaViewer, resp.StatusCode, http.StatusText(resp.StatusCode), answer, signInHint)
	}
	return resp
}

// viewerClient returns a client signed in to Grafana as viewer, as someone on
// the host signs in to see the dashboards, after requireNoSessionRefused.
func viewerClient(t *testing.T) *http.Client {
	t.Helper()
	client := sessionClient(t)
	requireNoSessionRefused(t, client)
	signInAsViewer(t, client)
	return client
}

// requireNoSessionRequestsRefused fails the test unless Grafana refuses each
// request with no session that TestGrafanaRefusesRequestsWithNoSession says
// with a 401, sends a dashboard's page to its sign-in page, and answers its
// health check.
func requireNoSessionRequestsRefused(t *testing.T) {
	t.Helper()
	const (
		cloudProxyQuery    = grafanaURL + "/api/datasources/proxy/uid/" + cloudDatasourceUID + "/api/v1/query"
		cloudResourceQuery = grafanaURL + "/api/datasources/uid/" + cloudDatasourceUID + "/resources/api/v1/query"
	)
	client := &http.Client{
		Timeout: requestTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	for _, req := range []*http.Request{
		newRequest(t, http.MethodPost, grafanaURL+"/api/ds/query", currentUserQuery(t)),
		newRequest(t, http.MethodGet, grafanaURL+"/api/dashboards/uid/"+dashboardUID, nil),
		newRequest(t, http.MethodPost, grafanaURL+"/api/dashboards/db", saveBody),
		fromAnotherSite(newRequest(t, http.MethodHead, cloudProxyQuery, nil)),
		fromAnotherSite(newRequest(t, http.MethodOptions, cloudProxyQuery, nil)),
		fromAnotherSite(newRequest(t, http.MethodHead, cloudResourceQuery, nil)),
		fromAnotherSite(newRequest(t, http.MethodOptions, cloudResourceQuery, nil)),
	} {
		if status, answer := send(t, client, req); status != http.StatusUnauthorized {
			t.Errorf("%s %s with no session: %d %s\n%s, want 401", req.Method, req.URL.Path, status, http.StatusText(status), answer)
		}
	}
	page := newRequest(t, http.MethodGet, grafanaURL+"/d/"+dashboardUID, nil)
	resp, _ := roundTrip(t, client, page)
	if to, err := resp.Location(); err != nil || resp.StatusCode != http.StatusFound || to.Host != page.URL.Host || to.Path != "/login" {
		t.Errorf("GET %s with no session: %d %s to %v, want 302 to %s/login", page.URL.Path, resp.StatusCode, http.StatusText(resp.StatusCode), to, grafanaURL)
	}
	if status, answer := send(t, client, newRequest(t, http.MethodGet, grafanaURL+"/api/health", nil)); status != http.StatusOK {
		t.Errorf("GET /api/health with no session: %d %s\n%s, want 200, which compose.yaml's health check asks for", status, http.StatusText(status), answer)
	}
}

// requireOnlyViewer fails the test unless user, signed in through client, is
// a Viewer in Grafana's one organization, who reads the dashboard but can't
// save one, as an Editor or Admin could.
func requireOnlyViewer(t *testing.T, client *http.Client, user string) {
	t.Helper()
	var orgs []struct {
		Name string `json:"name"`
		Role string `json:"role"`
	}
	getJSON(t, client, grafanaURL+"/api/user/orgs", &orgs)
	if len(orgs) != 1 || orgs[0].Role != "Viewer" {
		t.Errorf("%s's organizations and roles: %+v, want one, as a Viewer", user, orgs)
	}
	var dash dashboard
	getJSON(t, client, grafanaURL+"/api/dashboards/uid/"+dashboardUID, &dash)
	if status, answer := send(t, client, newRequest(t, http.MethodPost, grafanaURL+"/api/dashboards/db", saveBody)); status != http.StatusForbidden {
		t.Errorf("%s's save of a dashboard: %d %s\n%s, want 403", user, status, http.StatusText(status), answer)
	}
}

// requireExploreAndAlertingOff fails the test unless Grafana, asked through
// client, answers that Explore and alerting are off, and still runs a query
// of the provisioned datasource, as telemetry_grafana, through its query API.
func requireExploreAndAlertingOff(t *testing.T, client *http.Client) {
	t.Helper()
	// Raw, so a missing key reads as empty, not as false.
	var settings struct {
		ExploreEnabled         json.RawMessage `json:"exploreEnabled"`
		UnifiedAlertingEnabled json.RawMessage `json:"unifiedAlertingEnabled"`
	}
	getJSON(t, client, grafanaURL+"/api/frontend/settings", &settings)
	if string(settings.ExploreEnabled) != "false" {
		t.Errorf("Grafana's frontend settings have exploreEnabled %q, want false", settings.ExploreEnabled)
	}
	if string(settings.UnifiedAlertingEnabled) != "false" {
		t.Errorf("Grafana's frontend settings have unifiedAlertingEnabled %q, want false", settings.UnifiedAlertingEnabled)
	}
	var resp queryResponse
	postJSON(t, client, grafanaURL+"/api/ds/query", currentUserQuery(t), &resp)
	if got := firstValue(t, resp, "A", "who"); got != "telemetry_grafana" {
		t.Errorf("Grafana queries as %v, want telemetry_grafana", got)
	}
}

// requireAlertPreviewOff fails the test unless Grafana answers the preview
// the alert rule editor sends as it loads, POSTed to /api/v1/eval through
// client, a query of the provisioned datasource, with a 404: with alerting
// off, Grafana serves none of alerting's API, so the query doesn't run. With
// alerting on, the same preview runs, and Grafana answers its result.
func requireAlertPreviewOff(t *testing.T, client *http.Client) {
	t.Helper()
	status, answer := send(t, client, newRequest(t, http.MethodPost, grafanaURL+"/api/v1/eval", alertPreview(t, currentUserSQL)))
	if status != http.StatusNotFound {
		t.Errorf("an alert rule preview of the provisioned datasource, POSTed to /api/v1/eval as %s: %d %s\n%s, "+
			"want 404: alerting is off", viewerUser, status, http.StatusText(status), answer)
	}
}

// alertPreview returns the body the alert rule editor POSTs to /api/v1/eval,
// Grafana's EvalQueriesPayload, as the editor builds it from the queries in
// its URL, that runs rawSQL on the provisioned datasource as query A, which
// is also its condition.
func alertPreview(t *testing.T, rawSQL string) []byte {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"condition": "A",
		"data": []map[string]any{{
			"refId":         "A",
			"datasourceUid": grafanaDatasource,
			// In seconds before now, as Grafana's Duration reads them.
			"relativeTimeRange": map[string]int{"from": 300, "to": 0},
			"model":             sqlQuery(rawSQL),
		}},
	})
	if err != nil {
		t.Fatalf("encode the preview: %v", err)
	}
	return body
}

// requireForeignHostRefused fails the test unless Grafana answers a query and
// a sign-in sent to its address that name another host with a redirect, and
// /metrics, named so, with anything but a 200, as
// TestGrafanaRefusesAForeignHost says.
func requireForeignHostRefused(t *testing.T) {
	t.Helper()
	const foreignHost = "rebound.example"
	client := &http.Client{
		Timeout: requestTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	for _, req := range []*http.Request{
		newRequest(t, http.MethodPost, "http://127.0.0.1:3000/api/ds/query", currentUserQuery(t)),
		newRequest(t, http.MethodPost, "http://127.0.0.1:3000/login", []byte("{}")),
	} {
		req.Host = foreignHost
		if status, answer := send(t, client, req); status < 300 || status > 399 {
			t.Errorf("%s %s with Host %s: %d %s\n%s, want a redirect", req.Method, req.URL.Path, foreignHost, status, http.StatusText(status), answer)
		}
	}
	metrics := newRequest(t, http.MethodGet, "http://127.0.0.1:3000/metrics", nil)
	metrics.Host = foreignHost
	// The answer's body isn't shown: a 200's is every metric Grafana keeps.
	if status, _ := send(t, client, metrics); status == http.StatusOK {
		t.Errorf("GET /metrics with Host %s: 200 OK, want any other status: its metrics are off", foreignHost)
	}
}

// requireCrossOriginSimpleQueriesRefused fails the test unless Grafana
// refuses, through client's session, each cross-origin query
// TestGrafanaRefusesACrossOriginSimpleQuery says, sooner than it would take
// to run, after the same query, sent as Grafana's own frontend sends it, runs.
func requireCrossOriginSimpleQueriesRefused(t *testing.T, client *http.Client) {
	t.Helper()
	const sleepSeconds = 3
	sleep := sleepSeconds * time.Second
	body := datasourceQuery(t, "SELECT 1 AS probe FROM pg_sleep("+strconv.Itoa(sleepSeconds)+")")
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, grafanaURL+"/api/ds/query", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", grafanaURL)
	start := time.Now()
	var resp queryResponse
	doJSON(t, client, req, &resp)
	if elapsed := time.Since(start); elapsed < sleep {
		t.Fatalf("the query sent as JSON from Grafana's own origin answered in %v, want at least %v: "+
			"it didn't sleep, so a run can't be told from a refusal", elapsed, sleep)
	}
	for _, contentType := range []string{"text/plain", "", "application/x-www-form-urlencoded", "multipart/form-data", "application/json"} {
		requireCrossOriginQueryRefused(t, client, body, contentType, sleep)
	}
}

// requireCrossOriginQueryRefused fails the test unless Grafana answers body, a
// query that sleeps for sleep, POSTed through client with the Origin of another
// site and the Content-Type contentType, or none if it's empty, with a 4xx,
// sooner than the query would take to run.
func requireCrossOriginQueryRefused(t *testing.T, client *http.Client, body []byte, contentType string, sleep time.Duration) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, grafanaURL+"/api/ds/query", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Origin", "http://evil.example")
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	start := time.Now()
	status, answer := send(t, client, req)
	elapsed := time.Since(start)
	if status < 400 || status >= 500 {
		t.Errorf("a query from another origin with Content-Type %q: %d %s\n%s, want a 4xx",
			contentType, status, http.StatusText(status), answer)
	}
	if elapsed >= sleep {
		t.Errorf("a query from another origin with Content-Type %q answered after %v, want under %v: it ran",
			contentType, elapsed, sleep)
	}
}

// requireFramingDenied fails the test unless Grafana answers its sign-in
// page, asked with no session, and the dashboard's page, asked through
// client, signed in, each with a 200 that holds X-Frame-Options: deny, as
// Grafana sends it while allow_embedding is off, its default, so no other
// site's page shows Grafana in a frame.
func requireFramingDenied(t *testing.T, client *http.Client) {
	t.Helper()
	for _, page := range []struct {
		client *http.Client
		path   string
	}{
		{&http.Client{Timeout: requestTimeout}, "/login"},
		{client, "/d/" + dashboardUID},
	} {
		resp, _ := roundTrip(t, page.client, newRequest(t, http.MethodGet, grafanaURL+page.path, nil))
		if got := resp.Header.Get("X-Frame-Options"); resp.StatusCode != http.StatusOK || !strings.EqualFold(got, "deny") {
			t.Errorf("GET %s: %d %s with X-Frame-Options %q, want a 200 with deny", page.path, resp.StatusCode, http.StatusText(resp.StatusCode), got)
		}
	}
}

// getJSON decodes the JSON that a GET of url answers with into v.
func getJSON(t *testing.T, client *http.Client, url string, v any) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	doJSON(t, client, req, v)
}

// postJSON decodes the JSON that a POST of body to url answers with into v.
func postJSON(t *testing.T, client *http.Client, url string, body []byte, v any) {
	t.Helper()
	doJSON(t, client, newRequest(t, http.MethodPost, url, body), v)
}

// doJSON sends req through client, with the session its jar holds, if any,
// and decodes its 200 answer into v.
func doJSON(t *testing.T, client *http.Client, req *http.Request, v any) {
	t.Helper()
	status, body := send(t, client, req)
	if status != http.StatusOK {
		t.Fatalf("%s %s: %d %s\n%s", req.Method, req.URL, status, http.StatusText(status), body)
	}
	if err := json.Unmarshal(body, v); err != nil {
		t.Fatalf("decode the answer to %s %s: %v", req.Method, req.URL, err)
	}
}

// send sends req through client, with the session its jar holds, if any, and
// returns its answer's status code and body.
func send(t *testing.T, client *http.Client, req *http.Request) (int, []byte) {
	t.Helper()
	resp, body := roundTrip(t, client, req)
	return resp.StatusCode, body
}

// roundTrip sends req and returns its answer, whose body it has read and
// closed, and that body.
func roundTrip(t *testing.T, client *http.Client, req *http.Request) (*http.Response, []byte) {
	t.Helper()
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v; is the stack running?", req.Method, req.URL, err)
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			t.Errorf("close the answer: %v", err)
		}
	}()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read the answer to %s %s: %v", req.Method, req.URL, err)
	}
	return resp, body
}
