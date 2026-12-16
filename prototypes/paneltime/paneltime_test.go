package paneltime

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The fake Grafana's user. The password is plain, so it can't be taken for a
// real one.
const (
	testUser     = "viewer"
	testPassword = "pppppppppppp"
)

// testDashboard has a panel with two queries, one of which takes the panel's
// datasource, a text panel with none, and a collapsed row holding a panel.
const testDashboard = `{
  "panels": [
    {
      "title": "Tasks",
      "datasource": {"type": "store-a", "uid": "a"},
      "targets": [
        {"refId": "A", "rawSql": "SELECT 1"},
        {"refId": "B", "datasource": {"type": "store-b", "uid": "b"}, "rawSql": "SELECT 2"}
      ]
    },
    {"title": "Notes", "type": "text"},
    {
      "title": "More",
      "type": "row",
      "collapsed": true,
      "panels": [
        {"title": "Hang rate", "datasource": {"type": "store-a", "uid": "a"}, "targets": [{"refId": "A", "rawSql": "SELECT 3"}]}
      ]
    }
  ]
}`

func TestParseDashboardReadsThePanelsWithQueries(t *testing.T) {
	panels, err := ParseDashboard([]byte(testDashboard))
	if err != nil {
		t.Fatalf("ParseDashboard: %v", err)
	}
	var titles []string
	for _, p := range panels {
		titles = append(titles, p.Title)
	}
	if want := []string{"Tasks", "Hang rate"}; !slices.Equal(titles, want) {
		t.Fatalf("panels %q, want %q", titles, want)
	}
	for i, want := range []string{`{"type": "store-a", "uid": "a"}`, `{"type": "store-b", "uid": "b"}`} {
		if got := string(panels[0].Queries[i]["datasource"]); got != want {
			t.Errorf("query %d datasource %s, want %s", i+1, got, want)
		}
	}
}

func TestParseDashboardRejectsAQueryWithoutADatasource(t *testing.T) {
	_, err := ParseDashboard([]byte(`{"panels": [{"title": "Lost", "targets": [{"refId": "A", "datasource": null}]}]}`))
	if err == nil || !strings.Contains(err.Error(), `panel "Lost": query 1 has no datasource`) {
		t.Errorf("ParseDashboard = %v, want the query without a datasource named", err)
	}
}

// testRange is a week from the generator's default start.
func testRange() TimeRange {
	from := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	return TimeRange{From: from, To: from.AddDate(0, 0, 7)}
}

// testAnswer answers query A with two frames, of 3 rows and 2, and query B
// with one of 4 rows and a frame with no fields: 9 rows in all.
const testAnswer = `{"results": {
  "A": {"status": 200, "frames": [
    {"schema": {"fields": [{"name": "time"}, {"name": "value"}]}, "data": {"values": [[1, 2, 3], [4, 5, 6]]}},
    {"data": {"values": [[1, 2], [3, 4]]}}
  ]},
  "B": {"status": 200, "frames": [{"data": {"values": [["a", "b", "c", "d"]]}}, {"data": {"values": []}}]}
}}`

// oneRowAnswer answers with a single row, to tell the warm-up's answer from
// the timed runs'.
const oneRowAnswer = `{"results": {"A": {"status": 200, "frames": [{"data": {"values": [[1]]}}]}}}`

// sessionCookie is the cookie Grafana keeps a signed-in session in.
const sessionCookie = "grafana_session"

// fakeGrafana is a Grafana that signs testUser in at POST /login, setting a
// session cookie, and answers POST /api/ds/query only to that cookie. It
// fails the test if any request carries an Authorization header. Its fields
// set how it answers a query; the first query's answer and delay may differ
// from the rest, so a test can tell the warm-up from the timed runs.
type fakeGrafana struct {
	t      *testing.T
	status int
	answer string
	// firstAnswer and firstDelay, if set, apply to the first query alone.
	firstAnswer string
	firstDelay  time.Duration
	// bodyDelay, if set, holds each answer's body back after its headers.
	bodyDelay time.Duration
	// refuseSessions, if set, answers every query 401, as for an expired
	// session.
	refuseSessions bool
	// bodies, if set, gets each query's body.
	bodies chan<- []byte
	// redirects, if set, answers a request for each path it holds with a 301
	// to the URL it maps the path to.
	redirects map[string]string

	signIns atomic.Int32
	queries atomic.Int32
	mu      sync.Mutex
	session string
}

// newFakeGrafana starts g, closed when the test ends, and returns a client of
// it signed in as the test user's password says.
func newFakeGrafana(t *testing.T, g *fakeGrafana, password string) *Grafana {
	t.Helper()
	g.t = t
	if g.status == 0 {
		g.status = http.StatusOK
	}
	srv := httptest.NewServer(g)
	t.Cleanup(srv.Close)
	client, err := NewGrafana(srv.Client(), srv.URL, testUser, password)
	if err != nil {
		t.Fatalf("NewGrafana: %v", err)
	}
	return client
}

func (g *fakeGrafana) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "" {
		g.t.Errorf("%s %s carries an Authorization header, want none", r.Method, r.URL.Path)
	}
	if location, ok := g.redirects[r.URL.Path]; ok {
		http.Redirect(w, r, location, http.StatusMovedPermanently)
		return
	}
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/login":
		g.login(w, r)
	case r.Method == http.MethodPost && r.URL.Path == "/api/ds/query":
		g.query(w, r)
	default:
		g.t.Errorf("request %s %s, want POST /login or POST /api/ds/query", r.Method, r.URL.Path)
		http.NotFound(w, r)
	}
}

// login signs the test user in with a new session.
func (g *fakeGrafana) login(w http.ResponseWriter, r *http.Request) {
	var cmd struct {
		User     string `json:"user"`
		Password string `json:"password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&cmd); err != nil || cmd.User != testUser || cmd.Password != testPassword {
		http.Error(w, `{"message":"Invalid username or password"}`, http.StatusUnauthorized)
		return
	}
	session := "session-" + strconv.Itoa(int(g.signIns.Add(1)))
	g.mu.Lock()
	g.session = session
	g.mu.Unlock()
	// As Grafana sets it with its default cookie_secure = false: over plain
	// HTTP, the jar sends back no Secure cookie.
	http.SetCookie(w, &http.Cookie{Name: sessionCookie, Value: session, Path: "/", HttpOnly: true, SameSite: http.SameSiteLaxMode}) //nolint:gosec // G124: a Secure cookie wouldn't come back over the fake's plain HTTP.
	if _, err := io.WriteString(w, `{"message":"Logged in"}`); err != nil {
		g.t.Errorf("answer the sign-in: %v", err)
	}
}

// signedIn reports whether r carries the current session's cookie.
func (g *fakeGrafana) signedIn(r *http.Request) bool {
	cookie, err := r.Cookie(sessionCookie)
	g.mu.Lock()
	defer g.mu.Unlock()
	return err == nil && !g.refuseSessions && g.session != "" && cookie.Value == g.session
}

// query answers a query as g's fields say.
func (g *fakeGrafana) query(w http.ResponseWriter, r *http.Request) {
	if !g.signedIn(r) {
		http.Error(w, `{"message":"Unauthorized"}`, http.StatusUnauthorized)
		return
	}
	n := g.queries.Add(1)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		g.t.Errorf("read the query: %v", err)
	}
	if g.bodies != nil {
		g.bodies <- body
	}
	answer := g.answer
	if n == 1 && g.firstAnswer != "" {
		answer = g.firstAnswer
	}
	if n == 1 {
		time.Sleep(g.firstDelay)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(g.status)
	if g.bodyDelay > 0 {
		if err := http.NewResponseController(w).Flush(); err != nil {
			g.t.Errorf("flush the headers: %v", err)
		}
		time.Sleep(g.bodyDelay)
	}
	if _, err := io.WriteString(w, answer); err != nil {
		g.t.Errorf("answer the query: %v", err)
	}
}

// testPanel returns the test dashboard's first panel, with two queries.
func testPanel(t *testing.T) Panel {
	t.Helper()
	panels, err := ParseDashboard([]byte(testDashboard))
	if err != nil {
		t.Fatalf("ParseDashboard: %v", err)
	}
	return panels[0]
}

func TestQuerySendsThePanelsQueriesAndCountsTheRows(t *testing.T) {
	bodies := make(chan []byte, 1)
	fake := &fakeGrafana{answer: testAnswer, bodies: bodies}
	grafana := newFakeGrafana(t, fake, testPassword)
	if err := grafana.SignIn(t.Context()); err != nil {
		t.Fatalf("SignIn: %v", err)
	}
	rows, _, err := grafana.Query(t.Context(), testPanel(t), testRange())
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if rows != 9 {
		t.Errorf("Query = %d rows, want 9", rows)
	}
	requireQueryRequest(t, <-bodies)
}

// requireQueryRequest fails the test unless body asks for the test panel's
// two queries, as they're held with Grafana's own fields added, over the
// test range.
func requireQueryRequest(t *testing.T, body []byte) {
	t.Helper()
	var req struct {
		From    string           `json:"from"`
		To      string           `json:"to"`
		Queries []map[string]any `json:"queries"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		t.Fatalf("decode request %s: %v", body, err)
	}
	if req.From != "1793491200000" || req.To != "1794096000000" {
		t.Errorf("request from %s to %s, want the test week in milliseconds", req.From, req.To)
	}
	if len(req.Queries) != 2 {
		t.Fatalf("request has %d queries, want 2", len(req.Queries))
	}
	for i, wantSQL := range []string{"SELECT 1", "SELECT 2"} {
		q := req.Queries[i]
		// A week over 1,000 points is a point every 604.8 s.
		if q["rawSql"] != wantSQL || q["datasource"] == nil || q["maxDataPoints"] != 1000.0 || q["intervalMs"] != 604800.0 {
			t.Errorf("query %d = %v, want %q with its datasource, 1000 points and a 604800 ms interval", i+1, q, wantSQL)
		}
	}
}

func TestQueryReportsFailures(t *testing.T) {
	tests := []struct {
		desc    string
		status  int
		answer  string
		wantErr string
	}{
		{
			desc:    "query error",
			status:  http.StatusOK,
			answer:  `{"results": {"A": {"status": 400, "error": "table events doesn't exist"}}}`,
			wantErr: `panel "Tasks": query A: table events doesn't exist`,
		},
		{
			desc:    "error answer",
			status:  http.StatusInternalServerError,
			answer:  `{"message": "datasource unavailable"}`,
			wantErr: `panel "Tasks": grafana answered 500: {"message": "datasource unavailable"}`,
		},
		{
			desc:    "not JSON",
			status:  http.StatusOK,
			answer:  `<html>`,
			wantErr: `panel "Tasks": decode answer`,
		},
	}
	panel := Panel{Title: "Tasks", Queries: []map[string]json.RawMessage{{"refId": json.RawMessage(`"A"`)}}}
	for _, tt := range tests {
		grafana := newFakeGrafana(t, &fakeGrafana{status: tt.status, answer: tt.answer}, testPassword)
		_, _, err := grafana.Query(t.Context(), panel, testRange())
		if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
			t.Errorf("%s: Query = %v, want an error holding %q", tt.desc, err, tt.wantErr)
		}
	}
}

// framesAnswer answers query C with a time series' frame, as Grafana's
// ClickHouse plugin answers one: a time field, and a requests field for each
// status, the two told apart by their labels; query B with a frame with no
// schema; and query A with a frame of a time, a string and a number field,
// the number null in one row, as Grafana answers a table.
const framesAnswer = `{"results": {
  "C": {"status": 200, "frames": [{
    "schema": {"fields": [{"name": "time", "type": "time"},
      {"name": "requests", "type": "number", "labels": {"status": "200"}}, {"name": "requests", "type": "number", "labels": {"status": "500"}}]},
    "data": {"values": [[1000, 2000], [10, 8], [0, 2]]}}]},
  "B": {"status": 200, "frames": [{"data": {"values": [[7]]}}]},
  "A": {"status": 200, "frames": [{
    "schema": {"fields": [{"name": "time", "type": "time"}, {"name": "status", "type": "string"}, {"name": "requests", "type": "number"}]},
    "data": {"values": [[1000, 2000], ["200", "500"], [10, null]]}}]}
}}`

// Frames returns every frame of the answer, query by query in the order of
// their refIds, each field named, typed and labelled as the frame's schema
// says, with its values as encoding/json decodes them; a frame with no schema
// keeps its values, unnamed. Like Query, it signs in again when Grafana
// answers 401: it never signed in here.
func TestFramesReturnsEachFieldsValues(t *testing.T) {
	grafana := newFakeGrafana(t, &fakeGrafana{answer: framesAnswer}, testPassword)
	frames, err := grafana.Frames(t.Context(), testPanel(t), testRange())
	if err != nil {
		t.Fatalf("Frames: %v", err)
	}
	want := []Frame{
		{Fields: []Field{
			{Name: "time", Type: "time", Values: []any{1000.0, 2000.0}},
			{Name: "status", Type: "string", Values: []any{"200", "500"}},
			{Name: "requests", Type: "number", Values: []any{10.0, nil}},
		}},
		{Fields: []Field{{Values: []any{7.0}}}},
		{Fields: []Field{
			{Name: "time", Type: "time", Values: []any{1000.0, 2000.0}},
			{Name: "requests", Type: "number", Labels: map[string]string{"status": "200"}, Values: []any{10.0, 8.0}},
			{Name: "requests", Type: "number", Labels: map[string]string{"status": "500"}, Values: []any{0.0, 2.0}},
		}},
	}
	if !reflect.DeepEqual(frames, want) {
		t.Errorf("Frames = %+v, want %+v", frames, want)
	}
}

// Frames fails as Query does, naming the panel: on a query's error, and on an
// answer that isn't a 200.
func TestFramesReportsFailures(t *testing.T) {
	for _, r := range []struct {
		status          int
		answer, wantErr string
	}{
		{http.StatusOK, `{"results": {"A": {"status": 400, "error": "table events doesn't exist"}}}`, `panel "Tasks": query A: table events doesn't exist`},
		{http.StatusInternalServerError, `{"message": "datasource unavailable"}`, `panel "Tasks": grafana answered 500: {"message": "datasource unavailable"}`},
	} {
		grafana := newFakeGrafana(t, &fakeGrafana{status: r.status, answer: r.answer}, testPassword)
		if _, err := grafana.Frames(t.Context(), testPanel(t), testRange()); err == nil || !strings.Contains(err.Error(), r.wantErr) {
			t.Errorf("Frames = %v, want an error holding %q", err, r.wantErr)
		}
	}
}

// A query that Grafana answers 401, as when its session has ended, signs in
// again and runs once more.
func TestQuerySignsInAgainWhenTheSessionHasEnded(t *testing.T) {
	fake := &fakeGrafana{answer: testAnswer}
	grafana := newFakeGrafana(t, fake, testPassword)
	// Never signed in: the first answer is a 401.
	rows, _, err := grafana.Query(t.Context(), testPanel(t), testRange())
	if err != nil || rows != 9 {
		t.Fatalf("Query = %d rows, %v; want 9 rows", rows, err)
	}
	if n := fake.signIns.Load(); n != 1 {
		t.Errorf("signed in %d times, want once", n)
	}
}

// A session Grafana keeps refusing fails the query after one more sign-in,
// rather than signing in again and again.
func TestQuerySignsInAgainOnlyOnce(t *testing.T) {
	fake := &fakeGrafana{answer: testAnswer, refuseSessions: true}
	grafana := newFakeGrafana(t, fake, testPassword)
	_, _, err := grafana.Query(t.Context(), testPanel(t), testRange())
	if err == nil || !strings.Contains(err.Error(), "grafana answered 401") {
		t.Errorf("Query = %v, want the 401 named", err)
	}
	if n := fake.signIns.Load(); n != 1 {
		t.Errorf("signed in %d times, want once", n)
	}
}

func TestSignInReportsAWrongPassword(t *testing.T) {
	const wrong = "qqqqqqqqqqqq"
	grafana := newFakeGrafana(t, &fakeGrafana{answer: testAnswer}, wrong)
	err := grafana.SignIn(t.Context())
	if err == nil || !strings.Contains(err.Error(), "sign in as viewer: grafana answered 401") || strings.Contains(err.Error(), wrong) {
		t.Errorf("SignIn = %v, want the 401 named, without the password", err)
	}
}

// newRedirectTarget starts a server, closed when the test ends, that fails
// the test if it gets any request, and returns its URL.
func newRedirectTarget(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("the redirect's target got %s %s, want no request", r.Method, r.URL.Path)
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// A sign-in Grafana answers with a redirect, as a Grafana that enforces its
// domain does, fails naming the status and where it points, without the
// password, and the redirect isn't followed.
func TestSignInRefusesARedirect(t *testing.T) {
	location := newRedirectTarget(t) + "/login"
	grafana := newFakeGrafana(t, &fakeGrafana{answer: testAnswer, redirects: map[string]string{"/login": location}}, testPassword)
	err := grafana.SignIn(t.Context())
	want := "sign in as viewer: grafana answered 301, redirecting to " + location
	if err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), testPassword) {
		t.Errorf("SignIn = %v, want an error holding %q, without the password", err, want)
	}
}

// A query Grafana answers with a redirect fails naming the status and where
// it points, and the redirect isn't followed.
func TestQueryRefusesARedirect(t *testing.T) {
	location := newRedirectTarget(t) + "/api/ds/query"
	grafana := newFakeGrafana(t, &fakeGrafana{answer: testAnswer, redirects: map[string]string{"/api/ds/query": location}}, testPassword)
	if err := grafana.SignIn(t.Context()); err != nil {
		t.Fatalf("SignIn: %v", err)
	}
	_, _, err := grafana.Query(t.Context(), testPanel(t), testRange())
	want := `panel "Tasks": grafana answered 301, redirecting to ` + location
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("Query = %v, want an error holding %q", err, want)
	}
}

// Measure signs in once, outside the timed runs, then sends its warm-up and
// every run with the session's cookie and no password.
func TestMeasureSignsInOnceThenTimesEachRun(t *testing.T) {
	fake := &fakeGrafana{answer: testAnswer}
	got, err := newFakeGrafana(t, fake, testPassword).Measure(t.Context(), testPanel(t), testRange(), 5)
	if err != nil {
		t.Fatalf("Measure: %v", err)
	}
	if signIns, queries := fake.signIns.Load(), fake.queries.Load(); signIns != 1 || queries != 6 {
		t.Errorf("Measure signed in %d times and sent %d queries, want once and 6: a warm-up and 5 runs", signIns, queries)
	}
	if got.Title != "Tasks" || got.Rows != 9 {
		t.Errorf("Measure = %+v, want Tasks with 9 rows", got)
	}
}

// A round trip lasts until the whole answer is read: a timer stopped at the
// headers would miss the body's 30 ms.
func TestQueryTimesTheWholeAnswer(t *testing.T) {
	const bodyDelay = 30 * time.Millisecond
	grafana := newFakeGrafana(t, &fakeGrafana{answer: testAnswer, bodyDelay: bodyDelay}, testPassword)
	if err := grafana.SignIn(t.Context()); err != nil {
		t.Fatalf("SignIn: %v", err)
	}
	_, elapsed, err := grafana.Query(t.Context(), testPanel(t), testRange())
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if elapsed < bodyDelay {
		t.Errorf("Query took %v, want at least the body's %v", elapsed, bodyDelay)
	}
}

// The warm-up is neither timed nor counted: a warm-up that takes 500 ms and
// answers with one row leaves the longest run short, and the rows the timed
// runs'.
func TestMeasureTimesOnlyTheRunsAfterTheWarmUp(t *testing.T) {
	const warmUpDelay = 500 * time.Millisecond
	fake := &fakeGrafana{answer: testAnswer, firstAnswer: oneRowAnswer, firstDelay: warmUpDelay}
	got, err := newFakeGrafana(t, fake, testPassword).Measure(t.Context(), testPanel(t), testRange(), 3)
	if err != nil {
		t.Fatalf("Measure: %v", err)
	}
	if got.Max >= warmUpDelay {
		t.Errorf("longest timed run %v, want it under the warm-up's %v", got.Max, warmUpDelay)
	}
	if got.Rows != 9 {
		t.Errorf("Measure counted %d rows, want the timed runs' 9, not the warm-up's 1", got.Rows)
	}
}

func TestMeasureRejectsNoRuns(t *testing.T) {
	fake := &fakeGrafana{answer: testAnswer}
	if _, err := newFakeGrafana(t, fake, testPassword).Measure(t.Context(), Panel{Title: "Tasks"}, testRange(), 0); err == nil {
		t.Error("Measure with 0 runs succeeded, want an error")
	}
	if signIns, queries := fake.signIns.Load(), fake.queries.Load(); signIns != 0 || queries != 0 {
		t.Errorf("Measure with 0 runs signed in %d times and sent %d queries, want none", signIns, queries)
	}
}

func TestSummarize(t *testing.T) {
	ms := time.Millisecond
	tests := []struct {
		times                 []time.Duration
		median, short, longer time.Duration
	}{
		{[]time.Duration{30 * ms, 10 * ms, 20 * ms}, 20 * ms, 10 * ms, 30 * ms},
		{[]time.Duration{40 * ms, 10 * ms, 30 * ms, 20 * ms}, 25 * ms, 10 * ms, 40 * ms},
		{[]time.Duration{7 * ms}, 7 * ms, 7 * ms, 7 * ms},
	}
	for _, tt := range tests {
		median, shortest, longest := summarize(tt.times)
		if median != tt.median || shortest != tt.short || longest != tt.longer {
			t.Errorf("summarize(%v) = %v, %v, %v; want %v, %v, %v", tt.times, median, shortest, longest, tt.median, tt.short, tt.longer)
		}
	}
}

// The password goes to Grafana when signing in, so only Grafana on the
// loopback interface may get it, and a URL that holds one is refused without
// being quoted.
func TestNewGrafanaAcceptsOnlyTheLoopbackInterface(t *testing.T) {
	tests := []struct {
		base string
		ok   bool
	}{
		{"http://127.0.0.1:3000", true},
		{"http://localhost:3000/", true},
		{"https://[::1]:3000", true},
		// Go's proxy settings exempt only localhost in lower case.
		{"http://LOCALHOST:3000", false},
		{"http://LocalHost:3000", false},
		{"http://10.0.0.1:3000", false},
		{"http://grafana.example:3000", false},
		{"ftp://127.0.0.1:3000", false},
		{"http://admin:pw-in-url@127.0.0.1:3000", false},
	}
	for _, tt := range tests {
		_, err := NewGrafana(http.DefaultClient, tt.base, testUser, testPassword)
		if (err == nil) != tt.ok {
			t.Errorf("NewGrafana(%q) = %v, want accepted: %t", tt.base, err, tt.ok)
		}
		if err != nil && strings.Contains(err.Error(), "pw-in-url") {
			t.Errorf("NewGrafana(%q) error %q quotes the URL", tt.base, err)
		}
	}
}

// NewGrafana keeps its session in a cookie jar, and its refusal of
// redirects, on a copy of the client, so the caller's client is left as it
// was.
func TestNewGrafanaLeavesTheCallersClientAlone(t *testing.T) {
	client := &http.Client{}
	if _, err := NewGrafana(client, "http://127.0.0.1:3000", testUser, testPassword); err != nil {
		t.Fatalf("NewGrafana: %v", err)
	}
	if client.Jar != nil || client.CheckRedirect != nil {
		t.Error("NewGrafana gave the caller's client a cookie jar or a CheckRedirect, want it left alone")
	}
}

func TestWriteTable(t *testing.T) {
	var b strings.Builder
	results := []Result{{Title: "Tasks", Rows: 7, Median: 12345 * time.Microsecond, Min: 10 * time.Millisecond, Max: 20 * time.Millisecond}}
	if err := WriteTable(&b, results); err != nil {
		t.Fatalf("WriteTable: %v", err)
	}
	want := "| Panel | Rows | Median | Min | Max |\n|---|---|---|---|---|\n| Tasks | 7 | 12.3 ms | 10.0 ms | 20.0 ms |\n"
	if b.String() != want {
		t.Errorf("WriteTable wrote\n%s\nwant\n%s", b.String(), want)
	}
}
