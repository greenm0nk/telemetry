// Package grafanatest helps the stack tests read a dashboard's panels
// through the shared Grafana as someone opening it does: signed in as viewer,
// with a client no proxy sees, once Grafana has refused a query with no
// session, over the range the dashboard opens with.
package grafanatest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/paneltime"
)

const (
	// URL is the shared Grafana, by the one name it answers for: it
	// redirects a request for 127.0.0.1, and the client follows no redirect.
	URL = "http://localhost:3000"
	// Viewer is the account people sign in as, the one
	// grafana/sync-viewer.sh makes.
	Viewer = "viewer"
	// requestTimeout bounds one panel's round trip, past the datasource's
	// queryTimeout of 60 s, so a query that runs out of time answers with its
	// error first.
	requestTimeout = 90 * time.Second
)

// Client returns the client the tests send Grafana their queries with: no
// proxy from the environment sees them, each round trip is bounded, and
// paneltime.NewGrafana makes it follow no redirect.
func Client() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	return &http.Client{Transport: transport, Timeout: requestTimeout}
}

// RequireSignInNeeded fails the test, and stops it there, unless the Grafana
// at url answers a query with no session with a 401, as signInProblem
// checks: whatever answered otherwise mustn't be sent a password next.
func RequireSignInNeeded(t testing.TB, url string) {
	t.Helper()
	problem, err := signInProblem(t.Context(), url)
	if err != nil {
		t.Fatalf("query Grafana at %s with no session: %v", url, err)
	}
	if problem != "" {
		t.Fatal(problem)
	}
}

// signInProblem sends the Grafana at url a query with no session, and returns
// a problem unless it answers with a 401, as it does each request from a
// caller with no password: with anonymous access on, it would take the query.
func signInProblem(ctx context.Context, url string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+"/api/ds/query", strings.NewReader("{}"))
	if err != nil {
		return "", fmt.Errorf("build the query: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := Client().Do(req)
	if err != nil {
		return "", err
	}
	if err := resp.Body.Close(); err != nil {
		return "", fmt.Errorf("close the answer: %w", err)
	}
	if resp.StatusCode == http.StatusUnauthorized {
		return "", nil
	}
	return fmt.Sprintf("a query with no session: %d %s, want 401, so a caller with no password reads no datasource", resp.StatusCode, http.StatusText(resp.StatusCode)), nil
}

// SignIn returns a client of the Grafana at url signed in as user, with
// password, once RequireSignInNeeded has seen it refuse a query with no
// session, and sends password nowhere if it hasn't. The caller fetches
// password itself, and never prints it.
func SignIn(t testing.TB, url, user, password string) *paneltime.Grafana {
	t.Helper()
	RequireSignInNeeded(t, url)
	grafana, err := paneltime.NewGrafana(Client(), url, user, password)
	if err != nil {
		t.Fatalf("NewGrafana: %v", err)
	}
	if err := grafana.SignIn(t.Context()); err != nil {
		t.Fatalf("%v; grafana/sync-viewer.sh sets the viewer file's password as Grafana starts, so after set-password.sh, restart grafana", err)
	}
	return grafana
}

// OpeningSpan returns how far back the range dashboard, a dashboard's JSON,
// opens with reaches, failing the test unless the range is relative, from
// now-<duration> to now, as openingSpan reads it.
func OpeningSpan(t testing.TB, dashboard []byte) time.Duration {
	t.Helper()
	var d struct {
		Time struct {
			From string `json:"from"`
			To   string `json:"to"`
		} `json:"time"`
	}
	if err := json.Unmarshal(dashboard, &d); err != nil {
		t.Fatalf("decode the dashboard: %v", err)
	}
	span, err := openingSpan(d.Time.From, d.Time.To)
	if err != nil {
		t.Fatalf("the dashboard's range: %v", err)
	}
	return span
}

// openingSpan returns how far back a range from Grafana's now-<duration> to
// now reaches, the duration as Go's time.ParseDuration reads it, and an error
// for another range, or a duration that isn't above 0.
func openingSpan(from, to string) (time.Duration, error) {
	rest, ok := strings.CutPrefix(from, "now-")
	if !ok || to != "now" {
		return 0, fmt.Errorf("from %q to %q, want from now-<duration> to now", from, to)
	}
	span, err := time.ParseDuration(rest)
	if err != nil {
		return 0, fmt.Errorf("from %q: %w", from, err)
	}
	if span <= 0 {
		return 0, errors.New("from " + from + ", want a duration above 0")
	}
	return span, nil
}

// Link is a link at the top of a dashboard, as its JSON holds it.
type Link struct {
	Title string `json:"title"`
	// URL is the page it opens, a path from Grafana's root.
	URL string `json:"url"`
}

// LinkedRange returns the range of the one of links, a dashboard's, that has
// one, failing the test unless there's exactly one. Each scorecard links to the
// generator's simulated week this way.
func LinkedRange(t testing.TB, links []Link) paneltime.TimeRange {
	t.Helper()
	linked, err := linkedRange(links)
	if err != nil {
		t.Fatalf("the dashboard's links: %v", err)
	}
	return linked
}

// linkedRange returns the range of the one link that has one: from and to in
// its URL's query, in Unix milliseconds.
func linkedRange(links []Link) (paneltime.TimeRange, error) {
	var ranges []paneltime.TimeRange
	for _, link := range links {
		u, err := url.Parse(link.URL)
		if err != nil {
			return paneltime.TimeRange{}, fmt.Errorf("link %q: %w", link.Title, err)
		}
		query := u.Query()
		if !query.Has("from") {
			continue
		}
		from, errFrom := strconv.ParseInt(query.Get("from"), 10, 64)
		to, errTo := strconv.ParseInt(query.Get("to"), 10, 64)
		if err := errors.Join(errFrom, errTo); err != nil {
			return paneltime.TimeRange{}, fmt.Errorf("link %q: %w", link.Title, err)
		}
		ranges = append(ranges, paneltime.TimeRange{From: time.UnixMilli(from).UTC(), To: time.UnixMilli(to).UTC()})
	}
	if len(ranges) != 1 {
		return paneltime.TimeRange{}, fmt.Errorf("%d links hold a time range, want 1", len(ranges))
	}
	return ranges[0], nil
}
