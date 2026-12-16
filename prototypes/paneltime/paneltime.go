// Package paneltime measures a Grafana dashboard's panel queries: it sends each
// panel's queries to Grafana's POST /api/ds/query, as the dashboard does, and
// times the round trips, or returns the frames Grafana answers with, for a
// test that reads a panel's values. It knows nothing of any store, so every
// prototype's dashboard is measured the same way, through Grafana and its
// datasource plugin.
package paneltime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	// maxDataPoints is the most points a query is asked for, as from a panel
	// 1,000 pixels wide.
	maxDataPoints = 1000
	// maxAnswerBytes bounds how much of Grafana's answer is read.
	maxAnswerBytes = 64 << 20
	// maxMessageBytes bounds how much of an error answer an error quotes.
	maxMessageBytes = 512
)

// Panel is a dashboard panel that queries a datasource.
type Panel struct {
	Title string
	// Queries are the panel's targets as the dashboard holds them, each with
	// its datasource.
	Queries []map[string]json.RawMessage
}

// dashboardJSON is the part of a dashboard's JSON model paneltime reads.
type dashboardJSON struct {
	Panels []panelJSON `json:"panels"`
}

type panelJSON struct {
	Title      string                       `json:"title"`
	Datasource json.RawMessage              `json:"datasource"`
	Targets    []map[string]json.RawMessage `json:"targets"`
	// Panels are a collapsed row's panels.
	Panels []panelJSON `json:"panels"`
}

// ParseDashboard returns the panels of a dashboard's JSON model that have
// queries, in order, those in collapsed rows included. A query without a
// datasource gets its panel's, as Grafana does. Dashboard variables aren't
// expanded: a query is sent as the dashboard holds it.
func ParseDashboard(data []byte) ([]Panel, error) {
	var d dashboardJSON
	if err := json.Unmarshal(data, &d); err != nil {
		return nil, fmt.Errorf("decode dashboard: %w", err)
	}
	var panels []Panel
	for _, p := range flatten(d.Panels) {
		panel, err := newPanel(p)
		if err != nil {
			return nil, err
		}
		if len(panel.Queries) > 0 {
			panels = append(panels, panel)
		}
	}
	return panels, nil
}

// flatten returns panels with each collapsed row's panels after the row.
func flatten(panels []panelJSON) []panelJSON {
	var flat []panelJSON
	for _, p := range panels {
		flat = append(flat, p)
		flat = append(flat, p.Panels...)
	}
	return flat
}

// newPanel returns p's queries, each given p's datasource if it has none.
func newPanel(p panelJSON) (Panel, error) {
	panel := Panel{Title: p.Title}
	for i, target := range p.Targets {
		query := make(map[string]json.RawMessage, len(target)+1)
		maps.Copy(query, target)
		if isNull(query["datasource"]) {
			query["datasource"] = p.Datasource
		}
		if isNull(query["datasource"]) {
			return Panel{}, fmt.Errorf("panel %q: query %d has no datasource", p.Title, i+1)
		}
		panel.Queries = append(panel.Queries, query)
	}
	return panel, nil
}

// isNull reports whether raw, a member's JSON value, is absent or null.
func isNull(raw json.RawMessage) bool {
	return len(raw) == 0 || string(raw) == "null"
}

// Grafana sends queries to a Grafana server on the loopback interface, in a
// session it signs in to once, as a dashboard's viewer does. A request signed
// with the password instead would make Grafana hash the password again for
// each one, and that time would land in every measurement.
type Grafana struct {
	// client keeps the session's cookie in its jar.
	client   *http.Client
	loginURL string
	queryURL string
	user     string
	password string
}

// NewGrafana returns a client of the Grafana at base, an http or https URL on
// the loopback interface, since the password goes to it when signing in. It
// sends its requests through a copy of client with a cookie jar of its own,
// which never follows a redirect unless client sets its own CheckRedirect: a
// redirect could take the password, or the session's cookie, to another host.
func NewGrafana(client *http.Client, base, user, password string) (*Grafana, error) {
	u, err := url.Parse(base)
	if err != nil || !isLoopbackHTTP(u) {
		// The URL isn't quoted: it could hold a password.
		return nil, errors.New("grafana URL: want http:// or https:// on the loopback interface, with no user")
	}
	jar, err := cookiejar.New(nil)
	if err != nil {
		return nil, fmt.Errorf("make a cookie jar: %w", err)
	}
	session := *client
	session.Jar = jar
	if session.CheckRedirect == nil {
		session.CheckRedirect = refuseRedirect
	}
	return &Grafana{
		client:   &session,
		loginURL: u.JoinPath("login").String(),
		queryURL: u.JoinPath("api", "ds", "query").String(),
		user:     user,
		password: password,
	}, nil
}

// SignIn signs in to Grafana with POST /login, which answers with the
// session's cookie, kept in the client's jar for every later request.
func (g *Grafana) SignIn(ctx context.Context) error {
	body, err := json.Marshal(map[string]string{"user": g.user, "password": g.password})
	if err != nil {
		return fmt.Errorf("sign in: encode: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.loginURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("sign in: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	answer, status, err := g.send(req)
	if err != nil {
		return fmt.Errorf("sign in as %s: %w", g.user, err)
	}
	if status != http.StatusOK {
		return fmt.Errorf("sign in as %s: grafana answered %d: %s", g.user, status, bounded(answer))
	}
	return nil
}

// isLoopbackHTTP reports whether u is an http or https URL with no user, on
// localhost or a loopback address. Only localhost in lower case counts: Go's
// proxy settings exempt that spelling alone, so another would let a proxy
// from the environment receive the password.
func isLoopbackHTTP(u *url.URL) bool {
	if (u.Scheme != "http" && u.Scheme != "https") || u.User != nil {
		return false
	}
	host := u.Hostname()
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// TimeRange is the dashboard time range queries run over.
type TimeRange struct {
	From, To time.Time
}

// queryRequest is the body of POST /api/ds/query.
type queryRequest struct {
	// From and To are milliseconds since the Unix epoch.
	From    string                       `json:"from"`
	To      string                       `json:"to"`
	Queries []map[string]json.RawMessage `json:"queries"`
}

// queryResponse is the part of /api/ds/query's answer paneltime reads.
type queryResponse struct {
	Results map[string]queryResult `json:"results"`
}

type queryResult struct {
	Error  string      `json:"error"`
	Frames []frameJSON `json:"frames"`
}

type frameJSON struct {
	Schema struct {
		// Fields name, type and label the frame's fields, in the order of
		// Values.
		Fields []struct {
			Name   string            `json:"name"`
			Type   string            `json:"type"`
			Labels map[string]string `json:"labels"`
		} `json:"fields"`
	} `json:"schema"`
	Data struct {
		// Values holds a frame's fields, each an array with a value a row.
		Values []json.RawMessage `json:"values"`
	} `json:"data"`
}

// Frame is one of the frames Grafana answers a query with: its fields, in
// order.
type Frame struct {
	Fields []Field
}

// Field is one of a Frame's fields: its name and its type as Grafana gives
// them, such as time, number or string; its labels, which tell apart the
// fields of one name that a datasource makes from a time series' rows, one a
// series, such as a status code's; and its values, a row each, as
// encoding/json decodes them: a time as a float64 of milliseconds since the
// Unix epoch, a number as a float64, a string, or nil for a null.
type Field struct {
	Name, Type string
	Labels     map[string]string
	Values     []any
}

// Query runs panel's queries over tr in one request, as the dashboard does,
// and returns the rows Grafana answered with, across every frame, and the
// round trip: from sending the request to reading the whole answer. If
// Grafana answers 401, the session has ended, as when Grafana restarts: it
// signs in again, once, and the round trip it returns is the retry's.
func (g *Grafana) Query(ctx context.Context, panel Panel, tr TimeRange) (int, time.Duration, error) {
	answer, elapsed, err := g.answer(ctx, panel, tr)
	if err != nil {
		return 0, 0, fmt.Errorf("panel %q: %w", panel.Title, err)
	}
	rows, err := countRows(answer)
	if err != nil {
		return 0, 0, fmt.Errorf("panel %q: %w", panel.Title, err)
	}
	return rows, elapsed, nil
}

// Frames runs panel's queries over tr, as Query does, and returns the frames
// Grafana answered with, query by query in the order of their refIds, so a
// caller can read the values a panel shows, not only count its rows.
func (g *Grafana) Frames(ctx context.Context, panel Panel, tr TimeRange) ([]Frame, error) {
	answer, _, err := g.answer(ctx, panel, tr)
	if err != nil {
		return nil, fmt.Errorf("panel %q: %w", panel.Title, err)
	}
	frames, err := decodeFrames(answer)
	if err != nil {
		return nil, fmt.Errorf("panel %q: %w", panel.Title, err)
	}
	return frames, nil
}

// answer sends panel's queries over tr and returns Grafana's answer, which
// must be a 200, and the round trip. If Grafana answers 401, it signs in
// again, once, and returns the retry's answer and round trip.
func (g *Grafana) answer(ctx context.Context, panel Panel, tr TimeRange) ([]byte, time.Duration, error) {
	answer, status, elapsed, err := g.timedQuery(ctx, panel, tr)
	if err == nil && status == http.StatusUnauthorized {
		if err := g.SignIn(ctx); err != nil {
			return nil, 0, err
		}
		answer, status, elapsed, err = g.timedQuery(ctx, panel, tr)
	}
	if err != nil {
		return nil, 0, err
	}
	if status != http.StatusOK {
		return nil, 0, fmt.Errorf("grafana answered %d: %s", status, bounded(answer))
	}
	return answer, elapsed, nil
}

// timedQuery sends panel's queries over tr and returns Grafana's answer, its
// status, and the round trip, timed from sending the request to reading the
// whole answer.
func (g *Grafana) timedQuery(ctx context.Context, panel Panel, tr TimeRange) ([]byte, int, time.Duration, error) {
	req, err := g.newQueryRequest(ctx, panel, tr)
	if err != nil {
		return nil, 0, 0, err
	}
	start := time.Now()
	answer, status, err := g.send(req)
	return answer, status, time.Since(start), err
}

// newQueryRequest returns the request that runs panel's queries over tr.
func (g *Grafana) newQueryRequest(ctx context.Context, panel Panel, tr TimeRange) (*http.Request, error) {
	interval := max(1, tr.To.Sub(tr.From).Milliseconds()/maxDataPoints)
	body := queryRequest{
		From: strconv.FormatInt(tr.From.UnixMilli(), 10),
		To:   strconv.FormatInt(tr.To.UnixMilli(), 10),
	}
	for _, q := range panel.Queries {
		query := make(map[string]json.RawMessage, len(q)+2)
		// Grafana sends these for every panel query; a query's own win.
		query["maxDataPoints"] = json.RawMessage(strconv.Itoa(maxDataPoints))
		query["intervalMs"] = json.RawMessage(strconv.FormatInt(interval, 10))
		maps.Copy(query, q)
		body.Queries = append(body.Queries, query)
	}
	encoded, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("panel %q: encode queries: %w", panel.Title, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.queryURL, bytes.NewReader(encoded))
	if err != nil {
		return nil, fmt.Errorf("panel %q: %w", panel.Title, err)
	}
	// No password: the session's cookie, from the jar, signs it.
	req.Header.Set("Content-Type", "application/json")
	return req, nil
}

// send sends req and returns the answer's status and body, read whole up to
// maxAnswerBytes. A redirect is an error, since the session doesn't follow
// one.
func (g *Grafana) send(req *http.Request) (answer []byte, status int, err error) {
	resp, err := g.client.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer func() { err = errors.Join(err, resp.Body.Close()) }()
	if resp.StatusCode/100 == 3 {
		return nil, 0, redirectError(resp)
	}
	answer, err = io.ReadAll(io.LimitReader(resp.Body, maxAnswerBytes))
	if err != nil {
		return nil, 0, fmt.Errorf("read answer: %w", err)
	}
	return answer, resp.StatusCode, nil
}

// refuseRedirect is a client's CheckRedirect that hands back a redirect as
// the answer instead of following it.
func refuseRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

// redirectError returns the error for resp, a redirect: its status, and where
// it points, if it says.
func redirectError(resp *http.Response) error {
	location := resp.Header.Get("Location")
	if location == "" {
		return fmt.Errorf("grafana answered %d, a redirect, which isn't followed", resp.StatusCode)
	}
	return fmt.Errorf("grafana answered %d, redirecting to %s: use that host in Grafana's URL", resp.StatusCode, bounded([]byte(location)))
}

// eachResult decodes answer, an /api/ds/query answer, and calls fn with each
// query's frames, query by query in the order of their refIds. It returns the
// first query error answer reports, or the first error fn returns, naming the
// query's refId.
func eachResult(answer []byte, fn func(frames []frameJSON) error) error {
	var resp queryResponse
	if err := json.Unmarshal(answer, &resp); err != nil {
		return fmt.Errorf("decode answer: %w", err)
	}
	for _, refID := range slices.Sorted(maps.Keys(resp.Results)) {
		result := resp.Results[refID]
		if result.Error != "" {
			return fmt.Errorf("query %s: %s", refID, result.Error)
		}
		if err := fn(result.Frames); err != nil {
			return fmt.Errorf("query %s: %w", refID, err)
		}
	}
	return nil
}

// countRows returns the rows in every frame of answer, an /api/ds/query
// answer, or the first query error it reports.
func countRows(answer []byte) (int, error) {
	rows := 0
	err := eachResult(answer, func(frames []frameJSON) error {
		n, err := frameRows(frames)
		rows += n
		return err
	})
	if err != nil {
		return 0, err
	}
	return rows, nil
}

// decodeFrames returns every frame of answer, an /api/ds/query answer, query
// by query in the order of their refIds, or the first query error it reports.
func decodeFrames(answer []byte) ([]Frame, error) {
	var decoded []Frame
	err := eachResult(answer, func(frames []frameJSON) error {
		for _, f := range frames {
			frame, err := f.decode()
			if err != nil {
				return err
			}
			decoded = append(decoded, frame)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return decoded, nil
}

// decode returns f as a Frame: each of its values arrays, decoded, named,
// typed and labelled by the schema's field at the same place, if the schema
// has one.
func (f frameJSON) decode() (Frame, error) {
	fields := make([]Field, len(f.Data.Values))
	for i, raw := range f.Data.Values {
		if err := json.Unmarshal(raw, &fields[i].Values); err != nil {
			return Frame{}, fmt.Errorf("decode frame values: %w", err)
		}
		if i < len(f.Schema.Fields) {
			schema := f.Schema.Fields[i]
			fields[i].Name, fields[i].Type, fields[i].Labels = schema.Name, schema.Type, schema.Labels
		}
	}
	return Frame{Fields: fields}, nil
}

// frameRows returns the rows in frames: the length of each frame's first
// field.
func frameRows(frames []frameJSON) (int, error) {
	rows := 0
	for _, f := range frames {
		if len(f.Data.Values) == 0 {
			continue
		}
		var values []json.RawMessage
		if err := json.Unmarshal(f.Data.Values[0], &values); err != nil {
			return 0, fmt.Errorf("decode frame values: %w", err)
		}
		rows += len(values)
	}
	return rows, nil
}

// bounded returns b as text, cut to maxMessageBytes.
func bounded(b []byte) string {
	msg := strings.TrimSpace(string(b))
	if len(msg) <= maxMessageBytes {
		return msg
	}
	return msg[:maxMessageBytes] + "..."
}

// Result is a panel's measurement.
type Result struct {
	Title string
	// Rows is the number of rows the panel's queries answered with.
	Rows int
	// Median, Min and Max are the timed runs' round trips.
	Median, Min, Max time.Duration
}

// Measure signs in, runs panel's queries once to warm up, then runs them more
// times, each timed, and returns the rows the last run answered with and the
// runs' median, shortest and longest round trips. Neither the sign-in nor the
// warm-up is timed.
func (g *Grafana) Measure(ctx context.Context, panel Panel, tr TimeRange, runs int) (Result, error) {
	if runs < 1 {
		return Result{}, fmt.Errorf("runs %d, want at least 1", runs)
	}
	if err := g.SignIn(ctx); err != nil {
		return Result{}, err
	}
	if _, _, err := g.Query(ctx, panel, tr); err != nil {
		return Result{}, fmt.Errorf("warm-up: %w", err)
	}
	times := make([]time.Duration, 0, runs)
	rows := 0
	for range runs {
		n, elapsed, err := g.Query(ctx, panel, tr)
		if err != nil {
			return Result{}, err
		}
		rows = n
		times = append(times, elapsed)
	}
	median, shortest, longest := summarize(times)
	return Result{Title: panel.Title, Rows: rows, Median: median, Min: shortest, Max: longest}, nil
}

// summarize returns the median, shortest and longest of times, which mustn't
// be empty. The median of an even count is the mean of the middle two.
func summarize(times []time.Duration) (median, shortest, longest time.Duration) {
	sorted := slices.Sorted(slices.Values(times))
	mid := len(sorted) / 2
	median = sorted[mid]
	if len(sorted)%2 == 0 {
		median = (sorted[mid-1] + sorted[mid]) / 2
	}
	return median, sorted[0], sorted[len(sorted)-1]
}

// WriteTable writes results as a Markdown table, a row a panel, with times in
// milliseconds.
func WriteTable(w io.Writer, results []Result) error {
	var b strings.Builder
	b.WriteString("| Panel | Rows | Median | Min | Max |\n|---|---|---|---|---|\n")
	for _, r := range results {
		fmt.Fprintf(&b, "| %s | %d | %s | %s | %s |\n", r.Title, r.Rows, millis(r.Median), millis(r.Min), millis(r.Max))
	}
	if _, err := io.WriteString(w, b.String()); err != nil {
		return fmt.Errorf("write table: %w", err)
	}
	return nil
}

// millis returns d in milliseconds, to a tenth.
func millis(d time.Duration) string {
	return strconv.FormatFloat(float64(d)/float64(time.Millisecond), 'f', 1, 64) + " ms"
}
