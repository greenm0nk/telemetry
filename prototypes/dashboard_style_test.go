package prototypes

import (
	"encoding/json"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/grafana/grafanatest"
	"github.com/greenm0nk/telemetry/prototypes/paneltime"
)

// styleDashboard is one of the dashboards with the Style dropdown: its file,
// and legend, which returns the legend rules of one of its time-series
// panels, the overrides that name each series again as it was named before
// the rename added the style. They depend on how its datasource names the
// series: Postgres by the query's metric column, the app version, and the
// ClickHouse plugin by the value column, with the app version as a label, so
// a scorecard's one rule names every series by an expression of its field, as
// fieldLegend gives it, while Prometheus names a series only by its query's
// legendFormat, which the rename replaces, so the ops dashboard has a rule
// for each query, as queryLegends gives them.
type styleDashboard struct {
	file   string
	legend func(styledPanel) []any
}

// styleDashboards are the dashboards with the Style dropdown. Every style
// rule but the legend's is the same in each.
var styleDashboards = []styleDashboard{
	{"grafana/dashboards/postgres/scorecard.json", fieldLegend("${__field.name}")},
	{"grafana/dashboards/clickhouse/scorecard.json", fieldLegend("${__field.labels.app_version}")},
	{"grafana/dashboards/ops/ingest-ops.json", queryLegends},
}

// styleVariable is the Style dropdown each of styleDashboards defines: lines,
// the default, bars or points. An address can set it to any other value too,
// which is why no query holds it, and why styleTransformations writes it
// percent-encoded.
const styleVariable = `{
	"name": "style", "label": "Style", "type": "custom",
	"query": "Lines : lines,Bars : bars,Points : points",
	"current": {"text": "Lines", "value": "lines"},
	"options": [
		{"text": "Lines", "value": "lines", "selected": true},
		{"text": "Bars", "value": "bars", "selected": false},
		{"text": "Points", "value": "points", "selected": false}
	],
	"multi": false, "includeAll": false, "allowCustomValue": false, "hide": 0, "skipUrlSync": false
}`

// styleTransformations are each time-series panel's transformations: a
// rename, in the browser, that adds the style picked to each series' name,
// for styleOverrides to match. Grafana fills a variable in to a
// transformation's text, but not to a draw style or an override's matcher.
// It fills it in to the transformations' JSON text as a whole, so a raw value
// holding a quote could end the string and break every panel, or add
// transformations of its own. Percent-encoded, a value is only letters,
// digits and -_.~%, and lines, bars and points stay as they are.
const styleTransformations = `[{"id": "renameByRegex", "options": {"regex": "(.*)", "renamePattern": "$1 ${style:percentencode}"}}]`

// styleOverrides are the overrides each time-series panel starts with, before
// its dashboard's legend rules: bars for a series whose name the rename ended
// with " bars", see-through and from 0, since every series' bar for a
// timestamp stands in one place, each starting at its point and covering the
// first half of the gap to the next; points for one ending " points"; and
// lines, the panel's default, for the rest. Grafana anchors a name's regex at
// both ends, so each matches the whole name. Grafana centres a bar on its
// point by default, which cuts the range's first bar in half; a barAlignment
// of 1 starts each bar at its point. Grafana's default bar width is 0.6 of
// the gap between points, and its tooltip follows the nearest point, so
// hovering over a bar's last tenth of a gap showed the next point's values;
// a barWidthFactor of 0.5 ends each bar half-way to the next point, where the
// nearest point changes: on a scorecard, whose day's point is its 00:00, at
// the day's noon. A name's regex reads a series' display name, so the legend
// rules come after these: before them, a legend rule would hide the style
// from their regexes.
const styleOverrides = `[
	{"matcher": {"id": "byRegexp", "options": ".* bars$"}, "properties": [
		{"id": "custom.drawStyle", "value": "bars"},
		{"id": "custom.fillOpacity", "value": 30},
		{"id": "custom.axisSoftMin", "value": 0},
		{"id": "custom.barAlignment", "value": 1},
		{"id": "custom.barWidthFactor", "value": 0.5}
	]},
	{"matcher": {"id": "byRegexp", "options": ".* points$"}, "properties": [{"id": "custom.drawStyle", "value": "points"}]}
]`

// styledDashboard is the part of a dashboard the style rules read.
type styledDashboard struct {
	Templating struct {
		List []map[string]any `json:"list"`
	} `json:"templating"`
	Panels []styledPanel `json:"panels"`
}

// styledPanel is the part of a panel the style rules read, its rules decoded
// as JSON values, and its queries' refIds and legendFormats, which the ops
// dashboard's legend rules read.
type styledPanel struct {
	ID              int    `json:"id"`
	Title           string `json:"title"`
	Type            string `json:"type"`
	Transformations any    `json:"transformations"`
	FieldConfig     struct {
		Defaults struct {
			Custom struct {
				DrawStyle string `json:"drawStyle"`
			} `json:"custom"`
		} `json:"defaults"`
		Overrides any `json:"overrides"`
	} `json:"fieldConfig"`
	Targets []struct {
		RefID        string `json:"refId"`
		LegendFormat string `json:"legendFormat"`
	} `json:"targets"`
}

// styleRules are what a time-series panel holds for the Style dropdown,
// decoded as JSON values: its transformations and its overrides.
type styleRules struct {
	transformations any
	overrides       []any
}

// Every time-series panel of each of styleDashboards has the same style
// rules, so each dashboard has the same as the others but for its legend:
// the dashboard defines styleVariable, and each panel draws lines by
// default, renames its series as styleTransformations does, and has
// styleOverrides, then its dashboard's legend rules for it, and no other
// overrides. The style changes nothing in a query: the dashboards' own tests
// refuse it in one.
func TestDashboardsShareTheStyleRules(t *testing.T) {
	variable := decodeJSON[any](t, "styleVariable", styleVariable)
	style := styleRules{
		transformations: decodeJSON[any](t, "styleTransformations", styleTransformations),
		overrides:       decodeJSON[[]any](t, "styleOverrides", styleOverrides),
	}
	for _, d := range styleDashboards {
		dashboard := readStyledDashboard(t, d.file)
		if got := variableNamed(dashboard, "style"); !reflect.DeepEqual(got, variable) {
			t.Errorf("%s has the style variable %s, want %s", d.file, jsonText(t, got), jsonText(t, variable))
		}
		requireStyledPanels(t, d, dashboard.Panels, style)
	}
}

// requireStyledPanels fails the test unless panels, d's, include a
// time-series panel, and each one has style's transformations, and style's
// overrides followed by d's legend rules for it, as requireStyleRules checks.
func requireStyledPanels(t *testing.T, d styleDashboard, panels []styledPanel, style styleRules) {
	t.Helper()
	timeSeries := 0
	for _, p := range panels {
		if p.Type != "timeseries" {
			continue
		}
		timeSeries++
		requireStyleRules(t, d.file, p, styleRules{style.transformations, slices.Concat(style.overrides, d.legend(p))})
	}
	if timeSeries == 0 {
		t.Errorf("%s has no time-series panel, want the Style dropdown to redraw some", d.file)
	}
}

// requireStyleRules fails the test unless p, a time-series panel of the
// dashboard file, draws lines by default, as the Lines style leaves it, and
// has want's transformations and overrides, and no others.
func requireStyleRules(t *testing.T, file string, p styledPanel, want styleRules) {
	t.Helper()
	if style := p.FieldConfig.Defaults.Custom.DrawStyle; style != "line" {
		t.Errorf("%s panel %d %q draws %q by default, want line, which the Lines style leaves it", file, p.ID, p.Title, style)
	}
	if !reflect.DeepEqual(p.Transformations, want.transformations) {
		t.Errorf("%s panel %d %q has the transformations %s, want the style's %s", file, p.ID, p.Title, jsonText(t, p.Transformations), jsonText(t, want.transformations))
	}
	if !reflect.DeepEqual(p.FieldConfig.Overrides, want.overrides) {
		t.Errorf("%s panel %d %q has the overrides %s, want the style's %s", file, p.ID, p.Title, jsonText(t, p.FieldConfig.Overrides), jsonText(t, want.overrides))
	}
}

// fieldLegend returns a scorecard's legend rules: one, the same in each
// panel, that gives every number field, each series' values, the display
// name displayName, an expression of the field that Grafana fills in.
func fieldLegend(displayName string) func(styledPanel) []any {
	return func(styledPanel) []any {
		return []any{displayNameOverride("byType", "number", displayName)}
	}
}

// queryLegends returns the ops dashboard's legend rules for p: one for each of
// its queries, in order, that names the series of the query with its refId by
// its legendFormat, as legendDisplayName writes it. Grafana answers a
// Prometheus query with no frame name and a value field called Value, and
// keeps the legendFormat's text only as the field's display name from the
// datasource, which the rename's name outranks, so no one expression of the
// field gives it back; the rename keeps each frame's refId, which the matcher
// finds.
func queryLegends(p styledPanel) []any {
	rules := make([]any, 0, len(p.Targets))
	for _, target := range p.Targets {
		rules = append(rules, displayNameOverride("byFrameRefID", target.RefID, legendDisplayName(target.LegendFormat)))
	}
	return rules
}

// displayNameOverride returns an override, as json.Unmarshal decodes one,
// that gives each field its matcher finds, the matcher of id matcherID and
// options matcherOptions, the display name displayName.
func displayNameOverride(matcherID, matcherOptions, displayName string) any {
	return map[string]any{
		"matcher":    map[string]any{"id": matcherID, "options": matcherOptions},
		"properties": []any{map[string]any{"id": "displayName", "value": displayName}},
	}
}

// legendLabel matches a label in a Prometheus query's legendFormat, {{name}},
// with blanks inside the braces or not, as Grafana's Prometheus datasource
// reads one, and holds the label's name.
var legendLabel = regexp.MustCompile(`\{\{\s*(.+?)\s*\}\}`)

// legendDisplayName returns legendFormat, a Prometheus query's, as an
// override's displayName writes the same name: each label in it, as
// legendLabel finds one, as ${__field.labels.name}, which Grafana fills in
// with the series' value of the label, and the rest as it is.
func legendDisplayName(legendFormat string) string {
	return legendLabel.ReplaceAllString(legendFormat, "$${__field.labels.${1}}")
}

// legendDisplayName keeps a legendFormat with no label as it is, and writes
// each label in one, with blanks inside its braces or not, and with text
// around it, as the field's.
func TestLegendDisplayNameWritesEachLabelAsTheFields(t *testing.T) {
	for _, r := range []struct{ legendFormat, want string }{
		{"p50", "p50"},
		{"{{http_response_status_code}}", "${__field.labels.http_response_status_code}"},
		{"{{ http_response_status_code }}", "${__field.labels.http_response_status_code}"},
		{"status {{code}} answers", "status ${__field.labels.code} answers"},
		{"{{job}}/{{code}}", "${__field.labels.job}/${__field.labels.code}"},
	} {
		if got := legendDisplayName(r.legendFormat); got != r.want {
			t.Errorf("legendDisplayName(%q) = %q, want %q", r.legendFormat, got, r.want)
		}
	}
}

// readStyledDashboard returns the parts of the dashboard file the style rules
// read.
func readStyledDashboard(t *testing.T, file string) styledDashboard {
	t.Helper()
	var dashboard styledDashboard
	if err := json.Unmarshal([]byte(readFile(t, file)), &dashboard); err != nil {
		t.Fatalf("decode %s: %v", file, err)
	}
	return dashboard
}

// variableNamed returns dashboard's variable called name, or nil if it has
// none.
func variableNamed(dashboard styledDashboard, name string) map[string]any {
	i := slices.IndexFunc(dashboard.Templating.List, func(v map[string]any) bool { return v["name"] == name })
	if i < 0 {
		return nil
	}
	return dashboard.Templating.List[i]
}

// dashboardOpening is the part of a dashboard that says what it opens on.
type dashboardOpening struct {
	UID      string `json:"uid"`
	Timezone string `json:"timezone"`
	Time     struct {
		From string `json:"from"`
		To   string `json:"to"`
	} `json:"time"`
	Refresh string             `json:"refresh"`
	Links   []grafanatest.Link `json:"links"`
	Panels  []struct {
		Title string `json:"title"`
	} `json:"panels"`
}

// readOpening returns what the dashboard file opens on.
func readOpening(t *testing.T, file string) dashboardOpening {
	t.Helper()
	return decodeJSON[dashboardOpening](t, file, readFile(t, file))
}

// Each scorecard opens on the last 7 UTC days, today included, and refreshes.
// The range starts at a midnight, since the queries leave out a day that starts
// before it. Its first link opens it on the generator's simulated week.
func TestScorecardsOpenOnTodayAndLinkToTheSimulatedWeek(t *testing.T) {
	first := time.Date(2026, time.November, 1, 0, 0, 0, 0, time.UTC)
	week := paneltime.TimeRange{From: first, To: first.AddDate(0, 0, 7)}
	for _, file := range []string{"grafana/dashboards/postgres/scorecard.json", "grafana/dashboards/clickhouse/scorecard.json"} {
		d := readOpening(t, file)
		if d.Time.From != "now-6d/d" || d.Time.To != "now" || d.Timezone != "utc" {
			t.Errorf("%s opens from %q to %q in %q, want from now-6d/d to now in utc", file, d.Time.From, d.Time.To, d.Timezone)
		}
		if d.Refresh != "10s" {
			t.Errorf("%s refreshes every %q, want 10s", file, d.Refresh)
		}
		if got := grafanatest.LinkedRange(t, d.Links); got != week {
			t.Errorf("%s links to the range %v, want the generator's week, %v", file, got, week)
		}
		if own := "/d/" + d.UID + "?from="; !strings.HasPrefix(d.Links[0].URL, own) {
			t.Errorf("%s's first link opens %s, want the same dashboard, %s...", file, d.Links[0].URL, own)
		}
	}
}

// The ClickHouse scorecard links to the pipeline dashboard, under the title of
// one of its panels.
func TestClickHouseScorecardLinksToRowsStoredAMinute(t *testing.T) {
	pipeline := readOpening(t, "grafana/dashboards/kafka/pipeline.json")
	links := readOpening(t, "grafana/dashboards/clickhouse/scorecard.json").Links
	i := slices.IndexFunc(links, func(l grafanatest.Link) bool { return l.URL == "/d/"+pipeline.UID })
	if i < 0 {
		t.Fatalf("the scorecard's links %v open no pipeline dashboard, /d/%s", links, pipeline.UID)
	}
	for _, p := range pipeline.Panels {
		if p.Title == links[i].Title {
			return
		}
	}
	t.Errorf("the link is called %q, want the title of one of the pipeline dashboard's panels", links[i].Title)
}

// decodeJSON returns text, the JSON called name, decoded as a JSON
// value of type T.
func decodeJSON[T any](t *testing.T, name, text string) T {
	t.Helper()
	var v T
	if err := json.Unmarshal([]byte(text), &v); err != nil {
		t.Fatalf("decode %s: %v", name, err)
	}
	return v
}

// jsonText returns v encoded as compact JSON.
func jsonText(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("encode %v: %v", v, err)
	}
	return string(b)
}
