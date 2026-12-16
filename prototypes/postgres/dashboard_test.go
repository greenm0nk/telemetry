package postgres

import (
	"encoding/json"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// dashboardFile is the Postgres prototype's dashboard, relative to this
// package's directory, where go test runs its tests.
const dashboardFile = "../grafana/dashboards/postgres/scorecard.json"

// datasourceRef is how a dashboard names a datasource.
type datasourceRef struct {
	UID string `json:"uid"`
}

// dashboardPanel is the part of a panel in the dashboard's JSON the test reads.
type dashboardPanel struct {
	ID         int           `json:"id"`
	Title      string        `json:"title"`
	Datasource datasourceRef `json:"datasource"`
	Targets    []struct {
		Datasource datasourceRef `json:"datasource"`
		RawSQL     string        `json:"rawSql"`
	} `json:"targets"`
	FieldConfig struct {
		Defaults struct {
			Unit string `json:"unit"`
		} `json:"defaults"`
	} `json:"fieldConfig"`
}

// panelQuery is a panel's title and unit, and what its query must read: a
// view's column, as the value, and for the stability panels, one source.
type panelQuery struct {
	id     int
	title  string
	unit   string
	view   string
	column string
	source string
}

// The dashboard's eight panels, titled and in the unit of what they show,
// read the views and columns they're named for, production's demo only,
// each through the provisioned datasource, by the uid in its file, with no
// variable. A day is in the range from its start, and the bucket at the
// range's end isn't. The ClickHouse prototype's dashboard takes its titles
// and units from these.
func TestDashboardPanelsReadTheirMetrics(t *testing.T) {
	uid := readDatasource(t).uid
	if uid == "" {
		t.Fatalf("%s names no uid, so the panels' datasource can't be checked", datasourceFile)
	}
	want := []panelQuery{
		{1, "Completed tasks", "short", "scorecard_tasks", "completed", ""},
		{2, "Missed tasks, share of tasks due", "percentunit", "scorecard_tasks", "missed_rate", ""},
		{3, "Alerts per 1,000 completed tasks", "short", "scorecard_alerts", "alerts_per_1000_tasks", ""},
		{4, "Dismissed alerts, share of alerts", "percentunit", "scorecard_alerts", "dismissed_rate", ""},
		{5, "Crash-free tasks, platform records", "percentunit", "scorecard_stability", "crash_free_rate", "platform"},
		{6, "Crash-free tasks, watchdog records", "percentunit", "scorecard_stability", "crash_free_rate", "watchdog"},
		{7, "Hangs per 1,000 completed tasks, platform records", "short", "scorecard_stability", "hangs_per_1000_tasks", "platform"},
		{8, "Hangs per 1,000 completed tasks, watchdog records", "short", "scorecard_stability", "hangs_per_1000_tasks", "watchdog"},
	}
	panels := readDashboardPanels(t)
	if len(panels) != len(want) {
		t.Fatalf("the dashboard has %d panels, want %d", len(panels), len(want))
	}
	for i, p := range panels {
		requirePanel(t, p, want[i], uid)
	}
}

// readDashboardPanels returns the panels of the dashboard's JSON file.
func readDashboardPanels(t *testing.T) []dashboardPanel {
	t.Helper()
	data, err := os.ReadFile(dashboardFile)
	if err != nil {
		t.Fatalf("read the dashboard: %v", err)
	}
	var dash struct {
		Panels []dashboardPanel `json:"panels"`
	}
	if err := json.Unmarshal(data, &dash); err != nil {
		t.Fatalf("decode the dashboard: %v", err)
	}
	return dash.Panels
}

// requirePanel fails the test unless p is the panel want describes, with one
// query that reads it through the provisioned datasource, whose uid is
// datasourceUID, and holds no variable, as queryVariables finds one.
func requirePanel(t *testing.T, p dashboardPanel, want panelQuery, datasourceUID string) {
	t.Helper()
	if p.ID != want.id {
		t.Errorf("panel %q has id %d, want %d", p.Title, p.ID, want.id)
	}
	if p.Title != want.title || p.FieldConfig.Defaults.Unit != want.unit {
		t.Errorf("panel %d is %q in %q, want %q in %q", p.ID, p.Title, p.FieldConfig.Defaults.Unit, want.title, want.unit)
	}
	if len(p.Targets) != 1 {
		t.Errorf("panel %d has %d queries, want 1", p.ID, len(p.Targets))
		return
	}
	target := p.Targets[0]
	if p.Datasource.UID != datasourceUID || target.Datasource.UID != datasourceUID {
		t.Errorf("panel %d reads datasource %q, its query %q; want %q for both",
			p.ID, p.Datasource.UID, target.Datasource.UID, datasourceUID)
	}
	sql := target.RawSQL
	required := []string{
		want.column + " AS value",
		"FROM telemetry." + want.view + "\n",
		"app = 'demo'",
		"env = 'prod'",
		"day >= $__timeFrom() AND day < $__timeTo()",
	}
	if want.source != "" {
		required = append(required, "source = '"+want.source+"'")
	}
	for _, s := range required {
		if !strings.Contains(sql, s) {
			t.Errorf("panel %d's query doesn't contain %q:\n%s", p.ID, s, sql)
		}
	}
	if want.source == "" && strings.Contains(sql, "source") {
		t.Errorf("panel %d's query filters a source, want none:\n%s", p.ID, sql)
	}
	// $__timeFilter is BETWEEN, so it would count the day the range ends on.
	if strings.Contains(sql, "$__timeFilter") {
		t.Errorf("panel %d's query uses $__timeFilter, which includes the range's end:\n%s", p.ID, sql)
	}
	if refs := queryVariables(sql); len(refs) > 0 {
		t.Errorf("panel %d's query holds the variables %q, want none but the datasource's macros %q: paneltime and the stack tests send a query as the dashboard holds it, and an address sets a dashboard variable to any text:\n%s", p.ID, refs, queryMacros, sql)
	}
}

// grafanaVariable matches a variable in a query as Grafana's frontend finds
// one, with the pattern it fills variables in by: $name, [[name]] or
// [[name:format]], or ${name}, with an optional field path and format. It
// holds a $name's name.
var grafanaVariable = regexp.MustCompile(`\$(\w+)|\[\[\w+?(?::\w+)?\]\]|\$\{\w+(?:\.[^:^}]+)?(?::[^}]+)?\}`)

// queryMacros are the Postgres datasource's macros the dashboard's queries
// use, written $name(), which Grafana's server expands, so a query holding
// them runs the same sent from the dashboard, paneltime or the stack tests.
var queryMacros = []string{"__timeFrom", "__timeTo"}

// queryVariables returns each variable in sql, as grafanaVariable finds one,
// but the macros queryMacros names. The browser fills in a dashboard
// variable before it sends the query, which paneltime and the stack tests
// don't do, with whatever value an address gives it, even one outside its
// options; it fills in Grafana's own, such as $__interval, too. Another of the
// datasource's macros is refused until a query needs it and it joins
// queryMacros.
func queryVariables(sql string) []string {
	var refs []string
	for _, m := range grafanaVariable.FindAllStringSubmatch(sql, -1) {
		if !slices.Contains(queryMacros, m[1]) {
			refs = append(refs, m[0])
		}
	}
	return refs
}

// queryVariables finds a variable in each form Grafana fills one in, the
// datasource's other macros and Grafana's own variables among them, and
// passes the macros the queries use, written as Grafana expands them.
func TestQueryVariablesFindsEachForm(t *testing.T) {
	for _, tt := range []struct {
		sql  string
		want []string
	}{
		{"WHERE day >= $__timeFrom() AND day < $__timeTo()", nil},
		{"WHERE x = '$style'", []string{"$style"}},
		{"WHERE x = '${style}' OR y = ${style:sqlstring}", []string{"${style}", "${style:sqlstring}"}},
		{"WHERE x = '[[style]]' OR y = [[style:raw]]", []string{"[[style]]", "[[style:raw]]"}},
		{"WHERE ${__user.login} = 'a' AND $__timeFilter(day) AND day < ${__timeTo}", []string{"${__user.login}", "$__timeFilter", "${__timeTo}"}},
	} {
		if got := queryVariables(tt.sql); !slices.Equal(got, tt.want) {
			t.Errorf("queryVariables(%q) = %q, want %q", tt.sql, got, tt.want)
		}
	}
}
