package clickhouse

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/greenm0nk/telemetry/prototypes/paneltime"
)

// The Kafka comparison profile's pipeline dashboard, and the SQL that makes
// the views it reads, by their paths under prototypes/. The dashboard reads
// this prototype's ClickHouse through its provisioned datasource, as grafana.
const (
	pipelineDashboardFile = "grafana/dashboards/kafka/pipeline.json"
	pipelineSQLFile       = "clickhouse/initdb/sql/05-pipeline.sql"
)

// pipelinePanel is a panel the pipeline dashboard must have: its title and
// its type, as Grafana names panel types.
type pipelinePanel struct {
	title, panelType string
}

// pipelinePanels are the pipeline dashboard's panels, in order, as
// prototypes/README.md lists them.
var pipelinePanels = []pipelinePanel{
	{"Consumers by partition", "table"},
	{"Time since the last stored row", "stat"},
	{"Duplicates waiting for a merge", "stat"},
	{"End-to-end delay", "timeseries"},
	{"Rows stored a minute", "timeseries"},
	{"Dead letters a minute", "timeseries"},
	{"Consumers' latest errors", "table"},
}

// pipelineQueryKinds gives each panel type the kind of query it reads.
var pipelineQueryKinds = map[string]queryKind{"timeseries": timeSeriesQuery, "stat": tableQuery, "table": tableQuery}

// pipelineRange is how a time-series panel reads the dashboard's range: by
// the minute ClickHouse stored or refused a record, to the millisecond, by
// the plugin's _ms macros, and half-open, as the scorecard's panels read
// theirs. The other panels show the state now, over no range.
const pipelineRange = "minute >= $__fromTime_ms AND minute < $__toTime_ms"

// readPipelineDashboard returns the pipeline dashboard's parts the tests
// check.
func readPipelineDashboard(t *testing.T) dashboardJSON {
	t.Helper()
	var dashboard dashboardJSON
	if err := json.Unmarshal([]byte(prototypesFile(t, pipelineDashboardFile)), &dashboard); err != nil {
		t.Fatalf("decode %s: %v", pipelineDashboardFile, err)
	}
	return dashboard
}

// The pipeline dashboard has its panels, in order, each with one SQL query of
// the kind its type reads, through the provisioned ClickHouse datasource at
// the pinned plugin version, as requirePipelineQuery checks; it opens on a
// range that ends now, refreshing itself, to watch a live pipeline; and
// paneltime reads every panel with its query.
func TestPipelineDashboardQueriesItsViews(t *testing.T) {
	dashboard := readPipelineDashboard(t)
	got := make([]pipelinePanel, 0, len(dashboard.Panels))
	for _, panel := range dashboard.Panels {
		got = append(got, pipelinePanel{panel.Title, panel.Type})
	}
	if !slices.Equal(got, pipelinePanels) {
		t.Fatalf("%s has the panels %q, want %q", pipelineDashboardFile, got, pipelinePanels)
	}
	datasource := datasourceJSON{Type: pluginID, UID: provisionedUID(t, datasourceFile)}
	version := preinstalledVersion(t)
	granted := grafanaGrants(t, pipelineSQLFile)
	for _, panel := range dashboard.Panels {
		requirePanelQueryOf(t, panel, datasource, version, pipelineQueryKinds[panel.Type])
		requirePipelineQuery(t, panel, granted)
	}
	if !strings.HasPrefix(dashboard.Time.From, "now-") || dashboard.Time.To != "now" || dashboard.Refresh == "" {
		t.Errorf("%s opens from %q to %q, refreshing every %q; want from now-<duration> to now, refreshing", pipelineDashboardFile, dashboard.Time.From, dashboard.Time.To, dashboard.Refresh)
	}
	panels, err := paneltime.ParseDashboard([]byte(prototypesFile(t, pipelineDashboardFile)))
	if err != nil || len(panels) != len(pipelinePanels) {
		t.Errorf("ParseDashboard read %d panels, error %v; want %d", len(panels), err, len(pipelinePanels))
	}
}

// requirePipelineQuery fails the test unless panel's query reads only views
// granted names, as tableRead finds them, in the telemetry database, and
// holds no variable, as queryVariables finds one: paneltime and the stack
// tests send a query as the dashboard holds it. A time-series panel's query
// reads pipelineRange, and another's no macro at all.
func requirePipelineQuery(t *testing.T, panel panelJSON, granted []string) {
	t.Helper()
	sql := panel.Targets[0].RawSQL
	tables := tableRead.FindAllStringSubmatch(sql, -1)
	if len(tables) == 0 {
		t.Errorf("panel %q query %q reads no view", panel.Title, sql)
	}
	for _, m := range tables {
		if view, ok := strings.CutPrefix(m[1], defaultDatabase+"."); !ok || !slices.Contains(granted, view) {
			t.Errorf("panel %q query reads %s, want only the views %s grants grafana, %q", panel.Title, m[1], pipelineSQLFile, granted)
		}
	}
	if refs := queryVariables(sql); len(refs) > 0 {
		t.Errorf("panel %q query %q holds the variables %q, want none but the plugin's macros %q", panel.Title, sql, refs, queryMacros)
	}
	if panel.Type == "timeseries" && !strings.Contains(sql, pipelineRange) {
		t.Errorf("panel %q query %q, want it to hold %q", panel.Title, sql, pipelineRange)
	}
	if panel.Type != "timeseries" && strings.Contains(sql, "$__") {
		t.Errorf("panel %q query %q reads the time range, want the state now, over none", panel.Title, sql)
	}
}

// viewsRead returns the tables and views dashboard's queries read, as
// tableRead finds them, without the telemetry database's prefix.
func viewsRead(dashboard dashboardJSON) []string {
	var read []string
	for _, panel := range dashboard.Panels {
		for _, target := range panel.Targets {
			for _, m := range tableRead.FindAllStringSubmatch(target.RawSQL, -1) {
				read = append(read, strings.TrimPrefix(m[1], defaultDatabase+"."))
			}
		}
	}
	return read
}

// 05-pipeline.sql makes each view it grants grafana, to run as its definer,
// and grants grafana nothing else, so Grafana reads no table, the events
// table included, and no system table but through them; every view is one a
// panel of the pipeline dashboard reads. The dead letters' view reads no
// record's text, raw_message, and is made after SYSTEM FLUSH LOGS, which
// makes the dead letter queue's table on a new volume.
func TestPipelineViewsAreGrafanasGrants(t *testing.T) {
	sql := prototypesFile(t, pipelineSQLFile)
	statements := sqlStatements(sql)
	code := strings.Join(statements, "\n")
	created, granted := allMatches(sql, definerView), grafanaGrants(t, pipelineSQLFile)
	if len(created) == 0 || !slices.Equal(created, granted) {
		t.Errorf("%s makes the definer views %q and grants grafana %q, want each it makes granted, in order", pipelineSQLFile, created, granted)
	}
	if n := strings.Count(code, "TO grafana"); n != len(granted) {
		t.Errorf("%s grants grafana %d things, want only its %d views", pipelineSQLFile, n, len(granted))
	}
	read := viewsRead(readPipelineDashboard(t))
	for _, view := range granted {
		if !slices.Contains(read, view) {
			t.Errorf("%s grants grafana %s, which no panel of %s reads", pipelineSQLFile, view, pipelineDashboardFile)
		}
	}
	if strings.Contains(code, "raw_message") {
		t.Errorf("%s reads raw_message, the dead letters' record, want only their counts and times", pipelineSQLFile)
	}
	flush := slices.Index(statements, "SYSTEM FLUSH LOGS")
	deadLetters := slices.IndexFunc(statements, func(s string) bool { return strings.Contains(s, "FROM system.dead_letter_queue") })
	if flush < 0 || deadLetters < flush {
		t.Errorf("%s reads system.dead_letter_queue in statement %d and runs SYSTEM FLUSH LOGS in %d (0 for none), want the flush first, which makes that table on a new volume", pipelineSQLFile, deadLetters+1, flush+1)
	}
}
