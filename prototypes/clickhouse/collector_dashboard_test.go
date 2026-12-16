package clickhouse

import (
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/greenm0nk/telemetry/prototypes/paneltime"
)

// The Collector example's dashboard and datasource, by their paths under
// prototypes/: the dashboard reads the otel tables of this prototype's
// ClickHouse, which the Collector writes the ingest service's ops metrics
// into, as otel_reader.
const (
	collectorDashboardFile  = "grafana/dashboards/collector/ingest-ops-collector.json"
	collectorDatasourceFile = "grafana/provisioning/datasources/collector.yaml"
)

// collectorPanelTitles are the Collector dashboard's panels, in order, as
// prototypes/README.md names them.
var collectorPanelTitles = []string{"Request rate by status", "Latency of POST /v1/events", "Share of 5xx answers", "State"}

// collectorRange is how each of the Collector dashboard's queries reads the
// dashboard's time range: by the plugin's _ms macros, to the millisecond,
// and half-open, as the ClickHouse dashboard's do.
const collectorRange = "TimeUnix >= $__fromTime_ms AND TimeUnix < $__toTime_ms"

// tableRead matches a table a query reads, by its name after FROM, and holds
// the name; a subquery, FROM (, it doesn't match.
var tableRead = regexp.MustCompile(`\bFROM\s+([\w."]+)`)

// The Collector example's dashboard has its four panels, in order, each with
// one time series SQL query through its provisioned datasource at the pinned
// plugin version, reading only the otel tables, for the service's default
// name, over the dashboard's time range, and with no variable, as
// queryVariables finds one: paneltime and the stack test send a query as the
// dashboard holds it. paneltime reads every panel with its query.
func TestCollectorDashboardQueriesItsDatasource(t *testing.T) {
	var dashboard dashboardJSON
	if err := json.Unmarshal([]byte(prototypesFile(t, collectorDashboardFile)), &dashboard); err != nil {
		t.Fatalf("decode %s: %v", collectorDashboardFile, err)
	}
	var titles []string
	for _, panel := range dashboard.Panels {
		titles = append(titles, panel.Title)
	}
	if !slices.Equal(titles, collectorPanelTitles) {
		t.Fatalf("%s has the panels %q, want %q", collectorDashboardFile, titles, collectorPanelTitles)
	}
	datasource := datasourceJSON{Type: pluginID, UID: provisionedUID(t, collectorDatasourceFile)}
	version := preinstalledVersion(t)
	for _, panel := range dashboard.Panels {
		requirePanelQuery(t, panel, datasource, version)
		requireCollectorQuery(t, panel.Title, panel.Targets[0].RawSQL)
	}
	panels, err := paneltime.ParseDashboard([]byte(prototypesFile(t, collectorDashboardFile)))
	if err != nil || len(panels) != len(collectorPanelTitles) {
		t.Errorf("ParseDashboard read %d panels, error %v; want %d", len(panels), err, len(collectorPanelTitles))
	}
}

// requireCollectorQuery fails the test unless sql, the query of the panel
// called title, reads the otel tables alone, as tableRead finds them, for the
// service telemetry-ingest, over collectorRange, with no variable, the
// plugin's $__timeFilter among them, which is closed at both ends.
func requireCollectorQuery(t *testing.T, title, sql string) {
	t.Helper()
	tables := tableRead.FindAllStringSubmatch(sql, -1)
	if len(tables) == 0 {
		t.Errorf("panel %q query %q reads no table", title, sql)
	}
	for _, m := range tables {
		if !strings.HasPrefix(m[1], "otel.") {
			t.Errorf("panel %q query reads %s, want only otel's tables, which otel_reader alone may read", title, m[1])
		}
	}
	for _, part := range []string{"ServiceName = 'telemetry-ingest'", collectorRange} {
		if !strings.Contains(sql, part) {
			t.Errorf("panel %q query %q, want it to hold %q", title, sql, part)
		}
	}
	if refs := queryVariables(sql); len(refs) > 0 {
		t.Errorf("panel %q query %q holds the variables %q, want none but the plugin's macros %q", title, sql, refs, queryMacros)
	}
}
