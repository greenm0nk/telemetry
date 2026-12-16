package clickhouse

import (
	"encoding/json"
	"io/fs"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/greenm0nk/telemetry/prototypes/grafana/grafanatest"
	"github.com/greenm0nk/telemetry/prototypes/paneltime"
)

// pluginID is the Grafana plugin the dashboard's queries go through.
const pluginID = "grafana-clickhouse-datasource"

// qualifiedTable is the table as the init script and the dashboard name it.
const qualifiedTable = defaultDatabase + "." + table

// prototypesFile returns the contents of name, a path under prototypes/.
func prototypesFile(t *testing.T, name string) string {
	t.Helper()
	b, err := fs.ReadFile(os.DirFS(".."), name)
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return string(b)
}

// schemaDefinitions returns the column definitions the init script's CREATE
// TABLE lists, in order, as columnDefinitions gives them.
func schemaDefinitions(t *testing.T) []string {
	t.Helper()
	sql := prototypesFile(t, "clickhouse/initdb/sql/01-events.sql")
	_, after, ok := strings.Cut(sql, "CREATE TABLE IF NOT EXISTS "+qualifiedTable+"\n(\n")
	body, _, ok2 := strings.Cut(after, "\n)\n")
	if !ok || !ok2 {
		t.Fatalf("01-events.sql has no CREATE TABLE IF NOT EXISTS %s with its columns in parentheses", qualifiedTable)
	}
	return columnDefinitions(body)
}

// columnDefinitions returns the column definitions in body, one a line, each
// without its surrounding whitespace and trailing comma, passing over blank
// lines and comments.
func columnDefinitions(body string) []string {
	var definitions []string
	for line := range strings.Lines(body) {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "--") {
			continue
		}
		definitions = append(definitions, strings.TrimSuffix(line, ","))
	}
	return definitions
}

// defaultedColumn matches a column definition with a DEFAULT, which
// ClickHouse fills itself.
var defaultedColumn = regexp.MustCompile(`\sDEFAULT\s`)

// writtenDefinitions returns the definitions of the columns a writer sets, in
// order: the init script's, but those with a DEFAULT.
func writtenDefinitions(t *testing.T) []string {
	t.Helper()
	var written []string
	for _, definition := range schemaDefinitions(t) {
		if !defaultedColumn.MatchString(definition) {
			written = append(written, definition)
		}
	}
	return written
}

// writtenColumns returns the columns a writer sets, in order.
func writtenColumns(t *testing.T) []string {
	t.Helper()
	var columns []string
	for _, definition := range writtenDefinitions(t) {
		columns = append(columns, strings.Fields(definition)[0])
	}
	return columns
}

// The insert's columns are the table's, those with a DEFAULT aside, in the
// same order, so the schema and the values the sink appends can't drift apart
// unnoticed, and each row takes the defaults.
func TestInsertColumnsAreTheSchemas(t *testing.T) {
	if got, want := insertColumns(t), writtenColumns(t); !slices.Equal(got, want) {
		t.Errorf("insert columns\n%v\nwant the schema's, but those with a DEFAULT\n%v", got, want)
	}
}

// defaultedColumn tells a column with a DEFAULT from one without, whatever
// the type or the default.
func TestDefaultedColumnFindsADefault(t *testing.T) {
	for definition, want := range map[string]bool{
		"stored_at DateTime64(6, 'UTC') DEFAULT now64(6)": true,
		"n Int64 DEFAULT 0":                   true,
		"ingested_at DateTime64(6, 'UTC')":    false,
		"default_tier LowCardinality(String)": false,
	} {
		if got := defaultedColumn.MatchString(definition); got != want {
			t.Errorf("defaultedColumn matches %q: %t, want %t", definition, got, want)
		}
	}
}

// kafkaColumns matches kafka-setup.sh's columns variable, the kafka profile's
// Kafka table's columns, holding its value.
var kafkaColumns = regexp.MustCompile(`(?m)^columns="([^"]*)"$`)

// The kafka profile's Kafka table has the events table's columns, names and
// types, in its order, those with a DEFAULT aside, so its view's SELECT *
// inserts each field of a record into its own column, each row takes the
// defaults, and the record kafka-setup.sh describes is the table's row.
func TestKafkaTableColumnsAreTheSchemas(t *testing.T) {
	m := kafkaColumns.FindStringSubmatch(prototypesFile(t, "kafka/kafka-setup.sh"))
	if m == nil {
		t.Fatal(`kafka/kafka-setup.sh sets no columns="..." variable, the Kafka table's columns`)
	}
	if got, want := columnDefinitions(m[1]), writtenDefinitions(t); len(want) == 0 || !slices.Equal(got, want) {
		t.Errorf("the Kafka table's columns\n%s\nwant the schema's, but those with a DEFAULT\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// firstMatch returns the first submatch of pattern in text, failing the test
// if there's none.
func firstMatch(t *testing.T, pattern, text, what string) string {
	t.Helper()
	m := regexp.MustCompile(pattern).FindStringSubmatch(text)
	if m == nil {
		t.Fatalf("no %s found", what)
	}
	return m[1]
}

// datasourceFile provisions the ClickHouse datasource.
const datasourceFile = "grafana/provisioning/datasources/clickhouse.yaml"

// provisionedUID returns the uid file, a datasource provisioning file of a
// ClickHouse datasource, gives it, after checking its type.
func provisionedUID(t *testing.T, file string) string {
	t.Helper()
	yaml := prototypesFile(t, file)
	if typ := firstMatch(t, `(?m)^\s+type:\s*(\S+)\s*$`, yaml, "datasource type"); typ != pluginID {
		t.Errorf("provisioned datasource type %q, want %q", typ, pluginID)
	}
	return firstMatch(t, `(?m)^\s+uid:\s*(\S+)\s*$`, yaml, "datasource uid")
}

// preinstalledVersion returns the plugin version compose.yaml pins Grafana to.
func preinstalledVersion(t *testing.T) string {
	t.Helper()
	compose := prototypesFile(t, "compose.yaml")
	list := firstMatch(t, `GF_PLUGINS_PREINSTALL_SYNC:\s*(\S+)`, compose, "GF_PLUGINS_PREINSTALL_SYNC")
	for plugin := range strings.SplitSeq(list, ",") {
		if version, ok := strings.CutPrefix(plugin, pluginID+"@"); ok {
			return version
		}
	}
	t.Fatalf("GF_PLUGINS_PREINSTALL_SYNC %q doesn't pin %s", list, pluginID)
	return ""
}

// The dashboard's parts this test checks.
type dashboardJSON struct {
	Panels []panelJSON `json:"panels"`
	// Time is the range the dashboard opens with, as written.
	Time struct {
		From string `json:"from"`
		To   string `json:"to"`
	} `json:"time"`
	// Refresh is how often the dashboard queries again, "" for never.
	Refresh string `json:"refresh"`
	// Links are the links at the top of the dashboard.
	Links []grafanatest.Link `json:"links"`
}

type panelJSON struct {
	Title       string         `json:"title"`
	Type        string         `json:"type"`
	Datasource  datasourceJSON `json:"datasource"`
	Targets     []targetJSON   `json:"targets"`
	FieldConfig struct {
		Defaults struct {
			Unit string `json:"unit"`
		} `json:"defaults"`
	} `json:"fieldConfig"`
}

type datasourceJSON struct {
	Type string `json:"type"`
	UID  string `json:"uid"`
}

type targetJSON struct {
	Datasource    datasourceJSON  `json:"datasource"`
	PluginVersion string          `json:"pluginVersion"`
	EditorType    string          `json:"editorType"`
	QueryType     string          `json:"queryType"`
	Format        json.RawMessage `json:"format"`
	RawSQL        string          `json:"rawSql"`
}

const dashboardFile = "grafana/dashboards/clickhouse/scorecard.json"

// wantPanel is a panel the dashboard must have: the Postgres prototype's
// dashboard has the same, by title, unit, view, column and source.
type wantPanel struct {
	title, unit, view, column, source string
}

// postgresDashboardFile is the Postgres prototype's dashboard, whose panels
// this prototype's match.
const postgresDashboardFile = "grafana/dashboards/postgres/scorecard.json"

// What a Postgres panel's query reads: its view, the column it shows as the
// value, and, for a stability panel, its source.
const (
	postgresView   = `\bFROM telemetry\.(\w+)\b`
	postgresColumn = `\b(\w+) AS value\b`
	postgresSource = `\bsource = '(\w+)'`
)

// scorecardPanels returns the Postgres prototype's panels, in its order, read
// from its dashboard.
func scorecardPanels(t *testing.T) []wantPanel {
	t.Helper()
	var dashboard dashboardJSON
	if err := json.Unmarshal([]byte(prototypesFile(t, postgresDashboardFile)), &dashboard); err != nil {
		t.Fatalf("decode %s: %v", postgresDashboardFile, err)
	}
	panels := make([]wantPanel, 0, len(dashboard.Panels))
	for _, p := range dashboard.Panels {
		panels = append(panels, postgresPanel(t, p))
	}
	return panels
}

// postgresPanel returns p, a panel of the Postgres prototype's dashboard, as
// the panel this prototype's dashboard must have in its place: its title, its
// unit, and the view, column and source its one query reads.
func postgresPanel(t *testing.T, p panelJSON) wantPanel {
	t.Helper()
	if len(p.Targets) != 1 {
		t.Fatalf("%s: panel %q has %d queries, want 1", postgresDashboardFile, p.Title, len(p.Targets))
	}
	sql := p.Targets[0].RawSQL
	want := wantPanel{
		title:  p.Title,
		unit:   p.FieldConfig.Defaults.Unit,
		view:   firstMatch(t, postgresView, sql, "view in the Postgres panel "+p.Title),
		column: firstMatch(t, postgresColumn, sql, "value column in the Postgres panel "+p.Title),
	}
	if m := regexp.MustCompile(postgresSource).FindStringSubmatch(sql); m != nil {
		want.source = m[1]
	}
	return want
}

// readDashboard returns the dashboard's parts this test checks.
func readDashboard(t *testing.T) dashboardJSON {
	t.Helper()
	var dashboard dashboardJSON
	if err := json.Unmarshal([]byte(prototypesFile(t, dashboardFile)), &dashboard); err != nil {
		t.Fatalf("decode %s: %v", dashboardFile, err)
	}
	return dashboard
}

// The dashboard has the Postgres prototype's panels, by title, in its order,
// each with one SQL query of its view through the provisioned datasource and
// the pinned plugin version, and with no variable, so neither the JSON nor
// the provisioning can drift unnoticed.
func TestDashboardPanelsQueryTheProvisionedDatasource(t *testing.T) {
	dashboard := readDashboard(t)
	want := scorecardPanels(t)
	if len(dashboard.Panels) != len(want) {
		t.Fatalf("dashboard has %d panels, want %d", len(dashboard.Panels), len(want))
	}
	datasource := datasourceJSON{Type: pluginID, UID: provisionedUID(t, datasourceFile)}
	version := preinstalledVersion(t)
	for i, panel := range dashboard.Panels {
		if panel.Title != want[i].title || panel.FieldConfig.Defaults.Unit != want[i].unit {
			t.Errorf("panel %d is %q in %q, want %q in %q", i+1, panel.Title, panel.FieldConfig.Defaults.Unit, want[i].title, want[i].unit)
		}
		requirePanelQuery(t, panel, datasource, version)
		requireViewQuery(t, panel.Title, panel.Targets[0].RawSQL, want[i])
	}
}

// queryKind is how a panel's query asks the plugin to shape its answer: its
// query type, and its format, as the plugin numbers it.
type queryKind struct {
	queryType, format string
}

// The plugin's kinds the dashboards use: a time series, and a table, which
// stat and table panels read. The plugin's src/data/utils.ts gives each query
// type its format.
var (
	timeSeriesQuery = queryKind{queryType: "timeseries", format: "0"}
	tableQuery      = queryKind{queryType: "table", format: "1"}
)

// requirePanelQuery fails the test unless panel has one time series SQL query
// through datasource with the plugin at version.
func requirePanelQuery(t *testing.T, panel panelJSON, datasource datasourceJSON, version string) {
	t.Helper()
	requirePanelQueryOf(t, panel, datasource, version, timeSeriesQuery)
}

// requirePanelQueryOf fails the test unless panel has one SQL query of kind
// through datasource with the plugin at version.
func requirePanelQueryOf(t *testing.T, panel panelJSON, datasource datasourceJSON, version string, kind queryKind) {
	t.Helper()
	if panel.Datasource != datasource {
		t.Errorf("panel %q datasource %+v, want %+v", panel.Title, panel.Datasource, datasource)
	}
	if len(panel.Targets) != 1 {
		t.Fatalf("panel %q has %d queries, want 1", panel.Title, len(panel.Targets))
	}
	q := panel.Targets[0]
	if q.Datasource != datasource || q.PluginVersion != version {
		t.Errorf("panel %q query through %+v at plugin %q, want %+v at %q", panel.Title, q.Datasource, q.PluginVersion, datasource, version)
	}
	if q.EditorType != "sql" || q.QueryType != kind.queryType || string(q.Format) != kind.format {
		t.Errorf("panel %q query is editor %q, type %q, format %s; want sql, %s, %s", panel.Title, q.EditorType, q.QueryType, q.Format, kind.queryType, kind.format)
	}
}

// requireViewQuery fails the test unless sql, the query of the panel called
// title, reads want's column from its view, a series per app version, ordered
// by time and version, for the demo app in production, from want's source alone
// if it has one, over the dashboard's time range, as the Postgres prototype's
// panels read it: bounded to the millisecond, by the plugin's _ms macros, and
// half-open, so a row on the range's end isn't shown. The plugin's
// $__timeFilter is closed at both ends, so it mustn't appear, nor may any
// variable, as queryVariables finds one.
func requireViewQuery(t *testing.T, title, sql string, want wantPanel) {
	t.Helper()
	parts := []string{
		"SELECT day AS time, app_version, " + want.column + "\n",
		"FROM " + defaultDatabase + "." + want.view + "\n",
		"WHERE app = 'demo' AND env = 'prod' AND ",
		"AND day >= $__fromTime_ms AND day < $__toTime_ms\n",
	}
	if strings.Contains(sql, "$__timeFilter") {
		t.Errorf("panel %q query %q uses $__timeFilter, closed at both ends; want day >= $__fromTime_ms AND day < $__toTime_ms", title, sql)
	}
	if refs := queryVariables(sql); len(refs) > 0 {
		t.Errorf("panel %q query %q holds the variables %q, want none but the plugin's macros %q: paneltime and the stack tests send a query as the dashboard holds it, and an address sets a dashboard variable to any text", title, sql, refs, queryMacros)
	}
	if !strings.HasSuffix(sql, "\nORDER BY time, app_version") {
		t.Errorf("panel %q query %q, want it to end ORDER BY time, app_version", title, sql)
	}
	if want.source != "" {
		parts = append(parts, "AND source = '"+want.source+"' AND ")
	}
	for _, part := range parts {
		if !strings.Contains(sql, part) {
			t.Errorf("panel %q query %q, want it to hold %q", title, sql, part)
		}
	}
	if want.source == "" && strings.Contains(sql, "source") {
		t.Errorf("panel %q query %q filters by source, want every source", title, sql)
	}
}

// grafanaVariable matches a variable in a query as Grafana's frontend finds
// one, with the pattern it fills variables in by: $name, [[name]] or
// [[name:format]], or ${name}, with an optional field path and format. It
// holds a $name's name.
var grafanaVariable = regexp.MustCompile(`\$(\w+)|\[\[\w+?(?::\w+)?\]\]|\$\{\w+(?:\.[^:^}]+)?(?::[^}]+)?\}`)

// queryMacros are the plugin's macros the dashboard's queries use, written
// $name, which the plugin expands on Grafana's server, so a query holding
// them runs the same sent from the dashboard, paneltime or a test.
var queryMacros = []string{"__fromTime_ms", "__toTime_ms"}

// queryVariables returns each variable in sql, as grafanaVariable finds one,
// but the macros queryMacros names. The browser fills in a dashboard
// variable before it sends the query, which paneltime and the stack tests
// don't do, with whatever value an address gives it, even one outside its
// options; it fills in Grafana's own, such as $__interval, too. Another of the
// plugin's macros is refused until a query needs it and it joins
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
// plugin's other macros and Grafana's own variables among them, and passes
// the macros the queries use, written as the plugin expands them.
func TestQueryVariablesFindsEachForm(t *testing.T) {
	for _, tt := range []struct {
		sql  string
		want []string
	}{
		{"WHERE day >= $__fromTime_ms AND day < $__toTime_ms", nil},
		{"WHERE x = '$style'", []string{"$style"}},
		{"WHERE x = '${style}' OR y = ${style:sqlstring}", []string{"${style}", "${style:sqlstring}"}},
		{"WHERE x = '[[style]]' OR y = [[style:raw]]", []string{"[[style]]", "[[style:raw]]"}},
		{"WHERE ${__user.login} = 'a' AND $__timeFilter(day) AND day < ${__toTime_ms}", []string{"${__user.login}", "$__timeFilter", "${__toTime_ms}"}},
	} {
		if got := queryVariables(tt.sql); !slices.Equal(got, tt.want) {
			t.Errorf("queryVariables(%q) = %q, want %q", tt.sql, got, tt.want)
		}
	}
}

// scorecardSQLFile makes the scorecard's views, by its path under
// prototypes/.
const scorecardSQLFile = "clickhouse/initdb/sql/03-scorecard.sql"

// definerView matches a view an init script's SQL makes to run as its
// definer, and holds the view's name in the telemetry database.
const definerView = `(?m)^CREATE VIEW IF NOT EXISTS telemetry\.(\w+)\nDEFINER = CURRENT_USER SQL SECURITY DEFINER\n`

// grafanaGrants returns the views in the telemetry database that file, an
// init script's SQL under prototypes/, grants the grafana user, in order.
func grafanaGrants(t *testing.T, file string) []string {
	t.Helper()
	return allMatches(prototypesFile(t, file), `(?m)^GRANT SELECT ON telemetry\.(\w+) TO grafana;$`)
}

// The views the scorecard dashboard reads are made by 03-scorecard.sql, run
// as their definer, and are all it grants the grafana user: 02-users.sh
// grants it nothing, and the helper view weighted_events isn't granted. The
// pipeline views' grants are TestPipelineViewsAreGrafanasGrants's.
func TestScorecardViewsAreGrafanasOnlyGrants(t *testing.T) {
	scorecard := prototypesFile(t, scorecardSQLFile)
	created := allMatches(scorecard, definerView)
	granted := grafanaGrants(t, scorecardSQLFile)
	if want := []string{"weighted_events", "scorecard_tasks", "scorecard_alerts", "scorecard_stability"}; !slices.Equal(created, want) {
		t.Errorf("03-scorecard.sql makes definer views %q, want %q", created, want)
	}
	var read []string
	for _, p := range scorecardPanels(t) {
		if !slices.Contains(read, p.view) {
			read = append(read, p.view)
		}
	}
	if !slices.Equal(granted, read) {
		t.Errorf("grafana is granted %q, want the views the dashboard reads, %q", granted, read)
	}
	if users := prototypesFile(t, "clickhouse/initdb/02-users.sh"); strings.Contains(users, "TO grafana") {
		t.Error("02-users.sh grants grafana something, want the views 03-scorecard.sql grants to be all it may read")
	}
}

// readerDatasourceFiles are the datasources whose users grafana_reader
// bounds: the ClickHouse prototype's, as grafana, and the Collector example's,
// as otel_reader.
var readerDatasourceFiles = []string{datasourceFile, collectorDatasourceFile}

// grafana's and otel_reader's queries run for their datasource's queryTimeout
// unless they set max_execution_time, and may set it up to that plus 5 s,
// which clickhouse-go adds to the time left before the timeout: a lower cap
// would refuse every panel's query, and a higher one let a query outlast the
// panel.
func TestGrafanaTimeoutMatchesTheDatasource(t *testing.T) {
	users := prototypesFile(t, "clickhouse/initdb/02-users.sh")
	defaultTimeout := firstMatch(t, `\bmax_execution_time = (\d+) MIN 1 MAX \d+ CHANGEABLE_IN_READONLY,`, users, "grafana_reader's max_execution_time")
	maxTimeout := firstMatch(t, `\bmax_execution_time = \d+ MIN 1 MAX (\d+) CHANGEABLE_IN_READONLY,`, users, "grafana_reader's max_execution_time")
	for _, file := range readerDatasourceFiles {
		timeout := firstMatch(t, `(?m)^\s+queryTimeout:\s*"(\d+)"\s*$`, prototypesFile(t, file), file+"'s queryTimeout")
		seconds, err := strconv.Atoi(timeout)
		if err != nil {
			t.Fatalf("%s's queryTimeout %q: %v", file, timeout, err)
		}
		if want := strconv.Itoa(seconds); defaultTimeout != want {
			t.Errorf("grafana_reader's max_execution_time is %s, want %s's queryTimeout, %s", defaultTimeout, file, want)
		}
		if want := strconv.Itoa(seconds + 5); maxTimeout != want {
			t.Errorf("grafana_reader's max_execution_time MAX is %s, want %s's queryTimeout plus 5, %s", maxTimeout, file, want)
		}
	}
}

// Each datasource's pool opens at least one connection, and fewer than the
// queries grafana_reader lets its user run at once, so Grafana queues a query
// the pool can't take at once, where ClickHouse would refuse it with code 202.
func TestGrafanaPoolStaysUnderTheConcurrencyCap(t *testing.T) {
	limit := firstMatch(t, `\bmax_concurrent_queries_for_user = (\d+)\b`, prototypesFile(t, "clickhouse/initdb/02-users.sh"),
		"grafana_reader's max_concurrent_queries_for_user")
	queries, err := strconv.Atoi(limit)
	if err != nil {
		t.Fatalf("grafana_reader's max_concurrent_queries_for_user %q: %v", limit, err)
	}
	for _, file := range readerDatasourceFiles {
		pool := firstMatch(t, `(?m)^\s+maxOpenConns:\s*"(\d+)"\s*$`, prototypesFile(t, file), file+"'s maxOpenConns")
		conns, err := strconv.Atoi(pool)
		if err != nil {
			t.Fatalf("%s's maxOpenConns %q: %v", file, pool, err)
		}
		if conns < 1 || conns >= queries {
			t.Errorf("%s's maxOpenConns is %d, want 1 to %d, under grafana_reader's max_concurrent_queries_for_user of %d", file, conns, queries-1, queries)
		}
	}
}

// allMatches returns the first submatch of each match of pattern in text, in
// order.
func allMatches(text, pattern string) []string {
	var matches []string
	for _, m := range regexp.MustCompile(pattern).FindAllStringSubmatch(text, -1) {
		matches = append(matches, m[1])
	}
	return matches
}

// paneltime, which measures the panels, reads every one of them with its
// query and datasource.
func TestPaneltimeReadsTheDashboard(t *testing.T) {
	panels, err := paneltime.ParseDashboard([]byte(prototypesFile(t, dashboardFile)))
	if err != nil {
		t.Fatalf("ParseDashboard: %v", err)
	}
	if want := len(scorecardPanels(t)); len(panels) != want {
		t.Fatalf("ParseDashboard read %d panels, want %d", len(panels), want)
	}
	for _, p := range panels {
		if len(p.Queries) != 1 || len(p.Queries[0]["rawSql"]) == 0 {
			t.Errorf("panel %q read with queries %v, want one with its SQL", p.Title, p.Queries)
		}
	}
}
