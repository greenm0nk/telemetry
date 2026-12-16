package ingest

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/greenm0nk/telemetry/prototypes/grafana/grafanatest"
)

// grafanaDir holds the files the local Grafana provisions.
const grafanaDir = "../grafana"

// selector matches a PromQL series selector: the metric's name, if it has
// one, then, after any blanks, its label matchers.
var selector = regexp.MustCompile(`([a-zA-Z_:][\w:]*)?\s*\{([^}]*)\}`)

// opsSeries matches the names of the service's series that the dashboard
// reads, as Grafana Cloud stores them: each duration histogram's, the
// request's and the sink write's, its own name, requestHistogram or
// writeHistogram, for the native histogram an exponential one is stored as,
// and its _bucket, _count and _sum series for an explicit one;
// ingest.state's, a gauge with no unit, and so with no suffix;
// ingest.shutdown.errors', a counter, with _total, whose unit, {error}, adds
// none; ingest.export.interval's, a gauge in s, with _seconds;
// process.memory.usage's, an up-down counter in By, with _bytes and no _total;
// and process.cpu.time's, a counter in s, with _seconds and _total.
var opsSeries = regexp.MustCompile(`^((http_server_request|db_client_operation)_duration_seconds(_(bucket|count|sum))?|ingest_state|ingest_shutdown_errors_total|ingest_export_interval_seconds|process_memory_usage_bytes|process_cpu_time_seconds_total)$`)

// opsSeriesNames names, in an error, the series opsSeries matches.
const opsSeriesNames = "http_server_request_duration_seconds or db_client_operation_duration_seconds, each with its _bucket, _count and _sum, " +
	"ingest_state, ingest_shutdown_errors_total, ingest_export_interval_seconds, process_memory_usage_bytes or process_cpu_time_seconds_total"

// requestHistogram and writeHistogram are the request and the sink write
// duration histograms' names as Grafana Cloud and the local Prometheus store
// them: a native histogram's own name, and the stem of the _bucket, _count
// and _sum series of an explicit one.
const (
	requestHistogram = "http_server_request_duration_seconds"
	writeHistogram   = "db_client_operation_duration_seconds"
)

// dashboardHistograms are the service's histograms the dashboard reads, by
// their names as stored, each of which a query must read in both formats, as
// checkHistogramFormats decides.
var dashboardHistograms = []string{requestHistogram, writeHistogram}

// jobMatcher matches, in a selector's label matchers, the one that picks the
// job the dashboard's variable names: the label job itself, not one whose
// name only ends in job, such as exported_job.
var jobMatcher = regexp.MustCompile(`(?:^|[,\s])job\s*=\s*"\$job"`)

// queryLiteral matches what in a query, once its selectors are gone, holds no
// name it reads: a string, a range or subquery's brackets, such as
// [$__rate_interval], a number or duration, or $__range_s or $export_interval,
// numbers of seconds Grafana fills in.
var queryLiteral = regexp.MustCompile(`"[^"]*"|'[^']*'|` + "`[^`]*`" + `|\[[^\]]*\]|\b\d[\w.]*|\$(?:__range_s|` + exportIntervalVariable + `)\b`)

// groupingList matches a list of label names a query groups or matches by,
// with the keyword that starts it.
var groupingList = regexp.MustCompile(`(?i)\b(?:by|without|on|ignoring|group_left|group_right)\s*\([^)]*\)`)

// queryName matches a name in a query: a metric's, a function's, a keyword,
// or a Grafana variable.
var queryName = regexp.MustCompile(`[$a-zA-Z_:][\w:]*`)

// bracketVariable matches a Grafana variable in its deprecated [[name]] form,
// with or without a format, such as [[metric]] or [[metric:raw]], and holds
// its name.
var bracketVariable = regexp.MustCompile(`\[\[(\w+)(?::\w+)?\]\]`)

// labelValuesQuery matches a Grafana variable query that lists a label's
// values on the series of one metric, which it holds: label_values(metric,
// label).
var labelValuesQuery = regexp.MustCompile(`^\s*label_values\(\s*([a-zA-Z_:][\w:]*)\s*,\s*\w+\s*\)\s*$`)

// datasourceVariable is the ops dashboard's datasource variable, which offers
// each of the ops metrics' stores, as checkDatasourceVariable decides, and
// datasourceRef is how its panels name it, so each reads the store a viewer
// picks.
const (
	datasourceVariable = "datasource"
	datasourceRef      = "${" + datasourceVariable + "}"
)

// localStoreFile is the provisioning file of the local Prometheus, the ops
// metrics' store the dashboard opens on.
const localStoreFile = "prometheus.yaml"

// opsDatasourceFiles are the provisioning files, in
// grafana/provisioning/datasources, of the ops metrics' two stores: Grafana
// Cloud's and the local Prometheus's.
var opsDatasourceFiles = []string{"ops.yaml", localStoreFile}

// opsStore is the datasource of one of the ops metrics' stores: its name,
// which the dashboard's datasource variable shows, and its uid.
type opsStore struct{ name, uid string }

// The ops dashboard reads what the service exports, in either histogram
// format, through the store its datasource variable picks: it's valid JSON,
// every panel target has a query, every query reads only the series opsSeries
// names, of the job the dashboard's variable picks, as checkOpsQuery decides,
// and reads each histogram it reads in both formats, as
// checkHistogramBranches decides; every panel names its datasource as an
// object, and every datasource it names, its variables' included, is
// datasourceRef. A target may leave its datasource out, and then reads its
// panel's.
func TestTheOpsDashboardQueriesTheServicesMetrics(t *testing.T) {
	refs := readOpsRefs(t)

	if len(refs.exprs) == 0 || len(refs.datasourceUIDs) == 0 {
		t.Fatalf("the dashboard has %d queries and names %d datasources, want some of each", len(refs.exprs), len(refs.datasourceUIDs))
	}
	if refs.targetsWithoutExpr != 0 {
		t.Errorf("the dashboard has %d panel targets with no expr, want none", refs.targetsWithoutExpr)
	}
	if refs.panelsWithoutDatasourceObject != 0 {
		t.Errorf("the dashboard has %d panels whose datasource is missing or isn't an object, want each panel's an object whose uid is %q: a panel with none reads whatever Grafana defaults to, and one in the legacy string form reads the datasource the string names, not the store the viewer picks", refs.panelsWithoutDatasourceObject, datasourceRef)
	}
	for _, expr := range refs.exprs {
		if err := errors.Join(checkOpsQuery(expr), checkHistogramBranches(expr)); err != nil {
			t.Errorf("query %q:\n%v", expr, err)
		}
	}
	for _, got := range refs.datasourceUIDs {
		if got != datasourceRef {
			t.Errorf("the dashboard names datasource %q, want %q, its datasource variable, so it reads the store a viewer picks", got, datasourceRef)
		}
	}
}

// readOpsRefs returns what the ops dashboard refers to, failing the test if
// it isn't valid JSON.
func readOpsRefs(t *testing.T) dashboardRefs {
	t.Helper()
	var dashboard any
	if err := json.Unmarshal(readOpsDashboard(t), &dashboard); err != nil {
		t.Fatalf("the dashboard isn't valid JSON: %v", err)
	}
	var refs dashboardRefs
	refs.walk(dashboard)
	return refs
}

// templateVariable is what the tests read of one of a dashboard's variables.
type templateVariable struct {
	Name, Type, Query, Regex string
	// Definition is the copy of Query that Grafana's settings page shows.
	Definition        string
	Multi, IncludeAll bool
	// Refresh is 2 for a query run again on each change of the time range, a
	// refresh of the page included.
	Refresh int
	// Hide is 2 for a variable the page doesn't show, and SkipURLSync keeps
	// the page's address from setting it.
	Hide        int
	SkipURLSync bool
	// Current is what the variable opens on: for a datasource variable, a
	// datasource's name and uid.
	Current struct{ Text, Value string }
	// Datasource is the datasource a query variable's query runs on, as the
	// dashboard writes it: nil when it names none, and otherwise its JSON as
	// written, so null, the legacy string form and an object each read apart.
	Datasource json.RawMessage
}

// readOpsVariables returns the ops dashboard's variables.
func readOpsVariables(t *testing.T) []templateVariable {
	t.Helper()
	var dashboard struct {
		Templating struct{ List []templateVariable }
	}
	if err := json.Unmarshal(readOpsDashboard(t), &dashboard); err != nil {
		t.Fatalf("read the dashboard's variables: %v", err)
	}
	return dashboard.Templating.List
}

// The ops dashboard's variables read only what the service exports, from the
// store a viewer picks: the job variable, which every query's job="$job"
// matcher reads, is a query variable on ingest_state, so it lists a service
// from its first export rather than from its first request, and every query
// variable reads only the series the dashboard's queries may read, as
// checkVariableQuery decides, through the datasource variable, as
// checkVariableDatasource decides: one naming no datasource reads Grafana's
// default instead.
func TestTheOpsDashboardsVariablesQueryTheServicesMetrics(t *testing.T) {
	const jobQuery = "label_values(ingest_state, job)"
	job := false
	for _, v := range readOpsVariables(t) {
		if err := checkVariableType(v); err != nil {
			t.Errorf("variable %s: %v", v.Name, err)
		}
		if v.Type != "query" {
			continue
		}
		job = job || v.Name == "job"
		if v.Name == "job" && v.Query != jobQuery {
			t.Errorf("variable job's query is %q, want %q", v.Query, jobQuery)
		}
		if err := checkVariableQuery(v.Query); err != nil {
			t.Errorf("variable %s's query %q: %v", v.Name, v.Query, err)
		}
		if err := checkVariableDatasource(v); err != nil {
			t.Errorf("variable %s: %v", v.Name, err)
		}
	}
	if !job {
		t.Error(`the dashboard has no query variable called job, want the one its job="$job" matchers read`)
	}
}

// The ops dashboard's datasource variable, which every datasource it names
// reads, offers both of the ops metrics' stores, Grafana Cloud's and the local
// Prometheus's, each of which opsDatasources finds is a Prometheus
// datasource, and no other kind, and opens on the local Prometheus, as
// checkDatasourceVariable decides.
func TestTheOpsDashboardsDatasourceVariableOffersBothStores(t *testing.T) {
	vars := readOpsVariables(t)
	i := slices.IndexFunc(vars, func(v templateVariable) bool { return v.Name == datasourceVariable })
	if i < 0 {
		t.Fatalf("the dashboard has no variable called %s, want the one its datasources, %s, read", datasourceVariable, datasourceRef)
	}
	if err := checkDatasourceVariable(vars[i], opsDatasources(t)[localStoreFile]); err != nil {
		t.Errorf("variable %s:\n%v", datasourceVariable, err)
	}
}

// checkDatasourceVariable returns an error for each way v, a dashboard's
// datasource variable, could offer what isn't one of the ops metrics' stores,
// leave one out, or open on any but opensOn: it must be a datasource variable
// listing the Prometheus datasources, with no regex, which could drop one,
// one at a time, as a panel's datasourceRef reads one, and open on opensOn,
// by its name and its uid.
func checkDatasourceVariable(v templateVariable, opensOn opsStore) error {
	var errs []error
	if v.Type != "datasource" {
		errs = append(errs, fmt.Errorf("is a %s variable, want a datasource variable", v.Type))
	}
	if v.Query != "prometheus" {
		errs = append(errs, fmt.Errorf("lists datasources of type %q, want prometheus, the type of every ops store", v.Query))
	}
	if v.Regex != "" {
		errs = append(errs, fmt.Errorf("has regex %q, want none, so it offers every ops store", v.Regex))
	}
	if v.Multi || v.IncludeAll {
		errs = append(errs, errors.New("allows more than one choice, want one store at a time, which each panel reads"))
	}
	if got := (opsStore{name: v.Current.Text, uid: v.Current.Value}); got != opensOn {
		errs = append(errs, fmt.Errorf("opens on %q, of uid %q, want %q, of uid %q", got.name, got.uid, opensOn.name, opensOn.uid))
	}
	return errors.Join(errs...)
}

// checkDatasourceVariable takes a datasource variable listing the Prometheus
// datasources one at a time and opening on the store given, and refuses one
// of another kind, one listing another type of datasource, one with a regex,
// one allowing several choices or all, and one opening on the other store, on
// the store given under the other's name, or on what isn't a store.
func TestCheckDatasourceVariableRefusesEachBrokenRule(t *testing.T) {
	local := opsStore{name: "Local", uid: "local"}
	good := templateVariable{Name: datasourceVariable, Type: "datasource", Query: "prometheus"}
	good.Current.Text, good.Current.Value = local.name, local.uid
	if err := checkDatasourceVariable(good, local); err != nil {
		t.Errorf("checkDatasourceVariable(%+v) = %v, want nil", good, err)
	}
	for _, r := range []struct {
		desc string
		edit func(v *templateVariable)
		want string
	}{
		{"a query variable", func(v *templateVariable) { v.Type = "query" }, "is a query variable"},
		{"another type of datasource", func(v *templateVariable) { v.Query = "grafana-postgresql-datasource" }, `lists datasources of type "grafana-postgresql-datasource"`},
		{"a regex", func(v *templateVariable) { v.Regex = "/Local/" }, `has regex "/Local/"`},
		{"several choices", func(v *templateVariable) { v.Multi = true }, "allows more than one choice"},
		{"all", func(v *templateVariable) { v.IncludeAll = true }, "allows more than one choice"},
		{"the other store", func(v *templateVariable) { v.Current.Text, v.Current.Value = "Cloud", "cloud" }, `opens on "Cloud", of uid "cloud"`},
		{"the other store's name", func(v *templateVariable) { v.Current.Text = "Cloud" }, `opens on "Cloud", of uid "local"`},
		{"another datasource", func(v *templateVariable) { v.Current.Value = "telemetry-postgres" }, `opens on "Local", of uid "telemetry-postgres"`},
	} {
		v := good
		r.edit(&v)
		if err := checkDatasourceVariable(v, local); err == nil || !strings.Contains(err.Error(), r.want) {
			t.Errorf("checkDatasourceVariable(%s) = %v, want an error holding %q", r.desc, err, r.want)
		}
	}
}

// readOpsDashboard returns the ops dashboard's JSON.
func readOpsDashboard(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(grafanaDir, "dashboards", "ops", "ingest-ops.json"))
	if err != nil {
		t.Fatalf("read the dashboard: %v", err)
	}
	return b
}

// checkVariableType returns an error if v, one of a dashboard's variables, is
// an ad hoc filter or a group-by variable. Either passes every other rule
// here, yet lists, to a signed-in viewer, the label names of every series in
// the store a viewer picks, and an ad hoc filter their values too, not only
// the service's: a Grafana Cloud stack can hold more than its metrics.
func checkVariableType(v templateVariable) error {
	if v.Type == "adhoc" || v.Type == "groupby" {
		return fmt.Errorf("is of type %s, want neither adhoc nor groupby: such a variable lists label names or values from every series in the store a viewer picks, not only the service's", v.Type)
	}
	return nil
}

// checkVariableType takes a query variable and a datasource variable, and
// refuses an ad hoc filter and a group-by variable, naming the type.
func TestCheckVariableTypeRefusesAdHocAndGroupBy(t *testing.T) {
	for _, r := range []struct{ typ, want string }{
		{"query", ""},
		{"datasource", ""},
		{"adhoc", "is of type adhoc"},
		{"groupby", "is of type groupby"},
	} {
		err := checkVariableType(templateVariable{Type: r.typ})
		if r.want == "" {
			if err != nil {
				t.Errorf("checkVariableType(type %s) = %v, want nil", r.typ, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), r.want) {
			t.Errorf("checkVariableType(type %s) = %v, want an error holding %q", r.typ, err, r.want)
		}
	}
}

// checkVariableQuery returns an error unless query, a Grafana query
// variable's, is label_values on one of the series opsSeries matches, or
// exportIntervalQuery, exactly, so the variable offers only what the service
// exports.
func checkVariableQuery(query string) error {
	if query == exportIntervalQuery {
		return nil
	}
	m := labelValuesQuery.FindStringSubmatch(query)
	if m == nil {
		return errors.New("isn't label_values(metric, label), want label_values on " + opsSeriesNames)
	}
	if !opsSeries.MatchString(m[1]) {
		return fmt.Errorf("reads %s, want %s", m[1], opsSeriesNames)
	}
	return nil
}

// checkVariableQuery takes label_values on any of the histogram's series,
// native or classic, on ingest_state or on ingest_shutdown_errors_total, and
// exportIntervalQuery, and refuses label_values on any other metric or with no
// metric, which reads every series, and any other kind of query, one close to
// exportIntervalQuery included.
func TestCheckVariableQueryTakesOnlyTheOpsSeries(t *testing.T) {
	for _, r := range []struct{ query, want string }{
		{"label_values(http_server_request_duration_seconds, job)", ""},
		{"label_values(http_server_request_duration_seconds_count, job)", ""},
		{"label_values(http_server_request_duration_seconds_bucket,job)", ""},
		{"label_values(ingest_state, job)", ""},
		{"label_values(ingest_shutdown_errors_total, job)", ""},
		{exportIntervalQuery, ""},
		{strings.Replace(exportIntervalQuery, "vector(", "vector(1", 1), "isn't label_values(metric, label)"},
		{strings.Replace(exportIntervalQuery, `{job="$job"}`, "", 1), "isn't label_values(metric, label)"},
		{"label_values(ingest_state_ratio, job)", "reads ingest_state_ratio"},
		{"label_values(target_info, job)", "reads target_info"},
		{"label_values(job)", "isn't label_values(metric, label)"},
		{`label_values(target_info{job="ingest"}, job)`, "isn't label_values(metric, label)"},
		{"query_result(count by (job) (target_info))", "isn't label_values(metric, label)"},
	} {
		err := checkVariableQuery(r.query)
		if r.want == "" {
			if err != nil {
				t.Errorf("checkVariableQuery(%q) = %v, want nil", r.query, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), r.want) {
			t.Errorf("checkVariableQuery(%q) = %v, want an error holding %q", r.query, err, r.want)
		}
	}
}

// checkVariableDatasource returns an error unless v, a dashboard's query
// variable, names its datasource as an object whose uid, as datasourceUID
// reads it, is datasourceRef, as a panel does, so its query runs on the store
// a viewer picks: one naming none runs on Grafana's default datasource, one
// in the legacy string form on the datasource the string names, and null
// names none.
func checkVariableDatasource(v templateVariable) error {
	if v.Datasource == nil {
		return fmt.Errorf("names no datasource, want an object whose uid is %q, its datasource variable: a query variable naming none runs on Grafana's default datasource", datasourceRef)
	}
	var ds any
	if err := json.Unmarshal(v.Datasource, &ds); err != nil {
		return fmt.Errorf("names a datasource that isn't valid JSON: %w", err)
	}
	if _, isObject := ds.(map[string]any); !isObject {
		return fmt.Errorf("names its datasource as %s, want an object whose uid is %q, its datasource variable, so its query runs on the store a viewer picks", v.Datasource, datasourceRef)
	}
	if uid := datasourceUID(ds); uid != datasourceRef {
		return fmt.Errorf("names datasource %q, want %q, its datasource variable, so its query runs on the store a viewer picks", uid, datasourceRef)
	}
	return nil
}

// checkVariableDatasource takes a query variable naming the datasource
// variable as an object, and refuses one naming no datasource, as the ops
// dashboard's job variable would with its datasource left out, one naming it
// in the legacy string form, one whose datasource is null, and one naming
// another datasource's uid.
func TestCheckVariableDatasourceTakesOnlyTheDatasourceVariable(t *testing.T) {
	const job = `{"name": "job", "type": "query", "query": "label_values(http_server_request_duration_seconds_count, job)"`
	for _, r := range []struct{ desc, variable, want string }{
		{"the datasource variable", job + `, "datasource": {"type": "prometheus", "uid": "${datasource}"}}`, ""},
		{"none", job + `}`, "names no datasource"},
		{"the string form", job + `, "datasource": "${datasource}"}`, `names its datasource as "${datasource}"`},
		{"null", job + `, "datasource": null}`, "names its datasource as null"},
		{"another uid", job + `, "datasource": {"type": "prometheus", "uid": "grafana-cloud-prometheus"}}`, `names datasource "grafana-cloud-prometheus"`},
	} {
		var v templateVariable
		if err := json.Unmarshal([]byte(r.variable), &v); err != nil {
			t.Fatalf("decode the variable with %s: %v", r.desc, err)
		}
		err := checkVariableDatasource(v)
		if r.want == "" {
			if err != nil {
				t.Errorf("checkVariableDatasource(%s) = %v, want nil", r.desc, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), r.want) {
			t.Errorf("checkVariableDatasource(%s) = %v, want an error holding %q", r.desc, err, r.want)
		}
	}
}

// checkOpsQuery returns an error unless expr, a PromQL query, selects series,
// each named as one opsSeries matches, with a job="$job" matcher, and reads
// nothing else, as bareNames finds.
func checkOpsQuery(expr string) error {
	selectors := selector.FindAllStringSubmatch(expr, -1)
	if len(selectors) == 0 {
		return errors.New("selects no series")
	}
	var errs []error
	for _, s := range selectors {
		if !opsSeries.MatchString(s[1]) || !jobMatcher.MatchString(s[2]) {
			errs = append(errs, fmt.Errorf("selects %s{%s}, want %s of job=\"$job\"", s[1], s[2], opsSeriesNames))
		}
	}
	for _, n := range bareNames(expr) {
		errs = append(errs, fmt.Errorf("reads %s outside a series selector, want only %s of job=\"$job\"", n, opsSeriesNames))
	}
	return errors.Join(errs...)
}

// bareNames returns the names expr reads outside its series selectors that
// aren't PromQL's own: a metric with no label matchers, such as target_info
// or the histogram's own series, or a Grafana variable that could stand for
// one, $name, or [[name]], which it gives as $name. A name followed by "(" is
// a function's, one in a grouping list a label's, and isPromQLKeyword knows
// the rest of PromQL's.
func bareNames(expr string) []string {
	rest := selector.ReplaceAllString(expr, " ")
	// Before the literals go, since their range alternative would take a
	// [[name]] variable's brackets for a range's, and remove the name.
	rest = bracketVariable.ReplaceAllString(rest, "$$${1}")
	rest = queryLiteral.ReplaceAllString(rest, " ")
	rest = groupingList.ReplaceAllString(rest, " ")
	var names []string
	for _, at := range queryName.FindAllStringIndex(rest, -1) {
		n := rest[at[0]:at[1]]
		if isPromQLKeyword(n) || strings.HasPrefix(strings.TrimSpace(rest[at[1]:]), "(") {
			continue
		}
		names = append(names, n)
	}
	return names
}

// isPromQLKeyword reports whether n is one of PromQL's keywords that can stand
// in a query outside a selector, a function call or a grouping list: a binary
// operator, a modifier, or a number's name. Like PromQL, it ignores case.
func isPromQLKeyword(n string) bool {
	switch strings.ToLower(n) {
	case "and", "or", "unless", "atan2", "bool", "offset", "group_left", "group_right", "inf", "nan":
		return true
	}
	return false
}

// checkOpsQuery takes the queries the dashboard needs: the histograms' series,
// native and classic, ingest_state, ingest_shutdown_errors_total and the
// process metrics of the job, with blanks where PromQL allows them, grouped
// and matched by labels, around functions, numbers, ranges and $__range_s.
func TestCheckOpsQueryTakesTheJobsOpsSeries(t *testing.T) {
	for _, expr := range []string{
		`sum by (http_response_status_code) (histogram_count(rate(http_server_request_duration_seconds{job="$job"}[$__rate_interval])))`,
		`histogram_quantile(0.95, sum(rate(http_server_request_duration_seconds {job="$job", http_route="/v1/events"}[$__rate_interval])))`,
		`sum by (http_response_status_code) (rate(http_server_request_duration_seconds_count{job="$job"}[$__rate_interval]))`,
		`histogram_quantile(0.95, sum by (le) (rate(http_server_request_duration_seconds_bucket{job="$job", http_route="/v1/events"}[$__rate_interval])))`,
		`(sum(rate(http_server_request_duration_seconds_count{job="$job", http_response_status_code=~"4.."}[5m])) or vector(0)) / sum(rate(http_server_request_duration_seconds_count{job="$job"}[5m]))`,
		`http_server_request_duration_seconds_count {job="$job"}`,
		`http_server_request_duration_seconds_sum{ job = "$job" }`,
		`http_server_request_duration_seconds_bucket{le="0.5",job="$job"}`,
		`sum without (le) (http_server_request_duration_seconds_bucket{job="$job"}) / ignoring (http_route) group_left sum(http_server_request_duration_seconds_count{job="$job"} offset 1h)`,
		`sum(rate(http_server_request_duration_seconds_sum{job="$job"}[5m:1m])) > bool 1e3 AND ON(job) http_server_request_duration_seconds_count{job="$job"}`,
		// A range given by a variable in its [[name]] form.
		`sum(rate(http_server_request_duration_seconds_count{job="$job"}[[[__rate_interval]]]))`,
		`1 * max(last_over_time(ingest_state{job="$job", state="starting"}[$__rate_interval])) + 2 * max(last_over_time(ingest_state{job="$job", state="ready"}[$__rate_interval]))`,
		`max(absent_over_time(ingest_state{job="$job"}[$__rate_interval])) or vector(0)`,
		runningCountQuery,
		shutdownErrorsQuery,
		memoryQuery,
		cpuQuery,
		availabilityQuery,
		restartsQuery,
		writeLatencyQuery("0.99"),
		failedWritesQuery,
	} {
		if err := checkOpsQuery(expr); err != nil {
			t.Errorf("checkOpsQuery(%q) = %v, want nil", expr, err)
		}
	}
}

// checkOpsQuery refuses a query that reads anything but the histogram's
// series, ingest_state or ingest_shutdown_errors_total of the job, naming
// what it reads: another metric, bare or joined on no labels, a series with
// no job matcher, or with one only of a label whose name ends in job, and a
// query that selects no series.
func TestCheckOpsQueryRefusesWhatIsntTheJobsOpsSeries(t *testing.T) {
	const count = `http_server_request_duration_seconds_count{job="$job"}`
	for _, r := range []struct{ desc, expr, want string }{
		{"a count of target_info", `sum(rate(` + count + `[5m])) / scalar(count(target_info))`, "reads target_info outside"},
		{"up, joined on no labels", `sum(rate(` + count + `[5m])) and on() up`, "reads up outside"},
		{"the histogram with no selector", count + ` / sum(http_server_request_duration_seconds_count)`, "reads http_server_request_duration_seconds_count outside"},
		{"the native histogram with no selector", count + ` / sum(histogram_count(http_server_request_duration_seconds))`, "reads http_server_request_duration_seconds outside"},
		{"the native histogram of another job", `histogram_count(http_server_request_duration_seconds{job="other"})`, `selects http_server_request_duration_seconds{job="other"}`},
		// The SDK's name for the histogram, before Prometheus's conversion.
		{"the histogram without its unit", `http_server_request_duration{job="$job"}`, `selects http_server_request_duration{job="$job"}`},
		{"a Grafana variable for a metric", count + ` / $metric`, "reads $metric outside"},
		{"a Grafana variable for a metric, in its [[name]] form", count + ` / [[metric]]`, "reads $metric outside"},
		{"a Grafana variable for a metric, in its [[name:format]] form", count + ` / [[metric:raw]]`, "reads $metric outside"},
		{"exported_job", `http_server_request_duration_seconds_count{exported_job="$job"}`, `selects http_server_request_duration_seconds_count{exported_job="$job"}`},
		{"xjob", `http_server_request_duration_seconds_count{xjob="$job"}`, `selects http_server_request_duration_seconds_count{xjob="$job"}`},
		{"another job", `http_server_request_duration_seconds_count{job="other"}`, `selects http_server_request_duration_seconds_count{job="other"}`},
		{"a job matched by pattern", `http_server_request_duration_seconds_count{job=~"$job"}`, `selects http_server_request_duration_seconds_count{job=~"$job"}`},
		{"another metric of the job", `up{job="$job"}`, `selects up{job="$job"}`},
		{"a selector with no name", `{__name__="target_info", job="$job"}`, `selects {__name__="target_info", job="$job"}`},
		{"no selector", `vector(1)`, "selects no series"},
		{"the state of every job", `max(ingest_state{state="ready"})`, `selects ingest_state{state="ready"}`},
		{"the state with no selector", count + ` and on() ingest_state`, "reads ingest_state outside"},
		// The name Grafana Cloud would give a gauge in the unit 1.
		{"the state with a unit's suffix", `ingest_state_ratio{job="$job"}`, `selects ingest_state_ratio{job="$job"}`},
		// The counter's name without the _total Grafana Cloud adds.
		{"the shutdown errors without their counter's suffix", `ingest_shutdown_errors{job="$job"}`, `selects ingest_shutdown_errors{job="$job"}`},
		{"the shutdown errors of every job", `sum(ingest_shutdown_errors_total{kind="other"})`, `selects ingest_shutdown_errors_total{kind="other"}`},
		// The names the process metrics and the write histogram would have
		// without the suffixes their units and kinds add.
		{"the memory without its unit's suffix", `process_memory_usage{job="$job"}`, `selects process_memory_usage{job="$job"}`},
		{"the CPU time without its counter's suffix", `process_cpu_time_seconds{job="$job"}`, `selects process_cpu_time_seconds{job="$job"}`},
		{"the write histogram without its unit", `db_client_operation_duration{job="$job"}`, `selects db_client_operation_duration{job="$job"}`},
		{"a runtime metric the service no longer sends", `go_memory_used_bytes{job="$job"}`, `selects go_memory_used_bytes{job="$job"}`},
		{"a Grafana variable that only starts as the range's seconds", count + ` / $__range_sx`, "reads $__range_sx outside"},
	} {
		if err := checkOpsQuery(r.expr); err == nil || !strings.Contains(err.Error(), r.want) {
			t.Errorf("checkOpsQuery(%s) = %v, want an error holding %q", r.desc, err, r.want)
		}
	}
}

// queryString matches a string in a query, whose content, parentheses
// included, is no part of its structure.
var queryString = regexp.MustCompile(`"[^"]*"|'[^']*'|` + "`[^`]*`")

// calledName matches the name of the function a parenthesis calls, at the
// end of the query before it: a name, then any blanks.
var calledName = regexp.MustCompile(`([a-zA-Z_]\w*)\s*$`)

// histogramSelector is a selector of a histogram in a query: where it starts
// and ends, and its label matchers, without blanks.
type histogramSelector struct {
	start, end int
	matchers   string
}

// functionCall is a function call in a query: the function's name, and where
// its arguments start and end, inside its parentheses.
type functionCall struct {
	name       string
	start, end int
}

// checkHistogramBranches returns an error unless expr, a PromQL query, reads
// each of dashboardHistograms it reads in both formats, as
// checkHistogramFormats decides.
func checkHistogramBranches(expr string) error {
	errs := make([]error, 0, len(dashboardHistograms))
	for _, histogram := range dashboardHistograms {
		errs = append(errs, checkHistogramFormats(expr, histogram))
	}
	return errors.Join(errs...)
}

// checkHistogramFormats returns an error unless expr, a PromQL query, reads
// histogram, if it does, in both formats, as the stores keep them: the native
// histogram an exponential one becomes, by histogram's name alone, and the
// classic _bucket, _count or _sum series of an explicit one. Each native
// selector must have a classic one with the same label matchers, so a panel
// can't serve one format alone; no function call may hold both, since a
// function given classic and native histograms at once returns nothing; and
// the query must be, at its top level, an or of branches that each read one
// format, the native first, as checkTopLevelBranches decides. Each branch is
// a float result of its own, a ratio's numerator and denominator inside it,
// as in histogram_quantile(0.5, sum(rate(native[w]))) or
// histogram_quantile(0.5, sum by (le) (rate(classic_bucket[w]))).
func checkHistogramFormats(expr, histogram string) error {
	native, classic := histogramSelectors(expr, histogram)
	if len(native)+len(classic) == 0 {
		return nil
	}
	var errs []error
	if got, want := matcherSet(native), matcherSet(classic); !slices.Equal(got, want) {
		errs = append(errs, fmt.Errorf("reads the native histogram, the exponential format, with label matchers %q, and its classic series, the explicit format, with %q: want both, with the same matchers, so the panel reads either format", got, want))
	}
	for _, call := range functionCalls(expr) {
		if holdsSelector(call, native) && holdsSelector(call, classic) {
			errs = append(errs, fmt.Errorf("%s(...) holds both the native histogram and its classic series, which together it reads as nothing: want each in a branch of its own, joined by or", call.name))
		}
	}
	if err := checkTopLevelBranches(expr, histogram); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// checkTopLevelBranches returns an error unless expr is an or of branches, as
// orBranches splits it at its top level, that each read at most one of
// histogram's formats, any native branch before any classic one. A
// ratio of two ors lets its numerator and its denominator each pick a format
// of its own, so while a store holds both, as after a switch of the ops
// config's histograms key, it divides one run's rate by the other's: a share
// that never happened. With the ratio inside each branch, each format's
// numerator divides by its own denominator. The native branch comes first in
// every query, so while a store holds both formats, a panel that sums to one
// series reads one format, and a panel by status reads each status from the
// native histogram where it has that status.
// A branch that reads neither format, such as vector(0), may stand anywhere.
func checkTopLevelBranches(expr, histogram string) error {
	const want = "want the query, at its top level, an or of branches that each read one format, the native histogram's before its classic series', so a ratio's numerator and denominator read the same format"
	classicSeen := false
	for _, branch := range orBranches(expr) {
		native, classic := histogramSelectors(branch, histogram)
		switch {
		case len(native) > 0 && len(classic) > 0:
			return fmt.Errorf("its top-level branch %s reads both formats: %s", strings.TrimSpace(branch), want)
		case len(native) > 0 && classicSeen:
			return fmt.Errorf("its top-level branch %s reads the native histogram after a branch of its classic series: %s", strings.TrimSpace(branch), want)
		}
		classicSeen = classicSeen || len(classic) > 0
	}
	return nil
}

// orOperator matches PromQL's or operator as a word of its own, in any case,
// as PromQL reads it.
var orOperator = regexp.MustCompile(`(?i)\bor\b`)

// orBranches returns the branches of expr's top-level or: expr, once any
// parentheses that enclose all of it are gone, as enclosedQuery finds them,
// split at each or outside every parenthesis, string and grouping list, as
// queryStructure blanks those. A query with no such or is one branch.
func orBranches(expr string) []string {
	structure := queryStructure(expr)
	from, to := enclosedQuery(structure)
	body, top := expr[from:to], structure[from:to]
	var branches []string
	start := 0
	for _, m := range orOperator.FindAllStringIndex(top, -1) {
		if openParens(top[:m[0]]) == 0 {
			branches = append(branches, body[start:m[0]])
			start = m[1]
		}
	}
	return append(branches, body[start:])
}

// enclosedQuery returns where the query in structure, a query's structure as
// queryStructure gives it, starts and ends once the blanks around it, and any
// parentheses that enclose all of it, are gone.
func enclosedQuery(structure string) (from, to int) {
	from, to = 0, len(structure)
	for {
		s := strings.TrimLeftFunc(structure[from:to], unicode.IsSpace)
		from = to - len(s)
		s = strings.TrimRightFunc(s, unicode.IsSpace)
		to = from + len(s)
		if !strings.HasPrefix(s, "(") || closingParen(s) != len(s)-1 {
			return from, to
		}
		from, to = from+1, to-1
	}
}

// closingParen returns where the parenthesis that s starts with is closed, or
// -1 if it isn't.
func closingParen(s string) int {
	depth := 0
	for i := range len(s) {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// openParens returns how many of the parentheses s opens it leaves open.
func openParens(s string) int {
	return strings.Count(s, "(") - strings.Count(s, ")")
}

// histogramSelectors returns expr's selectors of histogram, a histogram's name
// as stored: those of the native histogram, named histogram, and those of its
// classic series, named histogram with a suffix.
func histogramSelectors(expr, histogram string) (native, classic []histogramSelector) {
	for _, m := range selector.FindAllStringSubmatchIndex(expr, -1) {
		// A selector with no name has no name group.
		if m[2] < 0 {
			continue
		}
		name := expr[m[2]:m[3]]
		s := histogramSelector{start: m[0], end: m[1], matchers: strings.Join(strings.Fields(expr[m[4]:m[5]]), "")}
		switch {
		case name == histogram:
			native = append(native, s)
		case strings.HasPrefix(name, histogram+"_"):
			classic = append(classic, s)
		}
	}
	return native, classic
}

// matcherSet returns the label matchers of selectors, sorted.
func matcherSet(selectors []histogramSelector) []string {
	set := make([]string, 0, len(selectors))
	for _, s := range selectors {
		set = append(set, s.matchers)
	}
	slices.Sort(set)
	return set
}

// holdsSelector reports whether call's arguments hold any of selectors.
func holdsSelector(call functionCall, selectors []histogramSelector) bool {
	return slices.ContainsFunc(selectors, func(s histogramSelector) bool { return call.start <= s.start && s.end <= call.end })
}

// functionCalls returns expr's function calls: each pair of parentheses with
// a function's name before it, aggregations included, such as sum by (le)
// (...). A pair after an operator, a keyword or nothing only groups, and the
// parentheses of grouping lists, such as by (le), and of strings are none. It
// reads expr's queryStructure, with those blanked out, so each call's place
// is its place in expr.
func functionCalls(expr string) []functionCall {
	structure := queryStructure(expr)
	var calls []functionCall
	var opens []int
	for i := range len(structure) {
		switch structure[i] {
		case '(':
			opens = append(opens, i)
		case ')':
			// An unmatched one is PromQL's to refuse.
			if len(opens) == 0 {
				continue
			}
			open := opens[len(opens)-1]
			opens = opens[:len(opens)-1]
			if m := calledName.FindStringSubmatch(structure[:open]); m != nil && !isPromQLKeyword(m[1]) {
				calls = append(calls, functionCall{name: m[1], start: open + 1, end: i})
			}
		}
	}
	return calls
}

// queryStructure returns expr with its strings and grouping lists blanked
// out, so the parentheses left are its function calls' and its groups', and
// what's left of each part of expr is in its place in expr.
func queryStructure(expr string) string {
	return blankOut(blankOut(expr, queryString), groupingList)
}

// blankOut returns s with each match of pattern replaced by as many blanks.
func blankOut(s string, pattern *regexp.Regexp) string {
	return pattern.ReplaceAllStringFunc(s, func(m string) string { return strings.Repeat(" ", len(m)) })
}

// checkHistogramBranches takes the dashboard's forms, a native branch and a
// classic one with the same matchers, joined by or at the top level, with
// parentheses around all of the query or none, a ratio inside each branch
// with vector(0)'s fallback inside its numerator, and vector(0) as a further
// branch; a parenthesis in a string, balanced or not; a query that doesn't
// read the histogram; and the write histogram's failed writes, each branch an
// or of its own. It refuses the histogram read in one format alone, the
// write histogram's too, branches with other matchers, the two mixed inside
// one function, whose name it gives, and, at the top level, a branch that
// reads both, as a ratio of two ors does, and a native branch after a classic
// one.
func TestCheckHistogramBranchesWantsAPairOfBranches(t *testing.T) {
	const (
		native    = `http_server_request_duration_seconds{job="$job"}`
		classic   = `http_server_request_duration_seconds_bucket{job="$job"}`
		count     = `http_server_request_duration_seconds_count{job="$job"}`
		native4xx = `http_server_request_duration_seconds{job="$job", http_response_status_code=~"4.."}`
		count4xx  = `http_server_request_duration_seconds_count{job="$job", http_response_status_code=~"4.."}`
		routed    = `http_server_request_duration_seconds{job="$job", http_route=~"(/v1/events)"}`
		quantiles = `histogram_quantile(0.5, sum(rate(` + native + `[5m]))) or histogram_quantile(0.5, sum by (le) (rate(` + classic + `[5m])))`
	)
	for _, expr := range []string{
		quantiles,
		`(` + quantiles + `)`,
		`((sum(histogram_count(rate(` + native4xx + `[5m]))) or vector(0)) / sum(histogram_count(rate(` + native + `[5m])))) or ((sum(rate(` + count4xx + `[5m])) or vector(0)) / sum(rate(` + count + `[5m])))`,
		`sum(histogram_count(rate(` + native + `[5m]))) or sum(rate(` + count + `[5m])) or vector(0)`,
		`sum(histogram_count(rate(` + routed + `[5m]))) or sum(rate(http_server_request_duration_seconds_count{job="$job", http_route=~"(/v1/events)"}[5m]))`,
		`sum(histogram_count(rate(http_server_request_duration_seconds{job="$job", http_route!="("}[5m]))) or sum(rate(http_server_request_duration_seconds_count{job="$job", http_route!="("}[5m]))`,
		`max(absent_over_time(ingest_state{job="$job"}[5m])) or vector(0)`,
		failedWritesQuery,
	} {
		if err := checkHistogramBranches(expr); err != nil {
			t.Errorf("checkHistogramBranches(%q) = %v, want nil", expr, err)
		}
	}
	const (
		oneFormat   = "want both, with the same matchers"
		topBranches = "want the query, at its top level, an or of branches that each read one format"
	)
	for _, r := range []struct{ desc, expr, want string }{
		{"the classic series alone", `sum(rate(` + count + `[5m]))`, oneFormat},
		{"the native histogram alone", `sum(histogram_count(rate(` + native + `[5m])))`, oneFormat},
		{"branches of other matchers", `sum(histogram_count(rate(` + routed + `[5m]))) or sum(rate(` + count + `[5m]))`, oneFormat},
		{"both inside histogram_quantile", `histogram_quantile(0.5, sum(rate(` + native + `[5m])) or sum by (le) (rate(` + classic + `[5m])))`, "histogram_quantile(...) holds both"},
		{"both inside sum", `sum(histogram_count(rate(` + native + `[5m])) or rate(` + count + `[5m]))`, "sum(...) holds both"},
		{"a ratio of two ors", `(sum(histogram_count(rate(` + native4xx + `[5m]))) or sum(rate(` + count4xx + `[5m])) or vector(0)) / (sum(histogram_count(rate(` + native + `[5m]))) or sum(rate(` + count + `[5m])))`, topBranches},
		{"the classic branch first", `sum(rate(` + count + `[5m])) or sum(histogram_count(rate(` + native + `[5m])))`, topBranches},
		{"the write histogram's native alone", `histogram_quantile(0.5, sum(rate(db_client_operation_duration_seconds{job="$job"}[5m])))`, oneFormat},
	} {
		if err := checkHistogramBranches(r.expr); err == nil || !strings.Contains(err.Error(), r.want) {
			t.Errorf("checkHistogramBranches(%s) = %v, want an error holding %q", r.desc, err, r.want)
		}
	}
}

// opsPanel is the part of one of the ops dashboard's panels that the tests of
// its panels read.
type opsPanel struct {
	// ID and Title name the panel in an error.
	ID          int
	Title       string
	Description string
	Type        string
	Targets     []opsTarget
	// GridPos is where the panel sits. Its width, W, sets how many points
	// Grafana asks for, and so the panel's $__interval and $__rate_interval.
	GridPos struct{ W int }
	// FieldConfig holds the panel's unit and its value mappings: each maps
	// the values its keys name to a text.
	FieldConfig struct {
		Defaults struct {
			Unit     string
			Mappings []struct {
				Options map[string]struct{ Text string }
			}
		}
	}
}

// opsTarget is one of an opsPanel's queries, and the legend it's drawn with:
// Expr a PromQL query's, for the ops dashboard, and RawSQL a ClickHouse
// query's, for the Collector example's. Interval is a PromQL query's minimum
// step, which $__rate_interval is at least four times.
type opsTarget struct {
	Expr, LegendFormat, RawSQL, Interval string
}

// readOpsPanels returns the ops dashboard's panels.
func readOpsPanels(t *testing.T) []opsPanel {
	t.Helper()
	return decodePanels(t, readOpsDashboard(t))
}

// decodePanels returns the panels of b, a dashboard's JSON.
func decodePanels(t *testing.T, b []byte) []opsPanel {
	t.Helper()
	var dashboard struct{ Panels []opsPanel }
	if err := json.Unmarshal(b, &dashboard); err != nil {
		t.Fatalf("read the dashboard's panels: %v", err)
	}
	return dashboard.Panels
}

// collectorDashboard is the Collector example's dashboard, by its path from
// this package's folder.
const collectorDashboard = "../grafana/dashboards/collector/ingest-ops-collector.json"

// collectorStateList matches the Collector dashboard's State panel's list of
// the states, as its SQL codes each by its place in the list, from 1, and
// holds the list's items.
var collectorStateList = regexp.MustCompile(`indexOf\(\[([^\]]*)\], Attributes\['state'\]\)`)

// The Collector dashboard's State panel names each code as the service names
// the state: its SQL codes a state by its place in a list, from 1, and the
// list is the service's states, in the order of their codes in
// statemetrics.go; its one value mapping maps each place, k, to the list's
// k-th name, and maps nothing else.
func TestTheCollectorDashboardsStateCodesAreTheServicesStates(t *testing.T) {
	b, err := os.ReadFile(collectorDashboard)
	if err != nil {
		t.Fatalf("read the Collector dashboard: %v", err)
	}
	panels := decodePanels(t, b)
	i := slices.IndexFunc(panels, func(p opsPanel) bool { return p.Title == "State" })
	if i < 0 || len(panels[i].Targets) != 1 || len(panels[i].FieldConfig.Defaults.Mappings) != 1 {
		t.Fatal("the Collector dashboard has no State panel with one query and one value mapping")
	}
	m := collectorStateList.FindStringSubmatch(panels[i].Targets[0].RawSQL)
	if m == nil {
		t.Fatalf("the State panel's SQL %q has no indexOf([...], Attributes['state'])", panels[i].Targets[0].RawSQL)
	}
	var listed []string
	for item := range strings.SplitSeq(m[1], ",") {
		listed = append(listed, strings.Trim(strings.TrimSpace(item), "'"))
	}
	if want := statesInOrder(); !slices.Equal(listed, want) {
		t.Errorf("the State panel's SQL codes the states %q, want the service's, in order, %q", listed, want)
	}
	mapped := make(map[string]string)
	for code, to := range panels[i].FieldConfig.Defaults.Mappings[0].Options {
		mapped[code] = to.Text
	}
	want := make(map[string]string, len(listed))
	for k, name := range listed {
		want[strconv.Itoa(k+1)] = name
	}
	if !maps.Equal(mapped, want) {
		t.Errorf("the State panel maps %v, want %v: each code to the name its SQL codes it from, and nothing else", mapped, want)
	}
}

// The ops dashboard shows the service's state over time, in a state-timeline
// panel that names each state the service reports, and whether the service
// reports at all, in a panel on ingest_state's absence: a pushed series
// lingers for minutes after the service has stopped sending it. The two
// panels are as wide as each other, so they read the same $__rate_interval,
// and the State panel stops showing a service's last state as the Reporting
// panel shows it as not reporting.
func TestTheOpsDashboardShowsTheStateAndWhetherItsReported(t *testing.T) {
	panels := readOpsPanels(t)
	state := slices.IndexFunc(panels, showsEachState)
	if state < 0 {
		t.Error("the dashboard has no state-timeline panel that maps a code to each state the service reports, from one query that sums each state's code")
	}
	absence := slices.IndexFunc(panels, showsAbsence)
	if absence < 0 {
		t.Errorf("the dashboard has no state-timeline panel whose one query is %s, that maps 0 to reporting and 1 to not reporting", absenceQuery)
	}
	if state < 0 || absence < 0 {
		return
	}
	if got, want := panels[state].GridPos.W, panels[absence].GridPos.W; got != want {
		t.Errorf("the State panel is %d wide and the Reporting panel %d, want them as wide as each other", got, want)
	}
}

// showsEachState reports whether p is a state-timeline panel whose one value
// mapping maps a code to the name of each state the service reports, and
// whose one query is a term for each state,
// code * max(last_over_time(ingest_state{...}[$__rate_interval])), joined by
// " + ": each term but the current state's is 0, so the sum is the current
// state's code, where joined by or the query would give the first term alone.
// last_over_time keeps each export's state until the next however long the
// export interval, since $__rate_interval follows it, through the query's
// minimum step, where a plain selector finds nothing once the interval
// outlasts Prometheus's 5-minute lookback. Its window is the Reporting
// panel's, so the last state shows until that panel shows the service as not
// reporting, and no longer.
func showsEachState(p opsPanel) bool {
	if p.Type != "state-timeline" || len(p.Targets) != 1 || len(p.FieldConfig.Defaults.Mappings) != 1 {
		return false
	}
	codes := p.FieldConfig.Defaults.Mappings[0].Options
	terms := strings.Split(p.Targets[0].Expr, " + ")
	if len(terms) != len(codes) {
		return false
	}
	names := make([]string, 0, len(codes))
	for code, mapped := range codes {
		if !slices.Contains(terms, code+` * max(last_over_time(ingest_state{job="$job", state="`+mapped.Text+`"}[$__rate_interval]))`) {
			return false
		}
		names = append(names, mapped.Text)
	}
	slices.Sort(names)
	return slices.Equal(names, stateNames())
}

// absenceQuery is the Reporting panel's query: 1 once the job's ingest_state
// has been absent for $__rate_interval, else 0.
const absenceQuery = `max(absent_over_time(ingest_state{job="$job"}[$__rate_interval])) or vector(0)`

// showsAbsence reports whether p is a state-timeline panel whose one value
// mapping maps 0 to reporting and 1 to not reporting, and whose one query is
// absenceQuery, exactly. $__rate_interval is at least four times the query's
// minimum step, the export interval, so the panel shows not reporting only
// once that many exports are missing, where a fixed range can be shorter than
// the export interval and show it between two exports. While the series is
// there, absent_over_time gives no series at all, so without the fallback, or
// vector(0), the panel would show nothing rather than reporting. The max()
// strips the job label absent_over_time keeps from the selector's equality
// matcher: without it, its series wouldn't match vector(0)'s, which has no
// labels, so or would return both, and the panel would show a reporting row
// throughout an outage.
func showsAbsence(p opsPanel) bool {
	if p.Type != "state-timeline" || len(p.Targets) != 1 || len(p.FieldConfig.Defaults.Mappings) != 1 {
		return false
	}
	texts := make(map[string]string)
	for value, mapped := range p.FieldConfig.Defaults.Mappings[0].Options {
		texts[value] = mapped.Text
	}
	return maps.Equal(texts, map[string]string{"0": "reporting", "1": "not reporting"}) && p.Targets[0].Expr == absenceQuery
}

// reportingPanel returns a state-timeline panel that maps 0 to reporting and
// 1 to not reporting, as the Reporting panel does, with the one query expr.
func reportingPanel(t *testing.T, expr string) opsPanel {
	t.Helper()
	const mapped = `{"type": "state-timeline", "fieldConfig": {"defaults": {"mappings": [{"type": "value", "options": {"0": {"text": "reporting"}, "1": {"text": "not reporting"}}}]}}}`
	var p opsPanel
	if err := json.Unmarshal([]byte(mapped), &p); err != nil {
		t.Fatalf("read the test's panel: %v", err)
	}
	p.Targets = []opsTarget{{Expr: expr}}
	return p
}

// showsAbsence takes the Reporting panel's query, and refuses one without the
// max(), which would show a reporting row throughout an outage, and one that
// multiplies the absence by 0, which would show reporting whatever happens.
func TestShowsAbsenceTakesOnlyTheReportingQuery(t *testing.T) {
	const absent = `absent_over_time(ingest_state{job="$job"}[$__rate_interval])`
	if !showsAbsence(reportingPanel(t, absenceQuery)) {
		t.Errorf("showsAbsence(a panel on %s) = false, want true", absenceQuery)
	}
	for _, expr := range []string{
		absent + ` or vector(0)`,
		absent + ` * 0 or vector(0)`,
	} {
		if showsAbsence(reportingPanel(t, expr)) {
			t.Errorf("showsAbsence(a panel on %s) = true, want false", expr)
		}
	}
}

// runningCountQuery is the query of the panel of requests by status since the
// service started: each status's latest count within $__rate_interval, the
// native histogram's, or, for explicit buckets, its _count series', so, as
// the State panel does, it shows the last export's counts between exports
// however long the export interval.
const runningCountQuery = `sum by (http_response_status_code) (histogram_count(last_over_time(http_server_request_duration_seconds{job="$job"}[$__rate_interval]))) or ` +
	`sum by (http_response_status_code) (last_over_time(http_server_request_duration_seconds_count{job="$job"}[$__rate_interval]))`

// The ops dashboard shows the running count of requests by status, between
// exports too, in a stat panel whose one query is runningCountQuery, exactly.
func TestTheOpsDashboardShowsTheRunningCountsBetweenExports(t *testing.T) {
	showsRunningCounts := func(p opsPanel) bool {
		return p.Type == "stat" && len(p.Targets) == 1 && p.Targets[0].Expr == runningCountQuery
	}
	if !slices.ContainsFunc(readOpsPanels(t), showsRunningCounts) {
		t.Errorf("the dashboard has no stat panel whose one query is %s", runningCountQuery)
	}
}

// shutdownErrorsQuery is the query of the panel of the errors the service's
// runs ended with: each kind summed over every export in the dashboard's time
// range, so a shutdown's errors show though the State panel says aborted.
// Only a run's last values carry its counts, and every export before them
// reports 0, so the sum adds each run's counts once, a run that ends before
// its first periodic export included.
const shutdownErrorsQuery = `sum by (kind) (sum_over_time(ingest_shutdown_errors_total{job="$job"}[$__range]))`

// The ops dashboard shows the errors the service's runs ended with, by kind,
// over the time range, in a stat panel whose one query is
// shutdownErrorsQuery, exactly.
func TestTheOpsDashboardShowsTheShutdownErrorsOverTheRange(t *testing.T) {
	showsShutdownErrors := func(p opsPanel) bool {
		return p.Type == "stat" && len(p.Targets) == 1 && p.Targets[0].Expr == shutdownErrorsQuery
	}
	if !slices.ContainsFunc(readOpsPanels(t), showsShutdownErrors) {
		t.Errorf("the dashboard has no stat panel whose one query is %s", shutdownErrorsQuery)
	}
}

// memoryQuery is the Memory panel's query: the process's resident memory,
// each export's value kept until the next, as the State panel keeps its
// state.
const memoryQuery = `sum(last_over_time(process_memory_usage_bytes{job="$job"}[$__rate_interval]))`

// cpuQuery is the CPU panel's query: the CPU seconds the process uses a
// second, user and system together, which is its share of one core, never
// divided by the machine's cores.
const cpuQuery = `sum(rate(process_cpu_time_seconds_total{job="$job"}[$__rate_interval]))`

// exportIntervalVariable is the ops dashboard's hidden variable for the seconds
// between the service's exports, and exportIntervalStep is a query's minimum
// step that takes it.
const (
	exportIntervalVariable = "export_interval"
	exportIntervalStep     = "${" + exportIntervalVariable + "}s"
)

// exportIntervalExpr is the PromQL that variable asks: the interval the service
// last reported in the time range, or the default when it reported none, since
// Grafana refuses a query whose minimum step is empty.
var exportIntervalExpr = `max(last_over_time(ingest_export_interval_seconds{job="$job"}[$__range])) or vector(` +
	inSeconds(defaultExportInterval) + `)`

// exportIntervalQuery is that variable's query.
var exportIntervalQuery = "query_result(" + exportIntervalExpr + ")"

// exportIntervalPattern is that variable's regex, which takes the value from a
// series as Grafana lists it, as seriesText writes it.
const exportIntervalPattern = `/ ([\d.]+) /`

// inSeconds returns d's number of seconds, fractions included, as PromQL and
// the dashboard's variables write a number.
func inSeconds(d time.Duration) string {
	return strconv.FormatFloat(d.Seconds(), 'f', -1, 64)
}

// The ops dashboard's hidden variable asks for the service's export interval,
// again on each refresh, and opens on the default. The page's address can't set
// it: the queries would send the store whatever text it held.
func TestTheOpsDashboardTakesTheExportIntervalFromTheService(t *testing.T) {
	vars := readOpsVariables(t)
	i := slices.IndexFunc(vars, func(v templateVariable) bool { return v.Name == exportIntervalVariable })
	if i < 0 {
		t.Fatalf("the dashboard has no variable called %s", exportIntervalVariable)
	}
	v := vars[i]
	if v.Type != "query" || v.Query != exportIntervalQuery || v.Definition != exportIntervalQuery || v.Regex != exportIntervalPattern {
		t.Errorf("variable %s is a %s variable of %q, shown as %q, with the regex %q; want a query variable of %q with %q",
			v.Name, v.Type, v.Query, v.Definition, v.Regex, exportIntervalQuery, exportIntervalPattern)
	}
	if want := inSeconds(defaultExportInterval); v.Current.Text != want || v.Current.Value != want {
		t.Errorf("variable %s opens on %q, %q, want the default, %s", v.Name, v.Current.Text, v.Current.Value, want)
	}
	if v.Refresh != 2 || v.Hide != 2 || !v.SkipURLSync {
		t.Errorf("variable %s has refresh %d, hide %d and skipUrlSync %t, want 2, 2 and true", v.Name, v.Refresh, v.Hide, v.SkipURLSync)
	}
	if v.Multi || v.IncludeAll {
		t.Errorf("variable %s allows more than one value, want one number", v.Name)
	}
}

// Each of the ops dashboard's queries over $__rate_interval has the service's
// export interval as its minimum step, so the window is at least four exports,
// and no other query has one.
func TestTheOpsDashboardsRateWindowsFollowTheExportInterval(t *testing.T) {
	following := 0
	for _, p := range readOpsPanels(t) {
		for _, target := range p.Targets {
			want := ""
			if strings.Contains(target.Expr, "$__rate_interval") {
				want = exportIntervalStep
				following++
			}
			if target.Interval != want {
				t.Errorf("panel %d %q has the query %q with the minimum step %q, want %q", p.ID, p.Title, target.Expr, target.Interval, want)
			}
		}
	}
	if following == 0 {
		t.Error("no query of the dashboard looks back $__rate_interval")
	}
}

// No provisioned datasource sets timeInterval: one longer than the service's
// export interval would stretch $__rate_interval past four exports.
func TestNoDatasourceSetsTheExportInterval(t *testing.T) {
	files, err := filepath.Glob(filepath.Join(grafanaDir, "provisioning", "datasources", "*"))
	if err != nil || len(files) == 0 {
		t.Fatalf("list the datasources: %v, %d files, want some", err, len(files))
	}
	for _, file := range files {
		b, err := os.ReadFile(file) //nolint:gosec // G304: an entry of the datasources' folder.
		if err != nil {
			t.Fatalf("read the datasource: %v", err)
		}
		if values := keyValues(b, "timeInterval"); len(values) != 0 {
			t.Errorf("%s sets timeInterval to %q, want none: the ops dashboard takes the interval from the service", file, values)
		}
	}
}

// The ops dashboards refresh at the default export interval, and the ops
// dashboard opens on the last hour.
func TestTheOpsDashboardsRefreshWithEachExport(t *testing.T) {
	collector, err := os.ReadFile(collectorDashboard)
	if err != nil {
		t.Fatalf("read the Collector dashboard: %v", err)
	}
	for name, b := range map[string][]byte{"ops": readOpsDashboard(t), "Collector": collector} {
		var dashboard struct{ Refresh string }
		if err := json.Unmarshal(b, &dashboard); err != nil {
			t.Fatalf("decode the %s dashboard: %v", name, err)
		}
		if want := defaultExportInterval.String(); dashboard.Refresh != want {
			t.Errorf("the %s dashboard refreshes every %q, want %s", name, dashboard.Refresh, want)
		}
	}
	if span := grafanatest.OpeningSpan(t, readOpsDashboard(t)); span != time.Hour {
		t.Errorf("the ops dashboard opens on the last %v, want the last hour", span)
	}
}

// availabilityQuery is the Availability panel's query: the exports in the
// time range that reported ready, over the exports the range should hold at
// the service's export interval, so a missing export counts as down; at most
// 1, since a range can hold one export more than that; and 0 with no export in
// the range at all. Built from the service's own state name, so changing it
// without the panel fails the test.
var availabilityQuery = `clamp_max(max(sum_over_time(ingest_state{job="$job", state="` + stateReady.String() + `"}[$__range])) / ($__range_s / $` +
	exportIntervalVariable + `), 1) or vector(0)`

// restartsQuery is the Restarts panel's query: the runs that ended in the
// time range, each run's last values reporting aborted or failed, summed over
// every export in the range, as shutdownErrorsQuery sums a run's counts. The
// states are named as availabilityQuery's is.
var restartsQuery = `sum(sum_over_time(ingest_state{job="$job", state=~"` + stateAborted.String() + `|` + stateFailed.String() + `"}[$__range]))`

// writeLatencyTitle and failedWritesTitle are the titles of the write panels,
// which read the sink write histogram.
const (
	writeLatencyTitle = "Write latency"
	failedWritesTitle = "Failed writes since the service started"
)

// writeLatencyQuery returns the Write latency panel's query of the quantile
// q, as the request latency panel's are, of the sink write histogram.
func writeLatencyQuery(q string) string {
	return `histogram_quantile(` + q + `, sum(rate(` + writeHistogram + `{job="$job"}[$__rate_interval]))) or ` +
		`histogram_quantile(` + q + `, sum by (le) (rate(` + writeHistogram + `_bucket{job="$job"}[$__rate_interval])))`
}

// failedWritesQuery is the query of the panel of failed writes since the
// service started: the latest count of the writes with an error.type within
// $__rate_interval, as runningCountQuery reads requests, or 0 while there are
// writes and none failed, in each histogram format, so it reads nothing only
// while there are no writes. A count, not a rate: a failure's series first
// arrives already counting it, so a rate, which needs two samples, would read
// a run's first failures of each kind as 0.
const failedWritesQuery = `(sum(histogram_count(last_over_time(` + writeHistogram + `{job="$job", error_type!=""}[$__rate_interval]))) or ` +
	`0 * sum(histogram_count(last_over_time(` + writeHistogram + `{job="$job"}[$__rate_interval])))) or ` +
	`(sum(last_over_time(` + writeHistogram + `_count{job="$job", error_type!=""}[$__rate_interval])) or ` +
	`0 * sum(last_over_time(` + writeHistogram + `_count{job="$job"}[$__rate_interval])))`

// wantedPanel is a panel the ops dashboard must have: of type typ, in unit,
// with exactly the queries exprs, in order.
type wantedPanel struct {
	typ, unit string
	exprs     []string
}

// matches reports whether p is the panel w wants.
func (w wantedPanel) matches(p opsPanel) bool {
	exprs := make([]string, 0, len(p.Targets))
	for _, target := range p.Targets {
		exprs = append(exprs, target.Expr)
	}
	return p.Type == w.typ && p.FieldConfig.Defaults.Unit == w.unit && slices.Equal(exprs, w.exprs)
}

// The ops dashboard shows the process's memory, in bytes, and its CPU, as a
// share of one core, which Grafana's percentunit shows as 0.35 for 35%, over
// time; the service's availability, as a share, and its restarts, as a
// count, over the time range; and its sink's write latency, in seconds, and
// failed writes since it started, as a count, over time, each in a panel of
// its own whose queries are exactly these.
func TestTheOpsDashboardShowsTheProcessAvailabilityRestartsAndWrites(t *testing.T) {
	panels := readOpsPanels(t)
	for name, want := range map[string]wantedPanel{
		"Memory":          {"timeseries", "bytes", []string{memoryQuery}},
		"CPU":             {"timeseries", "percentunit", []string{cpuQuery}},
		"Availability":    {"stat", "percentunit", []string{availabilityQuery}},
		"Restarts":        {"stat", "short", []string{restartsQuery}},
		writeLatencyTitle: {"timeseries", "s", []string{writeLatencyQuery("0.5"), writeLatencyQuery("0.95"), writeLatencyQuery("0.99")}},
		failedWritesTitle: {"timeseries", "short", []string{failedWritesQuery}},
	} {
		if !slices.ContainsFunc(panels, want.matches) {
			t.Errorf("the dashboard has no %s panel: a %s panel in %s whose queries are %q", name, want.typ, want.unit, want.exprs)
		}
	}
}

// databaseWords are the words no panel's title, description or legend may
// hold, in any case, so none names the store the service's sink writes to:
// the two the sinks write to, Postgres and ClickHouse; Kafka, which a planned
// sink sends to; sql, in the name of every SQL database; the word database;
// and db.system.name, in its two spellings, the attribute and the label, so
// no legend shows its value. The metrics stores the dashboard reads, Grafana
// Cloud and the local Prometheus, aren't the sink's, and may be named.
var databaseWords = []string{"postgres", "clickhouse", "kafka", "sql", "database", "db.system", "db_system"}

// databaseWordIn returns the first of databaseWords text holds, in any case,
// or "".
func databaseWordIn(text string) string {
	lower := strings.ToLower(text)
	i := slices.IndexFunc(databaseWords, func(word string) bool { return strings.Contains(lower, word) })
	if i < 0 {
		return ""
	}
	return databaseWords[i]
}

// No panel of the ops dashboard names a database, in its title, its
// description or a query's legend, as databaseWordIn finds one, so the write
// panels stay the same whichever store a command's sink writes to.
func TestTheOpsDashboardNamesNoDatabase(t *testing.T) {
	for _, p := range readOpsPanels(t) {
		texts := []string{p.Title, p.Description}
		for _, target := range p.Targets {
			texts = append(texts, target.LegendFormat)
		}
		for _, text := range texts {
			if word := databaseWordIn(text); word != "" {
				t.Errorf("panel %d %q holds %q in %q, want no panel naming a database", p.ID, p.Title, word, text)
			}
		}
	}
}

// databaseWordIn finds each of databaseWords in any case, inside a longer
// word too, and finds none in the write panels' own words.
func TestDatabaseWordInFindsEachWord(t *testing.T) {
	for text, want := range map[string]string{
		"Latency of PostgreSQL writes":            "postgres",
		"ClickHouse inserts":                      "clickhouse",
		"Kafka produce latency":                   "kafka",
		"{{db_system_name}}":                      "db_system",
		"by db.system.name":                       "db.system",
		"MySQL":                                   "sql",
		"the Database":                            "database",
		"Write latency of the service's sink":     "",
		"failed writes, from db.client.operation": "",
	} {
		if got := databaseWordIn(text); got != want {
			t.Errorf("databaseWordIn(%q) = %q, want %q", text, got, want)
		}
	}
}

// styleVariable is the name of the ops dashboard's Style dropdown's variable,
// which redraws its time-series panels as lines, bars or points.
const styleVariable = "style"

// grafanaVariable matches a variable in a query as Grafana's frontend finds
// one, with the pattern it fills variables in by: $name, [[name]] or
// [[name:format]], or ${name}, with an optional field path and format. It
// holds the name in the group of the form it matched: the first for $name,
// the second for [[name]] and the third for ${name}. It copies the pattern in
// the postgres and clickhouse packages' tests, which a test here can't
// import, with a group for each form's name, where theirs holds only $name's.
var grafanaVariable = regexp.MustCompile(`\$(\w+)|\[\[(\w+?)(?::\w+)?\]\]|\$\{(\w+)(?:\.[^:^}]+)?(?::[^}]+)?\}`)

// variablesNamed returns each variable in expr, as grafanaVariable finds one,
// that is called name, as written: one whose name only starts with name, such
// as $styles for style, is another variable.
func variablesNamed(expr, name string) []string {
	var refs []string
	for _, m := range grafanaVariable.FindAllStringSubmatch(expr, -1) {
		if slices.Contains(m[1:], name) {
			refs = append(refs, m[0])
		}
	}
	return refs
}

// No query of the ops dashboard holds its style variable, in any form Grafana
// fills one in, as variablesNamed finds it: the style only redraws a panel's
// series in the browser, through the rules the prototypes package's style
// test checks, and an address can set the variable to any text, which a
// query holding it would send to the store as written.
func TestTheOpsDashboardsQueriesHoldNoStyle(t *testing.T) {
	for _, p := range readOpsPanels(t) {
		for _, target := range p.Targets {
			if refs := variablesNamed(target.Expr, styleVariable); len(refs) > 0 {
				t.Errorf("panel %d %q has the query %q, which holds %q, want no %s variable in a query: the style only redraws the panel in the browser", p.ID, p.Title, target.Expr, refs, styleVariable)
			}
		}
	}
}

// variablesNamed finds the style variable in each form Grafana fills one in,
// and passes the dashboard's job variable, Grafana's own variables and one
// whose name only starts with style.
func TestVariablesNamedFindsEachFormOfTheStyle(t *testing.T) {
	const count = "http_server_request_duration_seconds_count"
	for _, r := range []struct {
		expr string
		want []string
	}{
		{count + `{job="$job", a="$style"}`, []string{"$style"}},
		{count + `{job="$job", a="${style}"}`, []string{"${style}"}},
		{count + `{job="$job", a="${style:percentencode}"}`, []string{"${style:percentencode}"}},
		{count + `{job="$job", a="${style.text}"}`, []string{"${style.text}"}},
		{count + `{job="$job"} / [[style]]`, []string{"[[style]]"}},
		{count + `{job="$job"} / [[style:raw]]`, []string{"[[style:raw]]"}},
		{runningCountQuery, nil},
		{shutdownErrorsQuery, nil},
		{count + `{job="$job", a="$styles"}`, nil},
	} {
		if got := variablesNamed(r.expr, styleVariable); !slices.Equal(got, r.want) {
			t.Errorf("variablesNamed(%q, %q) = %q, want %q", r.expr, styleVariable, got, r.want)
		}
	}
}

// stateNames returns the names of the states the service reports, sorted.
func stateNames() []string {
	return slices.Sorted(slices.Values(statesInOrder()))
}

// statesInOrder returns the names of the states the service reports, in the
// order of their codes.
func statesInOrder() []string {
	names := make([]string, 0, stateCount)
	for s := range stateCount {
		names = append(names, s.String())
	}
	return names
}

// opsDatasources returns the stores opsStores finds in the local Grafana's
// datasource provisioning folder, by file, failing the test on its error.
func opsDatasources(t *testing.T) map[string]opsStore {
	t.Helper()
	stores, err := opsStores(filepath.Join(grafanaDir, "provisioning", "datasources"))
	if err != nil {
		t.Fatal(err)
	}
	return stores
}

// opsStores returns the one datasource each of opsDatasourceFiles, in dir,
// defines, by the file's name, or an error unless each defines one, of type
// prometheus, the type the dashboard's datasource variable lists, and they
// are the only files in dir that define a datasource of that type, as
// prometheusDatasourceFiles finds them: the variable lists every Prometheus
// datasource Grafana holds, so another would be offered as a store. It reads
// each file's name, uid and type lines, as keyValues finds them, rather than
// parsing the YAML: the module has no YAML parser, and this check isn't worth
// one. keyValues finds every such line of plain block YAML, a sequence item's
// first key and one with a comment after its value included, but not a flow
// mapping, a quoted key or a space before the colon: this check rests on
// plainBlockProblems, in the prototypes package's provisioning_test.go, which
// refuses every line of those forms in the files Grafana's provisioning reads.
// It sees the files alone, not a datasource Grafana's database keeps after its
// file is gone.
func opsStores(dir string) (map[string]opsStore, error) {
	stores := make(map[string]opsStore, len(opsDatasourceFiles))
	for _, file := range opsDatasourceFiles {
		b, err := os.ReadFile(filepath.Join(dir, file)) //nolint:gosec // G304: file is one of opsDatasourceFiles, in the folder the test names.
		if err != nil {
			return nil, fmt.Errorf("read the datasource: %w", err)
		}
		if types := keyValues(b, "type"); !slices.Equal(types, []string{"prometheus"}) {
			return nil, fmt.Errorf("%s's datasources are of types %q, want one, of type prometheus, which the dashboard's datasource variable lists", file, types)
		}
		names, uids := keyValues(b, "name"), keyValues(b, "uid")
		if len(names) != 1 || len(uids) != 1 {
			return nil, fmt.Errorf("%s has %d name lines and %d uid lines, want 1 of each", file, len(names), len(uids))
		}
		stores[file] = opsStore{name: names[0], uid: uids[0]}
	}
	files, err := prometheusDatasourceFiles(dir)
	if err != nil {
		return nil, fmt.Errorf("find the Prometheus datasources: %w", err)
	}
	if !slices.Equal(files, opsDatasourceFiles) {
		return nil, fmt.Errorf("the files in %s defining a datasource of type prometheus are %q, want exactly %q, the ops stores': the dashboard's datasource variable offers every datasource of that type", dir, files, opsDatasourceFiles)
	}
	return stores, nil
}

// datasourceExtensions are the extensions, lower-cased, of the files Grafana's
// datasource provisioning reads. They mirror provisioningExtensions in the
// prototypes package's provisioning_test.go, which a test here can't import,
// but for .json, which only alerting's provisioning reads; like that list's
// rules, prometheusDatasourceFiles reads a file of any case rather than miss
// one.
var datasourceExtensions = []string{".yaml", ".yml"}

// prometheusDatasourceFiles returns the name of each file in dir, a
// datasource provisioning folder, whose extension, lower-cased, is one of
// datasourceExtensions, that defines a datasource of type prometheus, as
// isPrometheusType reads keyValues' type values, in the order of their names.
func prometheusDatasourceFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var files []string
	for _, e := range entries {
		if e.IsDir() || !slices.Contains(datasourceExtensions, strings.ToLower(filepath.Ext(e.Name()))) {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, e.Name())) //nolint:gosec // G304: an entry of the folder the test names.
		if err != nil {
			return nil, err
		}
		if slices.ContainsFunc(keyValues(b, "type"), isPrometheusType) {
			files = append(files, e.Name())
		}
	}
	return files, nil
}

// isPrometheusType reports whether value, a type key's value as keyValues
// reads it, quotes and all, is prometheus, quoted or not, as YAML reads it.
func isPrometheusType(value string) bool {
	return strings.Trim(value, `"'`) == "prometheus"
}

// datasourceFile is a datasource provisioning file defining one datasource,
// given its name, type and uid, for opsStores' tests.
const datasourceFile = "datasources:\n  - name: %s\n    type: %s\n    uid: %s\n"

// writeDatasources writes, in a folder of its own, ops.yaml and
// prometheus.yaml, each defining one Prometheus datasource, of uid cloud and
// local; clickhouse.yaml, defining a datasource of another type; and
// notes.txt, which Grafana doesn't read, naming type prometheus; then each of
// files, by name, over them; and returns the folder.
func writeDatasources(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	all := map[string]string{
		"ops.yaml":        fmt.Sprintf(datasourceFile, "Cloud", "prometheus", "cloud"),
		"prometheus.yaml": fmt.Sprintf(datasourceFile, "Local", "prometheus", "local"),
		"clickhouse.yaml": fmt.Sprintf(datasourceFile, "ClickHouse", "grafana-clickhouse-datasource", "clickhouse"),
		"notes.txt":       "type: prometheus\n",
	}
	maps.Copy(all, files)
	for name, content := range all {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	return dir
}

// opsStores takes a folder whose Prometheus datasources are the two stores',
// beside a datasource of another type and a file Grafana doesn't read, and
// refuses one with a third Prometheus datasource, its type quoted or not,
// which the dashboard's datasource variable would offer beside them, and one
// whose prometheus.yaml is of another type.
func TestOpsStoresRefusesAnotherPrometheusDatasource(t *testing.T) {
	both := map[string]opsStore{"ops.yaml": {name: "Cloud", uid: "cloud"}, localStoreFile: {name: "Local", uid: "local"}}
	const third = `defining a datasource of type prometheus are ["ops.yaml" "prometheus.yaml" "third.yml"]`
	for _, r := range []struct {
		desc  string
		files map[string]string
		want  string
	}{
		{"the two stores", nil, ""},
		{"a third", map[string]string{"third.yml": fmt.Sprintf(datasourceFile, "Third", "prometheus", "third")}, third},
		{"a third, its type quoted", map[string]string{"third.yml": fmt.Sprintf(datasourceFile, "Third", `"prometheus"`, "third")}, third},
		{"prometheus.yaml of another type", map[string]string{"prometheus.yaml": fmt.Sprintf(datasourceFile, "Local", "grafana-postgresql-datasource", "local")},
			`prometheus.yaml's datasources are of types ["grafana-postgresql-datasource"]`},
	} {
		stores, err := opsStores(writeDatasources(t, r.files))
		if r.want == "" {
			if err != nil || !maps.Equal(stores, both) {
				t.Errorf("opsStores(%s) = %v, %v, want %v and no error", r.desc, stores, err, both)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), r.want) {
			t.Errorf("opsStores(%s) = %v, want an error holding %q", r.desc, err, r.want)
		}
	}
}

// keyValues returns the value of each line of b, a YAML file, that sets key,
// at any indent, written as a sequence item's first key, after "- ", or not:
// the value as written, quotes and all, with any comment after it, from a #
// after a space, dropped, or "" if it has none, so every line that sets the
// key counts, whatever its value.
func keyValues(b []byte, key string) []string {
	var values []string
	line := regexp.MustCompile(`(?m)^ *(?:- )?` + regexp.QuoteMeta(key) + `:(?:[ \t]+([^\s#].*?))?(?:[ \t]+#.*)?[ \t\r]*$`)
	for _, m := range line.FindAllSubmatch(b, -1) {
		values = append(values, string(m[1]))
	}
	return values
}

// keyValues reads a key at any indent, as a sequence item's first key or not,
// and a value with a comment after it, so opsStores counts every datasource's
// line; a # with no space before it is part of the value, and a commented-out
// key and one whose name only ends in the key's are none.
func TestKeyValuesReadsEveryLineSettingTheKey(t *testing.T) {
	const datasources = `datasources:
  - type: prometheus
    uid: a
  - name: b
    type: prometheus # A comment.
    datatype: x
    # type: commented
  - name: c
    type: a#b
`
	if got, want := keyValues([]byte(datasources), "type"), []string{"prometheus", "prometheus", "a#b"}; !slices.Equal(got, want) {
		t.Errorf("keyValues found %q, want %q", got, want)
	}
}

// dashboardRefs is what a dashboard refers to: every query's expr, and the
// uid of every datasource it names, as datasourceUID reads it.
type dashboardRefs struct {
	exprs, datasourceUIDs []string
	// targetsWithoutExpr counts the panel targets with no expr, or an empty
	// one.
	targetsWithoutExpr int
	// panelsWithoutDatasourceObject counts the panels, the objects with a
	// targets list, whose datasource isn't an object: one with none, or one
	// in the legacy string form. A target may leave its own out, and then
	// reads its panel's.
	panelsWithoutDatasourceObject int
}

// walk gathers the references in v, a decoded JSON value, and everything in
// it.
func (d *dashboardRefs) walk(v any) {
	switch v := v.(type) {
	case map[string]any:
		d.walkObject(v)
	case []any:
		for _, e := range v {
			d.walk(e)
		}
	}
}

// walkObject gathers the references in obj, a decoded JSON object, and
// everything in it.
func (d *dashboardRefs) walkObject(obj map[string]any) {
	if expr, ok := obj["expr"].(string); ok {
		d.exprs = append(d.exprs, expr)
	}
	ds, named := obj["datasource"]
	if named {
		d.datasourceUIDs = append(d.datasourceUIDs, datasourceUID(ds))
	}
	if targets, ok := obj["targets"].([]any); ok {
		d.countTargetsWithoutExpr(targets)
		if _, isObject := ds.(map[string]any); !isObject {
			d.panelsWithoutDatasourceObject++
		}
	}
	for _, v := range obj {
		d.walk(v)
	}
}

// datasourceUID returns the uid that ds, a datasource as a dashboard names
// it, names: an object's uid, the legacy string form's own value, which
// Grafana reads as a datasource's name or uid, or "" for anything else, such
// as null, which names no datasource the uid check accepts.
func datasourceUID(ds any) string {
	switch ds := ds.(type) {
	case map[string]any:
		uid, _ := ds["uid"].(string)
		return uid
	case string:
		return ds
	}
	return ""
}

// countTargetsWithoutExpr counts those of targets, a panel's, that have no
// expr, or an empty one.
func (d *dashboardRefs) countTargetsWithoutExpr(targets []any) {
	for _, target := range targets {
		obj, _ := target.(map[string]any)
		if expr, _ := obj["expr"].(string); expr == "" {
			d.targetsWithoutExpr++
		}
	}
}

// walk counts each panel, an object with a targets list, whose datasource
// isn't an object, and gathers the uid each datasource names: a panel with no
// datasource, one in the legacy string form and one that's null are counted,
// and the string's value and "" gathered as uids, while a panel naming its
// datasource as an object, and a target leaving its own out, pass.
func TestWalkFindsPanelsWithoutADatasourceObject(t *testing.T) {
	const dashboard = `{"panels": [
	{"datasource": {"type": "prometheus", "uid": "${datasource}"}, "targets": [{"expr": "a"}]},
	{"targets": [{"datasource": {"type": "prometheus", "uid": "${datasource}"}, "expr": "b"}]},
	{"datasource": "grafana-cloud-prometheus", "targets": [{"expr": "c"}]},
	{"datasource": null, "targets": [{"expr": "d"}]}]}`
	var v any
	if err := json.Unmarshal([]byte(dashboard), &v); err != nil {
		t.Fatalf("decode the dashboard: %v", err)
	}
	var refs dashboardRefs
	refs.walk(v)
	if refs.panelsWithoutDatasourceObject != 3 {
		t.Errorf("walk counted %d panels whose datasource isn't an object, want 3: the one with none, the string and the null", refs.panelsWithoutDatasourceObject)
	}
	slices.Sort(refs.datasourceUIDs)
	if want := []string{"", "${datasource}", "${datasource}", "grafana-cloud-prometheus"}; !slices.Equal(refs.datasourceUIDs, want) {
		t.Errorf("walk gathered datasource uids %q, want %q", refs.datasourceUIDs, want)
	}
}
