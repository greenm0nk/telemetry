package ingest

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// This file holds the decisions the ops metrics' stack tests, in
// opsmetrics_stack_test.go, behind the opsstack tag, make of the local
// Prometheus's answers and of the ops dashboard, with no tag, so plain go
// test checks them on fixtures.

// promResult is one series of an instant query's answer: its labels, and its
// sample, as [time, "value"].
type promResult struct {
	Metric map[string]string `json:"metric"`
	Value  [2]any            `json:"value"`
}

// number returns r's value, which Prometheus sends as a string.
func (r promResult) number() (float64, error) {
	text, ok := r.Value[1].(string)
	if !ok {
		return 0, fmt.Errorf("the value %v isn't a string", r.Value[1])
	}
	return strconv.ParseFloat(text, 64)
}

// sampleTime returns r's value as a time, r an answer to timestamp(...),
// whose value is a sample's time in seconds.
func (r promResult) sampleTime() (time.Time, error) {
	seconds, err := r.number()
	if err != nil {
		return time.Time{}, err
	}
	// Rounded, since seconds to the millisecond aren't exact in a float.
	return time.UnixMilli(int64(math.Round(seconds * 1000))), nil
}

// labelValuesSince returns the value of label on each of results, an answer
// to timestamp(...), whose sample was taken at or after since, so a series
// whose latest sample came from an earlier run counts for nothing; or an
// error if a sample's time can't be read.
func labelValuesSince(results []promResult, label string, since time.Time) ([]string, error) {
	var values []string
	for _, r := range results {
		taken, err := r.sampleTime()
		if err != nil {
			return nil, err
		}
		if !taken.Before(since) {
			values = append(values, r.Metric[label])
		}
	}
	return values, nil
}

// checkBucketLabels returns an error unless les, the le values of a
// histogram's buckets, are more than one, +Inf among them, as the ops
// dashboard's latency panels need.
func checkBucketLabels(les []string) error {
	if len(les) < 2 || !slices.Contains(les, "+Inf") {
		return fmt.Errorf("the buckets are under le %q, want more than one, +Inf among them, as the dashboard's latency panels read", les)
	}
	return nil
}

// jobVariableMetric returns the metric that the job variable among vars, a
// dashboard's variables, lists the jobs of, as its label_values query, which
// labelValuesQuery reads, names it; or an error if vars holds no such
// variable, or its query isn't label_values(metric, label).
func jobVariableMetric(vars []templateVariable) (string, error) {
	i := slices.IndexFunc(vars, func(v templateVariable) bool { return v.Name == "job" })
	if i < 0 {
		return "", errors.New(`the ops dashboard has no variable called job, want the one its queries read through job="$job"`)
	}
	m := labelValuesQuery.FindStringSubmatch(vars[i].Query)
	if m == nil {
		return "", fmt.Errorf("the ops dashboard's job variable's query %q isn't label_values(metric, label)", vars[i].Query)
	}
	return m[1], nil
}

// checkJobListed returns an error unless jobs, the values of the job label on
// the local Prometheus's series with a sample from this run, as
// labelValuesSince keeps them, hold job.
func checkJobListed(jobs []string, job string) error {
	if !slices.Contains(jobs, job) {
		return fmt.Errorf("lists jobs %q, want %s among them", jobs, job)
	}
	return nil
}

// checkLabelValues returns an error unless found, the values of a label on
// the local Prometheus's series with a sample from this run, as
// labelValuesSince keeps them, are the values of want, each at least once and
// no others, naming those missing and those extra. They're compared as sorted
// sets, since a value comes once for each series that has it, and each
// instance of the service sends its own.
func checkLabelValues(found, want []string) error {
	got, wanted := sortedSet(found), sortedSet(want)
	missing, extra := notIn(wanted, got), notIn(got, wanted)
	if len(missing) == 0 && len(extra) == 0 {
		return nil
	}
	return fmt.Errorf("lists %q, want %q: missing %q, extra %q", got, wanted, missing, extra)
}

// dashboardView is what the ops dashboard's queries are filled in with: its
// Service variable's job, that service's export interval, and the time range,
// window.
type dashboardView struct {
	job              string
	interval, window time.Duration
}

// dashboardQuery returns expr, one of the ops dashboard's queries, as Grafana
// would send it for view: $job as its job, $export_interval as its interval's
// number of seconds, each of Grafana's interval variables, $__rate_interval,
// $__interval and $__range, as its window, in milliseconds, and $__range_s as
// its window's number of seconds; or an error if a variable is left that it
// doesn't fill in.
func dashboardQuery(expr string, view dashboardView) (string, error) {
	w := strconv.FormatInt(view.window.Milliseconds(), 10) + "ms"
	// $__range_s before $__range, which would otherwise take its start.
	query := strings.NewReplacer("$job", view.job, "$"+exportIntervalVariable, inSeconds(view.interval),
		"$__rate_interval", w, "$__interval", w, "$__range_s", inSeconds(view.window), "$__range", w).Replace(expr)
	if strings.Contains(query, "$") {
		return "", fmt.Errorf("query %q holds a variable the test doesn't fill in", expr)
	}
	return query, nil
}

// exportIntervalIn returns the interval the ops dashboard's variable takes from
// results, the local Prometheus's answer to exportIntervalExpr, as
// exportIntervalPattern finds it.
func exportIntervalIn(results []promResult) (time.Duration, error) {
	if len(results) != 1 {
		return 0, fmt.Errorf("returns %d series, want 1", len(results))
	}
	text, err := seriesText(results[0])
	if err != nil {
		return 0, err
	}
	m := regexp.MustCompile(strings.Trim(exportIntervalPattern, "/")).FindStringSubmatch(text)
	if m == nil {
		return 0, fmt.Errorf("%q holds nothing %s matches", text, exportIntervalPattern)
	}
	return time.ParseDuration(m[1] + "s")
}

// seriesText returns r as Grafana lists a series for a query_result variable,
// such as {} 10 1797336820573: its labels, value and time in milliseconds. It
// returns an error if r has labels, since exportIntervalExpr leaves none.
func seriesText(r promResult) (string, error) {
	if len(r.Metric) != 0 {
		return "", fmt.Errorf("has the labels %v, want none", r.Metric)
	}
	seconds, ok := r.Value[0].(float64)
	if !ok {
		return "", fmt.Errorf("the time %v isn't a number", r.Value[0])
	}
	return fmt.Sprintf("{} %v %s", r.Value[1], strconv.FormatFloat(seconds*1000, 'f', -1, 64)), nil
}

// exportIntervalIn reads the value, fractions included, and not the time after
// it, and refuses a value that isn't a number, no series, two, and a label.
func TestExportIntervalInReadsTheValueAlone(t *testing.T) {
	const at = 1797336820.573
	answer := func(value any) promResult { return promResult{Value: [2]any{at, value}} }
	if text, err := seriesText(answer("10")); err != nil || text != "{} 10 1797336820573" {
		t.Errorf("seriesText = %q, %v, want {} 10 1797336820573", text, err)
	}
	for _, r := range []struct {
		desc    string
		results []promResult
		want    time.Duration
	}{
		{"whole seconds", []promResult{answer("10")}, 10 * time.Second},
		{"a fraction", []promResult{answer("0.25")}, 250 * time.Millisecond},
		{"a time with a fraction of a millisecond", []promResult{{Value: [2]any{at + 0.0001, "60"}}}, time.Minute},
		{"not a number", []promResult{answer("NaN")}, 0},
		{"no series", nil, 0},
		{"two series", []promResult{answer("10"), answer("60")}, 0},
		{"a label", []promResult{{Metric: map[string]string{"job": "x"}, Value: [2]any{at, "10"}}}, 0},
	} {
		if got, err := exportIntervalIn(r.results); got != r.want || (err == nil) != (r.want > 0) {
			t.Errorf("exportIntervalIn(%s) = %v, %v; want %v, and an error only for 0", r.desc, got, err, r.want)
		}
	}
}

// commandQueries returns those of exprs, the ops dashboard's queries, that the
// ingest command the stack test runs can answer: all but the write panels',
// which read the sink write histogram, since the command's sink, in memory,
// isn't a database sink, whose writes alone are recorded.
func commandQueries(exprs []string) []string {
	return slices.DeleteFunc(slices.Clone(exprs), func(expr string) bool { return strings.Contains(expr, writeHistogram) })
}

// commandQueries leaves out exactly the queries of the write panels, as their
// titles name them, and keeps every other panel's.
func TestCommandQueriesLeaveOutOnlyTheWritePanels(t *testing.T) {
	var all, others []string
	for _, p := range readOpsPanels(t) {
		for _, target := range p.Targets {
			all = append(all, target.Expr)
			if p.Title != writeLatencyTitle && p.Title != failedWritesTitle {
				others = append(others, target.Expr)
			}
		}
	}
	if got := commandQueries(all); !slices.Equal(got, others) || len(others) == len(all) {
		t.Errorf("commandQueries kept %q of the dashboard's queries, want every one but the write panels' %d, %q", got, len(all)-len(others), others)
	}
}

// panelWindow returns the window, for dashboardQuery, that a query evaluated
// at at reads to take every sample taken since since, to the millisecond, and
// none before. Prometheus's range selector [w] takes the samples in
// (at-w, at], leaving out one taken at its start, and keeps times to the
// millisecond, so the window starts one millisecond before since: a window of
// exactly at-since leaves out a sample in since's own millisecond, as a
// provider made and flushed at once sends.
func panelWindow(since, at time.Time) time.Duration {
	return at.Sub(since.Truncate(time.Millisecond)) + time.Millisecond
}

// checkPanelResults returns an error unless results, the local Prometheus's
// answer to one of the ops dashboard's queries, holds a series, and every
// value in it is a number, not the NaN of a quantile or a share of no
// requests.
func checkPanelResults(results []promResult) error {
	if len(results) == 0 {
		return errors.New("returns no series")
	}
	for _, r := range results {
		v, err := r.number()
		if err != nil {
			return err
		}
		if math.IsNaN(v) {
			return fmt.Errorf("returns NaN for %v", r.Metric)
		}
	}
	return nil
}

// explicitTopBound is the top bound, in seconds, of the semantic conventions'
// explicit buckets for http.server.request.duration: an explicit histogram's
// quantile above it reads it.
const explicitTopBound = 10

// checkAboveExplicitTopBound returns an error unless results, the local
// Prometheus's answer to the ops dashboard's p99 query, is one series whose
// value is above explicitTopBound, where an explicit histogram's p99 stops.
func checkAboveExplicitTopBound(results []promResult) error {
	v, err := oneSeriesValue(results)
	if err != nil {
		return err
	}
	if math.IsNaN(v) || v <= explicitTopBound {
		return fmt.Errorf("reads %v s, want above %v s", v, explicitTopBound)
	}
	return nil
}

// checkSomeShare returns an error unless results, the local Prometheus's
// answer to one of the ops dashboard's Error rate queries, is one series
// whose value is a share above 0 and below 1: some of the requests, not all.
func checkSomeShare(results []promResult) error {
	v, err := oneSeriesValue(results)
	if err != nil {
		return err
	}
	if math.IsNaN(v) || v <= 0 || v >= 1 {
		return fmt.Errorf("reads a share of %v, want above 0 and below 1", v)
	}
	return nil
}

// checkNoShare returns an error unless results, the local Prometheus's answer
// to one of the ops dashboard's Error rate queries, is one series whose value
// is a share of 0: none of the requests.
func checkNoShare(results []promResult) error {
	v, err := oneSeriesValue(results)
	if err != nil {
		return err
	}
	if v != 0 {
		return fmt.Errorf("reads a share of %v, want 0", v)
	}
	return nil
}

// checkExactly returns a check, for awaitPanelResults, that returns an error
// unless results, the local Prometheus's answer to one of the ops dashboard's
// queries, is one series whose value is exactly want, as a count's is.
func checkExactly(want float64) func([]promResult) error {
	return func(results []promResult) error {
		v, err := oneSeriesValue(results)
		if err != nil {
			return err
		}
		if v != want {
			return fmt.Errorf("reads %v, want exactly %v", v, want)
		}
		return nil
	}
}

// checkWithin returns a check, for awaitPanelResults, that returns an error
// unless results, the local Prometheus's answer to one of the ops dashboard's
// queries, is one series whose value is above low and at most high: so a
// query's fallback of 0, which checkPanelResults takes as a number, fails
// with a low of 0.
func checkWithin(low, high float64) func([]promResult) error {
	return func(results []promResult) error {
		v, err := oneSeriesValue(results)
		if err != nil {
			return err
		}
		if math.IsNaN(v) || v <= low || v > high {
			return fmt.Errorf("reads %v, want above %v and at most %v", v, low, high)
		}
		return nil
	}
}

// availabilityTolerance is how far, as a part of it, the Availability panel's
// reading may be from the share checkAvailability expects: room for float
// rounding alone, since a wrong divisor, even an interval a second off, moves
// the reading by more than a percent.
const availabilityTolerance = 1e-9

// checkAvailability returns an error unless panel, the local Prometheus's
// answer to the ops dashboard's Availability query for view, is one series
// reading the ready exports that ready, its answer to their sum_over_time over
// the same window at the same time, counts, over the exports view's interval
// sends in its window, within availabilityTolerance; or unless that share is
// above 0 and below 1, where the panel's clamp at 1 can't hide a wrong divisor.
func checkAvailability(panel, ready []promResult, view dashboardView) error {
	count, err := oneSeriesValue(ready)
	if err != nil {
		return fmt.Errorf("the count of ready exports %w", err)
	}
	exports := view.window.Seconds() / view.interval.Seconds()
	want := count / exports
	if math.IsNaN(want) || want <= 0 || want >= 1 {
		return fmt.Errorf("%v ready exports of the %v an interval of %v sends in %v make a share of %v, want one above 0 and below 1, which the clamp at 1 can't hide", count, exports, view.interval, view.window, want)
	}
	got, err := oneSeriesValue(panel)
	if err != nil {
		return err
	}
	if math.IsNaN(got) || math.Abs(got-want) > availabilityTolerance*want {
		return fmt.Errorf("reads %v, want %v: %v ready exports of the %v an interval of %v sends in %v", got, want, count, exports, view.interval, view.window)
	}
	return nil
}

// oneSeriesValue returns the value of the one series in results, or an error
// unless results holds one series, whose value is a number.
func oneSeriesValue(results []promResult) (float64, error) {
	if len(results) != 1 {
		return 0, fmt.Errorf("returns %d series, want 1", len(results))
	}
	return results[0].number()
}

// legendQuery returns the query of the ops dashboard's panel target whose
// legend is legend, such as p99 or 4xx, failing the test unless exactly one
// target has it.
func legendQuery(t *testing.T, legend string) string {
	t.Helper()
	var exprs []string
	for _, p := range readOpsPanels(t) {
		for _, target := range p.Targets {
			if target.LegendFormat == legend {
				exprs = append(exprs, target.Expr)
			}
		}
	}
	if len(exprs) != 1 {
		t.Fatalf("the ops dashboard has %d targets with the legend %s, want 1", len(exprs), legend)
	}
	return exprs[0]
}

// sortedSet returns a sorted copy of values, each value once.
func sortedSet(values []string) []string {
	return slices.Compact(slices.Sorted(slices.Values(values)))
}

// notIn returns a copy of values without those that set holds.
func notIn(values, set []string) []string {
	return slices.DeleteFunc(slices.Clone(values), func(v string) bool { return slices.Contains(set, v) })
}

// sampledAt returns an answer to timestamp(...) of a series with le as its
// le label, whose sample was taken at the time value says, in seconds.
func sampledAt(le string, value any) promResult {
	return promResult{Metric: map[string]string{"le": le}, Value: [2]any{1764324001.0, value}}
}

// sampleTime reads a sample's time in seconds, to the millisecond or whole,
// and refuses a value that isn't a number, and one that isn't a string.
func TestSampleTimeReadsSecondsToTheMillisecond(t *testing.T) {
	for _, r := range []struct {
		desc, value string
		want        time.Time
	}{
		{"to the millisecond", "1764324000.123", time.UnixMilli(1764324000123)},
		{"whole seconds", "1764324000", time.UnixMilli(1764324000000)},
	} {
		if got, err := sampledAt("+Inf", r.value).sampleTime(); err != nil || !got.Equal(r.want) {
			t.Errorf("sampleTime(%s) = %v, %v, want %v", r.desc, got, err, r.want)
		}
	}
	for _, r := range []struct {
		desc  string
		value any
	}{
		{"not a number", "soon"},
		{"not a string", 1764324000.123},
	} {
		if got, err := sampledAt("+Inf", r.value).sampleTime(); err == nil {
			t.Errorf("sampleTime(%s) = %v, want an error", r.desc, got)
		}
	}
}

// labelValuesSince leaves out a series whose sample was taken before since,
// keeps one taken at since and one after, and refuses a sample whose time it
// can't read.
func TestLabelValuesSinceKeepsOnlySamplesFromThisRun(t *testing.T) {
	since := time.UnixMilli(1764324000123)
	results := []promResult{sampledAt("0.005", "1764324000.122"), sampledAt("0.01", "1764324000.123"), sampledAt("+Inf", "1764324000.124")}
	if got, err := labelValuesSince(results, "le", since); err != nil || !slices.Equal(got, []string{"0.01", "+Inf"}) {
		t.Errorf("labelValuesSince found %q, %v, want the le of the samples at and after since, [0.01 +Inf]", got, err)
	}
	if got, err := labelValuesSince([]promResult{sampledAt("+Inf", "soon")}, "le", since); err == nil {
		t.Errorf("labelValuesSince found %q for a sample whose time isn't a number, want an error", got)
	}
}

// checkBucketLabels takes buckets under more than one le, +Inf among them,
// and refuses +Inf alone, and buckets with no +Inf.
func TestCheckBucketLabelsWantsMoreThanOneAndInf(t *testing.T) {
	for _, r := range []struct {
		les []string
		ok  bool
	}{
		{[]string{"+Inf"}, false},
		{[]string{"0.005", "0.01"}, false},
		{[]string{"0.005", "+Inf"}, true},
	} {
		if err := checkBucketLabels(r.les); (err == nil) != r.ok {
			t.Errorf("checkBucketLabels(%q) = %v, want an error: %t", r.les, err, !r.ok)
		}
	}
}

// jobVariableMetric gives the metric the real ops dashboard's job variable
// lists the jobs of, and refuses variables with no job variable among them,
// and a job variable whose query isn't label_values(metric, label).
func TestJobVariableMetricReadsTheJobVariable(t *testing.T) {
	if got, err := jobVariableMetric(readOpsVariables(t)); err != nil || got != "ingest_state" {
		t.Errorf("jobVariableMetric(the ops dashboard's variables) = %q, %v, want ingest_state", got, err)
	}
	for _, r := range []struct {
		desc string
		vars []templateVariable
		want string
	}{
		{"no job variable", []templateVariable{{Name: datasourceVariable, Type: "datasource", Query: "prometheus"}}, "has no variable called job"},
		{"another kind of query", []templateVariable{{Name: "job", Type: "query", Query: "query_result(up)"}}, `query "query_result(up)" isn't label_values(metric, label)`},
	} {
		if got, err := jobVariableMetric(r.vars); err == nil || !strings.Contains(err.Error(), r.want) {
			t.Errorf("jobVariableMetric(%s) = %q, %v, want an error holding %q", r.desc, got, err, r.want)
		}
	}
}

// checkJobListed takes a job list that holds telemetry-ingest, and refuses
// one without it, and an empty one.
func TestCheckJobListedWantsTheJob(t *testing.T) {
	for _, r := range []struct {
		jobs []string
		ok   bool
	}{
		{[]string{"other", opsServiceName}, true},
		{[]string{"other"}, false},
		{nil, false},
	} {
		if err := checkJobListed(r.jobs, opsServiceName); (err == nil) != r.ok {
			t.Errorf("checkJobListed(%q, %s) = %v, want an error: %t", r.jobs, opsServiceName, err, !r.ok)
		}
	}
}

// The stack test's job check, checkJobListed on the jobs labelValuesSince
// keeps, fails when the one telemetry-ingest sample came from an earlier run,
// taken before since, and passes when it came at since.
func TestJobCheckRefusesAnEarlierRunsSample(t *testing.T) {
	since := time.UnixMilli(1764324000123)
	for _, r := range []struct {
		desc, taken string
		ok          bool
	}{
		{"an earlier run's", "1764324000.122", false},
		{"this run's", "1764324000.123", true},
	} {
		sample := promResult{Metric: map[string]string{"job": opsServiceName}, Value: [2]any{1764324001.0, r.taken}}
		jobs, err := labelValuesSince([]promResult{sample}, "job", since)
		if err != nil {
			t.Fatalf("labelValuesSince(%s sample): %v", r.desc, err)
		}
		if err := checkJobListed(jobs, opsServiceName); (err == nil) != r.ok {
			t.Errorf("checkJobListed(the jobs of %s sample) = %v, want an error: %t", r.desc, err, !r.ok)
		}
	}
}

// dashboardQuery fills in $job, the export interval and each of Grafana's
// interval variables, and leaves no variable in any of the ops dashboard's own
// queries, nor in its export interval's; and refuses a query holding a variable
// it doesn't fill in.
func TestDashboardQueryFillsInTheDashboardsVariables(t *testing.T) {
	view := dashboardView{job: opsServiceName, interval: 30 * time.Second, window: 1500 * time.Millisecond}
	for _, r := range []struct{ expr, want string }{
		{`rate(x{job="$job"}[$__rate_interval])`, `rate(x{job="telemetry-ingest"}[1500ms])`},
		{`sum_over_time(x{job="$job"}[$__range])`, `sum_over_time(x{job="telemetry-ingest"}[1500ms])`},
		{`rate(x{job="$job"}[$__interval])`, `rate(x{job="telemetry-ingest"}[1500ms])`},
		{`sum_over_time(x{job="$job"}[$__range]) / ($__range_s / $export_interval)`, `sum_over_time(x{job="telemetry-ingest"}[1500ms]) / (1.5 / 30)`},
	} {
		if got, err := dashboardQuery(r.expr, view); err != nil || got != r.want {
			t.Errorf("dashboardQuery(%s) = %q, %v, want %q", r.expr, got, err, r.want)
		}
	}
	if got, err := dashboardQuery(`rate($metric{job="$job"}[5m])`, view); err == nil {
		t.Errorf("dashboardQuery(a query on $metric) = %q, want an error", got)
	}
	for _, expr := range append(readOpsRefs(t).exprs, exportIntervalExpr) {
		if _, err := dashboardQuery(expr, view); err != nil {
			t.Errorf("the ops dashboard's query: %v", err)
		}
	}
}

// panelWindow takes a sample taken in since's own millisecond: the local
// Prometheus, holding samples at 1796022665.125 and .140, counted 1 of them
// over [1875ms] at 1796022667, and both over [1876ms], so for since at .125,
// or later within its millisecond, the window at 1796022667 is 1876ms, as
// dashboardQuery writes it.
func TestPanelWindowTakesASampleInSincesMillisecond(t *testing.T) {
	at := time.UnixMilli(1796022667000)
	for _, since := range []time.Time{time.UnixMilli(1796022665125), time.UnixMilli(1796022665125).Add(400 * time.Microsecond)} {
		if got, err := dashboardQuery("x[$__rate_interval]", dashboardView{window: panelWindow(since, at)}); err != nil || got != "x[1876ms]" {
			t.Errorf("dashboardQuery over panelWindow(%v, %v) = %q, %v, want x[1876ms]", since, at, got, err)
		}
	}
}

// panelResult is an answer's series with the value value, as Prometheus sends
// one.
func panelResult(value any) promResult {
	return promResult{Metric: map[string]string{}, Value: [2]any{1764324001.0, value}}
}

// checkPanelResults takes series of numbers, and refuses no series, a NaN,
// and a value that isn't a number.
func TestCheckPanelResultsWantsNumbers(t *testing.T) {
	if err := checkPanelResults([]promResult{panelResult("0"), panelResult("21.9")}); err != nil {
		t.Errorf("checkPanelResults(0 and 21.9) = %v, want nil", err)
	}
	for _, r := range []struct {
		desc    string
		results []promResult
	}{
		{"no series", nil},
		{"NaN", []promResult{panelResult("1"), panelResult("NaN")}},
		{"not a number", []promResult{panelResult("soon")}},
	} {
		if err := checkPanelResults(r.results); err == nil {
			t.Errorf("checkPanelResults(%s) = nil, want an error", r.desc)
		}
	}
}

// checkAboveExplicitTopBound takes a p99 above 10 s, and refuses 10, which an
// explicit histogram reads for any p99 above it, NaN, and two series.
func TestCheckAboveExplicitTopBoundWantsMoreThan10s(t *testing.T) {
	if err := checkAboveExplicitTopBound([]promResult{panelResult("19.97")}); err != nil {
		t.Errorf("checkAboveExplicitTopBound(19.97) = %v, want nil", err)
	}
	for _, r := range []struct {
		desc    string
		results []promResult
	}{
		{"10", []promResult{panelResult("10")}},
		{"NaN", []promResult{panelResult("NaN")}},
		{"two series", []promResult{panelResult("19.97"), panelResult("19.97")}},
	} {
		if err := checkAboveExplicitTopBound(r.results); err == nil {
			t.Errorf("checkAboveExplicitTopBound(%s) = nil, want an error", r.desc)
		}
	}
}

// legendQuery finds the ops dashboard's p99 query, which reads the 99th
// percentile, and its 4xx and 5xx queries, which read those statuses; and, by
// each legend the stack tests check a panel's value under, that panel's
// query.
func TestLegendQueryFindsTheLegendsQuery(t *testing.T) {
	if got := legendQuery(t, "p99"); !strings.HasPrefix(got, "histogram_quantile(0.99, ") {
		t.Errorf("legendQuery(p99) = %q, want a query of histogram_quantile(0.99, ...)", got)
	}
	for legend, want := range map[string]string{"4xx": `http_response_status_code=~"4.."`, "5xx": `http_response_status_code=~"5.."`} {
		if got := legendQuery(t, legend); !strings.Contains(got, want) {
			t.Errorf("legendQuery(%s) = %q, want a query holding %s", legend, got, want)
		}
	}
	for legend, want := range map[string]string{
		"availability":  availabilityQuery,
		"CPU":           cpuQuery,
		"restarts":      restartsQuery,
		"write p50":     writeLatencyQuery("0.5"),
		"write p95":     writeLatencyQuery("0.95"),
		"write p99":     writeLatencyQuery("0.99"),
		"failed writes": failedWritesQuery,
	} {
		if got := legendQuery(t, legend); got != want {
			t.Errorf("legendQuery(%s) = %q, want %q", legend, got, want)
		}
	}
}

// writeTakes is how long each write TestTheWritePanelsReadTheSinksWrites, in
// opsmetrics_stack_test.go, records takes, by its fake clock.
// writeBucketLower and writeBucketUpper, in seconds, bound the explicit
// bucket of db.client.operation.duration that holds it, (0.1, 0.5], within
// which every quantile of such writes reads in either format: an explicit
// histogram's quantile interpolates within the bucket that holds its rank,
// and the exponential bucket that holds 0.2 s, at the fine scale a single
// duration gets, lies well inside it. A quantile read in milliseconds falls
// outside it.
const (
	writeTakes       = 200 * time.Millisecond
	writeBucketLower = 0.1
	writeBucketUpper = 0.5
)

// writeBucketLower and writeBucketUpper are two consecutive bounds of the
// write histogram's explicit buckets, and writeTakes lies between them, above
// the lower and at most the upper, as an explicit bucket holds a duration.
func TestTheWriteBucketHoldsWriteTakes(t *testing.T) {
	bounds := writeBounds()
	i := slices.Index(bounds, writeBucketLower)
	if i < 0 || i+1 == len(bounds) || bounds[i+1] != writeBucketUpper {
		t.Errorf("the write bucket (%v, %v] isn't between two consecutive bounds of %v", writeBucketLower, writeBucketUpper, bounds)
	}
	if took := writeTakes.Seconds(); took <= writeBucketLower || took > writeBucketUpper {
		t.Errorf("a write of %v s lies outside the write bucket (%v, %v]", took, writeBucketLower, writeBucketUpper)
	}
}

// checkSomeShare takes a share above 0 and below 1, and refuses 0, 1, NaN
// and two series; checkNoShare takes 0, and refuses a share above it, NaN
// and two series.
func TestCheckSharesWantTheirShares(t *testing.T) {
	for _, r := range []struct {
		desc    string
		check   func([]promResult) error
		results []promResult
		ok      bool
	}{
		{"some, 0.4", checkSomeShare, []promResult{panelResult("0.4")}, true},
		{"some, 0", checkSomeShare, []promResult{panelResult("0")}, false},
		{"some, 1", checkSomeShare, []promResult{panelResult("1")}, false},
		{"some, NaN", checkSomeShare, []promResult{panelResult("NaN")}, false},
		{"some, two series", checkSomeShare, []promResult{panelResult("0.4"), panelResult("0.4")}, false},
		{"none, 0", checkNoShare, []promResult{panelResult("0")}, true},
		{"none, 0.4", checkNoShare, []promResult{panelResult("0.4")}, false},
		{"none, NaN", checkNoShare, []promResult{panelResult("NaN")}, false},
		{"none, two series", checkNoShare, []promResult{panelResult("0"), panelResult("0")}, false},
	} {
		if err := r.check(r.results); (err == nil) != r.ok {
			t.Errorf("check(%s) = %v, want an error: %t", r.desc, err, !r.ok)
		}
	}
}

// checkExactly(1) takes 1, and refuses 0, 2, a fraction near 1, NaN, no
// series and two series; checkWithin(0, 1) takes a value above 0 and 1
// itself, and refuses 0, which a fallback of vector(0) reads, a value above
// 1, NaN and two series.
func TestCheckExactlyAndWithinWantTheirValues(t *testing.T) {
	exactlyOne, aShare := checkExactly(1), checkWithin(0, 1)
	for _, r := range []struct {
		desc    string
		check   func([]promResult) error
		results []promResult
		ok      bool
	}{
		{"exactly 1, 1", exactlyOne, []promResult{panelResult("1")}, true},
		{"exactly 1, 0", exactlyOne, []promResult{panelResult("0")}, false},
		{"exactly 1, 2", exactlyOne, []promResult{panelResult("2")}, false},
		{"exactly 1, 0.999", exactlyOne, []promResult{panelResult("0.999")}, false},
		{"exactly 1, NaN", exactlyOne, []promResult{panelResult("NaN")}, false},
		{"exactly 1, no series", exactlyOne, nil, false},
		{"exactly 1, two series", exactlyOne, []promResult{panelResult("1"), panelResult("1")}, false},
		{"within, 0.3", aShare, []promResult{panelResult("0.3")}, true},
		{"within, its top", aShare, []promResult{panelResult("1")}, true},
		{"within, its bottom", aShare, []promResult{panelResult("0")}, false},
		{"within, above its top", aShare, []promResult{panelResult("1.001")}, false},
		{"within, NaN", aShare, []promResult{panelResult("NaN")}, false},
		{"within, two series", aShare, []promResult{panelResult("0.3"), panelResult("0.3")}, false},
	} {
		if err := r.check(r.results); (err == nil) != r.ok {
			t.Errorf("check(%s) = %v, want an error: %t", r.desc, err, !r.ok)
		}
	}
}

// checkAvailability takes the ready exports over the exports the interval,
// the default or another, sends in the window, and a reading a rounding away
// from it; and refuses a reading a wrong divisor gives, a millionth off, the
// clamp's 1, NaN and two series, and a count of none, of NaN, of an export for
// each the window holds, whose share the clamp would hide, and of two series.
func TestCheckAvailabilityWantsReadyOverTheIntervalsExports(t *testing.T) {
	for _, interval := range []time.Duration{defaultExportInterval, 6 * defaultExportInterval} {
		// 30 intervals, so 3 ready exports make 0.1 whatever the interval.
		t.Run(interval.String(), func(t *testing.T) {
			requireAvailabilityChecked(t, dashboardView{interval: interval, window: 30 * interval})
		})
	}
}

// requireAvailabilityChecked is that test for view, whose window is 30 of its
// intervals.
func requireAvailabilityChecked(t *testing.T, view dashboardView) {
	t.Helper()
	three := []promResult{panelResult("3")}
	for _, r := range []struct {
		desc         string
		panel, ready []promResult
		ok           bool
	}{
		{"the share", []promResult{panelResult("0.1")}, three, true},
		{"a rounding away", []promResult{panelResult("0.10000000000000002")}, three, true},
		{"twice the exports", []promResult{panelResult("0.05")}, three, false},
		{"a millionth off", []promResult{panelResult("0.1000001")}, three, false},
		{"clamped", []promResult{panelResult("1")}, three, false},
		{"NaN", []promResult{panelResult("NaN")}, three, false},
		{"two series", []promResult{panelResult("0.1"), panelResult("0.1")}, three, false},
		{"no ready exports", []promResult{panelResult("0")}, []promResult{panelResult("0")}, false},
		{"a NaN count", []promResult{panelResult("0.1")}, []promResult{panelResult("NaN")}, false},
		{"one for each export", []promResult{panelResult("1")}, []promResult{panelResult("30")}, false},
		{"two counts", []promResult{panelResult("0.1")}, []promResult{panelResult("3"), panelResult("3")}, false},
	} {
		if err := checkAvailability(r.panel, r.ready, view); (err == nil) != r.ok {
			t.Errorf("checkAvailability(%s) = %v, want an error: %t", r.desc, err, !r.ok)
		}
	}
}

// checkLabelValues takes the values wanted in another order, one of them
// twice, as a second instance's series would repeat it, and refuses them with
// one missing, with one extra, and none found, naming what's missing and
// what's extra.
func TestCheckLabelValuesWantsTheSameSet(t *testing.T) {
	kinds := []string{"lost_requests", "other", "sink_close"}
	if err := checkLabelValues([]string{"sink_close", "other", "lost_requests", "other"}, kinds); err != nil {
		t.Errorf("checkLabelValues(the kinds out of order, other twice) = %v, want nil", err)
	}
	for _, r := range []struct {
		desc  string
		found []string
		holds string
	}{
		{"one missing", []string{"other", "lost_requests"}, `missing ["sink_close"], extra []`},
		{"one extra", []string{"lost_requests", "other", "sink_close", "unknown"}, `missing [], extra ["unknown"]`},
		{"none found", nil, `missing ["lost_requests" "other" "sink_close"], extra []`},
	} {
		if err := checkLabelValues(r.found, kinds); err == nil || !strings.Contains(err.Error(), r.holds) {
			t.Errorf("checkLabelValues(%s) = %v, want an error holding %s", r.desc, err, r.holds)
		}
	}
}
