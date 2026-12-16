//go:build opsstack

// The ops metrics' tests against the local Prometheus that compose.yaml's
// prometheus profile starts, as prototypes/README.md says. The opsstack tag is
// the request to run them, so a Prometheus that isn't running fails them
// rather than skipping: a skip would print the same "ok" as a pass.

package ingest

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

const (
	// localPrometheus is the local Prometheus's API, as compose.yaml publishes
	// it, and localOTLPEndpoint its OTLP receiver, as an ops config names it.
	localPrometheus   = "http://127.0.0.1:9090"
	localOTLPEndpoint = localPrometheus + "/api/v1/otlp/v1/metrics"
	// stackInterval is the test's export interval: short, so an export comes
	// while the command serves, as it would in a run, not only as it stops.
	stackInterval = time.Second
	// prometheusRequestTimeout bounds one query to the local Prometheus.
	prometheusRequestTimeout = 10 * time.Second
	// prometheusPollInterval is how long the test waits between queries for
	// the export to arrive.
	prometheusPollInterval = 250 * time.Millisecond
)

// servedBatchLabels selects the series of the batch runServingABatch sends,
// by the labels the ops dashboard's queries read: of the service's default
// job, on the events route, answered with a 200.
const servedBatchLabels = `{job="` + opsServiceName + `", http_route="` + eventsRoute + `", http_response_status_code="200"}`

// servedBatchNative, servedBatchCount and servedBatchBuckets select the
// served batch's series, as servedBatchLabels says: with exponential
// histograms, the native histogram, which the dashboard's queries read
// first; with explicit ones, the histogram's count, which the rate panels
// read, and its buckets, which the latency panels read by le.
const (
	servedBatchNative  = requestHistogram + servedBatchLabels
	servedBatchCount   = requestHistogram + "_count" + servedBatchLabels
	servedBatchBuckets = requestHistogram + "_bucket" + servedBatchLabels
)

// slowRequestJob is the job TestTheDefaultHistogramsReadAP99Over10s records
// under: its own, so its slow requests never show on the service's own
// dashboard.
const slowRequestJob = "telemetry-ingest-stack-test"

// slowRequestSeconds is how long that test's requests took, as it records
// them: above explicitTopBound.
const slowRequestSeconds = 20

// stateSeries and shutdownErrorsSeries select the service's ingest_state and
// ingest_shutdown_errors_total series, of its default job, which the ops
// dashboard's State and Shutdown errors panels read.
const (
	stateSeries          = `ingest_state{job="` + opsServiceName + `"}`
	shutdownErrorsSeries = `ingest_shutdown_errors_total{job="` + opsServiceName + `"}`
)

// The ingest command exports its ops metrics to the local Prometheus's OTLP
// receiver with no token, in each histogram format, and Prometheus stores
// them as the ops dashboard reads them: while the command serves, the query
// API returns the batch it served, under the job telemetry-ingest and the
// dashboard's label names, with a sample from this run, not an earlier one,
// as the native histogram, or, with explicit buckets, as its count and its
// buckets, with samples from this run, under more than one le, +Inf among
// them; the jobs of the metric the dashboard's job variable lists, on series
// with a sample from this run, include telemetry-ingest; on series with a
// sample from this run, ingest_state's state values are the six states,
// since the State panel's sum, a term for each, is empty without one, and
// ingest_shutdown_errors_total's kind values are the three kinds, since the
// Shutdown errors panel sums by kind, so a kind sent under another label, or
// not at all, is missing there; and, once a second pair of batches, one
// refused with a 400 and one stored, has followed the first pair's export,
// every query of the dashboard's panels, over the time since the run started
// only, returns numbers, as requirePanelsRead decides, the Error rate panel
// reads some but not all of the requests as 4xx, and none as 5xx, as
// requireErrorShares decides, and the Availability and CPU panels read above
// 0, as requireServingValues decides, with the export interval the dashboard's
// variable reads, stackInterval, filled in to each. And no export failed, the
// last one, as the command stops, included, but a periodic one the stop
// cancelled, as exportFailures decides; and, once it has stopped, the Restarts
// panel reads the aborted its last values report: 1, or 2 when a periodic
// export taken as it stops repeats it. The decisions on what Prometheus answers
// are in opsmetrics_prometheus_test.go, which plain go test checks on fixtures.
func TestOpsMetricsReachTheLocalPrometheus(t *testing.T) {
	forEachHistogramsSetting(t, requireOpsMetricsReachTheLocalPrometheus)
}

// requireOpsMetricsReachTheLocalPrometheus runs the command with s and fails
// the test unless its ops metrics reach the local Prometheus as
// TestOpsMetricsReachTheLocalPrometheus says.
func requireOpsMetricsReachTheLocalPrometheus(t *testing.T, s histogramsSetting) {
	clearResourceEnv(t)
	// To the millisecond, as Prometheus keeps a sample's time.
	start := time.Now().Truncate(time.Millisecond)
	var logs bytes.Buffer
	cfg := opsConfigFile{Endpoint: localOTLPEndpoint, Interval: stackInterval.String(), Histograms: s.value}
	local, stop := startServing(t, &logs, opsRun{config: writeOpsConfig(t, cfg)})
	// The refused batch first, so the export that brings the stored one's
	// sample, which awaitSampleSince waits for, brings the 4xx series' first
	// too, before its rise.
	sendRefusedBatch(t, local)
	sendTestBatch(t, local)
	if s.format == explicitHistograms {
		awaitSampleSince(t, servedBatchCount, start)
		requireBucketsSince(t, servedBatchBuckets, start)
	} else {
		awaitSampleSince(t, servedBatchNative, start)
	}
	requireJobListed(t, opsServiceName, start)
	// The labels are named as the panels' queries name them, not by stateKey
	// and kindKey, so an attribute the service renames fails here.
	requireLabelValuesSince(t, stateSeries, "state", stateNames(), start)
	requireLabelValuesSince(t, shutdownErrorsSeries, "kind", shutdownErrorKindNames(), start)
	requireExportInterval(t, opsServiceName, start, stackInterval)
	// After the first pair's export, so the counts rise between two of this
	// run's samples, and the rate, latency and error panels have a rise to
	// read.
	sendRefusedBatch(t, local)
	sendTestBatch(t, local)
	requirePanelsRead(t, opsServiceName, start)
	requireErrorShares(t, opsServiceName, start)
	requireServingValues(t, opsServiceName, start)
	if err := stop(); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if failures := exportFailures(logs.String()); len(failures) > 0 {
		t.Errorf("logs hold export failures %q, want none but a periodic export the stop cancelled, which the last export follows:\n%s", failures, logs.String())
	}
	// stop cancels the run's context, as a signal does, so the run's last
	// values report aborted. A periodic export collected between that mark and
	// the provider's shutdown reports it too, so 2 passes as well.
	awaitPanelResults(t, legendQuery(t, "restarts"), opsServiceName, start, checkWithin(0, 2))
}

// requireServingValues fails the test unless, for job, over the time since
// since alone, as awaitPanelResults waits for them, the ops dashboard's
// Availability query reads a share above 0 and at most 1, and its CPU query a
// share of one core above 0 and at most the machine's CPUs, as checkWithin
// decides: a command that serves has reported ready, and used some CPU, and
// one process can't use more CPUs than the machine has. Availability's
// fallback, vector(0), and a CPU rate of no rise both read 0, which
// checkPanelResults takes as a number. Before the CPU query, the test's
// process, which runs the command, spins as useSomeCPUTime does, so the next
// export reads a rise: the OS charges CPU time a whole tick at a time, so a
// command near idle can go many seconds with none.
func requireServingValues(t *testing.T, job string, since time.Time) {
	t.Helper()
	awaitPanelResults(t, legendQuery(t, "availability"), job, since, checkWithin(0, 1))
	useSomeCPUTime(t)
	awaitPanelResults(t, legendQuery(t, "CPU"), job, since, checkWithin(0, float64(runtime.NumCPU())))
}

// requirePanelsRead fails the test unless every query of the ops dashboard's
// panels that the command answers, as commandQueries finds them, for job,
// over the time since since alone, so no earlier run's samples count, returns
// numbers, as checkPanelResults decides, once awaitPanelResults has waited
// for them.
func requirePanelsRead(t *testing.T, job string, since time.Time) {
	t.Helper()
	for _, expr := range commandQueries(readOpsRefs(t).exprs) {
		awaitPanelResults(t, expr, job, since, checkPanelResults)
	}
}

// requireErrorShares fails the test unless the ops dashboard's Error rate
// queries, found by their legends, read for job, over the time since since
// alone, as awaitPanelResults waits for them, a 4xx share above 0 and below
// 1, as checkSomeShare decides, and a 5xx share of 0, as checkNoShare does: a
// run that refused a batch with a 400 beside each one it stored, and answered
// none with a 5xx. With no 4xx counted, each query's vector(0) would read 0
// in either format, whatever its numerator selects.
func requireErrorShares(t *testing.T, job string, since time.Time) {
	t.Helper()
	awaitPanelResults(t, legendQuery(t, "4xx"), job, since, checkSomeShare)
	awaitPanelResults(t, legendQuery(t, "5xx"), job, since, checkNoShare)
}

// sendRefusedBatch sends the command listening at local, an address, one
// batch the event contract refuses, for its event's name in capitals,
// failing the test unless it's answered with a 400.
func sendRefusedBatch(t *testing.T, local string) {
	t.Helper()
	batch := testBatch(testEvent("Task_completed", 2))
	if status := sendBatch(t, http.MethodPost, "http://"+local+eventsRoute, local, batch); status != http.StatusBadRequest {
		t.Errorf("POST a refused batch to Run: status %d, want 400", status)
	}
}

// awaitPanelResults returns the local Prometheus's answer to expr, one of the
// ops dashboard's queries, as queryPanel asks it for job since since, once
// check takes it, asking every prometheusPollInterval; it fails the test if
// that doesn't happen within waitTimeout.
func awaitPanelResults(t *testing.T, expr, job string, since time.Time, check func([]promResult) error) []promResult {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for {
		results, err := queryPanel(t.Context(), expr, job, since)
		if err == nil {
			err = check(results)
		}
		if err == nil {
			return results
		}
		if time.Now().After(deadline) {
			t.Fatalf("the local Prometheus at %s, asked the ops dashboard's query %s for job %s since %v, within %v: %v",
				localPrometheus, expr, job, since, waitTimeout, err)
		}
		time.Sleep(prometheusPollInterval)
	}
}

// queryPanel returns the local Prometheus's answer to expr, one of the ops
// dashboard's queries, as dashboardQuery fills it in for job over
// panelWindow's window, evaluated now, to the millisecond, so it reads every
// sample taken since since, and none from before.
func queryPanel(ctx context.Context, expr, job string, since time.Time) ([]promResult, error) {
	at := time.Now().Truncate(time.Millisecond)
	return queryWindowAt(ctx, expr, job, panelWindow(since, at), at)
}

// queryWindowAt returns the local Prometheus's answer to expr, a query
// written as the ops dashboard's are, as dashboardQuery fills it in for job
// over window, evaluated at at, with the interval exportIntervalAt reads.
func queryWindowAt(ctx context.Context, expr, job string, window time.Duration, at time.Time) ([]promResult, error) {
	interval, err := exportIntervalAt(ctx, job, window, at)
	if err != nil {
		return nil, err
	}
	query, err := dashboardQuery(expr, dashboardView{job: job, interval: interval, window: window})
	if err != nil {
		return nil, err
	}
	return queryPrometheusAt(ctx, query, at)
}

// exportIntervalAt returns the export interval the ops dashboard's variable
// would hold for job over window at at, by the local Prometheus.
func exportIntervalAt(ctx context.Context, job string, window time.Duration, at time.Time) (time.Duration, error) {
	query, err := dashboardQuery(exportIntervalExpr, dashboardView{job: job, window: window})
	if err != nil {
		return 0, err
	}
	results, err := queryPrometheusAt(ctx, query, at)
	if err != nil {
		return 0, err
	}
	interval, err := exportIntervalIn(results)
	if err != nil {
		return 0, fmt.Errorf("the export interval's query %s: %w", query, err)
	}
	return interval, nil
}

// requireExportInterval fails the test unless the ops dashboard's export
// interval variable reads want for job over the time since since. It asks once:
// wait for another sample of the job's first, since each export brings both.
func requireExportInterval(t *testing.T, job string, since time.Time, want time.Duration) {
	t.Helper()
	at := time.Now().Truncate(time.Millisecond)
	got, err := exportIntervalAt(t.Context(), job, panelWindow(since, at), at)
	if err != nil {
		t.Fatalf("ask the local Prometheus at %s for the export interval of %s: %v", localPrometheus, job, err)
	}
	if got != want {
		t.Errorf("the ops dashboard's export interval variable reads %v for %s since %v, want %v", got, job, since, want)
	}
}

// silentJob is a job no service or test reports under.
const silentJob = "telemetry-ingest-silent-test"

// For a service that has reported nothing, the export interval variable reads
// the default, so the panels' queries still run: Reporting reads 1, not
// reporting, and Availability 0.
func TestASilentServicesPanelsUseTheDefaultInterval(t *testing.T) {
	since := time.Now().Add(-availabilityWindow)
	requireExportInterval(t, silentJob, since, defaultExportInterval)
	awaitPanelResults(t, absenceQuery, silentJob, since, checkExactly(1))
	awaitPanelResults(t, availabilityQuery, silentJob, since, checkExactly(0))
}

// With no histograms key in the ops config, two requests of
// slowRequestSeconds, recorded through the service's own meter provider, its
// views and its exporter, with an export after each, make the ops dashboard's
// p99 query, through the local Prometheus, read above 10 s, where explicit
// buckets read 10. They're recorded straight into the request histogram, so
// the test takes no 20 s, under slowRequestJob.
func TestTheDefaultHistogramsReadAP99Over10s(t *testing.T) {
	start := time.Now().Truncate(time.Millisecond)
	export := newStackProvider(t, slowRequestJob, "")
	instruments, err := newOpsInstruments(export, time.Now, lastExportOnly)
	if err != nil {
		t.Fatalf("newOpsInstruments: %v", err)
	}
	// Two samples, a request recorded before each, so rate() has a rise to
	// read.
	for range 2 {
		recordRequestTaking(instruments.requests, slowRequestSeconds)
		flushToLocalPrometheus(t, export)
	}
	if err := checkAboveExplicitTopBound(awaitPanelResults(t, legendQuery(t, "p99"), slowRequestJob, start, checkPanelResults)); err != nil {
		t.Errorf("the ops dashboard's p99 query, after two requests of %d s: %v", slowRequestSeconds, err)
	}
}

// With each histogram format, sink writes recorded through the service's own
// meter provider, its views and its exporter, and through timedSink, as a
// database sink's writes are, each taking writeTakes by a fake clock, make
// the ops dashboard's write panels, through the local Prometheus, read them:
// after two that succeed, an export after each, so rate() has a rise to read,
// each Write latency query reads within the explicit bucket that holds
// writeTakes, as writeBucketLower and writeBucketUpper bound it, and the
// failed writes query reads 0; after one that fails, and its export, the
// failed writes query reads 1. A rate of the failures would still read 0
// then: the failure's series first arrives already counting it. Each format
// records under a job of its own, writeJob's, so neither reads the other's
// writes, and the service's own dashboard shows neither.
func TestTheWritePanelsReadTheSinksWrites(t *testing.T) {
	forEachHistogramsSetting(t, requireWritePanelsRead)
}

// requireWritePanelsRead records sink writes with s and fails the test unless
// the write panels read them as TestTheWritePanelsReadTheSinksWrites says.
func requireWritePanelsRead(t *testing.T, s histogramsSetting) {
	job := writeJob(s)
	start := time.Now().Truncate(time.Millisecond)
	export := newStackProvider(t, job, s.value)
	clock := testNow()
	writes, err := newSinkWriteMetrics(export, func() time.Time { return clock })
	if err != nil {
		t.Fatalf("newSinkWriteMetrics: %v", err)
	}
	stored := postgresNamed(slowSink{clock: &clock, takes: writeTakes})
	for range 2 {
		if err := writeThrough(t, stored, writes); err != nil {
			t.Fatalf("write through a sink that stores: %v", err)
		}
		flushToLocalPrometheus(t, export)
	}
	for _, legend := range []string{"write p50", "write p95", "write p99"} {
		awaitPanelResults(t, legendQuery(t, legend), job, start, checkWithin(writeBucketLower, writeBucketUpper))
	}
	failedWrites := legendQuery(t, "failed writes")
	awaitPanelResults(t, failedWrites, job, start, checkExactly(0))
	failing := postgresNamed(slowSink{clock: &clock, takes: writeTakes, err: context.DeadlineExceeded})
	if err := writeThrough(t, failing, writes); err == nil {
		t.Fatal("write through a sink that fails = nil, want its failure")
	}
	flushToLocalPrometheus(t, export)
	awaitPanelResults(t, failedWrites, job, start, checkExactly(1))
}

// writeJob returns the job TestTheWritePanelsReadTheSinksWrites records under
// with s: one of its own for each format.
func writeJob(s histogramsSetting) string {
	return "telemetry-ingest-write-test-" + cmp.Or(s.value, "exponential")
}

// availabilityJob returns the job
// TestTheAvailabilityPanelDividesByTheServicesExports records interval under:
// one for each, so a job only ever reports its own, and none is the service's.
func availabilityJob(interval time.Duration) string {
	return "telemetry-ingest-availability-test-" + interval.String()
}

// availabilityWindow is the time range that test reads the Availability
// panel over: long, so the ready exports in it, this run's and the two each
// earlier run left, stay far fewer than the 1,440 its longest interval, a
// minute, sends in it, and the panel's clamp at 1 can't hide its divisor, even
// after a -count loop of hundreds of runs.
const availabilityWindow = 24 * time.Hour

// The service's state, recorded through its own instruments, meter provider
// and exporter, and marked ready as serveUntilDone marks it, makes the ops
// dashboard's Availability query, through the local Prometheus, over
// availabilityWindow, read the ready exports the job holds in that window, as
// Prometheus counts them at the same time, over the exports the interval the
// service reports sends in it, the default or another, as checkAvailability
// decides: a share below 1, so the divisor decides the reading, not the clamp.
// The count is read, not assumed, since each run leaves two ready exports in
// the window, its flush and the provider's last as it shuts down.
func TestTheAvailabilityPanelDividesByTheServicesExports(t *testing.T) {
	for _, interval := range []time.Duration{defaultExportInterval, time.Minute} {
		t.Run(interval.String(), func(t *testing.T) { requireAvailabilityReads(t, interval) })
	}
}

// requireAvailabilityReads is that test for a service that reports interval. The
// test's flushes are its only exports, whatever the interval.
func requireAvailabilityReads(t *testing.T, interval time.Duration) {
	t.Helper()
	job := availabilityJob(interval)
	// The one series the Availability query counts.
	readySeries := `ingest_state{job="` + job + `", state="` + stateReady.String() + `"}`
	start := time.Now().Truncate(time.Millisecond)
	export := newStackProvider(t, job, "")
	instruments, err := newOpsInstruments(export, time.Now, interval)
	if err != nil {
		t.Fatalf("newOpsInstruments: %v", err)
	}
	instruments.state.markReady()
	flushToLocalPrometheus(t, export)
	awaitSampleSince(t, readySeries, start)
	// One time for both queries, so they read the same samples.
	at := time.Now().Truncate(time.Millisecond)
	panel, err := queryWindowAt(t.Context(), legendQuery(t, "availability"), job, availabilityWindow, at)
	if err != nil {
		t.Fatalf("ask the local Prometheus at %s the ops dashboard's Availability query: %v", localPrometheus, err)
	}
	ready, err := queryWindowAt(t.Context(), "sum_over_time("+readySeries+"[$__range])", job, availabilityWindow, at)
	if err != nil {
		t.Fatalf("ask the local Prometheus at %s for the ready exports of %s: %v", localPrometheus, job, err)
	}
	if err := checkAvailability(panel, ready, dashboardView{job: job, interval: interval, window: availabilityWindow}); err != nil {
		t.Errorf("the ops dashboard's Availability query, for job %s over %v at %v: %v", job, availabilityWindow, at, err)
	}
}

// newStackProvider returns a meter provider made as the service makes its
// own, from an ops config naming the local Prometheus and histograms, its
// histograms key, left out when "", under job, its service.name, and shuts it
// down as the test ends. The config's interval, lastExportOnly, leaves the
// test's own flushes, as flushToLocalPrometheus makes them, its only exports
// until then.
func newStackProvider(t *testing.T, job, histograms string) *sdkmetric.MeterProvider {
	t.Helper()
	clearResourceEnv(t)
	t.Setenv("OTEL_SERVICE_NAME", job)
	cfg, err := loadOpsConfig(writeOpsConfig(t, opsConfigFile{Endpoint: localOTLPEndpoint, Interval: lastExportOnly.String(), Histograms: histograms}))
	if err != nil {
		t.Fatalf("loadOpsConfig: %v", err)
	}
	export, err := newOTLPMeterProvider(t.Context(), discardLogger(), cfg, newStatusTransport(nil))
	if err != nil {
		t.Fatalf("newOTLPMeterProvider: %v", err)
	}
	t.Cleanup(func() {
		if err := export.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Errorf("shut the provider down: %v", err)
		}
	})
	return export
}

// flushToLocalPrometheus exports what export holds to the local Prometheus
// now, failing the test if the export fails.
func flushToLocalPrometheus(t *testing.T, export *sdkmetric.MeterProvider) {
	t.Helper()
	if err := export.ForceFlush(t.Context()); err != nil {
		t.Fatalf("export to the local Prometheus at %s: %v; is compose.yaml's prometheus profile up?", localPrometheus, err)
	}
}

// requireBucketsSince fails the test unless the histogram buckets that
// buckets selects, with a sample taken at or after since, pass
// checkBucketLabels: more than one le, +Inf among them, as the dashboard's
// latency panels need. The count's sample came in the same export as the
// buckets', so they're asked for once.
func requireBucketsSince(t *testing.T, buckets string, since time.Time) {
	t.Helper()
	les, err := sampledLabelValues(t.Context(), buckets, "le", since)
	if err != nil {
		t.Fatalf("ask the local Prometheus at %s for the le of %s: %v", localPrometheus, buckets, err)
	}
	if err := checkBucketLabels(les); err != nil {
		t.Errorf("the local Prometheus holds %s with samples since %v: %v", buckets, since, err)
	}
}

// requireJobListed fails the test unless job is among the job labels of the
// series of the metric the ops dashboard's job variable reads, as
// jobVariableMetric finds it, with a sample taken at or after since, as
// sampledLabelValues finds them, so an earlier run's series alone doesn't
// pass: the jobs the dashboard offers, each of its queries reading one
// through job="$job". The API the variable asks isn't: an instant query of
// timestamp() counts only series sampled since then, whatever that listing
// returns.
func requireJobListed(t *testing.T, job string, since time.Time) {
	t.Helper()
	metric, err := jobVariableMetric(readOpsVariables(t))
	if err != nil {
		t.Fatal(err)
	}
	jobs, err := sampledLabelValues(t.Context(), metric, "job", since)
	if err != nil {
		t.Fatalf("ask the local Prometheus at %s for the jobs of %s: %v", localPrometheus, metric, err)
	}
	if err := checkJobListed(jobs, job); err != nil {
		t.Errorf("the local Prometheus, asked for the jobs of %s, which the ops dashboard's job variable offers, on series with samples since %v, %v", metric, since, err)
	}
}

// requireLabelValuesSince fails the test unless the values of label on the
// series that series selects, with a sample taken at or after since, as
// sampledLabelValues finds them, are want's, as checkLabelValues compares
// them. The export that brought the count awaitSampleSince waited for brought
// those series too, as every export does, so they're asked for once.
func requireLabelValuesSince(t *testing.T, series, label string, want []string, since time.Time) {
	t.Helper()
	values, err := sampledLabelValues(t.Context(), series, label, since)
	if err != nil {
		t.Fatalf("ask the local Prometheus at %s for the %s values of %s: %v", localPrometheus, label, series, err)
	}
	if err := checkLabelValues(values, want); err != nil {
		t.Errorf("the local Prometheus, asked for the %s values of %s on series with samples since %v, %v", label, series, since, err)
	}
}

// awaitSampleSince fails the test unless the local Prometheus, asked every
// prometheusPollInterval until waitTimeout has passed, holds a sample of the
// series that series selects taken at or after since.
func awaitSampleSince(t *testing.T, series string, since time.Time) {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for {
		latest, err := latestSample(t.Context(), series)
		if err == nil && !latest.Before(since) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the local Prometheus at %s holds no sample of %s taken since the test started, at %v, within %v: latest %v, %v; is compose.yaml's prometheus profile up?",
				localPrometheus, series, since, waitTimeout, latest, err)
		}
		time.Sleep(prometheusPollInterval)
	}
}

// latestSample returns when the latest sample of the series that series
// selects was taken, as the local Prometheus's query API answers
// timestamp(series), or an error if the query fails or selects none.
func latestSample(ctx context.Context, series string) (time.Time, error) {
	results, err := queryPrometheus(ctx, "timestamp("+series+")")
	if err != nil {
		return time.Time{}, err
	}
	if len(results) == 0 {
		return time.Time{}, errors.New("the query selects no series")
	}
	var latest time.Time
	for _, r := range results {
		taken, err := r.sampleTime()
		if err != nil {
			return time.Time{}, err
		}
		if taken.After(latest) {
			latest = taken
		}
	}
	return latest, nil
}

// sampledLabelValues returns the value of label on each series that series
// selects whose latest sample was taken at or after since, as labelValuesSince
// finds them in the local Prometheus's answer to timestamp(series), which
// keeps each series' labels but its name.
func sampledLabelValues(ctx context.Context, series, label string, since time.Time) ([]string, error) {
	results, err := queryPrometheus(ctx, "timestamp("+series+")")
	if err != nil {
		return nil, err
	}
	return labelValuesSince(results, label, since)
}

// prometheusTime returns at as the local Prometheus's API reads a time: in
// Unix seconds, to the millisecond.
func prometheusTime(at time.Time) string {
	return strconv.FormatFloat(float64(at.UnixMilli())/1000, 'f', 3, 64)
}

// queryPrometheus returns the series the local Prometheus's query API answers
// query with, evaluated at this machine's time: a sample's time is the one
// the service gave it, from this machine's clock, and Docker's VM may keep
// another, a little behind, which would leave a new sample out.
func queryPrometheus(ctx context.Context, query string) ([]promResult, error) {
	return queryPrometheusAt(ctx, query, time.Now())
}

// queryPrometheusAt returns the series the local Prometheus's query API
// answers query with, evaluated at at.
func queryPrometheusAt(ctx context.Context, query string, at time.Time) ([]promResult, error) {
	params := url.Values{"query": {query}, "time": {prometheusTime(at)}}
	var data struct {
		Result []promResult `json:"result"`
	}
	if err := getPrometheusData(ctx, "/api/v1/query?"+params.Encode(), &data); err != nil {
		return nil, fmt.Errorf("query %s: %w", query, err)
	}
	return data.Result, nil
}

// getPrometheusData sends the local Prometheus's API a GET of target, as
// getPrometheus does, and decodes its answer's data into data, a pointer, or
// returns an error if it can't, or if the answer's status isn't success.
func getPrometheusData(ctx context.Context, target string, data any) error {
	// Data holds the pointer, so the answer's data is decoded into what it
	// points to.
	answer := struct {
		Status string `json:"status"`
		Error  string `json:"error"`
		Data   any    `json:"data"`
	}{Data: data}
	err := getPrometheus(ctx, target, nil, func(resp *http.Response) error {
		if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil {
			return fmt.Errorf("decode the answer, HTTP status %d: %w", resp.StatusCode, err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if answer.Status != "success" {
		return fmt.Errorf("%s, %s", answer.Status, answer.Error)
	}
	return nil
}

// getPrometheus sends the local Prometheus a GET of target, a path and query
// of its API, with header, and hands the response to read, all within
// prometheusRequestTimeout, then closes its body.
func getPrometheus(ctx context.Context, target string, header http.Header, read func(*http.Response) error) (err error) {
	ctx, cancel := context.WithTimeout(ctx, prometheusRequestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, localPrometheus+target, nil)
	if err != nil {
		return err
	}
	maps.Copy(req.Header, header)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, resp.Body.Close()) }()
	return read(resp)
}

// ownOrigin is the local Prometheus's own page, the one origin
// compose.yaml's --web.cors.origin matches.
const ownOrigin = localPrometheus

// The local Prometheus sets Access-Control-Allow-Origin, which a browser
// needs before it lets a page read a response or send a preflighted request,
// only for its own page, as compose.yaml's --web.cors.origin names it: a
// query sent with another site's Origin gets none, and one sent with its own
// gets that origin back. Two lookalikes of its own get none either: one that
// only starts with it, which a pattern not anchored at its end would match,
// and one with a letter in place of each dot, which a pattern with every dot
// bare would match.
func TestLocalPrometheusAllowsOnlyItsOwnOrigin(t *testing.T) {
	for _, r := range []struct {
		origin string
		want   []string
	}{
		{"https://example.invalid", nil},
		{"http://127.0.0.1:9090.example.invalid", nil},
		{"http://127a0a0a1:9090", nil},
		{ownOrigin, []string{ownOrigin}},
	} {
		got, err := allowedOrigins(t.Context(), r.origin)
		if err != nil {
			t.Fatalf("query the local Prometheus at %s with Origin %s: %v; is compose.yaml's prometheus profile up?", localPrometheus, r.origin, err)
		}
		if !slices.Equal(got, r.want) {
			t.Errorf("the local Prometheus answers a query with Origin %s with Access-Control-Allow-Origin %q, want %q", r.origin, got, r.want)
		}
	}
}

// allowedOrigins returns the Access-Control-Allow-Origin values with which
// the local Prometheus's query API answers a query sent with origin, or an
// error if it answers with any status but 200, so a header found missing is
// never an error page's.
func allowedOrigins(ctx context.Context, origin string) ([]string, error) {
	var origins []string
	err := getPrometheus(ctx, "/api/v1/query?query=vector(1)", http.Header{"Origin": {origin}}, func(resp *http.Response) error {
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("HTTP status %d, want 200", resp.StatusCode)
		}
		origins = resp.Header.Values("Access-Control-Allow-Origin")
		return nil
	})
	return origins, err
}
