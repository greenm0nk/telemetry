//go:build chtest

package clickhouse

import (
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/grafana/grafanatest"
	"github.com/greenm0nk/telemetry/prototypes/paneltime"
	"github.com/greenm0nk/telemetry/prototypes/secrets"
)

// The tests in this file run against the shared Grafana that compose.yaml's
// clickhouse profile starts beside ClickHouse, with the provisioned datasource
// and dashboards, as prototypes/README.md says.

// viewerGrafana returns a client of the shared Grafana signed in as viewer,
// with the password fetched from the grafana container, as someone opening a
// dashboard signs in, once Grafana has refused a query with no session.
func viewerGrafana(t *testing.T) *paneltime.Grafana {
	t.Helper()
	return grafanatest.SignIn(t, grafanatest.URL, grafanatest.Viewer, fetchSecret(t, secrets.GrafanaViewer))
}

// requirePanelsAnswer fails the test unless every panel with a query of
// file, a dashboard under prototypes/, answers through grafana over
// timeRange with a 200 and no query error.
func requirePanelsAnswer(t *testing.T, grafana *paneltime.Grafana, file string, timeRange paneltime.TimeRange) {
	t.Helper()
	panels, err := paneltime.ParseDashboard([]byte(prototypesFile(t, file)))
	if err != nil {
		t.Fatalf("read %s: %v", file, err)
	}
	if len(panels) == 0 {
		t.Fatalf("%s has no panels with queries", file)
	}
	for _, panel := range panels {
		if _, _, err := grafana.Query(t.Context(), panel, timeRange); err != nil {
			t.Errorf("through Grafana at %s: %v", grafanatest.URL, err)
		}
	}
}

// Every panel of the ClickHouse dashboard answers through Grafana's query
// API, as someone signed in as viewer opens it, over the generator's simulated
// week, which it links to, with a 200 and no query error. The plugin sets
// max_execution_time on each query, so a grafana_reader cap below what it
// sends would fail every panel with code 452, which no other test sees. Rows
// aren't required: the range may hold no demo app events, and the other tests
// write under other apps. Grafana refuses a query with no session, so the test
// signs in as viewer, with the password fetched from the grafana container.
func TestEveryPanelAnswersThroughGrafana(t *testing.T) {
	requirePanelsAnswer(t, viewerGrafana(t), dashboardFile, grafanatest.LinkedRange(t, readDashboard(t).Links))
}

// Every panel of the Kafka profile's pipeline dashboard answers through
// Grafana's query API as viewer, as TestEveryPanelAnswersThroughGrafana's
// do, over the range it opens with, ending now, under the clickhouse profile
// alone: with no Kafka table, ClickHouse's consumers' table is empty, and the
// dead letter queue's table is there, since 05-pipeline.sh made it, so each
// view answers, with no rows or with them.
func TestEveryPipelinePanelAnswersThroughGrafana(t *testing.T) {
	span := grafanatest.OpeningSpan(t, []byte(prototypesFile(t, pipelineDashboardFile)))
	now := time.Now()
	requirePanelsAnswer(t, viewerGrafana(t), pipelineDashboardFile, paneltime.TimeRange{From: now.Add(-span), To: now})
}
