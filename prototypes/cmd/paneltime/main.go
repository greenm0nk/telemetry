// Command paneltime measures a provisioned Grafana dashboard's panel queries
// through Grafana's own query API, the same way for every prototype's store:
// for each panel, the rows its queries answer with and the median, shortest
// and longest round trip over a number of runs, after one warm-up. It prints a
// Markdown table, and fails if any panel answers with no rows, which is the
// check that every panel shows data.
//
// It signs in to Grafana on the loopback interface only, as viewer, with the
// password it fetches from the grafana container, or from
// GRAFANA_VIEWER_PASSWORD when that's set (prototypes/README.md), and sends
// every query with the session's cookie, never the password, so Grafana's
// password hashing stays out of the times.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/paneltime"
	"github.com/greenm0nk/telemetry/prototypes/secrets"
)

// requestTimeout bounds one panel's round trip.
const requestTimeout = 60 * time.Second

// defaultGrafana is the shared Grafana, by the one name it answers for:
// compose.yaml enforces its domain, so it redirects a request for 127.0.0.1,
// and the command follows no redirect.
const defaultGrafana = "http://localhost:3000"

// viewerUser is the Grafana user the command signs in as: the one whose
// password it fetches, so it never sends that password as another user's.
const viewerUser = "viewer"

// newClient returns the client the command queries Grafana with. Its
// requests carry the password when signing in, and the session's cookie
// after, so no proxy from the environment ever sees them, and it never
// follows a redirect, which could take them to another host.
func newClient() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	return &http.Client{
		Transport: transport,
		Timeout:   requestTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// options are the command's settings.
type options struct {
	dashboard string
	grafana   string
	password  string
	timeRange paneltime.TimeRange
	runs      int
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(os.Stdout, logger); err != nil {
		logger.Error("paneltime failed", "err", err)
		os.Exit(1)
	}
}

func run(stdout io.Writer, logger *slog.Logger) error {
	opts, err := parseOptions()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if opts.password, err = secrets.NewFetcher("docker", ".", os.LookupEnv, logger).Fetch(ctx, secrets.GrafanaViewer); err != nil {
		return err
	}
	results, err := measure(ctx, opts)
	if err != nil {
		return err
	}
	if err := paneltime.WriteTable(stdout, results); err != nil {
		return err
	}
	return requireRows(results)
}

// parseOptions parses the flags.
func parseOptions() (options, error) {
	var opts options
	flag.StringVar(&opts.dashboard, "dashboard", "", "the provisioned dashboard's JSON file")
	flag.StringVar(&opts.grafana, "grafana", defaultGrafana, "Grafana, on the loopback interface, signed in to as viewer, with the password from the grafana container or GRAFANA_VIEWER_PASSWORD")
	from := flag.String("from", "2026-11-01", "the time range's start, YYYY-MM-DD, in UTC")
	to := flag.String("to", "2026-11-08", "the time range's end, YYYY-MM-DD, in UTC")
	flag.IntVar(&opts.runs, "runs", 10, "timed runs of each panel's queries, after one warm-up")
	flag.Parse()

	if opts.dashboard == "" {
		return options{}, errors.New("-dashboard is required")
	}
	var err error
	if opts.timeRange.From, err = time.Parse(time.DateOnly, *from); err != nil {
		return options{}, fmt.Errorf("-from: %w", err)
	}
	if opts.timeRange.To, err = time.Parse(time.DateOnly, *to); err != nil {
		return options{}, fmt.Errorf("-to: %w", err)
	}
	return opts, nil
}

// measure measures each of the dashboard's panels in turn.
func measure(ctx context.Context, opts options) ([]paneltime.Result, error) {
	data, err := os.ReadFile(opts.dashboard) //nolint:gosec // G304: reading the file the operator names is this command's job.
	if err != nil {
		return nil, fmt.Errorf("read dashboard: %w", err)
	}
	panels, err := paneltime.ParseDashboard(data)
	if err != nil {
		return nil, err
	}
	if len(panels) == 0 {
		return nil, errors.New("the dashboard has no panels with queries")
	}
	grafana, err := paneltime.NewGrafana(newClient(), opts.grafana, viewerUser, opts.password)
	if err != nil {
		return nil, err
	}
	results := make([]paneltime.Result, 0, len(panels))
	for _, panel := range panels {
		result, err := grafana.Measure(ctx, panel, opts.timeRange, opts.runs)
		if err != nil {
			return nil, err
		}
		results = append(results, result)
	}
	return results, nil
}

// requireRows fails if any panel answered with no rows.
func requireRows(results []paneltime.Result) error {
	var empty []string
	for _, r := range results {
		if r.Rows == 0 {
			empty = append(empty, r.Title)
		}
	}
	if len(empty) > 0 {
		return fmt.Errorf("panels with no rows: %s", strings.Join(empty, ", "))
	}
	return nil
}
