package ingest

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"path/filepath"
	"strconv"
	"time"
)

// loopback is the address the service listens on unless -listen names another,
// so by default the prototypes never expose it to the network.
const loopback = "127.0.0.1"

// beyondLoopbackWarning is logged when the service listens on an address that
// isn't loopback.
const beyondLoopbackWarning = "ingest listening beyond the loopback interface: anything that can reach it can send events"

// probeTimeout bounds a probe's dial. The service is on the same machine, so
// a healthy one answers far sooner.
const probeTimeout = 2 * time.Second

// SinkCloser is a sink that its command closes once the service has stopped.
type SinkCloser interface {
	Sink
	io.Closer
}

// Run is an ingest command from start to finish: it parses args (-listen,
// -port, -data, -ops-config and -probe), sets up ops metrics, opens the sink
// with open on the data directory, listens on -listen's address, loopback by
// default, and serves until ctx is done. Then it logs the run's totals, closes
// the sink, and sends the ops metrics' last values. Each prototype's command
// calls it with its own sink, so the service itself, ops metrics included, is
// shared, and with a ctx that only a signal ends: the last values report a run
// whose ctx is done by the time it returns as one a signal stopped. The ops
// metrics are exported over OTLP only when -ops-config names a config file,
// and then only as it says, whatever the OTEL_EXPORTER_OTLP_* variables say;
// prototypes/README.md has the details. Run then also sets two of the
// OpenTelemetry SDK's process-wide settings: its error handler, to one that
// logs the SDK's errors to logger as fixed text, and its logger, to one that
// logs only the SDK's Error-level messages, as fixed text too.
//
// With -probe, Run starts nothing: it returns nil if the service at -listen
// and -port accepts a connection, and an error if not.
//
// A build without the production tag logs first, on every Run but a probe,
// that it isn't a production build. With the ops metrics export on, a
// production build refuses to start with GODEBUG's debug output on, and any
// other build warns of it.
//
// Never change GODEBUG in-process, with os.Setenv or os.Unsetenv, before Run.
// net/http's HTTP/2 package reads it once, at init, and the production
// build's check reads it later, at Run, so a change in between makes the
// check judge a different value from the one HTTP/2 used.
func Run(ctx context.Context, args []string, logger *slog.Logger, open func(dataDir string) (SinkCloser, error)) error {
	return run(ctx, args, logger, open, opsDeps{})
}

// run is Run, with ops, what the ops metrics take from the command rather
// than the config. Its error is named so the deferred stop can read it.
func run(ctx context.Context, args []string, logger *slog.Logger, open func(dataDir string) (SinkCloser, error), ops opsDeps) (err error) {
	flags := flag.NewFlagSet("ingest", flag.ContinueOnError)
	addr := netip.MustParseAddr(loopback)
	// Not TextVar, which takes an empty value.
	flags.Func("listen", "IP `address` to listen on, "+loopback+" by default; on a non-loopback one, anything that can reach it can send events", func(s string) error {
		parsed, err := netip.ParseAddr(s)
		addr = parsed
		return err
	})
	port := flags.Int("port", 8080, "TCP port to listen on; 0 picks a free one")
	dataDir := flags.String("data", filepath.Join("prototypes", "data"), "directory for the sink's data")
	opsConfigPath := flags.String(opsConfigFlag, "", "JSON file of the ops metrics' export settings; without it, export is off")
	probe := flags.Bool("probe", false, "start nothing: exit 0 if the service at -listen and -port accepts a connection, 1 if not")
	parseErr := flags.Parse(args)
	if parseErr == nil && *probe {
		return probeService(ctx, addr, *port)
	}
	warnOfNonProductionBuild(logger)
	if parseErr != nil {
		return fmt.Errorf("parse flags: %w", parseErr)
	}
	metrics, err := startOpsMetrics(ctx, logger, *opsConfigPath, ops)
	if err != nil {
		return fmt.Errorf("start ops metrics: %w", err)
	}
	// Deferred, so the last values are sent however the run ends, and a
	// closure, so stop gets the error the run returns, set by then, and the
	// last values say how the run ended.
	defer func() { metrics.stop(ctx, logger, err) }()
	sink, err := open(*dataDir)
	if err != nil {
		return fmt.Errorf("open sink: %w", err)
	}
	ln, err := listen(addr, *port)
	if err != nil {
		return errors.Join(err, closeSink(sink))
	}
	logListening(logger, addr, boundPort(ln), *dataDir)
	totals, err := serve(ctx, ln, sink, logger, serveOptions{shutdownWait: shutdownTimeout, instruments: metrics.instruments})
	logger.Info("ingest stopped", "batches", totals.Batches, "accepted", totals.Accepted, "duplicates", totals.Duplicates)
	return errors.Join(err, closeSink(sink))
}

// closeSink closes sink, and marks its error, if it fails, as sink_close, for
// Run's stop to count in ingest.shutdown.errors.
func closeSink(sink io.Closer) error {
	if err := sink.Close(); err != nil {
		return countAs(kindSinkClose, err)
	}
	return nil
}

// probeService fails unless the service listening on port of addr accepts a
// connection within probeTimeout.
func probeService(ctx context.Context, addr netip.Addr, port int) error {
	dialer := net.Dialer{Timeout: probeTimeout}
	// Dialing 0.0.0.0 or :: reaches this machine, as net.Dial documents.
	conn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(addr.String(), strconv.Itoa(port)))
	if err != nil {
		return fmt.Errorf("probe: %w", err)
	}
	return conn.Close()
}

// listen listens on port of addr only; port 0 picks a free one.
func listen(addr netip.Addr, port int) (net.Listener, error) {
	network := "tcp"
	if addr.Is4() {
		// With "tcp", 0.0.0.0 would listen on every IPv6 address too.
		network = "tcp4"
	}
	ln, err := net.Listen(network, net.JoinHostPort(addr.String(), strconv.Itoa(port)))
	if err != nil {
		return nil, fmt.Errorf("listen: %w", err)
	}
	return ln, nil
}

// logListening logs that the service listens on port of addr, as a warning
// that names addr unless it's a loopback address.
func logListening(logger *slog.Logger, addr netip.Addr, port int, dataDir string) {
	if !addr.IsLoopback() {
		logger.Warn(beyondLoopbackWarning, "address", addr, "port", port, "data", dataDir)
		return
	}
	// The port, not the address: the client's address is the same loopback
	// address locally, and no log line may hold it.
	logger.Info("ingest listening on the loopback interface", "port", port, "data", dataDir)
}

// boundPort returns the TCP port ln listens on.
func boundPort(ln net.Listener) int {
	if addr, ok := ln.Addr().(*net.TCPAddr); ok {
		return addr.Port
	}
	return 0
}
