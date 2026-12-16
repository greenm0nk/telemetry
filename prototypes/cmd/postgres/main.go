// On Windows and macOS, the ops metrics' export keeps trusting the platform's
// certificate store when SSL_CERT_FILE or SSL_CERT_DIR is set, instead of
// only the certificates they name, Go 1.27's default. A GODEBUG variable in
// the environment still overrides this.
//
//go:debug x509sslcertoverrideplatform=0

// Command postgres runs the prototypes' ingest service, by default on the
// loopback interface, with the Postgres sink: POST /v1/events, with accepted
// events written to the staging table of the Postgres that compose.yaml
// starts, or the one TELEMETRY_PG_ADDR names, as telemetry_writer, with the
// password it fetches from the Postgres container, or from
// TELEMETRY_PG_WRITER_PASSWORD when that's set (prototypes/README.md). It
// ignores -data. Stop it with Ctrl+C; it logs the run's totals as it stops. A
// second Ctrl+C quits at once, without waiting for requests in flight.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/greenm0nk/telemetry/prototypes/ingest"
	"github.com/greenm0nk/telemetry/prototypes/postgres"
	"github.com/greenm0nk/telemetry/prototypes/secrets"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(logger); err != nil {
		logger.Error("ingest failed", "err", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// After the first signal, the default handling returns, so a second one
	// quits at once instead of waiting for the drain.
	context.AfterFunc(ctx, stop)
	err := ingest.Run(ctx, os.Args[1:], logger, func(string) (ingest.SinkCloser, error) {
		getenv, err := secrets.NewFetcher("docker", ".", os.LookupEnv, logger).Getenv(ctx, os.Getenv, secrets.PostgresWriter)
		if err != nil {
			return nil, err
		}
		sink, err := postgres.Open(ctx, getenv)
		if err != nil {
			return nil, err
		}
		return sink, nil
	})
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	return err
}
