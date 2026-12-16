// On Windows and macOS, the ops metrics' export keeps trusting the platform's
// certificate store when SSL_CERT_FILE or SSL_CERT_DIR is set, instead of
// only the certificates they name, Go 1.27's default. A GODEBUG variable in
// the environment still overrides this.
//
//go:debug x509sslcertoverrideplatform=0

// Command kafka runs the prototypes' ingest service, by default on the
// loopback interface, with the Kafka sink: POST /v1/events, with each accepted
// event produced to the kafka profile's topic, which ClickHouse reads into
// telemetry.events. It takes its settings from KAFKA_* environment variables,
// and the ingest user's SCRAM password from the Kafka container, or from
// KAFKA_INGEST_PASSWORD when that's set (prototypes/README.md), and checks
// that Kafka answers before it listens. It writes nothing locally, so its
// -data flag, which Run parses for every sink, is unused.
//
// Stop it with Ctrl+C; it logs the run's totals as it stops. A second Ctrl+C
// quits at once, without waiting for requests in flight.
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
	"github.com/greenm0nk/telemetry/prototypes/kafka"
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
		getenv, err := secrets.NewFetcher("docker", ".", os.LookupEnv, logger).Getenv(ctx, os.Getenv, secrets.KafkaIngest)
		if err != nil {
			return nil, err
		}
		sink, err := kafka.Open(ctx, getenv)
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
