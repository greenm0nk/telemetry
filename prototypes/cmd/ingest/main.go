// On Windows and macOS, the ops metrics' export keeps trusting the platform's
// certificate store when SSL_CERT_FILE or SSL_CERT_DIR is set, instead of
// only the certificates they name, Go 1.27's default. A GODEBUG variable in
// the environment still overrides this.
//
//go:debug x509sslcertoverrideplatform=0

// Command ingest runs the prototypes' ingest service, by default on the
// loopback interface: POST /v1/events, with accepted events written to hour
// files. Stop it with Ctrl+C; it logs the run's totals as it stops. A second
// Ctrl+C quits at once, without waiting for requests in flight.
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
	err := ingest.Run(ctx, os.Args[1:], logger, func(dir string) (ingest.SinkCloser, error) {
		sink, err := ingest.OpenHourFiles(dir, logger)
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
