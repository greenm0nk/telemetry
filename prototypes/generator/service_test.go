package generator_test

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
	"github.com/greenm0nk/telemetry/prototypes/generator"
	"github.com/greenm0nk/telemetry/prototypes/ingest"
)

// discard is a sink that stores nothing; no bad batch reaches it.
type discard struct{}

func (discard) Write(context.Context, []ingest.Record) error {
	return nil
}

// The ingest service itself refuses every bad batch: one with a bad name with
// a 400, and one without its encoding with a 415.
func TestTheServiceRefusesEveryBadBatch(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	served := make(chan error, 1)
	go func() {
		_, err := ingest.Serve(ctx, ln, discard{}, slog.New(slog.DiscardHandler))
		served <- err
	}()

	url := "http://" + ln.Addr().String() + "/v1/events"
	cfg := generator.Config{Seed: 1, Installs: 100, Rate: generator.Typical, Start: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), Days: 1}
	// No Timeout: load can slow a post past any fixed bound; go test's -timeout ends a hang.
	newPoster := func() *generator.Poster { return generator.NewPoster(&http.Client{}, url) }
	summary, err := generator.Send(ctx, cfg, generator.Traffic{Clients: 2, KeepGoing: true, BadShare: 1}, newPoster)
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	cancel()
	if err := <-served; err != nil {
		t.Fatalf("Serve: %v", err)
	}

	batches := 0
	if err := generator.Generate(cfg, func(envelope.Batch) error { batches++; return nil }); err != nil {
		t.Fatalf("Generate: %v", err)
	}
	refused400, refused415 := summary.Failed[http.StatusBadRequest], summary.Failed[http.StatusUnsupportedMediaType]
	if summary.Totals != (generator.Totals{}) || len(summary.Failed) != 2 || refused400 == 0 || refused415 == 0 || refused400+refused415 != batches {
		t.Errorf("summary %+v, want all %d batches refused, with both 400 and 415, and none other", summary, batches)
	}
}
