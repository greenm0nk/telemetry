package ingest_test

import (
	"context"
	"encoding/json"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
	"github.com/greenm0nk/telemetry/prototypes/generator"
	"github.com/greenm0nk/telemetry/prototypes/ingest"
)

// The generator's events, posted to the running service, land once each in
// the hour files; posting them all again, as clients retrying would, adds
// nothing.
func TestServeStoresEachGeneratedEventOnce(t *testing.T) {
	dir := t.TempDir()
	logger := slog.New(slog.DiscardHandler)
	sink, err := ingest.OpenHourFiles(dir, logger)
	if err != nil {
		t.Fatalf("OpenHourFiles: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	type outcome struct {
		totals ingest.Totals
		err    error
	}
	served := make(chan outcome, 1)
	go func() {
		totals, err := ingest.Serve(ctx, ln, sink, logger)
		served <- outcome{totals, err}
	}()

	url := "http://" + ln.Addr().String() + "/v1/events"
	cfg := generator.Config{Seed: 7, Installs: 200, Rate: generator.Typical, Start: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), Days: 1}
	first := postAll(t, cfg, url)
	again := postAll(t, cfg, url)
	// Acknowledged events are in the files while the service still runs.
	requireEachStoredOnce(t, dir, first.Events)
	cancel()
	out := <-served
	if out.err != nil {
		t.Fatalf("Serve: %v", out.err)
	}
	if err := sink.Close(); err != nil {
		t.Fatalf("close sink: %v", err)
	}

	if first.Events == 0 || first.Accepted != first.Events || first.Duplicates != 0 {
		t.Errorf("first run: %+v, want every event accepted", first)
	}
	if again.Accepted != 0 || again.Duplicates != first.Events {
		t.Errorf("second run: %+v, want all %d events dropped as duplicates", again, first.Events)
	}
	want := ingest.Totals{Batches: first.Batches + again.Batches, Accepted: first.Events, Duplicates: first.Events}
	if out.totals != want {
		t.Errorf("Serve totals = %+v, want %+v", out.totals, want)
	}
	requireEachStoredOnce(t, dir, first.Events)
}

// requireEachStoredOnce fails the test unless dir's hour files hold events
// distinct ids, each once.
func requireEachStoredOnce(t *testing.T, dir string, events int) {
	t.Helper()
	ids := storedIDs(t, dir)
	if len(ids) != events {
		t.Errorf("hour files hold %d events, want %d", len(ids), events)
	}
	for id, count := range ids {
		if count != 1 {
			t.Errorf("hour files hold event %s %d times, want once", id, count)
		}
	}
}

// postAll sends cfg's batches to url and returns the poster's totals.
func postAll(t *testing.T, cfg generator.Config, url string) generator.Totals {
	t.Helper()
	// No Timeout: load can slow a post past any fixed bound; go test's -timeout ends a hang.
	poster := generator.NewPoster(&http.Client{}, url)
	if err := generator.Generate(cfg, func(b envelope.Batch) error { return poster.Post(t.Context(), b) }); err != nil {
		t.Fatalf("Generate: %v", err)
	}
	return poster.Totals()
}

// storedIDs returns how many times each event id appears in dir's hour files.
func storedIDs(t *testing.T, dir string) map[string]int {
	t.Helper()
	fsys := os.DirFS(dir)
	names, err := fs.Glob(fsys, "events-*.ndjson")
	if err != nil || len(names) == 0 {
		t.Fatalf("hour files in %s: %v, %v; want at least one", dir, names, err)
	}
	ids := make(map[string]int)
	for _, name := range names {
		b, err := fs.ReadFile(fsys, name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		for line := range strings.Lines(string(b)) {
			ids[lineID(t, line)]++
		}
	}
	return ids
}

func lineID(t *testing.T, line string) string {
	t.Helper()
	var record struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal([]byte(line), &record); err != nil {
		t.Fatalf("decode line %q: %v", line, err)
	}
	return record.ID
}
