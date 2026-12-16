package generator

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
)

// fakeIngest answers each batch as if its first event were a duplicate,
// after checking the request is a gzip JSON batch.
func fakeIngest(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("Content-Encoding") != "gzip" {
			t.Errorf("request %s with Content-Encoding %q, want POST with gzip", r.Method, r.Header.Get("Content-Encoding"))
		}
		batch, err := decodeGzipBatch(r)
		if err != nil {
			t.Errorf("decode batch: %v", err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		result := envelope.Result{Accepted: len(batch.Events) - 1, Duplicates: 1}
		if err := json.NewEncoder(w).Encode(result); err != nil {
			t.Errorf("answer: %v", err)
		}
	}
}

func decodeGzipBatch(r *http.Request) (envelope.Batch, error) {
	var batch envelope.Batch
	zr, err := gzip.NewReader(r.Body)
	if err != nil {
		return batch, err
	}
	return batch, json.NewDecoder(zr).Decode(&batch)
}

func TestPosterSendsGzipJSONAndTotalsTheAnswers(t *testing.T) {
	srv := httptest.NewServer(fakeIngest(t))
	defer srv.Close()
	poster := NewPoster(srv.Client(), srv.URL)
	batches := collect(t, testConfig())[:2]
	for _, b := range batches {
		if err := poster.Post(t.Context(), b); err != nil {
			t.Fatalf("Post: %v", err)
		}
	}
	events := len(batches[0].Events) + len(batches[1].Events)
	want := Totals{Batches: 2, Events: events, Accepted: events - 2, Duplicates: 2}
	if got := poster.Totals(); got != want {
		t.Errorf("Totals() = %+v, want %+v", got, want)
	}
}

// The Poster reuses one compressor, so each batch must still arrive as its own
// whole gzip stream: read to the end, which checks the checksum, it holds that
// batch's JSON and nothing else.
func TestPosterSendsEachBatchAsAWholeGzipStream(t *testing.T) {
	received := make(chan []byte, 3)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		zr, err := gzip.NewReader(r.Body)
		if err != nil {
			t.Errorf("gzip header: %v", err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		body, err := io.ReadAll(zr)
		if err != nil {
			t.Errorf("gzip stream: %v", err)
		}
		received <- body
		if err := json.NewEncoder(w).Encode(envelope.Result{}); err != nil {
			t.Errorf("answer: %v", err)
		}
	}))
	defer srv.Close()
	poster := NewPoster(srv.Client(), srv.URL)
	for i, batch := range collect(t, testConfig())[:3] {
		if err := poster.Post(t.Context(), batch); err != nil {
			t.Fatalf("Post batch %d: %v", i, err)
		}
		want, err := json.Marshal(batch)
		if err != nil {
			t.Fatalf("encode batch %d: %v", i, err)
		}
		if got := <-received; !bytes.Equal(got, append(want, '\n')) {
			t.Errorf("batch %d arrived as %d bytes that differ from the %d sent", i, len(got), len(want)+1)
		}
	}
}

func TestPosterReportsTheServiceRejection(t *testing.T) {
	const msg = "events[0]: name: invalid event name: one segment"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, msg, http.StatusBadRequest)
	}))
	defer srv.Close()
	poster := NewPoster(srv.Client(), srv.URL)
	err := poster.Post(t.Context(), collect(t, testConfig())[0])
	if err == nil || !strings.Contains(err.Error(), "400 Bad Request: "+msg) {
		t.Errorf("Post = %v, want an error carrying the status and %q", err, msg)
	}
	if answer, ok := errors.AsType[*statusError](err); !ok || answer.code != http.StatusBadRequest {
		t.Errorf("Post = %#v, want a *statusError with code 400", err)
	}
	if got := poster.Totals(); got != (Totals{}) {
		t.Errorf("Totals() = %+v after a rejection, want none counted", got)
	}
	if want := map[int]int{http.StatusBadRequest: 1}; !maps.Equal(poster.failed, want) {
		t.Errorf("failed answers %v, want %v", poster.failed, want)
	}
}

// postUnencoded sends the same gzip body as Post, without the header that
// says so, and counts the service's 415 by its status.
func TestPosterCanLeaveOutTheContentEncoding(t *testing.T) {
	batch := collect(t, testConfig())[0]
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Values("Content-Encoding"); len(got) != 0 {
			t.Errorf("Content-Encoding %q, want none", got)
		}
		got, err := decodeGzipBatch(r)
		if err != nil {
			t.Errorf("body isn't a gzip batch: %v", err)
		}
		if len(got.Events) != len(batch.Events) {
			t.Errorf("body holds %d events, want the batch's %d", len(got.Events), len(batch.Events))
		}
		http.Error(w, "body must be sent with Content-Encoding: gzip", http.StatusUnsupportedMediaType)
	}))
	defer srv.Close()
	poster := NewPoster(srv.Client(), srv.URL)
	err := poster.postUnencoded(t.Context(), batch)
	if answer, ok := errors.AsType[*statusError](err); !ok || answer.code != http.StatusUnsupportedMediaType {
		t.Errorf("postUnencoded = %v, want a *statusError with code 415", err)
	}
	if want := map[int]int{http.StatusUnsupportedMediaType: 1}; !maps.Equal(poster.failed, want) {
		t.Errorf("failed answers %v, want %v", poster.failed, want)
	}
}
