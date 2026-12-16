package ingest

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
)

// testNow is the tests' clock, so stored records can be checked exactly.
func testNow() time.Time {
	return time.Date(2026, 11, 12, 13, 14, 15, 0, time.UTC)
}

func discardLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

// memorySink keeps what it's given, or fails with failWith, and counts the
// calls to Write. Only the writer goroutine calls Write. Tests read the sink
// and set failWith only between requests: the writer's answer orders those
// after its own accesses.
type memorySink struct {
	records  []Record
	writes   int
	failWith error
}

func (s *memorySink) Write(_ context.Context, records []Record) error {
	s.writes++
	if s.failWith != nil {
		return s.failWith
	}
	s.records = append(s.records, records...)
	return nil
}

// startWriter starts a writer on sink, logging to logger, that runs until
// stop is called or the test ends.
func startWriter(t *testing.T, sink Sink, logger *slog.Logger) (w *writer, stop func()) {
	t.Helper()
	w = newWriter(sink, logger, unmeasured().writes, newServiceState(time.Now))
	return w, runWriter(t, w)
}

// runWriter runs w until stop is called or the test ends.
func runWriter(t *testing.T, w *writer) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	go w.run(ctx)
	stop = func() {
		cancel()
		<-w.done
	}
	t.Cleanup(stop)
	return stop
}

// newTestHandler returns a handler on sink, it and its writer logging to
// logger, whose writer runs until stop is called or the test ends.
func newTestHandler(t *testing.T, sink Sink, logger *slog.Logger) (h *handler, stop func()) {
	t.Helper()
	w, stop := startWriter(t, sink, logger)
	return &handler{writer: w, now: testNow, registry: prototypeRegistry(), logger: logger}, stop
}

// testEvent returns a valid event called name whose id is made from n, so
// events with the same n share an id.
func testEvent(name string, n uint16) envelope.Event {
	day := time.Date(2026, 11, 12, 0, 0, 0, 0, time.UTC)
	var random [10]byte
	binary.BigEndian.PutUint16(random[8:], n)
	return envelope.Event{
		ID:            envelope.NewEventID(day, random).String(),
		Name:          name,
		SchemaVersion: 1,
		EventTime:     day,
		Category:      "essential",
		SampleRate:    1,
	}
}

// testBatch returns a valid batch holding events.
func testBatch(events ...envelope.Event) envelope.Batch {
	return envelope.Batch{
		Header: envelope.Header{
			EnvelopeVersion: envelope.Version,
			App:             "demo",
			AppVersion:      "1.3.0",
			Build:           "130",
			Env:             "prod",
			Platform:        "android",
			OSMajor:         15,
			DeviceTier:      "mid",
			NetworkType:     "wifi",
			Tenant:          "0",
			Subject:         envelope.Subject{Mode: "none"},
			Consent:         envelope.Consent{PolicyVersion: 1, Categories: []string{"essential"}},
			SentAt:          time.Date(2026, 11, 13, 0, 0, 0, 0, time.UTC),
			SDKVersion:      "0.1.0",
		},
		Events: events,
	}
}

// numberedEvents returns count valid events with distinct ids.
func numberedEvents(count uint16) []envelope.Event {
	events := make([]envelope.Event, 0, count)
	for n := range count {
		events = append(events, testEvent("task_completed", n))
	}
	return events
}

func jsonOf(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("encode %T: %v", v, err)
	}
	return b
}

// gzipped returns body compressed with gzip.
func gzipped(t *testing.T, body []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(body); err != nil {
		t.Fatalf("compress body: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("compress body: %v", err)
	}
	return buf.Bytes()
}

// newPost returns POST /v1/events with body, declared gzip-encoded, sent to
// the loopback address.
func newPost(body []byte) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/v1/events", bytes.NewReader(body))
	req.Host = "127.0.0.1:8080"
	req.Header.Set("Content-Encoding", "gzip")
	return req
}

// post sends body to h as POST /v1/events.
func post(h http.Handler, body []byte) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, newPost(body))
	return rec
}

// postBatch sends batch to h as gzip JSON and returns the answer, failing the
// test unless it's a 200.
func postBatch(t *testing.T, h http.Handler, batch envelope.Batch) envelope.Result {
	t.Helper()
	rec := post(h, gzipped(t, jsonOf(t, batch)))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST batch: status %d, body %q, want 200", rec.Code, rec.Body)
	}
	var result envelope.Result
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode answer %q: %v", rec.Body, err)
	}
	return result
}

func TestHandlerStoresABatch(t *testing.T) {
	sink := &memorySink{}
	h, _ := newTestHandler(t, sink, discardLogger())
	batch := testBatch(testEvent("task_completed", 1), testEvent("alert_raised", 2))
	if got, want := postBatch(t, h, batch), (envelope.Result{Accepted: 2}); got != want {
		t.Errorf("POST batch = %+v, want %+v", got, want)
	}
	if len(sink.records) != len(batch.Events) {
		t.Fatalf("sink holds %d records, want %d", len(sink.records), len(batch.Events))
	}
	for i, record := range sink.records {
		if record.ID != batch.Events[i].ID || record.Name != batch.Events[i].Name {
			t.Errorf("record %d is %s %s, want %s %s", i, record.ID, record.Name, batch.Events[i].ID, batch.Events[i].Name)
		}
		if record.App != batch.App || record.AppVersion != batch.AppVersion {
			t.Errorf("record %d has app %s %s, want the batch's %s %s", i, record.App, record.AppVersion, batch.App, batch.AppVersion)
		}
		if !record.IngestedAt.Equal(testNow()) {
			t.Errorf("record %d has ingested_at %v, want %v", i, record.IngestedAt, testNow())
		}
	}
}

func TestHandlerStoresEachEventOnce(t *testing.T) {
	a, b, c := testEvent("task_completed", 1), testEvent("task_completed", 2), testEvent("task_completed", 3)
	aRenamed := a
	aRenamed.Name = "alert_raised"
	tests := []struct {
		desc    string
		batches []envelope.Batch
		// want is the answer to each batch in turn.
		want []envelope.Result
		// wantStored is how many records the sink ends with.
		wantStored int
	}{
		{"re-sent batch", []envelope.Batch{testBatch(a, b), testBatch(a, b)},
			[]envelope.Result{{Accepted: 2}, {Duplicates: 2}}, 2},
		{"repeat within a batch", []envelope.Batch{testBatch(a, a, b)},
			[]envelope.Result{{Accepted: 2, Duplicates: 1}}, 2},
		{"overlapping batches", []envelope.Batch{testBatch(a, b), testBatch(b, c)},
			[]envelope.Result{{Accepted: 2}, {Accepted: 1, Duplicates: 1}}, 3},
		{"same id, other fields changed", []envelope.Batch{testBatch(a), testBatch(aRenamed)},
			[]envelope.Result{{Accepted: 1}, {Duplicates: 1}}, 1},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			sink := &memorySink{}
			h, _ := newTestHandler(t, sink, discardLogger())
			for i, batch := range tt.batches {
				if got := postBatch(t, h, batch); got != tt.want[i] {
					t.Errorf("POST batch %d = %+v, want %+v", i, got, tt.want[i])
				}
			}
			if len(sink.records) != tt.wantStored {
				t.Errorf("sink holds %d records, want %d", len(sink.records), tt.wantStored)
			}
		})
	}
}

func TestHandlerStoresEachEventOnceUnderConcurrentRetries(t *testing.T) {
	const clients = 16
	sink := &memorySink{}
	h, stop := newTestHandler(t, sink, discardLogger())
	batch := testBatch(numberedEvents(3)...)
	body := gzipped(t, jsonOf(t, batch))
	results := make(chan envelope.Result, clients)
	var wg sync.WaitGroup
	for range clients {
		wg.Go(func() {
			rec := post(h, body)
			var result envelope.Result
			if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
				t.Errorf("status %d, answer %q: %v", rec.Code, rec.Body, err)
			}
			results <- result
		})
	}
	wg.Wait()
	close(results)
	var total envelope.Result
	for r := range results {
		total.Accepted += r.Accepted
		total.Duplicates += r.Duplicates
	}
	want := envelope.Result{Accepted: len(batch.Events), Duplicates: (clients - 1) * len(batch.Events)}
	if total != want {
		t.Errorf("answers to %d copies of a batch add up to %+v, want %+v", clients, total, want)
	}
	stop()
	if len(sink.records) != len(batch.Events) {
		t.Errorf("sink holds %d records, want %d", len(sink.records), len(batch.Events))
	}
}

func TestHandlerStoresARetryAfterTheSinkFails(t *testing.T) {
	sink := &memorySink{failWith: errors.New("disk full")}
	h, _ := newTestHandler(t, sink, discardLogger())
	batch := testBatch(numberedEvents(2)...)
	if rec := post(h, gzipped(t, jsonOf(t, batch))); rec.Code != http.StatusInternalServerError {
		t.Fatalf("POST batch with the sink failing: status %d, want 500", rec.Code)
	}
	sink.failWith = nil
	// The failed batch's ids were forgotten, so the retry stores it.
	if got, want := postBatch(t, h, batch), (envelope.Result{Accepted: 2}); got != want {
		t.Errorf("POST retried batch = %+v, want %+v", got, want)
	}
}

// A failed write forgets only the ids that batch was storing for the first
// time, so a retry stores those and still drops the one stored before.
func TestHandlerRetryAfterTheSinkFailsStoresOnlyWhatIsNew(t *testing.T) {
	sink := &memorySink{}
	h, _ := newTestHandler(t, sink, discardLogger())
	a, b := testEvent("task_completed", 1), testEvent("task_completed", 2)
	postBatch(t, h, testBatch(a))
	sink.failWith = errors.New("disk full")
	if rec := post(h, gzipped(t, jsonOf(t, testBatch(a, b)))); rec.Code != http.StatusInternalServerError {
		t.Fatalf("POST batch with the sink failing: status %d, want 500", rec.Code)
	}
	sink.failWith = nil
	if got, want := postBatch(t, h, testBatch(a, b)), (envelope.Result{Accepted: 1, Duplicates: 1}); got != want {
		t.Errorf("POST retried batch = %+v, want %+v", got, want)
	}
	stored := make(map[string]int)
	for _, record := range sink.records {
		stored[record.ID]++
	}
	if want := map[string]int{a.ID: 1, b.ID: 1}; !maps.Equal(stored, want) {
		t.Errorf("sink holds ids %v, want each once: %v", stored, want)
	}
}

func TestHandlerAnswers500AfterTheWriterStops(t *testing.T) {
	h, stop := newTestHandler(t, &memorySink{}, discardLogger())
	stop()
	if rec := post(h, gzipped(t, jsonOf(t, testBatch(testEvent("task_completed", 1))))); rec.Code != http.StatusInternalServerError {
		t.Errorf("POST batch after the writer stopped: status %d, want 500", rec.Code)
	}
}

func TestHandlerRejectsBatchesThatBreakTheContract(t *testing.T) {
	valid := testEvent("task_completed", 1)
	version2 := testBatch(valid)
	version2.EnvelopeVersion = 2
	noVersion := testBatch(valid)
	noVersion.EnvelopeVersion = 0
	uuidV4 := testEvent("task_completed", 2)
	uuidV4.ID = "017f22e2-79b0-4cc3-98c4-dc0c0c07398f"
	tests := []struct {
		desc string
		// body is gzipped before it's sent.
		body []byte
		// wantInMsg names the rule that should have rejected it.
		wantInMsg string
	}{
		{"invalid name", jsonOf(t, testBatch(valid, testEvent("Task_completed", 2))),
			"events[1]: name: invalid event name: segment 1: starts with 'T'"},
		{"one-segment name", jsonOf(t, testBatch(testEvent("task", 1))), "events[0]: name: invalid event name: one segment"},
		{"envelope version newer than read", jsonOf(t, version2), "envelope_version 2 is newer than this service reads (up to 1)"},
		{"envelope version older than the minimum", jsonOf(t, noVersion), "envelope_version 0 is older than the minimum, 1"},
		{"UUID version 4 id", jsonOf(t, testBatch(uuidV4)), "events[0]: id: invalid event id: UUID version 4"},
		{"not JSON", []byte("task_completed"), "batch: invalid character"},
		{"empty", nil, "batch: unexpected EOF"},
		{"cut short", []byte(`{"envelope_version":1`), "batch: unexpected end of JSON input"},
		{"array, not an object", []byte(`[]`), "batch: found '[', want '{'"},
		{"events not an array", []byte(`{"events":"task_completed"}`), "events: found a string, want '['"},
		{"events null", []byte(`{"events":null}`), "events: found null, want '['"},
		{"event not an object", []byte(`{"events":[1]}`), "events[0]: wrong type, want envelope.Event"},
		{"header field of the wrong type", []byte(`{"envelope_version":"1","events":[]}`), "batch header: envelope_version: wrong type, want int"},
		// Stored as U+FFFD, it would take three bytes for one.
		{"header value not UTF-8", []byte("{\"envelope_version\":1,\"app\":\"\xff\",\"events\":[]}"),
			"batch header: a member's value isn't valid UTF-8"},
		{"two batches in one body", append(jsonOf(t, testBatch(valid)), jsonOf(t, testBatch(valid))...), "data after the batch"},
		{"no events member", []byte(`{"envelope_version":1}`), "events: missing"},
		{"events under another name", []byte(`{"envelope_version":1,"evnts":[]}`), "events: missing"},
		{"two events members", fmt.Appendf(nil, `{"envelope_version":1,"events":[%s],"Events":[]}`, jsonOf(t, valid)),
			"events: more than one member"},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			requireRejected(t, gzipped(t, tt.body), http.StatusBadRequest, tt.wantInMsg)
		})
	}
}

// JSON doesn't fix the order of an object's members, so the header may come
// after the events, and the events member's name is matched without regard to
// case, as the header's are.
func TestHandlerReadsTheBatchInAnyMemberOrder(t *testing.T) {
	event := string(jsonOf(t, testEvent("task_completed", 1)))
	tests := []struct {
		desc string
		body string
	}{
		{"header after the events", `{"events":[` + event + `],"envelope_version":1,"app":"x"}`},
		{"events capitalized", `{"envelope_version":1,"app":"x","Events":[` + event + `]}`},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			sink := &memorySink{}
			h, _ := newTestHandler(t, sink, discardLogger())
			rec := post(h, gzipped(t, []byte(tt.body)))
			if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `{"accepted":1,"duplicates":0}`) {
				t.Fatalf("POST: status %d, body %q, want 200 with one accepted", rec.Code, rec.Body)
			}
			if len(sink.records) != 1 || sink.records[0].App != "x" {
				t.Errorf("sink holds %+v, want one record with app x", sink.records)
			}
		})
	}
}

func TestHandlerRejectsABodyThatIsNotGzip(t *testing.T) {
	requireRejected(t, jsonOf(t, testBatch(testEvent("task_completed", 1))), http.StatusBadRequest, "body isn't gzip")
}

// Re-sending an empty body can't help, so it's a 400, not the 408 that has the
// client retry.
func TestHandlerRejectsAnEmptyBody(t *testing.T) {
	req := newPost(nil)
	req.Body = http.NoBody
	requireRequestRejected(t, req, http.StatusBadRequest, "body is empty, want a gzip batch")
}

// The gzip trailer's checksum is checked, because the body is read to its end.
// A corrupt body is the sender's to fix, so it's a 400, not a 408.
func TestHandlerRejectsDamagedGzip(t *testing.T) {
	valid := jsonOf(t, testBatch(testEvent("task_completed", 1)))
	flipped := gzipped(t, valid)
	flipped[len(flipped)-8] ^= 0xff // the first byte of the CRC-32 trailer
	whole := gzipped(t, valid)
	// A gzip header, then a deflate block whose first byte, 0x07, marks it the
	// final block and of type 3, which is reserved.
	reservedDeflateBlock := []byte{0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 0xff, 0x07}
	tests := []struct {
		desc      string
		body      []byte
		wantInMsg string
	}{
		{"checksum byte flipped", flipped, "checksum"},
		{"cut before the trailer", whole[:len(whole)-8], "unexpected EOF"},
		{"data after the batch", gzipped(t, append(valid, " x"...)), "after the batch"},
		{"deflate block of the reserved type", reservedDeflateBlock, "flate: corrupt input"},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			requireRejected(t, tt.body, http.StatusBadRequest, tt.wantInMsg)
		})
	}
}

// A browser's no-cors POST can't set Content-Encoding, so requiring it keeps
// cross-origin writes out.
func TestHandlerRequiresGzipEncoding(t *testing.T) {
	body := gzipped(t, jsonOf(t, testBatch(testEvent("task_completed", 1))))
	for _, encoding := range []string{"", "identity", "br"} {
		t.Run("Content-Encoding "+encoding, func(t *testing.T) {
			sink := &memorySink{}
			h, stop := newTestHandler(t, sink, discardLogger())
			req := newPost(body)
			req.Header.Set("Content-Encoding", encoding)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnsupportedMediaType || !strings.Contains(rec.Body.String(), "Content-Encoding: gzip") {
				t.Errorf("POST: status %d, body %q, want 415 naming Content-Encoding: gzip", rec.Code, rec.Body)
			}
			if got := rec.Header().Get("Accept-Encoding"); got != "gzip" {
				t.Errorf("POST: Accept-Encoding %q, want gzip", got)
			}
			stop()
			if len(sink.records) != 0 {
				t.Errorf("sink holds %d records, want 0", len(sink.records))
			}
		})
	}
}

// A decoder's error can quote the body, here a 10,000-digit number in an
// event; the message sent back and logged names its member instead, and stays
// small.
func TestHandlerBoundsRejectionMessages(t *testing.T) {
	body := []byte(`{"envelope_version":1,"events":[{"schema_version":` + strings.Repeat("9", 10_000) + `}]}`)
	rec := requireRejected(t, gzipped(t, body), http.StatusBadRequest, "events[0]: schema_version: wrong type, want int")
	if limit := maxMessageBytes + len("...\n"); rec.Body.Len() > limit {
		t.Errorf("rejection is %d bytes, want at most %d", rec.Body.Len(), limit)
	}
	if strings.Contains(rec.Body.String(), "99") {
		t.Errorf("rejection %q quotes the number", rec.Body)
	}
}

// A number too large for a float64 where the batch's structure is read is
// named only as a number, in the answer and the log: the decoder's error for
// it would quote it.
func TestHandlerDoesNotQuoteANumberTooLargeForAFloat(t *testing.T) {
	tests := []struct {
		desc      string
		body      []byte
		wantInMsg string
	}{
		{"as the batch", []byte(`1e999`), "batch: found a number, want '{'"},
		{"as the events", []byte(`{"events":1e999}`), "events: found a number, want '['"},
		{"after the batch", append(jsonOf(t, testBatch(testEvent("task_completed", 1))), " 1e999"...),
			"data after the batch, want one JSON object"},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			var logs bytes.Buffer
			h, _ := newTestHandler(t, &memorySink{}, slog.New(slog.NewTextHandler(&logs, nil)))
			rec := post(h, gzipped(t, tt.body))
			if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), tt.wantInMsg) {
				t.Errorf("POST: status %d, body %q, want %d containing %q", rec.Code, rec.Body, http.StatusBadRequest, tt.wantInMsg)
			}
			if !strings.Contains(logs.String(), `msg="batch rejected"`) {
				t.Fatalf("logs %q, want the rejection logged", logs.String())
			}
			for name, out := range map[string]string{"answer": rec.Body.String(), "logs": logs.String()} {
				if strings.Contains(out, "1e999") {
					t.Errorf("%s hold the number:\n%s", name, out)
				}
			}
		})
	}
}

// A rejection's message is cut to maxMessageBytes, whatever error it's from.
func TestRejectionCutsALongMessage(t *testing.T) {
	long := contentError(strings.Repeat("x", 2*maxMessageBytes))
	if status, msg := rejection(long); status != http.StatusBadRequest || msg != string(long[:maxMessageBytes])+"..." {
		t.Errorf("rejection of a %d-byte message = %d, %d bytes; want %d, cut to %d bytes and an ellipsis",
			len(long), status, len(msg), http.StatusBadRequest, maxMessageBytes)
	}
}

// An error not known to come from the content, such as net/http's for a
// broken chunked body, is a 408 whose text isn't repeated: it may hold the
// client's address.
func TestRejectionWithholdsAnUnknownErrorsText(t *testing.T) {
	err := errors.New("malformed chunked encoding")
	status, msg := rejection(err)
	if status != http.StatusRequestTimeout || msg != bodyNotReceived {
		t.Errorf("rejection(%q) = %d %q, want %d %q", err, status, msg, http.StatusRequestTimeout, bodyNotReceived)
	}
	if strings.Contains(msg, "chunked") {
		t.Errorf("rejection(%q) repeats the error's text: %q", err, msg)
	}
}

// deadlineRecorder is a ResponseRecorder that keeps the write deadline set on
// it, as a connection's writer would apply it, or fails with failWith.
type deadlineRecorder struct {
	*httptest.ResponseRecorder
	deadline time.Time
	failWith error
}

func (r *deadlineRecorder) SetWriteDeadline(deadline time.Time) error {
	if r.failWith != nil {
		return r.failWith
	}
	r.deadline = deadline
	return nil
}

// A rejection sets a write deadline of its own, rejectionWriteTimeout from
// when it's made, so a body that stalled until the read deadline still gets
// its answer. The ops metrics' statusWriter, which the service wraps every
// ResponseWriter in, passes it through.
func TestRejectSetsItsOwnWriteDeadline(t *testing.T) {
	tests := []struct {
		desc string
		wrap func(*deadlineRecorder) http.ResponseWriter
	}{
		{"directly", func(rec *deadlineRecorder) http.ResponseWriter { return rec }},
		{"through statusWriter", func(rec *deadlineRecorder) http.ResponseWriter {
			return &statusWriter{ResponseWriter: rec}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			h := &handler{logger: discardLogger()}
			rec := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
			before := time.Now()
			h.reject(tt.wrap(rec), errors.New("read timed out"))
			after := time.Now()
			if rec.Code != http.StatusRequestTimeout {
				t.Errorf("reject: status %d, want %d", rec.Code, http.StatusRequestTimeout)
			}
			earliest, latest := before.Add(rejectionWriteTimeout), after.Add(rejectionWriteTimeout)
			if rec.deadline.Before(earliest) || rec.deadline.After(latest) {
				t.Errorf("reject set the write deadline %v, want between %v and %v", rec.deadline, earliest, latest)
			}
		})
	}
}

// A rejection whose write deadline can't be set is still sent, and logged
// without the error's text, which for a connection names both ends. A writer
// without deadlines, such as a test's recorder, has none to miss, so it's no
// cause for a warning.
func TestRejectWarnsWithoutTheErrorWhenItsWriteDeadlineIsNotSet(t *testing.T) {
	closedConn := errors.New("set tcp 127.0.0.1:8080: use of closed network connection")
	tests := []struct {
		desc     string
		writer   func(*httptest.ResponseRecorder) http.ResponseWriter
		wantWarn bool
	}{
		{"deadline fails", func(rec *httptest.ResponseRecorder) http.ResponseWriter {
			return &deadlineRecorder{ResponseRecorder: rec, failWith: closedConn}
		}, true},
		{"writer without deadlines", func(rec *httptest.ResponseRecorder) http.ResponseWriter {
			return rec
		}, false},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			var logs bytes.Buffer
			h := &handler{logger: slog.New(slog.NewTextHandler(&logs, nil))}
			rec := httptest.NewRecorder()
			h.reject(tt.writer(rec), errors.New("read timed out"))
			if rec.Code != http.StatusRequestTimeout {
				t.Errorf("reject: status %d, want %d", rec.Code, http.StatusRequestTimeout)
			}
			if warned := strings.Contains(logs.String(), "rejection's write deadline not set"); warned != tt.wantWarn {
				t.Errorf("logs %q, want the deadline warning: %t", logs.String(), tt.wantWarn)
			}
			if strings.Contains(logs.String(), "127.0.0.1") {
				t.Errorf("logs hold the connection's address:\n%s", logs.String())
			}
		})
	}
}

func TestHandlerEnforcesLimits(t *testing.T) {
	tests := []struct {
		desc       string
		body       func(t *testing.T) []byte
		wantStatus int
		wantInMsg  string
	}{
		{"events at the limit", func(t *testing.T) []byte {
			return gzipped(t, jsonOf(t, testBatch(numberedEvents(maxEvents)...)))
		}, http.StatusOK, `"accepted":1000`},
		{"one event over the limit", func(t *testing.T) []byte {
			return gzipped(t, jsonOf(t, testBatch(numberedEvents(maxEvents+1)...)))
		}, http.StatusRequestEntityTooLarge, "too many events: more than 1000 in one batch"},
		{"decompressed body over the limit", func(t *testing.T) []byte {
			return gzipped(t, []byte(`{"app":"x"`+strings.Repeat(" ", maxJSONBytes)+`}`))
		}, http.StatusRequestEntityTooLarge, fmt.Sprintf("over the %d-byte limit", maxJSONBytes)},
		{"gzip body over the limit", incompressibleBody, http.StatusRequestEntityTooLarge, fmt.Sprintf("over the %d-byte limit", maxBodyBytes)},
		// The decoder reports the stray comma, not the limit it would reach.
		{"events at the limit and a trailing comma", func(t *testing.T) []byte {
			full := jsonOf(t, testBatch(numberedEvents(maxEvents)...))
			return gzipped(t, append(full[:len(full)-len("]}")], ",]}"...))
		}, http.StatusBadRequest, "events[1000]: invalid character"},
		{"header at the limit", func(t *testing.T) []byte {
			return headerOfSize(t, maxHeaderBytes)
		}, http.StatusOK, `"accepted":1`},
		{"header one byte over the limit", func(t *testing.T) []byte {
			return headerOfSize(t, maxHeaderBytes+1)
		}, http.StatusRequestEntityTooLarge, fmt.Sprintf("batch header too large: over %d bytes", maxHeaderBytes)},
		// About 3 KiB as sent, but U+2028 is stored escaped, twice the size.
		{"header over the limit once stored", func(t *testing.T) []byte {
			return headerWithApp(t, strings.Repeat(lineSeparator, 1000))
		}, http.StatusRequestEntityTooLarge, fmt.Sprintf("batch header too large: over %d bytes", maxHeaderBytes)},
		// U+2029 is stored escaped too: three bytes as sent, six stored.
		{"header of U+2029 at the limit once stored", func(t *testing.T) []byte {
			return paragraphSeparatorHeader(t, maxHeaderBytes)
		}, http.StatusOK, `"accepted":1`},
		// About 2 KiB as sent.
		{"header of U+2029 one character over the limit once stored", func(t *testing.T) []byte {
			return paragraphSeparatorHeader(t, maxHeaderBytes+escapedSeparatorBytes)
		}, http.StatusRequestEntityTooLarge, fmt.Sprintf("batch header too large: over %d bytes", maxHeaderBytes)},
		{"props at the limit", func(t *testing.T) []byte {
			return propsOfSize(t, maxPropsBytes)
		}, http.StatusOK, `"accepted":1`},
		{"props one byte over the limit", func(t *testing.T) []byte {
			return propsOfSize(t, maxPropsBytes+1)
		}, http.StatusBadRequest, fmt.Sprintf("events[0]: props: over %d bytes", maxPropsBytes)},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			h, _ := newTestHandler(t, &memorySink{}, discardLogger())
			rec := post(h, tt.body(t))
			if rec.Code != tt.wantStatus || !strings.Contains(rec.Body.String(), tt.wantInMsg) {
				t.Errorf("POST: status %d, body %q, want %d containing %q", rec.Code, rec.Body, tt.wantStatus, tt.wantInMsg)
			}
		})
	}
}

// headerWithApp returns a gzip batch of one valid event whose header holds
// envelope_version 1 and app, sent as it is. As stored, those members come to
// headerBesidesApp bytes and app's own size.
func headerWithApp(t *testing.T, app string) []byte {
	t.Helper()
	event := jsonOf(t, testEvent("task_completed", 1))
	return gzipped(t, fmt.Appendf(nil, `{"envelope_version":1,"app":"%s","events":[%s]}`, app, event))
}

// headerBesidesApp is the size of headerWithApp's header members besides
// app's value: "envelope_version" and 1 are 17 bytes; "app" and its value's
// quotes, 5.
const headerBesidesApp = 17 + 5

// escapedSeparatorBytes is the stored size of U+2028 or U+2029: escaped as a
// backslash, u and four hex digits.
const escapedSeparatorBytes = 6

// headerOfSize returns a gzip batch of one valid event whose header's members,
// names and values together, come to size bytes.
func headerOfSize(t *testing.T, size int) []byte {
	t.Helper()
	return headerWithApp(t, strings.Repeat("x", size-headerBesidesApp))
}

// paragraphSeparatorHeader returns a gzip batch of one valid event whose
// header's members come to size bytes as stored, with app all U+2029.
func paragraphSeparatorHeader(t *testing.T, size int) []byte {
	t.Helper()
	n, rest := (size-headerBesidesApp)/escapedSeparatorBytes, (size-headerBesidesApp)%escapedSeparatorBytes
	if rest != 0 {
		t.Fatalf("a header of U+2029 can't come to %d bytes: %d more than a whole number of them", size, rest)
	}
	return headerWithApp(t, strings.Repeat(paragraphSeparator, n))
}

// propsOfSize returns a gzip batch of one crash_reported event whose props,
// valid but padded with spaces, come to size bytes as sent.
func propsOfSize(t *testing.T, size int) []byte {
	t.Helper()
	const props = `{"kind":"crash"}`
	padded := props[:len(props)-1] + strings.Repeat(" ", size-len(props)) + "}"
	batch := jsonOf(t, testBatch(withProps(testEvent("crash_reported", 1), props)))
	return gzipped(t, replaced(t, batch, `"props":`+props, `"props":`+padded))
}

// incompressibleBody returns a gzip body over maxBodyBytes whose JSON is
// valid as far as the limit and under maxJSONBytes, so only the gzip limit
// can stop it.
func incompressibleBody(t *testing.T) []byte {
	t.Helper()
	random := make([]byte, maxBodyBytes*2)
	if _, err := rand.Read(random); err != nil {
		t.Fatalf("random bytes: %v", err)
	}
	return gzipped(t, []byte(`{"app":"`+base64.StdEncoding.EncodeToString(random)+`","events":[]}`))
}

// requireRejected posts body to a fresh handler and fails the test unless the
// answer is status with a message containing wantInMsg, and nothing was
// stored.
func requireRejected(t *testing.T, body []byte, status int, wantInMsg string) *httptest.ResponseRecorder {
	t.Helper()
	return requireRequestRejected(t, newPost(body), status, wantInMsg)
}

// requireRequestRejected is requireRejected for a request built by the test.
func requireRequestRejected(t *testing.T, req *http.Request, status int, wantInMsg string) *httptest.ResponseRecorder {
	t.Helper()
	sink := &memorySink{}
	h, stop := newTestHandler(t, sink, discardLogger())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != status {
		t.Errorf("POST: status %d, want %d", rec.Code, status)
	}
	if !strings.Contains(rec.Body.String(), wantInMsg) {
		t.Errorf("POST: body %q, want it to contain %q", rec.Body, wantInMsg)
	}
	stop()
	if len(sink.records) != 0 {
		t.Errorf("sink holds %d records after a rejected batch, want 0", len(sink.records))
	}
	return rec
}

// The client's address, whether from the connection, a forwarding header or a
// field the contract doesn't have, must reach no file and no log line, on any
// path: stored, rejected, or unreadable.
func TestHandlerKeepsTheClientAddressOutOfFilesAndLogs(t *testing.T) {
	const remoteIP, forwardedIP, bodyIP = "192.0.2.1", "198.51.100.7", "203.0.113.9"
	dir := t.TempDir()
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	sink, err := OpenHourFiles(dir, logger)
	if err != nil {
		t.Fatalf("OpenHourFiles: %v", err)
	}
	h, stop := newTestHandler(t, sink, logger)

	withAddress := fmt.Sprintf(`{"envelope_version":1,"app":"demo","ip":%q,"events":[{"id":%q,"name":"task_completed","sample_rate":1,"client_ip":%q}]}`,
		bodyIP, testEvent("task_completed", 1).ID, bodyIP)
	bodies := []struct {
		desc       string
		body       []byte
		wantStatus int
	}{
		{"stored", gzipped(t, []byte(withAddress)), http.StatusOK},
		{"rejected", gzipped(t, jsonOf(t, testBatch(testEvent("Task_completed", 2)))), http.StatusBadRequest},
		{"unreadable", []byte("not gzip"), http.StatusBadRequest},
	}
	for _, b := range bodies {
		req := newPost(b.body)
		req.RemoteAddr = remoteIP + ":50000"
		req.Header.Set("X-Forwarded-For", forwardedIP)
		req.Header.Set("X-Real-IP", forwardedIP)
		req.Header.Set("Forwarded", "for="+forwardedIP)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != b.wantStatus {
			t.Errorf("POST %s batch: status %d, body %q, want %d", b.desc, rec.Code, rec.Body, b.wantStatus)
		}
	}
	stop()
	if err := sink.Close(); err != nil {
		t.Fatalf("close sink: %v", err)
	}

	stored := strings.Join(slices.Collect(maps.Values(readFiles(t, dir))), "")
	if !strings.Contains(stored, `"name":"task_completed"`) || !strings.Contains(logs.String(), "batch rejected") {
		t.Fatalf("want the stored batch in the files and the rejections in the logs; files %q, logs %q", stored, logs.String())
	}
	for _, ip := range []string{remoteIP, forwardedIP, bodyIP} {
		if strings.Contains(stored, ip) {
			t.Errorf("hour files hold %s", ip)
		}
		if strings.Contains(logs.String(), ip) {
			t.Errorf("logs hold %s:\n%s", ip, logs.String())
		}
	}
}

// A network error's text names both ends of the connection. When a body fails
// to arrive, neither the answer nor any log line may hold the client's address.
// A body that stalls still gets its 408, so the client retries.
func TestHandlerKeepsTheClientAddressOutOfReadErrors(t *testing.T) {
	tests := []struct {
		desc string
		// end ends the request once the handler has started, and returns any
		// answer.
		end func(*testing.T, net.Conn) string
		// wantAnswer, if set, is what the answer must hold.
		wantAnswer string
		// reasons are the rejections the logs may give. On Linux a reset can
		// reach the body's read as its end, which is content: unexpected EOF.
		reasons []string
	}{
		{"read times out", readAnswer, "408 Request Timeout", []string{bodyNotReceived}},
		{"connection reset", func(t *testing.T, conn net.Conn) string {
			resetConn(t, conn)
			return ""
		}, "", []string{bodyNotReceived, "unexpected EOF"}},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			logs, answer := sendPartialBody(t, tt.end)
			gave := func(reason string) bool { return strings.Contains(logs, reason) }
			if !strings.Contains(logs, `msg="batch rejected" status=4`) || !slices.ContainsFunc(tt.reasons, gave) {
				t.Errorf("logs %q, want the batch rejected with a 4xx as one of %q", logs, tt.reasons)
			}
			if !strings.Contains(answer, tt.wantAnswer) {
				t.Errorf("answer %q, want it to hold %q", answer, tt.wantAnswer)
			}
			for name, out := range map[string]string{"logs": logs, "answer": answer} {
				if strings.Contains(out, "127.0.0.1") {
					t.Errorf("%s hold the client's address:\n%s", name, out)
				}
			}
		})
	}
}

// timeScale shrinks the service's read and write timeouts in tests, keeping
// how they relate, so a stalled body times out in a fraction of a second
// rather than 30.
const timeScale = 100

// sendPartialBody sends a request whose headers promise more body than it
// sends, through the service's own server with its timeouts shrunk by
// timeScale, and then ends it with end. It returns the service's logs,
// net/http's included, and end's answer.
func sendPartialBody(t *testing.T, end func(*testing.T, net.Conn) string) (logs, answer string) {
	t.Helper()
	var serviceLogs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&serviceLogs, nil))
	h, _ := newTestHandler(t, &memorySink{}, logger)
	entered := make(chan struct{})
	srv := httptest.NewUnstartedServer(nil)
	// newServer measures every request, so the rejection's write deadline is
	// set through the metrics' ResponseWriter, as in the service.
	srv.Config = newServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		h.ServeHTTP(w, r)
	}), logger, unmeasured().requests)
	srv.Config.ReadTimeout /= timeScale
	srv.Config.WriteTimeout /= timeScale
	srv.Start()
	defer srv.Close()

	// Built before the dial, so the read timeout's clock doesn't start early.
	part := gzipped(t, jsonOf(t, testBatch(testEvent("task_completed", 1))))[:20]
	head := fmt.Sprintf("POST /v1/events HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Encoding: gzip\r\nContent-Length: %d\r\n\r\n", len(part)+1000)
	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if _, err := conn.Write(append([]byte(head), part...)); err != nil {
		t.Fatalf("send request: %v", err)
	}
	within(t, entered, "the handler")
	answer = end(t, conn)
	// Close waits for the handler to return, so the logs are complete.
	srv.Close()
	return serviceLogs.String(), answer
}

// readAnswer reads everything the server sends on conn until it closes it.
func readAnswer(t *testing.T, conn net.Conn) string {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(waitTimeout)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	answer, err := io.ReadAll(conn)
	if err != nil {
		t.Logf("read answer: %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Errorf("close connection: %v", err)
	}
	return string(answer)
}

// resetConn closes conn with a reset rather than an orderly close, so the
// server's next read fails with a network error.
func resetConn(t *testing.T, conn net.Conn) {
	t.Helper()
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		t.Fatalf("connection is a %T, want TCP", conn)
	}
	if err := tcp.SetLinger(0); err != nil {
		t.Fatalf("set linger: %v", err)
	}
	if err := tcp.Close(); err != nil {
		t.Errorf("reset connection: %v", err)
	}
}

// A body over either limit whose sender stalls once past it gets its 413 at
// once, with Connection: close, rather than after net/http has waited for the
// rest of the body. Each case sends a little past its limit and promises 64
// KiB more that never comes: well under the 256 KiB net/http would otherwise
// read before answering. The server keeps its own read timeout, 30 s, so
// waiting for the rest would outlast this test's wait.
func TestServerAnswersABodyOverALimitAtOnce(t *testing.T) {
	tests := []struct {
		desc string
		// body is what's sent of the gzip body.
		body  func(*testing.T) []byte
		limit int
	}{
		{"gzip body over its limit", func(t *testing.T) []byte {
			return incompressibleBody(t)[:maxBodyBytes+4<<10]
		}, maxBodyBytes},
		// About 10 KiB of gzip, sent whole, that expands 1 MiB past the limit.
		{"decompressed body over its limit", func(t *testing.T) []byte {
			return gzipped(t, []byte(`{"app":"x"`+strings.Repeat(" ", maxJSONBytes+1<<20)+`}`))
		}, maxJSONBytes},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			requireTooLargeAtOnce(t, tt.body(t), tt.limit)
		})
	}
}

// requireTooLargeAtOnce sends sent to a fresh server as a gzip batch,
// promising 64 KiB more that it never sends, and fails the test unless the
// answer is a 413 naming limit, with Connection: close, within waitTimeout.
func requireTooLargeAtOnce(t *testing.T, sent []byte, limit int) {
	t.Helper()
	h, _ := newTestHandler(t, &memorySink{}, discardLogger())
	srv := httptest.NewUnstartedServer(nil)
	srv.Config = newServer(h, discardLogger(), unmeasured().requests)
	srv.Start()
	defer srv.Close()

	head := fmt.Sprintf("POST /v1/events HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Encoding: gzip\r\nContent-Length: %d\r\n\r\n", len(sent)+64<<10)
	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close connection: %v", err)
		}
	}()
	if _, err := conn.Write(append([]byte(head), sent...)); err != nil {
		t.Fatalf("send request: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(waitTimeout)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("read the answer: %v; want a 413 without the rest of the body", err)
	}
	msg, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Errorf("read the answer's body: %v", err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Errorf("close answer: %v", err)
	}
	wantInMsg := fmt.Sprintf("over the %d-byte limit", limit)
	if resp.StatusCode != http.StatusRequestEntityTooLarge || !resp.Close || !strings.Contains(string(msg), wantInMsg) {
		t.Errorf("answer %s %q, with Connection: close %t; want 413 %q, with Connection: close", resp.Status, msg, resp.Close, wantInMsg)
	}
}

// When the request ends after the writer took its batch, the batch may yet be
// stored, so the log says so rather than that it wasn't.
func TestHandlerLogsAClientGoneBeforeTheAnswer(t *testing.T) {
	var logs bytes.Buffer
	sink := newBlockingSink()
	h, stop := newTestHandler(t, sink, slog.New(slog.NewTextHandler(&logs, nil)))
	ctx, cancel := context.WithCancel(t.Context())
	req := newPost(gzipped(t, jsonOf(t, testBatch(testEvent("task_completed", 1))))).WithContext(ctx)
	served := make(chan struct{})
	go func() {
		h.ServeHTTP(httptest.NewRecorder(), req)
		close(served)
	}()
	within(t, sink.entered, "the write")
	cancel()
	within(t, served, "the handler to give up")
	release(t, sink)
	if err := within(t, sink.written, "the write to finish"); err != nil {
		t.Errorf("the write ended with %v, want it to finish", err)
	}
	stop()

	if !strings.Contains(logs.String(), "client gone before the answer; the batch may be stored") {
		t.Errorf("logs %q, want the client gone and the batch maybe stored", logs.String())
	}
	if strings.Contains(logs.String(), "batch not stored") {
		t.Errorf("logs %q, want no claim that the batch wasn't stored", logs.String())
	}
	if len(sink.records) != 1 {
		t.Errorf("sink holds %d records, want the batch's 1", len(sink.records))
	}
}

// unsendableAnswer is a ResponseRecorder whose writes fail with err.
type unsendableAnswer struct {
	*httptest.ResponseRecorder
	err error
}

func (w *unsendableAnswer) Write([]byte) (int, error) { return 0, w.err }

// An answer that can't be sent is logged without its error, which for a
// network write names both ends of the connection.
func TestHandlerLogsAnUnsentAnswerWithoutItsError(t *testing.T) {
	var logs bytes.Buffer
	h, _ := newTestHandler(t, &memorySink{}, slog.New(slog.NewTextHandler(&logs, nil)))
	w := &unsendableAnswer{
		ResponseRecorder: httptest.NewRecorder(),
		err:              errors.New("write tcp 127.0.0.1:8080->127.0.0.1:51593: connection reset by peer"),
	}
	h.ServeHTTP(w, newPost(gzipped(t, jsonOf(t, testBatch(testEvent("task_completed", 1))))))
	if !strings.Contains(logs.String(), `level=WARN msg="answer not sent"`) {
		t.Errorf("logs %q, want the unsent answer logged", logs.String())
	}
	if strings.Contains(logs.String(), "127.0.0.1") {
		t.Errorf("logs hold the client's address:\n%s", logs.String())
	}
}

// The service's server answers a panic with a 500 and logs it without the
// client's address, which net/http's own log of a panic would hold.
func TestNewServerRecoversPanicsWithoutTheClientAddress(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	panicking := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("handler bug") })
	srv := httptest.NewUnstartedServer(nil)
	srv.Config = newServer(panicking, logger, unmeasured().requests)
	srv.Start()
	defer srv.Close()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/v1/events", http.NoBody)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	status := answerStatus(t, srv.Client(), req)
	// Close waits for the handler to return, so the logs are complete.
	srv.Close()

	if status != http.StatusInternalServerError {
		t.Errorf("POST to a panicking handler: status %d, want 500", status)
	}
	if !strings.Contains(logs.String(), "handler panicked") {
		t.Errorf("logs %q, want the panic logged", logs.String())
	}
	// newServer sends net/http's own log lines to logger too.
	if strings.Contains(logs.String(), "127.0.0.1") {
		t.Errorf("logs hold the client's address:\n%s", logs.String())
	}
}

// answerStatus sends req and returns the answer's status, or 0 if no answer
// came, so the caller still checks the logs when the request fails.
func answerStatus(t *testing.T, client *http.Client, req *http.Request) int {
	t.Helper()
	resp, err := client.Do(req)
	if err != nil {
		t.Logf("POST: %v", err)
		return 0
	}
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		t.Errorf("read answer: %v", err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Errorf("close answer: %v", err)
	}
	return resp.StatusCode
}
