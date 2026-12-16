package ingest

import (
	"compress/flate"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/greenm0nk/telemetry/internal/contract"
	"github.com/greenm0nk/telemetry/prototypes/envelope"
)

// Limits on one request. A body is untrusted until it's decoded and checked,
// so each limit is enforced while reading, before the next part is decoded.
const (
	// maxBodyBytes bounds the gzip body on the wire.
	maxBodyBytes = 1 << 20
	// maxJSONBytes bounds the body once decompressed, so a small gzip body
	// can't expand without limit.
	maxJSONBytes = 4 << 20
	// maxEvents is the client queue's cap on events, so a batch from a real
	// client never exceeds it.
	maxEvents = 1000
	// maxHeaderBytes bounds the header's members, names and values together,
	// with each value counted as it's stored: U+2028 and U+2029 count six
	// bytes, since encoding/json stores them escaped, and a value must be
	// valid UTF-8, which would otherwise be stored as U+FFFD, three bytes for
	// one. Every stored record copies the header, so without it one small
	// body could make the sink write gigabytes. A real header is a few hundred
	// bytes; the members a batch leaves out are stored empty, a fixed few
	// hundred more.
	maxHeaderBytes = 4 << 10
)

// The envelope versions this service reads: the gate clients rely on to
// retire old versions and to be refused a newer one cleanly.
const (
	minEnvelopeVersion = 1
	maxEnvelopeVersion = envelope.Version
)

// The sample rates an event may carry, both included. The scorecard views
// weigh an event by 1 / sample_rate and count a rate under 1e-200 as no event,
// so a smaller one would be stored and never counted; a rate above 1, or a
// negative one, would skew every count it's in.
const (
	minSampleRate float64 = 1e-200
	maxSampleRate float64 = 1
)

// maxMessageBytes bounds a rejection's message, which is logged and sent back,
// in case an error's text grows with the body.
const maxMessageBytes = 256

// bodyNotReceived answers a body that couldn't be read, with a 408 so the
// client retries; the service drops any events it already stored. The read
// error itself isn't repeated: a network error names both ends of the
// connection.
const bodyNotReceived = "body not received"

var (
	// errNotGzipEncoded is the error for a request without Content-Encoding:
	// gzip. A browser's no-cors POST can't set that header, so a page on
	// another origin can't send events with a simple request.
	errNotGzipEncoded = errors.New("body must be sent with Content-Encoding: gzip")
	// errWrongHost is the error for a request whose Host isn't this service's
	// loopback name. A page reached through DNS rebinding counts as same-origin
	// and can set Content-Encoding, but its requests carry its own host name.
	errWrongHost = errors.New("request Host must be 127.0.0.1 or localhost")
)

// handler serves POST /v1/events.
//
// It never reads the request's remote address or forwarding headers, so no
// client IP can reach a record, a response or a log line.
type handler struct {
	writer *writer
	// now stamps ingested_at.
	now      func() time.Time
	registry eventRegistry
	logger   *slog.Logger
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	entries, err := h.read(w, r)
	if err != nil {
		h.reject(w, err)
		return
	}
	result, err := h.writer.add(r.Context(), entries)
	if err != nil {
		h.logStoreFailure(len(entries), err)
		http.Error(w, "batch not stored, retry later", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(result); err != nil {
		// The error isn't repeated: a network error names both ends of the
		// connection.
		h.logger.Warn("answer not sent")
	}
}

// reject answers a batch that read refused, with a write deadline of its own,
// so the answer is sent even when the body stalled until the read deadline.
func (h *handler) reject(w http.ResponseWriter, err error) {
	status, msg := rejection(err)
	h.logger.Warn("batch rejected", "status", status, "reason", msg)
	deadlineErr := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(rejectionWriteTimeout))
	// A writer without deadlines, such as a test's recorder, has none to
	// miss. Any other error isn't repeated: a network error names both ends of
	// the connection.
	if deadlineErr != nil && !errors.Is(deadlineErr, http.ErrNotSupported) {
		h.logger.Warn("rejection's write deadline not set; the client may get no answer")
	}
	if errors.Is(err, errNotGzipEncoded) {
		// RFC 9110 section 12.5.3: a 415 for a content coding names the
		// codings accepted.
		w.Header().Set("Accept-Encoding", "gzip")
	}
	http.Error(w, msg, status)
}

// logStoreFailure logs why the writer gave no result for a batch of n events.
// A failure to store a batch the writer took is the writer's to log.
func (h *handler) logStoreFailure(n int, err error) {
	switch {
	case errors.Is(err, errStoreFailed):
		// The writer logged it, with its cause.
	case errors.Is(err, errAnswerLost):
		h.logger.Warn("client gone before the answer; the batch may be stored", "events", n)
	default:
		h.logger.Error("batch not handed to the writer", "events", n, "err", err)
	}
}

// read decodes and checks the request's batch, and pairs each event with its
// header and the time it arrived.
func (h *handler) read(w http.ResponseWriter, r *http.Request) ([]entry, error) {
	if !loopbackHost(r.Host) {
		return nil, errWrongHost
	}
	if !strings.EqualFold(r.Header.Get("Content-Encoding"), "gzip") {
		return nil, errNotGzipEncoded
	}
	conn := connectionWriter(w)
	gz, err := gzip.NewReader(http.MaxBytesReader(conn, r.Body, maxBodyBytes))
	if errors.Is(err, io.EOF) {
		// Content, not a 408: re-sending an empty body can't help.
		return nil, contentError("body is empty, want a gzip batch")
	}
	if err != nil {
		return nil, fmt.Errorf("body isn't gzip: %w", err)
	}
	batch, err := decodeBatch(http.MaxBytesReader(conn, gz, maxJSONBytes))
	if err != nil {
		return nil, err
	}
	return newEntries(batch, h.now().UTC(), h.registry)
}

// connectionWriter returns the ResponseWriter at the end of w's Unwrap chain:
// the connection's own, under any wrapper such as the ops metrics'.
// http.MaxBytesReader needs that one: it finds it with a plain type assertion,
// and only through it does a body over the limit get its 413 at once, with
// Connection: close, rather than after net/http has waited for the rest of the
// body.
func connectionWriter(w http.ResponseWriter) http.ResponseWriter {
	for {
		wrapper, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			return w
		}
		w = wrapper.Unwrap()
	}
}

// loopbackHost reports whether host, a request's Host, names the service by
// its loopback address or localhost, with any port.
func loopbackHost(host string) bool {
	if name, _, err := net.SplitHostPort(host); err == nil {
		host = name
	}
	return host == loopback || strings.EqualFold(host, "localhost")
}

// newEntries checks the batch against the contract's rules and registry, and
// returns its events as entries stamped with ingestedAt, in order.
func newEntries(batch envelope.Batch, ingestedAt time.Time, registry eventRegistry) ([]entry, error) {
	if err := checkHeader(batch.Header); err != nil {
		return nil, err
	}
	entries := make([]entry, 0, len(batch.Events))
	for i, event := range batch.Events {
		key, props, err := checkEvent(event, registry)
		if err != nil {
			return nil, fmt.Errorf("events[%d]: %w", i, err)
		}
		event.Props = props
		entries = append(entries, entry{
			key:    key,
			record: Record{Header: batch.Header, Event: event, IngestedAt: ingestedAt},
		})
	}
	return entries, nil
}

// checkHeader checks the batch header's envelope version, and that its time
// can be stored.
func checkHeader(header envelope.Header) error {
	switch v := header.EnvelopeVersion; {
	case v < minEnvelopeVersion:
		return contentError(fmt.Sprintf("envelope_version %d is older than the minimum, %d", v, minEnvelopeVersion))
	case v > maxEnvelopeVersion:
		return contentError(fmt.Sprintf("envelope_version %d is newer than this service reads (up to %d)", v, maxEnvelopeVersion))
	}
	return checkStorable("batch header: sent_at", header.SentAt)
}

// checkEvent checks one event's name, id, time, sample rate and props, and
// returns its parsed id and its props as they'll be stored.
func checkEvent(event envelope.Event, registry eventRegistry) (envelope.EventID, json.RawMessage, error) {
	if err := contract.ValidateEventName(event.Name); err != nil {
		return envelope.EventID{}, nil, fmt.Errorf("name: %w", err)
	}
	key, err := envelope.ParseEventID(event.ID)
	if err != nil {
		return envelope.EventID{}, nil, fmt.Errorf("id: %w", err)
	}
	if err := checkStorable("event_time", event.EventTime); err != nil {
		return envelope.EventID{}, nil, err
	}
	if err := checkSampleRate(event.SampleRate); err != nil {
		return envelope.EventID{}, nil, err
	}
	props, err := registry.checkProps(event.Name, event.Props)
	if err != nil {
		return envelope.EventID{}, nil, err
	}
	return key, props, nil
}

// checkStorable fails unless t can be written back out. A zone offset of
// +24:00 parses as RFC 3339 but has no encoding, so a sink would fail on it at
// every retry.
func checkStorable(field string, t time.Time) error {
	if _, err := t.MarshalText(); err != nil {
		return contentError(field + ": a zone offset outside -23:59 to +23:59 can't be stored")
	}
	return nil
}

// checkSampleRate fails unless rate is from minSampleRate to maxSampleRate.
// The check asks whether rate is in the range, not outside it, so NaN, which
// fails every comparison, fails too: JSON has none, but a decoder other than
// JSON could hand one over. The error doesn't quote the rate.
func checkSampleRate(rate float64) error {
	if !(rate >= minSampleRate && rate <= maxSampleRate) {
		return contentError(fmt.Sprintf("sample_rate: want a value from %g to %g", minSampleRate, maxSampleRate))
	}
	return nil
}

// rejection returns the status and message for a batch that read refused: 421
// for another host's name, 415 without gzip encoding, 413 over a limit, and
// 400 for content that breaks a rule, with a message naming the rule. Any
// other error, such as a network read that failed, is a 408 with a fixed
// message, since its text may hold the client's address.
func rejection(err error) (int, string) {
	if tooBig, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return http.StatusRequestEntityTooLarge, fmt.Sprintf("batch over the %d-byte limit", tooBig.Limit)
	}
	switch {
	case errors.Is(err, errWrongHost):
		return http.StatusMisdirectedRequest, err.Error()
	case errors.Is(err, errNotGzipEncoded):
		return http.StatusUnsupportedMediaType, err.Error()
	case errors.Is(err, errTooManyEvents), errors.Is(err, errHeaderTooLarge):
		return http.StatusRequestEntityTooLarge, err.Error()
	case fromContent(err):
		return http.StatusBadRequest, bounded(err.Error())
	}
	return http.StatusRequestTimeout, bodyNotReceived
}

// fromContent reports whether err is known to come from the body's content,
// so its text describes the body and nothing else. A network error anywhere in
// the chain rules that out.
func fromContent(err error) bool {
	if _, ok := errors.AsType[net.Error](err); ok {
		return false
	}
	if _, ok := errors.AsType[contentError](err); ok {
		return true
	}
	if _, ok := errors.AsType[*json.SyntaxError](err); ok {
		return true
	}
	if _, ok := errors.AsType[*json.UnmarshalTypeError](err); ok {
		return true
	}
	if _, ok := errors.AsType[flate.CorruptInputError](err); ok {
		return true
	}
	for _, target := range [...]error{
		contract.ErrInvalidEventName, envelope.ErrInvalidEventID,
		gzip.ErrHeader, gzip.ErrChecksum, io.ErrUnexpectedEOF,
	} {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

// bounded returns msg cut to maxMessageBytes.
func bounded(msg string) string {
	if len(msg) <= maxMessageBytes {
		return msg
	}
	return msg[:maxMessageBytes] + "..."
}
