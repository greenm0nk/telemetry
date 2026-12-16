package ingest

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
)

var (
	// errTooManyEvents is wrapped by the error for a batch over maxEvents.
	errTooManyEvents = errors.New("too many events")
	// errHeaderTooLarge is wrapped by the error for a header over
	// maxHeaderBytes.
	errHeaderTooLarge = errors.New("batch header too large")
)

// eventsKey is the batch member holding the events. It's matched without
// regard to case, as the header's members are.
const eventsKey = "events"

// contentError is a fault in the body's content that this package found, such
// as JSON of the wrong shape. Its text names the rule and quotes nothing from
// the body but the envelope_version number a version check names, an integer,
// so it's safe to send back and to log.
type contentError string

func (e contentError) Error() string { return string(e) }

// decodeBatch reads one batch object from r. It decodes the events one at a
// time, so a batch with more than maxEvents fails at the first event over,
// before the rest of the body is read. Unknown members are ignored, as the
// contract's readers must; the header's members are decoded once the object
// ends, since JSON doesn't fix their order.
func decodeBatch(r io.Reader) (envelope.Batch, error) {
	dec := json.NewDecoder(r)
	// Token then reads a number where a value belongs as a json.Number, not a
	// float64, whose error for a number too large for one would quote it.
	dec.UseNumber()
	if err := expectDelim(dec, '{'); err != nil {
		return envelope.Batch{}, fmt.Errorf("batch: %w", err)
	}
	m := members{header: make(map[string]json.RawMessage)}
	for dec.More() {
		if err := m.decodeNext(dec); err != nil {
			return envelope.Batch{}, err
		}
	}
	if err := expectDelim(dec, '}'); err != nil {
		return envelope.Batch{}, fmt.Errorf("batch: %w", err)
	}
	if err := expectEnd(dec); err != nil {
		return envelope.Batch{}, err
	}
	if m.events == nil {
		// Acknowledging a batch whose events are under another name would
		// lose them.
		return envelope.Batch{}, contentError(eventsKey + ": missing")
	}
	batch := envelope.Batch{Events: m.events}
	if err := decodeHeader(m.header, &batch.Header); err != nil {
		return envelope.Batch{}, err
	}
	return batch, nil
}

// members collects a batch object's members as they're read.
type members struct {
	header map[string]json.RawMessage
	// headerBytes counts the header's bytes read so far, names included.
	headerBytes int
	// events is nil until the events member is read.
	events []envelope.Event
}

// decodeNext reads the object's next member. The header's size, as stored, is
// checked after each member, because every stored record carries a copy of it.
func (m *members) decodeNext(dec *json.Decoder) error {
	key, err := objectKey(dec)
	if err != nil {
		return fmt.Errorf("batch: %w", err)
	}
	if strings.EqualFold(key, eventsKey) {
		if m.events != nil {
			// A second one would replace the first, and its events be lost.
			return contentError(eventsKey + ": more than one member")
		}
		m.events, err = decodeEvents(dec)
		return err
	}
	raw, err := decodeRaw(dec)
	if err != nil {
		return err
	}
	if !utf8.Valid(raw) {
		return contentError("batch header: a member's value isn't valid UTF-8")
	}
	m.headerBytes += len(key) + storedSize(raw)
	if m.headerBytes > maxHeaderBytes {
		return fmt.Errorf("%w: over %d bytes", errHeaderTooLarge, maxHeaderBytes)
	}
	m.header[key] = raw
	return nil
}

// decodeEvents reads the events array, failing as soon as it holds more than
// maxEvents. The slice it returns is never nil, so a batch can tell an empty
// array from a missing one.
func decodeEvents(dec *json.Decoder) ([]envelope.Event, error) {
	if err := expectDelim(dec, '['); err != nil {
		return nil, fmt.Errorf("%s: %w", eventsKey, err)
	}
	events := []envelope.Event{}
	for dec.More() {
		// Read first, then decoded from memory, so a decoding error is
		// known to be about the event, not the read.
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return nil, fmt.Errorf("%s[%d]: %w", eventsKey, len(events), err)
		}
		var event envelope.Event
		if err := unmarshalContent(raw, &event); err != nil {
			return nil, fmt.Errorf("%s[%d]: %w", eventsKey, len(events), err)
		}
		// Checked after the decode, so a syntax error isn't reported as a
		// limit.
		if len(events) == maxEvents {
			return nil, fmt.Errorf("%w: more than %d in one batch", errTooManyEvents, maxEvents)
		}
		events = append(events, event)
	}
	if err := expectDelim(dec, ']'); err != nil {
		return nil, fmt.Errorf("%s: %w", eventsKey, err)
	}
	return events, nil
}

// decodeRaw reads the value of a header member, undecoded. Its error doesn't
// name the member, which may be any name the sender chose.
func decodeRaw(dec *json.Decoder) (json.RawMessage, error) {
	var raw json.RawMessage
	if err := dec.Decode(&raw); err != nil {
		return nil, fmt.Errorf("batch: %w", err)
	}
	return raw, nil
}

// The two characters encoding/json escapes even with HTML escaping off,
// written as code points so the source holds no invisible characters.
const (
	lineSeparator      = string(rune(0x2028))
	paragraphSeparator = string(rune(0x2029))
)

// storedSize returns how many bytes raw, a header member's valid UTF-8 value,
// takes once stored. Only U+2028 and U+2029 grow: encoding/json escapes them,
// three bytes becoming six.
func storedSize(raw json.RawMessage) int {
	escaped := bytes.Count(raw, []byte(lineSeparator)) + bytes.Count(raw, []byte(paragraphSeparator))
	return len(raw) + 3*escaped
}

// decodeHeader decodes the header's members, collected as raw values, into
// header.
func decodeHeader(members map[string]json.RawMessage, header *envelope.Header) error {
	object, err := json.Marshal(members)
	if err != nil {
		return fmt.Errorf("batch header: %w", err)
	}
	if err := unmarshalContent(object, header); err != nil {
		return fmt.Errorf("batch header: %w", err)
	}
	return nil
}

// unmarshalContent decodes raw, already in memory, into v. Nothing is read, so
// any error is about the content. A decoder's error may quote the value, as a
// time's does and a number's type mismatch does, so none keeps its text: a
// type mismatch is named by its member and the type wanted, and the rest get
// a fixed message.
func unmarshalContent(raw []byte, v any) error {
	err := json.Unmarshal(raw, v)
	if err == nil {
		return nil
	}
	if _, ok := errors.AsType[*time.ParseError](err); ok {
		return contentError("a time isn't in RFC 3339 form, such as 2026-11-12T10:00:00Z")
	}
	if typeErr, ok := errors.AsType[*json.UnmarshalTypeError](err); ok {
		return typeMismatch(typeErr)
	}
	return contentError("a member's value isn't of its type")
}

// typeMismatch describes err from its member's path and the type wanted, both
// this service's own, leaving out the value sent.
func typeMismatch(err *json.UnmarshalTypeError) contentError {
	msg := "wrong type, want " + err.Type.String()
	if err.Field == "" {
		return contentError(msg)
	}
	return contentError(err.Field + ": " + msg)
}

// objectKey reads the next key of the object dec is in.
func objectKey(dec *json.Decoder) (string, error) {
	tok, err := dec.Token()
	if err != nil {
		return "", err
	}
	// Inside an object the decoder yields only string keys; it reports any
	// other token as a syntax error.
	key, ok := tok.(string)
	if !ok {
		return "", contentError(fmt.Sprintf("found %s where a member name belongs", describe(tok)))
	}
	return key, nil
}

// expectDelim reads the next token and fails unless it's want.
func expectDelim(dec *json.Decoder, want json.Delim) error {
	tok, err := dec.Token()
	if errors.Is(err, io.EOF) {
		// The decoder reports a body that ends between tokens as a plain EOF;
		// here that means the batch was cut short.
		return io.ErrUnexpectedEOF
	}
	if err != nil {
		return err
	}
	if tok != want {
		return contentError(fmt.Sprintf("found %s, want %q", describe(tok), rune(want)))
	}
	return nil
}

// describe names a token's kind for an error without repeating its value,
// which may be a long string from an untrusted sender.
func describe(tok json.Token) string {
	switch t := tok.(type) {
	case json.Delim:
		return fmt.Sprintf("%q", rune(t))
	case string:
		return "a string"
	case bool:
		return "a boolean"
	case nil:
		return "null"
	default:
		return "a number"
	}
}

// expectEnd fails unless the body ends after the batch. Reading to the end
// also makes the gzip reader check the body's checksum.
func expectEnd(dec *json.Decoder) error {
	_, err := dec.Token()
	switch {
	case errors.Is(err, io.EOF):
		return nil
	case err != nil:
		return fmt.Errorf("after the batch: %w", err)
	}
	return contentError("data after the batch, want one JSON object")
}
