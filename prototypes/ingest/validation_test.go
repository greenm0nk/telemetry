package ingest

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
	"github.com/greenm0nk/telemetry/prototypes/generator"
)

// replaced returns body with from replaced by to, failing the test if body
// doesn't hold from.
func replaced(t *testing.T, body []byte, from, to string) []byte {
	t.Helper()
	if !strings.Contains(string(body), from) {
		t.Fatalf("body %s doesn't hold %s", body, from)
	}
	return []byte(strings.Replace(string(body), from, to, 1))
}

// A zone offset of +24:00 parses but can't be encoded, so a batch holding one
// would fail in the sink at every retry. It's refused instead, as content.
func TestHandlerRejectsTimesThatCantBeStored(t *testing.T) {
	valid := jsonOf(t, testBatch(testEvent("task_completed", 1)))
	tests := []struct {
		desc      string
		from, to  string
		wantInMsg string
	}{
		{"event_time", `"event_time":"2026-11-12T00:00:00Z"`, `"event_time":"2026-11-12T00:00:00+24:00"`,
			"events[0]: event_time: a zone offset outside -23:59 to +23:59 can't be stored"},
		{"sent_at", `"sent_at":"2026-11-13T00:00:00Z"`, `"sent_at":"2026-11-13T00:00:00+24:00"`,
			"batch header: sent_at: a zone offset outside -23:59 to +23:59 can't be stored"},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			requireRejected(t, gzipped(t, replaced(t, valid, tt.from, tt.to)), http.StatusBadRequest, tt.wantInMsg)
		})
	}
}

// withSampleRate returns event with its sample rate set to rate.
func withSampleRate(event envelope.Event, rate float64) envelope.Event {
	event.SampleRate = rate
	return event
}

// The scorecard views weigh an event by 1 / sample_rate and count a rate under
// 1e-200 as no event, so a rate outside 1e-200 to 1 is refused with a 400 that
// names the member, never the value: the whole answer is the rule.
func TestHandlerRejectsASampleRateOutsideItsRange(t *testing.T) {
	const wantMsg = "events[0]: sample_rate: want a value from 1e-200 to 1"
	completed := testEvent("task_completed", 1)
	tests := []struct {
		desc string
		body []byte
	}{
		{"negative", jsonOf(t, testBatch(withSampleRate(completed, -0.1)))},
		{"zero", jsonOf(t, testBatch(withSampleRate(completed, 0)))},
		{"subnormal", jsonOf(t, testBatch(withSampleRate(completed, 1e-310)))},
		{"under 1e-200", jsonOf(t, testBatch(withSampleRate(completed, 1e-250)))},
		// The float64s next to each bound, so neither can drift from the views'
		// 1e-200 guard, or from 1, without this test failing.
		{"just under 1e-200", jsonOf(t, testBatch(withSampleRate(completed, math.Nextafter(1e-200, 0))))},
		{"over 1", jsonOf(t, testBatch(withSampleRate(completed, 1.5)))},
		{"just over 1", jsonOf(t, testBatch(withSampleRate(completed, math.Nextafter(1, 2))))},
		// An absent member decodes as 0.
		{"absent", replaced(t, jsonOf(t, testBatch(completed)), `,"sample_rate":1`, "")},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			rec := requireRejected(t, gzipped(t, tt.body), http.StatusBadRequest, wantMsg)
			if got := rec.Body.String(); got != wantMsg+"\n" {
				t.Errorf("rejection %q, want exactly %q", got, wantMsg)
			}
		})
	}
}

// JSON has no NaN, but a decoder other than JSON could hand one over: it's
// refused as content, with the message every other rate outside the range gets.
func TestCheckSampleRateRejectsNaN(t *testing.T) {
	const wantMsg = "sample_rate: want a value from 1e-200 to 1"
	err := checkSampleRate(math.NaN())
	if err == nil || err.Error() != wantMsg || !fromContent(err) {
		t.Errorf("checkSampleRate(NaN) = %v, want the content error %q", err, wantMsg)
	}
}

// A sample rate from 1e-200 to 1, both included, is stored as sent.
func TestHandlerAcceptsASampleRateInItsRange(t *testing.T) {
	for _, rate := range []float64{1e-200, 1e-9, 0.25, 1} {
		t.Run(fmt.Sprint(rate), func(t *testing.T) {
			sink := &memorySink{}
			h, _ := newTestHandler(t, sink, discardLogger())
			postBatch(t, h, testBatch(withSampleRate(testEvent("task_completed", 1), rate)))
			if len(sink.records) != 1 || sink.records[0].SampleRate != rate {
				t.Errorf("sink holds %+v, want one record with sample_rate %g", sink.records, rate)
			}
		})
	}
}

// A time that doesn't parse, or a value of the wrong type, is the sender's
// mistake: a 400 that names where it is, without quoting the value.
func TestHandlerRejectsMistypedValuesWithoutQuotingThem(t *testing.T) {
	valid := jsonOf(t, testBatch(testEvent("task_completed", 1)))
	tests := []struct {
		desc      string
		from      string
		value     string
		wantInMsg string
	}{
		{"date-only event_time", `"event_time":"2026-11-12T00:00:00Z"`, `"2027-03-04"`,
			"events[0]: a time isn't in RFC 3339 form, such as 2026-11-12T10:00:00Z"},
		{"sent_at in words", `"sent_at":"2026-11-13T00:00:00Z"`, `"yesterday at noon"`,
			"batch header: a time isn't in RFC 3339 form, such as 2026-11-12T10:00:00Z"},
		{"event_time a number", `"event_time":"2026-11-12T00:00:00Z"`, `20270304`,
			"events[0]: event_time: wrong type, want time.Time"},
		// encoding/json's own message would quote the number.
		{"os_major a fraction", `"os_major":15`, `51.5074`, "batch header: os_major: wrong type, want int"},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			member, _, _ := strings.Cut(tt.from, ":")
			body := replaced(t, valid, tt.from, member+":"+tt.value)
			rec := requireRejected(t, gzipped(t, body), http.StatusBadRequest, tt.wantInMsg)
			if strings.Contains(rec.Body.String(), strings.Trim(tt.value, `"`)) {
				t.Errorf("rejection %q quotes the value %s", rec.Body, tt.value)
			}
		})
	}
}

// A member the contract doesn't have may be named anything, so a fault in its
// value is reported without the name.
func TestHandlerDoesNotRepeatAnUnknownMembersName(t *testing.T) {
	const name = "hunter2-password"
	body := []byte(`{"envelope_version":1,"` + name + `":tru,"events":[]}`)
	rec := requireRejected(t, gzipped(t, body), http.StatusBadRequest, "batch: invalid character")
	if strings.Contains(rec.Body.String(), name) {
		t.Errorf("rejection %q repeats the member's name", rec.Body)
	}
}

// quotingValue is a member whose decoding fails with an error that quotes the
// value, as a time's does.
type quotingValue struct{}

func (*quotingValue) UnmarshalJSON(raw []byte) error {
	return fmt.Errorf("can't read %s", raw)
}

// Any decoding error but a type mismatch gets a fixed message, since its text
// may quote the value.
func TestUnmarshalContentHidesOtherErrorsText(t *testing.T) {
	var v struct {
		Member quotingValue `json:"member"`
	}
	err := unmarshalContent([]byte(`{"member":"secret-42"}`), &v)
	if err == nil || err.Error() != "a member's value isn't of its type" || !fromContent(err) {
		t.Errorf("unmarshalContent = %v, want the fixed content message", err)
	}
}

// withProps returns event carrying props.
func withProps(event envelope.Event, props string) envelope.Event {
	event.Props = json.RawMessage(props)
	return event
}

// Props are checked against the event's registry entry; a violation names the
// event and the rule, and never repeats the value or an unknown key.
func TestHandlerChecksPropsAgainstTheRegistry(t *testing.T) {
	crash := testEvent("crash_reported", 1)
	tests := []struct {
		desc      string
		event     envelope.Event
		wantInMsg string
		// secret is a part of the props the answer mustn't repeat.
		secret string
	}{
		{"unknown key", withProps(crash, `{"kind":"crash","password":"x"}`),
			"events[0]: props: a key the event's registry entry doesn't list", "password"},
		{"value outside its set", withProps(crash, `{"kind":"explosion"}`),
			"events[0]: props.kind: want one of crash, hang", "explosion"},
		{"value not a string", withProps(crash, `{"kind":7}`), "events[0]: props.kind: want a string", "7"},
		{"nested object", withProps(crash, `{"kind":{"inner":"crash"}}`), "events[0]: props.kind: want a string", "inner"},
		{"not an object", withProps(crash, `["crash"]`), "events[0]: props: want a JSON object", "crash"},
		{"props on an event that takes none", withProps(testEvent("task_missed", 1), `{"kind":"crash"}`),
			"events[0]: props: the registry lists none for this event", "crash"},
		{"props on an unregistered event", withProps(testEvent("task_started", 1), `{"kind":"crash"}`),
			"events[0]: props: the registry lists none for this event", "crash"},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			rec := requireRejected(t, gzipped(t, jsonOf(t, testBatch(tt.event))), http.StatusBadRequest, tt.wantInMsg)
			if strings.Contains(rec.Body.String(), tt.secret) {
				t.Errorf("rejection %q repeats %q from the props", rec.Body, tt.secret)
			}
		})
	}
}

// Props are stored as checked: re-encoded, so a repeated key can't carry an
// unchecked value into the sink, and null or an empty object is stored as no
// props, whether the event may carry some or not.
func TestHandlerStoresPropsAsChecked(t *testing.T) {
	crash, missed := testEvent("crash_reported", 1), testEvent("task_missed", 1)
	tests := []struct {
		desc  string
		event envelope.Event
		props string
		want  string
	}{
		{"both props", crash, `{"source":"watchdog","kind":"hang"}`, `{"kind":"hang","source":"watchdog"}`},
		{"one prop", crash, `{"kind":"crash"}`, `{"kind":"crash"}`},
		{"a repeated key", crash, `{"kind":{"inner":1},"kind":"crash"}`, `{"kind":"crash"}`},
		{"null", crash, `null`, ``},
		{"empty object", crash, `{}`, ``},
		{"empty object on an event that takes none", missed, `{}`, ``},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			sink := &memorySink{}
			h, _ := newTestHandler(t, sink, discardLogger())
			postBatch(t, h, testBatch(withProps(tt.event, tt.props)))
			if len(sink.records) != 1 || string(sink.records[0].Props) != tt.want {
				t.Errorf("sink holds %+v, want one record with props %s", sink.records, tt.want)
			}
		})
	}
}

// The generator's events, crash_reported's props included, pass the registry.
func TestHandlerAcceptsTheGeneratorsEvents(t *testing.T) {
	h, _ := newTestHandler(t, &memorySink{}, discardLogger())
	cfg := generator.Config{Seed: 3, Installs: 300, Rate: generator.Typical, Start: testNow(), Days: 1}
	err := generator.Generate(cfg, func(batch envelope.Batch) error {
		if rec := post(h, gzipped(t, jsonOf(t, batch))); rec.Code != http.StatusOK {
			return fmt.Errorf("status %d: %s", rec.Code, rec.Body)
		}
		return nil
	})
	if err != nil {
		t.Errorf("a generated batch was refused: %v", err)
	}
}

// DNS rebinding makes a page on the attacker's name same-origin with the
// service, so it can set Content-Encoding; its requests still carry its own
// host name, which the service refuses.
func TestHandlerRequiresTheLoopbackHost(t *testing.T) {
	tests := []struct {
		host string
		want int
	}{
		{"127.0.0.1:8080", http.StatusOK},
		{"127.0.0.1", http.StatusOK},
		{"localhost:18080", http.StatusOK},
		{"LOCALHOST", http.StatusOK},
		{"rebind.example:8080", http.StatusMisdirectedRequest},
		{"localhost.rebind.example:8080", http.StatusMisdirectedRequest},
		{"127.0.0.2:8080", http.StatusMisdirectedRequest},
		{"", http.StatusMisdirectedRequest},
	}
	body := gzipped(t, jsonOf(t, testBatch(testEvent("task_completed", 1))))
	for _, tt := range tests {
		t.Run("Host "+tt.host, func(t *testing.T) {
			sink := &memorySink{}
			h, stop := newTestHandler(t, sink, discardLogger())
			req := newPost(body)
			req.Host = tt.host
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tt.want {
				t.Errorf("POST: status %d, body %q, want %d", rec.Code, rec.Body, tt.want)
			}
			stop()
			if stored := len(sink.records); (stored == 1) != (tt.want == http.StatusOK) {
				t.Errorf("sink holds %d records after a %d", stored, rec.Code)
			}
		})
	}
}

// An id is unique within its app's tenant, so the same id from another app or
// tenant is another event, even when the tenant and app run together spell
// the same.
func TestHandlerKeysDuplicatesByTenantAndApp(t *testing.T) {
	sink := &memorySink{}
	h, _ := newTestHandler(t, sink, discardLogger())
	event := testEvent("task_completed", 1)
	from := func(tenant, app string) envelope.Batch {
		batch := testBatch(event)
		batch.Tenant, batch.App = tenant, app
		return batch
	}
	steps := []struct {
		batch envelope.Batch
		want  envelope.Result
	}{
		{from("0", "demo"), envelope.Result{Accepted: 1}},
		{from("0", "other_app"), envelope.Result{Accepted: 1}},
		{from("7", "demo"), envelope.Result{Accepted: 1}},
		{from("0", "demo"), envelope.Result{Duplicates: 1}},
		{from("7", "demo"), envelope.Result{Duplicates: 1}},
		{from("0a", "b"), envelope.Result{Accepted: 1}},
		{from("0", "ab"), envelope.Result{Accepted: 1}},
	}
	for i, step := range steps {
		if got := postBatch(t, h, step.batch); got != step.want {
			t.Errorf("POST %d, tenant %s app %s = %+v, want %+v", i, step.batch.Tenant, step.batch.App, got, step.want)
		}
	}
	if len(sink.records) != 5 {
		t.Errorf("sink holds %d records, want 5", len(sink.records))
	}
}

// A network error names both ends of the connection. The net.Error guard is
// what keeps this one out of the answer: the end of input it wraps would
// alone count as content.
func TestRejectionHidesANetworkErrorsAddress(t *testing.T) {
	end := func(port int) *net.TCPAddr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port} }
	readErr := fmt.Errorf("batch: %w", &net.OpError{Op: "read", Net: "tcp", Source: end(51592), Addr: end(51593), Err: io.ErrUnexpectedEOF})
	if !strings.Contains(readErr.Error(), "127.0.0.1") {
		t.Fatalf("test error %q names no address, so it can't show one hidden", readErr)
	}
	if status, msg := rejection(readErr); status != http.StatusRequestTimeout || msg != bodyNotReceived {
		t.Errorf("rejection(%q) = %d %q, want %d %q", readErr, status, msg, http.StatusRequestTimeout, bodyNotReceived)
	}
	content := fmt.Errorf("batch: %w", io.ErrUnexpectedEOF)
	if status, msg := rejection(content); status != http.StatusBadRequest || msg != content.Error() {
		t.Errorf("rejection(%q) = %d %q, want %d and the error's text", content, status, msg, http.StatusBadRequest)
	}
}
