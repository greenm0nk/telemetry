package generator

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/greenm0nk/telemetry/internal/contract"
	"github.com/greenm0nk/telemetry/prototypes/envelope"
)

func testConfig() Config {
	return Config{Seed: 1, Installs: 500, Rate: Typical, Start: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), Days: 2}
}

// withEventTime returns testConfig with each event's time stamped as e says.
func withEventTime(e EventTime) Config {
	cfg := testConfig()
	cfg.EventTime = e
	return cfg
}

// collect returns every batch Generate makes for cfg.
func collect(t *testing.T, cfg Config) []envelope.Batch {
	t.Helper()
	var batches []envelope.Batch
	err := Generate(cfg, func(b envelope.Batch) error {
		batches = append(batches, b)
		return nil
	})
	if err != nil {
		t.Fatalf("Generate(%+v): %v", cfg, err)
	}
	return batches
}

// encoded returns the batches as the wire would carry them.
func encoded(t *testing.T, batches []envelope.Batch) []byte {
	t.Helper()
	b, err := json.Marshal(batches)
	if err != nil {
		t.Fatalf("encode batches: %v", err)
	}
	return b
}

func TestGenerateIsDeterministic(t *testing.T) {
	cfg := testConfig()
	first := encoded(t, collect(t, cfg))
	if again := encoded(t, collect(t, cfg)); !bytes.Equal(first, again) {
		t.Errorf("Generate with seed %d made different batches on a second run", cfg.Seed)
	}
	other := cfg
	other.Seed++
	if bytes.Equal(first, encoded(t, collect(t, other))) {
		t.Errorf("Generate made the same batches with seeds %d and %d", cfg.Seed, other.Seed)
	}
}

// One simulated day at 1x is the same on every machine, as prototypes/README.md
// says, and from one commit to the next: comparing stores rests on it, and so
// does a day sent again counting as duplicates. A change meant to make other
// events updates these numbers, the README's and the hash.
func TestGenerateMakesTheDocumentedDay(t *testing.T) {
	const (
		wantBatches, wantEvents = 9481, 15013
		wantHash                = "959ee42fee0afb9dfce9212003805c92385ded7c893324757d2b39fc31e6583b"
	)
	batches := collect(t, Config{Seed: 1, Installs: InstallsAt1x, Rate: Lean, Start: testConfig().Start, Days: 1})
	if events := countEvents(batches); len(batches) != wantBatches || events != wantEvents {
		t.Errorf("the day holds %d batches and %d events, want %d and %d", len(batches), events, wantBatches, wantEvents)
	}
	if got := fmt.Sprintf("%x", sha256.Sum256(encoded(t, batches))); got != wantHash {
		t.Errorf("the day's batches hash to %s, want %s", got, wantHash)
	}
}

func TestGenerateMakesEventsTheContractAccepts(t *testing.T) {
	cfg := testConfig()
	seen := make(map[string]bool)
	for _, batch := range collect(t, cfg) {
		checkHeader(t, batch.Header)
		for _, event := range batch.Events {
			checkEvent(t, event)
			if seen[event.ID] {
				t.Errorf("id %s made twice", event.ID)
			}
			seen[event.ID] = true
		}
	}
}

// checkHeader fails the test unless h is an ID-free version 1 header.
func checkHeader(t *testing.T, h envelope.Header) {
	t.Helper()
	if h.EnvelopeVersion != envelope.Version {
		t.Errorf("envelope_version %d, want %d", h.EnvelopeVersion, envelope.Version)
	}
	if h.Subject.Mode != subjectMode || h.Subject.ID != "" {
		t.Errorf("subject %+v, want mode %q and no id", h.Subject, subjectMode)
	}
}

// checkEvent fails the test unless event passes the contract's checks and
// only crash_reported carries props.
func checkEvent(t *testing.T, event envelope.Event) {
	t.Helper()
	if err := contract.ValidateEventName(event.Name); err != nil {
		t.Errorf("event name %q: %v", event.Name, err)
	}
	if _, err := envelope.ParseEventID(event.ID); err != nil {
		t.Errorf("event id %q: %v", event.ID, err)
	}
	if (event.Name == crashReported) != (event.Props != nil) {
		t.Errorf("%s has props %s, want props on %s only", event.Name, event.Props, crashReported)
	}
}

// With exact times, each event's time is the instant its id holds, to the
// millisecond; a batch's times never go backwards, as a client's queue holds
// them; and they fall in every hour of the day, not only at midnight. A
// Config without EventTime does the same.
func TestGenerateStampsExactTimes(t *testing.T) {
	for _, tt := range []struct {
		desc string
		cfg  Config
	}{
		{"ExactTime", withEventTime(ExactTime)},
		{"no EventTime, the default", testConfig()},
	} {
		t.Run(tt.desc, func(t *testing.T) {
			requireExactTimes(t, collect(t, tt.cfg))
		})
	}
}

// requireExactTimes fails the test unless every event in batches has the
// time its id holds, each batch's times are in order, and the times fall in
// all 24 hours of the day.
func requireExactTimes(t *testing.T, batches []envelope.Batch) {
	t.Helper()
	hours := make(map[int]bool)
	for _, batch := range batches {
		if !slices.IsSortedFunc(batch.Events, byEventTime) {
			t.Errorf("a batch sent at %v has its event times out of order", batch.SentAt)
		}
		for _, event := range batch.Events {
			if at := idInstant(t, event); !event.EventTime.Equal(at) {
				t.Errorf("event %s has event_time %v, want %v, the instant its id holds", event.ID, event.EventTime, at)
			}
			hours[event.EventTime.UTC().Hour()] = true
		}
	}
	if len(hours) != 24 {
		t.Errorf("event times fall in %d hours of the day, want all 24", len(hours))
	}
}

// byEventTime orders events by their time.
func byEventTime(a, b envelope.Event) int {
	return a.EventTime.Compare(b.EventTime)
}

// With day times, each event's time is midnight in UTC of the day its id's
// instant falls in, as the demo app's clients send it.
func TestGenerateStampsDayTimes(t *testing.T) {
	for _, batch := range collect(t, withEventTime(DayTime)) {
		for _, event := range batch.Events {
			if day := idInstant(t, event).Truncate(24 * time.Hour); !event.EventTime.Equal(day) {
				t.Errorf("event %s has event_time %v, want %v, the start of its id's day in UTC", event.ID, event.EventTime, day)
			}
		}
	}
}

// A real-time batch's day times are each event's own day too, so the batches
// sent just after midnight hold events of both days.
func TestLiveBatchStampsDayTimesOnBothSidesOfMidnight(t *testing.T) {
	midnight := testConfig().Start
	r := newRun(withEventTime(DayTime))
	stamps := make(map[time.Time]bool)
	for range 20 {
		batch, err := r.liveBatch(midnight.Add(liveSpan / 2))
		if err != nil {
			t.Fatalf("liveBatch: %v", err)
		}
		for _, event := range batch.Events {
			if day := idInstant(t, event).Truncate(24 * time.Hour); !event.EventTime.Equal(day) {
				t.Errorf("event %s has event_time %v, want %v, the start of its id's day in UTC", event.ID, event.EventTime, day)
			}
			stamps[event.EventTime] = true
		}
	}
	if !stamps[midnight] || !stamps[midnight.AddDate(0, 0, -1)] || len(stamps) != 2 {
		t.Errorf("events are stamped %v, want the days on both sides of %v", slices.Collect(maps.Keys(stamps)), midnight)
	}
}

// Real-time batches come from installs of every platform and app version, so
// each version has a line on the scorecards.
func TestLiveBatchesComeFromEveryKindOfInstall(t *testing.T) {
	cfg := testConfig()
	r := newRun(cfg)
	want := make(map[string]bool)
	for _, in := range r.installs {
		want["platform "+in.platform] = true
		want["version "+in.version.version] = true
	}
	got := make(map[string]bool)
	for range 200 {
		batch, err := r.liveBatch(cfg.Start)
		if err != nil {
			t.Fatalf("liveBatch: %v", err)
		}
		got["platform "+batch.Platform] = true
		got["version "+batch.AppVersion] = true
	}
	if !maps.Equal(got, want) {
		t.Errorf("200 batches came from installs with %v, want %v", slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want)))
	}
}

// The same seed with exact and with day times gives the same batches, in the
// same order, once each exact time is cut back to its day: the stamping
// changes nothing but event_time, and an event's day is the same in both.
func TestEventTimeModesDifferOnlyInTime(t *testing.T) {
	exact := collect(t, withEventTime(ExactTime))
	for _, batch := range exact {
		for i := range batch.Events {
			batch.Events[i].EventTime = batch.Events[i].EventTime.Truncate(24 * time.Hour)
		}
	}
	if !bytes.Equal(encoded(t, exact), encoded(t, collect(t, withEventTime(DayTime)))) {
		t.Errorf("seed %d made batches with exact and day times that differ in more than event_time", testConfig().Seed)
	}
}

// idInstant returns the instant event's id holds: its first 48 bits, the
// Unix time in milliseconds.
func idInstant(t *testing.T, event envelope.Event) time.Time {
	t.Helper()
	id, err := envelope.ParseEventID(event.ID)
	if err != nil {
		t.Fatalf("event id %q: %v", event.ID, err)
	}
	var millis int64
	for _, b := range id[:6] {
		millis = millis<<8 | int64(b)
	}
	return time.UnixMilli(millis).UTC()
}

func TestGenerateCoversTheModel(t *testing.T) {
	got := make(map[string]bool)
	for _, batch := range collect(t, testConfig()) {
		got["platform "+batch.Platform] = true
		got["version "+batch.AppVersion] = true
		for _, event := range batch.Events {
			got["event "+event.Name] = true
			addCrashProps(t, got, event)
		}
	}
	want := []string{
		"platform android", "platform ios",
		"version 1.0.0", "version 1.1.0", "version 1.2.0", "version 1.3.0",
		"event " + taskCompleted, "event " + taskMissed, "event " + alertRaised, "event " + alertDismissed, "event " + crashReported,
		"kind crash", "kind hang", "source platform", "source watchdog",
	}
	for _, w := range want {
		if !got[w] {
			t.Errorf("no batch has %s", w)
		}
	}
	if len(got) != len(want) {
		t.Errorf("batches have %d distinct values, want only the %d listed: %v", len(got), len(want), got)
	}
}

// addCrashProps records a crash_reported event's kind and source in got.
func addCrashProps(t *testing.T, got map[string]bool, event envelope.Event) {
	t.Helper()
	if event.Name != crashReported {
		return
	}
	var props crashProps
	if err := json.Unmarshal(event.Props, &props); err != nil {
		t.Fatalf("decode %s props %s: %v", crashReported, event.Props, err)
	}
	got["kind "+props.Kind] = true
	got["source "+props.Source] = true
}

func TestGenerateMatchesTheRate(t *testing.T) {
	start := testConfig().Start
	tests := []struct {
		desc string
		cfg  Config
	}{
		{"1x lean, one day", Config{Seed: 1, Installs: InstallsAt1x, Rate: Lean, Start: start, Days: 1}},
		{"typical, two days", Config{Seed: 2, Installs: 1000, Rate: Typical, Start: start, Days: 2}},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			events := 0
			for _, batch := range collect(t, tt.cfg) {
				events += len(batch.Events)
			}
			want := float64(tt.cfg.Installs*int(tt.cfg.Rate)*tt.cfg.Days) / daysPerMonth
			// The count is a sum of Poisson draws; 5% is well over five
			// standard deviations at these sizes.
			if math.Abs(float64(events)-want) > want*0.05 {
				t.Errorf("Generate made %d events, want %.0f within 5%%", events, want)
			}
		})
	}
}

func TestGenerateRejectsBadConfigs(t *testing.T) {
	tests := []struct {
		desc      string
		mutate    func(*Config)
		wantInMsg string
	}{
		{"no installs", func(c *Config) { c.Installs = 0 }, "installs 0, want at least 1"},
		{"unknown rate", func(c *Config) { c.Rate = 31 }, "rate 31 events per install a month"},
		{"no days", func(c *Config) { c.Days = 0 }, "days 0, want at least 1"},
		{"unknown event time", func(c *Config) { c.EventTime = 7 }, "event time 7, want 0 (exact) or 1 (day)"},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			cfg := testConfig()
			tt.mutate(&cfg)
			err := Generate(cfg, func(envelope.Batch) error { return nil })
			if err == nil || !strings.Contains(err.Error(), tt.wantInMsg) {
				t.Errorf("Generate(%+v) = %v, want an error containing %q", cfg, err, tt.wantInMsg)
			}
		})
	}
}

func TestGenerateStopsAtTheFirstSendError(t *testing.T) {
	const failAt = 3
	errSend := errors.New("ingest down")
	sent := 0
	err := Generate(testConfig(), func(envelope.Batch) error {
		sent++
		if sent == failAt {
			return errSend
		}
		return nil
	})
	if !errors.Is(err, errSend) {
		t.Errorf("Generate = %v, want the send error", err)
	}
	if sent != failAt {
		t.Errorf("Generate called send %d times, want %d", sent, failAt)
	}
}

func TestParseRate(t *testing.T) {
	tests := []struct {
		name    string
		want    Rate
		wantErr bool
	}{
		{"lean", Lean, false},
		{"typical", Typical, false},
		{"Lean", 0, true},
		{"", 0, true},
	}
	for _, tt := range tests {
		got, err := ParseRate(tt.name)
		if got != tt.want || (err != nil) != tt.wantErr {
			t.Errorf("ParseRate(%q) = %d, %v; want %d, error %t", tt.name, got, err, tt.want, tt.wantErr)
		}
	}
}

func TestParseEventTime(t *testing.T) {
	tests := []struct {
		name string
		want EventTime
	}{
		{"exact", ExactTime},
		{"day", DayTime},
	}
	for _, tt := range tests {
		if got, err := ParseEventTime(tt.name); got != tt.want || err != nil {
			t.Errorf("ParseEventTime(%q) = %d, %v; want %d, nil", tt.name, got, err, tt.want)
		}
	}
}

// Any other name is refused, with an error naming it and the two it could
// have been, as cmd/generator reports a bad -event-time before it sends
// anything.
func TestParseEventTimeRefusesOtherNames(t *testing.T) {
	for _, name := range []string{"hourly", "Exact", "1d", ""} {
		_, err := ParseEventTime(name)
		if want := fmt.Sprintf("event time %q, want exact or day", name); err == nil || err.Error() != want {
			t.Errorf("ParseEventTime(%q) = %v, want the error %q", name, err, want)
		}
	}
}
