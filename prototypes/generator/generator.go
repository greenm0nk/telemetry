// Package generator makes the demo app's synthetic events for the prototypes, at
// fixed loads: simulated days from a fixed seed, so every prototype's
// dashboards show the same data and compare like with like, or events dated
// now, at the same mean rate.
package generator

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
)

// InstallsAt1x is the 1x load in monthly active installs: 5,000 families with
// 3 installs each.
const InstallsAt1x = 15_000

// Rate is how many events an install sends a month.
type Rate int

// The two assumed rates.
const (
	Lean    Rate = 30
	Typical Rate = 300
)

// perDay returns the mean number of events an install sends a day at r.
func (r Rate) perDay() float64 {
	return float64(r) / daysPerMonth
}

// ParseRate returns the rate s names: lean or typical.
func ParseRate(s string) (Rate, error) {
	switch s {
	case "lean":
		return Lean, nil
	case "typical":
		return Typical, nil
	}
	return 0, fmt.Errorf("rate %q, want lean or typical", s)
}

// EventTime is how the generator stamps each event's time.
type EventTime int

const (
	// ExactTime stamps each event with its own instant within its simulated
	// day, the one its id holds. The demo app's clients don't send this.
	ExactTime EventTime = iota
	// DayTime stamps each event with its day's midnight in UTC, as the demo
	// app's clients do.
	DayTime
)

// ParseEventTime returns the stamping s names: exact or day.
func ParseEventTime(s string) (EventTime, error) {
	switch s {
	case "exact":
		return ExactTime, nil
	case "day":
		return DayTime, nil
	}
	return 0, fmt.Errorf("event time %q, want exact or day", s)
}

// Config describes one generated run.
type Config struct {
	// Seed fixes every random choice: the same Config yields the same batches.
	Seed     uint64
	Installs int
	Rate     Rate
	// Start is the first simulated day; only its date in UTC counts.
	Start time.Time
	Days  int
	// EventTime is how each event's time is stamped; the zero value is
	// ExactTime. It changes nothing else: Configs that differ only in it
	// yield the same batches apart from each event's time.
	EventTime EventTime
}

func (c Config) validate() error {
	if err := c.validateLoad(); err != nil {
		return err
	}
	if c.Days < 1 {
		return fmt.Errorf("days %d, want at least 1", c.Days)
	}
	return nil
}

// validateLoad checks everything but the days, which a real-time run has none
// of.
func (c Config) validateLoad() error {
	switch {
	case c.Installs < 1:
		return fmt.Errorf("installs %d, want at least 1", c.Installs)
	case c.Rate != Lean && c.Rate != Typical:
		return fmt.Errorf("rate %d events per install a month, want %d (lean) or %d (typical)", c.Rate, Lean, Typical)
	case c.EventTime != ExactTime && c.EventTime != DayTime:
		return fmt.Errorf("event time %d, want %d (exact) or %d (day)", c.EventTime, ExactTime, DayTime)
	}
	return nil
}

// livePace returns the batches a second that give a real-time run the simulated
// days' mean rate, or an error when that's outside MinPace to MaxPace.
func (c Config) livePace() (float64, error) {
	// The share of installs whose Poisson count for a day isn't 0, which send
	// one batch each.
	sending := -math.Expm1(-c.Rate.perDay())
	pace := float64(c.Installs) * sending / (24 * time.Hour).Seconds()
	if pace < MinPace || pace > MaxPace {
		return 0, fmt.Errorf("%d installs sending %d events a month each make %.4g batches a second in real time, want %g to %g: change the load or the rate",
			c.Installs, c.Rate, pace, MinPace, MaxPace)
	}
	return pace, nil
}

// Batch fields that are the same for every synthetic install.
const (
	app        = "demo"
	env        = "prod"
	sdkVersion = "0.1.0"
	// sharedTenant is the shared consumer tenant.
	sharedTenant = "0"
	// subjectMode is none: no install ID at launch.
	subjectMode   = "none"
	policyVersion = 1
	schemaVersion = 1
)

const (
	// daysPerMonth turns a monthly rate into a daily one.
	daysPerMonth = 30
	// pcgStream is the second half of the generator's seed, fixed so that
	// Config.Seed alone picks the sequence.
	pcgStream = 0x7e1e
	// liveSpan is how far before it's sent a real-time batch's events go.
	liveSpan = time.Minute
)

// Generate makes the batches cfg describes and passes each to send, in a fixed
// order, stopping at send's first error.
//
// Each install sends one batch a simulated day holding that day's events, as
// the client's daily upload would. An install's count for a day is
// Poisson-distributed around its rate, so some days it sends nothing.
func Generate(cfg Config, send func(envelope.Batch) error) error {
	if err := cfg.validate(); err != nil {
		return err
	}
	r := newRun(cfg)
	start := cfg.Start.UTC()
	first := time.Date(start.Year(), start.Month(), start.Day(), 0, 0, 0, 0, time.UTC)
	for d := range cfg.Days {
		if err := r.day(first.AddDate(0, 0, d), send); err != nil {
			return err
		}
	}
	return nil
}

// run is the state of one run's batches, simulated or in real time.
type run struct {
	rng      *rand.Rand
	model    model
	installs []install
	// perDay is the mean number of events an install sends a day.
	perDay    float64
	eventTime EventTime
}

// newRun returns the run cfg describes, with its installs made.
func newRun(cfg Config) *run {
	rng := rand.New(rand.NewPCG(cfg.Seed, pcgStream)) //nolint:gosec // G404: synthetic data needs a reproducible seed, not unpredictable numbers.
	m := newModel()
	return &run{
		rng:       rng,
		model:     m,
		installs:  m.newInstalls(rng, cfg.Installs),
		perDay:    cfg.Rate.perDay(),
		eventTime: cfg.EventTime,
	}
}

// day sends each install's batch for the day starting at day.
func (r *run) day(day time.Time, send func(envelope.Batch) error) error {
	for _, in := range r.installs {
		n := poisson(r.rng, r.perDay)
		if n == 0 {
			continue
		}
		// The upload at the day's end.
		batch, err := r.batch(in, r.instants(day, 24*time.Hour, n), day.AddDate(0, 0, 1))
		if err != nil {
			return err
		}
		if err := send(batch); err != nil {
			return err
		}
	}
	return nil
}

// liveBatch returns a batch an install drawn at random sends at now, its events
// dated within liveSpan before now. Their number is a simulated day's: an
// install's Poisson count, drawn again when it's 0.
func (r *run) liveBatch(now time.Time) (envelope.Batch, error) {
	// To the millisecond, as an event's id holds its instant.
	now = now.UTC().Truncate(time.Millisecond)
	in := r.installs[r.rng.IntN(len(r.installs))]
	n := poisson(r.rng, r.perDay)
	for n == 0 {
		n = poisson(r.rng, r.perDay)
	}
	// instants leaves out the end of its span, so a millisecond on lets an
	// event be dated now.
	first := now.Add(time.Millisecond - liveSpan)
	return r.batch(in, r.instants(first, liveSpan, n), now)
}

// batch returns in's batch, sent at sentAt, of an event at each of instants.
func (r *run) batch(in install, instants []time.Time, sentAt time.Time) (envelope.Batch, error) {
	events := make([]envelope.Event, 0, len(instants))
	for _, at := range instants {
		event, err := r.event(at)
		if err != nil {
			return envelope.Batch{}, err
		}
		events = append(events, event)
	}
	return envelope.Batch{Header: r.header(in, sentAt), Events: events}, nil
}

// header returns the header of in's batch sent at sentAt.
func (r *run) header(in install, sentAt time.Time) envelope.Header {
	return envelope.Header{
		EnvelopeVersion: envelope.Version,
		App:             app,
		AppVersion:      in.version.version,
		Build:           in.version.build,
		Env:             env,
		Platform:        in.platform,
		OSMajor:         in.osMajor,
		DeviceTier:      in.deviceTier,
		NetworkType:     pick(r.rng, r.model.networks),
		Region:          in.region,
		Tenant:          sharedTenant,
		Subject:         envelope.Subject{Mode: subjectMode},
		Consent:         envelope.Consent{PolicyVersion: policyVersion, Categories: []string{essential, diagnostics}},
		SentAt:          sentAt,
		SDKVersion:      sdkVersion,
	}
}

// event returns an event recorded at the instant at, in UTC, with its time
// stamped as the run's EventTime says.
func (r *run) event(at time.Time) (envelope.Event, error) {
	t := pick(r.rng, r.model.events)
	// The choice draws no random numbers, so the sequence, and every other
	// field, is the same with either stamping.
	stamped := at
	if r.eventTime == DayTime {
		// Coarsened to the day, as the demo app's clients send it.
		stamped = at.Truncate(24 * time.Hour)
	}
	event := envelope.Event{
		ID:            envelope.NewEventID(at, r.randomBits()).String(),
		Name:          t.name,
		SchemaVersion: schemaVersion,
		EventTime:     stamped,
		Category:      t.category,
		SampleRate:    1,
	}
	if t.name != crashReported {
		return event, nil
	}
	props, err := json.Marshal(crashProps{
		Kind:   pick(r.rng, r.model.crashKinds),
		Source: pick(r.rng, r.model.crashSources),
	})
	if err != nil {
		return envelope.Event{}, fmt.Errorf("encode %s props: %w", crashReported, err)
	}
	event.Props = props
	return event, nil
}

// crashProps are crash_reported's typed props that the dashboards slice by.
type crashProps struct {
	// Kind is crash or hang.
	Kind string `json:"kind"`
	// Source is platform, from the OS's own record, or watchdog, from the
	// app's.
	Source string `json:"source"`
}

// instants returns n random instants, to the millisecond, within span from
// first, its end left out, in order, as a client's queue holds its events.
func (r *run) instants(first time.Time, span time.Duration, n int) []time.Time {
	offsets := make([]int64, n)
	for i := range offsets {
		offsets[i] = r.rng.Int64N(int64(span / time.Millisecond))
	}
	slices.Sort(offsets)
	instants := make([]time.Time, n)
	for i, ms := range offsets {
		instants[i] = first.Add(time.Duration(ms) * time.Millisecond)
	}
	return instants
}

// randomBits returns the random part of an event id.
func (r *run) randomBits() [10]byte {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], r.rng.Uint64())
	binary.BigEndian.PutUint64(b[8:], r.rng.Uint64())
	return [10]byte(b[:10])
}

// poisson returns a Poisson-distributed count with the given mean, by Knuth's
// method: multiply uniform draws until the product falls to e^-mean. It's
// exact and quick for the small means the rates give.
func poisson(rng *rand.Rand, mean float64) int {
	limit := math.Exp(-mean)
	n := 0
	for p := rng.Float64(); p > limit; p *= rng.Float64() {
		n++
	}
	return n
}
