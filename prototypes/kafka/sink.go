// Package kafka is the Kafka comparison profile's sink: it produces each
// event of a batch as one record to the profile's topic, with franz-go, and
// returns once Kafka has acknowledged every record. ClickHouse's Kafka table,
// which kafka-setup.sh makes, reads the topic into telemetry.events. Every
// error it returns is rebuilt from parts that can't hold an event value or a
// connection setting, since the service logs sink errors as they are.
package kafka

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/greenm0nk/telemetry/prototypes/ingest"
)

// The environment variables the sink takes its settings from, since the
// ingest command's flags are Run's.
const (
	envAddr     = "KAFKA_ADDR"
	envPassword = "KAFKA_INGEST_PASSWORD" //nolint:gosec // G101: a variable's name, not a password.
	envTimeout  = "KAFKA_WRITE_TIMEOUT"
)

const (
	// defaultAddr is the broker's HOST listener as compose.yaml publishes it,
	// by address: Go dials localhost's ::1 first, where nothing listens.
	defaultAddr = "127.0.0.1:9092"
	// defaultTimeout bounds each write, inside the ingest server's 30 s write
	// timeout.
	defaultTimeout = 10 * time.Second
	// minTimeout is the least record delivery timeout franz-go takes.
	minTimeout = time.Second
)

// user is the SCRAM user start-kafka.sh lets write and describe the topic,
// and nothing else.
const user = "ingest"

// topic is the topic the sink produces to, names.sh's kafka_topic, which a
// test checks.
const topic = "telemetry.events.v1"

// timeLayout is how a record's times are written: in UTC, to the
// microsecond, which ClickHouse's default date_time_input_format reads into
// DateTime64(6).
const timeLayout = "2006-01-02 15:04:05.000000"

// Sink produces batches to Kafka. The service's writer is its only caller,
// so it needs no synchronization of its own.
type Sink struct {
	client  *kgo.Client
	timeout time.Duration
	// timedOut ends a write's context once timeout has passed.
	timedOut error
}

var _ ingest.SinkCloser = (*Sink)(nil)

// settings are the sink's settings.
type settings struct {
	// addr is the broker to start from, as an IP address and port.
	addr     string
	password string
	// timeout bounds each write, from producing its records to Kafka's last
	// answer.
	timeout time.Duration
}

// settingsFromEnv reads the sink's settings through getenv. Only the password
// is required. Errors never quote a setting's value but the timeout's.
func settingsFromEnv(getenv func(string) string) (settings, error) {
	addr := cmp.Or(getenv(envAddr), defaultAddr)
	if ap, err := netip.ParseAddrPort(addr); err != nil || ap.Port() == 0 {
		return settings{}, fmt.Errorf("%s: want an IP address and port, such as %s", envAddr, defaultAddr)
	}
	password := getenv(envPassword)
	if password == "" {
		return settings{}, fmt.Errorf("%s is not set; see prototypes/README.md", envPassword)
	}
	timeout := defaultTimeout
	if raw := getenv(envTimeout); raw != "" {
		var err error
		timeout, err = time.ParseDuration(raw)
		if err != nil || timeout < minTimeout {
			return settings{}, fmt.Errorf("%s is %q, want a duration of %s or more, such as 10s", envTimeout, raw, minTimeout)
		}
	}
	return settings{addr: addr, password: password, timeout: timeout}, nil
}

// clientOptions returns franz-go's options for cfg: SCRAM-SHA-512 sign-in as
// user, zstd, and its idempotent producer, which retries a request without
// storing it twice. That producer won't fail a record it has sent until Kafka
// answers, so a broker that never answers would hold a write past its bound:
// AllowIdempotentProduceCancellation lets the write's context and the
// delivery timeout fail it, though Kafka may have stored it. The logger is
// left unset, which turns franz-go's logging off: its lines name addresses.
func clientOptions(cfg settings) []kgo.Opt {
	return []kgo.Opt{
		kgo.SeedBrokers(cfg.addr),
		kgo.SASL(scram.Auth{User: user, Pass: cfg.password}.AsSha512Mechanism()),
		kgo.ProducerBatchCompression(kgo.ZstdCompression()),
		kgo.RecordDeliveryTimeout(cfg.timeout),
		kgo.AllowIdempotentProduceCancellation(),
	}
}

// Open returns a sink for the Kafka that getenv's settings name, once a broker
// answers the sink's user, so the command stops before it listens rather than
// failing every batch. The check is bounded by ctx and the write timeout.
func Open(ctx context.Context, getenv func(string) string) (*Sink, error) {
	cfg, err := settingsFromEnv(getenv)
	if err != nil {
		return nil, err
	}
	client, err := kgo.NewClient(clientOptions(cfg)...)
	if err != nil {
		// Not wrapped: it fails only on options it can't use, and its text
		// could name them.
		return nil, errors.New("open Kafka: franz-go refused its options")
	}
	s := newSink(client, cfg)
	if err := s.check(ctx); err != nil {
		return nil, errors.Join(err, s.Close())
	}
	return s, nil
}

// newSink returns a sink producing through client, bounding each write by
// cfg's timeout.
func newSink(client *kgo.Client, cfg settings) *Sink {
	return &Sink{
		client:   client,
		timeout:  cfg.timeout,
		timedOut: fmt.Errorf("no answer within %s: %w", cfg.timeout, context.DeadlineExceeded),
	}
}

// check fails unless a broker answers the sink's user, signed in.
func (s *Sink) check(ctx context.Context) error {
	ctx, cancel := context.WithTimeoutCause(ctx, s.timeout, s.timedOut)
	defer cancel()
	if err := s.client.Ping(ctx); err != nil {
		return fmt.Errorf("check Kafka: %w", describeFailure(ctx, err))
	}
	return nil
}

// Write produces records, one Kafka record each, keyed by the event's id, and
// returns once Kafka has acknowledged them all, or with an error once one
// fails, the write timeout passes or ctx is done. After an error, Kafka may
// hold some of them: franz-go can't tell a request Kafka never got from one
// whose answer was lost.
func (s *Sink) Write(ctx context.Context, records []ingest.Record) error {
	produced := make([]*kgo.Record, len(records))
	for i, r := range records {
		value, err := eventValue(r)
		if err != nil {
			// Not described from err, whose text can quote the value.
			return fmt.Errorf("produce to Kafka: event %d of %d: a value JSON can't hold", i+1, len(records))
		}
		produced[i] = &kgo.Record{Topic: topic, Key: []byte(r.ID), Value: value}
	}
	ctx, cancel := context.WithTimeoutCause(ctx, s.timeout, s.timedOut)
	defer cancel()
	if err := s.client.ProduceSync(ctx, produced...).FirstErr(); err != nil {
		return fmt.Errorf("produce to Kafka: %w", describeFailure(ctx, err))
	}
	return nil
}

// Close sends any record the client still holds, waiting at most the write
// timeout, then closes the client. Write leaves none, since it returns only
// once each of its records is answered.
func (s *Sink) Close() error {
	ctx, cancel := context.WithTimeoutCause(context.Background(), s.timeout, s.timedOut)
	defer cancel()
	err := s.client.Flush(ctx)
	s.client.Close()
	if err != nil {
		return fmt.Errorf("flush to Kafka: %w", describeFailure(ctx, err))
	}
	return nil
}

// event is a record's value: telemetry.events' columns, in its order, as
// kafka-setup.sh's columns comment describes them.
type event struct {
	EnvelopeVersion      int64    `json:"envelope_version"`
	App                  string   `json:"app"`
	AppVersion           string   `json:"app_version"`
	Build                string   `json:"build"`
	Env                  string   `json:"env"`
	Platform             string   `json:"platform"`
	OSMajor              int64    `json:"os_major"`
	DeviceTier           string   `json:"device_tier"`
	NetworkType          string   `json:"network_type"`
	Region               string   `json:"region"`
	Tenant               string   `json:"tenant"`
	SubjectMode          string   `json:"subject_mode"`
	SubjectID            string   `json:"subject_id"`
	ConsentPolicyVersion int64    `json:"consent_policy_version"`
	ConsentCategories    []string `json:"consent_categories"`
	SentAt               string   `json:"sent_at"`
	SDKVersion           string   `json:"sdk_version"`
	ID                   string   `json:"id"`
	Name                 string   `json:"name"`
	SchemaVersion        int64    `json:"schema_version"`
	EventTime            string   `json:"event_time"`
	Category             string   `json:"category"`
	SampleRate           float64  `json:"sample_rate"`
	// Props is the props object's JSON text, or empty for none.
	Props      string `json:"props"`
	IngestedAt string `json:"ingested_at"`
}

// eventValue returns r as a record's JSON value: the header's nested fields
// flattened, absent optional fields empty, and times in UTC to the
// microsecond.
func eventValue(r ingest.Record) ([]byte, error) {
	categories := r.Consent.Categories
	if categories == nil {
		categories = []string{}
	}
	return json.Marshal(event{
		EnvelopeVersion:      int64(r.EnvelopeVersion),
		App:                  r.App,
		AppVersion:           r.AppVersion,
		Build:                r.Build,
		Env:                  r.Env,
		Platform:             r.Platform,
		OSMajor:              int64(r.OSMajor),
		DeviceTier:           r.DeviceTier,
		NetworkType:          r.NetworkType,
		Region:               r.Region,
		Tenant:               r.Tenant,
		SubjectMode:          r.Subject.Mode,
		SubjectID:            r.Subject.ID,
		ConsentPolicyVersion: int64(r.Consent.PolicyVersion),
		ConsentCategories:    categories,
		SentAt:               r.SentAt.UTC().Format(timeLayout),
		SDKVersion:           r.SDKVersion,
		ID:                   r.ID,
		Name:                 r.Name,
		SchemaVersion:        int64(r.SchemaVersion),
		EventTime:            r.EventTime.UTC().Format(timeLayout),
		Category:             r.Category,
		SampleRate:           r.SampleRate,
		Props:                string(r.Props),
		IngestedAt:           r.IngestedAt.UTC().Format(timeLayout),
	})
}

// describeFailure returns what failed in a call to Kafka, rebuilt from parts
// that can't hold an event value or a connection setting: franz-go's errors
// can name a broker's address, and a broker's message anything. A failure
// the call's context caused, a timeout or a cancellation, is its cause.
func describeFailure(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if kafkaErr, ok := errors.AsType[*kerr.Error](err); ok {
		// Its text is the code's name and description alone.
		return kafkaErr
	}
	switch {
	case errors.Is(err, kgo.ErrRecordTimeout):
		return fmt.Errorf("%w: %w", kgo.ErrRecordTimeout, context.DeadlineExceeded)
	case errors.Is(err, kgo.ErrClientClosed):
		return kgo.ErrClientClosed
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return errors.New("connection closed before the answer")
	}
	if netErr, ok := errors.AsType[net.Error](err); ok && netErr.Timeout() {
		return fmt.Errorf("network timeout: %w", os.ErrDeadlineExceeded)
	}
	if errno, ok := errors.AsType[syscall.Errno](err); ok {
		return fmt.Errorf("network failure: %w", errno)
	}
	return errors.New("request failed")
}
