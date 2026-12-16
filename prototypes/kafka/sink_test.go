package kafka

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
	"github.com/greenm0nk/telemetry/prototypes/ingest"
	"github.com/greenm0nk/telemetry/prototypes/secrets"
	"github.com/greenm0nk/telemetry/prototypes/secrets/secretstest"
)

const (
	// scramSHA512 is the one mechanism the broker takes.
	scramSHA512 = "SCRAM-SHA-512"
	// adminUser is the fake Kafka's super user, which reads records back.
	adminUser = "admin"
	// zstdCodec is a record batch's compression attribute for zstd.
	zstdCodec = 4
)

const (
	// patient bounds each wait whose length a test doesn't check, the write
	// timeout of the tests that don't check it among them: on a loaded
	// machine, a produce to the fake Kafka was seen to take over 10 s. A
	// Write whose bound is minTimeout must end within it too, so only a
	// Write its bound doesn't end fails the test.
	patient = time.Minute
	// heldFor is how long the fake Kafka holds its answer to a produce in the
	// Close test: past the second franz-go's Close may wait for its last
	// client-metrics push before it ends the client.
	heldFor = 2 * time.Second
)

// adminPassword is the fake Kafka's super user's, no one's real one.
var adminPassword = strings.Repeat("12", 24)

// testRecord returns a valid record for event n; records with the same n
// share an id.
func testRecord(n uint16) ingest.Record {
	day := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	var random [10]byte
	binary.BigEndian.PutUint16(random[8:], n)
	return ingest.Record{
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
			SentAt:          day.AddDate(0, 0, 1),
			SDKVersion:      "0.1.0",
		},
		Event: envelope.Event{
			ID:            envelope.NewEventID(day, random).String(),
			Name:          "task_completed",
			SchemaVersion: 1,
			EventTime:     day,
			Category:      "essential",
			SampleRate:    1,
		},
		IngestedAt: time.Date(2026, 11, 14, 5, 6, 7, 0, time.UTC),
	}
}

// testRecords returns count records with distinct ids.
func testRecords(count uint16) []ingest.Record {
	records := make([]ingest.Record, 0, count)
	for n := range count {
		records = append(records, testRecord(n))
	}
	return records
}

// fakeEnv returns a getenv that reads env.
func fakeEnv(env map[string]string) func(string) string {
	return func(key string) string { return env[key] }
}

// newCluster returns a one-broker fake Kafka holding the topic, which takes
// SCRAM-SHA-512 sign-ins alone and denies what no ACL allows: the ingest
// user may write and describe the topic, as start-kafka.sh's ACLs say, and
// admin, a super user, anything. It closes when the test ends.
func newCluster(t *testing.T) *kfake.Cluster {
	t.Helper()
	allow := func(op kmsg.ACLOperation) kfake.ACL {
		return kfake.ACL{Resource: kmsg.ACLResourceTypeTopic, Name: topic, Operation: op, Allow: true}
	}
	c, err := kfake.NewCluster(
		kfake.NumBrokers(1),
		kfake.SeedTopics(1, topic),
		kfake.EnableSASL(),
		kfake.EnableACLs(),
		kfake.Superuser(scramSHA512, adminUser, adminPassword),
		kfake.User(scramSHA512, user, ingestPassword, allow(kmsg.ACLOperationWrite), allow(kmsg.ACLOperationDescribe)),
	)
	if err != nil {
		t.Fatalf("start the fake Kafka: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

// openSink opens the sink on c as ingest, with the right password and timeout
// as its write timeout, closed when the test ends. Open's check is bounded by
// that timeout too, so a check that times out is tried again, for up to
// patient: a loaded machine can make one outlast minTimeout.
func openSink(t *testing.T, c *kfake.Cluster, timeout time.Duration) *Sink {
	t.Helper()
	env := fakeEnv(map[string]string{envAddr: c.ListenAddrs()[0], envPassword: ingestPassword, envTimeout: timeout.String()})
	deadline := time.Now().Add(patient)
	s, err := Open(t.Context(), env)
	for errors.Is(err, context.DeadlineExceeded) && time.Now().Before(deadline) {
		s, err = Open(t.Context(), env)
	}
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return s
}

// readRecords returns the topic's first n records, read as admin, failing the
// test unless they come within patient.
func readRecords(t *testing.T, c *kfake.Cluster, n int) []*kgo.Record {
	t.Helper()
	client, err := kgo.NewClient(
		kgo.SeedBrokers(c.ListenAddrs()...),
		kgo.SASL(scram.Auth{User: adminUser, Pass: adminPassword}.AsSha512Mechanism()),
		kgo.ConsumeTopics(topic),
	)
	if err != nil {
		t.Fatalf("make the reading client: %v", err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), patient)
	defer cancel()
	var got []*kgo.Record
	for len(got) < n {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("read %d of the topic's records within %v, want %d", len(got), patient, n)
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			t.Fatalf("read the topic: %v", errs[0].Err)
		}
		got = append(got, fetches.Records()...)
	}
	return got
}

// writeBounded returns what s.Write of records returns, failing the test
// unless it returns within patient, with an error that its bound, the write
// timeout, ended it. A Write left running ends as the test does, when its
// context ends and the sink closes.
func writeBounded(t *testing.T, s *Sink, records []ingest.Record) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- s.Write(t.Context(), records) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Write = %v, want its bound, %v, to end it", err, s.timeout)
		}
		return err
	case <-time.After(patient):
		t.Fatalf("Write hasn't returned after %v, want its bound, %v, to end it", patient, s.timeout)
		return nil
	}
}

// writePatiently writes records through s, failing the test, with what names
// the Write, unless one succeeds within patient. Each try is bounded by the
// sink's write timeout, so one that its bound ends, as a loaded machine can
// make it, is tried again.
func writePatiently(t *testing.T, s *Sink, records []ingest.Record, what string) {
	t.Helper()
	deadline := time.Now().Add(patient)
	err := s.Write(t.Context(), records)
	for errors.Is(err, context.DeadlineExceeded) && time.Now().Before(deadline) {
		err = s.Write(t.Context(), records)
	}
	if err != nil {
		t.Fatalf("%s = %v, want it to succeed within %v", what, err, patient)
	}
}

// writeUntilHeld writes records through writeBounded, each try ended by its
// bound, until held counts a produce the fake Kafka holds, and returns the
// error of the Write after which it does, failing the test unless one is
// held within patient. A loaded machine can end a Write's bound before
// franz-go sends its produce, which leaves nothing in flight, so trying again
// is safe; a produce sent just before its bound ended may reach the fake
// Kafka after Write returns, which costs one more try.
func writeUntilHeld(t *testing.T, s *Sink, records []ingest.Record, held *atomic.Int32) error {
	t.Helper()
	deadline := time.Now().Add(patient)
	for {
		err := writeBounded(t, s, records)
		if held.Load() > 0 {
			return err
		}
		if time.Now().After(deadline) {
			t.Fatalf("no produce reached the fake Kafka within %v: each Write's bound may have ended before franz-go sent it", patient)
		}
	}
}

// requireNoSecret fails the test if err's text holds any of held, naming it by
// its place in held and printing the text with each redacted.
func requireNoSecret(t *testing.T, err error, held ...string) {
	t.Helper()
	if err == nil {
		return
	}
	for i, secret := range held {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error %q holds secret %d", secretstest.Redact(err.Error(), held), i)
		}
	}
}

// The variable the sink's getenv answers with its password is the one
// cmd/kafka's getenv, from prototypes/secrets, answers with what it fetched.
func TestPasswordVariableIsTheSecretsName(t *testing.T) {
	if envPassword != string(secrets.KafkaIngest) {
		t.Errorf("the sink reads its password as %s, want %s, which prototypes/secrets fetches it as", envPassword, secrets.KafkaIngest)
	}
}

// The sink produces to the topic names.sh names, which start-kafka.sh makes
// and kafka-setup.sh's Kafka table reads.
func TestTopicIsNamesShs(t *testing.T) {
	text, err := os.ReadFile("names.sh")
	if err != nil {
		t.Fatalf("read names.sh: %v", err)
	}
	m := regexp.MustCompile(`(?m)^kafka_topic=(\S+)$`).FindSubmatch(text)
	if m == nil || string(m[1]) != topic {
		t.Errorf("names.sh's kafka_topic is %q, want the sink's topic, %s", m, topic)
	}
}

func TestSettingsFromEnvDefaults(t *testing.T) {
	got, err := settingsFromEnv(fakeEnv(map[string]string{envPassword: "p"}))
	if err != nil {
		t.Fatalf("settingsFromEnv: %v", err)
	}
	if want := (settings{addr: "127.0.0.1:9092", password: "p", timeout: 10 * time.Second}); got != want {
		t.Errorf("settingsFromEnv = %+v, want %+v", got, want)
	}
}

// The least timeout allowed is franz-go's least record delivery timeout.
func TestSettingsFromEnvOverrides(t *testing.T) {
	got, err := settingsFromEnv(fakeEnv(map[string]string{envAddr: "127.0.0.2:19092", envPassword: "p", envTimeout: "1s"}))
	if err != nil {
		t.Fatalf("settingsFromEnv: %v", err)
	}
	if want := (settings{addr: "127.0.0.2:19092", password: "p", timeout: time.Second}); got != want {
		t.Errorf("settingsFromEnv = %+v, want %+v", got, want)
	}
}

// Bad settings stop the command, with errors that never quote the address,
// which could hold a password.
func TestSettingsFromEnvRejectsBadSettings(t *testing.T) {
	const leak = "pw-in-addr"
	for _, tt := range []struct {
		desc    string
		env     map[string]string
		wantErr string
	}{
		{"no password", map[string]string{}, envPassword + " is not set"},
		{"a host name", map[string]string{envAddr: leak + ".example:9092", envPassword: "p"}, envAddr},
		{"localhost", map[string]string{envAddr: "localhost:9092", envPassword: "p"}, envAddr},
		{"no port", map[string]string{envAddr: "127.0.0.1", envPassword: "p"}, envAddr},
		{"a URL", map[string]string{envAddr: "tcp://u:" + leak + "@127.0.0.1:9092", envPassword: "p"}, envAddr},
		{"port zero", map[string]string{envAddr: "127.0.0.1:0", envPassword: "p"}, envAddr},
		{"port too big", map[string]string{envAddr: "127.0.0.1:65536", envPassword: "p"}, envAddr},
		{"bad timeout", map[string]string{envTimeout: "soon", envPassword: "p"}, envTimeout},
		{"timeout under a second", map[string]string{envTimeout: "999ms", envPassword: "p"}, envTimeout},
		{"negative timeout", map[string]string{envTimeout: "-1s", envPassword: "p"}, envTimeout},
	} {
		_, err := settingsFromEnv(fakeEnv(tt.env))
		if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
			t.Errorf("%s: settingsFromEnv = %v, want an error naming %s", tt.desc, err, tt.wantErr)
		}
		if err != nil && strings.Contains(err.Error(), leak) {
			t.Errorf("%s: error %q quotes the address", tt.desc, err)
		}
	}
}

// kafkaSetupColumns returns the names of the columns kafka-setup.sh's Kafka
// table lists, in order.
func kafkaSetupColumns(t *testing.T) []string {
	t.Helper()
	text, err := os.ReadFile(setupScript)
	if err != nil {
		t.Fatalf("read %s: %v", setupScript, err)
	}
	m := regexp.MustCompile(`(?m)^columns="([^"]*)"$`).FindSubmatch(text)
	if m == nil {
		t.Fatalf(`%s sets no columns="..." variable, the Kafka table's columns`, setupScript)
	}
	var names []string
	for line := range strings.Lines(string(m[1])) {
		if fields := strings.Fields(line); len(fields) > 0 {
			names = append(names, fields[0])
		}
	}
	return names
}

// jsonKeys returns the keys of value, a JSON object, in order.
func jsonKeys(t *testing.T, value []byte) []string {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(value))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		t.Fatalf("the value starts with %v (%v), want an object", tok, err)
	}
	var keys []string
	for dec.More() {
		tok, err := dec.Token()
		key, ok := tok.(string)
		if err != nil || !ok {
			t.Fatalf("a key of the value is %v (%v), want a string", tok, err)
		}
		keys = append(keys, key)
		var skipped json.RawMessage
		if err := dec.Decode(&skipped); err != nil {
			t.Fatalf("decode %s's value: %v", key, err)
		}
	}
	return keys
}

// A record's JSON has a key for each of the Kafka table's columns, in its
// order, so JSONEachRow fills each column from its own key.
func TestEventValueKeysAreTheKafkaTablesColumns(t *testing.T) {
	value, err := eventValue(testRecord(0))
	if err != nil {
		t.Fatalf("eventValue: %v", err)
	}
	if got, want := jsonKeys(t, value), kafkaSetupColumns(t); len(want) == 0 || !slices.Equal(got, want) {
		t.Errorf("the value's keys\n%q\nwant kafka-setup.sh's columns\n%q", got, want)
	}
}

// Each column's type survives the trip through a record's JSON: decoded
// back, integers, the float, strings that need escaping, the array, the
// props' JSON text and the id are the record's, and times are its instants in
// UTC, to the microsecond, in the layout kafka-setup.sh describes.
func TestEventValueRoundTripsEachType(t *testing.T) {
	east := time.FixedZone("UTC+5", 5*60*60)
	r := testRecord(1)
	r.EnvelopeVersion, r.OSMajor, r.Consent.PolicyVersion, r.SchemaVersion = 1, -7, 1<<62, 1<<53+1
	r.Region = "eu"
	r.Subject = envelope.Subject{Mode: "install", ID: "a \"quoted\" <tag> & \\ line\nü\t"}
	r.Consent.Categories = []string{"essential", "diagnostics"}
	r.SampleRate = 1e-200
	r.Props = json.RawMessage(`{"kind":"crash","source":"watchdog","note":"<a & b>"}`)
	r.SentAt = time.Date(2026, 11, 2, 3, 4, 5, 123456789, east)
	r.EventTime = time.Date(1969, 12, 31, 23, 59, 59, 999999999, time.UTC)
	r.IngestedAt = time.Date(2026, 11, 2, 0, 0, 0, 1000, east)
	value, err := eventValue(r)
	if err != nil {
		t.Fatalf("eventValue: %v", err)
	}
	var got event
	dec := json.NewDecoder(bytes.NewReader(value))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&got); err != nil {
		t.Fatalf("decode the value: %v", err)
	}
	want := event{
		EnvelopeVersion: 1, App: "demo", AppVersion: "1.3.0", Build: "130", Env: "prod", Platform: "android", OSMajor: -7,
		DeviceTier: "mid", NetworkType: "wifi", Region: "eu", Tenant: "0", SubjectMode: "install", SubjectID: r.Subject.ID,
		ConsentPolicyVersion: 1 << 62, ConsentCategories: []string{"essential", "diagnostics"},
		SentAt: "2026-11-01 22:04:05.123456", SDKVersion: "0.1.0", ID: r.ID, Name: "task_completed", SchemaVersion: 1<<53 + 1,
		EventTime: "1969-12-31 23:59:59.999999", Category: "essential", SampleRate: 1e-200, Props: string(r.Props),
		IngestedAt: "2026-11-01 19:00:00.000001",
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("the value decodes to\n%+v\nwant the record's\n%+v", got, want)
	}
	for _, tt := range []struct {
		column  string
		written string
		instant time.Time
	}{{"sent_at", got.SentAt, r.SentAt}, {"event_time", got.EventTime, r.EventTime}, {"ingested_at", got.IngestedAt, r.IngestedAt}} {
		parsed, err := time.Parse(timeLayout, tt.written)
		if want := tt.instant.Truncate(time.Microsecond); err != nil || !parsed.Equal(want) {
			t.Errorf("%s %q parses to %v (%v), want %v", tt.column, tt.written, parsed, err, want)
		}
	}
}

// A record without consent categories, props, a region or a subject id
// writes an empty array and empty strings, which ClickHouse stores as the
// ClickHouse sink stores them, never null.
func TestEventValueWritesAbsentFieldsEmpty(t *testing.T) {
	r := testRecord(2)
	r.Consent.Categories = nil
	value, err := eventValue(r)
	if err != nil {
		t.Fatalf("eventValue: %v", err)
	}
	for _, want := range []string{`"region":""`, `"subject_id":""`, `"consent_categories":[]`, `"props":""`} {
		if !bytes.Contains(value, []byte(want)) {
			t.Errorf("the value %s doesn't hold %s", value, want)
		}
	}
}

// A batch Write returns from is in Kafka already: one record an event, keyed
// by its id, its value the event's JSON, compressed with zstd, signed in as
// ingest with SCRAM-SHA-512, the one mechanism the fake Kafka takes for it.
func TestWriteProducesEachEventKeyedByItsID(t *testing.T) {
	c := newCluster(t)
	s := openSink(t, c, patient)
	records := testRecords(3)
	if err := s.Write(t.Context(), records); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if p := c.PartitionInfo(topic, 0); p == nil || p.HighWatermark != int64(len(records)) {
		t.Fatalf("right after Write, the topic's partition is %+v, want %d records acknowledged", p, len(records))
	}
	for i, got := range readRecords(t, c, len(records)) {
		want, err := eventValue(records[i])
		if err != nil {
			t.Fatalf("eventValue: %v", err)
		}
		if string(got.Key) != records[i].ID || !bytes.Equal(got.Value, want) {
			t.Errorf("record %d is keyed %q with value %s, want keyed %q with value %s", i, got.Key, got.Value, records[i].ID, want)
		}
		if codec := got.Attrs.CompressionType(); codec != zstdCodec {
			t.Errorf("record %d's batch was compressed with codec %d, want zstd's, %d", i, codec, zstdCodec)
		}
	}
}

// A wrong password stops Open with Kafka's refusal of the sign-in, which
// names neither the password nor the broker's address.
func TestOpenRefusesAWrongPassword(t *testing.T) {
	c := newCluster(t)
	addr := c.ListenAddrs()[0]
	s, err := Open(t.Context(), fakeEnv(map[string]string{envAddr: addr, envPassword: clickhousePassword, envTimeout: patient.String()}))
	if s != nil {
		if closeErr := s.Close(); closeErr != nil {
			t.Errorf("Close: %v", closeErr)
		}
	}
	if !errors.Is(err, kerr.SaslAuthenticationFailed) {
		t.Errorf("Open with a wrong password = %v, want %v", err, kerr.SaslAuthenticationFailed)
	}
	_, port, _ := net.SplitHostPort(addr)
	requireNoSecret(t, err, clickhousePassword, addr, port)
}

// A produce Kafka refuses fails the Write with Kafka's error, not a timeout.
func TestWriteFailsWhenKafkaRefusesTheRecords(t *testing.T) {
	c := newCluster(t)
	s := openSink(t, c, patient)
	c.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Produce}, Topic: topic, Err: kerr.TopicAuthorizationFailed, Count: -1})
	if err := s.Write(t.Context(), testRecords(2)); !errors.Is(err, kerr.TopicAuthorizationFailed) {
		t.Errorf("Write = %v, want %v", err, kerr.TopicAuthorizationFailed)
	}
}

// A broker that's gone fails the Write by its bound, with an error that
// names no address.
func TestWriteGivesUpOnABrokerThatsGone(t *testing.T) {
	c := newCluster(t)
	s := openSink(t, c, minTimeout)
	addr := c.ListenAddrs()[0]
	c.Close()
	err := writeBounded(t, s, testRecords(2))
	_, port, _ := net.SplitHostPort(addr)
	requireNoSecret(t, err, ingestPassword, addr, port)
}

// A broker that takes the produce and never answers fails the Write by the
// Write's own bound, whose cause it returns: the idempotent producer may fail
// a record it has sent. franz-go's delivery timeout isn't checked while a
// produce is in flight, so without that bound the Write would end only at the
// produce's read deadline, about 20 s. A first Write readies the metadata,
// the producer ID and the produce connection, so the held Write sends its
// produce at once.
func TestWriteGivesUpOnABrokerThatNeverAnswers(t *testing.T) {
	c := newCluster(t)
	s := openSink(t, c, minTimeout)
	records := testRecords(4)
	writePatiently(t, s, records[:2], "the first Write")
	var held atomic.Int32
	c.ControlKey(kmsg.Produce.Int16(), func(kmsg.Request) (kmsg.Response, error, bool) {
		held.Add(1)
		c.KeepControl()
		// No answer, to this request or any later one on its connection.
		return nil, nil, true
	})
	err := writeUntilHeld(t, s, records[2:], &held)
	if !errors.Is(err, s.timedOut) {
		t.Errorf("the held Write = %v, want its own bound's cause, %v", err, s.timedOut)
	}
	requireNoSecret(t, err, ingestPassword)
}

// A Write after one that Kafka never answered, which its bound ended,
// succeeds once Kafka answers again: franz-go bumps its producer's epoch
// before producing again, since Kafka may hold the records it cancelled. A
// first Write readies the metadata, the producer ID and the produce
// connection, so the held Write sends its produce at once.
func TestWriteSucceedsOnceKafkaAnswersAgain(t *testing.T) {
	c := newCluster(t)
	s := openSink(t, c, minTimeout)
	records := testRecords(7)
	first, unanswered, after := records[:2], records[2:4], records[4:]
	var holding atomic.Bool
	var held atomic.Int32
	c.ControlKey(kmsg.Produce.Int16(), func(kmsg.Request) (kmsg.Response, error, bool) {
		if !holding.Load() {
			return nil, nil, false
		}
		held.Add(1)
		c.KeepControl()
		// No answer, to this request or any later one on its connection.
		return nil, nil, true
	})
	writePatiently(t, s, first, "the first Write")
	holding.Store(true)
	// Holding ends only once a produce is counted, so one Write's produce
	// went unanswered.
	_ = writeUntilHeld(t, s, unanswered, &held)
	holding.Store(false)
	writePatiently(t, s, after, "Write once Kafka answers again")
	requireTopicHolds(t, c, after)
}

// requireTopicHolds fails the test unless the topic holds each of records,
// keyed by its id, with its event's JSON as its value, beside any others.
func requireTopicHolds(t *testing.T, c *kfake.Cluster, records []ingest.Record) {
	t.Helper()
	p := c.PartitionInfo(topic, 0)
	if p == nil || p.HighWatermark < int64(len(records)) {
		t.Fatalf("the topic's partition is %+v, want at least %d records", p, len(records))
	}
	values := map[string][]byte{}
	for _, got := range readRecords(t, c, int(p.HighWatermark)) {
		values[string(got.Key)] = got.Value
	}
	for _, r := range records {
		want, err := eventValue(r)
		if err != nil {
			t.Fatalf("eventValue: %v", err)
		}
		if got, ok := values[r.ID]; !ok || !bytes.Equal(got, want) {
			t.Errorf("the topic holds a record keyed %s: %t, with value %s; want one, with value %s", r.ID, ok, got, want)
		}
	}
}

// Close sends a record the client holds before it ends the client: the
// record, whose answer the fake Kafka holds back, is acknowledged by the time
// Close returns.
func TestCloseFlushesWhatTheClientHolds(t *testing.T) {
	c := newCluster(t)
	s, err := Open(t.Context(), fakeEnv(map[string]string{envAddr: c.ListenAddrs()[0], envPassword: ingestPassword, envTimeout: patient.String()}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	closed := s.client.Context().Done()
	arrived := make(chan struct{})
	var once sync.Once
	c.ControlKey(kmsg.Produce.Int16(), func(kmsg.Request) (kmsg.Response, error, bool) {
		once.Do(func() { close(arrived) })
		// Answered after heldFor, or once the client ends: a Close that
		// doesn't flush ends it first, failing the record.
		c.SleepControl(func() {
			select {
			case <-closed:
			case <-time.After(heldFor):
			}
		})
		return nil, nil, false
	})
	result := make(chan error, 1)
	s.client.Produce(t.Context(), &kgo.Record{Topic: topic, Value: []byte("{}")}, func(_ *kgo.Record, err error) { result <- err })
	select {
	case <-arrived:
	case <-time.After(patient):
		t.Fatalf("the produce didn't reach the fake Kafka within %v", patient)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case err := <-result:
		if err != nil {
			t.Errorf("the record held at Close failed with %v, want it acknowledged", err)
		}
	default:
		t.Error("Close returned before the record it held was answered")
	}
}

// describeFailure keeps a failure's kind, a Kafka error code or a timeout,
// and drops what franz-go's or the broker's text adds: an address, a
// broker's message.
func TestDescribeFailureKeepsNoAddressOrMessage(t *testing.T) {
	const addr = "203.0.113.7:9092"
	refused := &net.OpError{Op: "dial", Net: "tcp", Addr: &net.TCPAddr{IP: net.IPv4(203, 0, 113, 7), Port: 9092}, Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
	for _, tt := range []struct {
		desc string
		err  error
		want error
		text string
	}{
		{"a Kafka error with the broker's message", fmt.Errorf("%w: user ingest at %s", kerr.SaslAuthenticationFailed, addr), kerr.SaslAuthenticationFailed, kerr.SaslAuthenticationFailed.Error()},
		{"a delivery timeout with its last error", fmt.Errorf("%w, last err: %w", kgo.ErrRecordTimeout, refused), context.DeadlineExceeded, ""},
		{"a refused dial", fmt.Errorf("unable to dial: %w", refused), syscall.ECONNREFUSED, "network failure: " + syscall.ECONNREFUSED.Error()},
		{"a closed connection", fmt.Errorf("read from %s: %w", addr, io.EOF), nil, "connection closed before the answer"},
		{"the client closed", kgo.ErrClientClosed, kgo.ErrClientClosed, kgo.ErrClientClosed.Error()},
		{"anything else", fmt.Errorf("broker %s said no", addr), nil, "request failed"},
	} {
		got := describeFailure(context.Background(), tt.err)
		if tt.want != nil && !errors.Is(got, tt.want) {
			t.Errorf("%s: describeFailure = %v, want it wrapping %v", tt.desc, got, tt.want)
		}
		if tt.text != "" && got.Error() != tt.text {
			t.Errorf("%s: describeFailure = %q, want %q", tt.desc, got, tt.text)
		}
		if strings.Contains(got.Error(), "203.0.113.7") || strings.Contains(got.Error(), "ingest") {
			t.Errorf("%s: describeFailure = %q, which names the address or the user", tt.desc, got)
		}
	}
}

// A failure the write's context caused is that context's cause, whatever
// franz-go reported.
func TestDescribeFailureGivesTheContextsCause(t *testing.T) {
	cause := errors.New("no answer within 1s")
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(cause)
	if got := describeFailure(ctx, kgo.ErrClientClosed); !errors.Is(got, cause) {
		t.Errorf("describeFailure = %v, want the context's cause, %v", got, cause)
	}
}
