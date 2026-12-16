package clickhouse

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"

	"github.com/greenm0nk/telemetry/prototypes/envelope"
	"github.com/greenm0nk/telemetry/prototypes/ingest"
	"github.com/greenm0nk/telemetry/prototypes/secrets"
	"github.com/greenm0nk/telemetry/prototypes/secrets/secretstest"
)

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

// fakeBatch is a prepared INSERT that keeps what's appended. Its Send runs
// send, if set; Append fails with appendErr, or panics with appendPanic, if
// set; Abort of an unsent batch fails with abortErr, if set. Like
// clickhouse-go's, once sent, by Send or Abort, it's finished.
type fakeBatch struct {
	ctx         context.Context
	rows        [][]any
	appendErr   error
	appendPanic any
	abortErr    error
	send        func(ctx context.Context) error
	sends       int
	aborts      int
	sent        bool
}

func (b *fakeBatch) Append(v ...any) error {
	if b.appendPanic != nil {
		panic(b.appendPanic)
	}
	if b.appendErr != nil {
		return b.appendErr
	}
	b.rows = append(b.rows, v)
	return nil
}

func (b *fakeBatch) Send() error {
	b.sends++
	b.sent = true
	if b.send != nil {
		return b.send(b.ctx)
	}
	return nil
}

func (b *fakeBatch) Abort() error {
	b.aborts++
	if b.sent {
		return clickhouse.ErrBatchAlreadySent
	}
	b.sent = true
	return b.abortErr
}

// fakeRow answers a query with one value, or fails with err.
type fakeRow struct {
	value uint8
	err   error
}

func (r fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	p, ok := dest[0].(*uint8)
	if !ok {
		return fmt.Errorf("scan into %T, want *uint8", dest[0])
	}
	*p = r.value
	return nil
}

// fakeConn is a connection whose calls answer as its fields say, and that
// records the queries it's given and the batch it prepares.
type fakeConn struct {
	pingErr    error
	row        fakeRow
	prepareErr error
	closeErr   error
	batch      *fakeBatch
	queries    []string
	closes     int
}

func (c *fakeConn) Ping(context.Context) error { return c.pingErr }

func (c *fakeConn) queryRow(_ context.Context, query string) row {
	c.queries = append(c.queries, query)
	return c.row
}

func (c *fakeConn) prepareBatch(ctx context.Context, query string) (batch, error) {
	c.queries = append(c.queries, query)
	if c.prepareErr != nil {
		return nil, c.prepareErr
	}
	c.batch.ctx = ctx
	return c.batch, nil
}

func (c *fakeConn) Close() error {
	c.closes++
	return c.closeErr
}

// newFakeSink returns a sink on a fake connection whose batch is b.
func newFakeSink(b *fakeBatch, timeout time.Duration) (*Sink, *fakeConn) {
	c := &fakeConn{batch: b}
	return newSink(c, settings{timeout: timeout}), c
}

func TestWriteAppendsEachRecordThenSendsOnce(t *testing.T) {
	b := &fakeBatch{}
	sink, c := newFakeSink(b, time.Minute)
	records := testRecords(3)
	if err := sink.Write(t.Context(), records); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if !slices.Equal(c.queries, []string{insertQuery}) {
		t.Errorf("queries %q, want the insert alone", c.queries)
	}
	if len(b.rows) != len(records) {
		t.Fatalf("appended %d rows, want %d", len(b.rows), len(records))
	}
	for i, r := range records {
		if !slices.EqualFunc(b.rows[i], rowValues(r), equalValue) {
			t.Errorf("row %d = %v, want %v", i, b.rows[i], rowValues(r))
		}
	}
	if b.sends != 1 || b.aborts != 1 {
		t.Errorf("Send ran %d times and Abort %d, want each once, Abort after Send", b.sends, b.aborts)
	}
}

// equalValue reports whether two appended values are equal, comparing
// slices and times by value.
func equalValue(a, b any) bool {
	switch a := a.(type) {
	case []string:
		bs, ok := b.([]string)
		return ok && slices.Equal(a, bs)
	case time.Time:
		bt, ok := b.(time.Time)
		return ok && a.Equal(bt)
	}
	return a == b
}

// The insert runs synchronously, with a deduplication token, so a retry of a
// stored batch isn't stored twice.
func TestInsertSettings(t *testing.T) {
	got := insertSettings("token-1")
	want := clickhouse.Settings{"async_insert": 0, "insert_deduplication_token": "token-1"}
	if len(got) != len(want) || got["async_insert"] != want["async_insert"] || got["insert_deduplication_token"] != want["insert_deduplication_token"] {
		t.Errorf("insertSettings = %v, want %v", got, want)
	}
}

// stallUntilDone is a Send that answers only once its context is done, with
// the context's error, as clickhouse-go's does.
func stallUntilDone(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

// A write that outlasts the timeout is given up and its INSERT aborted, and
// the error names the timeout.
func TestWriteGivesUpAfterTheTimeout(t *testing.T) {
	b := &fakeBatch{send: stallUntilDone}
	sink, _ := newFakeSink(b, 50*time.Millisecond)
	start := time.Now()
	err := sink.Write(t.Context(), testRecords(1))
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "insert into ClickHouse: no answer within 50ms") {
		t.Errorf("Write to a ClickHouse that doesn't answer = %v, want the timeout named", err)
	}
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Errorf("Write returned after %v, want soon after the 50ms timeout", elapsed)
	}
	if b.aborts != 1 {
		t.Errorf("Abort ran %d times, want once", b.aborts)
	}
}

// A write in flight when the service stops returns with the cancellation.
func TestWriteReturnsWhenItsContextIsCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	b := &fakeBatch{send: func(ctx context.Context) error {
		// The service stops while the insert is in flight.
		cancel()
		return stallUntilDone(ctx)
	}}
	sink, _ := newFakeSink(b, time.Minute)
	err := sink.Write(ctx, testRecords(1))
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Write cancelled in flight = %v, want context.Canceled", err)
	}
	if b.aborts != 1 {
		t.Errorf("Abort ran %d times, want once", b.aborts)
	}
}

// Abort runs once on every path out of Write after the INSERT is prepared:
// an append that fails, a send that fails, and an append that panics.
func TestWriteAbortsTheInsertOnEveryPath(t *testing.T) {
	tests := []struct {
		desc string
		b    *fakeBatch
	}{
		{"append fails", &fakeBatch{appendErr: errors.New("invalid UUID format")}},
		{"send fails", &fakeBatch{send: func(context.Context) error { return io.EOF }}},
		{"append panics", &fakeBatch{appendPanic: "column buffer corrupt"}},
	}
	for _, tt := range tests {
		panicked, err := writeRecovering(t, tt.b)
		if err == nil && panicked == nil {
			t.Errorf("%s: Write succeeded, want it to fail", tt.desc)
		}
		if tt.b.aborts != 1 {
			t.Errorf("%s: Abort ran %d times, want once", tt.desc, tt.b.aborts)
		}
	}
}

// writeRecovering writes a record through a sink on b and returns what Write
// panicked with, or its error.
func writeRecovering(t *testing.T, b *fakeBatch) (panicked any, err error) {
	t.Helper()
	sink, _ := newFakeSink(b, time.Minute)
	defer func() { panicked = recover() }()
	return nil, sink.Write(t.Context(), testRecords(1))
}

// An INSERT that can't be prepared has nothing to abort.
func TestWriteFailsWhenTheInsertCantBePrepared(t *testing.T) {
	sink, c := newFakeSink(&fakeBatch{}, time.Minute)
	c.prepareErr = &clickhouse.Exception{Code: 60, Name: "DB::Exception", Message: "Table telemetry.events does not exist"}
	err := sink.Write(t.Context(), testRecords(1))
	if err == nil || err.Error() != "insert into ClickHouse: server exception 60 (DB::Exception)" {
		t.Errorf("Write = %v, want the exception's code and name", err)
	}
	if c.batch.aborts != 0 {
		t.Errorf("Abort ran %d times on a batch never prepared, want none", c.batch.aborts)
	}
}

// Secrets that must never reach an error's text: a value a row held, the
// server's address and the database it named.
const (
	secretValue = "demo-secret-value"
	secretAddr  = "10.1.2.3"
	secretDB    = "secret_db"
)

// Each kind of failure is described by what's safe in it, never by the
// driver's text.
func TestWriteDescribesEachFailureWithoutItsText(t *testing.T) {
	addr := &net.TCPAddr{IP: net.ParseIP(secretAddr), Port: 9000}
	tests := []struct {
		desc string
		b    *fakeBatch
		want string
	}{
		{
			desc: "server exception",
			b: &fakeBatch{send: func(context.Context) error {
				return &clickhouse.Exception{Code: 27, Name: "DB::Exception", Message: "Cannot parse input: '" + secretValue + "'"}
			}},
			want: "insert into ClickHouse: server exception 27 (DB::Exception)",
		},
		{
			desc: "network failure",
			b: &fakeBatch{send: func(context.Context) error {
				return fmt.Errorf("handshake: failed to read packet from %s (conn_id=1, auth_db=%s): %w", addr, secretDB,
					&net.OpError{Op: "read", Net: "tcp", Addr: addr, Err: &os.SyscallError{Syscall: "read", Err: syscall.ECONNRESET}})
			}},
			want: "insert into ClickHouse: network read failed: " + syscall.ECONNRESET.Error(),
		},
		{
			desc: "connection closed",
			b: &fakeBatch{send: func(context.Context) error {
				return fmt.Errorf("read: failed to read packet from %s: %w", addr, io.EOF)
			}},
			want: "insert into ClickHouse: connection closed before the answer",
		},
		{
			desc: "anything else",
			b: &fakeBatch{send: func(context.Context) error {
				return fmt.Errorf("clickhouse [send]: settings for %s at %s", secretDB, addr)
			}},
			want: "insert into ClickHouse: request failed",
		},
		{
			desc: "a value its column can't hold",
			b:    &fakeBatch{appendErr: fmt.Errorf("clickhouse [AppendRow]: id invalid UUID: %q", secretValue)},
			want: "insert into ClickHouse: event 1 of 1: a value its column can't hold",
		},
	}
	for _, tt := range tests {
		sink, _ := newFakeSink(tt.b, time.Minute)
		err := sink.Write(t.Context(), testRecords(1))
		if err == nil || err.Error() != tt.want {
			t.Errorf("%s: Write = %v, want %q", tt.desc, err, tt.want)
		}
	}
}

// An abort that fails after an append failed adds its failure to Write's
// error, beside the append's, each described by what's safe in it: the abort
// error's text names the server's address.
func TestWriteDescribesAFailedAbortWithoutItsText(t *testing.T) {
	addr := net.JoinHostPort(secretAddr, "9000")
	b := &fakeBatch{
		appendErr: fmt.Errorf("clickhouse [AppendRow]: id invalid UUID: %q", secretValue),
		abortErr:  fmt.Errorf("close %s: %w", addr, io.EOF),
	}
	sink, _ := newFakeSink(b, time.Minute)
	err := sink.Write(t.Context(), testRecords(1))
	want := "insert into ClickHouse: event 1 of 1: a value its column can't hold\n" +
		"abort insert: connection closed before the answer"
	if err == nil || err.Error() != want {
		t.Errorf("Write = %v, want %q", err, want)
	}
	requireNoSecrets(t, err, addr)
}

func TestDescribeFailureNamesTheFailureWithoutItsText(t *testing.T) {
	tests := []struct {
		desc string
		err  error
		want string
	}{
		{
			desc: "host not found",
			err: fmt.Errorf("dial %s: %w", secretAddr, &net.OpError{
				Op: "dial", Net: "tcp",
				Err: &net.DNSError{Err: "no such host", Name: secretAddr, IsNotFound: true},
			}),
			want: "host name not resolved",
		},
		{
			desc: "host name lookup timed out",
			err:  lookupTimeout(),
			want: "host name not resolved in time: i/o timeout",
		},
		{
			desc: "connection refused",
			err: &net.OpError{
				Op: "dial", Net: "tcp", Addr: &net.TCPAddr{IP: net.ParseIP(secretAddr), Port: 9000},
				Err: &os.SyscallError{Syscall: "connect", Err: syscall.ECONNREFUSED},
			},
			want: "network dial failed: " + syscall.ECONNREFUSED.Error(),
		},
		{
			desc: "network failure with no error number",
			err:  &net.OpError{Op: "write", Net: "tcp", Err: errors.New("broken pipe to " + secretAddr)},
			want: "network write failed",
		},
		{
			desc: "handshake read timed out",
			err:  handshakeTimeout(),
			want: "network read timed out: i/o timeout",
		},
		{
			desc: "dial timed out",
			err:  dialTimeout(),
			want: "network dial timed out: i/o timeout",
		},
		{
			desc: "no connection free in time",
			err:  clickhouse.ErrAcquireConnTimeout,
			want: "no connection free in time: context deadline exceeded",
		},
		{
			desc: "TLS handshake cut off by the dial timeout",
			err:  context.DeadlineExceeded,
			want: "TLS handshake not done in time: context deadline exceeded",
		},
		{
			desc: "nested exception",
			err:  fmt.Errorf("query: %w", &clickhouse.Exception{Code: 516, Name: "DB::Exception", Message: "ingest: Authentication failed"}),
			want: "server exception 516 (DB::Exception)",
		},
	}
	for _, tt := range tests {
		if got := describeFailure(t.Context(), tt.err); got.Error() != tt.want {
			t.Errorf("%s: describeFailure = %q, want %q", tt.desc, got, tt.want)
		}
	}
}

// The system's error number stays in the chain, so a caller can test for it.
func TestDescribeFailureKeepsTheErrorNumber(t *testing.T) {
	err := describeFailure(t.Context(), &net.OpError{Op: "dial", Net: "tcp", Err: &os.SyscallError{Syscall: "connect", Err: syscall.ECONNREFUSED}})
	if !errors.Is(err, syscall.ECONNREFUSED) {
		t.Errorf("describeFailure = %v, want it to wrap ECONNREFUSED", err)
	}
}

// handshakeTimeout is a new connection's handshake read cut off by the
// deadline clickhouse-go sets on it, DialTimeout from the start, as the driver
// gives it: its text names the server's address and the database.
func handshakeTimeout() error {
	addr := &net.TCPAddr{IP: net.ParseIP(secretAddr), Port: 9000}
	return fmt.Errorf("handshake: failed to read packet from %s (conn_id=1, auth_db=%s): %w", addr, secretDB,
		&net.OpError{Op: "read", Net: "tcp", Addr: addr, Err: os.ErrDeadlineExceeded})
}

// timeoutError is an error that timed out, as net's own for a dial that
// outlasts its timeout, whose type isn't exported. Its text names the server's
// address.
type timeoutError struct{}

func (timeoutError) Error() string { return "dial " + secretAddr + ": i/o timeout" }
func (timeoutError) Timeout() bool { return true }

// dialTimeout is a new connection's dial that outlasted DialTimeout, as
// net.DialTimeout gives it.
func dialTimeout() error {
	return &net.OpError{Op: "dial", Net: "tcp", Addr: &net.TCPAddr{IP: net.ParseIP(secretAddr), Port: 9000}, Err: timeoutError{}}
}

// lookupTimeout is a new connection's dial whose host name lookup outlasted
// DialTimeout, as Go's dialer gives it: the resolver's error in an OpError.
// Its text names the host.
func lookupTimeout() error {
	return &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "i/o timeout", Name: secretAddr, IsTimeout: true}}
}

// isTimeout reports whether err is a timeout as a caller tells one, as the
// service's error.type does: context.DeadlineExceeded, or a net.Error that
// timed out.
func isTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	netErr, ok := errors.AsType[net.Error](err)
	return ok && netErr.Timeout()
}

// A timeout on one of the driver's own deadlines, which leave the call's
// context live, is still a timeout once described: a new connection's
// handshake, dial or host name lookup, or the wait for a free connection.
func TestDescribeFailureKeepsTheDriversTimeoutsTimeouts(t *testing.T) {
	tests := []struct {
		desc string
		err  error
	}{
		{"handshake read timed out", handshakeTimeout()},
		{"dial timed out", dialTimeout()},
		{"host name lookup timed out", lookupTimeout()},
		{"no connection free in time", clickhouse.ErrAcquireConnTimeout},
	}
	for _, tt := range tests {
		err := describeFailure(t.Context(), tt.err)
		if !isTimeout(err) {
			t.Errorf("%s: describeFailure = %v, want a timeout", tt.desc, err)
		}
		requireNoSecrets(t, err)
	}
}

// A write whose new connection's handshake times out on the driver's own
// deadline, well before the write's, fails as a timeout.
func TestWriteFailsAsATimeoutWhenTheDriverTimesOut(t *testing.T) {
	sink, c := newFakeSink(&fakeBatch{}, time.Minute)
	c.prepareErr = handshakeTimeout()
	err := sink.Write(t.Context(), testRecords(1))
	if !isTimeout(err) {
		t.Errorf("Write = %v, want a timeout", err)
	}
	requireNoSecrets(t, err)
}

func TestCheckFindsTheTable(t *testing.T) {
	tests := []struct {
		desc    string
		conn    fakeConn
		wantErr string
	}{
		{"table exists", fakeConn{row: fakeRow{value: 1}}, ""},
		{"table missing", fakeConn{row: fakeRow{value: 0}}, "check ClickHouse: table events is missing from the database CLICKHOUSE_DATABASE names"},
		{
			"user refused",
			fakeConn{pingErr: &clickhouse.Exception{Code: 516, Name: "DB::Exception", Message: "ingest: Authentication failed: password is incorrect"}},
			"check ClickHouse: ping: server exception 516 (DB::Exception)",
		},
		{
			"query fails",
			fakeConn{row: fakeRow{err: fmt.Errorf("read from %s: %w", secretAddr, io.ErrUnexpectedEOF)}},
			"check ClickHouse: find table events: connection closed before the answer",
		},
	}
	for _, tt := range tests {
		err := newSink(&tt.conn, settings{timeout: time.Minute}).check(t.Context())
		if tt.wantErr == "" && err != nil {
			t.Errorf("%s: check = %v, want nil", tt.desc, err)
		}
		if tt.wantErr != "" && (err == nil || !strings.HasPrefix(err.Error(), tt.wantErr)) {
			t.Errorf("%s: check = %v, want an error starting %q", tt.desc, err, tt.wantErr)
		}
		requireNoSecrets(t, err, "password", "Authentication")
	}
}

// requireNoSecrets fails the test if err's text holds a secret, or any of
// also. It names a secret it finds by its place in that list, and prints the
// error with every secret redacted, so a real password a caller passes never
// reaches the test's output.
func requireNoSecrets(t testing.TB, err error, also ...string) {
	t.Helper()
	if err == nil {
		return
	}
	secrets := append([]string{secretValue, secretAddr, secretDB}, also...)
	text := err.Error()
	for i, secret := range secrets {
		if strings.Contains(text, secret) {
			t.Errorf("error %q holds secret %d, counting from 0 through secretValue, secretAddr, secretDB, then the caller's", secretstest.Redact(text, secrets), i)
		}
	}
}

// errorsT is a testing.TB that keeps the errors a helper reports, so a test
// can check what the helper would print.
type errorsT struct {
	testing.TB
	errors []string
}

func (e *errorsT) Helper() {}

func (e *errorsT) Errorf(format string, args ...any) {
	e.errors = append(e.errors, fmt.Sprintf(format, args...))
}

// requireNoSecrets finds each secret an error holds, and reports it without
// its value, the error's text redacted. The password appears twice, so a
// redact that replaces only a secret's first copy fails.
func TestRequireNoSecretsReportsASecretWithoutItsValue(t *testing.T) {
	const password = "pw-0000000000"
	addr := net.JoinHostPort(secretAddr, "9000")
	e := &errorsT{TB: t}
	requireNoSecrets(e, fmt.Errorf("dial %s as ingest with %s (retry %s)", addr, password, password), password, addr)
	if len(e.errors) != 3 {
		t.Fatalf("reported %d errors, want 3: secretAddr, the password and the address", len(e.errors))
	}
	for i, reported := range e.errors {
		if strings.Contains(reported, password) || strings.Contains(reported, secretAddr) || strings.Contains(reported, "9000") {
			t.Errorf("error %d reported holds a secret, want each redacted", i)
		}
		if !strings.Contains(reported, "dial "+secretstest.Redacted+" as ingest with "+secretstest.Redacted+" (retry "+secretstest.Redacted+")") {
			t.Errorf("error %d reported doesn't show the error's text with every copy redacted", i)
		}
	}
}

func TestCheckAsksForTheTable(t *testing.T) {
	c := &fakeConn{row: fakeRow{value: 1}}
	if err := newSink(c, settings{timeout: time.Minute}).check(t.Context()); err != nil {
		t.Fatalf("check: %v", err)
	}
	if want := []string{"EXISTS TABLE events"}; !slices.Equal(c.queries, want) {
		t.Errorf("queries %q, want %q", c.queries, want)
	}
}

func TestCloseClosesTheConnectionsWithoutTheirErrorsText(t *testing.T) {
	c := &fakeConn{closeErr: fmt.Errorf("close %s: %w", secretAddr, &net.OpError{Op: "close", Net: "tcp", Err: errors.New("use of closed connection")})}
	err := newSink(c, settings{timeout: time.Minute}).Close()
	if c.closes != 1 || err == nil || err.Error() != "close ClickHouse connections: network close failed" {
		t.Errorf("Close = %v after %d closes, want one close and its failure named", err, c.closes)
	}
}

// The driver gets the native protocol, no compression, a small pool, and a
// dial bound that keeps a new connection within a write's, and logs nothing.
// It dials in TLS 1.2 or later, trusting the settings' CA alone, for the host
// it dials, with no dialer of the sink's, which the driver would use in place
// of TLS.
func TestNativeOptions(t *testing.T) {
	cfg := settings{addr: defaultAddr, user: "ingest", password: "p", roots: x509.NewCertPool(), database: "telemetry", timeout: 7 * time.Second}
	got := nativeOptions(cfg)
	if got.TLS == nil || got.DialContext != nil {
		t.Fatalf("TLS %v, a dialer of its own %t; want the driver to dial in TLS", got.TLS, got.DialContext != nil)
	}
	if got.TLS.RootCAs != cfg.roots || got.TLS.InsecureSkipVerify || got.TLS.ServerName != "" || got.TLS.MinVersion != tls.VersionTLS12 {
		t.Errorf("TLS trusts the settings' CA %t, skips the check %t, for the host %q, from version %#x; want its CA, the check, the host dialed and TLS 1.2",
			got.TLS.RootCAs == cfg.roots, got.TLS.InsecureSkipVerify, got.TLS.ServerName, got.TLS.MinVersion)
	}
	if got.Protocol != clickhouse.Native || !slices.Equal(got.Addr, []string{cfg.addr}) {
		t.Errorf("protocol %v at %v, want native at %s", got.Protocol, got.Addr, cfg.addr)
	}
	if got.Auth != (clickhouse.Auth{Database: "telemetry", Username: "ingest", Password: "p"}) {
		t.Errorf("auth %+v, want the settings' database, user and password", got.Auth)
	}
	if got.Compression == nil || got.Compression.Method != clickhouse.CompressionNone {
		t.Errorf("compression %+v, want none", got.Compression)
	}
	if got.Logger != nil {
		t.Error("the driver has a logger, want its logging off")
	}
	// Connect and handshake each get the dial timeout, so half the write's.
	if want := cfg.timeout / 2; got.DialTimeout != want || got.MaxOpenConns != 2 || got.MaxIdleConns != 1 {
		t.Errorf("dial timeout %v, pool %d open and %d idle; want %v, 2 and 1", got.DialTimeout, got.MaxOpenConns, got.MaxIdleConns, want)
	}
}

// fakeEnv returns a getenv that reads env.
func fakeEnv(env map[string]string) func(string) string {
	return func(key string) string { return env[key] }
}

// The variables the sink's getenv answers with its password and its CA's
// certificate are the ones cmd/clickhouse's getenv, from prototypes/secrets,
// answers with what it fetched.
func TestFetchedVariablesAreTheSecretsNames(t *testing.T) {
	if envPassword != string(secrets.ClickHouseIngest) {
		t.Errorf("the sink reads its password as %s, want %s, which prototypes/secrets fetches it as", envPassword, secrets.ClickHouseIngest)
	}
	if envCACert != string(secrets.ClickHouseCA) {
		t.Errorf("the sink reads its CA's certificate as %s, want %s, which prototypes/secrets fetches it as", envCACert, secrets.ClickHouseCA)
	}
}

// requireRoots fails the test unless got trusts the CA whose certificate is
// ca, and no other, then returns got without its pool, so the rest compares by
// value.
func requireRoots(t *testing.T, got settings, ca string) settings {
	t.Helper()
	want := x509.NewCertPool()
	want.AppendCertsFromPEM([]byte(ca))
	if got.roots == nil || !got.roots.Equal(want) {
		t.Errorf("the sink doesn't trust %s's CA alone", envCACert)
	}
	got.roots = nil
	return got
}

func TestSettingsFromEnvDefaults(t *testing.T) {
	ca := secretstest.NewCA(t).PEM
	got, err := settingsFromEnv(fakeEnv(map[string]string{envPassword: "p", envCACert: ca}))
	if err != nil {
		t.Fatalf("settingsFromEnv: %v", err)
	}
	got = requireRoots(t, got, ca)
	want := settings{
		addr: "127.0.0.1:9440", user: "ingest", password: "p", database: "telemetry", timeout: 10 * time.Second,
		grouping: ingest.Grouping{MaxBatches: 100},
	}
	if got != want {
		t.Errorf("settingsFromEnv = %+v, want %+v", got, want)
	}
}

func TestSettingsFromEnvOverrides(t *testing.T) {
	ca := secretstest.NewCA(t).PEM
	got, err := settingsFromEnv(fakeEnv(map[string]string{
		envAddr:          "clickhouse.example:19440",
		envUser:          "writer",
		envPassword:      "p",
		envCACert:        ca,
		envDatabase:      "other",
		envTimeout:       "250ms",
		envInsertBatches: "7",
		envInsertWait:    "25ms",
	}))
	if err != nil {
		t.Fatalf("settingsFromEnv: %v", err)
	}
	got = requireRoots(t, got, ca)
	want := settings{
		addr: "clickhouse.example:19440", user: "writer", password: "p", database: "other", timeout: 250 * time.Millisecond,
		grouping: ingest.Grouping{MaxBatches: 7, Wait: 25 * time.Millisecond},
	}
	if got != want {
		t.Errorf("settingsFromEnv = %+v, want %+v", got, want)
	}
}

// The grouping's bounds are allowed: one batch an insert, and no wait.
func TestSettingsFromEnvAllowsTheGroupingsBounds(t *testing.T) {
	got, err := settingsFromEnv(fakeEnv(map[string]string{envPassword: "p", envCACert: secretstest.NewCA(t).PEM, envInsertBatches: "1", envInsertWait: "0s"}))
	if err != nil {
		t.Fatalf("settingsFromEnv: %v", err)
	}
	if want := (ingest.Grouping{MaxBatches: 1}); got.grouping != want {
		t.Errorf("grouping %+v, want %+v", got.grouping, want)
	}
}

// The sink asks the writer for the grouping its settings give.
func TestSinkGroupsAsItsSettingsSay(t *testing.T) {
	want := ingest.Grouping{MaxBatches: 7, Wait: 25 * time.Millisecond}
	if got := newSink(&fakeConn{}, settings{timeout: time.Minute, grouping: want}).Grouping(); got != want {
		t.Errorf("Grouping() = %+v, want %+v", got, want)
	}
}

// Bad settings stop the command, with errors that never quote the address,
// which could hold a password, nor what stands in the CA's certificate's
// place, which could be a key.
func TestSettingsFromEnvRejectsBadSettings(t *testing.T) {
	const leak = "pw-in-addr"
	tests := []struct {
		desc string
		// env is what differs from settings the sink takes.
		env     map[string]string
		wantErr string
	}{
		{"no password", map[string]string{envPassword: ""}, envPassword + " is not set"},
		{"no CA", map[string]string{envCACert: ""}, envCACert + " holds no PEM certificate"},
		{"a CA that's no certificate", map[string]string{envCACert: leak}, envCACert + " holds no PEM certificate"},
		{"no port", map[string]string{envAddr: leak + ".example"}, envAddr},
		{"no host", map[string]string{envAddr: ":9440"}, envAddr},
		{"a URL", map[string]string{envAddr: "tcp://u:" + leak + "@127.0.0.1:9440"}, envAddr},
		{"port not a number", map[string]string{envAddr: "127.0.0.1:" + leak}, envAddr},
		{"port zero", map[string]string{envAddr: "127.0.0.1:0"}, envAddr},
		{"port too big", map[string]string{envAddr: "127.0.0.1:65536"}, envAddr},
		{"bad timeout", map[string]string{envTimeout: "soon"}, envTimeout},
		{"zero timeout", map[string]string{envTimeout: "0s"}, envTimeout},
		{"negative timeout", map[string]string{envTimeout: "-1s"}, envTimeout},
	}
	ca := secretstest.NewCA(t).PEM
	for _, tt := range tests {
		env := map[string]string{envPassword: "p", envCACert: ca}
		maps.Copy(env, tt.env)
		_, err := settingsFromEnv(fakeEnv(env))
		if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
			t.Errorf("%s: settingsFromEnv = %v, want an error naming %s", tt.desc, err, tt.wantErr)
		}
		if err != nil && strings.Contains(err.Error(), leak) {
			t.Errorf("%s: error %q quotes the setting", tt.desc, err)
		}
	}
}

// A bad grouping stops the command, with an error that names its variable and
// quotes its value, never the password.
func TestSettingsFromEnvRejectsABadGrouping(t *testing.T) {
	const password = "pw-0000000000"
	tests := []struct {
		desc     string
		variable string
		value    string
	}{
		{"batches not a number", envInsertBatches, "many"},
		{"batches a fraction", envInsertBatches, "1.5"},
		{"zero batches", envInsertBatches, "0"},
		{"negative batches", envInsertBatches, "-1"},
		{"bad wait", envInsertWait, "soon"},
		{"wait without a unit", envInsertWait, "50"},
		{"negative wait", envInsertWait, "-1ms"},
	}
	ca := secretstest.NewCA(t).PEM
	for _, tt := range tests {
		_, err := settingsFromEnv(fakeEnv(map[string]string{envPassword: password, envCACert: ca, tt.variable: tt.value}))
		if want := fmt.Sprintf("%s is %q", tt.variable, tt.value); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: settingsFromEnv = %v, want an error containing %s", tt.desc, err, want)
		}
		if err != nil && strings.Contains(err.Error(), password) {
			t.Errorf("%s: the error quotes the password", tt.desc)
		}
	}
}

// The sink names its database as the semantic conventions' db.system.name
// does, so the service records each Write as a clickhouse operation.
func TestSinkNamesItsDatabaseSystem(t *testing.T) {
	if got := (&Sink{}).DBSystemName(); got != "clickhouse" {
		t.Errorf("DBSystemName() = %q, want clickhouse", got)
	}
}

// insertColumns returns the columns insertQuery lists, in order.
func insertColumns(t *testing.T) []string {
	t.Helper()
	_, after, ok := strings.Cut(insertQuery, "(")
	list, _, ok2 := strings.Cut(after, ")")
	if !ok || !ok2 {
		t.Fatalf("insertQuery %q has no column list", insertQuery)
	}
	return strings.Split(list, ", ")
}
