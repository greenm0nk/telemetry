// Package clickhouse is the ClickHouse prototype's sink: it stores the batches
// the ingest service's writer groups as one INSERT into the events table, a
// ReplacingMergeTree that drops copies of an event as it merges, over
// ClickHouse's native protocol with the clickhouse-go driver, always in TLS,
// and only with a ClickHouse whose certificate it has checked. Every error it
// returns is rebuilt from parts that can't hold an event value or a
// connection setting, since the service logs sink errors as they are.
package clickhouse

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"syscall"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"go.opentelemetry.io/otel/semconv/v1.43.0/dbconv"

	"github.com/greenm0nk/telemetry/prototypes/ingest"
)

// The environment variables the sink takes its settings from, since the
// ingest command's flags are Run's.
const (
	envAddr     = "CLICKHOUSE_ADDR"
	envUser     = "CLICKHOUSE_INGEST_USER"
	envPassword = "CLICKHOUSE_INGEST_PASSWORD"
	// The certificate, as PEM, of the CA that signed ClickHouse's.
	envCACert   = "CLICKHOUSE_CA_CERT"
	envDatabase = "CLICKHOUSE_DATABASE"
	envTimeout  = "CLICKHOUSE_WRITE_TIMEOUT"
	// The most batches one insert holds, and how long the service's writer
	// waits for them.
	envInsertBatches = "CLICKHOUSE_INSERT_BATCHES"
	envInsertWait    = "CLICKHOUSE_INSERT_WAIT"
)

const (
	// defaultAddr is ClickHouse's native port, the one that speaks TLS, as
	// compose.yaml publishes it.
	defaultAddr = "127.0.0.1:9440"
	// defaultUser is the user the init script creates for the sink.
	defaultUser = "ingest"
	// defaultDatabase is the database the init script creates.
	defaultDatabase = "telemetry"
	// defaultTimeout bounds each write: far beyond an insert's usual
	// milliseconds, and, twice over, for the insert a batch waits behind and
	// its own, still inside the ingest server's 30 s write timeout, so the
	// client gets the service's 500 rather than a dropped connection.
	defaultTimeout = 10 * time.Second
	// defaultInsertBatches makes a full insert about 1,000 events at 10 a
	// batch, the generator's at the typical rate: ClickHouse advises at least
	// that many rows.
	defaultInsertBatches = 100
	// defaultInsertWait takes only the batches already waiting. A client
	// sends its next batch once the last is answered, so with one client a
	// wait delays each batch and groups nothing. Several such clients take
	// turns in two groups, since those an insert answered send again during
	// the next; a wait joins them, but holds every batch for it.
	defaultInsertWait time.Duration = 0
)

// table is the table the init script creates, in the connection's database.
const table = "events"

// insertQuery inserts into the schema's columns but stored_at, in its order,
// which rowValues follows; stored_at takes its DEFAULT.
const insertQuery = "INSERT INTO " + table + " (" +
	"envelope_version, app, app_version, build, env, platform, os_major, device_tier, network_type, region, " +
	"tenant, subject_mode, subject_id, consent_policy_version, consent_categories, sent_at, sdk_version, " +
	"id, name, schema_version, event_time, category, sample_rate, props, ingested_at" +
	")"

// The connection pool's bounds: the service's writer is the sink's one
// caller, and makes one insert at a time.
const (
	maxIdleConns = 1
	maxOpenConns = 2
)

// conn is what the sink needs of a ClickHouse connection: clickhouse-go's,
// through driverConn, or a test's fake.
type conn interface {
	Ping(ctx context.Context) error
	queryRow(ctx context.Context, query string) row
	prepareBatch(ctx context.Context, query string) (batch, error)
	Close() error
}

// row is a query's one row of answer.
type row interface {
	Scan(dest ...any) error
}

// batch is a prepared INSERT: rows are appended, then sent together.
type batch interface {
	Append(v ...any) error
	Send() error
	// Abort ends an INSERT that wasn't sent, dropping its connection. After
	// Send it only reports clickhouse.ErrBatchAlreadySent.
	Abort() error
}

// driverConn is clickhouse-go's connection as a conn.
type driverConn struct {
	driver.Conn
}

func (c driverConn) queryRow(ctx context.Context, query string) row {
	return c.QueryRow(ctx, query)
}

func (c driverConn) prepareBatch(ctx context.Context, query string) (batch, error) {
	b, err := c.PrepareBatch(ctx, query)
	if err != nil {
		return nil, err
	}
	return b, nil
}

// Sink inserts batches into ClickHouse. The ingest service's writer is its
// only caller, so it needs no synchronization of its own.
type Sink struct {
	conn    conn
	timeout time.Duration
	// timedOut ends a write's context once timeout has passed.
	timedOut error
	grouping ingest.Grouping
}

var (
	_ ingest.SinkCloser   = (*Sink)(nil)
	_ ingest.DatabaseSink = (*Sink)(nil)
	_ ingest.GroupingSink = (*Sink)(nil)
)

// settings are the sink's settings.
type settings struct {
	// addr is ClickHouse's native interface, as host:port.
	addr     string
	user     string
	password string
	// roots holds the one CA whose word the sink takes for ClickHouse.
	roots    *x509.CertPool
	database string
	// timeout bounds each write, from preparing the insert to its answer.
	timeout time.Duration
	// grouping is how many batches one insert holds.
	grouping ingest.Grouping
}

// settingsFromEnv reads the sink's settings through getenv. Only the password
// and the CA's certificate are required. Errors never quote a setting's value
// but the timeout's and the grouping's.
func settingsFromEnv(getenv func(string) string) (settings, error) {
	addr := cmp.Or(getenv(envAddr), defaultAddr)
	if !ingest.IsHostPort(addr) {
		return settings{}, fmt.Errorf("%s: want host:port, such as %s", envAddr, defaultAddr)
	}
	password := getenv(envPassword)
	if password == "" {
		return settings{}, fmt.Errorf("%s is not set; see prototypes/README.md", envPassword)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(getenv(envCACert))) {
		return settings{}, fmt.Errorf("%s holds no PEM certificate; see prototypes/README.md", envCACert)
	}
	timeout := defaultTimeout
	if raw := getenv(envTimeout); raw != "" {
		var err error
		timeout, err = time.ParseDuration(raw)
		if err != nil || timeout <= 0 {
			return settings{}, fmt.Errorf("%s is %q, want a positive duration such as 10s", envTimeout, raw)
		}
	}
	grouping, err := insertGrouping(getenv)
	if err != nil {
		return settings{}, err
	}
	return settings{
		addr:     addr,
		user:     cmp.Or(getenv(envUser), defaultUser),
		password: password,
		roots:    roots,
		database: cmp.Or(getenv(envDatabase), defaultDatabase),
		timeout:  timeout,
		grouping: grouping,
	}, nil
}

// insertGrouping reads, through getenv, the most batches one insert holds, a
// positive integer, and how long the writer waits for them, a duration of 0
// or more.
func insertGrouping(getenv func(string) string) (ingest.Grouping, error) {
	grouping := ingest.Grouping{MaxBatches: defaultInsertBatches, Wait: defaultInsertWait}
	if raw := getenv(envInsertBatches); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			return ingest.Grouping{}, fmt.Errorf("%s is %q, want a positive integer such as %d", envInsertBatches, raw, defaultInsertBatches)
		}
		grouping.MaxBatches = n
	}
	if raw := getenv(envInsertWait); raw != "" {
		wait, err := time.ParseDuration(raw)
		if err != nil || wait < 0 {
			return ingest.Grouping{}, fmt.Errorf("%s is %q, want a duration of 0 or more such as 0s", envInsertWait, raw)
		}
		grouping.Wait = wait
	}
	return grouping, nil
}

// nativeOptions returns clickhouse-go's options for cfg: the native protocol
// in TLS, no compression, and a small pool. Its Logger is left nil, which
// turns the driver's logging off: its log lines name the address and quote
// exceptions.
func nativeOptions(cfg settings) *clickhouse.Options {
	return &clickhouse.Options{
		Protocol: clickhouse.Native,
		Addr:     []string{cfg.addr},
		Auth:     clickhouse.Auth{Database: cfg.database, Username: cfg.user, Password: cfg.password},
		// The driver sends the password in its first bytes, so nothing may turn
		// TLS or its check off. With no ServerName, the certificate must be for
		// the host in Addr.
		TLS: &tls.Config{RootCAs: cfg.roots, MinVersion: tls.VersionTLS12},
		// Uncompressed: the sink and ClickHouse share a machine.
		Compression: &clickhouse.Compression{Method: clickhouse.CompressionNone},
		// The driver bounds a new connection's connect, its TLS handshake
		// included, and ClickHouse's own handshake by DialTimeout each, outside
		// the write's context: at half the write timeout, the two together stay
		// within the write's bound.
		DialTimeout:  cfg.timeout / 2,
		MaxIdleConns: maxIdleConns,
		MaxOpenConns: maxOpenConns,
	}
}

// Open returns a sink for the ClickHouse that getenv's settings name, once
// ClickHouse answers and the table is in the database, so the command stops
// before it listens rather than failing every batch. The check is bounded by
// ctx and the sink's write timeout.
func Open(ctx context.Context, getenv func(string) string) (*Sink, error) {
	cfg, err := settingsFromEnv(getenv)
	if err != nil {
		return nil, err
	}
	c, err := clickhouse.Open(nativeOptions(cfg))
	if err != nil {
		// Not wrapped: it fails only on options it can't use, and its text
		// could name them.
		return nil, errors.New("open ClickHouse: the driver refused its options")
	}
	s := newSink(driverConn{c}, cfg)
	if err := s.check(ctx); err != nil {
		return nil, errors.Join(err, s.Close())
	}
	return s, nil
}

// newSink returns a sink writing through c, bounding each write by cfg's
// timeout and asking for cfg's grouping.
func newSink(c conn, cfg settings) *Sink {
	return &Sink{
		conn:     c,
		timeout:  cfg.timeout,
		timedOut: fmt.Errorf("no answer within %s: %w", cfg.timeout, context.DeadlineExceeded),
		grouping: cfg.grouping,
	}
}

// check fails unless ClickHouse answers a ping and reports the table exists.
// The sink's user sees the table through its INSERT grant.
func (s *Sink) check(ctx context.Context) error {
	ctx, cancel := context.WithTimeoutCause(ctx, s.timeout, s.timedOut)
	defer cancel()
	if err := s.conn.Ping(ctx); err != nil {
		return fmt.Errorf("check ClickHouse: ping: %w", describeFailure(ctx, err))
	}
	var exists uint8
	if err := s.conn.queryRow(ctx, "EXISTS TABLE "+table).Scan(&exists); err != nil {
		return fmt.Errorf("check ClickHouse: find table %s: %w", table, describeFailure(ctx, err))
	}
	if exists != 1 {
		return fmt.Errorf("check ClickHouse: table %s is missing from the database %s names, or the sink's user can't see it", table, envDatabase)
	}
	return nil
}

// Write inserts records, the new events of one or more batches, as one
// INSERT, which ClickHouse stores as one block: all of them or none. It
// returns once ClickHouse has answered, or with an error once the write
// timeout passes or ctx is done.
func (s *Sink) Write(ctx context.Context, records []ingest.Record) (err error) {
	ctx, cancel := context.WithTimeoutCause(ctx, s.timeout, s.timedOut)
	defer cancel()
	ctx = clickhouse.Context(ctx, clickhouse.WithSettings(insertSettings(dedupToken(records))))
	b, err := s.conn.prepareBatch(ctx, insertQuery)
	if err != nil {
		return fmt.Errorf("insert into ClickHouse: %w", describeFailure(ctx, err))
	}
	defer func() {
		// After Send, Abort only reports the batch was sent; before it, as
		// when an Append fails or panics, it ends the unsent INSERT.
		if abortErr := b.Abort(); abortErr != nil && !errors.Is(abortErr, clickhouse.ErrBatchAlreadySent) {
			err = errors.Join(err, fmt.Errorf("abort insert: %w", describeFailure(ctx, abortErr)))
		}
	}()
	for i, r := range records {
		if err := b.Append(rowValues(r)...); err != nil {
			// Not described from err, whose text can quote the value.
			return fmt.Errorf("insert into ClickHouse: event %d of %d: a value its column can't hold", i+1, len(records))
		}
	}
	if err := b.Send(); err != nil {
		return fmt.Errorf("insert into ClickHouse: %w", describeFailure(ctx, err))
	}
	return nil
}

// insertSettings returns the settings an insert with deduplication token
// token runs with.
func insertSettings(token string) clickhouse.Settings {
	return clickhouse.Settings{
		// Since 26.2, ClickHouse buffers inserts by default and answers once a
		// flush stores them, up to 200 ms later. The service's writer already
		// groups the batches waiting into one insert, so every batch would
		// wait that long for little more grouping: each insert stores its own
		// part instead, and ClickHouse merges them in the background.
		"async_insert":               0,
		"insert_deduplication_token": token,
	}
}

// Grouping returns how the service's writer groups batches into one insert,
// as CLICKHOUSE_INSERT_BATCHES and CLICKHOUSE_INSERT_WAIT set it: ClickHouse
// writes a part for each insert, so fewer, larger inserts take less disk and
// CPU to merge.
func (s *Sink) Grouping() ingest.Grouping {
	return s.grouping
}

// DBSystemName names the sink's database, ClickHouse, as the semantic
// conventions do, so the service records each Write as a ClickHouse
// operation.
func (*Sink) DBSystemName() dbconv.SystemNameAttr {
	return dbconv.SystemNameClickHouse
}

// Close closes the sink's connections.
func (s *Sink) Close() error {
	if err := s.conn.Close(); err != nil {
		return fmt.Errorf("close ClickHouse connections: %w", describeFailure(context.Background(), err))
	}
	return nil
}

// describeFailure returns what failed in a call to ClickHouse, rebuilt from
// parts that can't hold an event value or a connection setting. The driver's
// errors name the server's address and the database, and a server
// exception's message can quote the rows sent. A failure the call's context
// caused, a timeout or a cancellation, is its cause; a timeout on one of the
// driver's own deadlines still wraps a timeout error.
func describeFailure(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if ex, ok := errors.AsType[*clickhouse.Exception](err); ok {
		return fmt.Errorf("server exception %d (%s)", ex.Code, ex.Name)
	}
	if problem := tlsProblem(err); problem != "" {
		return errors.New(problem)
	}
	if dnsErr, ok := errors.AsType[*net.DNSError](err); ok {
		// A lookup cut off by DialTimeout, the deadline of the driver's dial,
		// leaves ctx live as the dial's own timeout does: wrapped, so a caller
		// can still tell it's a timeout.
		if dnsErr.Timeout() {
			return fmt.Errorf("host name not resolved in time: %w", os.ErrDeadlineExceeded)
		}
		return errors.New("host name not resolved")
	}
	if opErr, ok := errors.AsType[*net.OpError](err); ok {
		// The operation, such as dial or read, and the system's error number
		// name the failure without an address.
		if errno, ok := errors.AsType[syscall.Errno](opErr.Err); ok {
			return fmt.Errorf("network %s failed: %w", opErr.Op, errno)
		}
		// A deadline the driver sets itself, on a new connection's dial and
		// handshake, or one that ends a read before the write's context does,
		// leaves ctx live: wrapped, so a caller, as the service's error.type,
		// can still tell it's a timeout.
		if opErr.Timeout() {
			return fmt.Errorf("network %s timed out: %w", opErr.Op, os.ErrDeadlineExceeded)
		}
		return fmt.Errorf("network %s failed", opErr.Op)
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return errors.New("connection closed before the answer")
	}
	// The pool waits for a free connection only as long as DialTimeout, outside
	// the write's context, so this is a timeout ctx doesn't show. So is a TLS
	// handshake that DialTimeout cuts off.
	if errors.Is(err, clickhouse.ErrAcquireConnTimeout) {
		return fmt.Errorf("no connection free in time: %w", context.DeadlineExceeded)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("TLS handshake not done in time: %w", context.DeadlineExceeded)
	}
	return errors.New("request failed")
}

// tlsProblem returns why ClickHouse didn't pass the TLS handshake, and what
// to do, if that's what err says, or "". It goes by err's type alone, since
// its text can name the address or the certificate's names.
func tlsProblem(err error) string {
	if _, ok := errors.AsType[tls.RecordHeaderError](err); ok {
		return "the server doesn't speak TLS: " + envAddr + " must name ClickHouse's TLS port"
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); !ok {
		return ""
	}
	if _, ok := errors.AsType[x509.HostnameError](err); ok {
		return "ClickHouse's certificate isn't for the host " + envAddr + " names: the local one is for 127.0.0.1 and localhost"
	}
	if invalid, ok := errors.AsType[x509.CertificateInvalidError](err); ok && invalid.Reason == x509.Expired {
		return "ClickHouse's certificate has expired, or isn't good yet: run the profile's up again, which renews it"
	}
	return "ClickHouse's certificate isn't from the CA this command trusts: start it again, which fetches the CA, and unset " + envCACert + " if it's set"
}
