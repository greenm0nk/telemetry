package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/greenm0nk/telemetry/prototypes/ingest"
	"github.com/greenm0nk/telemetry/prototypes/secrets"
)

// The parts of the connection settings below, none of which may reach an
// error. The password is plainly fake, and too uniform for a secret scanner
// to take for a real one.
const (
	testUser     = "dsn_user_7f3a"
	testPassword = "fake-fake-fake-fake" //nolint:gosec // G101: a fake password, to check that none reaches an error.
	testDatabase = "dsn_database_42b8"
)

// testSettings returns settings for the server at addr, made of the parts no
// error may hold.
func testSettings(addr string) settings {
	return settings{addr: addr, user: testUser, password: testPassword, database: testDatabase}
}

// closedPort returns a loopback port that nothing listens on.
func closedPort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
	if err := ln.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	return port
}

// Opening fails with a fixed reason, holding no connection setting, whether
// the settings don't parse, as with a PGCONNECT_TIMEOUT in the environment
// that isn't a number, or nothing answers.
func TestOpenErrorsHoldNoConnectionSetting(t *testing.T) {
	port := closedPort(t)
	tests := []struct {
		name string
		// connectTimeout is PGCONNECT_TIMEOUT, which the driver reads; empty
		// is unset.
		connectTimeout string
		want           string
	}{
		{name: "unparsable", connectTimeout: "not_a_number", want: "connect: invalid connection settings"},
		{name: "nothing listening", want: "connect: connection failed"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("PGCONNECT_TIMEOUT", tt.connectTimeout)
			sink, err := open(t.Context(), testSettings("127.0.0.1:"+port))
			if err == nil {
				t.Fatalf("open = %v, nil, want an error", sink)
			}
			if err.Error() != tt.want {
				t.Errorf("open error = %q, want %q", err, tt.want)
			}
			requireNoneOf(t, err, testUser, testPassword, testDatabase, "127.0.0.1", port)
		})
	}
}

// A Write that can't get a connection fails with a fixed reason, and its error
// holds no connection setting. The pool connects only when Write asks it for a
// connection.
func TestWriteErrorsHoldNoConnectionSetting(t *testing.T) {
	port := closedPort(t)
	sink := newSinkWithoutPing(t, mustPoolConfig(t, testSettings("127.0.0.1:"+port)))
	t.Cleanup(func() { closeSink(t, sink) })
	err := sink.Write(t.Context(), []ingest.Record{testRecord()})
	if err == nil {
		t.Fatal("Write with nothing listening = nil, want an error")
	}
	if want := "insert events: connection failed"; err.Error() != want {
		t.Errorf("Write error = %q, want %q", err, want)
	}
	requireNoneOf(t, err, testUser, testPassword, testDatabase, "127.0.0.1", port)
}

// mustPoolConfig returns the pool configuration the sink builds from s,
// failing the test if it can't.
func mustPoolConfig(t *testing.T, s settings) *pgxpool.Config {
	t.Helper()
	cfg, err := poolConfig(s)
	if err != nil {
		t.Fatalf("build the pool configuration: %v", err)
	}
	return cfg
}

// newSinkWithoutPing returns a Sink on a pool made from cfg. Unlike Open, it
// doesn't ping, so the pool holds no connection until Write asks for one, and
// its pool pings no connection it hands out, so a fake server sees only
// Write's messages.
func newSinkWithoutPing(t *testing.T, cfg *pgxpool.Config) *Sink {
	t.Helper()
	// pgxpool pings a connection idle over 1 s, a new one that took that long to make included.
	cfg.ShouldPing = func(context.Context, pgxpool.ShouldPingParams) bool { return false }
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatalf("new pool: %v", err)
	}
	return &Sink{pool: pool}
}

// closeSink closes sink, failing the test if it can't.
func closeSink(t *testing.T, sink *Sink) {
	t.Helper()
	if err := sink.Close(); err != nil {
		t.Errorf("close the sink: %v", err)
	}
}

// The sink sends values as parameters, so it refuses the simple protocol,
// which writes them into the SQL text, though the only way left to ask for
// it is the environment's: a service file that PGSERVICE names.
func TestOpenRefusesTheSimpleProtocol(t *testing.T) {
	serviceFile := filepath.Join(t.TempDir(), "pg_service.conf")
	if err := os.WriteFile(serviceFile, []byte("[simple]\ndefault_query_exec_mode=simple_protocol\n"), 0o600); err != nil {
		t.Fatalf("write the service file: %v", err)
	}
	t.Setenv("PGSERVICEFILE", serviceFile)
	t.Setenv("PGSERVICE", "simple")
	if _, err := open(t.Context(), testSettings("127.0.0.1:"+closedPort(t))); !errors.Is(err, errSimpleProtocol) {
		t.Errorf("open with the simple protocol = %v, want %v", err, errSimpleProtocol)
	}
}

// The pool's configuration holds the password, but the connection string it
// was parsed from doesn't, and it sends values with the extended protocol,
// pgx's default.
func TestPoolConfigKeepsThePasswordOutOfTheConnectionString(t *testing.T) {
	cfg := mustPoolConfig(t, testSettings("127.0.0.1:5432"))
	if strings.Contains(cfg.ConnString(), testPassword) {
		t.Errorf("the connection string %q holds the password", cfg.ConnString())
	}
	conn := cfg.ConnConfig
	if conn.Password != testPassword {
		t.Error("the configuration's password isn't the settings'")
	}
	if conn.Host != "127.0.0.1" || conn.Port != 5432 || conn.User != testUser || conn.Database != testDatabase {
		t.Errorf("the configuration connects to %s:%d as %s to %s, want 127.0.0.1:5432 as %s to %s",
			conn.Host, conn.Port, conn.User, conn.Database, testUser, testDatabase)
	}
	if conn.TLSConfig != nil {
		t.Error("the configuration asks for TLS, which Postgres here doesn't offer")
	}
	if conn.RequireAuth != requiredAuth {
		t.Errorf("the configuration requires the sign-in %q, want %q", conn.RequireAuth, requiredAuth)
	}
	if conn.DefaultQueryExecMode != pgx.QueryExecModeCacheStatement {
		t.Errorf("the configuration's query mode is %v, want %v", conn.DefaultQueryExecMode, pgx.QueryExecModeCacheStatement)
	}
}

// The PG* environment the driver reads can't move the sink or loosen its
// sign-in: with PGHOST, PGPORT, PGUSER, PGDATABASE, PGPASSWORD,
// PGSSLMODE=require and PGREQUIREAUTH=password set, and a service file that
// PGSERVICE names setting each of them too, the settings and the pool's
// configuration still connect to the default server, as the writer, to its
// database, with its password, over SCRAM, and without TLS, in no fallback
// either.
func TestPoolConfigIgnoresThePGEnvironment(t *testing.T) {
	serviceFile := filepath.Join(t.TempDir(), "pg_service.conf")
	service := "[elsewhere]\nhost=service.invalid\nport=6543\nuser=service_user\ndbname=service_db\npassword=service-fake\nsslmode=require\nrequire_auth=password\n"
	if err := os.WriteFile(serviceFile, []byte(service), 0o600); err != nil {
		t.Fatalf("write the service file: %v", err)
	}
	t.Setenv("PGSERVICEFILE", serviceFile)
	t.Setenv("PGSERVICE", "elsewhere")
	t.Setenv("PGHOST", "env.invalid")
	t.Setenv("PGPORT", "6544")
	t.Setenv("PGUSER", "env_user")
	t.Setenv("PGDATABASE", "env_db")
	t.Setenv("PGPASSWORD", "env-fake")
	t.Setenv("PGSSLMODE", "require")
	t.Setenv("PGREQUIREAUTH", "password")
	t.Setenv(addrVar, "")
	t.Setenv(WriterPasswordVar, testPassword)
	s, err := settingsFromEnv(os.Getenv)
	if err != nil {
		t.Fatalf("settingsFromEnv: %v", err)
	}
	conn := mustPoolConfig(t, s).ConnConfig
	if addr := addrOf(conn); addr != defaultAddr || conn.User != writerUser || conn.Database != database {
		t.Errorf("the configuration connects to %s as %s to %s, want %s as %s to %s",
			addr, conn.User, conn.Database, defaultAddr, writerUser, database)
	}
	if conn.Password != testPassword {
		t.Error("the configuration's password isn't the settings'")
	}
	if conn.RequireAuth != requiredAuth {
		t.Errorf("the configuration requires the sign-in %q, want %q", conn.RequireAuth, requiredAuth)
	}
	if conn.TLSConfig != nil {
		t.Error("the configuration asks for TLS, which Postgres here doesn't offer")
	}
	for _, fallback := range conn.Fallbacks {
		if fallback.TLSConfig != nil {
			t.Errorf("the configuration's fallback to %s:%d asks for TLS", fallback.Host, fallback.Port)
		}
	}
}

// addrOf returns the server conn connects to first, as host:port.
func addrOf(conn *pgx.ConnConfig) string {
	return net.JoinHostPort(conn.Host, strconv.Itoa(int(conn.Port)))
}

// fakeEnv returns a getenv that answers with the writer's password and addr,
// and with nothing for any other variable.
func fakeEnv(addr string) func(string) string {
	env := map[string]string{WriterPasswordVar: testPassword, addrVar: addr}
	return func(name string) string { return env[name] }
}

// The sink connects to the one server its variable names, or else to the
// default.
func TestSettingsFromEnv(t *testing.T) {
	tests := []struct {
		name string
		addr string
		want string
	}{
		{name: "default", want: defaultAddr},
		{name: "another port", addr: "127.0.0.1:15432", want: "127.0.0.1:15432"},
		{name: "a name", addr: "postgres:5432", want: "postgres:5432"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := settingsFromEnv(fakeEnv(tt.addr))
			want := settings{addr: tt.want, user: writerUser, password: testPassword, database: database}
			if err != nil || got != want {
				t.Fatalf("settingsFromEnv = %+v, %v, want %+v", got, err, want)
			}
			conn := mustPoolConfig(t, got).ConnConfig
			if addr := addrOf(conn); addr != tt.want || len(conn.Fallbacks) != 0 {
				t.Errorf("the configuration connects to %s, with %d fallbacks, want %s alone", addr, len(conn.Fallbacks), tt.want)
			}
		})
	}
}

// Any address but one server's host:port is refused, with an error that's the
// same whatever the value, since a URL could hold a password.
func TestSettingsFromEnvRefusesABadAddress(t *testing.T) {
	want := addrVar + ": want one host:port, such as " + defaultAddr
	tests := []struct {
		name string
		addr string
	}{
		{"no port", "db.invalid"},
		{"no host", ":6543"},
		{"port zero", "db.invalid:0"},
		{"port not a number", "db.invalid:postgres"},
		{"port too big", "db.invalid:65536"},
		{"a URL", "postgres://" + testUser + ":" + testPassword + "@db.invalid:6543/" + testDatabase},
		{"two servers", "db.invalid,other.invalid:6543"},
		{"a user", testUser + "@db.invalid:6543"},
		{"a setting", "host=db.invalid:6543"},
		{"a space", " db.invalid:6543"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got, err := settingsFromEnv(fakeEnv(tt.addr)); err == nil || err.Error() != want {
				t.Errorf("settingsFromEnv = %+v, %v, want the error %q", got, err, want)
			}
		})
	}
}

// The sink signs in with SCRAM or not at all: the server its variable names is
// refused when it asks for the password itself, for its MD5 digest or for
// nothing, and is sent nothing after the startup message.
func TestOpenRefusesAnyOtherSignIn(t *testing.T) {
	tests := []struct {
		name    string
		answers []pgproto3.BackendMessage
	}{
		{"a plain password", []pgproto3.BackendMessage{&pgproto3.AuthenticationCleartextPassword{}}},
		{"MD5", []pgproto3.BackendMessage{&pgproto3.AuthenticationMD5Password{}}},
		{"none", []pgproto3.BackendMessage{&pgproto3.AuthenticationOk{}, &pgproto3.ReadyForQuery{TxStatus: 'I'}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			addr, reports := serveFirstConnection(t, answerThenHearNothing(tt.answers...))
			sink, err := Open(t.Context(), fakeEnv(addr))
			if err == nil {
				t.Fatalf("Open = %v, nil, want an error", sink)
			}
			if want := "connect: connection failed"; err.Error() != want {
				t.Errorf("Open error = %q, want %q", err, want)
			}
			if got := awaitReport(t, reports); got.err != nil {
				t.Errorf("the server: %v", got.err)
			}
		})
	}
}

// A batch whose every insert succeeded can still fail at its end, where the
// implicit transaction commits; Write must fail too. The server here answers
// each insert as done, then closes the connection at the batch's Sync instead
// of saying it's ready.
func TestWriteFailsWhenTheCommitFails(t *testing.T) {
	addr, reports := serveFirstConnection(t, failCommit)
	// The exec mode sends each insert unprepared, so the server has no
	// statement descriptions to answer.
	cfg := mustPoolConfig(t, testSettings(addr))
	cfg.ConnConfig.RequireAuth = "" // startUp asks for no sign-in.
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeExec
	sink := newSinkWithoutPing(t, cfg)
	records := []ingest.Record{testRecord(), testRecord()}
	err := sink.Write(t.Context(), records)
	closeSink(t, sink)
	if got := awaitReport(t, reports); got.err != nil || got.executed != len(records) {
		t.Fatalf("the server ran %d inserts, error %v; want all %d, and no error", got.executed, got.err, len(records))
	}
	if err == nil {
		t.Fatal("Write with a failed commit = nil, want an error")
	}
	if want := "insert events: "; !strings.HasPrefix(err.Error(), want) {
		t.Errorf("Write error = %q, want it to start %q", err, want)
	}
	host, port, splitErr := net.SplitHostPort(addr)
	if splitErr != nil {
		t.Fatalf("split %s: %v", addr, splitErr)
	}
	requireNoneOf(t, err, testUser, testPassword, testDatabase, host, port)
}

// A Write that panics, inside SendBatch included, returns its connection to
// the pool, since the service's writer fails only that batch and gives the
// same sink the next one. The pool may hold one connection, so a Write that
// kept it would leave the sink none.
func TestWriteThatPanicsReleasesItsConnection(t *testing.T) {
	addr, reports := serveFirstConnection(t, idleUntilTerminate)
	cfg := mustPoolConfig(t, testSettings(addr))
	cfg.ConnConfig.RequireAuth = "" // startUp asks for no sign-in.
	cfg.MaxConns = 1
	cfg.ConnConfig.Tracer = panickingTracer{}
	sink := newSinkWithoutPing(t, cfg)
	var writeErr error
	if got := panicValue(func() { writeErr = sink.Write(t.Context(), []ingest.Record{testRecord()}) }); got != tracerPanic {
		t.Errorf("Write with a batch tracer that panics: panicked with %v, returned %v; want the tracer's panic", got, writeErr)
	}
	if held := sink.pool.Stat().AcquiredConns(); held != 0 {
		// Not closed: Close would wait for ever for the connection Write kept.
		t.Fatalf("after a Write that panicked, the pool has %d connections acquired, want 0: Write must release its connection with defer",
			held)
	}
	closeSink(t, sink)
	if got := awaitReport(t, reports); got.err != nil || got.executed != 0 {
		t.Errorf("the server ran %d statements, error %v; want none, and the connection idle until the pool closed it",
			got.executed, got.err)
	}
}

// tracerPanic is what panickingTracer panics with.
const tracerPanic = "the batch tracer panicked"

// panickingTracer is a pgx tracer whose TraceBatchStart panics, standing in
// for a fault inside SendBatch: pgx calls it as SendBatch starts, before it
// sends anything.
type panickingTracer struct{}

// pgx calls a batch tracer only if the Tracer it's given is one.
var _ pgx.BatchTracer = panickingTracer{}

func (panickingTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (panickingTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (panickingTracer) TraceBatchStart(context.Context, *pgx.Conn, pgx.TraceBatchStartData) context.Context {
	panic(tracerPanic)
}

func (panickingTracer) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}

func (panickingTracer) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

// panicValue calls f and returns what it panicked with, or nil if it returned.
func panicValue(f func()) (recovered any) {
	defer func() { recovered = recover() }()
	f()
	return nil
}

// Write's own bound covers getting a connection too, not only the batch:
// against a server that accepts the connection and never answers, Write gives
// up once queryTimeout passes, though its caller's context has no deadline.
// The sink is made without Open's ping, so the pool holds no idle connection
// and Write must connect. The test waits that bound, about 10 s.
func TestWriteBoundCoversConnecting(t *testing.T) {
	addr, _ := serveFirstConnection(t, answerNothing)
	// A connect timeout of 0 lifts any PGCONNECT_TIMEOUT in the environment off
	// the connection's startup, which it could time out before Write's bound,
	// leaving pgxpool's own connect timeout, 2 minutes, far past it. The fake
	// server accepts the TCP connection at once, so the dial's own timeout,
	// which the variable also sets, doesn't come into it.
	cfg := mustPoolConfig(t, testSettings(addr))
	cfg.ConnConfig.ConnectTimeout = 0
	sink := newSinkWithoutPing(t, cfg)
	t.Cleanup(func() { closeSink(t, sink) })
	// On a goroutine of its own, so a Write that lost its bound fails the test
	// soon after the bound instead of holding it until go test's timeout. The
	// test's context, cancelled as the test ends, ends such a Write then.
	ctx := t.Context()
	start := time.Now()
	written := make(chan error, 1)
	go func() { written <- sink.Write(ctx, []ingest.Record{testRecord()}) }()
	// How long before and after queryTimeout Write may give up: sooner, it gave
	// up for another reason, such as a connect timeout, which would pass this
	// test with the bound broken; later, its bound didn't hold.
	const early, late = time.Second, 3 * time.Second
	select {
	case err := <-written:
		elapsed := time.Since(start)
		if want := "insert events: timed out"; !errors.Is(err, context.DeadlineExceeded) || err.Error() != want {
			t.Errorf("Write to a server that never answers = %v, want %q, wrapping %v", err, want, context.DeadlineExceeded)
		}
		if elapsed < queryTimeout-early {
			t.Errorf("Write gave up after %v, want about %v: it gave up before its own bound", elapsed, queryTimeout)
		}
	case <-time.After(queryTimeout + late):
		t.Fatalf("Write still connecting after %v, want it to give up at its own bound, %v", queryTimeout+late, queryTimeout)
	}
}

// serverReport is what a fake server did with its first connection: the
// statements it ran, or why it stopped early.
type serverReport struct {
	executed int
	err      error
}

// serveFirstConnection serves the first connection to a loopback port with
// serve, closing it once serve returns, and closes each later one at once. It
// returns the port's address, and where it reports what serve did. When the
// test ends it closes the listener and the first connection, which ends a
// serve still waiting on its client, and waits for both to stop.
func serveFirstConnection(t *testing.T, serve func(conn net.Conn) (executed int, err error)) (string, <-chan serverReport) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	reports := make(chan serverReport, 1)
	accepted := make(chan net.Conn, 1)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		executed, err := acceptAndServe(ln, accepted, serve)
		reports <- serverReport{executed: executed, err: err}
		// pgx sends a cancel request on a new connection when one fails, and
		// waits up to 15 s for the server to close it.
		closeEachConnection(t, ln)
	}()
	t.Cleanup(func() {
		if err := ln.Close(); err != nil {
			t.Errorf("close the listener: %v", err)
		}
		// Nothing is accepted once the listener is closed, so either the first
		// connection reaches accepted or the server stops without one.
		select {
		case conn := <-accepted:
			if err := closeIfOpen(conn); err != nil {
				t.Errorf("close the first connection: %v", err)
			}
		case <-stopped:
		}
		<-stopped
	})
	return ln.Addr().String(), reports
}

// acceptAndServe accepts one connection from ln, hands it to accepted, for
// the test's cleanup to close, and serves it with serve, closing it once serve
// returns.
func acceptAndServe(ln net.Listener, accepted chan<- net.Conn, serve func(net.Conn) (int, error)) (executed int, err error) {
	conn, err := ln.Accept()
	if err != nil {
		return 0, fmt.Errorf("accept: %w", err)
	}
	accepted <- conn
	defer func() {
		if closeErr := closeIfOpen(conn); closeErr != nil && err == nil {
			err = fmt.Errorf("close: %w", closeErr)
		}
	}()
	return serve(conn)
}

// closeIfOpen closes conn unless it's closed already: the fake server and the
// test's cleanup each close its first connection, whichever comes first.
func closeIfOpen(conn net.Conn) error {
	if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}

// awaitReport returns what the fake server reports, failing the test if it
// hasn't reported within 5 s.
func awaitReport(t *testing.T, reports <-chan serverReport) serverReport {
	t.Helper()
	select {
	case got := <-reports:
		return got
	case <-time.After(5 * time.Second):
		t.Fatal("the fake server didn't finish its first connection within 5 s")
		return serverReport{}
	}
}

// closeEachConnection accepts connections from ln and closes each at once,
// until ln is closed.
func closeEachConnection(t *testing.T, ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			if !errors.Is(err, net.ErrClosed) {
				t.Errorf("accept: %v", err)
			}
			return
		}
		if err := conn.Close(); err != nil {
			t.Errorf("close an extra connection: %v", err)
		}
	}
}

// failCommit completes conn's startup, answers each statement of its batch as
// a success, and returns at the batch's Sync, where a server commits and says
// it's ready; serveFirstConnection then closes conn instead. It returns how
// many statements it answered.
func failCommit(conn net.Conn) (int, error) {
	backend := pgproto3.NewBackend(conn, conn)
	if err := startUp(backend); err != nil {
		return 0, err
	}
	return answerUntilSync(backend)
}

// idleUntilTerminate completes conn's startup, then answers nothing, and
// returns when the client ends the connection with a Terminate, as a pool
// closing an idle connection does.
func idleUntilTerminate(conn net.Conn) (int, error) {
	backend := pgproto3.NewBackend(conn, conn)
	if err := startUp(backend); err != nil {
		return 0, err
	}
	msg, err := backend.Receive()
	if err != nil {
		return 0, fmt.Errorf("receive: %w", err)
	}
	if _, ok := msg.(*pgproto3.Terminate); !ok {
		return 0, fmt.Errorf("got %T, want the Terminate that closes an idle connection", msg)
	}
	return 0, nil
}

// answerNothing reads conn until it's closed, answering nothing, not even its
// startup, as a server that has stopped responding would.
func answerNothing(conn net.Conn) (int, error) {
	_, err := io.Copy(io.Discard, conn)
	return 0, err
}

// answerThenHearNothing returns a serve that answers a connection's startup
// message with answers, and fails if the client then sends anything, instead
// of hanging up.
func answerThenHearNothing(answers ...pgproto3.BackendMessage) func(net.Conn) (int, error) {
	return func(conn net.Conn) (int, error) {
		if err := answerStartup(pgproto3.NewBackend(conn, conn), answers...); err != nil {
			return 0, err
		}
		// A client that hangs up can end the read with a reset, not only EOF.
		if n, _ := conn.Read(make([]byte, 1)); n > 0 {
			return 0, errors.New("the client sent a message, want it to hang up")
		}
		return 0, nil
	}
}

// startUp completes a connection's startup with no password asked for, which
// is simpler than the server's side of SCRAM, so its tests lift the sink's
// RequireAuth.
func startUp(backend *pgproto3.Backend) error {
	return answerStartup(backend, &pgproto3.AuthenticationOk{}, &pgproto3.ReadyForQuery{TxStatus: 'I'})
}

// answerStartup receives a connection's startup message and sends answers.
func answerStartup(backend *pgproto3.Backend, answers ...pgproto3.BackendMessage) error {
	msg, err := backend.ReceiveStartupMessage()
	if err != nil {
		return fmt.Errorf("receive the startup message: %w", err)
	}
	if _, ok := msg.(*pgproto3.StartupMessage); !ok {
		return fmt.Errorf("startup: got %T, want a StartupMessage", msg)
	}
	for _, answer := range answers {
		backend.Send(answer)
	}
	return backend.Flush()
}

// answerUntilSync answers each message of a batch of unprepared statements as
// a success, and at the batch's Sync sends the answers without the
// ReadyForQuery that would end them. It returns how many statements it
// answered.
func answerUntilSync(backend *pgproto3.Backend) (int, error) {
	executed := 0
	for {
		msg, err := backend.Receive()
		if err != nil {
			return executed, fmt.Errorf("receive: %w", err)
		}
		switch msg.(type) {
		case *pgproto3.Parse:
			backend.Send(&pgproto3.ParseComplete{})
		case *pgproto3.Bind:
			backend.Send(&pgproto3.BindComplete{})
		case *pgproto3.Describe:
			backend.Send(&pgproto3.NoData{})
		case *pgproto3.Execute:
			backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("INSERT 0 1")})
			executed++
		case *pgproto3.Sync:
			return executed, backend.Flush()
		default:
			return executed, fmt.Errorf("got %T, want a message of an unprepared batch", msg)
		}
	}
}

// Without the writer's password, Open fails before it connects, naming the
// variable.
func TestOpenNamesTheMissingPassword(t *testing.T) {
	sink, err := Open(t.Context(), func(string) string { return "" })
	if err == nil {
		t.Fatalf("Open with the password unset = %v, nil, want an error", sink)
	}
	if want := WriterPasswordVar + " isn't set"; !strings.HasPrefix(err.Error(), want) {
		t.Errorf("Open error = %q, want it to start %q", err, want)
	}
}

// The variable Open's getenv answers with the writer's password is the one
// cmd/postgres's getenv, from prototypes/secrets, answers with what it
// fetched.
func TestWriterPasswordVarIsTheSecretsName(t *testing.T) {
	if WriterPasswordVar != string(secrets.PostgresWriter) {
		t.Errorf("WriterPasswordVar %s, want %s, which prototypes/secrets fetches it as", WriterPasswordVar, secrets.PostgresWriter)
	}
}

// The sink names its database as the semantic conventions' db.system.name
// does, so the service records each Write as a postgresql operation.
func TestSinkNamesItsDatabaseSystem(t *testing.T) {
	if got := (&Sink{}).DBSystemName(); got != "postgresql" {
		t.Errorf("DBSystemName() = %q, want postgresql", got)
	}
}
