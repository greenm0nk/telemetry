// Package postgres is the Postgres prototype's sink: the ingest service's
// accepted events go to a staging table, telemetry.events, which the
// scorecard's SQL views read and Grafana shows. The table, the views and the
// roles are SQL in initdb/, which the Postgres container runs when it creates
// the database.
package postgres

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/semconv/v1.43.0/dbconv"

	"github.com/greenm0nk/telemetry/prototypes/ingest"
)

// WriterPasswordVar names the variable Open's getenv answers with the
// password of telemetry_writer, the role the sink logs in as: cmd/postgres
// fetches it from the Postgres container, through prototypes/secrets, whose
// secrets.PostgresWriter has the same name.
const WriterPasswordVar = "TELEMETRY_PG_WRITER_PASSWORD" //nolint:gosec // G101: a variable's name, not a password.

// addrVar names the variable that sets the server the sink connects to.
const addrVar = "TELEMETRY_PG_ADDR"

// Where the sink connects, and as whom: unless addrVar is set, the Postgres
// compose.yaml publishes on the loopback interface; the database it creates;
// and the role initdb/01-roles.sql creates for the sink.
const (
	defaultAddr = "127.0.0.1:5432"
	database    = "telemetry"
	writerUser  = "telemetry_writer"
)

// requiredAuth is the only sign-in the sink takes part in: without it, the
// driver sends the password itself to any server that asks for it.
const requiredAuth = "scram-sha-256"

// queryTimeout bounds each round of work with the database: the ping that
// opens the sink, and each Write. A batch takes milliseconds locally, so a
// write that takes this long is stuck, and failing it lets the client retry
// well within the service's 30 s answer.
const queryTimeout = 10 * time.Second

// errSimpleProtocol is the error for settings that ask for the simple
// protocol, in which the driver writes the values into the SQL text itself.
// The sink sends them as parameters, apart from the statement. Only the PG*
// environment variables the driver reads can ask for it, through a service
// file that PGSERVICE names.
var errSimpleProtocol = errors.New("the environment's Postgres settings, such as a PGSERVICE file, set default_query_exec_mode=simple_protocol; the sink sends parameters with the extended protocol only")

// Sink writes accepted events to the staging table. It isn't safe for
// concurrent use; the service's writer is its only caller.
type Sink struct {
	pool *pgxpool.Pool
}

var _ ingest.DatabaseSink = (*Sink)(nil)

// settings are what the sink connects with, kept as parts, so the password is
// never written into a connection string.
type settings struct {
	// addr is the server, as host:port.
	addr     string
	user     string
	password string
	database string
}

// settingsFromEnv returns the writer's settings, with the server's address
// and the password from the variables addrVar and WriterPasswordVar name,
// read through getenv. The error names the variable, never its value.
func settingsFromEnv(getenv func(string) string) (settings, error) {
	addr, err := addrFromEnv(getenv)
	if err != nil {
		return settings{}, err
	}
	password := getenv(WriterPasswordVar)
	if password == "" {
		return settings{}, fmt.Errorf("%s isn't set; see prototypes/README.md", WriterPasswordVar)
	}
	return settings{addr: addr, user: writerUser, password: password, database: database}, nil
}

// addrFromEnv returns the server's address, defaultAddr unless the variable
// addrVar names sets another. It refuses a comma, which the driver would read
// as a list of servers, and the signs of user@host or key=value settings,
// which could put a password in a host lookup.
func addrFromEnv(getenv func(string) string) (string, error) {
	addr := cmp.Or(getenv(addrVar), defaultAddr)
	if !ingest.IsHostPort(addr) || strings.ContainsAny(addr, ",@= ") {
		return "", fmt.Errorf("%s: want one host:port, such as %s", addrVar, defaultAddr)
	}
	return addr, nil
}

// poolConfig returns pgxpool's configuration for s. It parses a connection
// string built from s's other parts, with TLS off, since Postgres here has no
// certificate, and requiredAuth, then sets the password on the parsed
// configuration, so no string ever holds it. The PG* environment variables
// the driver reads, such as PGCONNECT_TIMEOUT, apply where the string sets
// nothing.
func poolConfig(s settings) (*pgxpool.Config, error) {
	connString := (&url.URL{
		Scheme:   "postgres",
		User:     url.User(s.user),
		Host:     s.addr,
		Path:     "/" + s.database,
		RawQuery: "sslmode=disable&require_auth=" + requiredAuth,
	}).String()
	cfg, err := pgxpool.ParseConfig(connString)
	if err != nil {
		// The parser's text quotes the string, which names the server, the
		// user and the database.
		return nil, &dbError{op: "connect", reason: "invalid connection settings", cause: err}
	}
	if cfg.ConnConfig.DefaultQueryExecMode == pgx.QueryExecModeSimpleProtocol {
		return nil, errSimpleProtocol
	}
	cfg.ConnConfig.Password = s.password
	return cfg, nil
}

// Open connects to the Postgres that TELEMETRY_PG_ADDR names, or else the one
// compose.yaml starts, as telemetry_writer with the password in the variable
// WriterPasswordVar names, both read through getenv, and checks that it
// answers. Its errors never hold a connection setting.
func Open(ctx context.Context, getenv func(string) string) (*Sink, error) {
	s, err := settingsFromEnv(getenv)
	if err != nil {
		return nil, err
	}
	return open(ctx, s)
}

// open connects with s, and checks that the database answers.
func open(ctx context.Context, s settings) (*Sink, error) {
	cfg, err := poolConfig(s)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, newDBError("connect", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, newDBError("connect", err)
	}
	return &Sink{pool: pool}, nil
}

// Write inserts the records into the staging table as one batch, which
// Postgres runs as one implicit transaction, so the server stores all of its
// records or none. A Write that fails before its batch reaches the server
// stores none; one that times out or is cancelled after sending it may still
// be committed. An event the table already holds is skipped, so the client's
// retry, after a failed Write or after the service restarts, stores each event
// once. Each Write gives up after queryTimeout.
func (s *Sink) Write(ctx context.Context, records []ingest.Record) (err error) {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	batch := &pgx.Batch{}
	for i := range records {
		batch.Queue(insertEvent, eventArgs(&records[i])...)
	}
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return newDBError("insert events", err)
	}
	// Released by a defer from the moment it's held, so the connection goes
	// back to the pool even if Write panics, inside SendBatch included; pgxpool
	// destroys a connection released while still busy.
	defer conn.Release()
	results := conn.SendBatch(ctx, batch)
	// Deferred, so it runs before the release above. Close returns the batch's
	// first error, which the loop below has already returned if it saw one, or
	// else a failure after every insert, such as the commit's.
	defer func() {
		if closeErr := results.Close(); closeErr != nil && err == nil {
			err = newDBError("insert events", closeErr)
		}
	}()
	for range records {
		if _, execErr := results.Exec(); execErr != nil {
			return newDBError("insert events", execErr)
		}
	}
	return nil
}

// DBSystemName names the sink's database, Postgres, as the semantic
// conventions do, so the service records each Write as a Postgres operation.
func (*Sink) DBSystemName() dbconv.SystemNameAttr {
	return dbconv.SystemNamePostgreSQL
}

// Close closes the sink's connections, waiting for any in use.
func (s *Sink) Close() error {
	s.pool.Close()
	return nil
}
