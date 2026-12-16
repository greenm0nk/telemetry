package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgconn/ctxwatch"
	"github.com/jackc/pgx/v5/pgproto3"
)

// requireNoneOf fails the test if err's text holds any of secrets.
func requireNoneOf(t *testing.T, err error, secrets ...string) {
	t.Helper()
	for _, s := range secrets {
		if strings.Contains(err.Error(), s) {
			t.Errorf("error %q holds %q", err, s)
		}
	}
}

// A refusal names its SQLSTATE code, but none of the database's text, which
// can quote the event's values.
func TestDBErrorNamesTheSQLStateButNoValue(t *testing.T) {
	const id = "019a7a4c-0000-7000-8000-000000000001"
	pgErr := &pgconn.PgError{
		Severity:       "ERROR",
		Code:           "23505",
		Message:        "duplicate key value violates unique constraint \"events_pkey\"",
		Detail:         "Key (tenant, app, id)=(0, demo, " + id + ") already exists.",
		ConstraintName: "events_pkey",
	}
	err := newDBError("insert events", fmt.Errorf("batch: %w", pgErr))
	if got, want := err.Error(), "insert events: refused by the database, SQLSTATE 23505"; got != want {
		t.Errorf("error = %q, want %q", got, want)
	}
	requireNoneOf(t, err, id, "demo", "duplicate key")
	if got, ok := errors.AsType[*pgconn.PgError](err); !ok || got != pgErr {
		t.Errorf("errors.AsType[*pgconn.PgError] = %v, %v, want the database's error", got, ok)
	}
}

func TestDBErrorNamesAFixedReasonForEachClass(t *testing.T) {
	const secret = "host=db.internal user=telemetry_writer"
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"deadline", fmt.Errorf("%s: %w", secret, context.DeadlineExceeded), "write: timed out"},
		{"cancelled", fmt.Errorf("%s: %w", secret, context.Canceled), "write: cancelled"},
		{"cancelled before the call starts", fmt.Errorf("%s: %w", secret, alreadyCancelledError(t)), "write: cancelled"},
		{"anything else", errors.New(secret), "write: database driver error"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := newDBError("write", tt.err)
			if err.Error() != tt.want {
				t.Errorf("error = %q, want %q", err, tt.want)
			}
			if !errors.Is(err, tt.err) {
				t.Errorf("error doesn't wrap its cause")
			}
		})
	}
}

// alreadyCancelledError returns pgconn's own error for a pipeline started on a
// context already cancelled, as the sink's SendBatch can meet it: a timeout,
// by pgconn.Timeout, that wraps context.Canceled. pgconn builds it with an
// unexported constructor, so it comes from a connection built over an
// in-memory pipe, with no server: StartPipeline checks the context before it
// sends anything.
func alreadyCancelledError(t *testing.T) error {
	t.Helper()
	client, server := net.Pipe()
	t.Cleanup(func() {
		if err := errors.Join(client.Close(), server.Close()); err != nil {
			t.Errorf("close the pipe: %v", err)
		}
	})
	conn, err := pgconn.Construct(&pgconn.HijackedConn{
		Conn: client,
		Config: &pgconn.Config{
			BuildFrontend: func(r io.Reader, w io.Writer) *pgproto3.Frontend { return pgproto3.NewFrontend(r, w) },
			BuildContextWatcherHandler: func(c *pgconn.PgConn) ctxwatch.Handler {
				return &pgconn.DeadlineContextWatcherHandler{Conn: c.Conn()}
			},
		},
	})
	if err != nil {
		t.Fatalf("build a connection over a pipe: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err = conn.StartPipeline(ctx).Close()
	// The case is only worth its place while pgconn's error is both.
	if !pgconn.Timeout(err) || !errors.Is(err, context.Canceled) {
		t.Fatalf("a pipeline started on a cancelled context fails with %v, want a pgconn timeout that wraps context.Canceled", err)
	}
	return err
}
