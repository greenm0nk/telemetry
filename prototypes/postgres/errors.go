package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
)

// dbError is an error from the database or its driver, whose text names only
// the operation that failed and a fixed reason: the SQLSTATE code the database
// answered with, or a class such as a timeout. The driver's own text can quote
// an event's values, as a key's value in a constraint error's detail, or the
// connection's host, user and database, and the ingest service logs a sink's
// errors as they are. The driver's error stays reachable through Unwrap, for
// callers that inspect it.
type dbError struct {
	op     string
	reason string
	cause  error
}

func (e *dbError) Error() string {
	return e.op + ": " + e.reason
}

func (e *dbError) Unwrap() error {
	return e.cause
}

// newDBError returns the error for op, which failed with err.
func newDBError(op string, err error) error {
	return &dbError{op: op, reason: reasonFor(err), cause: err}
}

// reasonFor returns a description of err that holds nothing from its text.
func reasonFor(err error) string {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return "refused by the database, SQLSTATE " + pgErr.Code
	}
	switch {
	// First: pgconn marks a context already cancelled when a call starts as a
	// timeout too, wrapping context.Canceled. A deadline's timeout doesn't wrap
	// it.
	case errors.Is(err, context.Canceled):
		return "cancelled"
	// pgconn marks the timeouts it meets itself; a deadline that ends the wait
	// for a pooled connection comes back as the context's own error.
	case pgconn.Timeout(err), errors.Is(err, context.DeadlineExceeded):
		return "timed out"
	}
	if _, ok := errors.AsType[*pgconn.ConnectError](err); ok {
		return "connection failed"
	}
	return "database driver error"
}
