//go:build postgresstack

package postgres

import (
	"os"

	"github.com/jackc/pgx/v5"
)

// InsertEvent and EventArgs are the sink's insert and its arguments, for
// stack_test.go's tests, which are outside the package: one holds an event's
// key with the same insert the sink runs, so the sink's Write waits on it.
var (
	InsertEvent = insertEvent
	EventArgs   = eventArgs
)

// QueryTimeout is the bound on each Write, for the test that a Write gives up
// on its own.
const QueryTimeout = queryTimeout

// WriterUser is the role the sink logs in as.
const WriterUser = writerUser

// ConnConfig returns the configuration the sink connects with, but as user
// with password, for stack_test.go's tests, which log in as each login role:
// built from the same parts, the environment's address included, with the
// password never in a connection string.
func ConnConfig(user, password string) (*pgx.ConnConfig, error) {
	addr, err := addrFromEnv(os.Getenv)
	if err != nil {
		return nil, err
	}
	cfg, err := poolConfig(settings{addr: addr, user: user, password: password, database: database})
	if err != nil {
		return nil, err
	}
	return cfg.ConnConfig, nil
}
