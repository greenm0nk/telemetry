//go:build postgresstack

package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"os"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
)

// initdbCheck is the outcome of checkInitdb, which runs once per test binary.
var initdbCheck struct {
	once sync.Once
	err  error
}

// requireCurrentInitdb fails the test unless the database was created from
// the SQL now in initdb/. The image runs that SQL only on an empty volume, so
// after a change there the tests would otherwise test the old SQL. It checks
// once per test binary, on a connection made as role. Every helper that
// reaches the database calls it, so every test that does depends on the
// check.
func requireCurrentInitdb(t *testing.T, role loginRole) {
	t.Helper()
	// Built outside Do: a Fatal inside it would leave the check done, and
	// passed, for every later test.
	cfg := connConfig(t, role)
	initdbCheck.once.Do(func() { initdbCheck.err = checkInitdb(t.Context(), cfg) })
	if initdbCheck.err != nil {
		t.Fatal(initdbCheck.err)
	}
}

// checkInitdb returns an error unless the fingerprint initdb/99-fingerprint.sql
// recorded as it created the database cfg connects to matches the SQL now in
// initdb/.
func checkInitdb(ctx context.Context, cfg *pgx.ConnConfig) (err error) {
	want, err := initdbFingerprint()
	if err != nil {
		return err
	}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return fmt.Errorf("connect to read the database's init SQL fingerprint: %w", err)
	}
	defer func() {
		if closeErr := conn.Close(ctx); closeErr != nil && err == nil {
			err = fmt.Errorf("close the connection that read the init SQL fingerprint: %w", closeErr)
		}
	}()
	var got string
	err = conn.QueryRow(ctx, "SELECT coalesce(obj_description('telemetry'::regnamespace, 'pg_namespace'), '')").Scan(&got)
	if err != nil {
		return fmt.Errorf("read the database's init SQL fingerprint: %w", err)
	}
	if got != want {
		return fmt.Errorf("the database was created from other SQL than prototypes/postgres/initdb/ holds now: "+
			"its fingerprint is %q, the files' %q. Recreate it, from the repository's root, with "+
			"`docker compose --project-directory . -f prototypes/compose.yaml --profile postgres down -v`, then `up --detach --wait`, "+
			"and send the generator's week again, as prototypes/README.md shows", got, want)
	}
	return nil
}

// initdbFingerprint returns the SHA-256, in hex, of initdb/'s SQL files
// concatenated in name order, as 99-fingerprint.sql computes it in the
// container with cat and sha256sum.
func initdbFingerprint() (string, error) {
	initdb := os.DirFS("initdb")
	names, err := initdbSQLFiles(initdb)
	if err != nil {
		return "", err
	}
	var all []byte
	for _, name := range names {
		data, err := fs.ReadFile(initdb, name)
		if err != nil {
			return "", fmt.Errorf("read the init SQL: %w", err)
		}
		all = append(all, data...)
	}
	sum := sha256.Sum256(all)
	return hex.EncodeToString(sum[:]), nil
}
