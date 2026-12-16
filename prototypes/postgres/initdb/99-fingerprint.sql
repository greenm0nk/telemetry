-- Records which init SQL created this database: a SHA-256 of this folder's
-- .sql files, concatenated in name order. Named to run last, after any .sql
-- file added later, so the hash is recorded once all of them have run. The
-- image runs them only on an empty volume, so after a change here an existing
-- database keeps the old SQL's objects; the stack tests compare this with the
-- files' own hash, and fail until the volume is recreated. The image also runs
-- *.sh files and compressed SQL, such as *.sql.gz, which the hash doesn't
-- cover; this folder holds none.

\set initdb_sha256 `cat /docker-entrypoint-initdb.d/*.sql | sha256sum | cut -d ' ' -f 1`
COMMENT ON SCHEMA telemetry IS :'initdb_sha256';
