-- The Postgres prototype's roles. The Postgres image runs the files in this
-- folder in name order, once, as its superuser, when it creates the database
-- on an empty volume (/docker-entrypoint-initdb.d). psql reads the login
-- roles' passwords from Postgres's folder of the secrets volume, which
-- compose.yaml mounts at /run/secrets, so this file holds none, and no
-- environment does.

\set writer_password `cat /run/secrets/writer`
\set grafana_password `cat /run/secrets/grafana`

-- Stop before any role is made unless each password is one make-secrets.sh
-- makes, 48 lowercase hex digits: psql reads a missing file as empty, and
-- would make the role with that password. The image runs psql with
-- ON_ERROR_STOP, so the exception stops the database's creation; it names
-- the file, never the value. The digits are listed, not ranged, so no
-- collation can widen them.
SELECT :'writer_password' !~ '^[0123456789abcdef]{48}$' AS writer_bad,
  :'grafana_password' !~ '^[0123456789abcdef]{48}$' AS grafana_bad \gset
\if :writer_bad
DO $$ BEGIN RAISE EXCEPTION '01-roles.sql: /run/secrets/writer, the writer role password, is missing, empty or not 48 lowercase hex digits: make the secrets again, as New passwords in prototypes/README.md shows'; END $$;
\endif
\if :grafana_bad
DO $$ BEGIN RAISE EXCEPTION '01-roles.sql: /run/secrets/grafana, the grafana role password, is missing, empty or not 48 lowercase hex digits: make the secrets again, as New passwords in prototypes/README.md shows'; END $$;
\endif

-- Owns the schema, the staging table and the views, and can't log in. The
-- views run with its rights, so Grafana reads them with none on the table.
CREATE ROLE telemetry_owner NOLOGIN;

-- The ingest service's sink: it may insert events, and nothing more. Its
-- commits don't wait for the disk, a trade for the prototype only, which
-- prototypes/README.md describes: a crash can lose the last few batches it
-- acknowledged, though the database stays consistent. Grafana's role and the
-- server keep the default.
CREATE ROLE telemetry_writer LOGIN PASSWORD :'writer_password';
ALTER ROLE telemetry_writer SET synchronous_commit = off;

-- Grafana: it may read the scorecard views, and nothing more. Its sessions are
-- read-only by default, a guard against accidents; a session can turn that
-- off, so it's the missing grants that refuse a write.
CREATE ROLE telemetry_grafana LOGIN PASSWORD :'grafana_password';
ALTER ROLE telemetry_grafana SET default_transaction_read_only = on;

-- Grafana runs whatever SQL its viewers send, as this role, so the
-- role is bounded in what it shares with the server. At most 10 connections,
-- a limit a role can't raise for itself; Grafana's datasource opens at most
-- 5. And at most 256 MB of temporary files a session: only a superuser may
-- change temp_file_limit, so the role can't lift it.
ALTER ROLE telemetry_grafana CONNECTION LIMIT 10;
ALTER ROLE telemetry_grafana SET temp_file_limit = '256MB';

-- By default every role may connect to a database and create temporary tables
-- in it. Here only the two login roles may connect, and neither may create
-- anything.
REVOKE ALL ON DATABASE :"DBNAME" FROM PUBLIC;
GRANT CONNECT ON DATABASE :"DBNAME" TO telemetry_writer, telemetry_grafana;
REVOKE ALL ON SCHEMA public FROM PUBLIC;

-- Creating a large object needs no grant, and PUBLIC may run the functions
-- that create one, so either login role, with Grafana's read-only default
-- turned off, could store data in them. No role here needs them.
REVOKE EXECUTE ON FUNCTION lo_creat(integer), lo_create(oid), lo_from_bytea(oid, bytea), lo_put(oid, bigint, bytea) FROM PUBLIC;

-- PUBLIC may also run these, read-only sessions included: writing messages to
-- the WAL; sending a notification through the pg_notify function (the NOTIFY
-- statement needs no privilege, so it stays); taking advisory locks, which can
-- hold up every other session that takes the same lock; and exporting a
-- snapshot, which writes a file for each call, uncapped by temp_file_limit.
-- Grafana's viewers could run them as telemetry_grafana, and no role
-- here needs them. The signatures are Postgres 18's: a wrong one fails the
-- database's creation.
REVOKE EXECUTE ON FUNCTION
  pg_logical_emit_message(boolean, text, text, boolean),
  pg_logical_emit_message(boolean, text, bytea, boolean),
  pg_notify(text, text),
  pg_export_snapshot(),
  pg_advisory_lock(bigint),
  pg_advisory_lock(integer, integer),
  pg_advisory_lock_shared(bigint),
  pg_advisory_lock_shared(integer, integer),
  pg_try_advisory_lock(bigint),
  pg_try_advisory_lock(integer, integer),
  pg_try_advisory_lock_shared(bigint),
  pg_try_advisory_lock_shared(integer, integer),
  pg_advisory_xact_lock(bigint),
  pg_advisory_xact_lock(integer, integer),
  pg_advisory_xact_lock_shared(bigint),
  pg_advisory_xact_lock_shared(integer, integer),
  pg_try_advisory_xact_lock(bigint),
  pg_try_advisory_xact_lock(integer, integer),
  pg_try_advisory_xact_lock_shared(bigint),
  pg_try_advisory_xact_lock_shared(integer, integer)
FROM PUBLIC;

-- Nor may the login roles connect to the server's other databases, where
-- PUBLIC's default rights would let them create temporary tables.
REVOKE ALL ON DATABASE postgres, template1 FROM PUBLIC;
