#!/bin/bash
# Creates the ClickHouse prototype's two users, after 01-events.sh made the
# table: ingest, which the sink inserts with, and grafana, which may only read,
# and only the scorecard views 03-scorecard.sh and the pipeline views
# 05-pipeline.sh make and grant it. Then the Collector example's two
# (prototypes/collector/): otel_writer, which its ClickHouse exporter inserts
# with, and otel_reader, which its Grafana datasource reads with, each only in
# the otel database 04-otel.sh makes. Then kafka_setup, which the kafka
# profile's kafka-setup service (prototypes/kafka/kafka-setup.sh) makes the
# Kafka consumer and its replays with. The
# container runs it once, on its first start with an empty data volume, as the
# admin user CLICKHOUSE_USER names.
#
# It reads the users' passwords, and the admin's, from ClickHouse's folder of
# the secrets volume, at TELEMETRY_SECRETS_DIR, /run/secrets by default; the
# tests set it to a folder of their own. The container's entrypoint sources it
# when it isn't executable, as on a Windows checkout, so it sets no shell
# options: they would last into the entrypoint. A failure exits, which stops
# the container.

users_secrets=${TELEMETRY_SECRETS_DIR:-/run/secrets}
ingest_password=$(<"$users_secrets/ingest") || exit 1
grafana_password=$(<"$users_secrets/grafana") || exit 1
otel_writer_password=$(<"$users_secrets/otel_writer") || exit 1
otel_reader_password=$(<"$users_secrets/otel_reader") || exit 1
kafka_setup_password=$(<"$users_secrets/kafka_setup") || exit 1
for users_user in ingest grafana otel_writer otel_reader kafka_setup; do
  users_password=${users_user}_password
  # Letters and digits only, so the password can sit in the SQL below
  # unescaped. In a subshell, so the match leaves no password in
  # BASH_REMATCH.
  if ! ( [[ "${!users_password}" =~ ^[A-Za-z0-9]{16,}$ ]] ); then
    echo "02-users.sh: the $users_user user's password, in $users_secrets/$users_user, must be at least 16 letters and digits" >&2
    exit 1
  fi
done
# The admin's, as 01-events.sh checks it.
( [[ $(<"$users_secrets/admin") =~ ^[0123456789abcdef]{48}$ ]] ) || {
  echo "02-users.sh: ClickHouse's admin password, $users_secrets/admin, is missing, empty or not 48 lowercase hex digits: make the secrets again, as \"New passwords\" in prototypes/README.md shows" >&2
  exit 1
}

# clickhouse client signs in as the admin from CLICKHOUSE_USER and
# CLICKHOUSE_PASSWORD in its environment, which keeps the password off its
# command line, where any process could read it. The entrypoint keeps the
# password it reads from its file unexported, so it's read again here, for
# this one command.
CLICKHOUSE_PASSWORD="$(<"$users_secrets/admin")" clickhouse client --host 127.0.0.1 --multiquery <<SQL || exit 1
CREATE USER IF NOT EXISTS ingest
    IDENTIFIED WITH sha256_password BY '$ingest_password'
    DEFAULT DATABASE telemetry;
GRANT INSERT ON telemetry.events TO ingest;

-- The Collector's exporter inserts the ingest service's ops metrics into the
-- otel tables, and may do nothing else: it can't read or drop them, and with
-- create_schema: false (prototypes/collector/config.yaml) it sends nothing but
-- INSERTs. ClickHouse takes a grant on the database before 04-otel.sh makes
-- it.
CREATE USER IF NOT EXISTS otel_writer
    IDENTIFIED WITH sha256_password BY '$otel_writer_password'
    DEFAULT DATABASE otel;
GRANT INSERT ON otel.* TO otel_writer;

-- kafka-setup makes the kafka profile's Kafka table and its view in
-- kafka_ingest, a Memory database, as this user, and the view inserts into the
-- events table as its definer, this user. 26.8 makes it with these grants, and
-- refuses the view without SELECT on the events table. A replay, which
-- kafka-setup makes and removes when asked, is a second Kafka table and view
-- there, by those names alone, inserting into a scratch table it makes with
-- the events table's structure.
CREATE USER IF NOT EXISTS kafka_setup
    IDENTIFIED WITH sha256_password BY '$kafka_setup_password';
GRANT CREATE DATABASE, CREATE TABLE, CREATE VIEW, SELECT ON kafka_ingest.* TO kafka_setup;
GRANT KAFKA ON *.* TO kafka_setup;
GRANT SELECT, INSERT ON telemetry.events TO kafka_setup;
GRANT DROP TABLE ON kafka_ingest.replay_queue TO kafka_setup;
GRANT DROP VIEW ON kafka_ingest.replay_view TO kafka_setup;
GRANT CREATE TABLE, DROP TABLE, SELECT, INSERT ON telemetry.events_replay TO kafka_setup;

-- Read-only, as the ClickHouse plugin's documentation asks, except for
-- max_execution_time, which the plugin sets on each query to enforce its
-- timeout. It has no grant on the table: the views run as their definer.
-- Grafana runs whatever SQL its signed-in viewers send, as this user, so each
-- query is bounded in what it takes from the server the sink writes to;
-- readonly keeps the user from changing any bound but the first:
-- - max_execution_time: 60 s, the queryTimeout of the datasource
--   (grafana/provisioning/datasources/clickhouse.yaml); a query may set 1 to
--   65, since clickhouse-go sends the time left before that timeout plus 5 s,
--   but not 0, which is no limit.
-- - max_memory_usage: 1 GiB a query; the dashboard's peaked at 13 MiB over a
--   million rows.
-- - max_memory_usage_for_user: 2 GiB across its queries, since 10 at 1 GiB
--   each would pass ClickHouse's own limit, 0.9 of an 8 GB Docker VM's RAM,
--   and fail the sink's inserts.
-- - max_result_bytes: 64 MiB a result, which Grafana holds whole: a 300 MB one
--   grew its container from 559 MiB to 3.2 GiB. A larger result of ordinary
--   columns fails (code 396), since result_overflow_mode stays throw. But
--   ClickHouse counts a constant or LowCardinality column at its stored size,
--   so a result built from them passes at any size, up to Grafana's own limit
--   of 1,000,000 rows. The cap bounds the common case, not Grafana's memory.
-- - max_temporary_data_on_disk_size_for_user: 256 MiB of spill files, across
--   the user's queries, as temp_file_limit caps the Postgres prototype's
--   Grafana role.
-- - max_concurrent_queries_for_user: 10, the Postgres prototype's connection
--   limit for its Grafana role; the datasource's pool opens at most 5
--   connections (maxOpenConns), so Grafana queues a sixth query.
CREATE SETTINGS PROFILE IF NOT EXISTS grafana_reader
    SETTINGS readonly = 1,
        max_execution_time = 60 MIN 1 MAX 65 CHANGEABLE_IN_READONLY,
        max_memory_usage = 1073741824,
        max_memory_usage_for_user = 2147483648,
        max_result_bytes = 67108864,
        max_temporary_data_on_disk_size_for_user = 268435456,
        max_concurrent_queries_for_user = 10;
CREATE USER IF NOT EXISTS grafana
    IDENTIFIED WITH sha256_password BY '$grafana_password'
    DEFAULT DATABASE telemetry
    SETTINGS PROFILE 'grafana_reader';

-- The Collector example's Grafana datasource
-- (grafana/provisioning/datasources/collector.yaml) runs its signed-in
-- viewers' SQL as this user, so it's bounded by the same profile, and may read
-- the otel tables alone: not the events table, nor the scorecard views.
CREATE USER IF NOT EXISTS otel_reader
    IDENTIFIED WITH sha256_password BY '$otel_reader_password'
    DEFAULT DATABASE otel
    SETTINGS PROFILE 'grafana_reader';
GRANT SELECT ON otel.* TO otel_reader;
SQL

# Sourced, the entrypoint would keep them.
unset users_secrets ingest_password grafana_password otel_writer_password otel_reader_password kafka_setup_password users_user users_password
