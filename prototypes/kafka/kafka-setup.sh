#!/bin/bash
# The kafka-setup service's entrypoint (compose.yaml), run on ClickHouse's
# image. With no argument, as on every --profile kafka up, once ClickHouse
# and Kafka are healthy, it makes ClickHouse's Kafka consumer in kafka_ingest,
# a Memory database: the Kafka table, which reads the topic, and the
# materialized view that inserts what it reads into telemetry.events.
# ClickHouse forgets the tables when it stops, so after a restart nothing
# dials Kafka until this script runs again. Until it stops, they dial Kafka,
# under --profile clickhouse too, whose up doesn't recreate a running
# ClickHouse (README.md).
#
# Run by hand with docker compose run (README.md), its one argument picks
# another mode. replay removes any replay made before, then makes the scratch
# table telemetry.events_replay, with the events table's structure, and a
# second Kafka table and view in kafka_ingest, which read the topic from its
# start into the scratch table, in a new consumer group: ClickHouse's Kafka
# table starts a group with no committed offset at the first record the topic
# still holds.
# remove-replay removes the three. Each mode signs in to ClickHouse as
# kafka_setup, and exits 0 when done, and 1 naming the step that failed.
#
# The client dials ClickHouse in TLS, and sends nothing until ClickHouse's
# certificate has passed its check: for the host clickhouse, from the CA whose
# certificate make-certs.sh puts in the secrets folder, and no other.
# extendedVerification is what checks the host, and disableProtocols leaves
# TLS 1.2 and later.
#
# kafka_setup's password reaches the client in a config file in a private
# folder, removed on exit, and the clickhouse user's Kafka password in the SQL
# on the client's stdin. printf, a builtin, writes both, so neither is on a
# command line or in the environment. ClickHouse shows the Kafka password as
# [HIDDEN] in system.query_log, system.tables, SHOW CREATE TABLE and its log.
# It prints names, never a value. TELEMETRY_SECRETS_DIR (/run/secrets) and
# TMPDIR are for the tests.
set -euo pipefail

# shellcheck source=names.sh
. "${BASH_SOURCE[0]%/*}/names.sh"

secrets=${TELEMETRY_SECRETS_DIR:-/run/secrets}

# The replay's tables. 02-users.sh lets kafka_setup drop these by name alone.
replay_queue=kafka_ingest.replay_queue
replay_view=kafka_ingest.replay_view
replay_table=telemetry.events_replay

# columns are the Kafka table's: telemetry.events' own, names and types in its
# order (clickhouse/initdb/sql/01-events.sql), but stored_at, which ClickHouse
# fills, as a test checks. They're the record cmd/kafka produces, one event a
# record, keyed by its id: a JSON object whose keys are these names; integers
# and sample_rate as JSON numbers, consent_categories as an array of strings,
# every other value as a JSON string, "" when absent, props holding its JSON
# text and id its UUID; and each time in UTC as "YYYY-MM-DD hh:mm:ss.ffffff",
# which ClickHouse's default date_time_input_format, basic, reads.
columns="
    envelope_version Int64,
    app LowCardinality(String),
    app_version LowCardinality(String),
    build LowCardinality(String),
    env LowCardinality(String),
    platform LowCardinality(String),
    os_major Int64,
    device_tier LowCardinality(String),
    network_type LowCardinality(String),
    region LowCardinality(String),
    tenant LowCardinality(String),
    subject_mode LowCardinality(String),
    subject_id String,
    consent_policy_version Int64,
    consent_categories Array(LowCardinality(String)),
    sent_at DateTime64(6, 'UTC'),
    sdk_version LowCardinality(String),
    id UUID,
    name LowCardinality(String),
    schema_version Int64,
    event_time DateTime64(6, 'UTC'),
    category LowCardinality(String),
    sample_rate Float64,
    props String,
    ingested_at DateTime64(6, 'UTC')"

usage="it takes no argument, to make the consumer, or one: replay, to replay the topic into $replay_table, or remove-replay, to remove the replay"

say() {
  printf 'kafka-setup: %s\n' "$*"
}

fail() {
  say "$*" >&2
  exit 1
}

# require_made stops unless the secrets folder's file $1 holds 48 lowercase
# hex digits, the form make-secrets.sh makes, naming it, as $2 says.
require_made() {
  local file=$secrets/$1 value=
  if [[ -f $file ]]; then
    value=$(<"$file")
  fi
  if [[ ${#value} -ne 48 || $value == *[!0123456789abcdef]* ]]; then
    fail "$2, $file, is missing, empty or not 48 lowercase hex digits: start the profile with docker compose --project-directory . -f prototypes/compose.yaml --profile kafka up, which runs the secrets service first"
  fi
}

# client_settings prints the client's config: kafka_setup's sign-in, and how
# it dials.
client_settings() {
  printf '<config><user>kafka_setup</user><password>%s</password><secure>1</secure><port>9440</port>\n' "$setup_password"
  printf '<openSSL><client><caConfig>%s</caConfig><loadDefaultCAFile>false</loadDefaultCAFile>\n' "$secrets/clickhouse-ca.crt"
  printf '<verificationMode>strict</verificationMode><extendedVerification>true</extendedVerification>\n'
  printf '<disableProtocols>sslv2,sslv3,tlsv1,tlsv1_1</disableProtocols></client></openSSL></config>\n'
}

# client runs ClickHouse's client on the SQL on its stdin, signed in as
# kafka_setup.
client() {
  clickhouse client --config-file "$client_config" --host clickhouse --multiquery
}

# queue_sql prints the statement of the Kafka table $1, which reads the topic
# in the consumer group $2, and holds the Kafka password. A record it can't
# read goes to system.dead_letter_queue, which
# clickhouse/config.d/dead-letter-queue.xml configures, and the next is read.
queue_sql() {
  printf 'CREATE TABLE IF NOT EXISTS %s\n(%s\n)\nENGINE = Kafka\n' "$1" "$columns"
  printf "SETTINGS kafka_broker_list = 'kafka:19092',\n"
  printf "    kafka_topic_list = '%s',\n" "$kafka_topic"
  printf "    kafka_group_name = '%s',\n" "$2"
  printf "    kafka_format = 'JSONEachRow',\n"
  printf "    kafka_security_protocol = 'sasl_plaintext',\n"
  printf "    kafka_sasl_mechanism = 'SCRAM-SHA-512',\n"
  printf "    kafka_sasl_username = 'clickhouse',\n"
  printf "    kafka_sasl_password = '%s',\n" "$kafka_password"
  printf "    kafka_handle_error_mode = 'dead_letter_queue';\n"
}

# view_sql prints the statement of the view $1, which inserts what the Kafka
# table $3 reads into $2 as its definer, kafka_setup.
view_sql() {
  printf 'CREATE MATERIALIZED VIEW IF NOT EXISTS %s TO %s\n' "$1" "$2"
  printf '%s\n' 'DEFINER = CURRENT_USER SQL SECURITY DEFINER'
  printf 'AS SELECT * FROM %s;\n' "$3"
}

# make_database makes kafka_ingest, unless it's there.
make_database() {
  if ! printf 'CREATE DATABASE IF NOT EXISTS kafka_ingest ENGINE = Memory;\n' | client; then
    fail "couldn't make the kafka_ingest database"
  fi
  say "kafka_ingest is there"
}

# make_queue makes the Kafka table $1, reading in the consumer group $2. The
# client's output goes nowhere: an error could quote the statement's
# password.
make_queue() {
  if ! queue_sql "$1" "$2" | client >/dev/null 2>&1; then
    fail "couldn't make $1, the Kafka table; the client's output is dropped, since it could quote the password"
  fi
  say "$1 is there"
}

# make_view makes the view $1, from the Kafka table $3 into $2.
make_view() {
  if ! view_sql "$1" "$2" "$3" | client; then
    fail "couldn't make $1, the view into $2"
  fi
  say "$1 is there"
}

# remove_replay drops the replay's view, Kafka table and scratch table, where
# they're there, the view first, so nothing inserts into a table it drops.
remove_replay() {
  if ! printf '%s\n' "DROP VIEW IF EXISTS $replay_view;" "DROP TABLE IF EXISTS $replay_queue;" "DROP TABLE IF EXISTS $replay_table;" | client; then
    fail "couldn't remove the replay: $replay_view, $replay_queue and $replay_table"
  fi
  say "no replay is there"
}

# replay makes a replay anew: the scratch table, then the Kafka table, in a
# consumer group named for the second it began, so each replay's group is
# new, then the view, which starts it.
replay() {
  local group
  group=$kafka_replay_prefix$(date -u +%Y%m%dT%H%M%SZ)
  remove_replay
  if ! printf 'CREATE TABLE %s AS telemetry.events;\n' "$replay_table" | client; then
    fail "couldn't make $replay_table, the replay's scratch table"
  fi
  say "$replay_table is there"
  make_queue "$replay_queue" "$group"
  make_view "$replay_view" "$replay_table" "$replay_queue"
  say "replaying $kafka_topic from its start in the consumer group $group"
}

if (($# > 1)); then
  fail "$usage"
fi
mode=${1-}
case $mode in
  '' | replay | remove-replay) ;;
  *) fail "$usage" ;;
esac

require_made clickhouse "kafka_setup's ClickHouse password"
require_made kafka "the clickhouse user's Kafka password"
setup_password=$(<"$secrets/clickhouse")
kafka_password=$(<"$secrets/kafka")

private=$(mktemp -d)
trap 'rm -rf "$private"' EXIT
trap 'exit 1' HUP INT TERM
client_config=$private/client.xml
if ! (umask 077 && client_settings >"$client_config") 2>/dev/null; then
  fail "couldn't write the client's config in $private"
fi

# Each mode needs kafka_ingest, which a restart of ClickHouse forgets.
make_database
case $mode in
  '')
    make_queue kafka_ingest.events_queue "$kafka_group"
    make_view kafka_ingest.events_view telemetry.events kafka_ingest.events_queue
    ;;
  replay) replay ;;
  remove-replay) remove_replay ;;
esac
say "done"
