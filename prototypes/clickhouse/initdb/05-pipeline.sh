#!/bin/bash
# Makes the Kafka comparison profile's pipeline views, sql/05-pipeline.sql, as
# the admin user CLICKHOUSE_USER names. The container runs it once, on its
# first start with an empty data volume, after 02-users.sh made the users.
#
# A .sh file, not a .sql one, to keep the admin's password off the client's
# command line, as 01-events.sh says, which checks the password as this does.

( [[ $(<"${TELEMETRY_SECRETS_DIR:-/run/secrets}/admin") =~ ^[0123456789abcdef]{48}$ ]] ) || {
  echo "05-pipeline.sh: ClickHouse's admin password, ${TELEMETRY_SECRETS_DIR:-/run/secrets}/admin, is missing, empty or not 48 lowercase hex digits: make the secrets again, as \"New passwords\" in prototypes/README.md shows" >&2
  exit 1
}

CLICKHOUSE_PASSWORD="$(<"${TELEMETRY_SECRETS_DIR:-/run/secrets}/admin")" \
  clickhouse client --host 127.0.0.1 --multiquery <"${BASH_SOURCE[0]%/*}/sql/05-pipeline.sql" || exit 1
