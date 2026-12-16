#!/bin/bash
# Makes the ClickHouse prototype's events table, sql/01-events.sql, as the
# admin user CLICKHOUSE_USER names. The container runs it once, on its first
# start with an empty data volume, before 02-users.sh.
#
# A .sh file, not the .sql the image would run itself: the image gives the
# client of each .sql file the admin's password on its command line, where any
# process can read it. This gives it through the client's environment, read
# from ClickHouse's folder of the secrets volume, at TELEMETRY_SECRETS_DIR,
# /run/secrets by default; the tests set it to a folder of their own. The
# entrypoint keeps the password it reads unexported, so the client wouldn't
# get it otherwise. The entrypoint sources this file when it isn't
# executable, as on a Windows checkout, so it sets no shell options or
# variables: they would last into the entrypoint. A failure exits, which
# stops the container.

# Stop before the client runs unless the admin's password is one
# make-secrets.sh makes, 48 lowercase hex digits, so a missing, empty or
# changed file stops here, named, never its value. In a subshell, so the
# match leaves nothing behind, BASH_REMATCH included; the digits are listed,
# not ranged, so no locale can widen them.
( [[ $(<"${TELEMETRY_SECRETS_DIR:-/run/secrets}/admin") =~ ^[0123456789abcdef]{48}$ ]] ) || {
  echo "01-events.sh: ClickHouse's admin password, ${TELEMETRY_SECRETS_DIR:-/run/secrets}/admin, is missing, empty or not 48 lowercase hex digits: make the secrets again, as \"New passwords\" in prototypes/README.md shows" >&2
  exit 1
}

CLICKHOUSE_PASSWORD="$(<"${TELEMETRY_SECRETS_DIR:-/run/secrets}/admin")" \
  clickhouse client --host 127.0.0.1 --multiquery <"${BASH_SOURCE[0]%/*}/sql/01-events.sql" || exit 1
