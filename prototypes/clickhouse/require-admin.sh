#!/bin/sh
# Runs its arguments, the ClickHouse image's own entrypoint, only once
# ClickHouse's admin password is one make-secrets.sh makes. compose.yaml's
# clickhouse service runs it as its entrypoint, so it checks every start,
# those that skip the secrets service, as docker start and up --no-deps do,
# included: the image's entrypoint rewrites the admin user on every start, and
# with the file CLICKHOUSE_PASSWORD_FILE names missing or empty it makes admin
# with an empty password, open to any address, with access management.
# ClickHouse stops here instead, as Postgres's entrypoint stops on a missing
# file by itself.
#
#   require-admin.sh <command> [<argument>...]
#
# It refuses the file when it's missing, or when it holds anything but 48
# lowercase hex digits, as make-secrets.sh's require_generated checks what it
# makes, with one line on stderr that names the file, never its value, and
# exits 1 without running the command. It isn't in initdb/, since the image
# runs every .sh file there on a first start.
#
# It runs the command with CLICKHOUSE_PASSWORD_FILE naming a copy of the value
# it checked, never the value itself, since the image's entrypoint reads its
# file again by its path: a reset that deleted the admin's file between the
# two reads would have it make admin with an empty password. The copy is
# root's alone, 0600, in the container's own filesystem, on no volume or
# bind, beside the users.d/ where the entrypoint writes the same password,
# and in no folder ClickHouse loads its settings from. When it can't write the
# copy, it says so in one line on stderr that names the file, never its
# value, and exits 1 without running the command.
#
# The admin's file is in the folder at TELEMETRY_SECRETS_DIR, /run/secrets by
# default, where the service mounts its folder of the secrets volume, and the
# copy in the one at TELEMETRY_ADMIN_COPY_DIR, /etc/clickhouse-server by
# default; the tests set each to a folder of their own. POSIX sh, so the
# ClickHouse image's /bin/sh runs it, and the tests' bash.
set -eu

admin=${TELEMETRY_SECRETS_DIR:-/run/secrets}/admin
copy=${TELEMETRY_ADMIN_COPY_DIR:-/etc/clickhouse-server}/admin-password

# refuse prints why the admin's file is refused, as one line, and stops.
refuse() {
  printf '%s\n' "require-admin.sh: ClickHouse's admin password, $admin, is missing, empty or not 48 lowercase hex digits: start ClickHouse with docker compose --project-directory . -f prototypes/compose.yaml --profile clickhouse up, which runs the secrets service first" >&2
  exit 1
}

if [ ! -f "$admin" ]; then
  refuse
fi
value=$(cat "$admin")
case $value in
  *[!0-9a-f]*) refuse ;;
esac
if [ "${#value}" -ne 48 ]; then
  refuse
fi

# A new file, so one an earlier start of the container left ends up 0600 too,
# under a umask the subshell keeps to itself: the entrypoint writes files the
# server reads as the clickhouse user. printf is the shell's builtin, so the
# value is on no command line; the shell's own messages, which would make a
# second line, go nowhere.
if ! (umask 077 && rm -f "$copy" && printf '%s' "$value" >"$copy") 2>/dev/null; then
  printf '%s\n' "require-admin.sh: couldn't write $copy, the copy of ClickHouse's checked admin password that the image's entrypoint reads" >&2
  exit 1
fi
export CLICKHOUSE_PASSWORD_FILE="$copy"
exec "$@"
