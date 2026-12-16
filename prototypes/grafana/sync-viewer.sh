#!/bin/sh
# Runs its arguments, the Grafana image's own entrypoint, while it makes sure
# Grafana has the account the prototypes sign in as: viewer, with the Viewer
# role new users get, and the password in the viewer file of Grafana's folder
# of the secrets volume. compose.yaml's grafana service runs it as its
# entrypoint, so the account is synced on every start: up, restart and
# docker start alike. Grafana OSS makes users through its HTTP API alone, so
# the sync runs in the background: it waits for Grafana's API, then, signed
# in as admin with the admin file's password, looks viewer up:
# - with no viewer, as on a new grafana-data volume, it creates one;
# - with one that signs in with the file's password, it changes nothing, so
#   the viewer's sessions survive a restart;
# - with one that doesn't, it sets the file's password, which ends the
#   viewer's sessions, as a new password should. That sign-in, which fails,
#   counts toward Grafana's lockout of five failures in five minutes, once
#   for each new password.
# It then checks that viewer signs in, and only then writes the marker
# compose.yaml's health check waits for, so up --wait returns once viewer
# can sign in. It removes the marker first, so a restarted container isn't
# healthy before its own sync. A sync that fails, as while admin or viewer is
# locked out after five wrong passwords, or while grafana-data, older than the
# secrets volume, holds another admin password, is tried again every 10 s
# until it succeeds: Grafana serves meanwhile, but isn't healthy.
#
# Grafana reads the certificate of ClickHouse's CA as it reads its
# datasources, and a profile that starts no ClickHouse leaves that file empty.
# If it was empty as Grafana started, the script waits, after the sync and its
# marker, for another profile's up to fill it, looking every 5 s, then has
# Grafana read its datasources again, once, trying every 10 s until Grafana
# does. It looks for no later change: a new certificate keeps the same CA.
#
#   sync-viewer.sh <command> [<argument>...]
#
# Grafana stays the container's first process: the shell replaces itself
# with the command, and the sync runs beside it, left a zombie once it ends,
# since Grafana reaps no child it didn't start. Each password reaches curl in
# a config on its stdin, never on a command line, which any process can
# read, and only Grafana on localhost, never a proxy. It prints statuses and
# actions, never a value.
#
# The folder is at TELEMETRY_SECRETS_DIR, /run/secrets by default, where the
# service mounts its folder of the secrets volume; Grafana at localhost, on
# GF_SERVER_HTTP_PORT, 3000 by default, as Grafana listens; and the marker in
# TMPDIR, /tmp by default. The tests set each. POSIX sh, so the Grafana
# image's busybox sh runs it, and the tests' bash.
set -eu

secrets=${TELEMETRY_SECRETS_DIR:-/run/secrets}
grafana=http://localhost:${GF_SERVER_HTTP_PORT:-3000}
marker=${TMPDIR:-/tmp}/grafana-viewer-synced
ca=$secrets/clickhouse-ca.crt
ca_seconds=5
retry_seconds=10
lf='
'

# say prints its arguments, statuses and actions only, as one line of the
# log.
say() {
  printf 'sync-viewer: %s\n' "$*"
}

# escaped prints its input with a backslash before each \ and ", which both
# a JSON string and a quoted value in curl's config take as that character.
escaped() {
  sed 's/[\\"]/\\&/g'
}

# request sends Grafana one request, signed as $1, admin or viewer, with the
# password in the file of that name in the secrets folder: the method $2, to
# the path $3, with the JSON body $4 if there's one. It prints the answer's
# body, then its status on a line of its own, 000 for no answer.
request() {
  {
    printf 'user = "%s:%s"\n' "$1" "$(escaped <"$secrets/$1")"
    if [ "$#" -ge 4 ]; then
      printf 'data-binary = "%s"\n' "$(printf '%s' "$4" | escaped)"
    fi
  } | curl -q -s --noproxy '*' --max-time 10 -K - -w '\n%{http_code}' -X "$2" \
    -H 'Content-Type: application/json' "$grafana$3" || true
}

# status prints the status that ends $1, an answer request printed.
status() {
  printf '%s' "${1##*"$lf"}"
}

# viewer_password_json prints the viewer file's password as a JSON string,
# quotes included.
viewer_password_json() {
  printf '"%s"' "$(escaped <"$secrets/viewer")"
}

# signs_in succeeds if viewer signs in with the viewer file's password,
# logging the status.
signs_in() {
  answer=$(request viewer GET /api/user)
  say "viewer's sign-in: $(status "$answer")"
  [ "$(status "$answer")" = 200 ]
}

# create_viewer creates viewer, with the viewer file's password, and succeeds
# if viewer then signs in.
create_viewer() {
  answer=$(request admin POST /api/admin/users "{\"name\":\"Viewer\",\"login\":\"viewer\",\"password\":$(viewer_password_json)}")
  say "create viewer: $(status "$answer")"
  [ "$(status "$answer")" = 200 ] && signs_in
}

# keep_or_reset keeps viewer, the user $1 by its id, if it signs in with the
# viewer file's password, or else sets that password and succeeds if viewer
# then signs in. Grafana answers a reset to the password a user already has
# with a 500, so the sign-in comes first.
keep_or_reset() {
  if signs_in; then
    return 0
  fi
  answer=$(request admin PUT "/api/admin/users/$1/password" "{\"password\":$(viewer_password_json)}")
  say "set viewer's password: $(status "$answer")"
  [ "$(status "$answer")" = 200 ] && signs_in
}

# sync_viewer makes Grafana's viewer the viewer file's, once, as this file's
# header says, and succeeds if viewer then signs in with its password.
sync_viewer() {
  for file in admin viewer; do
    if [ ! -s "$secrets/$file" ]; then
      say "$secrets/$file is missing or empty"
      return 1
    fi
  done
  answer=$(request admin GET '/api/users/lookup?loginOrEmail=viewer')
  say "look up viewer: $(status "$answer")"
  case $(status "$answer") in
    404) create_viewer ;;
    401)
      say "admin's password was refused: if this lasts past 5 minutes, Grafana's data is older than the secrets volume, and down -v with its profile starts it again (prototypes/README.md)"
      return 1
      ;;
    200)
      id=$(printf '%s' "${answer%"$lf"*}" | sed -n 's/.*"id":\([0-9][0-9]*\)[,}].*/\1/p')
      if [ -z "$id" ]; then
        say "look up viewer: no id in the answer"
        return 1
      fi
      keep_or_reset "$id"
      ;;
    *) return 1 ;;
  esac
}

# reload_datasources has Grafana read its datasources again, with the files
# they name, and succeeds if it did.
reload_datasources() {
  answer=$(request admin POST /api/admin/provisioning/datasources/reload)
  say "reload the datasources: $(status "$answer")"
  [ "$(status "$answer")" = 200 ]
}

# take_new_ca waits until the CA's file is filled, then reloads the
# datasources, which read it.
take_new_ca() {
  until [ -s "$ca" ]; do
    sleep "$ca_seconds"
  done
  until reload_datasources; do
    say "trying again in $retry_seconds s"
    sleep "$retry_seconds"
  done
}

rm -f "$marker"
# Noted before Grafana starts, so a file filled as it starts is read again.
ca_at_start=filled
if [ ! -s "$ca" ]; then
  ca_at_start=empty
fi
(
  until curl -q -fs --noproxy '*' --max-time 5 "$grafana/api/health" >/dev/null; do
    sleep 1
  done
  until sync_viewer; do
    say "trying again in $retry_seconds s"
    sleep "$retry_seconds"
  done
  : >"$marker"
  say "synced viewer"
  if [ "$ca_at_start" = empty ]; then
    take_new_ca
  fi
) &
exec "$@"
