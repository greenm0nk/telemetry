#!/bin/sh
# Makes the prototypes' local passwords, and Grafana's secret_key, inside
# Docker. compose.yaml's secrets service runs it on every up, on the secrets
# volume, before the services that read them start, so no host file ever
# holds one.
#
#   make-secrets.sh             make each value the volume lacks
#   make-secrets.sh set <name>  set a value from stdin: <name> is
#                               grafana-cloud-token, grafana-cloud-url or
#                               grafana-cloud-user, a Grafana Cloud setting,
#                               google-client-id, google-client-secret or
#                               google-email, a Google sign-in setting, or
#                               grafana-viewer, the viewer's password
#   make-secrets.sh reset       delete the stores' folders, in grafana/ every
#                               value it makes, the viewer's password among
#                               them, and Grafana's copies, keeping the
#                               Grafana Cloud and Google sign-in settings,
#                               and the Collector's and kafka-setup's
#                               copies, and the CA make-certs.sh made, its
#                               key and every copy of its certificate, so
#                               the next up makes new ones
#
# The volume holds a folder for each service that reads it, which that
# service alone mounts, read-only, at /run/secrets:
# - postgres/: superuser, writer and grafana, the roles' passwords;
# - clickhouse/: admin, ingest and grafana, the users' passwords,
#   otel_writer and otel_reader, the Collector example's, and kafka_setup,
#   the kafka profile's setup user's;
# - grafana/: admin, its admin's password; viewer, the password of viewer,
#   the account grafana/sync-viewer.sh makes, which you may choose, with
#   secrets/set-password.sh; secret-key, the key it encrypts its stored
#   secrets with; postgres and clickhouse, copies of the two stores' grafana
#   passwords, and clickhouse-otel, of ClickHouse's otel_reader password,
#   which follow the stores' own; grafana-cloud-token, grafana-cloud-url and
#   grafana-cloud-user, the Grafana Cloud datasource's read token, query URL
#   and user; and google-client-id, google-client-secret and google-email,
#   the Google sign-in's client and the one account it lets in, which
#   compose.google.yaml reads. Those six are set by hand, each empty until
#   set, so Grafana, which stops on a file it can't read, starts;
# - collector/: clickhouse, a copy of ClickHouse's otel_writer password, which
#   the Collector's exporter inserts with;
# - kafka/: ingest and clickhouse, the Kafka users' SCRAM passwords;
# - kafka-setup/: clickhouse, a copy of ClickHouse's kafka_setup password,
#   which it signs in to ClickHouse with, and kafka, a copy of Kafka's
#   clickhouse password, which ClickHouse's Kafka table reads with.
# make-certs.sh, which runs next, adds the certificates, and says where. Of
# its files this makes one, empty: grafana/clickhouse-ca.crt, since Grafana
# stops on a missing file, and some profiles start it with no certs service.
#
# Each value is 48 lowercase hex digits from /dev/urandom, made only if its
# file is missing or empty, the viewer's password too, which set replaces with
# the one you choose: a value already there is kept, since the stores
# set their passwords only when their data volume is new. So never delete one
# file by hand to get a new password: a store whose data volume holds the old
# one would refuse the new one, and a store started without the generator
# would find none. ClickHouse checks its admin's file on every start, through
# clickhouse/require-admin.sh, Grafana stops on a missing admin or secret-key
# file, and Postgres's entrypoint stops on a missing file by itself, so
# neither ClickHouse nor Grafana runs with an empty or default admin
# password. "New passwords" in prototypes/README.md is the way: reset,
# with the stores' data volumes deleted. reset deletes the stores' folders
# whole, so a start that skips the secrets service, as docker start does,
# fails to mount them, before a store reads any file. A copy
# that differs from its source is made again from it. Each file is written
# beside its place, under a name of this run's own, and then put there in one
# step, so an interrupted run leaves the old file or none, never half a
# value, and two runs on one volume never write the same file. Whether a
# value is there, empty or missing is decided by one look, before it's made:
# an empty file is replaced, and a missing one linked into place, which fails
# rather than replace one another run put there meanwhile, so that one is
# kept. It sets no owner and no mode: the files keep the default 0644, which
# every service's user can read, and each container sees only its own
# folder. It prints names and counts, never a value.
#
# The volume is at TELEMETRY_SECRETS_DIR, /run/secrets by default, where the
# secrets service mounts it; the tests set it to a folder of their own. POSIX
# sh, so the Grafana image's busybox sh runs it, and the tests' bash.
set -eu

dir=${TELEMETRY_SECRETS_DIR:-/run/secrets}

# generated are the values make_missing makes, by path under dir, and copies
# the copies of the stores' passwords other services read, Grafana's, the
# Collector's and kafka-setup's, each copy:source. reset deletes both, from
# these lists, so it misses none added later.
generated='postgres/superuser postgres/writer postgres/grafana
clickhouse/admin clickhouse/ingest clickhouse/grafana clickhouse/otel_writer clickhouse/otel_reader clickhouse/kafka_setup
grafana/admin grafana/secret-key grafana/viewer
kafka/ingest kafka/clickhouse'
copies='grafana/postgres:postgres/grafana grafana/clickhouse:clickhouse/grafana
grafana/clickhouse-otel:clickhouse/otel_reader collector/clickhouse:clickhouse/otel_writer
kafka-setup/clickhouse:clickhouse/kafka_setup kafka-setup/kafka:kafka/clickhouse'

# settings are the Grafana Cloud datasource's files in grafana/, then the
# Google sign-in's, the values set by hand, which reset keeps.
settings='grafana-cloud-token grafana-cloud-url grafana-cloud-user google-client-id google-client-secret google-email'

# stores are the stores' folders, which hold nothing but values make_missing
# makes, so reset deletes them whole.
stores='postgres clickhouse kafka'

cr=$(printf '\r')
lf='
'
# bom is the UTF-8 byte order mark, which a PowerShell 5.1 pipe into a program
# sends before the value.
bom=$(printf '\357\273\277')

# pending is the file being written, beside its place, which an exit before
# it's put there removes.
pending=
trap 'if [ -n "$pending" ]; then rm -f "$pending"; fi' EXIT
trap 'exit 1' HUP INT TERM

made=0
copied=0
kept=0
deleted=0

# say prints its arguments, names and counts only, as one line of the log.
say() {
  printf 'make-secrets: %s\n' "$*"
}

# fail prints its arguments as an error and stops.
fail() {
  printf 'make-secrets: %s\n' "$*" >&2
  exit 1
}

# start sets pending to a new file beside $1, a path under dir such as
# postgres/writer, named with a dot so no reader takes it for a value, and
# for this run alone, by its host and process: each container has a host
# name of its own, and its first process is 1 in every container.
start() {
  pending="$dir/${1%/*}/.${1##*/}.new.${HOSTNAME:-local}.$$"
}

# finish moves pending to $1, a path under dir, in one step, replacing what's
# there.
finish() {
  mv -f "$pending" "$dir/$1"
  pending=
}

# publish puts pending at $1, a path under dir that held no file, in one
# step, as a second link to it, then drops pending's own name. ln fails
# rather than replace a file another run put there meanwhile, which publish
# keeps, quietly, returning 1; any other failure stops it, with ln's message.
publish() {
  if why=$(ln "$pending" "$dir/$1" 2>&1); then
    rm -f "$pending"
    pending=
    return 0
  fi
  if [ ! -e "$dir/$1" ]; then
    fail "couldn't put $1 in place${why:+: $why}"
  fi
  rm -f "$pending"
  pending=
  return 1
}

# require_generated fails unless pending holds 48 lowercase hex digits and
# nothing else, naming $1, a path under dir.
require_generated() {
  value=$(cat "$pending")
  case $value in
    *[!0-9a-f]*) fail "the value made for $1 isn't lowercase hex digits" ;;
  esac
  if [ "${#value}" -ne 48 ]; then
    fail "the value made for $1 isn't 48 hex digits"
  fi
}

# generate makes $1, a path under dir, unless it holds a value: in place of
# an empty file in one step, or where there's none through publish, keeping
# a value another run made meanwhile. One look, before the value is made,
# decides which, existence first: a second look, after, could find a value
# another run linked in place meanwhile and replace it, and checking for a
# value before existence could take one linked between the two for empty.
generate() {
  emptied=
  if [ -e "$dir/$1" ]; then
    if [ -s "$dir/$1" ]; then
      kept=$((kept + 1))
      return
    fi
    emptied=1
  fi
  start "$1"
  od -An -N24 -tx1 /dev/urandom | tr -d ' \n' >"$pending"
  require_generated "$1"
  if [ -n "$emptied" ]; then
    finish "$1"
  elif ! publish "$1"; then
    kept=$((kept + 1))
    return
  fi
  made=$((made + 1))
  say "made $1"
}

# copy makes $1, a path under dir, a copy of $2, unless it's one already.
copy() {
  if cmp -s "$dir/$2" "$dir/$1"; then
    kept=$((kept + 1))
    return
  fi
  start "$1"
  cp "$dir/$2" "$pending"
  finish "$1"
  copied=$((copied + 1))
  say "copied $2 to $1"
}

# ensure makes $1, a path under dir, empty, unless it's there, through
# publish, so a value set meanwhile is kept.
ensure() {
  if [ -e "$dir/$1" ]; then
    kept=$((kept + 1))
    return
  fi
  start "$1"
  : >"$pending"
  if ! publish "$1"; then
    kept=$((kept + 1))
    return
  fi
  made=$((made + 1))
  say "made $1, empty"
}

# make_missing makes each value the volume lacks, each copy that doesn't
# match its source, and each setting's file, and Grafana's of ClickHouse's CA,
# empty, that's missing.
make_missing() {
  mkdir -p "$dir/postgres" "$dir/clickhouse" "$dir/grafana" "$dir/collector" "$dir/kafka" "$dir/kafka-setup"
  for name in $generated; do
    generate "$name"
  done
  for pair in $copies; do
    copy "${pair%%:*}" "${pair#*:}"
  done
  for setting in $settings; do
    ensure "grafana/$setting"
  done
  ensure grafana/clickhouse-ca.crt
  say "$made made, $copied copied, $kept kept"
}

# is_setting succeeds if $1 is one of settings.
is_setting() {
  for setting in $settings; do
    if [ "$1" = "$setting" ]; then
      return 0
    fi
  done
  return 1
}

# is_email succeeds if $1 is one email address as the Google sign-in's role
# path holds it, inside a quoted JMESPath literal, which a ' or a \ would end
# or escape: one @, before it only letters, digits and . _ % + -, and after it
# only letters, digits, . and -, with a dot.
is_email() {
  case $1 in
    *@*@* | @* | *@ | *[!A-Za-z0-9._%+@-]*) return 1 ;;
    *@*.*) ;;
    *) return 1 ;;
  esac
  case ${1#*@} in
    *[!A-Za-z0-9.-]*) return 1 ;;
  esac
  return 0
}

# set_setting replaces the value $1 names with stdin: a setting, a file in
# grafana/ of its name, or grafana-viewer, the viewer's password,
# grafana/viewer. It drops a leading UTF-8 byte order mark and one trailing
# CR LF or LF, as a shell's or PowerShell's pipe adds. A value holding any
# other line break is refused, since a reader that keeps it would send it,
# and so is a Grafana Cloud setting holding a $: Grafana expands $NAME and
# ${NAME} in what $__file{} reads. The viewer's password may hold one:
# grafana/sync-viewer.sh sends it to Grafana's API as it is, and nothing
# reads it through $__file{}. It refuses a Grafana Cloud URL other than an
# empty one or an https:// one, which could send the token unencrypted, and
# a Google email other than an empty one or one is_email takes.
set_setting() {
  names="set takes one name: grafana-cloud-token, grafana-cloud-url, grafana-cloud-user, google-client-id, google-client-secret, google-email or grafana-viewer"
  if [ "$#" -ne 1 ]; then
    fail "$names"
  fi
  case $1 in
    grafana-viewer) file=grafana/viewer ;;
    *)
      if ! is_setting "$1"; then
        fail "$names"
      fi
      file=grafana/$1
      ;;
  esac
  # The x keeps the command substitution from dropping trailing newlines.
  value=$(
    cat
    printf x
  )
  value=${value%x}
  case $value in
    "$bom"*) value=${value#"$bom"} ;;
  esac
  case $value in
    *"$cr$lf") value=${value%"$cr$lf"} ;;
    *"$lf") value=${value%"$lf"} ;;
  esac
  case $value in
    *"$cr"* | *"$lf"*) fail "the value for $file holds a line break: pipe it in alone, on one line" ;;
  esac
  case $file:$value in
    grafana/grafana-cloud-*:*'$'*) fail "the value for $file holds a \$, which Grafana would expand as a variable" ;;
    grafana/grafana-cloud-url: | grafana/grafana-cloud-url:https://*) ;;
    grafana/grafana-cloud-url:*) fail "the value for $file isn't an https:// URL, so the token could go unencrypted" ;;
    grafana/google-email:) ;;
    grafana/google-email:*)
      if ! is_email "$value"; then
        fail "the value for $file isn't one email address: one @, before it only letters, digits and . _ % + -, after it only letters, digits, . and -, with a dot"
      fi
      ;;
  esac
  mkdir -p "$dir/grafana"
  start "$file"
  printf '%s' "$value" >"$pending"
  finish "$file"
  say "set $file"
}

# delete_value deletes $1, a path under dir, if it's there.
delete_value() {
  if [ -e "$dir/$1" ]; then
    rm -f "$dir/$1"
    deleted=$((deleted + 1))
    say "deleted $1"
  fi
}

# delete_folder deletes $1, a folder under dir, with whatever it holds, if
# it's there.
delete_folder() {
  if [ -e "$dir/$1" ]; then
    rm -rf "$dir/$1"
    deleted=$((deleted + 1))
    say "deleted $1/"
  fi
}

# reset_values deletes each value make_missing makes, the viewer's password
# among them, even one set, as a local password, and each copy, then each
# client's copy of a CA's certificate, the stores' folders and the CAs', so
# the next up makes them all again, and keeps grafana/
# and its settings, which aren't local passwords: the token is changed at
# Grafana Cloud, and the Google client's secret at Google, then set. A store
# started without the secrets service then fails to mount its missing folder.
reset_values() {
  for name in $generated; do
    delete_value "$name"
  done
  for pair in $copies; do
    delete_value "${pair%%:*}"
  done
  # With no such file the pattern stays as it is, which names none.
  for crt in "$dir"/*/*-ca.crt; do
    delete_value "${crt#"$dir/"}"
  done
  for store in $stores; do
    delete_folder "$store"
  done
  delete_folder ca
  say "$deleted deleted"
}

case ${1-} in
  "") make_missing ;;
  set)
    shift
    set_setting "$@"
    ;;
  reset)
    shift
    if [ "$#" -ne 0 ]; then
      fail "reset takes no arguments"
    fi
    reset_values
    ;;
  *) fail "unknown command: run it with no arguments, with set and the name of a value it sets, or with reset" ;;
esac
