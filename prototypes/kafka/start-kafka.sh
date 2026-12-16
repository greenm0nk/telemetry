#!/bin/bash
# The kafka service's entrypoint (compose.yaml). It checks the SCRAM
# passwords of ingest and clickhouse, formats the broker's storage on a new
# volume, and starts the broker from /server.properties, not from KAFKA_*
# variables, which the image's own start script turns into config. It stays
# the broker's parent: it passes TERM and INT on, and exits with it. Beside
# it, once the LOCAL listener answers, it makes the topic and sets its
# configs, sets each user's SCRAM-SHA-512 password, adds the ACLs, then writes
# the marker compose.yaml's health check tests; a step that fails stops the
# broker. Each step is safe to repeat, so all run on every start.
#
# It prints names and counts, never a value. TELEMETRY_SECRETS_DIR
# (/run/secrets), TELEMETRY_KAFKA_HOME (/opt/kafka), TELEMETRY_KAFKA_DATA
# (/var/lib/kafka/data, server.properties' log.dirs), TELEMETRY_KAFKA_LOCAL
# (127.0.0.1:9094, the LOCAL listener) and TMPDIR (/tmp, the marker's) are
# for the tests.
set -euo pipefail

# shellcheck source=names.sh
. "${BASH_SOURCE[0]%/*}/names.sh"

secrets=${TELEMETRY_SECRETS_DIR:-/run/secrets}
kafka=${TELEMETRY_KAFKA_HOME:-/opt/kafka}
data=${TELEMETRY_KAFKA_DATA:-/var/lib/kafka/data}
local_listener=${TELEMETRY_KAFKA_LOCAL:-127.0.0.1:9094}
config=/server.properties
marker=${TMPDIR:-/tmp}/kafka-ready
users='ingest clickhouse'

# The topic's configs. retention.bytes, 2 GiB, holds a 10x typical week, about
# 0.83 GiB at the 84 B an event a typical-rate run left on disk, with room to
# spare: an outage longer than the cap loses events already acknowledged
# (README.md). 64 MiB segments let the cap delete in steps that size, not
# Kafka's default 1 GiB.
topic_configs=compression.type=zstd,retention.ms=604800000,retention.bytes=2147483648,segment.bytes=67108864

# The broker's heap, from compose.yaml. The tools run without it, on
# kafka-run-class.sh's own default.
broker_heap=${KAFKA_HEAP_OPTS-}
unset KAFKA_HEAP_OPTS

say() {
  printf 'start-kafka: %s\n' "$*"
}

# require_made stops unless the user $1's file in the secrets folder holds
# 48 lowercase hex digits, the form make-secrets.sh makes, naming the file.
require_made() {
  local file=$secrets/$1 value=
  if [[ -f $file ]]; then
    value=$(<"$file")
  fi
  if [[ ${#value} -ne 48 || $value == *[!0123456789abcdef]* ]]; then
    say "$1's SCRAM password, $file, is missing, empty or not 48 lowercase hex digits: start Kafka with docker compose --project-directory . -f prototypes/compose.yaml --profile kafka up, which runs the secrets service first" >&2
    exit 1
  fi
}

# wait_for_listener succeeds once the LOCAL listener takes a connection,
# trying each second for 2 minutes.
wait_for_listener() {
  local try
  for ((try = 0; try < 120; try++)); do
    if (exec 3<>"/dev/tcp/${local_listener%:*}/${local_listener##*:}") 2>/dev/null; then
      return 0
    fi
    sleep 1
  done
  say "the LOCAL listener, $local_listener, didn't answer within 2 minutes" >&2
  return 1
}

# make_topic makes the topic unless it's there, then sets its configs, so a
# change to them reaches a topic made before.
make_topic() {
  "$kafka/bin/kafka-topics.sh" --bootstrap-server "$local_listener" --create --if-not-exists \
    --topic "$kafka_topic" --partitions 1 --replication-factor 1 &&
    "$kafka/bin/kafka-configs.sh" --bootstrap-server "$local_listener" --alter \
      --entity-type topics --entity-name "$kafka_topic" --add-config "$topic_configs"
}

# set_users sets each user's SCRAM-SHA-512 password from its file. The tool
# reads it from a /dev/fd path that printf, a builtin, fills, so no command
# line or file on disk holds it. The tool's output goes nowhere, since an
# error could quote the value.
set_users() {
  local user password
  for user in $users; do
    password=$(<"$secrets/$user")
    if ! "$kafka/bin/kafka-configs.sh" --bootstrap-server "$local_listener" --alter --entity-type users --entity-name "$user" \
      --add-config-file <(printf 'SCRAM-SHA-512=iterations=8192,password=%s\n' "$password") >/dev/null 2>&1; then
      say "couldn't set $user's SCRAM-SHA-512 password" >&2
      return 1
    fi
    say "set $user's SCRAM-SHA-512 password"
  done
}

# acl adds an ACL allowing the principal $1 what the rest of its arguments
# name. Adding one that's there changes nothing.
acl() {
  "$kafka/bin/kafka-acls.sh" --bootstrap-server "$local_listener" --add --allow-principal "$1" "${@:2}"
}

# add_acls lets ingest write and describe the topic alone, and clickhouse read
# and describe it, and read its consumer group and each group whose name
# starts with the replay prefix, as kafka-setup.sh's replays' do.
add_acls() {
  acl User:ingest --operation Write --operation Describe --topic "$kafka_topic" &&
    acl User:clickhouse --operation Read --operation Describe --topic "$kafka_topic" &&
    acl User:clickhouse --operation Read --group "$kafka_group" &&
    acl User:clickhouse --operation Read --resource-pattern-type prefixed --group "$kafka_replay_prefix"
}

# step runs the rest of its arguments, saying it couldn't do $1 if they fail.
step() {
  if ! "${@:2}"; then
    say "couldn't $1" >&2
    return 1
  fi
}

# set_up makes the topic, the users and the ACLs once the LOCAL listener
# answers, and succeeds if every step does.
set_up() {
  wait_for_listener &&
    step "make $kafka_topic or set its configs" make_topic &&
    set_users &&
    step "add the ACLs" add_acls
}

# wait_for_broker exits with the broker's status once it ends. A trapped
# signal ends wait early, so it waits again while the broker runs.
wait_for_broker() {
  local status
  while :; do
    status=0
    wait "$broker" || status=$?
    if ! kill -0 "$broker" 2>/dev/null; then
      exit "$status"
    fi
  done
}

rm -f "$marker"
for user in $users; do
  require_made "$user"
done

# Formats a new volume only: on a formatted one, format fails on a new
# cluster ID, even with --ignore-formatted.
if [[ -f $data/meta.properties ]]; then
  say "kept the storage in $data, formatted already"
else
  cluster_id=$("$kafka/bin/kafka-storage.sh" random-uuid)
  "$kafka/bin/kafka-storage.sh" format --config "$config" --cluster-id "$cluster_id"
fi

KAFKA_HEAP_OPTS=$broker_heap "$kafka/bin/kafka-server-start.sh" "$config" &
broker=$!
trap 'kill -TERM "$broker" 2>/dev/null || true' TERM INT

(
  if set_up; then
    : >"$marker"
    say "ready"
  else
    say "a step failed, so the broker stops" >&2
    kill -TERM "$broker" 2>/dev/null || true
  fi
) &

wait_for_broker
