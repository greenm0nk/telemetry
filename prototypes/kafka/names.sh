# The names start-kafka.sh and kafka-setup.sh share, sourced by both: the
# topic cmd/kafka produces to and ClickHouse reads, ClickHouse's consumer
# group, and the prefix of a replay's consumer groups, one new group each
# replay, which start-kafka.sh's ACLs let the clickhouse user read.
kafka_topic=telemetry.events.v1
kafka_group=clickhouse-telemetry-events
kafka_replay_prefix=clickhouse-telemetry-events-replay-
