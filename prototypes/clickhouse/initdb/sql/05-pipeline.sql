-- The Kafka comparison profile's pipeline views: what the dashboard in
-- grafana/dashboards/kafka/ shows of how events reach telemetry.events, read
-- by Grafana as the grafana user. ../05-pipeline.sh runs this file once, on
-- the container's first start with an empty data volume, after 01-events.sql
-- made the table and 02-users.sh the users. They're made under every profile,
-- and answer with no rows where nothing feeds them.
--
-- Each runs as its definer, the admin user that runs this file, so Grafana
-- reads them with no grant on the table or the system tables they read, as
-- the scorecard's views do, and each is granted to grafana below. None holds
-- an event's content: only times, counts and the Kafka consumers' state.
-- Kafka's lag is read from librdkafka's statistics, which ClickHouse keeps
-- for each consumer, so no series of it is stored.

-- Each minute of stored_at: the rows stored in it, and their delay, stored_at
-- minus ingested_at, in seconds, at the median, the 99th percentile and the
-- most. stored_at is ClickHouse's clock and ingested_at the service's, so a
-- gap between the two clocks shifts the delay. It counts the rows the table
-- holds: a copy of an event counts until a merge removes it, and the row a
-- merge keeps is the last stored.
CREATE VIEW IF NOT EXISTS telemetry.pipeline_minutes
DEFINER = CURRENT_USER SQL SECURITY DEFINER
AS SELECT
    minute,
    rows,
    delays[1] AS delay_p50,
    delays[2] AS delay_p99,
    delay_max
FROM
(
    SELECT
        toStartOfMinute(stored_at) AS minute,
        count() AS rows,
        quantilesExact(0.5, 0.99)(delay) AS delays,
        max(delay) AS delay_max
    FROM
    (
        SELECT
            stored_at,
            (toUnixTimestamp64Micro(stored_at) - toUnixTimestamp64Micro(ingested_at)) / 1e6 AS delay
        FROM telemetry.events
    )
    GROUP BY minute
);

-- When ClickHouse last stored a row, and how many seconds ago, both by its
-- own clock; NULL while the table is empty. A pipeline that stalls, or gets
-- no events, shows it growing.
CREATE VIEW IF NOT EXISTS telemetry.pipeline_freshness
DEFINER = CURRENT_USER SQL SECURITY DEFINER
AS SELECT
    last_stored_at,
    (toUnixTimestamp64Micro(now64(6)) - toUnixTimestamp64Micro(last_stored_at)) / 1e6 AS seconds_since_last_stored
FROM
(
    SELECT maxOrNull(stored_at) AS last_stored_at
    FROM telemetry.events
);

-- Copies of events waiting for a merge to remove them: the rows the table
-- holds, less those it holds with FINAL, which keeps one row of each key, as
-- the scorecard's views read it. The two counts are taken one after the
-- other, so while rows arrive the difference can be off by those that
-- arrived between them.
CREATE VIEW IF NOT EXISTS telemetry.pipeline_duplicates
DEFINER = CURRENT_USER SQL SECURITY DEFINER
AS SELECT
    toInt64((SELECT count() FROM telemetry.events)) - toInt64((SELECT count() FROM telemetry.events FINAL)) AS duplicates;

-- Each Kafka table's consumer, a row for each partition assigned to it, or
-- one with no topic or partition while it holds none: its lag, the records
-- the partition holds past the consumer group's last commit, from
-- librdkafka's statistics, which it reports at the interval
-- clickhouse/config.d/kafka-statistics.xml sets, NULL until they know it,
-- and always without that file; the seconds since its last poll; its last
-- commit; the records it has read and its commits; its rebalances; and how
-- many errors it keeps, its 10 latest at most. ClickHouse lists a consumer
-- only to a user who may see its table, as the view's definer may.
CREATE VIEW IF NOT EXISTS telemetry.pipeline_consumers
DEFINER = CURRENT_USER SQL SECURITY DEFINER
AS SELECT
    database,
    table,
    topic,
    partition,
    if(reported_lag >= 0, reported_lag, NULL) AS lag,
    seconds_since_last_poll,
    last_commit,
    messages_read,
    commits,
    rebalance_assignments,
    rebalance_revocations,
    errors
FROM
(
    SELECT
        database,
        table,
        nullIf(assigned_topic, '') AS topic,
        if(assigned_topic = '', NULL, assigned_partition) AS partition,
        JSONExtract(rdkafka_stat, 'topics', assigned_topic, 'partitions', toString(assigned_partition), 'consumer_lag', 'Nullable(Int64)') AS reported_lag,
        if(toUnixTimestamp(last_poll_time) = 0, NULL, dateDiff('second', last_poll_time, now())) AS seconds_since_last_poll,
        if(toUnixTimestamp(last_commit_time) = 0, NULL, last_commit_time) AS last_commit,
        num_messages_read AS messages_read,
        num_commits AS commits,
        num_rebalance_assignments AS rebalance_assignments,
        num_rebalance_revocations AS rebalance_revocations,
        length(exceptions.text) AS errors
    FROM system.kafka_consumers
    LEFT ARRAY JOIN
        assignments.topic AS assigned_topic,
        assignments.partition_id AS assigned_partition
);

-- The errors each Kafka table's consumer keeps, its 10 latest at most, with
-- when each came.
CREATE VIEW IF NOT EXISTS telemetry.pipeline_consumer_errors
DEFINER = CURRENT_USER SQL SECURITY DEFINER
AS SELECT
    database,
    table,
    error_time AS time,
    error_text AS error
FROM system.kafka_consumers
ARRAY JOIN
    exceptions.time AS error_time,
    exceptions.text AS error_text;

-- ClickHouse makes system.dead_letter_queue only once something writes to
-- it, or SYSTEM FLUSH LOGS runs, which makes each log's table, so the view
-- below can be made on a new volume.
SYSTEM FLUSH LOGS;

-- Records a Kafka table couldn't read, which kafka_handle_error_mode =
-- 'dead_letter_queue' sends to system.dead_letter_queue: how many each table
-- sent in each minute. Only the count and the time: the queue's raw_message
-- and error columns can quote the record.
CREATE VIEW IF NOT EXISTS telemetry.pipeline_dead_letters
DEFINER = CURRENT_USER SQL SECURITY DEFINER
AS SELECT
    toStartOfMinute(event_time) AS minute,
    database,
    table,
    count() AS dead_letters
FROM system.dead_letter_queue
WHERE table_engine = 'Kafka'
GROUP BY minute, database, table;

GRANT SELECT ON telemetry.pipeline_minutes TO grafana;
GRANT SELECT ON telemetry.pipeline_freshness TO grafana;
GRANT SELECT ON telemetry.pipeline_duplicates TO grafana;
GRANT SELECT ON telemetry.pipeline_consumers TO grafana;
GRANT SELECT ON telemetry.pipeline_consumer_errors TO grafana;
GRANT SELECT ON telemetry.pipeline_dead_letters TO grafana;
