-- The ClickHouse prototype's store: one row per accepted event, written by
-- the sink in prototypes/clickhouse. ../01-events.sh runs this file once, on
-- the container's first start with an empty data volume, before 02-users.sh.
--
-- Its columns without a DEFAULT, in order, are the ones the sink's INSERT
-- lists and appends, and the kafka profile's Kafka table's; tests check they
-- agree. A column with a DEFAULT, stored_at, no writer sets.
CREATE DATABASE IF NOT EXISTS telemetry;

CREATE TABLE IF NOT EXISTS telemetry.events
(
    -- Integers are Int64, as Go's int: a device sends any integer, and one
    -- that didn't fit would fail its batch at every retry.
    envelope_version Int64,
    app LowCardinality(String),
    app_version LowCardinality(String),
    build LowCardinality(String),
    env LowCardinality(String),
    platform LowCardinality(String),
    os_major Int64,
    device_tier LowCardinality(String),
    network_type LowCardinality(String),
    -- Empty when the batch has none.
    region LowCardinality(String),
    tenant LowCardinality(String),
    subject_mode LowCardinality(String),
    -- Empty when the subject mode is none.
    subject_id String,
    consent_policy_version Int64,
    consent_categories Array(LowCardinality(String)),
    -- Instants, in UTC, to the microsecond.
    sent_at DateTime64(6, 'UTC'),
    sdk_version LowCardinality(String),
    id UUID,
    name LowCardinality(String),
    schema_version Int64,
    event_time DateTime64(6, 'UTC'),
    category LowCardinality(String),
    sample_rate Float64,
    -- The props JSON object as the service stored it, or empty for none.
    props String,
    ingested_at DateTime64(6, 'UTC'),
    -- When ClickHouse stored the row's insert, by its own clock: neither the
    -- sink's INSERT nor the Kafka table's view names it, so every row takes
    -- the default. Minus ingested_at, the service's clock, it's the delay
    -- from the service taking the event to the row.
    stored_at DateTime64(6, 'UTC') DEFAULT now64(6)
)
-- Replacing: a batch resent in another group of batches gets another token,
-- so its copy is stored. Merges keep one row per key, and the scorecard reads
-- with FINAL, which does the same at query time.
ENGINE = ReplacingMergeTree
-- The panels read one app's events of a few names over a range of days, by
-- app version. Tenant and id then make each event's key its own; a copy
-- carries the same name, day and version.
ORDER BY (app, name, toDate(event_time), app_version, tenant, id)
-- No partition key: a batch from a device with a wrong clock could otherwise
-- span more partitions than one insert may write, and fail at every retry.
--
-- Keeps the last 1,000 inserts' tokens, none without it, so an insert retried
-- whole, after one that timed out but was stored, makes no part.
SETTINGS non_replicated_deduplication_window = 1000;
