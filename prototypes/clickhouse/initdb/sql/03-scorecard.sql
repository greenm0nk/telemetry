-- The scorecard: the demo app's metrics as views over telemetry.events,
-- by app, environment, app version and day. Grafana reads them as the grafana
-- user. ../03-scorecard.sh runs this file once, on the container's first
-- start with an empty data volume, after 01-events.sql made the table and
-- 02-users.sh the users.
--
-- The views and their columns mirror the Postgres prototype's, in its
-- prototypes/postgres/initdb/03-scorecard.sql, which defines each metric, so
-- each pair of panels computes the same thing. No install or session id is
-- sent at launch, so the rates per completed task stand in for
-- crash-free users and hang rates until such an id exists.
--
-- In every view:
-- - day is the start of event_time's day in UTC; the client already coarsens
--   event_time to the day;
-- - a count weighs each event by 1 / sample_rate, so a sampled event counts
--   for the events it stands for;
-- - weights, counts and rates are Float64, where the Postgres prototype's are
--   numeric, which no sample_rate can make fail: ClickHouse's Decimal holds
--   at most 76 digits, so a weight of up to 1e200 would overflow it and fail
--   the view, while Float64 arithmetic doesn't fail, overflowing to an
--   infinity instead;
-- - two guards, the Postgres prototype's too, keep each value finite, so each
--   pair of panels shows the same. A sample_rate of 0, or one under 1e-200 in
--   magnitude, counts for none, which bounds every count: 1 / a subnormal
--   sample_rate such as 1e-310 is infinite in Float64. A rate whose magnitude
--   is 1e300 or more, as a very large sample_rate can make, is NULL, as is a
--   NaN or infinite one, whose abs compares false. Every other sample_rate,
--   negative or above 1 included, weighs 1 / sample_rate;
-- - a rate whose denominator is 0 is NULL too; Grafana shows a NULL as a gap.
--
-- They're plain views, so a query still does the work over the raw table, as
-- Postgres's plain views do. Each runs as its definer, the admin user that
-- runs this file, so Grafana reads them with no grant on the table itself, as
-- in Postgres. ClickHouse's LEFT JOIN fills an unmatched row's columns with
-- defaults, not NULL, unless join_use_nulls is set: every value read from the
-- right side is wrapped in coalesce(..., 0), as Postgres's is, so the result
-- is the same either way.

-- Each event with its day and its weight, for the views below to count.
-- Grafana can't read it. A sample_rate of 0, or one under 1e-200 in
-- magnitude, weighs NULL, which counts for none, as the header says. FINAL
-- counts each event once: its copies stay rows until a merge removes them.
CREATE VIEW IF NOT EXISTS telemetry.weighted_events
DEFINER = CURRENT_USER SQL SECURITY DEFINER
AS SELECT
    app,
    env,
    app_version,
    toStartOfDay(event_time, 'UTC') AS day,
    name,
    props,
    if(abs(sample_rate) >= 1e-200, 1 / sample_rate, NULL) AS weight
FROM telemetry.events FINAL;

-- Tasks: completed tasks, missed tasks, and the share of
-- tasks due that were missed, missed / (completed + missed).
CREATE VIEW IF NOT EXISTS telemetry.scorecard_tasks
DEFINER = CURRENT_USER SQL SECURITY DEFINER
AS WITH counts AS (
    SELECT
        app,
        env,
        app_version,
        day,
        coalesce(sumIf(weight, name = 'task_completed'), 0) AS completed,
        coalesce(sumIf(weight, name = 'task_missed'), 0) AS missed
    FROM telemetry.weighted_events
    WHERE name IN ('task_completed', 'task_missed')
    GROUP BY app, env, app_version, day
),
rates AS (
    SELECT
        app,
        env,
        app_version,
        day,
        completed,
        missed,
        missed / nullIf(completed + missed, 0) AS raw_missed_rate
    FROM counts
)
-- A rate of 1e300 or more in magnitude is NULL, as the header says. Each
-- rate has its own name in rates, so the guard reads it and not the alias
-- it's given here. missed_rate's guard can't be reached: missed is in both
-- the numerator and the denominator, and Float64 adds two values within a
-- factor of two of each other exactly, so whenever the denominator isn't 0,
-- |missed_rate| stays under about 2^54. The guard is kept to match the
-- Postgres prototype's view.
SELECT
    app,
    env,
    app_version,
    day,
    completed,
    missed,
    if(abs(raw_missed_rate) < 1e300, raw_missed_rate, NULL) AS missed_rate
FROM rates;

-- Alerts: alerts raised per 1,000 completed tasks, and the share of
-- alerts that were dismissed, alert_dismissed / alert_raised.
CREATE VIEW IF NOT EXISTS telemetry.scorecard_alerts
DEFINER = CURRENT_USER SQL SECURITY DEFINER
AS WITH counts AS (
    SELECT
        app,
        env,
        app_version,
        day,
        coalesce(sumIf(weight, name = 'task_completed'), 0) AS completed,
        coalesce(sumIf(weight, name = 'alert_raised'), 0) AS alerts,
        coalesce(sumIf(weight, name = 'alert_dismissed'), 0) AS dismissed
    FROM telemetry.weighted_events
    WHERE name IN ('task_completed', 'alert_raised', 'alert_dismissed')
    GROUP BY app, env, app_version, day
),
rates AS (
    SELECT
        app,
        env,
        app_version,
        day,
        completed,
        alerts,
        dismissed,
        1000 * alerts / nullIf(completed, 0) AS raw_alerts_per_1000_tasks,
        dismissed / nullIf(alerts, 0) AS raw_dismissed_rate
    FROM counts
)
-- A rate of 1e300 or more in magnitude is NULL, as the header says.
SELECT
    app,
    env,
    app_version,
    day,
    completed,
    alerts,
    dismissed,
    if(abs(raw_alerts_per_1000_tasks) < 1e300, raw_alerts_per_1000_tasks, NULL) AS alerts_per_1000_tasks,
    if(abs(raw_dismissed_rate) < 1e300, raw_dismissed_rate, NULL) AS dismissed_rate
FROM rates;

-- Stability: crash_reported events by their source, platform (the operating
-- system's own records) or watchdog (the app's), kept apart and never summed.
-- Against completed tasks:
-- - crash_free_rate is 1 - crashes / completed, where a crash is a report of
--   kind crash: the stand-in for a crash-free users or sessions rate;
-- - hangs_per_1000_tasks is 1,000 x hangs / completed, where a hang is a
--   report of kind hang.
-- Each day and version with completed tasks has a row for each
-- source, with 0 reports if it had none. A report without a source or a kind,
-- or on a day and version with no completed task, isn't counted:
-- JSONExtractString gives '' for a missing member, which matches no source and
-- no kind, as Postgres's NULL does.
CREATE VIEW IF NOT EXISTS telemetry.scorecard_stability
DEFINER = CURRENT_USER SQL SECURITY DEFINER
AS WITH
tasks AS (
    SELECT
        app,
        env,
        app_version,
        day,
        coalesce(sum(weight), 0) AS completed
    FROM telemetry.weighted_events
    WHERE name = 'task_completed'
    GROUP BY app, env, app_version, day
),
reports AS (
    SELECT
        app,
        env,
        app_version,
        day,
        JSONExtractString(props, 'source') AS source,
        coalesce(sumIf(weight, JSONExtractString(props, 'kind') = 'crash'), 0) AS crashes,
        coalesce(sumIf(weight, JSONExtractString(props, 'kind') = 'hang'), 0) AS hangs
    FROM telemetry.weighted_events
    WHERE name = 'crash_reported'
    GROUP BY app, env, app_version, day, source
),
rates AS (
    SELECT
        c.app AS app,
        c.env AS env,
        c.app_version AS app_version,
        c.day AS day,
        s.source AS source,
        c.completed AS completed,
        coalesce(r.crashes, 0) AS crashes,
        coalesce(r.hangs, 0) AS hangs,
        1 - coalesce(r.crashes, 0) / nullIf(c.completed, 0) AS raw_crash_free_rate,
        1000 * coalesce(r.hangs, 0) / nullIf(c.completed, 0) AS raw_hangs_per_1000_tasks
    FROM tasks AS c
    CROSS JOIN (SELECT arrayJoin(['platform', 'watchdog']) AS source) AS s
    LEFT JOIN reports AS r
        ON r.app = c.app
        AND r.env = c.env
        AND r.app_version = c.app_version
        AND r.day = c.day
        AND r.source = s.source
)
-- A rate of 1e300 or more in magnitude is NULL, as the header says.
SELECT
    app,
    env,
    app_version,
    day,
    source,
    completed,
    crashes,
    hangs,
    if(abs(raw_crash_free_rate) < 1e300, raw_crash_free_rate, NULL) AS crash_free_rate,
    if(abs(raw_hangs_per_1000_tasks) < 1e300, raw_hangs_per_1000_tasks, NULL) AS hangs_per_1000_tasks
FROM rates;

GRANT SELECT ON telemetry.scorecard_tasks TO grafana;
GRANT SELECT ON telemetry.scorecard_alerts TO grafana;
GRANT SELECT ON telemetry.scorecard_stability TO grafana;
