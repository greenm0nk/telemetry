-- The scorecard: the demo app's metrics as SQL views over the staging
-- table, by app, environment, app version and day. Grafana reads them as
-- telemetry_grafana. The metric definitions live here, in SQL under version
-- control.
--
-- These definitions are the prototype's. No install or session id is sent at
-- launch, so nothing here can count users or sessions: the rates per completed
-- task below stand in for crash-free users and hang rates until such
-- an id exists.
--
-- In every view:
-- - day is the start of event_time's day in UTC; the client already coarsens
--   event_time to the day;
-- - a count weighs each event by 1 / sample_rate, so a sampled event counts
--   for the events it stands for;
-- - weights, counts and rates are numeric, so no sample_rate the service
--   accepts can make a view fail;
-- - Grafana reads each value as a float64, and fails a whole query, every
--   version's rows with it, on one beyond float64's range, so two guards keep
--   each value within it. A sample_rate of 0, or one under 1e-200 in
--   magnitude, counts for none, which bounds every count. A rate whose
--   magnitude is 1e300 or more, as a very large sample_rate can make, is NULL.
--   Every other sample_rate, negative or above 1 included, weighs
--   1 / sample_rate;
-- - a rate whose denominator is 0 is NULL too; Grafana shows a NULL as a gap.

SET ROLE telemetry_owner;

-- Each event with its day and its weight, for the views below to count.
-- Grafana can't read it.
CREATE VIEW telemetry.weighted_events AS
SELECT
  app,
  env,
  app_version,
  date_trunc('day', event_time, 'UTC') AS day,
  name,
  props,
  -- In numeric: in double precision, 1 / a subnormal sample_rate such as
  -- 1e-310, which the service accepts, overflows, and one such event would
  -- fail every view until it's deleted. A sample_rate of 0, or one under
  -- 1e-200 in magnitude, weighs NULL, which counts for none: in numeric the
  -- view computes 1e310, say, but Grafana can't read a value beyond float64's
  -- range, so one such event would fail any panel that shows its count. Every
  -- other sample_rate, negative or above 1 included, weighs 1 / sample_rate.
  CASE WHEN abs(sample_rate) >= 1e-200 THEN 1 / sample_rate::numeric END AS weight
FROM telemetry.events;

-- Tasks: completed tasks, missed tasks, and the share of
-- tasks due that were missed, missed / (completed + missed).
CREATE VIEW telemetry.scorecard_tasks AS
WITH counts AS (
  SELECT
    app,
    env,
    app_version,
    day,
    coalesce(sum(weight) FILTER (WHERE name = 'task_completed'), 0) AS completed,
    coalesce(sum(weight) FILTER (WHERE name = 'task_missed'), 0) AS missed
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
    missed / NULLIF(completed + missed, 0) AS missed_rate
  FROM counts
)
-- A rate of 1e300 or more in magnitude is NULL, as the header says.
SELECT
  app,
  env,
  app_version,
  day,
  completed,
  missed,
  CASE WHEN abs(missed_rate) < 1e300 THEN missed_rate END AS missed_rate
FROM rates;

-- Alerts: alerts raised per 1,000 completed tasks, and the share of
-- alerts that were dismissed, alert_dismissed / alert_raised.
CREATE VIEW telemetry.scorecard_alerts AS
WITH counts AS (
  SELECT
    app,
    env,
    app_version,
    day,
    coalesce(sum(weight) FILTER (WHERE name = 'task_completed'), 0) AS completed,
    coalesce(sum(weight) FILTER (WHERE name = 'alert_raised'), 0) AS alerts,
    coalesce(sum(weight) FILTER (WHERE name = 'alert_dismissed'), 0) AS dismissed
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
    1000 * alerts / NULLIF(completed, 0) AS alerts_per_1000_tasks,
    dismissed / NULLIF(alerts, 0) AS dismissed_rate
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
  CASE WHEN abs(alerts_per_1000_tasks) < 1e300 THEN alerts_per_1000_tasks END AS alerts_per_1000_tasks,
  CASE WHEN abs(dismissed_rate) < 1e300 THEN dismissed_rate END AS dismissed_rate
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
-- or on a day and version with no completed task, isn't counted.
CREATE VIEW telemetry.scorecard_stability AS
WITH tasks AS (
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
    props ->> 'source' AS source,
    coalesce(sum(weight) FILTER (WHERE props ->> 'kind' = 'crash'), 0) AS crashes,
    coalesce(sum(weight) FILTER (WHERE props ->> 'kind' = 'hang'), 0) AS hangs
  FROM telemetry.weighted_events
  WHERE name = 'crash_reported'
  GROUP BY app, env, app_version, day, source
),
rates AS (
  SELECT
    c.app,
    c.env,
    c.app_version,
    c.day,
    s.source,
    c.completed,
    coalesce(r.crashes, 0) AS crashes,
    coalesce(r.hangs, 0) AS hangs,
    1 - coalesce(r.crashes, 0) / NULLIF(c.completed, 0) AS crash_free_rate,
    1000 * coalesce(r.hangs, 0) / NULLIF(c.completed, 0) AS hangs_per_1000_tasks
  FROM tasks AS c
  CROSS JOIN (VALUES ('platform'), ('watchdog')) AS s (source)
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
  CASE WHEN abs(crash_free_rate) < 1e300 THEN crash_free_rate END AS crash_free_rate,
  CASE WHEN abs(hangs_per_1000_tasks) < 1e300 THEN hangs_per_1000_tasks END AS hangs_per_1000_tasks
FROM rates;

GRANT SELECT ON
  telemetry.scorecard_tasks,
  telemetry.scorecard_alerts,
  telemetry.scorecard_stability
TO telemetry_grafana;

RESET ROLE;
