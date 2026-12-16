-- The staging table: one row for each event the ingest service accepted, as
-- the Postgres sink (prototypes/postgres) writes them. A row holds what an hour
-- file's line holds: the batch header, the event and ingested_at.

CREATE SCHEMA telemetry AUTHORIZATION telemetry_owner;
GRANT USAGE ON SCHEMA telemetry TO telemetry_writer, telemetry_grafana;

SET ROLE telemetry_owner;

CREATE TABLE telemetry.events (
  tenant text NOT NULL,
  app text NOT NULL,
  id uuid NOT NULL,
  -- Each integer column is bigint: the service accepts any 64-bit value.
  envelope_version bigint NOT NULL,
  app_version text NOT NULL,
  build text NOT NULL,
  env text NOT NULL,
  platform text NOT NULL,
  os_major bigint NOT NULL,
  device_tier text NOT NULL,
  network_type text NOT NULL,
  -- NULL when the batch left it out; it's optional per app.
  region text,
  subject_mode text NOT NULL,
  -- NULL when the subject has no id, as for every event at launch.
  subject_id text,
  consent_policy_version bigint NOT NULL,
  consent_categories text[] NOT NULL,
  sent_at timestamptz NOT NULL,
  sdk_version text NOT NULL,
  name text NOT NULL,
  schema_version bigint NOT NULL,
  event_time timestamptz NOT NULL,
  category text NOT NULL,
  sample_rate double precision NOT NULL,
  -- NULL when the event has none.
  props jsonb,
  ingested_at timestamptz NOT NULL,
  -- An id is unique within its tenant and app. The service forgets the ids
  -- it stored when it restarts, so this key is what keeps a re-sent event
  -- from being stored twice: the sink's insert skips a row it already holds.
  PRIMARY KEY (tenant, app, id)
);

GRANT INSERT ON telemetry.events TO telemetry_writer;

RESET ROLE;
