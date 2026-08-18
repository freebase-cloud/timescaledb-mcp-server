-- Runs against a free TimescaleDB instance from https://freebase.cloud
-- hypertable_setup.sql — cold-chain monitoring schema.
-- TimescaleDB 2.14.2 on PostgreSQL 16, freebase.cloud.
--
-- Domain: refrigeration units across distribution depots, each reporting
-- temperature, relative humidity and door state on a fixed interval.
--
-- Run with:  python3 examples/ingest_readings.py --schema examples/hypertable_setup.sql

-- ===========================================================================
-- Relational side. Plain Postgres tables — hypertables join to them normally.
-- ===========================================================================
DROP MATERIALIZED VIEW IF EXISTS readings_daily;
DROP MATERIALIZED VIEW IF EXISTS readings_hourly;
DROP VIEW IF EXISTS excursions;
DROP TABLE IF EXISTS readings;
DROP TABLE IF EXISTS units;
DROP TABLE IF EXISTS depots;

CREATE TABLE depots (
  depot_code  TEXT PRIMARY KEY,
  city        TEXT        NOT NULL,
  timezone    TEXT        NOT NULL DEFAULT 'Europe/Dublin',
  commissioned DATE       NOT NULL
);

CREATE TABLE units (
  unit_id      TEXT PRIMARY KEY,               -- e.g. 'FRZ-B3'
  depot_code   TEXT NOT NULL REFERENCES depots (depot_code),
  model        TEXT NOT NULL,
  -- Target band. An excursion is any sample outside [target_low, target_high].
  target_low   DOUBLE PRECISION NOT NULL,
  target_high  DOUBLE PRECISION NOT NULL,
  installed_on DATE NOT NULL,
  CONSTRAINT band_ordered CHECK (target_high > target_low)
);

-- ===========================================================================
-- The hypertable
-- ===========================================================================
CREATE TABLE readings (
  reading_at TIMESTAMPTZ      NOT NULL,
  unit_id    TEXT             NOT NULL REFERENCES units (unit_id),
  temp_c     DOUBLE PRECISION NOT NULL,
  humidity   REAL,
  door_open  BOOLEAN          NOT NULL DEFAULT FALSE,
  -- Firmware sends an opaque status word; keep it, do not model it yet.
  diag       JSONB            NOT NULL DEFAULT '{}'::jsonb
);

-- One-day chunks: small enough that a week of queries touches ~7 chunks,
-- large enough that chunk overhead stays negligible at this sample rate.
SELECT create_hypertable(
  'readings',
  'reading_at',
  chunk_time_interval => INTERVAL '1 day',
  if_not_exists       => TRUE
);

-- Time is already the partitioning key; this index serves per-unit lookups.
CREATE INDEX readings_unit_time_idx ON readings (unit_id, reading_at DESC);
CREATE INDEX readings_door_idx ON readings (reading_at DESC) WHERE door_open;

-- ===========================================================================
-- Continuous aggregates
-- ===========================================================================
CREATE MATERIALIZED VIEW readings_hourly
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', reading_at) AS bucket,
       unit_id,
       avg(temp_c)                       AS avg_c,
       min(temp_c)                       AS min_c,
       max(temp_c)                       AS max_c,
       first(temp_c, reading_at)         AS open_c,
       last(temp_c, reading_at)          AS close_c,
       avg(humidity)::REAL               AS avg_rh,
       count(*)                          AS samples,
       count(*) FILTER (WHERE door_open) AS door_open_samples
FROM readings
GROUP BY bucket, unit_id
WITH NO DATA;

-- Daily rollup built on top of the hourly one.
CREATE MATERIALIZED VIEW readings_daily
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 day', bucket) AS day,
       unit_id,
       avg(avg_c)     AS avg_c,
       min(min_c)     AS min_c,
       max(max_c)     AS max_c,
       sum(samples)   AS samples
FROM readings_hourly
GROUP BY day, unit_id
WITH NO DATA;

-- Refresh policies. start_offset/end_offset define the trailing window the
-- job maintains; the last few minutes intentionally stay out of the aggregate.
SELECT add_continuous_aggregate_policy('readings_hourly',
  start_offset      => INTERVAL '3 days',
  end_offset        => INTERVAL '10 minutes',
  schedule_interval => INTERVAL '15 minutes',
  if_not_exists     => TRUE);

SELECT add_continuous_aggregate_policy('readings_daily',
  start_offset      => INTERVAL '30 days',
  end_offset        => INTERVAL '1 hour',
  schedule_interval => INTERVAL '1 hour',
  if_not_exists     => TRUE);

-- ===========================================================================
-- Lifecycle policies. Set these on day one, not after the quota alert.
-- ===========================================================================
ALTER TABLE readings SET (
  timescaledb.compress,
  timescaledb.compress_segmentby = 'unit_id',
  timescaledb.compress_orderby   = 'reading_at DESC'
);

SELECT add_compression_policy('readings', INTERVAL '7 days',  if_not_exists => TRUE);
SELECT add_retention_policy  ('readings', INTERVAL '90 days', if_not_exists => TRUE);

-- ===========================================================================
-- Excursion view: samples outside the unit's own target band.
-- ===========================================================================
CREATE VIEW excursions AS
SELECT r.reading_at,
       r.unit_id,
       u.depot_code,
       r.temp_c,
       u.target_low,
       u.target_high,
       CASE WHEN r.temp_c > u.target_high THEN 'warm' ELSE 'cold' END AS direction,
       round((CASE WHEN r.temp_c > u.target_high
                   THEN r.temp_c - u.target_high
                   ELSE u.target_low - r.temp_c END)::numeric, 2)      AS deviation_c
FROM readings r
JOIN units u USING (unit_id)
WHERE r.temp_c > u.target_high OR r.temp_c < u.target_low;

-- ===========================================================================
-- Seed the relational side. Readings come from ingest_readings.py.
-- ===========================================================================
INSERT INTO depots (depot_code, city, timezone, commissioned) VALUES
  ('DUB1', 'Dublin',    'Europe/Dublin', '2016-05-04'),
  ('CRK2', 'Cork',      'Europe/Dublin', '2019-11-18'),
  ('LDS3', 'Leeds',     'Europe/London', '2021-02-01')
ON CONFLICT (depot_code) DO NOTHING;

INSERT INTO units (unit_id, depot_code, model, target_low, target_high, installed_on) VALUES
  ('FRZ-B3',  'DUB1', 'Arctic 400L blast', -22.0, -16.0, '2020-03-11'),
  ('FRZ-B4',  'DUB1', 'Arctic 400L blast', -22.0, -16.0, '2020-03-11'),
  ('CHL-A1',  'DUB1', 'Cooltec 900 chill',   2.0,   8.0, '2018-07-22'),
  ('CHL-A2',  'CRK2', 'Cooltec 900 chill',   2.0,   8.0, '2021-01-30'),
  ('FRZ-C1',  'CRK2', 'Arctic 250L',       -22.0, -16.0, '2022-09-14'),
  ('PHR-D1',  'LDS3', 'Medline pharma',      2.0,   8.0, '2023-04-06')
ON CONFLICT (unit_id) DO NOTHING;

-- ===========================================================================
-- Post-install checks
-- ===========================================================================
SELECT extversion AS timescaledb_version FROM pg_extension WHERE extname = 'timescaledb';

SELECT hypertable_name, num_chunks, compression_enabled
FROM timescaledb_information.hypertables;

SELECT view_name, materialization_hypertable_name, compression_enabled
FROM timescaledb_information.continuous_aggregates;

SELECT job_id, application_name, schedule_interval, next_start
FROM timescaledb_information.jobs
ORDER BY job_id;
