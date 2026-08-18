# Examples — cold-chain fleet monitoring

Six refrigeration units across three depots, sampling temperature, humidity and door state.
One of them (`FRZ-B3`) suffers a four-hour compressor stall two days into the past, so the
excursion reports have a real incident to find rather than an empty result set.

```
hypertable_setup.sql   schema: depots, units, readings hypertable,
                       two continuous aggregates, compression + retention policies
ingest_readings.py     generates and stores a synthetic backfill through metrics_store
coldchain_report.py    seven reports: fleet status, hourly trend, excursion ledger,
                       gapfill, door events, daily rollup, chunk/compression status
```

## Prerequisites

Python 3.9 or newer. No packages to install — both scripts use `urllib` and `json` from the
standard library.

```bash
export FREEBASE_MCP_URL="https://freebase.cloud/api/mcp/YOUR_TOKEN"
export FREEBASE_CONN="metrics"        # your connection name — tool names are prefixed with it
```

## Step 1 — schema

```bash
python3 examples/ingest_readings.py --schema examples/hypertable_setup.sql
```

This applies the SQL file statement by statement, then annotates the `readings` table so any
model that touches this database later knows it is a hypertable, knows `temp_c` is Celsius,
and knows to reach for `time_bucket()` instead of grouping by raw timestamp.

The setup file drops and recreates everything, so it is safe to re-run — and destructive, so
do not point it at a database you care about.

## Step 2 — data

```bash
# defaults: 3 days of history, one sample per unit every 300s, 500 rows per store call
python3 examples/ingest_readings.py

# denser series — 1 day at 60s intervals is ~8,600 rows
python3 examples/ingest_readings.py --days 1 --interval 60 --batch 1000
```

Generation is seeded (`--seed`), so re-running produces the same series. Each unit has a
compressor duty cycle modelled as a sine wave around its setpoint, plus Gaussian noise, plus a
daytime bias and occasional door-open events that push the temperature up.

The script finishes by calling `refresh_continuous_aggregate` on both aggregates. Refresh
policies only sweep a trailing window on a schedule, so a freshly backfilled database needs
one manual materialisation before the aggregate views return anything.

## Step 3 — reports

```bash
python3 examples/coldchain_report.py            # all seven
python3 examples/coldchain_report.py --list     # names only
python3 examples/coldchain_report.py excursions gapfill
```

What each one demonstrates:

| Report | TimescaleDB feature |
|---|---|
| `fleet` | `last(value, time)` — cheapest way to get current state per series |
| `hourly` | reading from a continuous aggregate instead of the hypertable |
| `excursions` | the gaps-and-islands trick to collapse consecutive out-of-band samples into episodes |
| `gapfill` | `time_bucket_gapfill()` + `locf()` — missing buckets become visible instead of silently absent |
| `doors` | `FILTER (WHERE …)` inside a `time_bucket` grouping |
| `daily` | `lag()` window function over a daily rollup |
| `chunks` | `timescaledb_information.chunks` and `chunks_detailed_size()` |

A failure in one report (a missing hyperfunction, an aggregate that has not materialised) is
caught and printed rather than aborting the run.

## Adapting this to your own fleet

The parts worth keeping:

- **`chunk_time_interval => INTERVAL '1 day'`** suits a query pattern of "last week, per unit".
  If you mostly query the last hour, go smaller; if you query months, go larger.
- **`compress_segmentby = 'unit_id'`** groups compressed rows by series, which is what makes
  per-unit range scans on compressed chunks fast.
- **A retention policy from the start.** Six units at 60s is roughly 3.2M rows a year. Twenty
  units is over ten million. `add_retention_policy` is one line and free-tier storage is not
  unlimited.
- **The `excursions` view joins to each unit's own band** rather than hard-coding thresholds.
  A pharmacy fridge and a blast freezer do not share an acceptable range.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| `relation "readings_hourly" does not exist` | step 1 did not complete — re-run with `--schema` |
| Aggregate reports return no rows | the refresh at the end of step 2 was skipped; call `refresh_continuous_aggregate` manually |
| `unknown tool: metrics_query` | connection is not named `metrics`; set `FREEBASE_CONN` |
| Store calls time out on large batches | lower `--batch`; 500 rows per call is a reasonable ceiling |
| `function locf(...) does not exist` | `locf()` is only valid inside a `time_bucket_gapfill` query |
