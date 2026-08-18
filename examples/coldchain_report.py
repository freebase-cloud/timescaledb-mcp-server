#!/usr/bin/env python3
# Needs a freebase.cloud account (free, no card): https://freebase.cloud
"""coldchain_report.py — the reports you actually want from a cold-chain fleet,
written as TimescaleDB SQL and run over MCP against freebase.cloud.

    export FREEBASE_MCP_URL="https://freebase.cloud/api/mcp/YOUR_TOKEN"
    export FREEBASE_CONN="metrics"

    python3 examples/coldchain_report.py               # all reports
    python3 examples/coldchain_report.py excursions    # one report by name
    python3 examples/coldchain_report.py --list

Run examples/ingest_readings.py first so there is something to report on.
Standard library only.
"""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request

URL = os.environ.get("FREEBASE_MCP_URL")
CONN = os.environ.get("FREEBASE_CONN", "metrics")


# ---------------------------------------------------------------------------
def rpc(payload: dict, session: dict, wait: bool = True):
    request = urllib.request.Request(URL, data=json.dumps(payload).encode(), method="POST")
    request.add_header("Content-Type", "application/json")
    request.add_header("Accept", "application/json, text/event-stream")
    if session.get("id"):
        request.add_header("Mcp-Session-Id", session["id"])
    try:
        with urllib.request.urlopen(request, timeout=90) as response:
            if response.headers.get("Mcp-Session-Id"):
                session["id"] = response.headers["Mcp-Session-Id"]
            text = response.read().decode()
            streamed = "text/event-stream" in response.headers.get("Content-Type", "")
    except urllib.error.HTTPError as exc:
        raise SystemExit(f"HTTP {exc.code}: {exc.read().decode('utf-8', 'replace')[:300]}")

    if not wait or not text.strip():
        return None
    if streamed:
        for line in text.splitlines():
            if line.startswith("data:"):
                frame = json.loads(line[5:].strip())
                if "result" in frame or "error" in frame:
                    return frame
        return None
    return json.loads(text)


def make_client():
    session: dict = {"id": None, "n": 0}

    def request(method: str, params: dict | None = None):
        session["n"] += 1
        frame = rpc(
            {"jsonrpc": "2.0", "id": session["n"], "method": method, "params": params or {}},
            session,
        )
        if frame and "error" in frame:
            raise SystemExit(f"{method}: {frame['error'].get('message')}")
        return (frame or {}).get("result", {})

    request(
        "initialize",
        {
            "protocolVersion": "2026-07-28",
            "capabilities": {},
            "clientInfo": {"name": "coldchain-report", "version": "1.0.0"},
        },
    )
    rpc({"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}}, session, wait=False)

    def query(sql: str) -> str:
        result = request(
            "tools/call",
            {"name": f"{CONN}_query", "arguments": {"query": " ".join(sql.split())}},
        )
        return "\n".join(
            block.get("text", "")
            for block in result.get("content", [])
            if block.get("type") == "text"
        ).strip()

    return query


# ---------------------------------------------------------------------------
# Reports. Each entry: key -> (headline, SQL)
# ---------------------------------------------------------------------------
REPORTS: dict[str, tuple[str, str]] = {
    "fleet": (
        "Fleet status — last reading per unit",
        """
        SELECT u.unit_id,
               u.depot_code,
               d.city,
               last(r.temp_c, r.reading_at)                     AS latest_c,
               u.target_low || ' … ' || u.target_high           AS band,
               max(r.reading_at)                                AS last_seen,
               CASE WHEN last(r.temp_c, r.reading_at) BETWEEN u.target_low AND u.target_high
                    THEN 'ok' ELSE 'ALERT' END                  AS state
        FROM units u
        JOIN depots d USING (depot_code)
        LEFT JOIN readings r ON r.unit_id = u.unit_id
                            AND r.reading_at > now() - INTERVAL '2 days'
        GROUP BY u.unit_id, u.depot_code, d.city, u.target_low, u.target_high
        ORDER BY state DESC, u.unit_id
        """,
    ),
    "hourly": (
        "Hourly trend, last 24h, from the continuous aggregate",
        """
        SELECT bucket,
               unit_id,
               round(avg_c::numeric, 2) AS avg_c,
               round(min_c::numeric, 2) AS min_c,
               round(max_c::numeric, 2) AS max_c,
               samples
        FROM readings_hourly
        WHERE bucket > now() - INTERVAL '24 hours'
          AND unit_id IN ('FRZ-B3', 'CHL-A1')
        ORDER BY bucket DESC, unit_id
        LIMIT 40
        """,
    ),
    "excursions": (
        "Excursion ledger — contiguous out-of-band episodes",
        """
        WITH flagged AS (
          SELECT r.reading_at,
                 r.unit_id,
                 r.temp_c,
                 (r.temp_c > u.target_high OR r.temp_c < u.target_low) AS out_of_band
          FROM readings r
          JOIN units u USING (unit_id)
          WHERE r.reading_at > now() - INTERVAL '7 days'
        ),
        grouped AS (
          SELECT *,
                 row_number() OVER (PARTITION BY unit_id ORDER BY reading_at)
               - row_number() OVER (PARTITION BY unit_id, out_of_band ORDER BY reading_at)
                 AS episode
          FROM flagged
        )
        SELECT unit_id,
               min(reading_at)                                  AS started,
               max(reading_at)                                  AS ended,
               max(reading_at) - min(reading_at)                AS duration,
               count(*)                                         AS samples,
               round(max(temp_c)::numeric, 2)                   AS peak_c
        FROM grouped
        WHERE out_of_band
        GROUP BY unit_id, episode
        HAVING count(*) > 2
        ORDER BY started DESC
        """,
    ),
    "gapfill": (
        "Reporting gaps — 15-minute buckets with no sample (gapfill + locf)",
        """
        SELECT time_bucket_gapfill('15 minutes', reading_at) AS bucket,
               unit_id,
               round(avg(temp_c)::numeric, 2)               AS avg_c,
               locf(round(avg(temp_c)::numeric, 2))         AS carried_forward,
               count(*)                                     AS samples
        FROM readings
        WHERE unit_id = 'FRZ-B3'
          AND reading_at >= now() - INTERVAL '12 hours'
          AND reading_at <  now()
        GROUP BY bucket, unit_id
        ORDER BY bucket DESC
        LIMIT 24
        """,
    ),
    "doors": (
        "Door-open events and their thermal cost",
        """
        SELECT time_bucket('6 hours', reading_at)                     AS window,
               unit_id,
               count(*) FILTER (WHERE door_open)                      AS door_samples,
               round(avg(temp_c) FILTER (WHERE door_open)::numeric, 2)     AS avg_c_open,
               round(avg(temp_c) FILTER (WHERE NOT door_open)::numeric, 2) AS avg_c_closed
        FROM readings
        WHERE reading_at > now() - INTERVAL '2 days'
        GROUP BY window, unit_id
        HAVING count(*) FILTER (WHERE door_open) > 0
        ORDER BY window DESC, unit_id
        LIMIT 30
        """,
    ),
    "daily": (
        "Daily rollup with day-over-day delta",
        """
        SELECT day::date,
               unit_id,
               round(avg_c::numeric, 2)                                     AS avg_c,
               round((avg_c - lag(avg_c) OVER (PARTITION BY unit_id ORDER BY day))::numeric, 2)
                                                                            AS delta_vs_prev,
               samples
        FROM readings_daily
        WHERE day > now() - INTERVAL '14 days'
        ORDER BY day DESC, unit_id
        """,
    ),
    "chunks": (
        "Storage — chunks, compression and job status",
        """
        SELECT chunk_name,
               range_start,
               range_end,
               is_compressed,
               pg_size_pretty(total_bytes) AS size
        FROM timescaledb_information.chunks c
        JOIN chunks_detailed_size('readings') s USING (chunk_name)
        WHERE c.hypertable_name = 'readings'
        ORDER BY range_start DESC
        LIMIT 15
        """,
    ),
}


def main() -> int:
    if not URL:
        print("FREEBASE_MCP_URL is unset", file=sys.stderr)
        return 1

    argv = [a for a in sys.argv[1:] if a != "--list"]
    if "--list" in sys.argv:
        for key, (title, _) in REPORTS.items():
            print(f"{key:<12} {title}")
        return 0

    wanted = argv or list(REPORTS)
    unknown = [k for k in wanted if k not in REPORTS]
    if unknown:
        print(f"unknown report(s): {', '.join(unknown)} — try --list", file=sys.stderr)
        return 2

    query = make_client()

    for key in wanted:
        title, sql = REPORTS[key]
        print(f"\n{'=' * 72}\n{title}\n{'=' * 72}")
        try:
            print(query(sql) or "(no rows)")
        except SystemExit as exc:
            # A missing continuous aggregate or hyperfunction should not abort
            # the rest of the run.
            print(f"skipped: {exc}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
