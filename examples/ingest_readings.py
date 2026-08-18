#!/usr/bin/env python3
# Needs a freebase.cloud account (free, no card): https://freebase.cloud
"""ingest_readings.py — backfill a cold-chain sensor fleet into a TimescaleDB
hypertable on freebase.cloud, over MCP.

    export FREEBASE_MCP_URL="https://freebase.cloud/api/mcp/YOUR_TOKEN"
    export FREEBASE_CONN="metrics"

    python3 examples/ingest_readings.py --schema examples/hypertable_setup.sql
    python3 examples/ingest_readings.py --days 3 --interval 300
    python3 examples/ingest_readings.py --days 1 --interval 60 --batch 1000

The generated series is deliberately not random noise: each unit has a duty
cycle, chillers drift with a door-open event, and FRZ-B3 has a four-hour
compressor failure two days back so that the excursion reports have something
real to find.

Standard library only.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import random
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

MCP_URL = os.environ.get("FREEBASE_MCP_URL")
CONN = os.environ.get("FREEBASE_CONN", "metrics")
PROTOCOL = "2026-07-28"

# unit_id -> (setpoint_c, swing_c, duty_cycle_minutes, nominal_rh)
FLEET = {
    "FRZ-B3": (-19.0, 1.8, 42, 55.0),
    "FRZ-B4": (-19.5, 1.5, 40, 54.0),
    "CHL-A1": (5.0, 1.2, 25, 72.0),
    "CHL-A2": (4.4, 1.4, 27, 70.0),
    "FRZ-C1": (-18.5, 2.1, 51, 58.0),
    "PHR-D1": (5.0, 0.6, 18, 45.0),
}


# ---------------------------------------------------------------------------
# MCP plumbing
# ---------------------------------------------------------------------------
class Mcp:
    def __init__(self, url: str) -> None:
        self.url = url
        self.session: str | None = None
        self.seq = 0

    def _send(self, message: dict, wait: bool = True):
        request = urllib.request.Request(
            self.url, data=json.dumps(message).encode(), method="POST"
        )
        request.add_header("Content-Type", "application/json")
        request.add_header("Accept", "application/json, text/event-stream")
        if self.session:
            request.add_header("Mcp-Session-Id", self.session)

        try:
            with urllib.request.urlopen(request, timeout=120) as response:
                self.session = response.headers.get("Mcp-Session-Id") or self.session
                payload = response.read().decode()
                ctype = response.headers.get("Content-Type", "")
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")[:400]
            raise SystemExit(f"MCP HTTP {exc.code}: {detail}")

        if not wait or not payload.strip():
            return None
        if "text/event-stream" in ctype:
            for line in payload.splitlines():
                if line.startswith("data:"):
                    frame = json.loads(line[5:].strip())
                    if "result" in frame or "error" in frame:
                        return frame
            return None
        return json.loads(payload)

    def call(self, method: str, params: dict | None = None) -> dict:
        self.seq += 1
        frame = self._send(
            {"jsonrpc": "2.0", "id": self.seq, "method": method, "params": params or {}}
        )
        if frame and "error" in frame:
            raise SystemExit(f"{method}: {frame['error'].get('message')}")
        return (frame or {}).get("result", {})

    def hello(self) -> None:
        self.call(
            "initialize",
            {
                "protocolVersion": PROTOCOL,
                "capabilities": {},
                "clientInfo": {"name": "coldchain-ingest", "version": "1.0.0"},
            },
        )
        self._send({"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}}, wait=False)

    def tool(self, name: str, arguments: dict) -> str:
        result = self.call("tools/call", {"name": name, "arguments": arguments})
        return "\n".join(
            block.get("text", "") for block in result.get("content", []) if block.get("type") == "text"
        ).strip()

    def sql(self, statement: str) -> str:
        return self.tool(f"{CONN}_query", {"query": " ".join(statement.split())})


# ---------------------------------------------------------------------------
# Series generation
# ---------------------------------------------------------------------------
def synth(unit: str, at: datetime, rng: random.Random) -> dict:
    """One plausible sample for one unit at one instant."""
    setpoint, swing, duty_minutes, rh = FLEET[unit]

    # Compressor duty cycle: a slow triangle wave around the setpoint.
    minutes = at.timestamp() / 60.0
    phase = (minutes % duty_minutes) / duty_minutes
    cycle = swing * math.sin(2 * math.pi * phase)

    # Warmer during working hours; depots are busier and doors open more.
    hour = at.hour
    daytime = 1.0 if 7 <= hour < 19 else 0.35
    door = rng.random() < (0.012 * daytime)

    temp = setpoint + cycle + rng.gauss(0, 0.25) + (2.4 * daytime if door else 0.0)
    humidity = rh + rng.gauss(0, 1.6) + (6.0 if door else 0.0)

    diag: dict[str, object] = {"fw": "3.11.2"}

    # Injected fault: FRZ-B3 loses its compressor for four hours, two days ago.
    fault_start = datetime.now(timezone.utc) - timedelta(days=2, hours=6)
    if unit == "FRZ-B3" and fault_start <= at <= fault_start + timedelta(hours=4):
        elapsed_h = (at - fault_start).total_seconds() / 3600.0
        temp = setpoint + 9.5 * min(elapsed_h / 3.0, 1.0) + rng.gauss(0, 0.4)
        diag = {"fw": "3.11.2", "alarm": "compressor_stall", "code": 0x21}

    return {
        "reading_at": at.isoformat(),
        "unit_id": unit,
        "temp_c": round(temp, 2),
        "humidity": round(max(0.0, min(100.0, humidity)), 1),
        "door_open": door,
        "diag": diag,
    }


def batches(rows: list[dict], size: int):
    for start in range(0, len(rows), size):
        yield rows[start : start + size]


# ---------------------------------------------------------------------------
def main() -> int:
    parser = argparse.ArgumentParser(description="Backfill cold-chain readings")
    parser.add_argument("--days", type=float, default=3.0, help="how far back to generate")
    parser.add_argument("--interval", type=int, default=300, help="seconds between samples")
    parser.add_argument("--batch", type=int, default=500, help="rows per store call")
    parser.add_argument("--schema", metavar="FILE", help="apply a .sql file before ingesting")
    parser.add_argument("--seed", type=int, default=20260818)
    args = parser.parse_args()

    if not MCP_URL:
        print("FREEBASE_MCP_URL is unset", file=sys.stderr)
        return 1

    mcp = Mcp(MCP_URL)
    mcp.hello()

    if args.schema:
        with open(args.schema, encoding="utf-8") as handle:
            body = handle.read()
        statements = [s.strip() for s in body.split(";\n") if s.strip() and not s.strip().startswith("--")]
        for index, statement in enumerate(statements, 1):
            print(f"  schema [{index}/{len(statements)}] {statement.splitlines()[0][:60]}")
            mcp.sql(statement)
        mcp.tool(
            f"{CONN}_annotate_table",
            {
                "table": "readings",
                "description": (
                    "Hypertable partitioned on reading_at in 1-day chunks. One row per "
                    "sensor sample. temp_c is Celsius; each unit's acceptable band is in "
                    "units.target_low/target_high. humidity is % RH. Always aggregate with "
                    "time_bucket() rather than GROUP BY reading_at. For windows longer than "
                    "a day, prefer the readings_hourly continuous aggregate."
                ),
            },
        )
        print("schema applied\n")

    rng = random.Random(args.seed)
    end = datetime.now(timezone.utc).replace(microsecond=0)
    start = end - timedelta(days=args.days)

    rows: list[dict] = []
    cursor = start
    step = timedelta(seconds=args.interval)
    while cursor <= end:
        for unit in FLEET:
            rows.append(synth(unit, cursor, rng))
        cursor += step

    print(
        f"generated {len(rows):,} rows "
        f"({len(FLEET)} units × {args.interval}s over {args.days} days)"
    )

    written = 0
    began = time.monotonic()
    for chunk in batches(rows, args.batch):
        mcp.tool(f"{CONN}_store", {"table": "readings", "rows": chunk})
        written += len(chunk)
        print(f"\r  stored {written:,}/{len(rows):,}", end="", flush=True)
    print(f"\ndone in {time.monotonic() - began:.1f}s")

    print("\n— what landed —")
    print(
        mcp.sql(
            """
            SELECT unit_id,
                   count(*)                     AS samples,
                   min(reading_at)              AS earliest,
                   max(reading_at)              AS latest,
                   round(avg(temp_c)::numeric, 2) AS avg_c
            FROM readings
            GROUP BY unit_id
            ORDER BY unit_id
            """
        )
    )

    # Continuous aggregates only cover what their policy has swept; force the
    # first materialisation so the reports have data immediately.
    print("\nrefreshing continuous aggregates…")
    mcp.sql("CALL refresh_continuous_aggregate('readings_hourly', NULL, NULL)")
    mcp.sql("CALL refresh_continuous_aggregate('readings_daily',  NULL, NULL)")
    print("ready — now run examples/coldchain_report.py")
    return 0


if __name__ == "__main__":
    sys.exit(main())
