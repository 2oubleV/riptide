"""Measure a live run and print what was observed. Nothing here is estimated.

`make live` starts the collector, then runs this tool: it waits for the requested duration
while sampling container memory, then reads the numbers back from ClickHouse, Flink, the
gateway and Docker.

Latency definition (also in docs/DECISIONS.md): per trade, over the trades inserted during the
measurement window,
    end to end              = inserted_at - event_time    exchange timestamp to queryable row
    exchange to collector   = ingest_time - event_time    network, exchange side batching, and
                                                          any offset between the two clocks
    collector to clickhouse = inserted_at - ingest_time   the part this pipeline is responsible for
"""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import time
from collections import defaultdict
from typing import Any

import clickhouse_connect
import httpx

from pipeline.core import settings

COMPOSE_PROJECT = "riptide"
GATEWAY_URL = "http://127.0.0.1:9280"
SAMPLE_EVERY_S = 15
UNITS = {
    "B": 1,
    "kB": 1000,
    "MB": 1000**2,
    "GB": 1000**3,
    "KiB": 1024,
    "MiB": 1024**2,
    "GiB": 1024**3,
}
VPS_BUDGET_MIB = 4096


def parse_size(text: str) -> float:
    """'514.8MiB' -> bytes."""
    text = text.strip()
    for unit in sorted(UNITS, key=len, reverse=True):
        if text.endswith(unit):
            return float(text[: -len(unit)]) * UNITS[unit]
    raise ValueError(f"unknown size: {text!r}")


def docker_stats() -> dict[str, dict[str, float]]:
    """Memory and CPU of this project's running containers, from `docker stats`."""
    docker = shutil.which("docker")
    if docker is None:
        return {}
    ids = subprocess.run(  # noqa: S603 - fixed arguments
        [docker, "ps", "-q", "--filter", f"label=com.docker.compose.project={COMPOSE_PROJECT}"],
        capture_output=True, text=True, check=False, timeout=20,
    ).stdout.split()  # fmt: skip
    if not ids:
        return {}
    out = subprocess.run(  # noqa: S603 - container ids come from docker itself
        [docker, "stats", "--no-stream", "--format", "{{json .}}", *ids],
        capture_output=True, text=True, check=False, timeout=60,
    ).stdout  # fmt: skip
    stats: dict[str, dict[str, float]] = {}
    for line in out.splitlines():
        row = json.loads(line)
        used, limit = (parse_size(part) for part in row["MemUsage"].split("/"))
        name = row["Name"].removeprefix(f"{COMPOSE_PROJECT}-").removesuffix("-1")
        stats[name] = {
            "mem": used,
            "limit": limit,
            "cpu": float(row["CPUPerc"].rstrip("%") or 0),
        }
    return stats


class MemorySampler:
    def __init__(self) -> None:
        self.samples: dict[str, list[dict[str, float]]] = defaultdict(list)
        self.totals: list[float] = []

    def sample(self) -> None:
        stats = docker_stats()
        if not stats:
            return
        for name, row in stats.items():
            self.samples[name].append(row)
        self.totals.append(sum(row["mem"] for row in stats.values()))

    def table(self) -> list[str]:
        if not self.samples:
            return ["  no container of this project is running (or docker is not available)"]
        mib = 1024**2
        lines = [
            f"  {'container':<20}{'last MiB':>10}{'mean MiB':>10}{'peak MiB':>10}{'limit MiB':>11}"
            f"{'peak/limit':>12}{'mean CPU %':>12}"
        ]
        for name in sorted(self.samples):
            rows = self.samples[name]
            mems = [row["mem"] for row in rows]
            limit = rows[-1]["limit"]
            cpu = sum(row["cpu"] for row in rows) / len(rows)
            lines.append(
                f"  {name:<20}{mems[-1] / mib:>10.1f}{sum(mems) / len(mems) / mib:>10.1f}"
                f"{max(mems) / mib:>10.1f}{limit / mib:>11.0f}{max(mems) / limit:>11.0%} "
                f"{cpu:>11.1f}"
            )
        limits = sum(rows[-1]["limit"] for rows in self.samples.values())
        lines.append(
            f"  {'TOTAL':<20}{self.totals[-1] / mib:>10.1f}"
            f"{sum(self.totals) / len(self.totals) / mib:>10.1f}{max(self.totals) / mib:>10.1f}"
            f"{limits / mib:>11.0f}"
        )
        lines.append(
            f"  samples: {len(self.totals)} (one every {SAMPLE_EVERY_S} s). Peak total is "
            f"{max(self.totals) / mib / VPS_BUDGET_MIB:.0%} of a 4 GB machine; the sum of the "
            f"limits is {limits / mib / VPS_BUDGET_MIB:.0%}."
        )
        return lines


def quantile_row(label: str, values: Any) -> str:
    p50, p90, p99, worst = (float(v) for v in values)
    return f"  {label:<34}{p50:>9.0f}{p90:>9.0f}{p99:>9.0f}{worst:>10.0f}"


def clickhouse_report(start_ms: int, end_ms: int) -> list[str]:
    client = clickhouse_connect.get_client(
        host=settings.CLICKHOUSE_HOST,
        port=settings.CLICKHOUSE_PORT,
        username=settings.CLICKHOUSE_ADMIN_USER,
        password=settings.CLICKHOUSE_ADMIN_PASSWORD,
        database=settings.CLICKHOUSE_DATABASE,
    )
    window = {"start": start_ms, "end": end_ms}
    where = (
        "inserted_at > fromUnixTimestamp64Milli({start:Int64}) "
        "AND inserted_at <= fromUnixTimestamp64Milli({end:Int64})"
    )
    seconds = (end_ms - start_ms) / 1000
    quantiles = "quantilesExact(0.5, 0.9, 0.99, 1)"
    lines: list[str] = []

    rows = client.query(
        f"""
        SELECT toString(exchange) AS x, count(), uniqExact(symbol),
               {quantiles}(dateDiff('millisecond', event_time, inserted_at)),
               {quantiles}(dateDiff('millisecond', event_time, ingest_time)),
               {quantiles}(dateDiff('millisecond', ingest_time, inserted_at))
        FROM trades WHERE {where}
        GROUP BY exchange WITH ROLLUP ORDER BY x
        """,  # noqa: S608 - constants only, the window is bound
        parameters=window,
    ).result_rows
    if not rows or not rows[0][1]:
        return ["  no trade was inserted during the window"]
    per_exchange = [row for row in rows if row[0]]
    total = next(row for row in rows if not row[0])

    lines.append(f"Trades inserted in ClickHouse during the window ({seconds:.0f} s)")
    lines.append(f"  {'exchange':<12}{'trades':>10}{'markets':>9}{'events/s':>10}")
    for name, count, markets, *_ in per_exchange:
        lines.append(f"  {name:<12}{count:>10}{markets:>9}{count / seconds:>10.1f}")
    lines.append(f"  {'TOTAL':<12}{total[1]:>10}{total[2]:>9}{total[1] / seconds:>10.1f}")

    peak = client.query(
        f"""
        SELECT max(c), quantileExact(0.5)(c) FROM (
            SELECT toStartOfSecond(event_time) AS s, count() AS c
            FROM trades WHERE {where} GROUP BY s
        )
        """,  # noqa: S608 - constants only, the window is bound
        parameters=window,
    ).result_rows[0]
    lines.append(f"  busiest second: {peak[0]} trades; median second: {peak[1]} trades")

    lines.append("")
    lines.append("Latency per trade, milliseconds (exact quantiles over every trade of the window)")
    lines.append(f"  {'':<34}{'p50':>9}{'p90':>9}{'p99':>9}{'max':>10}")
    for name, _count, _markets, end_to_end, before, after in [*per_exchange, total]:
        label = name or "all"
        lines.append(quantile_row(f"{label}: end to end", end_to_end))
        lines.append(quantile_row(f"{label}: exchange to collector", before))
        lines.append(quantile_row(f"{label}: collector to clickhouse", after))

    derived = client.query(
        f"""
        SELECT
          (SELECT count() FROM trades_late WHERE {where}),
          (SELECT count() FROM candles_1s FINAL WHERE {where}),
          (SELECT count() FROM candles_1m FINAL WHERE {where}),
          (SELECT count() FROM spread_1s FINAL WHERE {where}),
          (SELECT count() FROM anomalies FINAL WHERE {where}),
          (SELECT quantilesExact(0.5, 0.99)(dateDiff('millisecond', window_end, inserted_at))
             FROM candles_1s WHERE {where}),
          (SELECT quantilesExact(0.5, 0.99)(dateDiff('millisecond', window_end, inserted_at))
             FROM candles_1m WHERE {where})
        """,  # noqa: S608 - constants only, the window is bound
        parameters=window,
    ).result_rows[0]
    late, candles_1s, candles_1m, spread, anomalies, delay_1s, delay_1m = derived
    lines.append("")
    lines.append("Flink output during the window")
    lines.append(
        f"  1 s candles {candles_1s}, 1 min candles {candles_1m}, spread points {spread}, "
        f"anomalies {anomalies}"
    )
    lines.append(
        f"  late trades (older than the watermark, routed to trades.late.v1): {late} "
        f"({late / total[1]:.4%} of the trades)"
    )
    if delay_1s and delay_1m:
        lines.append(
            "  candle availability, window end to row in ClickHouse, ms: "
            f"1 s p50 {delay_1s[0]} p99 {delay_1s[1]}; 1 min p50 {delay_1m[0]} p99 {delay_1m[1]}"
        )

    status = client.query(
        """
        SELECT toString(exchange), argMax(connected, ts), argMax(trades_total, ts),
               argMax(reconnects_total, ts), argMax(gaps_total, ts),
               argMax(missed_trades_total, ts), argMax(duplicates_total, ts),
               argMax(parse_errors_total, ts),
               argMax(produce_errors_total, ts)
        FROM collector_status
        WHERE ts > fromUnixTimestamp64Milli({start:Int64})
        GROUP BY exchange ORDER BY exchange
        """,
        parameters=window,
    ).result_rows
    lines.append("")
    lines.append("Collector counters since it started (collector.status.v1)")
    lines.append(
        f"  {'exchange':<12}{'connected':>10}{'trades':>10}{'reconnects':>11}{'gaps':>6}"
        f"{'missed':>8}{'dupes':>7}{'parse err':>10}{'produce err':>12}"
    )
    for name, connected, trades, reconnects, gaps, missed, dupes, parse, produce in status:
        lines.append(
            f"  {name:<12}{connected!s:>10}{trades:>10}{reconnects:>11}{gaps:>6}{missed:>8}"
            f"{dupes:>7}{parse:>10}{produce:>12}"
        )
    if not status:
        lines.append("  no status record in the window (the collector is not running)")

    disk = client.query(
        """
        SELECT table, sum(rows), sum(bytes_on_disk)
        FROM system.parts WHERE database = 'riptide' AND active
        GROUP BY table ORDER BY table
        """
    ).result_rows
    lines.append("")
    lines.append("ClickHouse storage (active parts, compressed)")
    for table, table_rows, size in disk:
        per_row = f"{size / table_rows:.1f} bytes per row" if table_rows else ""
        lines.append(f"  {table:<18}{table_rows:>10} rows{size / 1024:>10.0f} KiB  {per_row}")
    return lines


class GatewaySampler:
    """Polls GET /pipeline/metrics like a dashboard would, and keeps what it saw."""

    SERIES = (
        ("watermark delay, ms (now minus the Flink watermark)", "watermark_delay_ms"),
        ("flink source backlog, records", "flink_pending_records"),
        ("flink committed lag, records (upper bound)", "flink_committed_lag"),
        ("clickhouse consumer lag, records", "clickhouse_lag"),
        ("freshness, ms (now minus the newest insertion)", "freshness_ms"),
    )

    def __init__(self) -> None:
        self.samples: list[dict[str, Any]] = []
        self.last: dict[str, Any] | None = None
        self.errors = 0

    def sample(self) -> None:
        try:
            response = httpx.get(f"{GATEWAY_URL}/pipeline/metrics", timeout=10)
            response.raise_for_status()
            body = response.json()
        except (httpx.HTTPError, ValueError):
            self.errors += 1
            return
        self.last = body
        self.samples.append(
            {
                "watermark_delay_ms": body["flink"]["watermark_delay_ms"],
                "flink_pending_records": body["consumer_lag"]["flink_pending_records"],
                "flink_committed_lag": body["consumer_lag"]["flink_committed_lag"],
                "clickhouse_lag": body["consumer_lag"]["clickhouse_lag"],
                "freshness_ms": body["freshness_ms"],
            }
        )

    def table(self) -> list[str]:
        if self.last is None:
            return [f"  the gateway did not answer ({self.errors} failed requests)"]
        lines = [f"  {'':<54}{'min':>8}{'median':>8}{'max':>8}{'samples':>9}"]
        for label, key in self.SERIES:
            values = sorted(s[key] for s in self.samples if s[key] is not None)
            if not values:
                lines.append(f"  {label:<54}{'no value reported':>33}")
                continue
            median = values[len(values) // 2]
            lines.append(
                f"  {label:<54}{values[0]:>8.0f}{median:>8.0f}{values[-1]:>8.0f}{len(values):>9}"
            )
        flink = self.last["flink"]
        latency = self.last["latency_ms"]["end_to_end"]
        lines.append(
            f"  last answer: {self.last['throughput']['events_per_second']} events/s over 60 s, "
            f"end to end p50 {latency['p50']} ms p99 {latency['p99']} ms over 5 min"
        )
        lines.append(
            f"  flink job {flink['job_state']}, checkpoints {flink['checkpoints_completed']} "
            f"completed / {flink['checkpoints_failed']} failed, last one "
            f"{flink['last_checkpoint_duration_ms']} ms and {flink['last_checkpoint_size_bytes']} "
            f"bytes; partition watermarks {flink['partition_watermarks']}"
        )
        if self.errors:
            lines.append(f"  failed requests: {self.errors}")
        return lines


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--seconds",
        type=int,
        default=300,
        help="how long to measure; 0 reports on the last 5 minutes without waiting",
    )
    args = parser.parse_args()

    memory = MemorySampler()
    gateway = GatewaySampler()
    if args.seconds > 0:
        start_ms = time.time_ns() // 1_000_000
        deadline = time.monotonic() + args.seconds
        while (remaining := deadline - time.monotonic()) > 0:
            time.sleep(min(SAMPLE_EVERY_S, remaining))
            memory.sample()
            gateway.sample()
            elapsed = args.seconds - max(deadline - time.monotonic(), 0)
            if memory.totals:
                used = memory.totals[-1] / 1024**2
                print(f"[live] {elapsed:>4.0f} s, containers use {used:.0f} MiB", flush=True)
        end_ms = time.time_ns() // 1_000_000
    else:
        end_ms = time.time_ns() // 1_000_000
        start_ms = end_ms - 300_000
        memory.sample()
        gateway.sample()  # the first request only wakes up Flink's metric fetcher
        time.sleep(3)
        gateway.sample()

    print()
    print(f"=== Riptide live report, window {start_ms} to {end_ms} (epoch ms) ===")
    print()
    try:
        print("\n".join(clickhouse_report(start_ms, end_ms)))
    except Exception as exc:
        print(f"  ClickHouse report failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    print()
    print(f"Gateway, GET /pipeline/metrics polled every {SAMPLE_EVERY_S} s during the window")
    print("\n".join(gateway.table()))
    print()
    print("Container memory (docker stats)")
    print("\n".join(memory.table()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
