"""Integration fixtures: one staged replay of the sample capture through the real stack.

The stack must be freshly started (`make demo` does `make down` first). The replay happens once
per test session, in stages, and every stage is snapshotted so that each test asserts on a
well defined moment:

  stage 1  the capture, without the final sentinels      -> the last windows must stay open
  stage 2  the sentinels                                 -> every window must close
  stage 3  one on time and two late trades, then sentinels again
  stage 4  duplicates of already delivered messages      -> storage must be idempotent
"""

from __future__ import annotations

import os
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from typing import Any

import clickhouse_connect
import httpx
import pytest

from pipeline.core import settings
from pipeline.core.model import Side, Trade
from pipeline.core.producer import AvroProducer
from pipeline.core.reference import (
    MINUTE_MS,
    SECOND_MS,
    Candle,
    reference_anomalies,
    reference_candles,
    reference_spread,
    window_start,
)
from pipeline.core.topics import CANDLES_1M, TRADES_RAW, trade_partition
from pipeline.replay.replayer import load_trades, replay, send_sentinels, sentinel_time
from pipeline.tests.conftest import SAMPLE_CAPTURE

WATERMARK_BOUND_MS = int(os.environ.get("WATERMARK_BOUND_SECONDS", "2")) * 1000
DEADLINE_S = 120.0

CANDLE_COLUMNS = (
    "exchange, symbol, toUnixTimestamp64Milli(window_start), toUnixTimestamp64Milli(window_end), "
    "open, high, low, close, volume, quote_volume, trade_count, vwap, buy_volume, sell_volume"
)


def wait_until(condition: Callable[[], bool], what: str, timeout: float = DEADLINE_S) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.5)
    raise AssertionError(f"timed out after {timeout:.0f}s waiting for: {what}")


class Warehouse:
    """Read side of the test: plain queries on ClickHouse, always with FINAL."""

    def __init__(self) -> None:
        self.client = clickhouse_connect.get_client(
            host=settings.CLICKHOUSE_HOST,
            port=settings.CLICKHOUSE_PORT,
            username=settings.CLICKHOUSE_ADMIN_USER,
            password=settings.CLICKHOUSE_ADMIN_PASSWORD,
            database=settings.CLICKHOUSE_DATABASE,
        )

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        return [tuple(row) for row in self.client.query(sql).result_rows]

    def count(self, table: str) -> int:
        return int(self.rows(f"SELECT count() FROM {table} FINAL")[0][0])

    def candles(self, table: str) -> dict[tuple[str, str, int], Candle]:
        rows = self.rows(f"SELECT {CANDLE_COLUMNS} FROM {table} FINAL")
        return {(r[0], r[1], r[2]): Candle(*r) for r in rows}

    def counts(self) -> dict[str, int]:
        tables = ("trades", "trades_late", "candles_1s", "candles_1m", "spread_1s", "anomalies")
        return {table: self.count(table) for table in tables}

    def wait_stable(self, what: str, quiet_s: float = 4.0) -> dict[str, int]:
        """Wait until no table has changed for `quiet_s`: the pipeline has drained."""
        last = self.counts()
        since = time.monotonic()
        deadline = since + DEADLINE_S
        while time.monotonic() < deadline:
            time.sleep(0.5)
            current = self.counts()
            if current != last:
                last, since = current, time.monotonic()
            elif time.monotonic() - since >= quiet_s:
                return current
        raise AssertionError(f"pipeline did not settle while waiting for: {what}")


@dataclass
class Run:
    trades: list[Trade]
    reference_1m: dict[tuple[str, str, int], Candle]
    reference_1s: dict[tuple[str, str, int], Candle]
    sentinel_at: int
    # stage 1
    before_sentinel_1m: dict[tuple[str, str, int], Candle] = field(default_factory=dict)
    before_sentinel_1s: dict[tuple[str, str, int], Candle] = field(default_factory=dict)
    # stage 2
    after_sentinel: dict[str, int] = field(default_factory=dict)
    final_1m: dict[tuple[str, str, int], Candle] = field(default_factory=dict)
    final_1s: dict[tuple[str, str, int], Candle] = field(default_factory=dict)
    spread: list[tuple[Any, ...]] = field(default_factory=list)
    anomalies: list[tuple[Any, ...]] = field(default_factory=list)
    raw_by_exchange: dict[str, int] = field(default_factory=dict)
    # stage 3
    on_time: Trade | None = None
    late_near: Trade | None = None
    late_old: Trade | None = None
    after_late: dict[str, int] = field(default_factory=dict)
    late_rows: list[tuple[Any, ...]] = field(default_factory=list)
    late_stage_1m: dict[tuple[str, str, int], Candle] = field(default_factory=dict)
    late_stage_1s: dict[tuple[str, str, int], Candle] = field(default_factory=dict)
    # stage 4
    after_duplicates: dict[str, int] = field(default_factory=dict)
    raw_rows_without_final: int = 0


def _flink_job_running() -> bool:
    try:
        jobs = httpx.get(f"{settings.FLINK_REST_URL}/jobs/overview", timeout=5).json()["jobs"]
    except (httpx.HTTPError, KeyError, ValueError):
        return False
    return any(job["name"] == "riptide" and job["state"] == "RUNNING" for job in jobs)


def _btc(event_time: int, trade_id: int, price: float) -> Trade:
    return Trade(
        exchange="binance", symbol="BTC-USDT", base="BTC", quote="USDT", trade_id=str(trade_id),
        price=price, qty=0.5, side=Side.BUY, event_time=event_time, ingest_time=event_time + 200,
    )  # fmt: skip


@pytest.fixture(scope="session")
def warehouse() -> Warehouse:
    return Warehouse()


@pytest.fixture(scope="session")
def run(warehouse: Warehouse) -> Run:
    wait_until(_flink_job_running, "the Flink job 'riptide' to be RUNNING", timeout=180)
    existing = warehouse.rows("SELECT count() FROM trades")[0][0]
    if existing:
        pytest.fail(
            f"riptide.trades already holds {existing} rows. The replay test needs a fresh stack: "
            "run `make demo`, which resets it."
        )

    trades = load_trades(SAMPLE_CAPTURE)
    result = Run(
        trades=trades,
        reference_1m=reference_candles(trades, MINUTE_MS),
        reference_1s=reference_candles(trades, SECOND_MS),
        sentinel_at=sentinel_time(trades),
    )
    producer = AvroProducer(
        settings.KAFKA_BOOTSTRAP, settings.SCHEMA_REGISTRY_URL, client_id="riptide-integration-test"
    )
    producer.register(TRADES_RAW, "trade")

    def send(trade: Trade) -> None:
        partition = trade_partition(trade.exchange, trade.symbol)
        producer.produce(TRADES_RAW, trade.symbol, trade.to_record(), partition=partition)

    # Stage 1: the capture, and nothing after it.
    replay(trades, producer, with_sentinel=False)
    wait_until(lambda: warehouse.count("trades") == len(trades), "all raw trades in ClickHouse")
    warehouse.wait_stable("stage 1, capture without sentinel")
    result.before_sentinel_1m = warehouse.candles("candles_1m")
    result.before_sentinel_1s = warehouse.candles("candles_1s")

    # Stage 2: one sentinel per partition pushes the watermark past the last window.
    send_sentinels(producer, result.sentinel_at)
    producer.flush()
    wait_until(
        lambda: warehouse.count("candles_1m") >= len(result.reference_1m),
        "every 1 min window to be emitted after the sentinel",
    )
    result.after_sentinel = warehouse.wait_stable("stage 2, sentinel")
    result.final_1m = warehouse.candles("candles_1m")
    result.final_1s = warehouse.candles("candles_1s")
    result.spread = warehouse.rows(
        "SELECT base, toUnixTimestamp64Milli(window_start), exchange_a, symbol_a, price_a, "
        "exchange_b, symbol_b, price_b, gap, gap_bps, trades_a, trades_b FROM spread_1s FINAL"
    )
    result.anomalies = warehouse.rows(
        "SELECT exchange, symbol, toUnixTimestamp64Milli(window_start), close, ret, z_score, "
        "mean, stddev, samples FROM anomalies FINAL"
    )
    result.raw_by_exchange = dict(
        warehouse.rows("SELECT toString(exchange), count() FROM trades FINAL GROUP BY exchange")
    )

    # Stage 3: lateness. The watermark now sits exactly at sentinel - bound.
    watermark = result.sentinel_at - WATERMARK_BOUND_MS
    middle = window_start(trades[len(trades) // 2].event_time, MINUTE_MS) + 30_000
    result.on_time = _btc(watermark + 500, 9_000_000_000_001, 50_001.0)
    result.late_near = _btc(watermark - 500, 9_000_000_000_002, 50_002.0)
    result.late_old = _btc(middle, 9_000_000_000_003, 50_003.0)
    for trade in (result.on_time, result.late_near, result.late_old):
        send(trade)
    producer.flush()
    wait_until(lambda: warehouse.count("trades") == len(trades) + 3, "the three injected trades")
    send_sentinels(producer, result.sentinel_at + 2 * MINUTE_MS, tag=1)
    producer.flush()
    on_time_window = window_start(result.on_time.event_time, MINUTE_MS)
    wait_until(
        lambda: bool(
            warehouse.rows(
                "SELECT 1 FROM candles_1m FINAL WHERE exchange = 'binance' AND symbol = 'BTC-USDT' "
                f"AND toUnixTimestamp64Milli(window_start) = {on_time_window}"
            )
        ),
        "the candle of the on time trade",
    )
    result.after_late = warehouse.wait_stable("stage 3, late trades")
    result.late_rows = warehouse.rows(
        "SELECT exchange, symbol, trade_id, price, toUnixTimestamp64Milli(event_time), "
        "toUnixTimestamp64Milli(watermark) FROM trades_late FINAL ORDER BY trade_id"
    )
    result.late_stage_1m = warehouse.candles("candles_1m")
    result.late_stage_1s = warehouse.candles("candles_1s")

    # Stage 4: at least once delivery in practice. Send again 2000 raw trades (as a collector
    # or replayer retry would) and 20 candles (as Flink does after a restart from a checkpoint).
    for trade in trades[:2000]:
        send(trade)
    producer.register(CANDLES_1M, "candle")
    for candle in list(result.reference_1m.values())[:20]:
        producer.produce(CANDLES_1M, candle.symbol, asdict(candle))
    producer.flush()
    wait_until(
        lambda: (
            warehouse.rows("SELECT count() FROM trades")[0][0] >= len(trades) + 3 + 2000
            or warehouse.count("trades_late") >= 2 + 2000
        ),
        "the duplicates to be consumed",
    )
    result.after_duplicates = warehouse.wait_stable("stage 4, duplicates")
    result.raw_rows_without_final = int(warehouse.rows("SELECT count() FROM trades")[0][0])
    return result


@pytest.fixture(scope="session")
def reference_spread_rows(run: Run):
    return reference_spread(run.reference_1s)


@pytest.fixture(scope="session")
def reference_anomaly_rows(run: Run):
    return reference_anomalies(run.reference_1s)
