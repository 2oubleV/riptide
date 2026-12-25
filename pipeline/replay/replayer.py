"""Replay a recorded capture into Redpanda, deterministically.

The capture holds raw exchange frames. Replaying means: run every frame through the same
normalisers as the live collector, and produce the resulting trades to `trades.raw.v1` with the
same key and the same Avro schema. Same capture in, same records out, every time.

The last window trap
--------------------
With event time, a window only closes when the watermark passes its end, and the watermark only
moves when newer events arrive. A finite replay therefore leaves its last windows open forever.
The fix used here is explicit: after the last recorded trade, write one sentinel record to every
partition of the topic, time stamped after the end of the last window. Sentinels carry no market
data (the Flink job and the ClickHouse views filter them out); they only push the watermark.
Every partition needs one because the source watermark is the minimum over partitions.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, replace
from pathlib import Path

from pipeline.collector.capture import read_capture
from pipeline.collector.normalisers import NORMALISERS
from pipeline.core.model import Trade, sentinel_trade
from pipeline.core.producer import AvroProducer
from pipeline.core.reference import MINUTE_MS, window_start
from pipeline.core.topics import TRADES_RAW, TRADES_RAW_PARTITIONS, trade_partition

log = logging.getLogger("riptide.replay")


def load_trades(capture: Path) -> list[Trade]:
    """All trades of a capture, in the order their frames were received.

    `ingest_time` is the recorded receive time, not the current time: replay output must not
    depend on when it runs.
    """
    trades: list[Trade] = []
    for exchange, received, frame in read_capture(capture):
        trades.extend(NORMALISERS[exchange](frame, received))
    return trades


def sentinel_time(trades: Iterable[Trade]) -> int:
    """Event time for the sentinels: one full minute after the end of the last 1 min window.

    Any watermark bound below 60 s then leaves the watermark past every window of the capture.
    """
    newest = max(t.event_time for t in trades if not t.is_sentinel)
    return window_start(newest, MINUTE_MS) + 2 * MINUTE_MS


def rebase(trades: list[Trade], now_ms: int, live: bool = False) -> list[Trade]:
    """Shift the timestamps of a capture to today. Used by the offline demo, never by the tests.

    `live=False`, for a replay as fast as possible: the capture ends about now, and the shift
    is a whole number of minutes, so the candles are the same candles, just dated today.

    `live=True`, for a replay at the recorded pace: the first frame is received now, so every
    trade carries the time at which it is replayed and the latency and watermark figures look
    like a live run (the recorded delay between exchange and collector is preserved). Window
    boundaries move, so the candles are not those of the reference.
    """
    if not trades:
        return trades
    if live:
        shift = now_ms - min(t.ingest_time for t in trades)
    else:
        newest = max(t.event_time for t in trades)
        shift = window_start(now_ms, MINUTE_MS) - window_start(newest, MINUTE_MS) - MINUTE_MS
    return [
        replace(t, event_time=t.event_time + shift, ingest_time=t.ingest_time + shift)
        for t in trades
    ]


def paced(trades: list[Trade], speed: float) -> Iterator[Trade]:
    """Yield trades, sleeping so that recorded receive times elapse `speed` times faster.

    `speed <= 0` means no pacing at all.
    """
    if speed <= 0 or not trades:
        yield from trades
        return
    origin = trades[0].ingest_time
    started = time.monotonic()
    for trade in trades:
        due = (trade.ingest_time - origin) / 1000 / speed
        delay = due - (time.monotonic() - started)
        if delay > 0:
            time.sleep(delay)
        yield trade


@dataclass(frozen=True, slots=True)
class ReplayResult:
    trades: int
    sentinels: int
    sentinel_time: int | None
    seconds: float


def send_sentinels(producer: AvroProducer, event_time: int, tag: int = 0) -> int:
    """Write one sentinel to each partition of the raw topic. Returns how many were sent."""
    for partition in range(TRADES_RAW_PARTITIONS):
        sentinel = sentinel_trade(event_time, event_time, tag * TRADES_RAW_PARTITIONS + partition)
        producer.produce(TRADES_RAW, sentinel.symbol, sentinel.to_record(), partition=partition)
    return TRADES_RAW_PARTITIONS


def replay(
    trades: list[Trade],
    producer: AvroProducer,
    speed: float = 0.0,
    with_sentinel: bool = True,
) -> ReplayResult:
    """Produce `trades` in order, then (optionally) the sentinels. Blocks until delivered."""
    started = time.monotonic()
    for count, trade in enumerate(paced(trades, speed), start=1):
        producer.produce(
            TRADES_RAW,
            trade.symbol,
            trade.to_record(),
            partition=trade_partition(trade.exchange, trade.symbol),
        )
        if count % 1000 == 0:
            producer.poll(0)
    undelivered = producer.flush()
    sentinels = 0
    at = None
    if with_sentinel and trades:
        at = sentinel_time(trades)
        sentinels = send_sentinels(producer, at)
        undelivered += producer.flush()
    if undelivered or producer.errors:
        raise RuntimeError(f"replay incomplete: undelivered={undelivered} errors={producer.errors}")
    result = ReplayResult(len(trades), sentinels, at, time.monotonic() - started)
    log.info("replay done %s", result)
    return result
