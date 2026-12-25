"""Server sent events: one ClickHouse poller for all subscribers.

The poller wakes up every second, asks ClickHouse for the candles and a sample of the trades
inserted since its last look, and fans them out to per client queues. However many dashboards
are open, ClickHouse sees one small query per second, and none when nobody listens.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import AsyncIterator
from typing import Any

import orjson
from starlette.concurrency import run_in_threadpool

from pipeline.gateway.db import Database

log = logging.getLogger("riptide.gateway.stream")

QUEUE_SIZE = 500
HEARTBEAT_S = 15.0
TRADES_PER_MARKET_PER_TICK = 5
SOURCES = ("1s", "1m", "trades")


def sse(event: str, data: Any) -> bytes:
    return b"event: " + event.encode() + b"\ndata: " + orjson.dumps(data) + b"\n\n"


class Subscriber:
    def __init__(self, exchange: str | None, symbol: str | None) -> None:
        self.exchange = exchange
        self.symbol = symbol
        self.queue: asyncio.Queue[bytes] = asyncio.Queue(maxsize=QUEUE_SIZE)
        self.dropped = 0

    def wants(self, row: dict[str, Any]) -> bool:
        return (self.exchange is None or row["exchange"] == self.exchange) and (
            self.symbol is None or row["symbol"] == self.symbol
        )

    def offer(self, message: bytes) -> None:
        """Never block the poller: a client that cannot keep up loses its oldest messages."""
        if self.queue.full():
            with contextlib.suppress(asyncio.QueueEmpty):
                self.queue.get_nowait()
            self.dropped += 1
        self.queue.put_nowait(message)


class Broadcaster:
    def __init__(self, db: Database, poll_s: float = 1.0) -> None:
        self._db = db
        self._poll_s = poll_s
        self._subscribers: set[Subscriber] = set()
        self._task: asyncio.Task[None] | None = None
        # Insertion time (ms) of the newest row already sent, per source. One cursor per table:
        # the three queries of a poll do not run at the same instant.
        self._cursors: dict[str, int] = {}

    @property
    def subscribers(self) -> int:
        return len(self._subscribers)

    def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="riptide-broadcaster")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    def poll_once(self) -> list[tuple[str, dict[str, Any]]]:
        """One look at ClickHouse (blocking). Returns `(event name, row)` in send order."""
        if not self._cursors:
            # First look: start from now, do not replay history to a fresh subscriber.
            start = time.time_ns() // 1_000_000 - int(self._poll_s * 1000)
            self._cursors = dict.fromkeys(SOURCES, start)
        events: list[tuple[str, dict[str, Any]]] = []
        for interval in ("1s", "1m"):
            for row in self._db.candles_since(interval, self._cursors[interval]):
                self._cursors[interval] = max(self._cursors[interval], row.pop("inserted_at"))
                events.append(("candle", {"interval": interval, "closed": True, **row}))
        for row in self._db.trades_since(self._cursors["trades"], TRADES_PER_MARKET_PER_TICK):
            self._cursors["trades"] = max(self._cursors["trades"], row["inserted_at"])
            events.append(("trade", row))
        return events

    async def _run(self) -> None:
        while True:
            await asyncio.sleep(self._poll_s)
            if not self._subscribers:
                self._cursors = {}
                continue
            try:
                events = await run_in_threadpool(self.poll_once)
            except Exception:  # the stream must survive a ClickHouse hiccup
                log.exception("stream poll failed")
                continue
            for name, row in events:
                message = sse(name, row)
                for subscriber in self._subscribers:
                    if subscriber.wants(row):
                        subscriber.offer(message)

    async def subscribe(self, exchange: str | None, symbol: str | None) -> AsyncIterator[bytes]:
        subscriber = Subscriber(exchange, symbol)
        self._subscribers.add(subscriber)
        try:
            yield b"retry: 3000\n\n"
            yield sse(
                "hello", {"exchange": exchange, "symbol": symbol, "poll_seconds": self._poll_s}
            )
            while True:
                try:
                    yield await asyncio.wait_for(subscriber.queue.get(), timeout=HEARTBEAT_S)
                except TimeoutError:
                    yield b": keep-alive\n\n"
        finally:
            self._subscribers.discard(subscriber)
