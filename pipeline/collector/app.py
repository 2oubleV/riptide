"""Live collector: exchange WebSockets in, canonical Avro trades out to Redpanda."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal

from pipeline.collector.config import ExchangeSpec, all_specs
from pipeline.collector.exchanges import ConnectionStats, now_ms, stream_frames
from pipeline.collector.gaps import GapDetector, Sequence
from pipeline.collector.normalisers import NORMALISERS, NormaliseError
from pipeline.core.producer import AvroProducer
from pipeline.core.topics import COLLECTOR_STATUS, TRADES_RAW, trade_partition

log = logging.getLogger("riptide.collector")

STATUS_INTERVAL_S = 5.0


class Collector:
    def __init__(self, producer: AvroProducer, specs: list[ExchangeSpec] | None = None) -> None:
        self._producer = producer
        self._specs = specs or all_specs()
        self._stats = {spec.name: ConnectionStats() for spec in self._specs}
        self._gaps = {spec.name: GapDetector() for spec in self._specs}
        self.stop = asyncio.Event()

    async def _run_exchange(self, spec: ExchangeSpec) -> None:
        normalise = NORMALISERS[spec.name]
        stats = self._stats[spec.name]
        gaps = self._gaps[spec.name]
        async for received, frame in stream_frames(spec, stats, self.stop):
            try:
                trades = normalise(frame, received)
            except NormaliseError as exc:
                stats.parse_errors += 1
                log.warning("parse error exchange=%s error=%s", spec.name, exc)
                continue
            for trade in trades:
                seen = gaps.observe(trade.exchange, trade.symbol, int(trade.trade_id))
                if seen.kind is Sequence.GAP:
                    log.warning(
                        "gap exchange=%s symbol=%s missed=%d before trade_id=%s",
                        trade.exchange, trade.symbol, seen.missed, trade.trade_id,
                    )  # fmt: skip
                self._producer.produce(
                    TRADES_RAW,
                    trade.symbol,
                    trade.to_record(),
                    partition=trade_partition(trade.exchange, trade.symbol),
                )
                stats.trades += 1
            self._producer.poll(0)

    def _publish_status(self) -> None:
        ts = now_ms()
        for name, stats in self._stats.items():
            gaps = self._gaps[name]
            self._producer.produce(
                COLLECTOR_STATUS,
                name,
                {
                    "exchange": name,
                    "ts": ts,
                    "connected": stats.connected,
                    "frames_total": stats.frames,
                    "trades_total": stats.trades,
                    "reconnects_total": stats.reconnects,
                    "gaps_total": gaps.gaps,
                    "missed_trades_total": gaps.missed,
                    "duplicates_total": gaps.duplicates,
                    "parse_errors_total": stats.parse_errors,
                    "produce_errors_total": self._producer.errors,
                },
            )
            log.info(
                "status exchange=%s connected=%s frames=%d trades=%d reconnects=%d gaps=%d "
                "missed=%d duplicates=%d parse_errors=%d",
                name, stats.connected, stats.frames, stats.trades, stats.reconnects, gaps.gaps,
                gaps.missed, gaps.duplicates, stats.parse_errors,
            )  # fmt: skip

    async def _run_status(self) -> None:
        while not self.stop.is_set():
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.stop.wait(), timeout=STATUS_INTERVAL_S)
            self._publish_status()
            self._producer.poll(0)

    async def run(self) -> None:
        tasks = [asyncio.create_task(self._run_exchange(spec)) for spec in self._specs]
        tasks.append(asyncio.create_task(self._run_status()))
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            remaining = await asyncio.to_thread(self._producer.flush, 10.0)
            log.info(
                "collector stopped delivered=%d errors=%d undelivered=%d",
                self._producer.delivered, self._producer.errors, remaining,
            )  # fmt: skip


async def run_collector(bootstrap: str, registry_url: str, duration_s: float | None = None) -> None:
    producer = AvroProducer(bootstrap, registry_url, client_id="riptide-collector")
    producer.register(TRADES_RAW, "trade")
    producer.register(COLLECTOR_STATUS, "collector_status")
    collector = Collector(producer)
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(signum, collector.stop.set)
    if duration_s is not None:
        loop.call_later(duration_s, collector.stop.set)
    await collector.run()
