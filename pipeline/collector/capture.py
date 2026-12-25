"""Capture mode: write raw frames to a gzip JSON Lines file, the replay fixture.

One line per frame: `{"x": exchange, "t": receive time in ms, "f": raw frame text}`.
Frames are stored exactly as received (heartbeats and acknowledgements included), so the replay
exercises the same normaliser code paths as the live collector.
"""

from __future__ import annotations

import asyncio
import gzip
import logging
from collections.abc import Iterator
from pathlib import Path

import orjson

from pipeline.collector.config import ExchangeSpec
from pipeline.collector.exchanges import ConnectionStats, stream_frames

log = logging.getLogger("riptide.capture")


async def capture(specs: list[ExchangeSpec], seconds: float, out: Path) -> dict[str, int]:
    """Record every frame of every exchange for `seconds`. Returns frames per exchange."""
    out.parent.mkdir(parents=True, exist_ok=True)
    stop = asyncio.Event()
    stats = {spec.name: ConnectionStats() for spec in specs}

    with gzip.open(out, "wb", compresslevel=9) as sink:

        async def record(spec: ExchangeSpec) -> None:
            async for received, frame in stream_frames(spec, stats[spec.name], stop):
                text = frame if isinstance(frame, str) else frame.decode("utf-8")
                sink.write(orjson.dumps({"x": spec.name, "t": received, "f": text}) + b"\n")

        tasks = [asyncio.create_task(record(spec)) for spec in specs]
        try:
            await asyncio.wait_for(asyncio.gather(*tasks), timeout=seconds)
        except TimeoutError:
            pass  # the normal way out: the recording window is over
        finally:
            stop.set()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    counts = {name: s.frames for name, s in stats.items()}
    log.info("capture done file=%s frames=%s", out, counts)
    return counts


def read_capture(path: Path) -> Iterator[tuple[str, int, str]]:
    """Yield `(exchange, receive time in ms, raw frame)` in the order frames were received."""
    with gzip.open(path, "rb") as source:
        for line in source:
            if not line.strip():
                continue
            row = orjson.loads(line)
            yield row["x"], row["t"], row["f"]
