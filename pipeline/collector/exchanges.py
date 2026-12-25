"""Generic public WebSocket client: one connection per exchange, reconnecting forever.

Politeness rules baked in here:
- exactly one connection per exchange, subscriptions sent once per connection
- exponential backoff with jitter between attempts, reset only after a connection has stayed
  healthy for a while (a connect then drop loop keeps backing off)
- protocol pings are answered by the `websockets` library; an idle watchdog catches the
  connections that die without a close frame
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass

import websockets
from websockets.asyncio.client import connect

from pipeline.collector.backoff import Backoff
from pipeline.collector.config import ExchangeSpec

log = logging.getLogger("riptide.collector")

HEALTHY_AFTER_S = 60.0
USER_AGENT = "riptide-collector/0.1 (public market data, read only)"


@dataclass(slots=True)
class ConnectionStats:
    """Counters of one exchange connection, exported in `collector.status.v1`."""

    connected: bool = False
    connects: int = 0
    frames: int = 0
    trades: int = 0
    parse_errors: int = 0
    last_frame_ms: int = 0

    @property
    def reconnects(self) -> int:
        return max(0, self.connects - 1)


def now_ms() -> int:
    return time.time_ns() // 1_000_000


async def stream_frames(
    spec: ExchangeSpec,
    stats: ConnectionStats,
    stop: asyncio.Event,
    backoff: Backoff | None = None,
) -> AsyncIterator[tuple[int, str | bytes]]:
    """Yield `(receive time in ms, raw frame)` until `stop` is set, reconnecting as needed."""
    backoff = backoff or Backoff()
    while not stop.is_set():
        opened_at = time.monotonic()
        try:
            async with connect(
                spec.url,
                open_timeout=10,
                close_timeout=5,
                ping_interval=spec.client_ping_interval_s,
                ping_timeout=20,
                max_size=1 << 20,
                user_agent_header=USER_AGENT,
            ) as ws:
                for frame in spec.subscribe_frames:
                    await ws.send(frame)
                stats.connects += 1
                stats.connected = True
                log.info("connected exchange=%s connects=%d", spec.name, stats.connects)
                while not stop.is_set():
                    frame = await asyncio.wait_for(ws.recv(), timeout=spec.idle_timeout_s)
                    received = now_ms()
                    stats.frames += 1
                    stats.last_frame_ms = received
                    if time.monotonic() - opened_at > HEALTHY_AFTER_S:
                        backoff.reset()
                    yield received, frame
        except asyncio.CancelledError:
            raise
        except TimeoutError:
            log.warning("idle exchange=%s no frame for %.0fs", spec.name, spec.idle_timeout_s)
        except (websockets.WebSocketException, OSError) as exc:
            log.warning("disconnected exchange=%s error=%s: %s", spec.name, type(exc).__name__, exc)
        finally:
            stats.connected = False
        if stop.is_set():
            break
        delay = backoff.next_delay()
        log.info("reconnecting exchange=%s in %.1fs attempt=%d", spec.name, delay, backoff.attempt)
        try:
            await asyncio.wait_for(stop.wait(), timeout=delay)
        except TimeoutError:
            continue
