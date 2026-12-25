"""Which markets Riptide listens to, and where.

Only public market data endpoints. Nothing here needs, or accepts, an API key.

The exchange symbol to (base, quote) tables are explicit on purpose: Binance symbols are
concatenated ("BTCUSDT"), so splitting them by guesswork would be a bug waiting for a pair
like "USDCUSDT".
"""

from __future__ import annotations

import json
from dataclasses import dataclass

BINANCE = "binance"
COINBASE = "coinbase"

# exchange symbol -> (base, quote)
BINANCE_PAIRS: dict[str, tuple[str, str]] = {
    "BTCUSDT": ("BTC", "USDT"),
    "ETHUSDT": ("ETH", "USDT"),
    "SOLUSDT": ("SOL", "USDT"),
    "XRPUSDT": ("XRP", "USDT"),
    "BNBUSDT": ("BNB", "USDT"),
    "DOGEUSDT": ("DOGE", "USDT"),
}

# BTC, ETH, SOL and XRP exist on both sides for the cross exchange gap. USDT-USD is the
# stablecoin basis itself: it lets the dashboard show how much of a USDT against USD gap is
# just the price of USDT.
COINBASE_PAIRS: dict[str, tuple[str, str]] = {
    "BTC-USD": ("BTC", "USD"),
    "ETH-USD": ("ETH", "USD"),
    "SOL-USD": ("SOL", "USD"),
    "XRP-USD": ("XRP", "USD"),
    "USDT-USD": ("USDT", "USD"),
}


def canonical_symbol(base: str, quote: str) -> str:
    return f"{base}-{quote}"


@dataclass(frozen=True, slots=True)
class ExchangeSpec:
    """Everything the generic WebSocket client needs to know about one exchange."""

    name: str
    url: str
    # Text frames sent right after the connection opens.
    subscribe_frames: tuple[str, ...] = ()
    # Reconnect when no frame at all arrives for this long. Both feeds are chatty (Coinbase
    # sends one heartbeat per product per second), so silence means a dead connection.
    idle_timeout_s: float = 30.0
    # Client initiated protocol pings: interval in seconds, or None to send none.
    client_ping_interval_s: float | None = None


def binance_spec(pairs: dict[str, tuple[str, str]] | None = None) -> ExchangeSpec:
    """Binance Spot public market streams, combined `<symbol>@trade` streams.

    Docs: https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams
    The server pings every 20 s and drops the connection after 1 min without a pong (the
    `websockets` library answers pings by itself), and closes every connection after 24 h.
    Subscribing through the URL sends no control message, so the 5 messages per second limit
    is never approached.

    Endpoint: `stream.binance.com:9443`, the documented base endpoint. The market data only
    mirror `data-stream.binance.vision` was tried first; in a simultaneous comparison it was
    30 to 48 s behind while this endpoint stayed within 2.6 s, and it dropped the connection
    twice in 14 minutes. Weak evidence (the build machine's link was busy at the time, see
    docs/DECISIONS.md), but enough to prefer the primary endpoint. Both serve the same public
    streams; neither takes a key.

    No client initiated pings: the documented keepalive is server driven, and the mirror did
    not always answer client pings in time. Liveness is covered by the idle watchdog instead:
    BTC-USDT alone trades many times per second, so 15 s of silence means a dead connection.
    The watchdog was 30 s at first; a live run then lost 5 168 trades to a connection that
    went silent, 30 s of it spent waiting. Every second of waiting is trades that are gone.
    """
    pairs = BINANCE_PAIRS if pairs is None else pairs
    streams = "/".join(f"{symbol.lower()}@trade" for symbol in pairs)
    return ExchangeSpec(
        name=BINANCE,
        url=f"wss://stream.binance.com:9443/stream?streams={streams}",
        idle_timeout_s=15.0,
        client_ping_interval_s=None,
    )


def coinbase_spec(pairs: dict[str, tuple[str, str]] | None = None) -> ExchangeSpec:
    """Coinbase Exchange public feed, `matches` plus `heartbeat` channels.

    Docs: https://docs.cdp.coinbase.com/exchange/websocket-feed/overview
    A subscribe message must be sent within 5 s of connecting. The heartbeat channel sends one
    message per product per second, which doubles as a liveness signal.
    """
    pairs = COINBASE_PAIRS if pairs is None else pairs
    subscribe = {
        "type": "subscribe",
        "product_ids": list(pairs),
        "channels": ["matches", "heartbeat"],
    }
    return ExchangeSpec(
        name=COINBASE,
        url="wss://ws-feed.exchange.coinbase.com",
        subscribe_frames=(json.dumps(subscribe),),
        idle_timeout_s=15.0,
        client_ping_interval_s=20.0,
    )


def all_specs() -> list[ExchangeSpec]:
    return [binance_spec(), coinbase_spec()]
