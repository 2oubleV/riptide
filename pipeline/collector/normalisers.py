"""One normaliser per exchange: raw WebSocket frame in, canonical `Trade` records out.

Normalisers are pure functions of (frame, ingest time). That is what makes the replay mode
deterministic: the replayer feeds recorded frames through exactly this code.

Frames that are not trades (acknowledgements, heartbeats, Coinbase `last_match`) yield an empty
list. A frame that claims to be a trade but is malformed raises `NormaliseError`, so the caller
can count it instead of silently producing garbage.
"""

from __future__ import annotations

import calendar
import math
from collections.abc import Callable
from datetime import datetime
from typing import Any

import orjson

from pipeline.collector.config import (
    BINANCE,
    BINANCE_PAIRS,
    COINBASE,
    COINBASE_PAIRS,
    canonical_symbol,
)
from pipeline.core.model import Side, Trade

Normaliser = Callable[[str | bytes, int], list[Trade]]


class NormaliseError(ValueError):
    """A frame looked like a trade but could not be turned into a valid `Trade`."""


def _positive_float(value: Any, name: str) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise NormaliseError(f"{name} is not a number: {value!r}") from exc
    if not math.isfinite(number) or number <= 0:
        raise NormaliseError(f"{name} must be finite and positive, got {value!r}")
    return number


def _load(frame: str | bytes) -> Any:
    try:
        return orjson.loads(frame)
    except orjson.JSONDecodeError as exc:
        raise NormaliseError(f"frame is not JSON: {exc}") from exc


def iso8601_to_ms(value: str) -> int:
    """UTC ISO 8601 timestamp to epoch milliseconds, truncating sub millisecond digits.

    Integer arithmetic only: going through `datetime.timestamp()` would round trip a float.
    """
    try:
        parsed = datetime.fromisoformat(value)
    except (TypeError, ValueError) as exc:
        raise NormaliseError(f"bad timestamp: {value!r}") from exc
    if parsed.tzinfo is None:
        raise NormaliseError(f"timestamp has no timezone: {value!r}")
    return calendar.timegm(parsed.utctimetuple()) * 1000 + parsed.microsecond // 1000


def normalise_binance(frame: str | bytes, ingest_time: int) -> list[Trade]:
    """Binance combined stream frame: `{"stream": "btcusdt@trade", "data": {...}}`.

    Payload fields used: `s` symbol, `t` trade id, `p` price, `q` quantity, `T` trade time in
    milliseconds, `m` "is the buyer the market maker". If the buyer is the maker, the taker
    sold, so the taker side is `sell`.
    """
    message = _load(frame)
    if not isinstance(message, dict):
        raise NormaliseError("binance frame is not an object")
    data = message.get("data", message)
    if not isinstance(data, dict) or data.get("e") != "trade":
        return []  # subscription result, serverShutdown or another event type
    try:
        exchange_symbol = data["s"]
        base, quote = BINANCE_PAIRS[exchange_symbol]
        trade_id = data["t"]
        event_time = data["T"]
        buyer_is_maker = data["m"]
        price = _positive_float(data["p"], "price")
        qty = _positive_float(data["q"], "qty")
    except KeyError as exc:
        raise NormaliseError(f"binance trade is missing or has an unknown {exc}") from exc
    is_int = isinstance(event_time, int) and isinstance(trade_id, int)
    if not is_int or not isinstance(buyer_is_maker, bool):
        raise NormaliseError("binance trade has a field of the wrong type")
    return [
        Trade(
            exchange=BINANCE,
            symbol=canonical_symbol(base, quote),
            base=base,
            quote=quote,
            trade_id=str(trade_id),
            price=price,
            qty=qty,
            side=Side.SELL if buyer_is_maker else Side.BUY,
            event_time=event_time,
            ingest_time=ingest_time,
        )
    ]


_COINBASE_TAKER_SIDE = {"buy": Side.SELL, "sell": Side.BUY}


def normalise_coinbase(frame: str | bytes, ingest_time: int) -> list[Trade]:
    """Coinbase Exchange `match` message.

    `side` is the maker order side, so the taker side is the opposite. `last_match` is the
    trade that happened before we subscribed: it is skipped, otherwise every reconnect would
    replay one old trade.
    """
    message = _load(frame)
    if not isinstance(message, dict):
        raise NormaliseError("coinbase frame is not an object")
    if message.get("type") != "match":
        return []  # subscriptions, heartbeat, last_match, error
    try:
        base, quote = COINBASE_PAIRS[message["product_id"]]
        trade_id = message["trade_id"]
        side = _COINBASE_TAKER_SIDE[message["side"]]
        event_time = iso8601_to_ms(message["time"])
        price = _positive_float(message["price"], "price")
        qty = _positive_float(message["size"], "size")
    except KeyError as exc:
        raise NormaliseError(f"coinbase match is missing or has an unknown {exc}") from exc
    if not isinstance(trade_id, int):
        raise NormaliseError("coinbase trade_id is not an integer")
    return [
        Trade(
            exchange=COINBASE,
            symbol=canonical_symbol(base, quote),
            base=base,
            quote=quote,
            trade_id=str(trade_id),
            price=price,
            qty=qty,
            side=side,
            event_time=event_time,
            ingest_time=ingest_time,
        )
    ]


NORMALISERS: dict[str, Normaliser] = {
    BINANCE: normalise_binance,
    COINBASE: normalise_coinbase,
}
