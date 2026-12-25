"""Normalisers, exercised on real frames recorded from the public feeds on 2026-12-24."""

from __future__ import annotations

import json

import pytest

from pipeline.collector.normalisers import (
    NormaliseError,
    iso8601_to_ms,
    normalise_binance,
    normalise_coinbase,
)
from pipeline.core.model import Side, Trade


def test_binance_recorded_trade_is_normalised_field_by_field(binance_frames):
    received, frame = binance_frames[2]
    # {"stream":"btcusdt@trade","data":{"s":"BTCUSDT","t":7074364985,"p":"49460.36000000",
    #  "q":"0.29870000","T":1798128503520,"m":true}}
    assert normalise_binance(frame, received) == [
        Trade(
            exchange="binance",
            symbol="BTC-USDT",
            base="BTC",
            quote="USDT",
            trade_id="7074364985",
            price=49460.36,
            qty=0.2987,
            side=Side.SELL,  # m=true: the buyer was the maker, so the taker sold
            event_time=1798128503520,
            ingest_time=1798128503819,
        )
    ]


def test_binance_buyer_is_maker_flag_maps_to_taker_side(binance_frames):
    for received, frame in binance_frames:
        buyer_is_maker = json.loads(frame)["data"]["m"]
        (trade,) = normalise_binance(frame, received)
        assert trade.side is (Side.SELL if buyer_is_maker else Side.BUY)


def test_binance_every_recorded_frame_gives_one_valid_trade(binance_frames):
    symbols = set()
    for received, frame in binance_frames:
        (trade,) = normalise_binance(frame, received)
        symbols.add(trade.symbol)
        assert trade.exchange == "binance"
        assert trade.symbol == f"{trade.base}-{trade.quote}"
        assert trade.price > 0
        assert trade.qty > 0
        assert trade.ingest_time == received
        assert 0 <= trade.ingest_time - trade.event_time < 60_000
    assert symbols == {"BTC-USDT", "ETH-USDT", "SOL-USDT", "XRP-USDT", "BNB-USDT", "DOGE-USDT"}


def test_binance_raw_stream_payload_without_wrapper_is_accepted(binance_frames):
    received, frame = binance_frames[0]
    unwrapped = json.dumps(json.loads(frame)["data"])
    assert normalise_binance(unwrapped, received) == normalise_binance(frame, received)


@pytest.mark.parametrize(
    "frame",
    [
        '{"result":null,"id":1}',
        '{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","s":"BTCUSDT"}}',
        '{"e":"serverShutdown","E":1798128503520}',
    ],
)
def test_binance_non_trade_frames_are_ignored(frame):
    assert normalise_binance(frame, 0) == []


@pytest.mark.parametrize(
    ("patch", "reason"),
    [
        ({"s": "ABCXYZ"}, "unknown symbol"),
        ({"p": "0.00000000"}, "zero price"),
        ({"q": "-1"}, "negative quantity"),
        ({"p": "NaN"}, "not finite"),
        ({"p": "abc"}, "not a number"),
        ({"T": "1798128503520"}, "timestamp as a string"),
        ({"m": "true"}, "maker flag as a string"),
    ],
)
def test_binance_malformed_trade_raises(binance_frames, patch, reason):
    message = json.loads(binance_frames[0][1])
    message["data"].update(patch)
    with pytest.raises(NormaliseError):
        normalise_binance(json.dumps(message), 0)


def test_binance_missing_field_raises(binance_frames):
    message = json.loads(binance_frames[0][1])
    del message["data"]["q"]
    with pytest.raises(NormaliseError):
        normalise_binance(json.dumps(message), 0)


def test_not_json_raises():
    with pytest.raises(NormaliseError):
        normalise_binance("{not json", 0)
    with pytest.raises(NormaliseError):
        normalise_coinbase(b"\xff\xfe", 0)


def test_coinbase_recorded_match_is_normalised_field_by_field(coinbase_frames):
    received, frame = coinbase_frames[6]
    # {"type":"match","trade_id":1200410501,"side":"sell","size":"0.00020817",
    #  "price":"49432.28","product_id":"BTC-USD","time":"2026-12-24T16:08:22.852474Z"}
    assert normalise_coinbase(frame, received) == [
        Trade(
            exchange="coinbase",
            symbol="BTC-USD",
            base="BTC",
            quote="USD",
            trade_id="1200410501",
            price=49432.28,
            qty=0.00020817,
            side=Side.BUY,  # side=sell is the maker order: the taker bought
            event_time=1798128502852,  # microseconds truncated, not rounded
            ingest_time=1798128502907,
        )
    ]


def test_coinbase_maker_side_is_inverted(coinbase_frames):
    seen = set()
    for received, frame in coinbase_frames:
        message = json.loads(frame)
        if message["type"] != "match":
            continue
        (trade,) = normalise_coinbase(frame, received)
        assert trade.side is (Side.BUY if message["side"] == "sell" else Side.SELL)
        seen.add(message["side"])
    assert seen == {"buy", "sell"}


def test_coinbase_only_match_frames_produce_trades(coinbase_frames):
    by_type: dict[str, int] = {}
    for received, frame in coinbase_frames:
        kind = json.loads(frame)["type"]
        trades = normalise_coinbase(frame, received)
        by_type[kind] = by_type.get(kind, 0) + len(trades)
        assert len(trades) == (1 if kind == "match" else 0)
    # last_match is the trade before the subscription: replaying it on every reconnect would
    # duplicate it, so it must not come out.
    assert by_type["last_match"] == 0
    assert by_type["heartbeat"] == 0
    assert by_type["subscriptions"] == 0
    assert by_type["match"] == 10


def test_coinbase_error_message_is_ignored():
    assert normalise_coinbase('{"type":"error","message":"Failed to subscribe"}', 0) == []


@pytest.mark.parametrize(
    "patch",
    [
        {"product_id": "FOO-BAR"},
        {"side": "both"},
        {"size": "0"},
        {"price": "-5"},
        {"time": "yesterday"},
        {"time": "2026-12-24T16:08:22.852474"},  # no timezone
        {"trade_id": "12"},
    ],
)
def test_coinbase_malformed_match_raises(coinbase_frames, patch):
    message = json.loads(coinbase_frames[6][1])
    message.update(patch)
    with pytest.raises(NormaliseError):
        normalise_coinbase(json.dumps(message), 0)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("1970-01-01T00:00:00Z", 0),
        ("2026-12-24T16:08:22.852474Z", 1798128502852),
        ("2026-12-24T16:08:22.852999Z", 1798128502852),  # truncation
        ("2026-12-24T16:08:22Z", 1798128502000),  # no fractional part
        ("2026-12-24T16:08:22.5Z", 1798128502500),  # short fractional part
        ("2026-12-24T17:08:22.852474+01:00", 1798128502852),  # offset is honoured
    ],
)
def test_iso8601_to_ms(text, expected):
    assert iso8601_to_ms(text) == expected


def test_normalisers_are_deterministic(binance_frames, coinbase_frames):
    for frames, normalise in (
        (binance_frames, normalise_binance),
        (coinbase_frames, normalise_coinbase),
    ):
        first = [normalise(frame, received) for received, frame in frames]
        second = [normalise(frame, received) for received, frame in frames]
        assert first == second
