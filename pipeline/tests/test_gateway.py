"""Gateway behaviour with an in memory database: validation, limits, shapes, failure modes."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
from fastapi.testclient import TestClient

from pipeline.gateway.app import TtlCache, create_app
from pipeline.gateway.config import GatewayConfig
from pipeline.gateway.ratelimit import SlidingWindowLimiter
from pipeline.gateway.stream import QUEUE_SIZE, Broadcaster, Subscriber, sse

MINUTE = 60_000
T0 = 1_798_129_800_000


def candle(time: int, close: float = 100.0, count: int = 3) -> dict[str, Any]:
    return {
        "time": time, "open": 99.0, "high": 101.0, "low": 98.0, "close": close, "volume": 2.0,
        "quote_volume": 200.0, "trade_count": count, "vwap": 100.0, "buy_volume": 1.5,
        "sell_volume": 0.5,
    }  # fmt: skip


class FakeDatabase:
    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[Any, ...]]] = []
        self.closed = [candle(T0), candle(T0 + MINUTE)]
        self.open = [candle(T0 + 2 * MINUTE, close=105.0, count=1)]
        self.fail = False

    def _record(self, name: str, *args: Any) -> None:
        if self.fail:
            raise ConnectionError("clickhouse is down")
        self.calls.append((name, args))

    def ping(self) -> bool:
        self._record("ping")
        return True

    def symbols(self):
        self._record("symbols")
        return [
            {
                "exchange": "binance", "symbol": "BTC-USDT", "base": "BTC", "quote": "USDT",
                "last_price": 49_500.0, "last_candle_time": T0, "trades": 10,
            }
        ]  # fmt: skip

    def candles(self, exchange, symbol, interval, start, end, limit):
        self._record("candles", exchange, symbol, interval, start, end, limit)
        return self.closed[-limit:]

    def open_candles(self, exchange, symbol, since):
        self._record("open_candles", exchange, symbol, since)
        return self.open

    def recent_trades(self, exchange, symbol, limit):
        self._record("recent_trades", exchange, symbol, limit)
        return [
            {
                "trade_id": "7", "price": 1.5, "qty": 2.0, "side": "buy", "event_time": T0,
                "ingest_time": T0 + 60, "inserted_at": T0 + 700,
            }
        ]  # fmt: skip

    def spread(self, base, start, end, limit):
        self._record("spread", base, start, end, limit)
        quote_b = "USD" if base == "BTC" else "USDT"
        return [
            {
                "time": T0, "exchange_a": "binance", "symbol_a": f"{base}-USDT", "price_a": 100.0,
                "exchange_b": "coinbase", "symbol_b": f"{base}-{quote_b}", "price_b": 99.9,
                "gap": -0.1, "gap_bps": -10.0,
            }
        ]  # fmt: skip

    def anomalies(self, limit):
        self._record("anomalies", limit)
        return [
            {
                "exchange": "binance", "symbol": "BTC-USDT", "time": T0, "close": 100.0,
                "return": -0.002, "z_score": -9.5, "mean": 0.0, "stddev": 0.0002, "samples": 120,
                "detected_at": T0 + 3000,
            }
        ]  # fmt: skip

    def pipeline_stats(self):
        self._record("pipeline_stats")
        row = {
            "trades_5m": 60_000, "trades_1m": 12_000, "end_to_end_ms": [650, 1900],
            "exchange_to_collector_ms": [200, 900], "collector_to_clickhouse_ms": [400, 1100],
            "last_event_time": T0, "last_inserted_at": T0 + 500,
        }  # fmt: skip
        return {
            "by_exchange": [{"exchange": "binance", **row}],
            "total": row,
            "late_trades_5m": 4,
        }

    def collector_status(self):
        self._record("collector_status")
        return [
            {
                "exchange": "binance", "reported_at": T0, "connected": True, "frames_total": 10,
                "trades_total": 9, "reconnects_total": 1, "gaps_total": 0,
                "missed_trades_total": 0, "duplicates_total": 0, "parse_errors_total": 0,
                "produce_errors_total": 0,
            }
        ]  # fmt: skip

    def candles_since(self, interval, inserted_after):
        self._record("candles_since", interval, inserted_after)
        if interval == "1m":
            return []
        return [
            {
                "exchange": "binance",
                "symbol": "BTC-USDT",
                "inserted_at": inserted_after + 400,
                **candle(T0),
            },
            {
                "exchange": "coinbase",
                "symbol": "BTC-USD",
                "inserted_at": inserted_after + 900,
                **candle(T0),
            },
        ]

    def trades_since(self, inserted_after, per_market):
        self._record("trades_since", inserted_after, per_market)
        return [
            {
                "exchange": "binance", "symbol": "BTC-USDT", "trade_id": "1", "price": 1.0,
                "qty": 1.0, "side": "sell", "event_time": T0, "inserted_at": inserted_after + 950,
            }
        ]  # fmt: skip


class FakeFlink:
    def read(self):
        return {
            "job_state": "RUNNING", "job_id": "abc", "uptime_ms": 1000, "watermark": T0,
            "watermark_delay_ms": 2600, "partition_watermarks": {"0": T0, "2": T0 + 5},
            "source_pending_records": 3, "checkpoints_completed": 7, "checkpoints_failed": 0,
            "last_checkpoint_duration_ms": 40, "last_checkpoint_size_bytes": 300_000,
        }  # fmt: skip


class FakeKafka:
    def read(self):
        return {"riptide-flink": 1500, "riptide-clickhouse-trades": 12}


@pytest.fixture
def db() -> FakeDatabase:
    return FakeDatabase()


def make_client(db: FakeDatabase, **overrides: Any) -> TestClient:
    config = GatewayConfig(cors_origins=("https://riptide.example",), **overrides)
    return TestClient(create_app(config, db=db, flink=FakeFlink(), kafka=FakeKafka()))


@pytest.fixture
def client(db: FakeDatabase) -> TestClient:
    return make_client(db)


OK_CANDLES = {"exchange": "binance", "symbol": "BTC-USDT"}


# Parameter validation ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "params",
    [
        {},  # exchange and symbol are required
        {"exchange": "binance"},
        {"symbol": "BTC-USDT"},
        {**OK_CANDLES, "exchange": "kraken"},  # not a whitelisted exchange
        {**OK_CANDLES, "exchange": "BINANCE"},
        {**OK_CANDLES, "symbol": "btc-usdt"},
        {**OK_CANDLES, "symbol": "BTCUSDT"},
        {**OK_CANDLES, "symbol": "BTC-USDT' OR '1'='1"},
        {**OK_CANDLES, "symbol": "BTC-USDT; DROP TABLE trades"},
        {**OK_CANDLES, "symbol": "A" * 40 + "-USD"},
        {**OK_CANDLES, "interval": "5m"},  # only 1s and 1m exist
        {**OK_CANDLES, "interval": "candles_1m"},
        {**OK_CANDLES, "limit": 0},
        {**OK_CANDLES, "limit": 1001},
        {**OK_CANDLES, "limit": -5},
        {**OK_CANDLES, "limit": "many"},
        {**OK_CANDLES, "from": -1},
        {**OK_CANDLES, "from": "yesterday"},
        {**OK_CANDLES, "to": 99_999_999_999_999_999},
        {**OK_CANDLES, "from": T0, "to": T0},  # empty range
        {**OK_CANDLES, "from": T0 + 1, "to": T0},  # reversed range
    ],
)
def test_candles_rejects_invalid_parameters(client, db, params):
    response = client.get("/candles", params=params)
    assert response.status_code == 422
    assert db.calls == [], "nothing invalid may reach the database"


@pytest.mark.parametrize(
    ("path", "params"),
    [
        ("/trades/recent", {"exchange": "binance", "symbol": "BTC-USDT", "limit": 501}),
        ("/trades/recent", {"exchange": "binance", "symbol": "BTC-USDT", "limit": 0}),
        ("/trades/recent", {"exchange": "nyse", "symbol": "BTC-USDT"}),
        ("/trades/recent", {"exchange": "binance"}),
        ("/spread", {}),
        ("/spread", {"base": "btc"}),
        ("/spread", {"base": "BTC-USD"}),
        ("/spread", {"base": "BTC", "limit": 3601}),
        ("/spread", {"base": "BTC", "from": T0, "to": T0 - 1}),
        ("/anomalies", {"limit": 0}),
        ("/anomalies", {"limit": 501}),
        ("/stream", {"exchange": "kraken"}),
        ("/stream", {"symbol": "nope"}),
    ],
)
def test_other_endpoints_reject_invalid_parameters(client, db, path, params):
    assert client.get(path, params=params).status_code == 422
    assert db.calls == []


def test_valid_parameters_reach_the_database_unchanged(client, db):
    params = {**OK_CANDLES, "interval": "1s", "from": T0, "to": T0 + MINUTE, "limit": 1000}
    assert client.get("/candles", params=params).status_code == 200
    assert db.calls == [("candles", ("binance", "BTC-USDT", "1s", T0, T0 + MINUTE, 1000))]


def test_defaults(client, db):
    assert client.get("/candles", params=OK_CANDLES).status_code == 200
    assert db.calls[0] == ("candles", ("binance", "BTC-USDT", "1m", None, None, 300))
    client.get("/trades/recent", params=OK_CANDLES)
    assert db.calls[-1] == ("recent_trades", ("binance", "BTC-USDT", 50))
    client.get("/spread", params={"base": "ETH"})
    assert db.calls[-1] == ("spread", ("ETH", None, None, 600))
    client.get("/anomalies")
    assert db.calls[-1] == ("anomalies", (50,))


@pytest.mark.parametrize("method", ["post", "put", "patch", "delete"])
def test_the_api_is_read_only(client, method):
    assert getattr(client, method)("/candles", params=OK_CANDLES).status_code == 405


# Response shapes --------------------------------------------------------------------------------


def test_live_one_minute_candles_end_with_the_open_candle(client, db):
    body = client.get("/candles", params=OK_CANDLES).json()
    assert [(c["time"], c["closed"]) for c in body["candles"]] == [
        (T0, True),
        (T0 + MINUTE, True),
        (T0 + 2 * MINUTE, False),
    ]
    # The open candle is built from 1 s candles that start after the last closed minute.
    assert db.calls[-1] == ("open_candles", ("binance", "BTC-USDT", T0 + 2 * MINUTE))
    assert body["candles"][-1]["close"] == 105.0
    assert set(body["candles"][0]) == {
        "time", "open", "high", "low", "close", "volume", "quote_volume", "trade_count", "vwap",
        "buy_volume", "sell_volume", "closed",
    }  # fmt: skip


def test_historical_range_or_one_second_interval_has_no_open_candle(client, db):
    body = client.get("/candles", params={**OK_CANDLES, "to": T0 + 5 * MINUTE}).json()
    assert all(c["closed"] for c in body["candles"])
    body = client.get("/candles", params={**OK_CANDLES, "interval": "1s"}).json()
    assert all(c["closed"] for c in body["candles"])
    assert "open_candles" not in [name for name, _ in db.calls]


def test_limit_applies_to_closed_and_open_candles_together(client):
    body = client.get("/candles", params={**OK_CANDLES, "limit": 2}).json()
    assert [(c["time"], c["closed"]) for c in body["candles"]] == [
        (T0 + MINUTE, True),
        (T0 + 2 * MINUTE, False),
    ]


def test_spread_says_when_the_gap_includes_the_stablecoin_basis(client):
    body = client.get("/spread", params={"base": "BTC"}).json()
    assert body["includes_stablecoin_basis"] is True  # BTC-USDT against BTC-USD
    assert body["points"][0]["gap_bps"] == -10.0
    body = client.get("/spread", params={"base": "ETH"}).json()
    assert body["includes_stablecoin_basis"] is False  # the fake quotes both sides in USDT


def test_anomalies_carry_their_formula(client):
    body = client.get("/anomalies").json()
    assert "|z| >= 4" in body["formula"]
    assert "samples >= 30" in body["formula"]
    assert body["anomalies"][0]["return"] == -0.002
    assert body["anomalies"][0]["z_score"] == -9.5


def test_symbols_and_trades_shapes(client):
    assert client.get("/symbols").json()[0]["symbol"] == "BTC-USDT"
    trade = client.get("/trades/recent", params=OK_CANDLES).json()["trades"][0]
    assert trade == {
        "trade_id": "7", "price": 1.5, "qty": 2.0, "side": "buy", "event_time": T0,
        "ingest_time": T0 + 60, "inserted_at": T0 + 700,
    }  # fmt: skip


def test_pipeline_metrics(client):
    body = client.get("/pipeline/metrics").json()
    assert body["throughput"] == {
        "events_per_second": 200.0, "events_per_second_5m": 200.0, "trades_5m": 60_000,
    }  # fmt: skip
    assert body["latency_ms"]["end_to_end"] == {"p50": 650.0, "p99": 1900.0}
    assert body["latency_ms"]["collector_to_clickhouse"] == {"p50": 400.0, "p99": 1100.0}
    assert "inserted_at - event_time" in body["latency_ms"]["definition"]
    assert body["consumer_lag"] == {
        "flink_pending_records": 3, "flink_committed_lag": 1500, "clickhouse_lag": 12,
    }  # fmt: skip
    assert body["flink"]["watermark_delay_ms"] == 2600
    assert body["flink"]["partition_watermarks"] == {"0": T0, "2": T0 + 5}
    assert body["collector"][0]["reconnects_total"] == 1
    assert body["late_trades_5m"] == 4
    assert body["by_exchange"][0]["exchange"] == "binance"


def test_pipeline_metrics_are_computed_once_for_concurrent_dashboards(client, db):
    for _ in range(5):
        assert client.get("/pipeline/metrics").status_code == 200
    assert [name for name, _ in db.calls].count("pipeline_stats") == 1


def test_ttl_cache_recomputes_after_expiry():
    clock = {"now": 0.0}
    cache = TtlCache(2.0, clock=lambda: clock["now"])
    values = iter(range(10))
    assert cache.get(lambda: next(values)) == 0
    clock["now"] = 1.9
    assert cache.get(lambda: next(values)) == 0
    clock["now"] = 2.0
    assert cache.get(lambda: next(values)) == 1


# Limits and failure modes -----------------------------------------------------------------------


def test_rate_limit_returns_429_with_retry_after(db):
    client = make_client(db, rate_limit_per_minute=3)
    codes = [client.get("/symbols").status_code for _ in range(5)]
    assert codes == [200, 200, 200, 429, 429]
    limited = client.get("/symbols")
    assert limited.json() == {"detail": "rate limit exceeded"}
    assert 1 <= int(limited.headers["Retry-After"]) <= 61
    # Rejected requests never reach the database, and the health probe is exempt.
    assert [name for name, _ in db.calls] == ["symbols"] * 3
    assert client.get("/health").status_code == 200


def test_cors_allows_only_the_configured_origin(client):
    allowed = client.get("/symbols", headers={"Origin": "https://riptide.example"})
    assert allowed.headers["access-control-allow-origin"] == "https://riptide.example"
    other = client.get("/symbols", headers={"Origin": "https://evil.example"})
    assert "access-control-allow-origin" not in other.headers
    preflight = client.options(
        "/symbols",
        headers={"Origin": "https://evil.example", "Access-Control-Request-Method": "GET"},
    )
    assert preflight.status_code == 400


def test_storage_failure_is_a_503_without_details(db):
    app = create_app(GatewayConfig(), db=db, flink=FakeFlink(), kafka=FakeKafka())
    client = TestClient(app, raise_server_exceptions=False)
    db.fail = True  # every call now raises ConnectionError("clickhouse is down")
    health = client.get("/health")
    assert health.status_code == 503
    assert health.json() == {"status": "degraded", "clickhouse": False}
    for path, params in [
        ("/symbols", {}),
        ("/candles", OK_CANDLES),
        ("/trades/recent", OK_CANDLES),
        ("/spread", {"base": "BTC"}),
        ("/anomalies", {}),
        ("/pipeline/metrics", {}),
    ]:
        response = client.get(path, params=params)
        assert response.status_code == 503, path
        assert response.json() == {"detail": "storage unavailable"}
    # The API recovers by itself once storage is back.
    db.fail = False
    assert client.get("/symbols").status_code == 200


def test_health(client):
    assert client.get("/health").json() == {"status": "ok", "clickhouse": True}


# Sliding window limiter -------------------------------------------------------------------------


def test_limiter_window_slides():
    clock = {"now": 0.0}
    limiter = SlidingWindowLimiter(2, window_s=10, clock=lambda: clock["now"])
    assert limiter.check("a") == 0
    clock["now"] = 4.0
    assert limiter.check("a") == 0
    assert limiter.check("a") == pytest.approx(6.0)  # the first hit expires at t=10
    assert limiter.check("b") == 0  # clients are independent
    clock["now"] = 10.0
    assert limiter.check("a") == 0
    assert limiter.check("a") == pytest.approx(4.0)


def test_limiter_memory_is_bounded():
    clock = {"now": 0.0}
    limiter = SlidingWindowLimiter(5, window_s=10, max_clients=100, clock=lambda: clock["now"])
    for i in range(1000):
        clock["now"] += 0.001
        assert limiter.check(f"client-{i}") == 0
    assert len(limiter._hits) <= 100


def test_limiter_rejects_nonsense_configuration():
    with pytest.raises(ValueError, match="positive"):
        SlidingWindowLimiter(0)


# Server sent events -----------------------------------------------------------------------------


def test_sse_frame_format():
    assert sse("candle", {"a": 1}) == b'event: candle\ndata: {"a":1}\n\n'


def test_broadcaster_poll_returns_candles_then_trades_and_advances_its_cursor(db):
    broadcaster = Broadcaster(db, poll_s=1.0)
    events = broadcaster.poll_once()
    assert [name for name, _ in events] == ["candle", "candle", "trade"]
    first = events[0][1]
    assert first["interval"] == "1s"
    assert first["closed"] is True
    assert "inserted_at" not in first
    since = db.calls[0][1][1]
    assert db.calls == [
        ("candles_since", ("1s", since)),
        ("candles_since", ("1m", since)),
        ("trades_since", (since, 5)),
    ]
    # The next poll starts after the newest row already sent: nothing is sent twice. Each
    # source has its own cursor, so a table that had nothing new is read from the same point.
    broadcaster.poll_once()
    assert db.calls[3:] == [
        ("candles_since", ("1s", since + 900)),
        ("candles_since", ("1m", since)),
        ("trades_since", (since + 950, 5)),
    ]


def test_subscriber_filter_and_overflow():
    everything = Subscriber(None, None)
    one_market = Subscriber("binance", "BTC-USDT")
    row = {"exchange": "coinbase", "symbol": "BTC-USD"}
    assert everything.wants(row)
    assert not one_market.wants(row)
    assert one_market.wants({"exchange": "binance", "symbol": "BTC-USDT"})
    for i in range(QUEUE_SIZE + 10):
        everything.offer(str(i).encode())
    assert everything.queue.qsize() == QUEUE_SIZE
    assert everything.dropped == 10
    assert everything.queue.get_nowait() == b"10"  # the oldest messages were dropped


def test_subscription_greets_then_delivers_and_unsubscribes(db):
    async def scenario() -> list[bytes]:
        broadcaster = Broadcaster(db, poll_s=0.01)
        broadcaster.start()
        received: list[bytes] = []
        stream = broadcaster.subscribe("binance", "BTC-USDT")
        async for chunk in stream:
            received.append(chunk)
            if len(received) == 4:
                break
        assert broadcaster.subscribers == 1
        await stream.aclose()
        assert broadcaster.subscribers == 0
        await broadcaster.stop()
        return received

    received = asyncio.run(scenario())
    assert received[0] == b"retry: 3000\n\n"
    assert received[1].startswith(b"event: hello\n")
    assert received[2].startswith(b"event: candle\n")
    assert b'"exchange":"binance"' in received[2]
    # The coinbase candle of the same poll was filtered out: next comes the binance trade.
    assert received[3].startswith(b"event: trade\n")
