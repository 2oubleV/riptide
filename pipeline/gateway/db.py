"""Every query the gateway can run. Read only, parameterised, bounded.

No SQL is ever built from request input: values travel as ClickHouse server side parameters
(`{name:Type}`), table names come from a fixed mapping, and every query has a LIMIT that the
API layer has already capped. The account used is read only on the server side as well.
"""

from __future__ import annotations

from typing import Any, Protocol

import clickhouse_connect

from pipeline.gateway.config import GatewayConfig

CANDLE_TABLES = {"1s": "candles_1s", "1m": "candles_1m"}
INTERVAL_MS = {"1s": 1_000, "1m": 60_000}
FAR_FUTURE_MS = 4_102_444_800_000  # 2100-01-01
# The stream reads rows by insertion time. A block gets its `inserted_at` a moment before it
# becomes visible, so the stream only reads rows older than this: otherwise a block could
# appear behind a cursor that has already moved past it, and never be sent.
STREAM_SETTLE_MS = 300

_CANDLE_FIELDS = (
    "time", "open", "high", "low", "close", "volume", "quote_volume", "trade_count", "vwap",
    "buy_volume", "sell_volume",
)  # fmt: skip
_CANDLE_SELECT = (
    "toUnixTimestamp64Milli(window_start) AS time, open, high, low, close, volume, quote_volume, "
    "trade_count, vwap, buy_volume, sell_volume"
)
_STATS_SELECT = """
    count(),
    countIf(inserted_at > now64(3) - INTERVAL 60 SECOND),
    quantilesExact(0.5, 0.99)(dateDiff('millisecond', event_time, inserted_at)),
    quantilesExact(0.5, 0.99)(dateDiff('millisecond', event_time, ingest_time)),
    quantilesExact(0.5, 0.99)(dateDiff('millisecond', ingest_time, inserted_at)),
    toUnixTimestamp64Milli(max(event_time)),
    toUnixTimestamp64Milli(max(inserted_at))
"""
_STATS_FIELDS = (
    "trades_5m", "trades_1m", "end_to_end_ms", "exchange_to_collector_ms",
    "collector_to_clickhouse_ms", "last_event_time", "last_inserted_at",
)  # fmt: skip


class Database(Protocol):
    """What the API needs from storage. The tests substitute an in memory fake."""

    def ping(self) -> bool: ...
    def symbols(self) -> list[dict[str, Any]]: ...
    def candles(
        self,
        exchange: str,
        symbol: str,
        interval: str,
        start: int | None,
        end: int | None,
        limit: int,
    ) -> list[dict[str, Any]]: ...
    def open_candles(self, exchange: str, symbol: str, since: int) -> list[dict[str, Any]]: ...
    def recent_trades(self, exchange: str, symbol: str, limit: int) -> list[dict[str, Any]]: ...
    def spread(
        self, base: str, start: int | None, end: int | None, limit: int
    ) -> list[dict[str, Any]]: ...
    def anomalies(self, limit: int) -> list[dict[str, Any]]: ...
    def pipeline_stats(self) -> dict[str, Any]: ...
    def collector_status(self) -> list[dict[str, Any]]: ...
    def candles_since(self, interval: str, inserted_after: int) -> list[dict[str, Any]]: ...
    def trades_since(self, inserted_after: int, per_market: int) -> list[dict[str, Any]]: ...


def _dicts(names: tuple[str, ...], rows: list[tuple[Any, ...]]) -> list[dict[str, Any]]:
    return [dict(zip(names, row, strict=True)) for row in rows]


class ClickHouseDatabase:
    def __init__(self, config: GatewayConfig) -> None:
        # No session id: the client is then safe to share between worker threads.
        self._client = clickhouse_connect.get_client(
            host=config.clickhouse_host,
            port=config.clickhouse_port,
            username=config.clickhouse_user,
            password=config.clickhouse_password,
            database=config.clickhouse_database,
            autogenerate_session_id=False,
            connect_timeout=5,
            send_receive_timeout=15,
        )

    def _rows(self, sql: str, parameters: dict[str, Any] | None = None) -> list[tuple[Any, ...]]:
        return [tuple(row) for row in self._client.query(sql, parameters=parameters).result_rows]

    def ping(self) -> bool:
        return bool(self._client.ping())

    def symbols(self) -> list[dict[str, Any]]:
        rows = self._rows(
            """
            SELECT toString(exchange), toString(symbol),
                   splitByChar('-', toString(symbol))[1], splitByChar('-', toString(symbol))[2],
                   toUnixTimestamp64Milli(max(window_start)), argMax(close, window_start),
                   sum(trade_count)
            FROM candles_1m FINAL
            GROUP BY exchange, symbol
            ORDER BY exchange, symbol
            """
        )
        names = ("exchange", "symbol", "base", "quote", "last_candle_time", "last_price", "trades")
        return _dicts(names, rows)

    def candles(
        self,
        exchange: str,
        symbol: str,
        interval: str,
        start: int | None,
        end: int | None,
        limit: int,
    ) -> list[dict[str, Any]]:
        """The newest `limit` candles in [start, end), oldest first."""
        table = CANDLE_TABLES[interval]  # KeyError on anything not whitelisted
        rows = self._rows(
            f"""
            SELECT {_CANDLE_SELECT}
            FROM {table} FINAL
            WHERE exchange = {{exchange:String}} AND symbol = {{symbol:String}}
              AND window_start >= fromUnixTimestamp64Milli({{start:Int64}})
              AND window_start < fromUnixTimestamp64Milli({{end:Int64}})
            ORDER BY window_start DESC
            LIMIT {{limit:UInt32}}
            """,  # noqa: S608 - table comes from CANDLE_TABLES, values are bound parameters
            {
                "exchange": exchange,
                "symbol": symbol,
                "start": 0 if start is None else start,
                "end": FAR_FUTURE_MS if end is None else end,
                "limit": limit,
            },
        )
        return _dicts(_CANDLE_FIELDS, rows[::-1])

    def open_candles(self, exchange: str, symbol: str, since: int) -> list[dict[str, Any]]:
        """1 min candles still being built, assembled from the 1 s candles already emitted.

        At most the 5 newest minutes at or after `since`, oldest first.
        """
        rows = self._rows(
            """
            SELECT toInt64(toUnixTimestamp(toStartOfMinute(window_start))) * 1000 AS minute,
                   argMin(open, window_start), max(high), min(low), argMax(close, window_start),
                   sum(volume), sum(quote_volume), sum(trade_count),
                   sum(quote_volume) / sum(volume), sum(buy_volume), sum(sell_volume)
            FROM candles_1s FINAL
            WHERE exchange = {exchange:String} AND symbol = {symbol:String}
              AND window_start >= fromUnixTimestamp64Milli({since:Int64})
            GROUP BY minute
            ORDER BY minute DESC
            LIMIT 5
            """,
            {"exchange": exchange, "symbol": symbol, "since": since},
        )
        return _dicts(_CANDLE_FIELDS, rows[::-1])

    def recent_trades(self, exchange: str, symbol: str, limit: int) -> list[dict[str, Any]]:
        rows = self._rows(
            """
            SELECT trade_id, price, qty, toString(side), toUnixTimestamp64Milli(event_time),
                   toUnixTimestamp64Milli(ingest_time), toUnixTimestamp64Milli(inserted_at)
            FROM trades
            WHERE exchange = {exchange:String} AND symbol = {symbol:String}
            ORDER BY event_time DESC, trade_id DESC
            LIMIT 1 BY trade_id
            LIMIT {limit:UInt32}
            """,
            {"exchange": exchange, "symbol": symbol, "limit": limit},
        )
        names = ("trade_id", "price", "qty", "side", "event_time", "ingest_time", "inserted_at")
        return _dicts(names, rows)

    def spread(
        self, base: str, start: int | None, end: int | None, limit: int
    ) -> list[dict[str, Any]]:
        """The newest `limit` points in [start, end), oldest first."""
        rows = self._rows(
            """
            SELECT toUnixTimestamp64Milli(window_start), toString(exchange_a), toString(symbol_a),
                   price_a, toString(exchange_b), toString(symbol_b), price_b, gap, gap_bps
            FROM spread_1s FINAL
            WHERE base = {base:String}
              AND window_start >= fromUnixTimestamp64Milli({start:Int64})
              AND window_start < fromUnixTimestamp64Milli({end:Int64})
            ORDER BY window_start DESC
            LIMIT {limit:UInt32}
            """,
            {
                "base": base,
                "start": 0 if start is None else start,
                "end": FAR_FUTURE_MS if end is None else end,
                "limit": limit,
            },
        )
        names = (
            "time", "exchange_a", "symbol_a", "price_a", "exchange_b", "symbol_b", "price_b",
            "gap", "gap_bps",
        )  # fmt: skip
        return _dicts(names, rows[::-1])

    def anomalies(self, limit: int) -> list[dict[str, Any]]:
        rows = self._rows(
            """
            SELECT toString(exchange), toString(symbol), toUnixTimestamp64Milli(window_start),
                   close, ret, z_score, mean, stddev, samples,
                   toUnixTimestamp64Milli(inserted_at)
            FROM anomalies FINAL
            ORDER BY window_start DESC, exchange, symbol
            LIMIT {limit:UInt32}
            """,
            {"limit": limit},
        )
        names = (
            "exchange", "symbol", "time", "close", "return", "z_score", "mean", "stddev",
            "samples", "detected_at",
        )  # fmt: skip
        return _dicts(names, rows)

    def pipeline_stats(self) -> dict[str, Any]:
        """Throughput and latency of the trades inserted during the last 5 minutes.

        Latency is `inserted_at - event_time` per trade: exchange clock to queryable row. It is
        split into the part before the collector (`ingest_time - event_time`: network, exchange
        batching, and any clock offset between the exchange and this host) and the part the
        pipeline is responsible for (`inserted_at - ingest_time`).
        """
        recent = "FROM trades WHERE inserted_at > now64(3) - INTERVAL 300 SECOND"
        by_exchange = self._rows(
            f"SELECT toString(exchange), {_STATS_SELECT} {recent} "
            "GROUP BY exchange ORDER BY exchange"
        )
        total = self._rows(f"SELECT {_STATS_SELECT} {recent}")[0]
        late = self._rows(
            "SELECT count() FROM trades_late WHERE inserted_at > now64(3) - INTERVAL 300 SECOND"
        )
        return {
            "by_exchange": _dicts(("exchange", *_STATS_FIELDS), by_exchange),
            "total": dict(zip(_STATS_FIELDS, total, strict=True)),
            "late_trades_5m": int(late[0][0]),
        }

    def collector_status(self) -> list[dict[str, Any]]:
        rows = self._rows(
            """
            SELECT toString(exchange), toUnixTimestamp64Milli(max(ts)), argMax(connected, ts),
                   argMax(frames_total, ts), argMax(trades_total, ts), argMax(reconnects_total, ts),
                   argMax(gaps_total, ts), argMax(missed_trades_total, ts),
                   argMax(duplicates_total, ts), argMax(parse_errors_total, ts),
                   argMax(produce_errors_total, ts)
            FROM collector_status
            WHERE ts > now64(3) - INTERVAL 1 DAY
            GROUP BY exchange
            ORDER BY exchange
            """
        )
        names = (
            "exchange", "reported_at", "connected", "frames_total", "trades_total",
            "reconnects_total", "gaps_total", "missed_trades_total", "duplicates_total",
            "parse_errors_total", "produce_errors_total",
        )  # fmt: skip
        return _dicts(names, rows)

    def candles_since(self, interval: str, inserted_after: int) -> list[dict[str, Any]]:
        table = CANDLE_TABLES[interval]
        rows = self._rows(
            f"""
            SELECT toString(exchange), toString(symbol), toUnixTimestamp64Milli(inserted_at),
                   {_CANDLE_SELECT}
            FROM {table}
            WHERE inserted_at > fromUnixTimestamp64Milli({{after:Int64}})
              AND inserted_at <= now64(3) - INTERVAL {{settle:UInt32}} MILLISECOND
            ORDER BY inserted_at, window_start
            LIMIT 2000
            """,  # noqa: S608 - table comes from CANDLE_TABLES, the values are bound parameters
            {"after": inserted_after, "settle": STREAM_SETTLE_MS},
        )
        return _dicts(("exchange", "symbol", "inserted_at", *_CANDLE_FIELDS), rows)

    def trades_since(self, inserted_after: int, per_market: int) -> list[dict[str, Any]]:
        """A sample of the tape: the newest `per_market` trades of each market since a time."""
        rows = self._rows(
            """
            SELECT toString(exchange), toString(symbol), trade_id, price, qty, toString(side),
                   toUnixTimestamp64Milli(event_time), toUnixTimestamp64Milli(inserted_at)
            FROM trades
            WHERE inserted_at > fromUnixTimestamp64Milli({after:Int64})
              AND inserted_at <= now64(3) - INTERVAL {settle:UInt32} MILLISECOND
            ORDER BY event_time DESC, toUInt64OrZero(trade_id) DESC
            LIMIT {per_market:UInt32} BY exchange, symbol
            LIMIT 500
            """,
            {"after": inserted_after, "per_market": per_market, "settle": STREAM_SETTLE_MS},
        )
        names = (
            "exchange", "symbol", "trade_id", "price", "qty", "side", "event_time", "inserted_at",
        )  # fmt: skip
        return _dicts(names, rows[::-1])
