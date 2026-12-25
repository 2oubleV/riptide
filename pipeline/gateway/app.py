"""Riptide gateway: a read only HTTP API over ClickHouse, plus a live SSE stream.

Hardening, in one place:
- GET only; every query is parameterised and bounded (see db.py), with a read only account
- parameters are validated and whitelisted before anything reaches the database
- CORS restricted to the configured origin(s)
- a sliding window rate limit per client address, and a cap on concurrent streams
- storage errors are reported as 503 without leaking details
"""

import logging
import threading
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Annotated, Any

from clickhouse_connect.driver.exceptions import ClickHouseError
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse

from pipeline.core.reference import (
    ANOMALY_LOOKBACK_MS,
    ANOMALY_MIN_ABS_RETURN,
    ANOMALY_MIN_SAMPLES,
    ANOMALY_Z_THRESHOLD,
)
from pipeline.core.topics import CLICKHOUSE_TRADES_GROUP, FLINK_GROUP
from pipeline.gateway import models
from pipeline.gateway.config import GatewayConfig
from pipeline.gateway.db import INTERVAL_MS, ClickHouseDatabase, Database
from pipeline.gateway.probes import FlinkProbe, KafkaLagProbe
from pipeline.gateway.ratelimit import SlidingWindowLimiter
from pipeline.gateway.stream import Broadcaster

log = logging.getLogger("riptide.gateway")

MAX_TIME_MS = 4_102_444_800_000  # 2100-01-01, keeps timestamps inside DateTime64 range
SYMBOL_PATTERN = r"^[A-Z0-9]{2,10}-[A-Z0-9]{2,10}$"
BASE_PATTERN = r"^[A-Z0-9]{2,10}$"
CANDLE_LIMIT_MAX = 1000
TRADE_LIMIT_MAX = 500
SPREAD_LIMIT_MAX = 3600
ANOMALY_LIMIT_MAX = 500

ANOMALY_FORMULA = (
    "r = ln(close / previous close) between consecutive non empty 1 s candles of a market; "
    "z = (r - mean) / stddev over the returns of the previous "
    f"{ANOMALY_LOOKBACK_MS // 60_000} min, r excluded, sample stddev; "
    f"flagged when samples >= {ANOMALY_MIN_SAMPLES}, |z| >= {ANOMALY_Z_THRESHOLD:g} "
    f"and |r| >= {ANOMALY_MIN_ABS_RETURN:g}"
)
LATENCY_DEFINITION = (
    "per trade, over the trades inserted during the window. end_to_end = inserted_at - "
    "event_time (exchange timestamp to queryable row in ClickHouse). It is the sum of "
    "exchange_to_collector = ingest_time - event_time (network, exchange side batching, and "
    "any offset between the exchange clock and this host) and collector_to_clickhouse = "
    "inserted_at - ingest_time (Redpanda, then the ClickHouse Kafka consumer flush)."
)

TimeMs = Annotated[int | None, Query(ge=0, le=MAX_TIME_MS, description="Epoch milliseconds.")]


class LazyDatabase:
    """Connects on first use and reconnects after a failure, so start order does not matter."""

    def __init__(self, factory: Callable[[], Database]) -> None:
        self._factory = factory
        self._db: Database | None = None
        self._lock = threading.Lock()

    def get(self) -> Database:
        with self._lock:
            if self._db is None:
                self._db = self._factory()
            return self._db

    def reset(self) -> None:
        with self._lock:
            self._db = None


class TtlCache:
    """Compute at most once per `ttl_s`, even with many concurrent callers."""

    def __init__(self, ttl_s: float, clock: Callable[[], float] = time.monotonic) -> None:
        self._ttl = ttl_s
        self._clock = clock
        self._lock = threading.Lock()
        self._value: Any = None
        self._at: float | None = None

    def get(self, compute: Callable[[], Any]) -> Any:
        with self._lock:
            now = self._clock()
            if self._at is None or now - self._at >= self._ttl:
                self._value = compute()
                self._at = self._clock()
            return self._value


def _quantiles(pair: Any) -> dict[str, float | None]:
    try:
        p50, p99 = pair
    except (TypeError, ValueError):
        return {"p50": None, "p99": None}
    return {"p50": float(p50), "p99": float(p99)}


def build_metrics(db: Database, flink: Any, kafka: Any) -> dict[str, Any]:
    now_ms = time.time_ns() // 1_000_000
    stats = db.pipeline_stats()
    total = stats["total"]
    samples = int(total["trades_5m"])
    flink_status = flink.read()
    lag = kafka.read()
    last_inserted = total["last_inserted_at"] if samples else None
    return {
        "generated_at": now_ms,
        "window_seconds": 300,
        "throughput": {
            "events_per_second": round(total["trades_1m"] / 60, 2),
            "events_per_second_5m": round(samples / 300, 2),
            "trades_5m": samples,
        },
        "latency_ms": {
            "definition": LATENCY_DEFINITION,
            "samples": samples,
            "end_to_end": _quantiles(total["end_to_end_ms"] if samples else None),
            "exchange_to_collector": _quantiles(
                total["exchange_to_collector_ms"] if samples else None
            ),
            "collector_to_clickhouse": _quantiles(
                total["collector_to_clickhouse_ms"] if samples else None
            ),
        },
        "by_exchange": [
            {
                "exchange": row["exchange"],
                "events_per_second": round(row["trades_1m"] / 60, 2),
                "trades_5m": row["trades_5m"],
                "end_to_end": _quantiles(row["end_to_end_ms"]),
                "exchange_to_collector": _quantiles(row["exchange_to_collector_ms"]),
                "collector_to_clickhouse": _quantiles(row["collector_to_clickhouse_ms"]),
                "last_event_time": row["last_event_time"],
            }
            for row in stats["by_exchange"]
        ],
        "consumer_lag": {
            "flink_pending_records": flink_status["source_pending_records"],
            "flink_committed_lag": lag.get(FLINK_GROUP),
            "clickhouse_lag": lag.get(CLICKHOUSE_TRADES_GROUP),
        },
        "flink": flink_status,
        "collector": db.collector_status(),
        "late_trades_5m": stats["late_trades_5m"],
        "freshness_ms": None if last_inserted is None else max(now_ms - last_inserted, 0),
    }


def create_app(
    config: GatewayConfig | None = None,
    db: Database | None = None,
    flink: Any | None = None,
    kafka: Any | None = None,
) -> FastAPI:
    config = config or GatewayConfig()
    database = LazyDatabase(
        (lambda: db) if db is not None else (lambda: ClickHouseDatabase(config))
    )
    limiter = SlidingWindowLimiter(config.rate_limit_per_minute, 60.0)
    metrics_cache = TtlCache(config.metrics_cache_s)
    streams: dict[str, int] = {}
    probes: dict[str, Any] = {"flink": flink, "kafka": kafka}

    def get_db() -> Database:
        try:
            return database.get()
        except Exception as exc:
            log.warning("clickhouse connection failed: %s: %s", type(exc).__name__, exc)
            raise HTTPException(status_code=503, detail="storage unavailable") from exc

    class _BroadcastSource:
        """Lets the broadcaster reach the database lazily, like every request does."""

        def candles_since(self, interval: str, inserted_after: int) -> list[dict[str, Any]]:
            return database.get().candles_since(interval, inserted_after)

        def trades_since(self, inserted_after: int, per_market: int) -> list[dict[str, Any]]:
            return database.get().trades_since(inserted_after, per_market)

    broadcaster = Broadcaster(_BroadcastSource(), config.stream_poll_s)  # type: ignore[arg-type]

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        broadcaster.start()
        try:
            yield
        finally:
            await broadcaster.stop()

    app = FastAPI(
        title="Riptide gateway",
        version="1.0.0",
        description="Read only API over the Riptide pipeline. Times are epoch milliseconds, UTC.",
        lifespan=lifespan,
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=list(config.cors_origins),
        allow_methods=["GET"],
        allow_headers=["Accept", "Cache-Control", "Last-Event-ID"],
        max_age=600,
    )

    def client_of(request: Request) -> str:
        return request.client.host if request.client else "unknown"

    def rate_limit(request: Request) -> None:
        wait = limiter.check(client_of(request))
        if wait > 0:
            raise HTTPException(
                status_code=429,
                detail="rate limit exceeded",
                headers={"Retry-After": str(int(wait) + 1)},
            )

    async def storage_error(_request: Request, exc: Exception) -> JSONResponse:
        """The cause goes to the log, never to the client."""
        first_line = (str(exc).splitlines() or [""])[0][:300]
        log.warning("storage error: %s: %s", type(exc).__name__, first_line)
        database.reset()
        return JSONResponse(status_code=503, content={"detail": "storage unavailable"})

    # ClickHouseError: the server refused or failed the query. OSError: it could not be reached
    # (ConnectionError and timeouts are subclasses).
    app.add_exception_handler(ClickHouseError, storage_error)
    app.add_exception_handler(OSError, storage_error)

    @app.get("/health", response_model=models.Health, tags=["meta"])
    def health() -> JSONResponse:
        """Liveness and storage reachability. Not rate limited."""
        try:
            reachable = database.get().ping()
        except Exception:
            database.reset()
            reachable = False
        body = {"status": "ok" if reachable else "degraded", "clickhouse": reachable}
        return JSONResponse(status_code=200 if reachable else 503, content=body)

    api = APIRouter(dependencies=[Depends(rate_limit)])

    @api.get("/symbols", response_model=list[models.Market], tags=["market"])
    def symbols(store: Annotated[Database, Depends(get_db)]) -> Any:
        """Markets that have at least one closed 1 min candle."""
        return store.symbols()

    @api.get("/candles", response_model=models.Candles, tags=["market"])
    def candles(
        store: Annotated[Database, Depends(get_db)],
        exchange: models.Exchange,
        symbol: Annotated[str, Query(pattern=SYMBOL_PATTERN)],
        interval: models.Interval = "1m",
        from_: Annotated[int | None, Query(alias="from", ge=0, le=MAX_TIME_MS)] = None,
        to: TimeMs = None,
        limit: Annotated[int, Query(ge=1, le=CANDLE_LIMIT_MAX)] = 300,
    ) -> Any:
        """Candles of one market, oldest first: the newest `limit` in [from, to).

        With `interval=1m` and no `to`, the response ends with the minutes still being built
        (`closed: false`), assembled from the 1 s candles Flink has already emitted.
        """
        if from_ is not None and to is not None and from_ >= to:
            raise HTTPException(status_code=422, detail="'from' must be before 'to'")
        rows = [
            {**row, "closed": True}
            for row in store.candles(exchange, symbol, interval, from_, to, limit)
        ]
        if interval == "1m" and to is None:
            since = rows[-1]["time"] + INTERVAL_MS["1m"] if rows else (from_ or 0)
            rows += [
                {**row, "closed": False} for row in store.open_candles(exchange, symbol, since)
            ]
            rows = rows[-limit:]
        return {"exchange": exchange, "symbol": symbol, "interval": interval, "candles": rows}

    @api.get("/trades/recent", response_model=models.Trades, tags=["market"])
    def recent_trades(
        store: Annotated[Database, Depends(get_db)],
        exchange: models.Exchange,
        symbol: Annotated[str, Query(pattern=SYMBOL_PATTERN)],
        limit: Annotated[int, Query(ge=1, le=TRADE_LIMIT_MAX)] = 50,
    ) -> Any:
        """The newest trades of one market, newest first."""
        trades = store.recent_trades(exchange, symbol, limit)
        return {"exchange": exchange, "symbol": symbol, "trades": trades}

    @api.get("/spread", response_model=models.Spread, tags=["market"])
    def spread(
        store: Annotated[Database, Depends(get_db)],
        base: Annotated[str, Query(pattern=BASE_PATTERN)],
        from_: Annotated[int | None, Query(alias="from", ge=0, le=MAX_TIME_MS)] = None,
        to: TimeMs = None,
        limit: Annotated[int, Query(ge=1, le=SPREAD_LIMIT_MAX)] = 600,
    ) -> Any:
        """Cross exchange gap of one base asset, per second, oldest first."""
        if from_ is not None and to is not None and from_ >= to:
            raise HTTPException(status_code=422, detail="'from' must be before 'to'")
        points = store.spread(base, from_, to, limit)
        differs = any(
            p["symbol_a"].split("-")[-1] != p["symbol_b"].split("-")[-1] for p in points[-1:]
        )
        return {"base": base, "includes_stablecoin_basis": differs, "points": points}

    @api.get("/anomalies", response_model=models.Anomalies, tags=["market"])
    def anomalies(
        store: Annotated[Database, Depends(get_db)],
        limit: Annotated[int, Query(ge=1, le=ANOMALY_LIMIT_MAX)] = 50,
    ) -> Any:
        """The most recent anomaly flags, newest first, with the formula that produced them."""
        return {"formula": ANOMALY_FORMULA, "anomalies": store.anomalies(limit)}

    @api.get("/pipeline/metrics", response_model=models.PipelineMetrics, tags=["pipeline"])
    def pipeline_metrics(store: Annotated[Database, Depends(get_db)]) -> Any:
        """Measured, not claimed: throughput, latency, lag, watermark, collector counters.

        Computed at most once every 2 s and shared between callers.
        """
        if probes["flink"] is None:
            probes["flink"] = FlinkProbe(config.flink_rest_url)
        if probes["kafka"] is None:
            probes["kafka"] = KafkaLagProbe(config.kafka_bootstrap)
        return metrics_cache.get(lambda: build_metrics(store, probes["flink"], probes["kafka"]))

    @api.get("/stream", tags=["market"], response_class=StreamingResponse)
    async def stream(
        request: Request,
        exchange: models.Exchange | None = None,
        symbol: Annotated[str | None, Query(pattern=SYMBOL_PATTERN)] = None,
    ) -> StreamingResponse:
        """Server sent events. `candle`: every new 1 s and 1 min candle. `trade`: a sample of
        the tape (at most 5 trades per market per second). Optional market filter."""
        client = client_of(request)
        if streams.get(client, 0) >= config.max_streams_per_client:
            raise HTTPException(status_code=429, detail="too many streams for this client")
        if sum(streams.values()) >= config.max_streams_total:
            raise HTTPException(status_code=503, detail="too many streams")
        streams[client] = streams.get(client, 0) + 1

        async def events() -> AsyncIterator[bytes]:
            try:
                async for chunk in broadcaster.subscribe(exchange, symbol):
                    yield chunk
            finally:
                streams[client] -= 1
                if streams[client] <= 0:
                    del streams[client]

        headers = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
        return StreamingResponse(events(), media_type="text/event-stream", headers=headers)

    app.include_router(api)
    app.state.broadcaster = broadcaster
    app.state.streams = streams
    return app


app = create_app()
