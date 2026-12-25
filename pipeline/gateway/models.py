"""Response shapes. These are the contract the dashboard is built against (docs/API.md)."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

Exchange = Literal["binance", "coinbase"]
Interval = Literal["1s", "1m"]


class Health(BaseModel):
    status: Literal["ok", "degraded"]
    clickhouse: bool


class Market(BaseModel):
    exchange: str
    symbol: str = Field(description="Canonical BASE-QUOTE, for example BTC-USDT.")
    base: str
    quote: str
    last_price: float = Field(description="Close of the most recent closed 1 min candle.")
    last_candle_time: int = Field(description="Start of that candle, epoch milliseconds.")
    trades: int = Field(description="Trades in the stored 1 min candles.")


class Candle(BaseModel):
    time: int = Field(description="Window start, epoch milliseconds, aligned to the interval.")
    open: float
    high: float
    low: float
    close: float
    volume: float = Field(description="Base units.")
    quote_volume: float
    trade_count: int
    vwap: float
    buy_volume: float = Field(description="Volume whose taker bought.")
    sell_volume: float
    closed: bool = Field(
        description="False for a 1 min candle still being built from 1 s candles: it will change."
    )


class Candles(BaseModel):
    exchange: str
    symbol: str
    interval: Interval
    candles: list[Candle] = Field(description="Oldest first.")


class TradeOut(BaseModel):
    trade_id: str
    price: float
    qty: float
    side: Literal["buy", "sell"] = Field(description="Taker side.")
    event_time: int = Field(description="Exchange timestamp, epoch milliseconds.")
    ingest_time: int = Field(description="Collector receive time.")
    inserted_at: int = Field(description="When the row became queryable in ClickHouse.")


class Trades(BaseModel):
    exchange: str
    symbol: str
    trades: list[TradeOut] = Field(description="Newest first.")


class SpreadPoint(BaseModel):
    time: int = Field(description="Start of the second, epoch milliseconds.")
    exchange_a: str
    symbol_a: str
    price_a: float = Field(description="1 s VWAP on exchange a.")
    exchange_b: str
    symbol_b: str
    price_b: float = Field(description="1 s VWAP on exchange b.")
    gap: float = Field(description="price_b - price_a, quotes not converted.")
    gap_bps: float = Field(description="(price_b / price_a - 1) * 10000.")


class Spread(BaseModel):
    base: str
    includes_stablecoin_basis: bool = Field(
        description="True when the two quotes differ (USDT against USD): the gap then contains "
        "the price of the stablecoin. It is a cross quote premium, not an arbitrage signal."
    )
    points: list[SpreadPoint] = Field(description="Oldest first. Only seconds where both traded.")


class Anomaly(BaseModel):
    exchange: str
    symbol: str
    time: int = Field(description="Start of the 1 s candle, epoch milliseconds.")
    close: float
    return_: float = Field(alias="return", description="ln(close / previous close).")
    z_score: float
    mean: float
    stddev: float
    samples: int
    detected_at: int = Field(description="When the row reached ClickHouse.")

    model_config = {"populate_by_name": True}


class Anomalies(BaseModel):
    formula: str
    anomalies: list[Anomaly] = Field(description="Newest first.")


class Quantiles(BaseModel):
    p50: float | None
    p99: float | None


class ExchangeMetrics(BaseModel):
    exchange: str
    events_per_second: float
    trades_5m: int
    end_to_end: Quantiles
    exchange_to_collector: Quantiles
    collector_to_clickhouse: Quantiles
    last_event_time: int | None


class Throughput(BaseModel):
    events_per_second: float = Field(
        description="Trades inserted during the last 60 s, per second."
    )
    events_per_second_5m: float
    trades_5m: int


class Latency(BaseModel):
    definition: str
    samples: int
    end_to_end: Quantiles
    exchange_to_collector: Quantiles
    collector_to_clickhouse: Quantiles


class ConsumerLag(BaseModel):
    flink_pending_records: int | None = Field(
        description="Records Flink has not read yet, as reported by its Kafka source."
    )
    flink_committed_lag: int | None = Field(
        description="Log end minus offsets committed by Flink. Flink commits at checkpoints "
        "(every 10 s), so this is an upper bound."
    )
    clickhouse_lag: int | None = Field(
        description="Log end minus offsets committed by the ClickHouse consumer of raw trades."
    )


class FlinkStatus(BaseModel):
    job_state: str | None
    job_id: str | None
    uptime_ms: int | None
    watermark: int | None = Field(description="Event time watermark, epoch milliseconds.")
    watermark_delay_ms: int | None = Field(description="Wall clock now minus the watermark.")
    partition_watermarks: dict[str, int] = Field(
        description="Watermark per partition of trades.raw.v1 (0: binance, 1: coinbase)."
    )
    source_pending_records: int | None
    checkpoints_completed: int | None
    checkpoints_failed: int | None
    last_checkpoint_duration_ms: int | None
    last_checkpoint_size_bytes: int | None


class CollectorStatus(BaseModel):
    exchange: str
    reported_at: int
    connected: bool
    frames_total: int
    trades_total: int
    reconnects_total: int
    gaps_total: int
    missed_trades_total: int
    duplicates_total: int
    parse_errors_total: int
    produce_errors_total: int


class PipelineMetrics(BaseModel):
    generated_at: int
    window_seconds: int
    throughput: Throughput
    latency_ms: Latency
    by_exchange: list[ExchangeMetrics]
    consumer_lag: ConsumerLag
    flink: FlinkStatus
    collector: list[CollectorStatus]
    late_trades_5m: int
    freshness_ms: int | None = Field(
        description="Wall clock now minus the newest insertion: how stale the store is."
    )
