/**
 * The gateway contract (docs/API.md), validated at the boundary. Unknown fields are
 * ignored, a missing or mistyped field rejects the whole answer: the interface then shows a
 * clear message instead of rendering a number it cannot trust.
 */
import * as z from "zod";

const ms = z.number().int().nonnegative();
const finite = z.number().refine(Number.isFinite, "must be finite");

export const MarketSchema = z.object({
  exchange: z.string(),
  symbol: z.string(),
  base: z.string(),
  quote: z.string(),
  last_price: finite,
  last_candle_time: ms,
  trades: z.number().int().nonnegative(),
});
export const SymbolsSchema = z.array(MarketSchema);

export const CandleSchema = z.object({
  time: ms,
  open: finite,
  high: finite,
  low: finite,
  close: finite,
  volume: finite,
  quote_volume: finite,
  trade_count: z.number().int().nonnegative(),
  vwap: finite,
  buy_volume: finite,
  sell_volume: finite,
  closed: z.boolean(),
});
export const CandlesSchema = z.object({
  exchange: z.string(),
  symbol: z.string(),
  interval: z.enum(["1s", "1m"]),
  candles: z.array(CandleSchema),
});

export const TradeSchema = z.object({
  trade_id: z.string(),
  price: finite,
  qty: finite,
  side: z.enum(["buy", "sell"]),
  event_time: ms,
  /** Absent on the sampled tape of the stream. */
  ingest_time: ms.optional(),
  inserted_at: ms,
});
export const TradesSchema = z.object({
  exchange: z.string(),
  symbol: z.string(),
  trades: z.array(TradeSchema),
});

export const SpreadPointSchema = z.object({
  time: ms,
  exchange_a: z.string(),
  symbol_a: z.string(),
  price_a: finite,
  exchange_b: z.string(),
  symbol_b: z.string(),
  price_b: finite,
  gap: finite,
  gap_bps: finite,
});
export const SpreadSchema = z.object({
  base: z.string(),
  includes_stablecoin_basis: z.boolean(),
  points: z.array(SpreadPointSchema),
});

export const AnomalySchema = z.object({
  exchange: z.string(),
  symbol: z.string(),
  time: ms,
  close: finite,
  return: finite,
  z_score: finite,
  mean: finite,
  stddev: finite,
  samples: z.number().int().nonnegative(),
  detected_at: ms,
});
export const AnomaliesSchema = z.object({
  formula: z.string(),
  anomalies: z.array(AnomalySchema),
});

const QuantilesSchema = z.object({
  p50: z.number().nullable(),
  p99: z.number().nullable(),
});

export const ExchangeMetricsSchema = z.object({
  exchange: z.string(),
  events_per_second: finite,
  trades_5m: z.number().int().nonnegative(),
  end_to_end: QuantilesSchema,
  exchange_to_collector: QuantilesSchema,
  collector_to_clickhouse: QuantilesSchema,
  last_event_time: ms.nullable(),
});

export const CollectorStatusSchema = z.object({
  exchange: z.string(),
  reported_at: ms,
  connected: z.boolean(),
  frames_total: z.number().int().nonnegative(),
  trades_total: z.number().int().nonnegative(),
  reconnects_total: z.number().int().nonnegative(),
  gaps_total: z.number().int().nonnegative(),
  missed_trades_total: z.number().int().nonnegative(),
  duplicates_total: z.number().int().nonnegative(),
  parse_errors_total: z.number().int().nonnegative(),
  produce_errors_total: z.number().int().nonnegative(),
});

export const PipelineMetricsSchema = z.object({
  generated_at: ms,
  window_seconds: z.number().positive(),
  throughput: z.object({
    events_per_second: finite,
    events_per_second_5m: finite,
    trades_5m: z.number().int().nonnegative(),
  }),
  latency_ms: z.object({
    definition: z.string(),
    samples: z.number().int().nonnegative(),
    end_to_end: QuantilesSchema,
    exchange_to_collector: QuantilesSchema,
    collector_to_clickhouse: QuantilesSchema,
  }),
  by_exchange: z.array(ExchangeMetricsSchema),
  consumer_lag: z.object({
    flink_pending_records: z.number().nullable(),
    flink_committed_lag: z.number().nullable(),
    clickhouse_lag: z.number().nullable(),
  }),
  flink: z.object({
    job_state: z.string().nullable(),
    job_id: z.string().nullable(),
    uptime_ms: z.number().nullable(),
    watermark: z.number().nullable(),
    watermark_delay_ms: z.number().nullable(),
    partition_watermarks: z.record(z.string(), z.number()),
    source_pending_records: z.number().nullable(),
    checkpoints_completed: z.number().nullable(),
    checkpoints_failed: z.number().nullable(),
    last_checkpoint_duration_ms: z.number().nullable(),
    last_checkpoint_size_bytes: z.number().nullable(),
  }),
  collector: z.array(CollectorStatusSchema),
  late_trades_5m: z.number().int().nonnegative(),
  freshness_ms: z.number().nullable(),
});

export const HealthSchema = z.object({
  status: z.enum(["ok", "degraded"]),
  clickhouse: z.boolean(),
});

/** `candle` event of GET /stream: a closed candle, with its market and interval. */
export const StreamCandleSchema = CandleSchema.extend({
  interval: z.enum(["1s", "1m"]),
  exchange: z.string(),
  symbol: z.string(),
});

/** `trade` event of GET /stream: one trade of the sampled tape. */
export const StreamTradeSchema = TradeSchema.extend({
  exchange: z.string(),
  symbol: z.string(),
});

/** Manifest written by web/scripts/record-session.mjs next to the recorded answers. */
export const RecordedSessionSchema = z.object({
  kind: z.literal("riptide-recorded-session"),
  version: z.number(),
  recorded_at: ms,
  gateway: z.string(),
  source: z.string(),
  data_from: ms,
  data_to: ms,
  trades: z.number().int().nonnegative(),
  metrics_note: z.string(),
  markets: z.array(z.object({ exchange: z.string(), symbol: z.string() })),
  bases: z.array(z.string()),
});

export const MetricsHistorySchema = z.array(PipelineMetricsSchema);

export type Market = z.infer<typeof MarketSchema>;
export type Candle = z.infer<typeof CandleSchema>;
export type Candles = z.infer<typeof CandlesSchema>;
export type Trade = z.infer<typeof TradeSchema>;
export type SpreadPoint = z.infer<typeof SpreadPointSchema>;
export type Spread = z.infer<typeof SpreadSchema>;
export type Anomaly = z.infer<typeof AnomalySchema>;
export type Anomalies = z.infer<typeof AnomaliesSchema>;
export type PipelineMetrics = z.infer<typeof PipelineMetricsSchema>;
export type ExchangeMetrics = z.infer<typeof ExchangeMetricsSchema>;
export type CollectorStatus = z.infer<typeof CollectorStatusSchema>;
export type StreamCandle = z.infer<typeof StreamCandleSchema>;
export type StreamTrade = z.infer<typeof StreamTradeSchema>;
export type RecordedSession = z.infer<typeof RecordedSessionSchema>;
export type Interval = "1s" | "1m";
