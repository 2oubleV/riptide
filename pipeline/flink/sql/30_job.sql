-- Riptide Flink SQL, part 4 of 4: one job, five sinks.
-- A single statement set means a single job graph: one Kafka source reader, one checkpoint,
-- and the 1 s candle aggregation computed once and shared by its three consumers.

EXECUTE STATEMENT SET
BEGIN

INSERT INTO sink_candles_1s
SELECT `exchange`, `symbol`, window_start, window_end, `open`, `high`, `low`, `close`,
       `volume`, `quote_volume`, `trade_count`, `vwap`, `buy_volume`, `sell_volume`
FROM candles_1s;

INSERT INTO sink_candles_1m
SELECT `exchange`, `symbol`, window_start, window_end, `open`, `high`, `low`, `close`,
       `volume`, `quote_volume`, `trade_count`, `vwap`, `buy_volume`, `sell_volume`
FROM candles_1m;

INSERT INTO sink_spread_1s
SELECT `base`, `window_start`, `window_end`, `exchange_a`, `symbol_a`, `price_a`, `trades_a`,
       `exchange_b`, `symbol_b`, `price_b`, `trades_b`, `gap`, `gap_bps`
FROM spread_1s;

INSERT INTO sink_anomalies
SELECT `exchange`, `symbol`, window_start, window_end, `close`, `ret`, `z_score`, `mean`,
       `stddev`, `samples`
FROM anomalies;

-- Late trades are kept, not dropped: same predicate as the `trades` view, negated.
INSERT INTO sink_trades_late
SELECT `exchange`, `symbol`, `trade_id`, `price`, `qty`, `side`, `event_time`, `ingest_time`,
       CURRENT_WATERMARK(`event_time`) AS `watermark`
FROM trades_raw
WHERE `exchange` <> 'sentinel'
  AND `event_time` <= CURRENT_WATERMARK(`event_time`);

END;
