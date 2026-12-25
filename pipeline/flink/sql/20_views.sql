-- Riptide Flink SQL, part 3 of 4: the logic, as views.

-- On time trades ---------------------------------------------------------------------------------
-- A trade is late when its event time is at or before the watermark at the moment Flink sees
-- it: the 1 s window it belongs to has already been emitted. Late trades are excluded from
-- every aggregate here, and routed to trades.late.v1 by the job (part 4), so that 1 s and 1 min
-- candles always describe the same set of trades.
--
-- Sentinel records (written by the replayer to push the watermark past the end of a finite
-- capture) advance the watermark in the source and are dropped right here.
CREATE TEMPORARY VIEW trades AS
SELECT
  `exchange`, `symbol`, `base`, `quote`, `trade_id`, `price`, `qty`, `side`, `event_time`,
  -- Sortable key of the trade inside its market: event time, then trade id as a number.
  -- 17 + 20 characters, fixed width, so string order is (event_time, trade_id) order.
  DATE_FORMAT(`event_time`, 'yyyyMMddHHmmssSSS') || LPAD(`trade_id`, 20, '0') AS `order_key`
FROM trades_raw
WHERE `exchange` <> 'sentinel'
  AND (CURRENT_WATERMARK(`event_time`) IS NULL OR `event_time` > CURRENT_WATERMARK(`event_time`));

-- Candles ----------------------------------------------------------------------------------------
-- Tumbling event time windows per (exchange, symbol). A window is emitted once, when the
-- watermark passes its end.
--
-- open and close: Flink SQL has no ARG_MIN / ARG_MAX, and FIRST_VALUE / LAST_VALUE follow arrival
-- order, which is not a property of the data. Instead the price is appended to the fixed width
-- order key, MIN / MAX pick the first / last trade by (event_time, trade_id), and the price is
-- cut back out (position 38 = 17 + 20 + 1). CAST(DOUBLE AS STRING) is the shortest decimal form
-- that round trips, so no precision is lost. The result is independent of arrival order.
CREATE TEMPORARY VIEW candles_1s AS
SELECT
  `exchange`, `symbol`, `base`,
  window_start, window_end, window_time,
  CAST(SUBSTRING(MIN(`order_key` || CAST(`price` AS STRING)) FROM 38) AS DOUBLE) AS `open`,
  MAX(`price`) AS `high`,
  MIN(`price`) AS `low`,
  CAST(SUBSTRING(MAX(`order_key` || CAST(`price` AS STRING)) FROM 38) AS DOUBLE) AS `close`,
  SUM(`qty`) AS `volume`,
  SUM(`price` * `qty`) AS `quote_volume`,
  COUNT(*) AS `trade_count`,
  SUM(`price` * `qty`) / SUM(`qty`) AS `vwap`,
  SUM(CASE WHEN `side` = 'buy' THEN `qty` ELSE 0 END) AS `buy_volume`,
  SUM(CASE WHEN `side` = 'sell' THEN `qty` ELSE 0 END) AS `sell_volume`
FROM TABLE(TUMBLE(TABLE trades, DESCRIPTOR(`event_time`), INTERVAL '1' SECOND))
GROUP BY `exchange`, `symbol`, `base`, window_start, window_end, window_time;

-- Same aggregation over 1 min windows, computed from trades (not from the 1 s candles), so the
-- two outputs are independent and can be checked against each other.
CREATE TEMPORARY VIEW candles_1m AS
SELECT
  `exchange`, `symbol`, `base`,
  window_start, window_end, window_time,
  CAST(SUBSTRING(MIN(`order_key` || CAST(`price` AS STRING)) FROM 38) AS DOUBLE) AS `open`,
  MAX(`price`) AS `high`,
  MIN(`price`) AS `low`,
  CAST(SUBSTRING(MAX(`order_key` || CAST(`price` AS STRING)) FROM 38) AS DOUBLE) AS `close`,
  SUM(`qty`) AS `volume`,
  SUM(`price` * `qty`) AS `quote_volume`,
  COUNT(*) AS `trade_count`,
  SUM(`price` * `qty`) / SUM(`qty`) AS `vwap`,
  SUM(CASE WHEN `side` = 'buy' THEN `qty` ELSE 0 END) AS `buy_volume`,
  SUM(CASE WHEN `side` = 'sell' THEN `qty` ELSE 0 END) AS `sell_volume`
FROM TABLE(TUMBLE(TABLE trades, DESCRIPTOR(`event_time`), INTERVAL '1' MINUTE))
GROUP BY `exchange`, `symbol`, `base`, window_start, window_end, window_time;

-- Cross exchange gap -----------------------------------------------------------------------------
-- Event time interval join of the 1 s candle stream with itself: same base asset, different
-- exchange, same second (the interval is zero wide: `a.window_time = b.window_time`). A row
-- exists only for seconds in which both exchanges traded; nothing is forward filled here.
-- `a` is the exchange that sorts first, so each pair of exchanges appears once.
--
-- Honest naming: with BTC-USDT on one side and BTC-USD on the other, the gap includes the
-- USDT/USD basis. It is a cross quote premium, not an arbitrage signal.
CREATE TEMPORARY VIEW spread_1s AS
SELECT
  a.`base` AS `base`,
  a.window_start AS `window_start`,
  a.window_end AS `window_end`,
  a.`exchange` AS `exchange_a`,
  a.`symbol` AS `symbol_a`,
  a.`vwap` AS `price_a`,
  a.`trade_count` AS `trades_a`,
  b.`exchange` AS `exchange_b`,
  b.`symbol` AS `symbol_b`,
  b.`vwap` AS `price_b`,
  b.`trade_count` AS `trades_b`,
  b.`vwap` - a.`vwap` AS `gap`,
  (b.`vwap` / a.`vwap` - 1) * 10000 AS `gap_bps`
FROM candles_1s AS a
JOIN candles_1s AS b
  ON a.`base` = b.`base`
 AND a.`exchange` < b.`exchange`
 AND a.window_time = b.window_time;

-- Anomalies --------------------------------------------------------------------------------------
-- Signal: z score of the close to close log return between consecutive (non empty) 1 s candles
-- of a market, against the returns of the previous 5 minutes of that market.
--
--   r   = ln(close / previous close)
--   n   = number of returns in the 5 min lookback, current one excluded
--   m   = mean of those n returns
--   sd  = sample standard deviation of those n returns
--   z   = (r - m) / sd
--   flag when n >= 30 and |z| >= 4 and |r| >= 0.0002 (2 basis points)
--
-- An OVER window ends at the current row, so it gives count, sum and sum of squares *including*
-- r. The current return is subtracted back out before computing m and sd, so that a spike does
-- not inflate its own baseline. Divisions are on DOUBLE: a zero denominator gives NaN or
-- Infinity, which fails the comparisons below, instead of raising.
CREATE TEMPORARY VIEW returns_1s AS
SELECT
  `exchange`, `symbol`, window_start, window_end, window_time, `close`,
  LN(`close` / LAG(`close`) OVER (PARTITION BY `exchange`, `symbol` ORDER BY window_time)) AS `ret`
FROM candles_1s;

CREATE TEMPORARY VIEW return_stats_1s AS
SELECT
  `exchange`, `symbol`, window_start, window_end, `close`, `ret`,
  CAST(COUNT(`ret`) OVER w - 1 AS DOUBLE) AS `n`,
  SUM(`ret`) OVER w - `ret` AS `total`,
  SUM(`ret` * `ret`) OVER w - `ret` * `ret` AS `total_sq`
FROM returns_1s
WINDOW w AS (
  PARTITION BY `exchange`, `symbol`
  ORDER BY window_time
  RANGE BETWEEN INTERVAL '5' MINUTE PRECEDING AND CURRENT ROW
);

CREATE TEMPORARY VIEW scored_1s AS
SELECT
  `exchange`, `symbol`, window_start, window_end, `close`, `ret`, `n`, `mean`,
  SQRT((`total_sq` - `n` * `mean` * `mean`) / (`n` - 1)) AS `stddev`
FROM (
  SELECT *, `total` / `n` AS `mean` FROM return_stats_1s WHERE `ret` IS NOT NULL
);

CREATE TEMPORARY VIEW anomalies AS
SELECT
  `exchange`, `symbol`, window_start, window_end, `close`, `ret`,
  (`ret` - `mean`) / `stddev` AS `z_score`,
  `mean`, `stddev`,
  CAST(`n` AS BIGINT) AS `samples`
FROM scored_1s
WHERE `n` >= 30
  AND `stddev` > 0
  AND ABS((`ret` - `mean`) / `stddev`) >= 4
  AND ABS(`ret`) >= 0.0002;
