-- Riptide ClickHouse schema.
--
-- Pattern, once per topic:
--   <name>_queue   Kafka engine table: a consumer, not storage. Avro, schema fetched by id from
--                  the registry (AvroConfluent).
--   <name>_mv      materialized view: runs on every consumed block and writes into
--   <name>         the MergeTree table that is actually queried.
--
-- Idempotence. Delivery is at least once on both hops (collector to Redpanda, Flink to
-- Redpanda), and the capture gets replayed in tests. Every table is therefore a
-- ReplacingMergeTree whose sorting key is the natural key of the row: the same trade or the
-- same window written twice is one row after a merge, and one row right away with FINAL.
--
-- TTL. Sized for a 40 GB disk (estimate in docs/DECISIONS.md) and always based on
-- `inserted_at`, the insertion time, never on event time: a capture recorded weeks ago and
-- replayed today must survive the replay.
--
-- Partitions follow event time (one per day), which keeps a duplicate in the same partition as
-- its original, where the merge can remove it.

CREATE DATABASE IF NOT EXISTS riptide;

-- Raw trades -------------------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS riptide.trades_queue
(
    exchange    String,
    symbol      String,
    base        String,
    quote       String,
    trade_id    String,
    price       Float64,
    qty         Float64,
    side        Enum8('buy' = 1, 'sell' = 2),
    event_time  DateTime64(3, 'UTC'),
    ingest_time DateTime64(3, 'UTC')
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'redpanda:9092',
         kafka_topic_list = 'trades.raw.v1',
         kafka_group_name = 'riptide-clickhouse-trades',
         kafka_format = 'AvroConfluent',
         format_avro_schema_registry_url = 'http://redpanda:8081',
         kafka_num_consumers = 1,
         -- A block is written when it is full or this old, whichever comes first. This is the
         -- main term of the end to end latency; smaller means more, smaller parts to merge.
         kafka_flush_interval_ms = 500,
         kafka_poll_timeout_ms = 100,
         kafka_max_block_size = 16384;

CREATE TABLE IF NOT EXISTS riptide.trades
(
    exchange        LowCardinality(String),
    symbol          LowCardinality(String),
    base            LowCardinality(String),
    quote           LowCardinality(String),
    trade_id        String CODEC(ZSTD(1)),
    price           Float64 CODEC(Gorilla, ZSTD(1)),
    qty             Float64 CODEC(ZSTD(1)),
    side            Enum8('buy' = 1, 'sell' = 2),
    event_time      DateTime64(3, 'UTC') CODEC(Delta, ZSTD(1)),
    ingest_time     DateTime64(3, 'UTC') CODEC(Delta, ZSTD(1)),
    -- When the row became queryable. End to end latency = inserted_at - event_time.
    inserted_at     DateTime64(3, 'UTC') DEFAULT now64(3) CODEC(Delta, ZSTD(1)),
    kafka_partition UInt16,
    kafka_offset    UInt64 CODEC(Delta, ZSTD(1)),
    -- The table is sorted by market and event time; pipeline metrics filter on insertion time.
    INDEX idx_inserted_at inserted_at TYPE minmax GRANULARITY 1
)
ENGINE = ReplacingMergeTree(inserted_at)
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (exchange, symbol, event_time, trade_id)
TTL toDateTime(inserted_at) + INTERVAL 7 DAY DELETE;

CREATE MATERIALIZED VIEW IF NOT EXISTS riptide.trades_mv TO riptide.trades AS
SELECT
    exchange, symbol, base, quote, trade_id, price, qty, side, event_time, ingest_time,
    _partition AS kafka_partition,
    _offset AS kafka_offset
FROM riptide.trades_queue
WHERE exchange != 'sentinel';  -- replay control records carry no market data

-- Late trades (routed by Flink, see pipeline/flink/sql/30_job.sql) -------------------------------

CREATE TABLE IF NOT EXISTS riptide.trades_late_queue
(
    exchange    String,
    symbol      String,
    trade_id    String,
    price       Float64,
    qty         Float64,
    side        String,
    event_time  DateTime64(3, 'UTC'),
    ingest_time DateTime64(3, 'UTC'),
    watermark   DateTime64(3, 'UTC')
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'redpanda:9092',
         kafka_topic_list = 'trades.late.v1',
         kafka_group_name = 'riptide-clickhouse-trades-late',
         kafka_format = 'AvroConfluent',
         format_avro_schema_registry_url = 'http://redpanda:8081',
         kafka_num_consumers = 1,
         kafka_flush_interval_ms = 1000,
         kafka_poll_timeout_ms = 200;

CREATE TABLE IF NOT EXISTS riptide.trades_late
(
    exchange    LowCardinality(String),
    symbol      LowCardinality(String),
    trade_id    String,
    price       Float64,
    qty         Float64,
    side        LowCardinality(String),
    event_time  DateTime64(3, 'UTC'),
    ingest_time DateTime64(3, 'UTC'),
    watermark   DateTime64(3, 'UTC'),
    inserted_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(inserted_at)
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (exchange, symbol, event_time, trade_id)
TTL toDateTime(inserted_at) + INTERVAL 7 DAY DELETE;

CREATE MATERIALIZED VIEW IF NOT EXISTS riptide.trades_late_mv TO riptide.trades_late AS
SELECT exchange, symbol, trade_id, price, qty, side, event_time, ingest_time, watermark
FROM riptide.trades_late_queue;

-- Candles ----------------------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS riptide.candles_1s_queue
(
    exchange     String,
    symbol       String,
    window_start DateTime64(3, 'UTC'),
    window_end   DateTime64(3, 'UTC'),
    open         Float64,
    high         Float64,
    low          Float64,
    close        Float64,
    volume       Float64,
    quote_volume Float64,
    trade_count  UInt64,
    vwap         Float64,
    buy_volume   Float64,
    sell_volume  Float64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'redpanda:9092',
         kafka_topic_list = 'candles.1s.v1',
         kafka_group_name = 'riptide-clickhouse-candles-1s',
         kafka_format = 'AvroConfluent',
         format_avro_schema_registry_url = 'http://redpanda:8081',
         kafka_num_consumers = 1,
         kafka_flush_interval_ms = 500,
         kafka_poll_timeout_ms = 100;

CREATE TABLE IF NOT EXISTS riptide.candles_1s
(
    exchange     LowCardinality(String),
    symbol       LowCardinality(String),
    window_start DateTime64(3, 'UTC') CODEC(Delta, ZSTD(1)),
    window_end   DateTime64(3, 'UTC') CODEC(Delta, ZSTD(1)),
    open         Float64 CODEC(Gorilla, ZSTD(1)),
    high         Float64 CODEC(Gorilla, ZSTD(1)),
    low          Float64 CODEC(Gorilla, ZSTD(1)),
    close        Float64 CODEC(Gorilla, ZSTD(1)),
    volume       Float64,
    quote_volume Float64,
    trade_count  UInt64,
    vwap         Float64 CODEC(Gorilla, ZSTD(1)),
    buy_volume   Float64,
    sell_volume  Float64,
    inserted_at  DateTime64(3, 'UTC') DEFAULT now64(3) CODEC(Delta, ZSTD(1))
)
ENGINE = ReplacingMergeTree(inserted_at)
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (exchange, symbol, window_start)
TTL toDateTime(inserted_at) + INTERVAL 2 DAY DELETE;

CREATE MATERIALIZED VIEW IF NOT EXISTS riptide.candles_1s_mv TO riptide.candles_1s AS
SELECT exchange, symbol, window_start, window_end, open, high, low, close, volume, quote_volume,
       trade_count, vwap, buy_volume, sell_volume
FROM riptide.candles_1s_queue;

CREATE TABLE IF NOT EXISTS riptide.candles_1m_queue AS riptide.candles_1s_queue
ENGINE = Kafka
SETTINGS kafka_broker_list = 'redpanda:9092',
         kafka_topic_list = 'candles.1m.v1',
         kafka_group_name = 'riptide-clickhouse-candles-1m',
         kafka_format = 'AvroConfluent',
         format_avro_schema_registry_url = 'http://redpanda:8081',
         kafka_num_consumers = 1,
         kafka_flush_interval_ms = 1000,
         kafka_poll_timeout_ms = 200;

CREATE TABLE IF NOT EXISTS riptide.candles_1m AS riptide.candles_1s
ENGINE = ReplacingMergeTree(inserted_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (exchange, symbol, window_start)
TTL toDateTime(inserted_at) + INTERVAL 1 YEAR DELETE;

CREATE MATERIALIZED VIEW IF NOT EXISTS riptide.candles_1m_mv TO riptide.candles_1m AS
SELECT exchange, symbol, window_start, window_end, open, high, low, close, volume, quote_volume,
       trade_count, vwap, buy_volume, sell_volume
FROM riptide.candles_1m_queue;

-- Cross exchange gap -----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS riptide.spread_1s_queue
(
    base         String,
    window_start DateTime64(3, 'UTC'),
    window_end   DateTime64(3, 'UTC'),
    exchange_a   String,
    symbol_a     String,
    price_a      Float64,
    trades_a     UInt64,
    exchange_b   String,
    symbol_b     String,
    price_b      Float64,
    trades_b     UInt64,
    gap          Float64,
    gap_bps      Float64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'redpanda:9092',
         kafka_topic_list = 'spread.1s.v1',
         kafka_group_name = 'riptide-clickhouse-spread-1s',
         kafka_format = 'AvroConfluent',
         format_avro_schema_registry_url = 'http://redpanda:8081',
         kafka_num_consumers = 1,
         kafka_flush_interval_ms = 1000,
         kafka_poll_timeout_ms = 200;

CREATE TABLE IF NOT EXISTS riptide.spread_1s
(
    base         LowCardinality(String),
    window_start DateTime64(3, 'UTC') CODEC(Delta, ZSTD(1)),
    window_end   DateTime64(3, 'UTC') CODEC(Delta, ZSTD(1)),
    exchange_a   LowCardinality(String),
    symbol_a     LowCardinality(String),
    price_a      Float64 CODEC(Gorilla, ZSTD(1)),
    trades_a     UInt64,
    exchange_b   LowCardinality(String),
    symbol_b     LowCardinality(String),
    price_b      Float64 CODEC(Gorilla, ZSTD(1)),
    trades_b     UInt64,
    gap          Float64,
    gap_bps      Float64,
    inserted_at  DateTime64(3, 'UTC') DEFAULT now64(3) CODEC(Delta, ZSTD(1))
)
ENGINE = ReplacingMergeTree(inserted_at)
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (base, exchange_a, exchange_b, window_start)
TTL toDateTime(inserted_at) + INTERVAL 7 DAY DELETE;

CREATE MATERIALIZED VIEW IF NOT EXISTS riptide.spread_1s_mv TO riptide.spread_1s AS
SELECT base, window_start, window_end, exchange_a, symbol_a, price_a, trades_a,
       exchange_b, symbol_b, price_b, trades_b, gap, gap_bps
FROM riptide.spread_1s_queue;

-- Anomalies --------------------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS riptide.anomalies_queue
(
    exchange     String,
    symbol       String,
    window_start DateTime64(3, 'UTC'),
    window_end   DateTime64(3, 'UTC'),
    close        Float64,
    ret          Float64,
    z_score      Float64,
    mean         Float64,
    stddev       Float64,
    samples      UInt64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'redpanda:9092',
         kafka_topic_list = 'anomalies.v1',
         kafka_group_name = 'riptide-clickhouse-anomalies',
         kafka_format = 'AvroConfluent',
         format_avro_schema_registry_url = 'http://redpanda:8081',
         kafka_num_consumers = 1,
         kafka_flush_interval_ms = 1000,
         kafka_poll_timeout_ms = 200;

CREATE TABLE IF NOT EXISTS riptide.anomalies
(
    exchange     LowCardinality(String),
    symbol       LowCardinality(String),
    window_start DateTime64(3, 'UTC'),
    window_end   DateTime64(3, 'UTC'),
    close        Float64,
    ret          Float64,
    z_score      Float64,
    mean         Float64,
    stddev       Float64,
    samples      UInt64,
    inserted_at  DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(inserted_at)
PARTITION BY toYYYYMM(window_start)
ORDER BY (exchange, symbol, window_start)
TTL toDateTime(inserted_at) + INTERVAL 30 DAY DELETE;

CREATE MATERIALIZED VIEW IF NOT EXISTS riptide.anomalies_mv TO riptide.anomalies AS
SELECT exchange, symbol, window_start, window_end, close, ret, z_score, mean, stddev, samples
FROM riptide.anomalies_queue;

-- Collector status -------------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS riptide.collector_status_queue
(
    exchange             String,
    ts                   DateTime64(3, 'UTC'),
    connected            Bool,
    frames_total         UInt64,
    trades_total         UInt64,
    reconnects_total     UInt64,
    gaps_total           UInt64,
    missed_trades_total  UInt64,
    duplicates_total     UInt64,
    parse_errors_total   UInt64,
    produce_errors_total UInt64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'redpanda:9092',
         kafka_topic_list = 'collector.status.v1',
         kafka_group_name = 'riptide-clickhouse-collector-status',
         kafka_format = 'AvroConfluent',
         format_avro_schema_registry_url = 'http://redpanda:8081',
         kafka_num_consumers = 1,
         kafka_flush_interval_ms = 2000,
         kafka_poll_timeout_ms = 500;

CREATE TABLE IF NOT EXISTS riptide.collector_status
(
    exchange             LowCardinality(String),
    ts                   DateTime64(3, 'UTC') CODEC(Delta, ZSTD(1)),
    connected            Bool,
    frames_total         UInt64,
    trades_total         UInt64,
    reconnects_total     UInt64,
    gaps_total           UInt64,
    missed_trades_total  UInt64,
    duplicates_total     UInt64,
    parse_errors_total   UInt64,
    produce_errors_total UInt64,
    inserted_at          DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(ts)
ORDER BY (exchange, ts)
TTL toDateTime(inserted_at) + INTERVAL 7 DAY DELETE;

CREATE MATERIALIZED VIEW IF NOT EXISTS riptide.collector_status_mv TO riptide.collector_status AS
SELECT exchange, ts, connected, frames_total, trades_total, reconnects_total, gaps_total,
       missed_trades_total, duplicates_total, parse_errors_total, produce_errors_total
FROM riptide.collector_status_queue;
