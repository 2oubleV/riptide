-- Riptide Flink SQL, part 2 of 4: Kafka tables. Every value is Avro, resolved through the
-- schema registry; the schemas are the .avsc files of pipeline/core/schemas, passed explicitly
-- so that the registered contract is the reviewed file and not a schema derived from this DDL.

-- Source ---------------------------------------------------------------------------------------
-- Event time is the exchange timestamp. The watermark trails the newest event time of each
-- partition by ${WATERMARK_BOUND_SECONDS} s (bounded out of orderness), and the source combines
-- partitions by taking the minimum. Partitions never mix exchanges (see pipeline/core/topics.py),
-- so a slow exchange delays the watermark instead of having its trades declared late.
CREATE TABLE trades_raw (
  `exchange`    STRING NOT NULL,
  `symbol`      STRING NOT NULL,
  `base`        STRING NOT NULL,
  `quote`       STRING NOT NULL,
  `trade_id`    STRING NOT NULL,
  `price`       DOUBLE NOT NULL,
  `qty`         DOUBLE NOT NULL,
  `side`        STRING NOT NULL,
  `event_time`  TIMESTAMP(3) NOT NULL,
  `ingest_time` TIMESTAMP(3) NOT NULL,
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '${WATERMARK_BOUND_SECONDS}' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'trades.raw.v1',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'properties.group.id' = 'riptide-flink',
  'properties.auto.offset.reset' = 'earliest',
  'scan.startup.mode' = 'group-offsets',
  'value.format' = 'avro-confluent',
  'value.avro-confluent.url' = '${SCHEMA_REGISTRY_URL}',
  'value.avro-confluent.schema' = '${TRADE_AVSC}'
);

-- Sinks ----------------------------------------------------------------------------------------
-- Delivery is at least once: after a restart from a checkpoint, windows may be emitted again.
-- Every sink row has a natural key (market + window), and the ClickHouse tables that read these
-- topics are ReplacingMergeTree on that key, so a re-emitted row replaces itself.

CREATE TABLE sink_candles_1s (
  `exchange`     STRING NOT NULL,
  `symbol`       STRING NOT NULL,
  `window_start` TIMESTAMP(3) NOT NULL,
  `window_end`   TIMESTAMP(3) NOT NULL,
  `open`         DOUBLE NOT NULL,
  `high`         DOUBLE NOT NULL,
  `low`          DOUBLE NOT NULL,
  `close`        DOUBLE NOT NULL,
  `volume`       DOUBLE NOT NULL,
  `quote_volume` DOUBLE NOT NULL,
  `trade_count`  BIGINT NOT NULL,
  `vwap`         DOUBLE NOT NULL,
  `buy_volume`   DOUBLE NOT NULL,
  `sell_volume`  DOUBLE NOT NULL
) WITH (
  'connector' = 'kafka',
  'topic' = 'candles.1s.v1',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'key.format' = 'raw',
  'key.fields' = 'symbol',
  'value.format' = 'avro-confluent',
  'value.avro-confluent.url' = '${SCHEMA_REGISTRY_URL}',
  'value.avro-confluent.schema' = '${CANDLE_AVSC}',
  'sink.delivery-guarantee' = 'at-least-once'
);

CREATE TABLE sink_candles_1m WITH ('topic' = 'candles.1m.v1') LIKE sink_candles_1s;

CREATE TABLE sink_spread_1s (
  `base`         STRING NOT NULL,
  `window_start` TIMESTAMP(3) NOT NULL,
  `window_end`   TIMESTAMP(3) NOT NULL,
  `exchange_a`   STRING NOT NULL,
  `symbol_a`     STRING NOT NULL,
  `price_a`      DOUBLE NOT NULL,
  `trades_a`     BIGINT NOT NULL,
  `exchange_b`   STRING NOT NULL,
  `symbol_b`     STRING NOT NULL,
  `price_b`      DOUBLE NOT NULL,
  `trades_b`     BIGINT NOT NULL,
  `gap`          DOUBLE NOT NULL,
  `gap_bps`      DOUBLE NOT NULL
) WITH (
  'connector' = 'kafka',
  'topic' = 'spread.1s.v1',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'key.format' = 'raw',
  'key.fields' = 'base',
  'value.format' = 'avro-confluent',
  'value.avro-confluent.url' = '${SCHEMA_REGISTRY_URL}',
  'value.avro-confluent.schema' = '${SPREAD_AVSC}',
  'sink.delivery-guarantee' = 'at-least-once'
);

CREATE TABLE sink_anomalies (
  `exchange`     STRING NOT NULL,
  `symbol`       STRING NOT NULL,
  `window_start` TIMESTAMP(3) NOT NULL,
  `window_end`   TIMESTAMP(3) NOT NULL,
  `close`        DOUBLE NOT NULL,
  `ret`          DOUBLE NOT NULL,
  `z_score`      DOUBLE NOT NULL,
  `mean`         DOUBLE NOT NULL,
  `stddev`       DOUBLE NOT NULL,
  `samples`      BIGINT NOT NULL
) WITH (
  'connector' = 'kafka',
  'topic' = 'anomalies.v1',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'key.format' = 'raw',
  'key.fields' = 'symbol',
  'value.format' = 'avro-confluent',
  'value.avro-confluent.url' = '${SCHEMA_REGISTRY_URL}',
  'value.avro-confluent.schema' = '${ANOMALY_AVSC}',
  'sink.delivery-guarantee' = 'at-least-once'
);

CREATE TABLE sink_trades_late (
  `exchange`    STRING NOT NULL,
  `symbol`      STRING NOT NULL,
  `trade_id`    STRING NOT NULL,
  `price`       DOUBLE NOT NULL,
  `qty`         DOUBLE NOT NULL,
  `side`        STRING NOT NULL,
  `event_time`  TIMESTAMP(3) NOT NULL,
  `ingest_time` TIMESTAMP(3) NOT NULL,
  `watermark`   TIMESTAMP(3) NOT NULL
) WITH (
  'connector' = 'kafka',
  'topic' = 'trades.late.v1',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP}',
  'key.format' = 'raw',
  'key.fields' = 'symbol',
  'value.format' = 'avro-confluent',
  'value.avro-confluent.url' = '${SCHEMA_REGISTRY_URL}',
  'value.avro-confluent.schema' = '${LATE_TRADE_AVSC}',
  'sink.delivery-guarantee' = 'at-least-once'
);
