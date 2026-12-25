"""Topic names and consumer groups, in one place so that no string is typed twice."""

from __future__ import annotations

import zlib

TRADES_RAW = "trades.raw.v1"
TRADES_LATE = "trades.late.v1"
CANDLES_1S = "candles.1s.v1"
CANDLES_1M = "candles.1m.v1"
SPREAD_1S = "spread.1s.v1"
ANOMALIES = "anomalies.v1"
COLLECTOR_STATUS = "collector.status.v1"

# Partition layout of trades.raw.v1: one partition per exchange.
#
# Flink builds the event time watermark per partition and takes the minimum. If a partition
# mixed two exchanges, the one whose feed lags (it happens: the first capture recorded for this
# project has Binance delivering up to 32 s behind while Coinbase stayed at 60 ms) would see its
# trades declared late against the other one's clock. With one exchange per partition, a lagging
# exchange holds the watermark back instead: candles come later, but they are complete.
#
# Why not several partitions per exchange: a partition only moves its watermark when one of
# its own markets trades, so a partition holding quiet markets delays every candle. The first
# version had two per exchange and a live run showed the BNB/DOGE partition 2.2 s behind the
# BTC/ETH one (docs/DECISIONS.md, "Partitions"). One partition carries the whole exchange and
# always has a busy market. At about 200 trades per second there is no throughput argument for
# more; the function below already spreads symbols if the tuple is ever widened.
#
# The record key is still the symbol, and a symbol always lands on the same partition, so
# per market ordering is preserved.
EXCHANGE_PARTITIONS: dict[str, tuple[int, ...]] = {
    "binance": (0,),
    "coinbase": (1,),
}
TRADES_RAW_PARTITIONS = 2

FLINK_GROUP = "riptide-flink"
CLICKHOUSE_TRADES_GROUP = "riptide-clickhouse-trades"


def trade_partition(exchange: str, symbol: str) -> int:
    """Partition of trades.raw.v1 for a market: stable, and never shared between exchanges."""
    partitions = EXCHANGE_PARTITIONS[exchange]
    return partitions[zlib.crc32(symbol.encode()) % len(partitions)]


def value_subject(topic: str) -> str:
    """Schema registry subject for the value of `topic` (TopicNameStrategy)."""
    return f"{topic}-value"
