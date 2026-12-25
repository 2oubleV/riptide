#!/usr/bin/env bash
# Create the topics explicitly: partition counts and retention are part of the design, not
# something to leave to auto creation. Safe to run again.
set -euo pipefail

HOUR_MS=3600000
GIB=1073741824

create() {
  local topic=$1 partitions=$2 retention_ms=$3 retention_bytes=$4
  if rpk topic describe "$topic" > /dev/null 2>&1; then
    echo "[init] topic $topic exists"
    return
  fi
  rpk topic create "$topic" \
    --partitions "$partitions" --replicas 1 \
    --topic-config "retention.ms=${retention_ms}" \
    --topic-config "retention.bytes=${retention_bytes}" \
    --topic-config cleanup.policy=delete
}

# trades.raw.v1: 2 partitions, one per exchange (see pipeline/core/topics.py).
# Retention: 24 h or 2 GiB per partition, whichever comes first. ClickHouse is the store;
# Redpanda only has to cover a consumer outage or a Flink restart.
create trades.raw.v1       2 $((24 * HOUR_MS)) $((2 * GIB))
create trades.late.v1      1 $((24 * HOUR_MS)) $((GIB / 4))
create candles.1s.v1       1 $((24 * HOUR_MS)) $((GIB / 2))
create candles.1m.v1       1 $((24 * HOUR_MS)) $((GIB / 4))
create spread.1s.v1        1 $((24 * HOUR_MS)) $((GIB / 4))
create anomalies.v1        1 $((24 * HOUR_MS)) $((GIB / 4))
create collector.status.v1 1 $((24 * HOUR_MS)) $((GIB / 8))

rpk topic list
