"""Kafka producer for Avro records registered in the schema registry.

Used by the collector (live trades) and the replayer (recorded trades): one code path for the
bytes that reach Redpanda.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

from confluent_kafka import KafkaError, Message, Producer

from pipeline.core.avro import (
    ConfluentAvroSerializer,
    load_schema,
    load_schema_text,
    register_schema,
)
from pipeline.core.topics import value_subject

log = logging.getLogger("riptide.producer")


class AvroProducer:
    """Thin wrapper over librdkafka.

    - `enable.idempotence`: retries cannot duplicate or reorder a partition, so "at least once"
      on this hop is in practice "exactly once per produce call".
    - `partitioner=murmur2_random`: the Java client's hash. Flink and every JVM tool would send
      the same key to the same partition; librdkafka's default (CRC32) would not.
    - `linger.ms=5`: batches under load without adding visible latency.
    """

    def __init__(self, bootstrap: str, registry_url: str, client_id: str = "riptide") -> None:
        self._registry_url = registry_url
        self._serializers: dict[str, Callable[[dict[str, Any]], bytes]] = {}
        self.delivered = 0
        self.errors = 0
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                "client.id": client_id,
                "enable.idempotence": True,
                "acks": "all",
                "partitioner": "murmur2_random",
                "linger.ms": 5,
                "compression.type": "lz4",
                "queue.buffering.max.messages": 200_000,
            }
        )

    def register(self, topic: str, schema_name: str) -> int:
        """Register `schemas/<schema_name>.avsc` as the value schema of `topic`."""
        schema_id = register_schema(
            self._registry_url, value_subject(topic), load_schema_text(schema_name)
        )
        self._serializers[topic] = ConfluentAvroSerializer(load_schema(schema_name), schema_id)
        log.info("schema registered topic=%s schema=%s id=%d", topic, schema_name, schema_id)
        return schema_id

    def _on_delivery(self, error: KafkaError | None, _message: Message) -> None:
        if error is None:
            self.delivered += 1
        else:
            self.errors += 1
            log.error("delivery failed: %s", error)

    def produce(
        self, topic: str, key: str, record: dict[str, Any], partition: int | None = None
    ) -> None:
        value = self._serializers[topic](record)
        kwargs: dict[str, Any] = {
            "key": key.encode(),
            "value": value,
            "on_delivery": self._on_delivery,
        }
        if partition is not None:
            kwargs["partition"] = partition
        try:
            self._producer.produce(topic, **kwargs)
        except BufferError:
            # Local queue full: let librdkafka drain it, then retry once.
            self._producer.poll(1.0)
            self._producer.produce(topic, **kwargs)

    def poll(self, timeout: float = 0.0) -> None:
        """Serve delivery callbacks. Call it regularly from the event loop."""
        self._producer.poll(timeout)

    def flush(self, timeout: float = 30.0) -> int:
        """Block until everything is delivered. Returns the number of messages still queued."""
        return self._producer.flush(timeout)
