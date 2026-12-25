"""Avro contracts and the Confluent wire format, without a heavyweight client.

Wire format (what Flink's `avro-confluent` and ClickHouse's `AvroConfluent` expect):

    byte 0      magic byte, always 0
    bytes 1..4  schema id, big endian unsigned int, as returned by the schema registry
    bytes 5..   the record, Avro binary encoding, no container header
"""

from __future__ import annotations

import io
import json
import struct
from functools import cache
from pathlib import Path
from typing import Any

import fastavro
import httpx

SCHEMA_DIR = Path(__file__).parent / "schemas"
MAGIC_BYTE = 0
_HEADER = struct.Struct(">bI")


@cache
def load_schema_text(name: str) -> str:
    """Raw text of `schemas/<name>.avsc`, the form that gets registered."""
    return (SCHEMA_DIR / f"{name}.avsc").read_text(encoding="utf-8")


@cache
def load_schema(name: str) -> Any:
    return fastavro.parse_schema(json.loads(load_schema_text(name)))


def register_schema(registry_url: str, subject: str, schema_text: str, timeout: float = 10) -> int:
    """Register (idempotently) a schema under `subject` and return its global id."""
    response = httpx.post(
        f"{registry_url.rstrip('/')}/subjects/{subject}/versions",
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        json={"schema": schema_text, "schemaType": "AVRO"},
        timeout=timeout,
    )
    response.raise_for_status()
    return int(response.json()["id"])


class ConfluentAvroSerializer:
    """Serialises dict records of one schema into the Confluent wire format."""

    def __init__(self, schema: Any, schema_id: int) -> None:
        self._schema = schema
        self._header = _HEADER.pack(MAGIC_BYTE, schema_id)

    def __call__(self, record: dict[str, Any]) -> bytes:
        buffer = io.BytesIO()
        buffer.write(self._header)
        fastavro.schemaless_writer(buffer, self._schema, record)
        return buffer.getvalue()


def decode(payload: bytes, schema: Any) -> tuple[int, dict[str, Any]]:
    """Inverse of the serialiser: returns (schema id, record). Used by tests."""
    magic, schema_id = _HEADER.unpack_from(payload)
    if magic != MAGIC_BYTE:
        raise ValueError(f"not a Confluent Avro payload, magic byte is {magic}")
    record = fastavro.schemaless_reader(io.BytesIO(payload[_HEADER.size :]), schema)
    return schema_id, record
