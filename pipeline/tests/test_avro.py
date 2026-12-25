from __future__ import annotations

import json
import struct
from dataclasses import fields

import pytest

from pipeline.core.avro import (
    SCHEMA_DIR,
    ConfluentAvroSerializer,
    decode,
    load_schema,
    load_schema_text,
)
from pipeline.core.model import Side, Trade, sentinel_trade
from pipeline.tests.conftest import make_trade


def test_trade_schema_fields_match_the_dataclass_in_order():
    schema = json.loads(load_schema_text("trade"))
    assert [f["name"] for f in schema["fields"]] == [f.name for f in fields(Trade)]


def test_trade_schema_side_enum_matches_the_python_enum():
    schema = json.loads(load_schema_text("trade"))
    side = next(f for f in schema["fields"] if f["name"] == "side")
    assert side["type"]["symbols"] == [s.value for s in Side]


def test_wire_format_is_magic_byte_schema_id_then_avro():
    serialise = ConfluentAvroSerializer(load_schema("trade"), schema_id=42)
    payload = serialise(make_trade(1798128503520, 49460.36, qty=0.2987).to_record())
    assert payload[0] == 0
    assert struct.unpack(">I", payload[1:5]) == (42,)
    schema_id, record = decode(payload, load_schema("trade"))
    assert schema_id == 42
    assert record["price"] == 49460.36
    assert record["qty"] == 0.2987
    assert record["side"] == "buy"
    assert record["symbol"] == "BTC-USDT"


def test_timestamps_survive_as_exact_milliseconds():
    serialise = ConfluentAvroSerializer(load_schema("trade"), schema_id=1)
    trade = make_trade(1798128503521, 1.0)
    _, record = decode(serialise(trade.to_record()), load_schema("trade"))
    # fastavro decodes timestamp-millis to an aware datetime.
    assert int(record["event_time"].timestamp() * 1000) == 1798128503521
    assert record["event_time"].microsecond == 521000


def test_sentinel_is_a_valid_trade_record():
    serialise = ConfluentAvroSerializer(load_schema("trade"), schema_id=1)
    sentinel = sentinel_trade(1798129020000, 1798129020000, 3)
    _, record = decode(serialise(sentinel.to_record()), load_schema("trade"))
    assert record["exchange"] == "sentinel"
    assert sentinel.is_sentinel


def test_invalid_side_is_rejected_by_the_schema():
    serialise = ConfluentAvroSerializer(load_schema("trade"), schema_id=1)
    record = make_trade(1, 1.0).to_record()
    record["side"] = "hold"
    with pytest.raises(ValueError, match="hold"):
        serialise(record)


def test_decode_rejects_a_payload_without_the_magic_byte():
    with pytest.raises(ValueError, match="magic byte"):
        decode(b"\x01\x00\x00\x00\x01abc", load_schema("trade"))


@pytest.mark.parametrize("path", sorted(SCHEMA_DIR.glob("*.avsc")), ids=lambda p: p.stem)
def test_every_schema_parses_and_is_safe_to_embed_in_sql(path):
    load_schema(path.stem)
    text = path.read_text()
    # Schemas are pasted into single quoted Flink SQL strings by pipeline/flink/submit.sh.
    assert "'" not in text
    assert json.loads(text)["namespace"] == "riptide.v1"
