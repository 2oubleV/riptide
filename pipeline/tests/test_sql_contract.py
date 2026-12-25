"""Cheap guards on the hand written SQL: the parameters stated in Python must be the ones used.

These do not execute any SQL (the integration tests do). They catch the silent kind of drift:
someone changes a threshold on one side only.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from pipeline.core import reference, topics
from pipeline.core.avro import load_schema_text
from pipeline.core.model import SENTINEL_EXCHANGE

REPO = Path(__file__).resolve().parents[2]
FLINK_SQL = REPO / "pipeline" / "flink" / "sql"
CLICKHOUSE_DDL = (REPO / "pipeline" / "clickhouse" / "initdb" / "01_schema.sql").read_text()
VIEWS = (FLINK_SQL / "20_views.sql").read_text()
TABLES = (FLINK_SQL / "10_tables.sql").read_text()
JOB = (FLINK_SQL / "30_job.sql").read_text()

FLINK_TO_AVRO = {
    "STRING": "string",
    "DOUBLE": "double",
    "BIGINT": "long",
    "TIMESTAMP(3)": "timestamp-millis",
}


def _code(sql: str) -> str:
    return "\n".join(line.split("--", 1)[0] for line in sql.splitlines())


def test_anomaly_parameters_match_the_reference():
    code = _code(VIEWS)
    assert f"`n` >= {reference.ANOMALY_MIN_SAMPLES}\n" in code
    assert f">= {reference.ANOMALY_Z_THRESHOLD:g}\n" in code
    assert f"ABS(`ret`) >= {reference.ANOMALY_MIN_ABS_RETURN:g};" in code
    minutes = reference.ANOMALY_LOOKBACK_MS // reference.MINUTE_MS
    assert f"RANGE BETWEEN INTERVAL '{minutes}' MINUTE PRECEDING AND CURRENT ROW" in code


def test_sentinel_is_filtered_by_flink_and_by_clickhouse():
    assert f"`exchange` <> '{SENTINEL_EXCHANGE}'" in _code(VIEWS)
    assert f"`exchange` <> '{SENTINEL_EXCHANGE}'" in _code(JOB)
    assert f"WHERE exchange != '{SENTINEL_EXCHANGE}'" in CLICKHOUSE_DDL


def test_order_key_width_matches_the_substring_offset():
    # DATE_FORMAT pattern (17 chars) + LPAD width (20): the price starts at character 38.
    assert "DATE_FORMAT(`event_time`, 'yyyyMMddHHmmssSSS') || LPAD(`trade_id`, 20, '0')" in VIEWS
    assert len("yyyyMMddHHmmssSSS") + 20 + 1 == 38
    assert _code(VIEWS).count("FROM 38)") == 4  # open and close, for 1 s and 1 min


def test_late_predicate_is_the_exact_negation_of_the_on_time_predicate():
    assert "`event_time` > CURRENT_WATERMARK(`event_time`)" in _code(VIEWS)
    assert "`event_time` <= CURRENT_WATERMARK(`event_time`)" in _code(JOB)


@pytest.mark.parametrize(
    "topic",
    [
        topics.TRADES_RAW, topics.TRADES_LATE, topics.CANDLES_1S, topics.CANDLES_1M,
        topics.SPREAD_1S, topics.ANOMALIES,
    ],
)  # fmt: skip
def test_topics_are_declared_everywhere(topic):
    init = (REPO / "infra" / "redpanda-init.sh").read_text()
    assert f"'topic' = '{topic}'" in TABLES
    assert f"kafka_topic_list = '{topic}'" in CLICKHOUSE_DDL
    assert re.search(rf"^create {re.escape(topic)}\s", init, flags=re.MULTILINE)


def test_raw_topic_partition_count_matches_the_layout():
    init = (REPO / "infra" / "redpanda-init.sh").read_text()
    match = re.search(r"^create trades\.raw\.v1\s+(\d+)", init, flags=re.MULTILINE)
    assert match is not None
    assert int(match.group(1)) == topics.TRADES_RAW_PARTITIONS


def _flink_columns(table: str) -> list[tuple[str, str]]:
    body = re.search(rf"CREATE TABLE {table} \((.*?)\n\) WITH", TABLES, flags=re.DOTALL)
    assert body is not None, table
    columns = []
    for line in body.group(1).splitlines():
        match = re.match(r"\s*`(\w+)`\s+([A-Z]+(?:\(\d\))?) NOT NULL", line)
        if match:
            columns.append((match.group(1), match.group(2)))
    return columns


@pytest.mark.parametrize(
    ("table", "schema"),
    [
        ("trades_raw", "trade"),
        ("sink_candles_1s", "candle"),
        ("sink_spread_1s", "spread"),
        ("sink_anomalies", "anomaly"),
        ("sink_trades_late", "late_trade"),
    ],
)
def test_flink_table_columns_match_the_avro_schema(table, schema):
    """Flink refuses a job whose DDL and explicit Avro schema disagree; fail here first."""
    expected = []
    for field in json.loads(load_schema_text(schema))["fields"]:
        kind = field["type"]
        if isinstance(kind, dict):
            kind = kind.get("logicalType") or ("string" if kind["type"] == "enum" else kind["type"])
        expected.append((field["name"], kind))
    actual = [(name, FLINK_TO_AVRO[kind]) for name, kind in _flink_columns(table)]
    assert actual == expected
