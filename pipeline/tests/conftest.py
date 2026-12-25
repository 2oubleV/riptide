from __future__ import annotations

import json
from pathlib import Path

import pytest

from pipeline.core.model import Side, Trade
from pipeline.replay.replayer import load_trades

REPO = Path(__file__).resolve().parents[2]
FIXTURES = Path(__file__).parent / "fixtures"
SAMPLE_CAPTURE = REPO / "captures" / "sample.jsonl.gz"
INCIDENT_CAPTURE = REPO / "captures" / "incident_reconnect.jsonl.gz"


def read_frames(name: str) -> list[tuple[int, str]]:
    """Recorded real frames of one exchange: (receive time in ms, raw frame)."""
    rows = []
    for line in (FIXTURES / f"{name}_frames.jsonl").read_text().splitlines():
        row = json.loads(line)
        rows.append((row["t"], row["f"]))
    return rows


@pytest.fixture(scope="session")
def binance_frames() -> list[tuple[int, str]]:
    return read_frames("binance")


@pytest.fixture(scope="session")
def coinbase_frames() -> list[tuple[int, str]]:
    return read_frames("coinbase")


@pytest.fixture(scope="session")
def sample_trades() -> list[Trade]:
    return load_trades(SAMPLE_CAPTURE)


@pytest.fixture(scope="session")
def incident_trades() -> list[Trade]:
    return load_trades(INCIDENT_CAPTURE)


def make_trade(
    event_time: int,
    price: float,
    qty: float = 1.0,
    trade_id: int = 1,
    side: Side = Side.BUY,
    exchange: str = "binance",
    symbol: str = "BTC-USDT",
) -> Trade:
    base, quote = symbol.split("-")
    return Trade(
        exchange=exchange,
        symbol=symbol,
        base=base,
        quote=quote,
        trade_id=str(trade_id),
        price=price,
        qty=qty,
        side=side,
        event_time=event_time,
        ingest_time=event_time + 50,
    )
