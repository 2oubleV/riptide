"""Canonical trade model shared by the collector, the replayer and the reference computation.

Float choice: `price` and `qty` are IEEE 754 doubles. Exchanges publish decimal strings with at
most 8 fractional digits; a double keeps 15 to 17 significant digits, so a single price or
quantity round-trips exactly through its shortest decimal representation. Sums (volume, quote
volume) are not exact, which is why comparisons against the reference use a stated relative
tolerance. That is acceptable for analytics. It would not be for accounting, and Riptide does
no accounting: it never trades.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from enum import StrEnum
from typing import Any

SENTINEL_EXCHANGE = "sentinel"
SENTINEL_SYMBOL = "SENTINEL"


class Side(StrEnum):
    """Taker side of a trade."""

    BUY = "buy"
    SELL = "sell"


@dataclass(frozen=True, slots=True)
class Trade:
    exchange: str
    symbol: str
    base: str
    quote: str
    trade_id: str
    price: float
    qty: float
    side: Side
    event_time: int  # exchange timestamp, epoch milliseconds
    ingest_time: int  # collector receive time, epoch milliseconds

    def to_record(self) -> dict[str, Any]:
        """Plain dict matching `schemas/trade.avsc`."""
        record = asdict(self)
        record["side"] = self.side.value
        return record

    @property
    def is_sentinel(self) -> bool:
        return self.exchange == SENTINEL_EXCHANGE


def sentinel_trade(event_time: int, ingest_time: int, n: int) -> Trade:
    """A control record that carries no market data.

    Its only job is to move the event time watermark of the partition it is written to. The
    Flink job and the ClickHouse views both filter it out by `exchange`.
    """
    return Trade(
        exchange=SENTINEL_EXCHANGE,
        symbol=SENTINEL_SYMBOL,
        base="SENTINEL",
        quote="SENTINEL",
        trade_id=f"flush-{n}",
        price=0.0,
        qty=0.0,
        side=Side.BUY,
        event_time=event_time,
        ingest_time=ingest_time,
    )
