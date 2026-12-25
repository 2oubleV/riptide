"""Gap detection on sequential trade ids.

Binance (`t`) and Coinbase (`trade_id`) both number trades 1 by 1 per market. A jump forward
means the feed dropped trades (Coinbase documents that its WebSocket can do that); an id that
does not move forward is a duplicate or an out of order delivery.

The first id seen after a (re)connection only sets the baseline when `reset` was called: what
happened while we were disconnected is counted as a gap, which is what it is.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class Sequence(Enum):
    FIRST = "first"
    IN_ORDER = "in_order"
    GAP = "gap"
    DUPLICATE = "duplicate"


@dataclass(frozen=True, slots=True)
class Observation:
    kind: Sequence
    missed: int = 0


class GapDetector:
    def __init__(self) -> None:
        self._last: dict[tuple[str, str], int] = {}
        self.gaps = 0
        self.missed = 0
        self.duplicates = 0

    def observe(self, exchange: str, symbol: str, trade_id: int) -> Observation:
        key = (exchange, symbol)
        last = self._last.get(key)
        if last is None:
            self._last[key] = trade_id
            return Observation(Sequence.FIRST)
        if trade_id == last + 1:
            self._last[key] = trade_id
            return Observation(Sequence.IN_ORDER)
        if trade_id > last + 1:
            missed = trade_id - last - 1
            self._last[key] = trade_id
            self.gaps += 1
            self.missed += missed
            return Observation(Sequence.GAP, missed)
        self.duplicates += 1
        return Observation(Sequence.DUPLICATE)

    def reset(self, exchange: str | None = None) -> None:
        """Forget baselines (for one exchange, or all of them)."""
        if exchange is None:
            self._last.clear()
            return
        for key in [k for k in self._last if k[0] == exchange]:
            del self._last[key]
