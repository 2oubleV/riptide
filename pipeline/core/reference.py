"""Reference computations in plain Python: the oracle the streaming pipeline is tested against.

Everything here is deliberately naive: lists, dicts and sorting, no streaming, no state. The
integration test replays a capture through Redpanda, Flink and ClickHouse, then requires
ClickHouse to hold exactly what these functions compute from the same capture.

Definitions shared with `pipeline/flink/sql/` (change one, change the other):

- Windows are tumbling and aligned to the Unix epoch: `window_start = t - t % interval`.
- Inside a window, trades are ordered by `(event_time, trade_id)` with `trade_id` compared as an
  integer. `open` is the price of the first trade, `close` the price of the last one. This order
  does not depend on arrival order, so it survives partitioning, parallelism and replays.
- `volume` is the sum of `qty`, `quote_volume` the sum of `price * qty`,
  `vwap = quote_volume / volume`.
- A window is closed once the watermark has reached its last millisecond:
  `window_end - 1 <= watermark`.
"""

from __future__ import annotations

import itertools
import math
from collections import defaultdict
from collections.abc import Callable, Iterable
from dataclasses import dataclass

from pipeline.core.model import Side, Trade

SECOND_MS = 1_000
MINUTE_MS = 60_000

# Anomaly parameters, mirrored in pipeline/flink/sql/30_job.sql.
ANOMALY_LOOKBACK_MS = 5 * MINUTE_MS
ANOMALY_MIN_SAMPLES = 30
ANOMALY_Z_THRESHOLD = 4.0
ANOMALY_MIN_ABS_RETURN = 0.0002  # 2 basis points

CandleKey = tuple[str, str, int]  # exchange, symbol, window_start in epoch ms


@dataclass(frozen=True, slots=True)
class Candle:
    exchange: str
    symbol: str
    window_start: int
    window_end: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    quote_volume: float
    trade_count: int
    vwap: float
    buy_volume: float
    sell_volume: float

    @property
    def key(self) -> CandleKey:
        return (self.exchange, self.symbol, self.window_start)


def window_start(event_time: int, interval_ms: int) -> int:
    return event_time - event_time % interval_ms


def order_key(trade: Trade) -> tuple[int, int]:
    return (trade.event_time, int(trade.trade_id))


def reference_candles(trades: Iterable[Trade], interval_ms: int) -> dict[CandleKey, Candle]:
    """Candles of every window that contains at least one trade. Sentinels are ignored."""
    groups: dict[CandleKey, list[Trade]] = defaultdict(list)
    for trade in trades:
        if trade.is_sentinel:
            continue
        start = window_start(trade.event_time, interval_ms)
        groups[(trade.exchange, trade.symbol, start)].append(trade)

    candles: dict[CandleKey, Candle] = {}
    for key, group in groups.items():
        group.sort(key=order_key)
        volume = math.fsum(t.qty for t in group)
        quote_volume = math.fsum(t.price * t.qty for t in group)
        candles[key] = Candle(
            exchange=key[0],
            symbol=key[1],
            window_start=key[2],
            window_end=key[2] + interval_ms,
            open=group[0].price,
            high=max(t.price for t in group),
            low=min(t.price for t in group),
            close=group[-1].price,
            volume=volume,
            quote_volume=quote_volume,
            trade_count=len(group),
            vwap=quote_volume / volume,
            buy_volume=math.fsum(t.qty for t in group if t.side is Side.BUY),
            sell_volume=math.fsum(t.qty for t in group if t.side is Side.SELL),
        )
    return candles


def closed(candles: dict[CandleKey, Candle], watermark: int) -> dict[CandleKey, Candle]:
    """The subset of `candles` whose window an event time watermark has closed."""
    return {key: c for key, c in candles.items() if c.window_end - 1 <= watermark}


@dataclass(frozen=True, slots=True)
class Spread:
    base: str
    window_start: int
    exchange_a: str
    symbol_a: str
    price_a: float
    exchange_b: str
    symbol_b: str
    price_b: float
    gap: float
    gap_bps: float


def reference_spread(candles_1s: dict[CandleKey, Candle]) -> dict[tuple[str, int], Spread]:
    """Cross exchange gap per base asset and second, for seconds where both sides traded.

    `price_x` is the 1 s VWAP on each side, `a` being the exchange that sorts first by name.
    `gap_bps = (price_b / price_a - 1) * 10^4`. When the quotes differ (USDT against USD) the
    gap includes the stablecoin basis: it is a cross quote premium, not an arbitrage signal.
    """
    by_base: dict[tuple[str, int], list[Candle]] = defaultdict(list)
    for candle in candles_1s.values():
        base = candle.symbol.split("-", 1)[0]
        by_base[(base, candle.window_start)].append(candle)

    spreads: dict[tuple[str, int], Spread] = {}
    for (base, start), group in by_base.items():
        group.sort(key=lambda c: c.exchange)
        for i, a in enumerate(group):
            for b in group[i + 1 :]:
                if a.exchange == b.exchange:
                    continue
                spreads[(base, start)] = Spread(
                    base=base,
                    window_start=start,
                    exchange_a=a.exchange,
                    symbol_a=a.symbol,
                    price_a=a.vwap,
                    exchange_b=b.exchange,
                    symbol_b=b.symbol,
                    price_b=b.vwap,
                    gap=b.vwap - a.vwap,
                    gap_bps=(b.vwap / a.vwap - 1) * 10_000,
                )
    return spreads


@dataclass(frozen=True, slots=True)
class Anomaly:
    exchange: str
    symbol: str
    window_start: int
    close: float
    ret: float
    z_score: float
    mean: float
    stddev: float
    samples: int

    @property
    def key(self) -> CandleKey:
        return (self.exchange, self.symbol, self.window_start)


def zscore_excluding_current(
    ret: float, count: int, total: float, total_sq: float
) -> tuple[float, float, float, int] | None:
    """z score of `ret` against the other returns of its lookback window.

    `count`, `total` and `total_sq` are the count, sum and sum of squares of the window
    *including* `ret` (that is what a SQL OVER window ending at CURRENT ROW gives). The current
    return is removed before computing mean and sample standard deviation, so a spike cannot
    hide by inflating its own baseline. Returns `(z, mean, stddev, samples)` or None when there
    are fewer than two other samples or no variance.
    """
    samples = count - 1
    if samples < 2:
        return None
    mean = (total - ret) / samples
    variance = ((total_sq - ret * ret) - samples * mean * mean) / (samples - 1)
    if variance <= 0:
        return None
    stddev = math.sqrt(variance)
    return (ret - mean) / stddev, mean, stddev, samples


def reference_anomalies(
    candles_1s: dict[CandleKey, Candle],
    lookback_ms: int = ANOMALY_LOOKBACK_MS,
    min_samples: int = ANOMALY_MIN_SAMPLES,
    z_threshold: float = ANOMALY_Z_THRESHOLD,
    min_abs_return: float = ANOMALY_MIN_ABS_RETURN,
) -> dict[CandleKey, Anomaly]:
    """Flag 1 s candles whose close to close log return is an outlier for its market.

    For each (exchange, symbol), with candles ordered by time:
        r_i = ln(close_i / close_{i-1})          (consecutive non empty seconds)
        z_i = (r_i - mean) / stddev              over the returns of the previous 5 minutes,
                                                 current one excluded, sample stddev
    flagged when samples >= 30, |z_i| >= 4 and |r_i| >= 2 bps.
    """
    series: dict[tuple[str, str], list[Candle]] = defaultdict(list)
    for candle in candles_1s.values():
        series[(candle.exchange, candle.symbol)].append(candle)

    anomalies: dict[CandleKey, Anomaly] = {}
    for candles in series.values():
        candles.sort(key=lambda c: c.window_start)
        returns: list[tuple[int, float, Candle]] = []
        for previous, current in itertools.pairwise(candles):
            returns.append(
                (current.window_start, math.log(current.close / previous.close), current)
            )
        for i, (start, ret, candle) in enumerate(returns):
            window = [r for (t, r, _) in returns[: i + 1] if t >= start - lookback_ms]
            scored = zscore_excluding_current(
                ret, len(window), math.fsum(window), math.fsum(r * r for r in window)
            )
            if scored is None:
                continue
            z, mean, stddev, samples = scored
            if samples >= min_samples and abs(z) >= z_threshold and abs(ret) >= min_abs_return:
                anomalies[candle.key] = Anomaly(
                    exchange=candle.exchange,
                    symbol=candle.symbol,
                    window_start=start,
                    close=candle.close,
                    ret=ret,
                    z_score=z,
                    mean=mean,
                    stddev=stddev,
                    samples=samples,
                )
    return anomalies


def max_disorder_ms(trades: Iterable[Trade]) -> int:
    """How far behind the newest event time seen so far a trade arrived, at worst.

    Trades must be given in arrival order. This is the number the watermark bound has to
    exceed for no trade of the sequence to be late.
    """
    newest = None
    worst = 0
    for trade in trades:
        if trade.is_sentinel:
            continue
        if newest is None or trade.event_time > newest:
            newest = trade.event_time
        else:
            worst = max(worst, newest - trade.event_time)
    return worst


def simulate_late(
    trades: list[Trade], partition_of: Callable[[Trade], int], bound_ms: int
) -> list[Trade]:
    """Which trades a per partition, bounded out of orderness watermark would declare late.

    A model of what the Flink Kafka source does, in its strictest form (the watermark is
    recomputed after every record; the real source emits it every 200 ms, which can only be
    more lenient):

        watermark of a partition = newest event time seen on it - bound
        watermark of the source  = minimum over the partitions
        a trade is late          when its event time <= source watermark on arrival

    Trades must be in arrival order. Partition idleness is not modelled. Used to choose the
    partition layout and the bound from recorded captures.
    """
    partitions = {partition_of(t) for t in trades if not t.is_sentinel}
    newest: dict[int, int] = {}
    late: list[Trade] = []
    for trade in trades:
        if trade.is_sentinel:
            continue
        if len(newest) == len(partitions) and trade.event_time <= min(newest.values()) - bound_ms:
            late.append(trade)
        partition = partition_of(trade)
        newest[partition] = max(newest.get(partition, trade.event_time), trade.event_time)
    return late


def watermark_holdback_ms(trades: list[Trade], partition_of: Callable[[Trade], int]) -> list[int]:
    """How far the slowest partition keeps the source watermark behind the newest arrival.

    For every trade, in arrival order: `ingest_time - min over partitions of the newest event
    time`. This is the delay a partition layout adds on top of the out of orderness bound: a
    partition only advances when one of its own markets trades, so quiet markets alone on a
    partition hold every candle back. Same model and same limits as `simulate_late`.
    """
    ordered = sorted((t for t in trades if not t.is_sentinel), key=lambda t: t.ingest_time)
    partitions = {partition_of(t) for t in ordered}
    newest: dict[int, int] = {}
    holdback: list[int] = []
    for trade in ordered:
        partition = partition_of(trade)
        newest[partition] = max(newest.get(partition, trade.event_time), trade.event_time)
        if len(newest) == len(partitions):
            holdback.append(trade.ingest_time - min(newest.values()))
    return holdback
