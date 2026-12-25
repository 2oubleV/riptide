"""The oracle itself needs tests: small cases whose answers can be checked by hand."""

from __future__ import annotations

import math
import random

import pytest

from pipeline.core.model import Side, sentinel_trade
from pipeline.core.reference import (
    MINUTE_MS,
    SECOND_MS,
    closed,
    max_disorder_ms,
    reference_anomalies,
    reference_candles,
    reference_spread,
    simulate_late,
    window_start,
    zscore_excluding_current,
)
from pipeline.tests.conftest import make_trade

T0 = 1_798_128_480_000  # a whole minute


def test_window_start_is_aligned_to_the_epoch():
    assert T0 % MINUTE_MS == 0
    assert window_start(T0, MINUTE_MS) == T0
    assert window_start(T0 + 59_999, MINUTE_MS) == T0
    assert window_start(T0 + 60_000, MINUTE_MS) == T0 + 60_000
    assert window_start(T0 + 1_999, SECOND_MS) == T0 + 1_000


def test_single_window_candle_by_hand():
    trades = [
        make_trade(T0 + 100, 100.0, qty=1.0, trade_id=1, side=Side.BUY),
        make_trade(T0 + 200, 110.0, qty=2.0, trade_id=2, side=Side.SELL),
        make_trade(T0 + 300, 90.0, qty=3.0, trade_id=3, side=Side.BUY),
        make_trade(T0 + 400, 105.0, qty=4.0, trade_id=4, side=Side.SELL),
    ]
    (candle,) = reference_candles(trades, MINUTE_MS).values()
    assert (candle.window_start, candle.window_end) == (T0, T0 + MINUTE_MS)
    assert (candle.open, candle.high, candle.low, candle.close) == (100.0, 110.0, 90.0, 105.0)
    assert candle.volume == 10.0
    assert candle.quote_volume == 100 + 220 + 270 + 420
    assert candle.trade_count == 4
    assert candle.vwap == 101.0
    assert (candle.buy_volume, candle.sell_volume) == (4.0, 6.0)


def test_window_boundaries_are_start_inclusive_end_exclusive():
    trades = [
        make_trade(T0 + 59_999, 1.0, trade_id=1),
        make_trade(T0 + 60_000, 2.0, trade_id=2),
    ]
    candles = reference_candles(trades, MINUTE_MS)
    assert candles[("binance", "BTC-USDT", T0)].close == 1.0
    assert candles[("binance", "BTC-USDT", T0 + MINUTE_MS)].open == 2.0


def test_markets_and_exchanges_do_not_mix():
    trades = [
        make_trade(T0, 1.0, exchange="binance", symbol="BTC-USDT"),
        make_trade(T0, 2.0, exchange="binance", symbol="ETH-USDT"),
        make_trade(T0, 3.0, exchange="coinbase", symbol="BTC-USD"),
    ]
    candles = reference_candles(trades, MINUTE_MS)
    assert len(candles) == 3
    assert {c.open for c in candles.values()} == {1.0, 2.0, 3.0}


def test_ties_on_event_time_are_broken_by_numeric_trade_id():
    # Same millisecond. As strings "9" > "10"; as numbers 9 < 10.
    trades = [
        make_trade(T0 + 5, 10.0, trade_id=10),
        make_trade(T0 + 5, 9.0, trade_id=9),
        make_trade(T0 + 5, 11.0, trade_id=11),
    ]
    (candle,) = reference_candles(trades, SECOND_MS).values()
    assert (candle.open, candle.close) == (9.0, 11.0)


def test_candles_do_not_depend_on_arrival_order():
    rng = random.Random(7)
    trades = [
        make_trade(T0 + rng.randrange(0, 180_000), 100 + rng.random(), rng.random() + 0.1, i)
        for i in range(500)
    ]
    expected = reference_candles(trades, MINUTE_MS)
    for seed in range(5):
        shuffled = trades[:]
        random.Random(seed).shuffle(shuffled)
        assert reference_candles(shuffled, MINUTE_MS) == expected


def test_one_second_candles_add_up_to_the_minute_candle():
    rng = random.Random(11)
    trades = [
        make_trade(T0 + rng.randrange(0, 60_000), 100 + rng.random(), rng.random() + 0.1, i)
        for i in range(300)
    ]
    (minute,) = reference_candles(trades, MINUTE_MS).values()
    seconds = sorted(reference_candles(trades, SECOND_MS).values(), key=lambda c: c.window_start)
    assert sum(c.trade_count for c in seconds) == minute.trade_count
    assert math.fsum(c.volume for c in seconds) == pytest.approx(minute.volume, rel=1e-12)
    assert max(c.high for c in seconds) == minute.high
    assert min(c.low for c in seconds) == minute.low
    assert seconds[0].open == minute.open
    assert seconds[-1].close == minute.close


def test_sentinels_are_ignored():
    trades = [make_trade(T0, 1.0), sentinel_trade(T0 + 5 * MINUTE_MS, T0, 0)]
    assert list(reference_candles(trades, MINUTE_MS)) == [("binance", "BTC-USDT", T0)]


def test_closed_windows_follow_the_watermark():
    trades = [
        make_trade(T0 + 10, 1.0, trade_id=1),
        make_trade(T0 + MINUTE_MS + 10, 2.0, trade_id=2),
    ]
    candles = reference_candles(trades, MINUTE_MS)
    # The watermark has to reach the last millisecond of a window to close it.
    assert closed(candles, T0 + MINUTE_MS - 2) == {}
    assert list(closed(candles, T0 + MINUTE_MS - 1)) == [("binance", "BTC-USDT", T0)]
    assert len(closed(candles, T0 + 2 * MINUTE_MS - 1)) == 2


def test_spread_needs_both_exchanges_in_the_same_second():
    trades = [
        make_trade(T0 + 100, 100.0, exchange="binance", symbol="BTC-USDT"),
        make_trade(T0 + 900, 99.0, exchange="coinbase", symbol="BTC-USD"),
        make_trade(T0 + 1_100, 100.0, exchange="binance", symbol="BTC-USDT", trade_id=2),
        make_trade(T0 + 2_100, 99.0, exchange="coinbase", symbol="ETH-USD"),
    ]
    spreads = reference_spread(reference_candles(trades, SECOND_MS))
    assert list(spreads) == [("BTC", T0)]
    spread = spreads[("BTC", T0)]
    assert (spread.exchange_a, spread.exchange_b) == ("binance", "coinbase")
    assert (spread.symbol_a, spread.symbol_b) == ("BTC-USDT", "BTC-USD")
    assert spread.gap == -1.0
    assert spread.gap_bps == pytest.approx(-100.0)


def test_spread_uses_the_vwap_of_each_side():
    trades = [
        make_trade(T0 + 100, 100.0, qty=1.0, exchange="binance", symbol="BTC-USDT", trade_id=1),
        make_trade(T0 + 200, 102.0, qty=3.0, exchange="binance", symbol="BTC-USDT", trade_id=2),
        make_trade(T0 + 300, 101.5, qty=2.0, exchange="coinbase", symbol="BTC-USD"),
    ]
    (spread,) = reference_spread(reference_candles(trades, SECOND_MS)).values()
    assert spread.price_a == 101.5  # (100*1 + 102*3) / 4
    assert spread.gap == 0.0


def test_zscore_excludes_the_current_return_from_its_own_baseline():
    others = [0.001, -0.001, 0.002, -0.002, 0.0]
    spike = 0.05
    window = [*others, spike]
    scored = zscore_excluding_current(spike, len(window), sum(window), sum(r * r for r in window))
    assert scored is not None
    z, mean, stddev, samples = scored
    assert samples == 5
    assert mean == pytest.approx(0.0, abs=1e-15)
    assert stddev == pytest.approx(math.sqrt(sum(r * r for r in others) / 4))
    assert z == pytest.approx(spike / stddev)


@pytest.mark.parametrize(
    ("count", "total", "total_sq"),
    # Identical returns of 0.5 (exact in binary, so the variance is exactly zero).
    [(1, 0.5, 0.25), (2, 1.0, 0.5), (4, 2.0, 1.0)],
    ids=["no other sample", "one other sample", "no variance"],
)
def test_zscore_is_undefined_without_enough_samples_or_variance(count, total, total_sq):
    assert zscore_excluding_current(0.5, count, total, total_sq) is None


def _flat_then_spike(spike_at: int, n: int = 80, spike: float = 1.01):
    trades = []
    price = 100.0
    for i in range(n):
        price *= 1.0001 if i % 2 else 0.9999  # +-1 bp noise
        if i == spike_at:
            price *= spike
        trades.append(make_trade(T0 + i * SECOND_MS + 10, price, trade_id=i + 1))
    return trades


def test_anomaly_flags_the_spike_and_only_the_spike():
    candles = reference_candles(_flat_then_spike(spike_at=60), SECOND_MS)
    anomalies = reference_anomalies(candles)
    assert list(anomalies) == [("binance", "BTC-USDT", T0 + 60 * SECOND_MS)]
    anomaly = anomalies[("binance", "BTC-USDT", T0 + 60 * SECOND_MS)]
    assert anomaly.samples == 59  # returns 1..59 precede it
    assert anomaly.z_score > 50
    assert anomaly.ret == pytest.approx(math.log(1.01 * 0.9999), rel=1e-9)


def test_anomaly_needs_enough_history():
    candles = reference_candles(_flat_then_spike(spike_at=20), SECOND_MS)
    assert reference_anomalies(candles) == {}  # only 19 returns before the spike, 30 required


def test_anomaly_ignores_statistically_large_but_tiny_moves():
    # Perfectly flat, then a 1 bp tick: infinite z score in spirit, but below 2 bps.
    trades = [make_trade(T0 + i * SECOND_MS, 100.0, trade_id=i + 1) for i in range(60)]
    trades += [make_trade(T0 + 60 * SECOND_MS, 100.01, trade_id=61)]
    assert reference_anomalies(reference_candles(trades, SECOND_MS)) == {}


def test_anomaly_lookback_forgets_old_returns():
    # A spike, then calm for longer than the lookback, then the same spike again: the second
    # one is judged against calm history only, so it is flagged just like the first.
    trades = []
    price = 100.0
    for i in range(700):
        price *= 1.0001 if i % 2 else 0.9999
        if i in (100, 600):
            price *= 1.01
        trades.append(make_trade(T0 + i * SECOND_MS, price, trade_id=i + 1))
    anomalies = reference_anomalies(reference_candles(trades, SECOND_MS))
    flagged = sorted(a.window_start for a in anomalies.values())
    assert flagged == [T0 + 100 * SECOND_MS, T0 + 600 * SECOND_MS]
    second = anomalies[("binance", "BTC-USDT", T0 + 600 * SECOND_MS)]
    assert second.samples == 300  # 5 min of 1 s returns, the first spike is out of the window


def test_max_disorder():
    trades = [
        make_trade(1000, 1.0, trade_id=1),
        make_trade(3000, 1.0, trade_id=2),
        make_trade(2400, 1.0, trade_id=3),  # 600 ms behind the newest
        make_trade(3500, 1.0, trade_id=4),
    ]
    assert max_disorder_ms(trades) == 600
    assert max_disorder_ms(sorted(trades, key=lambda t: t.event_time)) == 0


def test_simulate_late_respects_the_bound_and_the_slowest_partition():
    on_time = make_trade(10_000, 1.0, trade_id=1, exchange="binance")
    other = make_trade(10_000, 1.0, trade_id=2, exchange="coinbase", symbol="BTC-USD")
    newer = make_trade(20_000, 1.0, trade_id=3, exchange="coinbase", symbol="BTC-USD")
    behind = make_trade(12_000, 1.0, trade_id=4, exchange="binance")
    stream = [on_time, other, newer, behind]
    # One shared partition: `behind` is 8 s older than the newest event, the bound is 2 s.
    assert simulate_late(stream, lambda t: 0, 2_000) == [behind]
    assert simulate_late(stream, lambda t: 0, 8_000) == [behind]  # exactly at the watermark
    assert simulate_late(stream, lambda t: 0, 8_001) == []
    # One partition per exchange: binance's own partition holds the watermark back.
    assert simulate_late(stream, lambda t: 0 if t.exchange == "binance" else 1, 2_000) == []
