"""The heart of the project: what ClickHouse holds after a replay must equal the oracle.

Run with `make demo` (fresh stack, then `pytest -m integration`).

Float tolerance: open, high, low, close and trade_count must be *exactly* equal. Sums
(volume, quote_volume, vwap, buy_volume, sell_volume) are compared with a relative tolerance of
1e-9: Flink adds doubles in arrival order, the reference uses an exactly rounded sum, and the
two can differ in the last bits (about 1e-13 here).
"""

from __future__ import annotations

import pytest

from pipeline.core.reference import MINUTE_MS, SECOND_MS, Candle, window_start
from pipeline.tests.integration.conftest import WATERMARK_BOUND_MS, Run

pytestmark = pytest.mark.integration

SUM_TOLERANCE = 1e-9
EXACT_FIELDS = ("window_end", "open", "high", "low", "close", "trade_count")
SUMMED_FIELDS = ("volume", "quote_volume", "vwap", "buy_volume", "sell_volume")


def assert_candles_equal(actual: dict, expected: dict[tuple, Candle]) -> None:
    missing = sorted(set(expected) - set(actual))
    unexpected = sorted(set(actual) - set(expected))
    assert not missing, f"{len(missing)} windows missing in ClickHouse, first: {missing[:3]}"
    assert not unexpected, f"{len(unexpected)} windows not in the reference: {unexpected[:3]}"
    for key, want in expected.items():
        got = actual[key]
        for name in EXACT_FIELDS:
            assert getattr(got, name) == getattr(want, name), f"{key} {name}"
        for name in SUMMED_FIELDS:
            assert getattr(got, name) == pytest.approx(
                getattr(want, name), rel=SUM_TOLERANCE, abs=1e-12
            ), f"{key} {name}"


# Raw trades -------------------------------------------------------------------------------------


def test_every_replayed_trade_reaches_clickhouse_once(run: Run):
    assert run.after_sentinel["trades"] == len(run.trades)
    expected = {"binance": 0, "coinbase": 0}
    for trade in run.trades:
        expected[trade.exchange] += 1
    assert run.raw_by_exchange == expected  # and no 'sentinel' exchange


def test_no_trade_of_the_capture_is_late(run: Run):
    """The capture has Binance up to 20 s behind Coinbase; the partition layout absorbs it."""
    assert run.after_sentinel["trades_late"] == 0


# The last window trap ---------------------------------------------------------------------------


def test_last_window_stays_open_without_a_sentinel(run: Run):
    last_start = max(start for (_, _, start) in run.reference_1m)
    open_windows = [key for key in run.reference_1m if key[2] == last_start]
    assert open_windows, "the capture should end inside a minute"
    for key in open_windows:
        assert key not in run.before_sentinel_1m, f"{key} was emitted without a watermark"
    assert len(run.before_sentinel_1m) < len(run.reference_1m)
    assert len(run.before_sentinel_1s) < len(run.reference_1s)


def test_windows_emitted_before_the_sentinel_were_already_final(run: Run):
    """A window is emitted once, complete: nothing emitted early may differ from the oracle."""
    assert run.before_sentinel_1m, "some windows must close during the replay itself"
    subset = {key: run.reference_1m[key] for key in run.before_sentinel_1m}
    assert_candles_equal(run.before_sentinel_1m, subset)


def test_sentinel_closes_the_last_window(run: Run):
    last_start = max(start for (_, _, start) in run.reference_1m)
    closed_by_sentinel = set(run.final_1m) - set(run.before_sentinel_1m)
    assert {key for key in run.reference_1m if key[2] == last_start} <= closed_by_sentinel
    # The sentinel itself must not become a candle, a trade or a spread row.
    assert not [key for key in run.final_1m if key[0] == "sentinel"]
    assert not [key for key in run.final_1s if key[0] == "sentinel"]


# Candles ----------------------------------------------------------------------------------------


def test_one_minute_candles_equal_the_reference(run: Run):
    assert len(run.reference_1m) == 87
    assert_candles_equal(run.final_1m, run.reference_1m)


def test_one_second_candles_equal_the_reference(run: Run):
    assert len(run.reference_1s) == 3442
    assert_candles_equal(run.final_1s, run.reference_1s)


def test_one_second_candles_are_consistent_with_one_minute_candles(run: Run):
    """Two independent Flink aggregations of the same trades must agree with each other."""
    counts: dict[tuple[str, str, int], int] = {}
    for (exchange, symbol, start), candle in run.final_1s.items():
        key = (exchange, symbol, window_start(start, MINUTE_MS))
        counts[key] = counts.get(key, 0) + candle.trade_count
    assert counts == {key: candle.trade_count for key, candle in run.final_1m.items()}


# Cross exchange gap -----------------------------------------------------------------------------


def test_spread_equals_the_reference(run: Run, reference_spread_rows):
    actual = {(row[0], row[1]): row for row in run.spread}
    assert len(actual) == len(run.spread), "one row per (base, second)"
    assert set(actual) == set(reference_spread_rows)
    assert {key[0] for key in actual} == {"BTC", "ETH", "SOL", "XRP"}
    for key, want in reference_spread_rows.items():
        (
            _,
            _,
            exchange_a,
            symbol_a,
            price_a,
            exchange_b,
            symbol_b,
            price_b,
            gap,
            gap_bps,
            n_a,
            n_b,
        ) = actual[key]
        assert (exchange_a, symbol_a, exchange_b, symbol_b) == (
            want.exchange_a, want.symbol_a, want.exchange_b, want.symbol_b,
        )  # fmt: skip
        assert price_a == pytest.approx(want.price_a, rel=SUM_TOLERANCE)
        assert price_b == pytest.approx(want.price_b, rel=SUM_TOLERANCE)
        # A difference of two nearly equal prices: absolute tolerance, scaled by the price.
        assert gap == pytest.approx(want.gap, abs=want.price_a * 1e-9)
        assert gap_bps == pytest.approx(want.gap_bps, abs=1e-5)
        binance_key = ("binance", symbol_a, key[1])
        assert n_a == run.reference_1s[binance_key].trade_count
        assert n_b == run.reference_1s[("coinbase", symbol_b, key[1])].trade_count


# Anomalies --------------------------------------------------------------------------------------


def test_anomalies_equal_the_reference(run: Run, reference_anomaly_rows):
    actual = {(row[0], row[1], row[2]): row for row in run.anomalies}
    assert len(reference_anomaly_rows) == 13, "the sample capture contains a market wide move"
    assert set(actual) == set(reference_anomaly_rows)
    for key, want in reference_anomaly_rows.items():
        _, _, _, close, ret, z_score, mean, stddev, samples = actual[key]
        assert close == want.close
        assert ret == pytest.approx(want.ret, rel=1e-9)
        assert samples == want.samples
        assert mean == pytest.approx(want.mean, rel=1e-6, abs=1e-12)
        assert stddev == pytest.approx(want.stddev, rel=1e-6)
        assert z_score == pytest.approx(want.z_score, rel=1e-6)
        assert abs(z_score) >= 4
        assert abs(ret) >= 0.0002


# Late events ------------------------------------------------------------------------------------


def test_trade_older_than_the_allowed_lateness_is_routed_not_aggregated(run: Run):
    """Allowed lateness = the watermark bound. Half a second on each side of it."""
    assert run.on_time
    assert run.late_near
    assert run.late_old
    watermark = run.sentinel_at - WATERMARK_BOUND_MS
    assert run.on_time.event_time == watermark + 500
    assert run.late_near.event_time == watermark - 500

    # Both late trades are in trades.late.v1, with the watermark that condemned them.
    assert run.late_rows == [
        (
            "binance",
            "BTC-USDT",
            run.late_near.trade_id,
            50_002.0,
            run.late_near.event_time,
            watermark,
        ),
        (
            "binance",
            "BTC-USDT",
            run.late_old.trade_id,
            50_003.0,
            run.late_old.event_time,
            watermark,
        ),
    ]
    assert run.after_late["trades_late"] == 2
    # All three are raw trades all the same: the raw table is the unfiltered record.
    assert run.after_late["trades"] == len(run.trades) + 3

    # The on time trade (older than the newest event, but within the bound) is aggregated.
    minute = ("binance", "BTC-USDT", window_start(run.on_time.event_time, MINUTE_MS))
    second = ("binance", "BTC-USDT", window_start(run.on_time.event_time, SECOND_MS))
    assert run.late_stage_1m[minute].trade_count == 1
    assert run.late_stage_1m[minute].open == 50_001.0
    assert run.late_stage_1s[second].trade_count == 1

    # The barely late trade shares that 1 min window, which was still open when it arrived.
    # It is excluded anyway: 1 s and 1 min candles always describe the same trades.
    assert window_start(run.late_near.event_time, MINUTE_MS) == minute[2]
    late_second = ("binance", "BTC-USDT", window_start(run.late_near.event_time, SECOND_MS))
    assert late_second not in run.late_stage_1s

    # The very late trade did not touch the closed window it belongs to.
    old_minute = ("binance", "BTC-USDT", window_start(run.late_old.event_time, MINUTE_MS))
    assert run.late_stage_1m[old_minute] == run.final_1m[old_minute]
    assert run.late_stage_1m[old_minute].high < 50_003.0

    # Apart from the two windows of the on time trade, nothing changed.
    assert set(run.late_stage_1m) - set(run.final_1m) == {minute}
    assert set(run.late_stage_1s) - set(run.final_1s) == {second}
    assert {k: v for k, v in run.late_stage_1m.items() if k != minute} == run.final_1m


# Idempotent storage -----------------------------------------------------------------------------


def test_redelivered_messages_do_not_double_count(run: Run):
    """At least once delivery, absorbed by ReplacingMergeTree on the natural key."""
    # 2000 raw trades were delivered twice: rows exist twice until a merge, FINAL sees one.
    assert run.after_duplicates["trades"] == len(run.trades) + 3
    assert run.raw_rows_without_final >= run.after_duplicates["trades"]
    # 20 candles were delivered twice.
    assert run.after_duplicates["candles_1m"] == run.after_late["candles_1m"]
    # Flink saw the 2000 old trades again, far behind the watermark: routed as late, and no
    # candle was touched.
    assert run.after_duplicates["trades_late"] == 2 + 2000
    assert run.after_duplicates["candles_1s"] == run.after_late["candles_1s"]
    assert run.after_duplicates["spread_1s"] == run.after_late["spread_1s"]
