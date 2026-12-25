from __future__ import annotations

import hashlib
import zlib

import pytest

from pipeline.core.model import Trade
from pipeline.core.reference import (
    MINUTE_MS,
    SECOND_MS,
    max_disorder_ms,
    reference_candles,
    simulate_late,
    watermark_holdback_ms,
    window_start,
)
from pipeline.core.topics import EXCHANGE_PARTITIONS, TRADES_RAW_PARTITIONS, trade_partition
from pipeline.replay.replayer import load_trades, paced, rebase, replay, sentinel_time
from pipeline.tests.conftest import SAMPLE_CAPTURE, make_trade

WATERMARK_BOUND_MS = 2_000  # WATERMARK_BOUND_SECONDS default of infra/docker-compose.yml


class FakeProducer:
    """Records what would be produced, instead of talking to a broker."""

    def __init__(self) -> None:
        self.records: list[tuple[str, str, dict, int | None]] = []
        self.errors = 0

    def produce(self, topic, key, record, partition=None):
        self.records.append((topic, key, record, partition))

    def poll(self, timeout=0.0):
        pass

    def flush(self, timeout=30.0):
        return 0


def test_sample_capture_content(sample_trades):
    """Pins the committed fixture: if the file changes, every expected number changes."""
    assert len(sample_trades) == 79_194
    by_exchange = {"binance": 0, "coinbase": 0}
    for trade in sample_trades:
        by_exchange[trade.exchange] += 1
    assert by_exchange == {"binance": 62_925, "coinbase": 16_269}
    assert len({(t.exchange, t.symbol) for t in sample_trades}) == 11
    assert len(reference_candles(sample_trades, MINUTE_MS)) == 87
    assert len(reference_candles(sample_trades, SECOND_MS)) == 3_442


def test_load_trades_is_deterministic(sample_trades):
    assert load_trades(SAMPLE_CAPTURE) == sample_trades


def test_trade_ids_are_unique_per_market(sample_trades):
    keys = {(t.exchange, t.symbol, t.trade_id) for t in sample_trades}
    assert len(keys) == len(sample_trades)


def test_every_market_has_a_partition_and_exchanges_never_share_one(sample_trades):
    owners: dict[int, set[str]] = {}
    per_market: dict[tuple[str, str], set[int]] = {}
    for trade in sample_trades:
        partition = trade_partition(trade.exchange, trade.symbol)
        owners.setdefault(partition, set()).add(trade.exchange)
        per_market.setdefault((trade.exchange, trade.symbol), set()).add(partition)
    assert all(len(exchanges) == 1 for exchanges in owners.values())
    assert all(len(partitions) == 1 for partitions in per_market.values())
    assert set(owners) <= set(range(TRADES_RAW_PARTITIONS))
    assert sorted(p for ps in EXCHANGE_PARTITIONS.values() for p in ps) == list(
        range(TRADES_RAW_PARTITIONS)
    )


def _symbol_hash_layout(salt: int, partitions: int):
    def partition_of(trade: Trade) -> int:
        digest = hashlib.sha256(f"{salt}:{trade.symbol}".encode()).digest()
        return int.from_bytes(digest[:4], "big") % partitions

    return partition_of


def _exchange_layout(trade: Trade) -> int:
    return trade_partition(trade.exchange, trade.symbol)


@pytest.mark.parametrize("capture", ["sample_trades", "incident_trades"])
def test_no_trade_is_late_with_one_exchange_per_partition(capture, request):
    """The design claim behind the partition layout, checked on real recordings.

    In both captures the Binance feed fell far behind Coinbase for a while (20 to 32 s). With a
    2 s watermark bound nothing is late anyway, because the lagging exchange owns its
    partitions and holds the watermark back.
    """
    trades = request.getfixturevalue(capture)
    assert max_disorder_ms(trades) > 10 * WATERMARK_BOUND_MS  # the feeds really were skewed
    per_exchange = {
        name: max_disorder_ms([t for t in trades if t.exchange == name])
        for name in ("binance", "coinbase")
    }
    assert max(per_exchange.values()) < WATERMARK_BOUND_MS / 10  # each feed alone is in order
    assert simulate_late(trades, _exchange_layout, WATERMARK_BOUND_MS) == []


def test_mixing_exchanges_in_partitions_would_lose_trades(incident_trades):
    """The counterfactual: the usual hash(symbol) layout, same data, same bound."""
    single = simulate_late(incident_trades, lambda t: 0, WATERMARK_BOUND_MS)
    assert len(single) == 9_826  # 12.7 % of the capture
    assert {t.exchange for t in single} == {"binance"}
    # With 4 partitions it depends on which symbols happen to share a partition.
    outcomes = [
        len(simulate_late(incident_trades, _symbol_hash_layout(salt, 4), WATERMARK_BOUND_MS))
        for salt in range(12)
    ]
    assert any(n == 0 for n in outcomes)
    assert any(n > 9_000 for n in outcomes)


@pytest.mark.parametrize(
    ("capture", "one_per_exchange_ms", "two_per_exchange_ms"),
    [("sample_trades", 401, 928), ("incident_trades", 262, 593)],
)
def test_one_partition_per_exchange_keeps_the_watermark_closest_to_now(
    capture, one_per_exchange_ms, two_per_exchange_ms, request
):
    """Why an exchange is not split over several partitions: quiet markets hold candles back.

    Median delay the layout adds on top of the watermark bound, on the recorded captures. The
    first version of the project used two partitions per exchange; a live run then showed the
    partition holding BNB and DOGE 2.2 s behind the one holding BTC and ETH.
    """
    trades = request.getfixturevalue(capture)

    def split_in_two(trade: Trade) -> int:
        first = {"binance": 0, "coinbase": 2}[trade.exchange]
        return first + zlib.crc32(trade.symbol.encode()) % 2

    def median(values: list[int]) -> int:
        return sorted(values)[(len(values) - 1) // 2]

    assert median(watermark_holdback_ms(trades, _exchange_layout)) == one_per_exchange_ms
    assert median(watermark_holdback_ms(trades, split_in_two)) == two_per_exchange_ms
    assert all(len(partitions) == 1 for partitions in EXCHANGE_PARTITIONS.values())


def test_sentinel_time_is_past_the_last_window_plus_any_reasonable_bound():
    trades = [make_trade(1_798_128_480_000 + 30_500, 1.0)]
    at = sentinel_time(trades)
    last_window_end = window_start(trades[0].event_time, MINUTE_MS) + MINUTE_MS
    assert at == last_window_end + MINUTE_MS
    assert at - 59_000 > last_window_end - 1  # a watermark bound of up to 59 s still closes it


def test_rebase_keeps_window_alignment_and_candle_values(sample_trades):
    subset = sample_trades[:5_000]
    now = 1_900_000_012_345
    shifted = rebase(subset, now)
    shift = shifted[0].event_time - subset[0].event_time
    assert shift % MINUTE_MS == 0
    newest = max(t.event_time for t in shifted)
    assert window_start(now, MINUTE_MS) - 2 * MINUTE_MS < newest < window_start(now, MINUTE_MS)
    before = reference_candles(subset, MINUTE_MS)
    after = reference_candles(shifted, MINUTE_MS)
    assert len(before) == len(after)
    for (exchange, symbol, start), candle in before.items():
        moved = after[(exchange, symbol, start + shift)]
        assert (moved.open, moved.high, moved.low, moved.close) == (
            candle.open, candle.high, candle.low, candle.close,
        )  # fmt: skip
        assert moved.volume == candle.volume
        assert moved.trade_count == candle.trade_count


def test_live_rebase_dates_every_trade_at_the_moment_it_is_replayed(sample_trades):
    subset = sample_trades[:5_000]
    now = 1_900_000_012_345
    shifted = rebase(subset, now, live=True)
    assert min(t.ingest_time for t in shifted) == now
    # One constant shift: the recorded delays and the pacing are untouched.
    shifts = {(s.event_time - t.event_time, s.ingest_time - t.ingest_time)
              for s, t in zip(shifted, subset, strict=True)}  # fmt: skip
    assert len(shifts) == 1
    assert [t.trade_id for t in shifted] == [t.trade_id for t in subset]


def test_replay_produces_in_order_to_the_right_partition_then_one_sentinel_each():
    trades = [
        make_trade(1_798_128_480_100, 1.0, trade_id=1, exchange="binance", symbol="BTC-USDT"),
        make_trade(1_798_128_480_200, 2.0, trade_id=2, exchange="coinbase", symbol="BTC-USD"),
        make_trade(1_798_128_480_300, 3.0, trade_id=3, exchange="binance", symbol="BNB-USDT"),
    ]
    producer = FakeProducer()
    result = replay(trades, producer)
    assert (result.trades, result.sentinels) == (3, TRADES_RAW_PARTITIONS)
    data, sentinels = producer.records[:3], producer.records[3:]
    assert [record["trade_id"] for _, _, record, _ in data] == ["1", "2", "3"]
    assert [key for _, key, _, _ in data] == ["BTC-USDT", "BTC-USD", "BNB-USDT"]
    assert [partition for _, _, _, partition in data] == [
        trade_partition("binance", "BTC-USDT"),
        trade_partition("coinbase", "BTC-USD"),
        trade_partition("binance", "BNB-USDT"),
    ]
    assert sorted(partition for _, _, _, partition in sentinels) == list(
        range(TRADES_RAW_PARTITIONS)
    )
    assert {record["exchange"] for _, _, record, _ in sentinels} == {"sentinel"}
    assert {record["event_time"] for _, _, record, _ in sentinels} == {result.sentinel_time}
    assert len({record["trade_id"] for _, _, record, _ in sentinels}) == TRADES_RAW_PARTITIONS


def test_replay_without_sentinel_leaves_the_stream_open():
    producer = FakeProducer()
    result = replay([make_trade(1_798_128_480_100, 1.0)], producer, with_sentinel=False)
    assert result.sentinels == 0
    assert result.sentinel_time is None
    assert len(producer.records) == 1


def test_replay_reports_delivery_errors():
    producer = FakeProducer()
    producer.errors = 1
    with pytest.raises(RuntimeError, match="replay incomplete"):
        replay([make_trade(1_798_128_480_100, 1.0)], producer)


def test_paced_replay_follows_recorded_receive_times(monkeypatch):
    clock = {"now": 100.0}
    sleeps: list[float] = []

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        clock["now"] += seconds

    monkeypatch.setattr("pipeline.replay.replayer.time.monotonic", lambda: clock["now"])
    monkeypatch.setattr("pipeline.replay.replayer.time.sleep", fake_sleep)
    trades = [make_trade(t, 1.0, trade_id=i) for i, t in enumerate((1_000, 2_000, 2_000, 4_000))]
    assert list(paced(trades, speed=2.0)) == trades
    # ingest times are 1 s, 0 s and 2 s apart; at double speed: 0.5 s, nothing, 1 s.
    assert sleeps == pytest.approx([0.5, 1.0])
    sleeps.clear()
    assert list(paced(trades, speed=0)) == trades
    assert sleeps == []
