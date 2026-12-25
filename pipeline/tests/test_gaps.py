from __future__ import annotations

from pipeline.collector.gaps import GapDetector, Sequence


def test_first_trade_sets_the_baseline():
    detector = GapDetector()
    assert detector.observe("binance", "BTC-USDT", 100).kind is Sequence.FIRST
    assert (detector.gaps, detector.missed, detector.duplicates) == (0, 0, 0)


def test_consecutive_ids_are_in_order():
    detector = GapDetector()
    detector.observe("binance", "BTC-USDT", 100)
    assert detector.observe("binance", "BTC-USDT", 101).kind is Sequence.IN_ORDER
    assert detector.observe("binance", "BTC-USDT", 102).kind is Sequence.IN_ORDER
    assert detector.gaps == 0


def test_jump_forward_is_a_gap_and_counts_the_missing_trades():
    detector = GapDetector()
    detector.observe("coinbase", "BTC-USD", 10)
    seen = detector.observe("coinbase", "BTC-USD", 15)
    assert seen.kind is Sequence.GAP
    assert seen.missed == 4  # 11, 12, 13, 14
    assert (detector.gaps, detector.missed) == (1, 4)
    # The stream resumes from the new id.
    assert detector.observe("coinbase", "BTC-USD", 16).kind is Sequence.IN_ORDER


def test_repeated_or_older_id_is_a_duplicate_and_does_not_move_the_baseline():
    detector = GapDetector()
    detector.observe("binance", "BTC-USDT", 100)
    detector.observe("binance", "BTC-USDT", 101)
    assert detector.observe("binance", "BTC-USDT", 101).kind is Sequence.DUPLICATE
    assert detector.observe("binance", "BTC-USDT", 90).kind is Sequence.DUPLICATE
    assert detector.duplicates == 2
    assert detector.observe("binance", "BTC-USDT", 102).kind is Sequence.IN_ORDER


def test_markets_are_tracked_independently():
    detector = GapDetector()
    detector.observe("binance", "BTC-USDT", 100)
    detector.observe("binance", "ETH-USDT", 5)
    detector.observe("coinbase", "BTC-USD", 100)
    assert detector.observe("binance", "ETH-USDT", 6).kind is Sequence.IN_ORDER
    assert detector.observe("coinbase", "BTC-USD", 101).kind is Sequence.IN_ORDER
    assert detector.observe("binance", "BTC-USDT", 103).missed == 2
    assert detector.gaps == 1


def test_reset_forgets_one_exchange_only():
    detector = GapDetector()
    detector.observe("binance", "BTC-USDT", 100)
    detector.observe("coinbase", "BTC-USD", 100)
    detector.reset("binance")
    assert detector.observe("binance", "BTC-USDT", 500).kind is Sequence.FIRST
    assert detector.observe("coinbase", "BTC-USD", 101).kind is Sequence.IN_ORDER


def test_clean_capture_has_no_gap(sample_trades):
    detector = GapDetector()
    for trade in sample_trades:
        detector.observe(trade.exchange, trade.symbol, int(trade.trade_id))
    assert (detector.gaps, detector.missed, detector.duplicates) == (0, 0, 0)


def test_recorded_reconnect_is_detected_as_gaps(incident_trades):
    """The incident capture contains a real Binance disconnect: the hole must be counted."""
    detector = GapDetector()
    by_exchange = {"binance": 0, "coinbase": 0}
    for trade in incident_trades:
        seen = detector.observe(trade.exchange, trade.symbol, int(trade.trade_id))
        by_exchange[trade.exchange] += seen.missed
    assert detector.gaps == 6  # one per Binance market
    assert by_exchange == {"binance": 9816, "coinbase": 0}
    assert detector.duplicates == 0
