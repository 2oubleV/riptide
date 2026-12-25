from __future__ import annotations

import pytest

from pipeline.collector.backoff import Backoff


def test_delays_grow_exponentially_up_to_the_cap():
    backoff = Backoff(base=1, cap=30, factor=2, jitter=0)
    assert [backoff.next_delay() for _ in range(7)] == [1, 2, 4, 8, 16, 30, 30]


def test_reset_starts_over():
    backoff = Backoff(base=1, cap=30, factor=2, jitter=0)
    backoff.next_delay()
    backoff.next_delay()
    backoff.reset()
    assert backoff.attempt == 0
    assert backoff.next_delay() == 1


@pytest.mark.parametrize(("rng_value", "expected"), [(0.0, 7.5), (0.5, 10.0), (0.999999, 12.5)])
def test_jitter_spreads_the_delay_around_the_nominal_value(rng_value, expected):
    backoff = Backoff(base=10, cap=60, factor=2, jitter=0.25, rng=lambda: rng_value)
    assert backoff.next_delay() == pytest.approx(expected, rel=1e-5)


def test_jittered_delays_stay_within_bounds():
    backoff = Backoff(base=1, cap=60, factor=2, jitter=0.25)
    for attempt in range(20):
        nominal = min(60, 2**attempt)
        assert 0.75 * nominal <= backoff.next_delay() <= 1.25 * nominal


@pytest.mark.parametrize(
    "kwargs",
    [{"base": 0}, {"base": 5, "cap": 1}, {"factor": 0.5}, {"jitter": 1.0}, {"jitter": -0.1}],
)
def test_invalid_parameters_are_rejected(kwargs):
    with pytest.raises(ValueError, match="invalid backoff"):
        Backoff(**kwargs)
