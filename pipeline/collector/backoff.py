"""Reconnect backoff: exponential, capped, with jitter."""

from __future__ import annotations

import random
from collections.abc import Callable


class Backoff:
    """Delays of base, base*factor, base*factor^2 ... capped at `cap`, each spread by jitter.

    Jitter matters even with two connections: after a network blip, every client of an exchange
    reconnects at once, and synchronised retries are how a public feed gets hammered.
    """

    def __init__(
        self,
        base: float = 1.0,
        cap: float = 60.0,
        factor: float = 2.0,
        jitter: float = 0.25,
        rng: Callable[[], float] = random.random,
    ) -> None:
        if base <= 0 or cap < base or factor < 1 or not 0 <= jitter < 1:
            raise ValueError("invalid backoff parameters")
        self._base = base
        self._cap = cap
        self._factor = factor
        self._jitter = jitter
        self._rng = rng
        self._attempt = 0

    @property
    def attempt(self) -> int:
        return self._attempt

    def next_delay(self) -> float:
        raw = min(self._cap, self._base * self._factor**self._attempt)
        self._attempt += 1
        spread = 1 + self._jitter * (2 * self._rng() - 1)  # in [1 - jitter, 1 + jitter)
        return raw * spread

    def reset(self) -> None:
        self._attempt = 0
