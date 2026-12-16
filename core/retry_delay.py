"""Randomized retry spacing; never used to make a trade decision."""

from random import SystemRandom

_jitter = SystemRandom()


def jitter_uniform(low: float, high: float) -> float:
    return _jitter.uniform(low, high)
