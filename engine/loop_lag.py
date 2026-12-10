"""Monotonic event-loop delay over a rolling minute."""

import asyncio
import math
from collections import deque


WINDOW_SECONDS = 60
SAMPLE_SECONDS = 0.25


class LoopLag:
    def __init__(self):
        self.samples = deque()
        self.started_at: float | None = None

    def observe(self, expected: float, now: float) -> None:
        self.samples.append((now, max(0.0, (now - expected) * 1000)))
        self._expire(now)

    def _expire(self, now: float) -> None:
        while self.samples and self.samples[0][0] <= now - WINDOW_SECONDS:
            self.samples.popleft()

    def metrics(self, now: float) -> dict:
        self._expire(now)
        values = sorted(value for _, value in self.samples)
        return {
            "loop_lag_max_ms": round(values[-1], 3) if values else None,
            "loop_lag_p95_ms": round(values[math.ceil(len(values) * .95) - 1], 3) if values else None,
        }

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        self.started_at = loop.time()
        while True:
            expected = loop.time() + SAMPLE_SECONDS
            await asyncio.sleep(SAMPLE_SECONDS)
            self.observe(expected, loop.time())
