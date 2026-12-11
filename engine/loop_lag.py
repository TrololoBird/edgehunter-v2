"""Monotonic event-loop delay over a rolling minute."""

import asyncio
import faulthandler
import math
import sys
import threading
import time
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

    async def run_with_stall_diagnostics(self) -> None:
        faulthandler.enable()
        stop = threading.Event()
        heartbeat = time.monotonic()

        def monitor() -> None:
            reported_tick = None
            while not stop.wait(2.0):
                tick = heartbeat
                age = time.monotonic() - tick
                if age >= 12 and tick != reported_tick:
                    reported_tick = tick
                    print(f"EVENT_LOOP_STALL heartbeat_age_s={age:.1f}", file=sys.stderr, flush=True)
                    faulthandler.dump_traceback(file=sys.stderr, all_threads=True)

        def touch() -> None:
            nonlocal heartbeat
            heartbeat = time.monotonic()

        watcher = threading.Thread(target=monitor, name="event-loop-stall", daemon=True)
        watcher.start()
        try:
            await self.run(touch)
        finally:
            stop.set()

    async def run(self, on_tick=None) -> None:
        loop = asyncio.get_running_loop()
        self.started_at = loop.time()
        while True:
            expected = loop.time() + SAMPLE_SECONDS
            await asyncio.sleep(SAMPLE_SECONDS)
            self.observe(expected, loop.time())
            if on_tick is not None:
                on_tick()
