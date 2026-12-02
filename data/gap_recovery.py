"""Market feed gap recovery operations."""

from __future__ import annotations
import asyncio
import logging
import math
import time
from collections import deque
from engine.microstructure import (
    MinuteBaseline,
)
from snapshot.store import TIMEFRAME_MS
from data.feed_values import MINUTE_MS, SignalCandleWindow, now_ms


logger = logging.getLogger(__name__)


class GapRecovery:
    async def signal_candles(self, symbol: str, *, start_ms: int, end_ms: int, history) -> SignalCandleWindow:
        async def fetch(symbol, timeframe, start, end):
            rows = await self.transport.binance_klines(
                symbol, timeframe, limit=(end - start) // MINUTE_MS, start_ms=start, end_ms=end,
            )
            return self._ingest_klines(symbol, timeframe, rows, as_of_ms=end)

        candles, recovered = await history.recover_window(
            symbol, "1m", start_ms=start_ms, end_ms=end_ms, fetch=fetch,
        )
        return SignalCandleWindow(candles, recovered)

    def _queue_minute_gap(self, symbol: str, start_ms: int, end_ms: int) -> None:
        previous = self._minute_gaps.get(symbol)
        if previous:
            start_ms, end_ms = min(start_ms, previous[0]), max(end_ms, previous[1])
        self._minute_gaps[symbol] = (start_ms, end_ms)
        self._gap_pending.set()

    async def _repair_minute_gap(self, symbol: str, start_ms: int, end_ms: int) -> int:
        tracked = symbol in self.symbols or symbol in self.hot_symbols
        if not tracked:
            # Other subscriptions only need their rolling minute alert history.
            start_ms = max(start_ms, now_ms() // MINUTE_MS * MINUTE_MS - 60 * MINUTE_MS)
        if start_ms >= end_ms:
            return end_ms
        chunk_end = min(end_ms, start_ms + 99 * MINUTE_MS)
        rows = await self.transport.binance_klines(
            symbol, "1m", limit=(chunk_end - start_ms) // MINUTE_MS, start_ms=start_ms, end_ms=chunk_end,
        )
        by_stamp = {
            bar.ts_ms: bar for bar in self._ingest_klines(symbol, "1m", rows, as_of_ms=chunk_end, install=False)
            if start_ms <= bar.ts_ms < chunk_end and bar.ts_ms % MINUTE_MS == 0
            and bar.quote_volume is not None and bar.taker_buy_quote is not None
            and 0 <= bar.taker_buy_quote <= bar.quote_volume < math.inf and bar.low > 0 and bar.volume >= 0
        }
        recovered = tuple(by_stamp[ts] for ts in sorted(by_stamp))
        if tracked and recovered:
            self.store.merge_candles(symbol, "1m", recovered)
            if self.on_recovered_candles is not None:
                await self.on_recovered_candles(symbol, "1m", recovered)
            for tf, group in self.store.repair_rollups_from_1m(symbol, recovered, as_of_ms=now_ms()).items():
                if self.on_recovered_candles is not None:
                    await self.on_recovered_candles(symbol, tf, group)
                for bar in group:
                    self._publish_structure_close(symbol, tf, bar.ts_ms + TIMEFRAME_MS[tf])
        merged = dict(by_stamp)
        if tracked:
            merged.update({bar.ts_ms: bar for bar in self.store.candles(
                symbol, "1m", as_of_ms=now_ms(), max_items=60,
            )})
        merged.update({bar.ts_ms: bar for bar in self._minute_history.get(symbol, ())})
        history = deque((merged[ts] for ts in sorted(merged)[-60:]), maxlen=60)
        if history:
            self._minute_history[symbol] = history
            baseline = MinuteBaseline.from_bars(tuple(history))
            if baseline is not None:
                self._minute_baselines[symbol] = baseline
            else:
                self._minute_baselines.pop(symbol, None)
        first_missing = next((ts for ts in range(start_ms, chunk_end, MINUTE_MS) if ts not in by_stamp), chunk_end)
        if first_missing < chunk_end:
            self.minute_counts["gap_partial_responses"] += 1
        self.minute_counts["gap_rest_candles"] += len(recovered)
        return first_missing

    async def _gap_recovery_loop(self) -> None:
        retries: dict[str, tuple[float, int]] = {}
        while not self._stop.is_set():
            self._gap_pending.clear()
            clock = time.monotonic()
            symbol = next((s for s in self._minute_gaps if retries.get(s, (0, 0))[0] <= clock), None)
            if symbol is None:
                delay = min((retries[s][0] - clock for s in self._minute_gaps), default=None)
                try:
                    await asyncio.wait_for(self._gap_pending.wait(), timeout=delay)
                except TimeoutError:
                    pass
                continue
            start, end = self._minute_gaps.pop(symbol)
            self._gap_inflight = symbol
            try:
                advanced = await self._repair_minute_gap(symbol, start, end)
            except Exception as exc:
                self._rest_errors += 1
                self.minute_counts["gap_retry_errors"] += 1
                logger.warning("1m gap recovery failed for %s: %s", symbol, exc)
                advanced = start
            finally:
                self._gap_inflight = None
            if advanced < end:
                count = retries.get(symbol, (0, 0))[1] + 1 if advanced <= start else 0
                retries[symbol] = (time.monotonic() + min(60, 2 ** min(count, 6)) if count else 0, count)
                self._queue_minute_gap(symbol, advanced, end)
            else:
                retries.pop(symbol, None)
                self.minute_counts["gaps_recovered"] += 1
            await asyncio.sleep(0.05)
