"""Market feed gap recovery operations."""

from __future__ import annotations
from typing import Any, TYPE_CHECKING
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


from core.retry_delay import jitter_uniform

logger = logging.getLogger(__name__)


class GapRecovery:

    if TYPE_CHECKING:
        def __getattr__(self, name: str) -> Any: ...
    async def signal_candles(self, symbol: str, *, start_ms: int, end_ms: int, history) -> SignalCandleWindow:
        async def fetch(symbol, timeframe, start, end):
            cutoff_ms = min(end, now_ms())
            rows = await self.transport.binance_klines(
                symbol, timeframe, limit=(end - start) // MINUTE_MS, start_ms=start, end_ms=end,
            )
            # REST pages can span known slots. Only the history resolver may select holes.
            return self._ingest_klines(symbol, timeframe, rows, as_of_ms=cutoff_ms, install=False)

        candles, recovered = await history.recover_window(
            symbol, "1m", start_ms=start_ms, end_ms=end_ms, fetch=fetch,
        )
        if recovered:
            # A final WS bar may have filled a hole while the REST request was in flight.
            stamps = {bar.ts_ms for bar in recovered}
            live = {
                bar.ts_ms: bar for bar in self.store.candles(
                    symbol, "1m", as_of_ms=end_ms, require_taker_buy_quote=False,
                ) if bar.ts_ms in stamps
            }
            if live:
                candles = tuple(live.get(bar.ts_ms, bar) for bar in candles)
                recovered = tuple(bar for bar in recovered if bar.ts_ms not in live)
            if recovered:
                self.store.merge_candles(symbol, "1m", recovered)
        return SignalCandleWindow(candles, recovered)

    def request_minute_repair(self, symbol: str, start_ms: int, end_ms: int) -> None:
        if symbol in self.symbols and start_ms < end_ms:
            self._queue_minute_gap(symbol, start_ms, end_ms)

    def _queue_minute_gap(self, symbol: str, start_ms: int, end_ms: int) -> None:
        previous = self._minute_gaps.get(symbol)
        if previous:
            start_ms, end_ms = min(start_ms, previous[0]), max(end_ms, previous[1])
        self._minute_gaps[symbol] = (start_ms, end_ms)
        self._gap_pending.set()

    def _queue_macro_gap(self, symbol: str, timeframe: str, start_ms: int, end_ms: int) -> None:
        if timeframe == "1m":
            self._queue_minute_gap(symbol, start_ms, end_ms)
            return
        if timeframe not in ("5m", "15m", "1h", "4h", "1d", "1w") or start_ms >= end_ms:
            return
        key = (symbol, timeframe)
        previous = self._macro_gaps.get(key)
        if previous:
            start_ms, end_ms = min(start_ms, previous[0]), max(end_ms, previous[1])
        self._macro_gaps[key] = (start_ms, end_ms)
        self._gap_pending.set()

    async def _publish_recovered_macro_bars(self, symbol, timeframe, bars, width, *, archive_rows):
        if not bars:
            return
        self.store.merge_candles(symbol, timeframe, bars)
        if self.on_recovered_candles is not None:
            await self.on_recovered_candles(symbol, timeframe, archive_rows)
        for bar in bars:
            self._publish_structure_close(symbol, timeframe, bar.ts_ms + width)

    def _try_rollup_macro_buckets(self, symbol, timeframe, start_ms, end_ms, width):
        rolled, missing = [], []
        for bucket_start in range(start_ms, end_ms, width):
            bar = (self.store._rollup_closed_bucket(symbol, timeframe, bucket_start + width)
                   if timeframe not in {"1d", "1w"} else None)
            if bar is not None:
                rolled.append(bar)
            else:
                missing.append(bucket_start)
        return rolled, missing

    async def _repair_macro_gap(self, symbol: str, timeframe: str, start_ms: int, end_ms: int) -> int:
        width = TIMEFRAME_MS[timeframe]
        if start_ms >= end_ms:
            return end_ms
        # 1) Try resampling from continuous 1m archive first.
        rolled, still_missing = self._try_rollup_macro_buckets(symbol, timeframe, start_ms, end_ms, width)
        await self._publish_recovered_macro_bars(symbol, timeframe, rolled, width, archive_rows=tuple(rolled))
        if not still_missing:
            return end_ms
        # 2) REST-backfill remaining gaps for this timeframe.
        rest_start = still_missing[0]
        rest_end = min(end_ms, rest_start + 499 * width)
        limit = max(1, (rest_end - rest_start) // width)
        rows = await self.transport.binance_klines(
            symbol, timeframe, limit=limit, start_ms=rest_start, end_ms=rest_end,
        )
        recovered = tuple(
            bar for bar in self._ingest_klines(symbol, timeframe, rows, as_of_ms=rest_end, install=False)
            if rest_start <= bar.ts_ms < rest_end and (bar.ts_ms - rest_start) % width == 0
        )
        await self._publish_recovered_macro_bars(symbol, timeframe, recovered, width, archive_rows=recovered)
        present = {bar.ts_ms for bar in self.store.candles(symbol, timeframe, as_of_ms=rest_end, max_items=500, require_taker_buy_quote=False)}
        first_missing = next((ts for ts in range(rest_start, rest_end, width) if ts not in present), rest_end)
        self.minute_counts["macro_gap_rest_candles"] += len(recovered)
        return first_missing

    async def _archive_repaired_minutes(self, symbol, recovered):
        self.store.merge_candles(symbol, "1m", recovered)
        if self.on_recovered_candles is not None:
            await self.on_recovered_candles(symbol, "1m", recovered)
        for tf, group in self.store.repair_rollups_from_1m(symbol, recovered, as_of_ms=now_ms()).items():
            if self.on_recovered_candles is not None:
                await self.on_recovered_candles(symbol, tf, group)
            for bar in group:
                self._publish_structure_close(symbol, tf, bar.ts_ms + TIMEFRAME_MS[tf])

    def _refresh_repaired_minute_history(self, symbol, by_stamp, *, tracked):
        merged = dict(by_stamp)
        if tracked:
            merged.update({bar.ts_ms: bar for bar in self.store.candles(
                symbol, "1m", as_of_ms=now_ms(), max_items=60,
            )})
        merged.update({bar.ts_ms: bar for bar in self._minute_history.get(symbol, ())})
        history = deque((merged[ts] for ts in sorted(merged)[-60:]), maxlen=60)
        if not history:
            return
        self._minute_history[symbol] = history
        baseline = MinuteBaseline.from_bars(tuple(history))
        if baseline is not None:
            self._minute_baselines[symbol] = baseline
        else:
            self._minute_baselines.pop(symbol, None)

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
            await self._archive_repaired_minutes(symbol, recovered)
        self._refresh_repaired_minute_history(symbol, by_stamp, tracked=tracked)
        first_missing = next((ts for ts in range(start_ms, chunk_end, MINUTE_MS) if ts not in by_stamp), chunk_end)
        if first_missing < chunk_end:
            self.minute_counts["gap_partial_responses"] += 1
        self.minute_counts["gap_rest_candles"] += len(recovered)
        return first_missing

    def _next_gap(self, retries, clock):
        symbol = next((s for s in self._minute_gaps if retries.get((s, "1m"), (0, 0))[0] <= clock), None)
        if symbol is not None:
            return (symbol, "1m"), self._minute_gaps, symbol
        macro = next((k for k in self._macro_gaps if retries.get(k, (0, 0))[0] <= clock), None)
        if macro is not None:
            return macro, self._macro_gaps, macro
        return None

    async def _wait_for_gap(self, retries, clock):
        delays = [retries[(s, "1m")][0] - clock for s in self._minute_gaps if (s, "1m") in retries]
        delays.extend(retries[k][0] - clock for k in self._macro_gaps if k in retries)
        try:
            await asyncio.wait_for(self._gap_pending.wait(), timeout=min(delays, default=None))
        except TimeoutError:
            return  # The next retry is due; the scheduler will poll both queues again.

    async def _repair_one_gap(self, name, timeframe, start, end):
        if timeframe == "1m":
            self._gap_inflight = name
        try:
            if timeframe == "1m":
                return await self._repair_minute_gap(name, start, end)
            return await self._repair_macro_gap(name, timeframe, start, end)
        except asyncio.CancelledError:
            self._gap_pending.set()
            raise
        except Exception as exc:
            self._rest_errors += 1
            self.minute_counts["gap_retry_errors"] += 1
            logger.warning("%s gap recovery failed for %s: %s", timeframe, name, exc)
            return start
        finally:
            self._gap_inflight = None

    def _record_gap_progress(self, queue, queue_key, retries, key, start, advanced):
        current_start, current_end = queue[queue_key]
        if current_start >= start:
            if advanced >= current_end:
                del queue[queue_key]
            else:
                queue[queue_key] = (max(current_start, advanced), current_end)
        recovered_count = "gaps_recovered" if key[1] == "1m" else "macro_gaps_recovered"
        if queue_key not in queue:
            retries.pop(key, None)
            self.minute_counts[recovered_count] += 1
        else:
            count = retries.get(key, (0, 0))[1] + 1 if advanced <= start else 0
            delay = min(60.0, 2 ** min(count, 6)) * jitter_uniform(0.85, 1.15) if count else 0.0
            retries[key] = (time.monotonic() + delay, count)

    async def _gap_recovery_loop(self) -> None:
        retries: dict[tuple[str, str], tuple[float, int]] = {}
        while not self._stop.is_set():
            self._gap_pending.clear()
            clock = time.monotonic()
            work = self._next_gap(retries, clock)
            if work is None:
                await self._wait_for_gap(retries, clock)
                continue
            key, queue, queue_key = work
            start, end = queue[queue_key]
            name, timeframe = key
            advanced = await self._repair_one_gap(name, timeframe, start, end)
            self._record_gap_progress(queue, queue_key, retries, key, start, advanced)
            await asyncio.sleep(0.05)
