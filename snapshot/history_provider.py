"""Resolve closed candles through memory, the archive, and a bounded recovery callback."""

import asyncio
import logging
from pathlib import Path

import polars as pl

from snapshot.store import FlowPoint, TIMEFRAME_MS
from storage.parquet_recorder import read_closed_candles, read_flow_bucketed


logger = logging.getLogger(__name__)


class CandleHistoryProvider:
    def __init__(self, path: str | Path, store=None):
        self.path = Path(path)
        self.store = store

    def window(self, symbol, timeframe, *, start_ms, end_ms, require_taker_buy_quote=False, memory=None):
        width = TIMEFRAME_MS[timeframe]
        if memory is None:
            memory = self.store.candles(
                symbol, timeframe, as_of_ms=end_ms, require_taker_buy_quote=False,
            ) if self.store is not None else ()
        rows = {
            candle.ts_ms: candle for candle in memory if start_ms <= candle.ts_ms <= end_ms - width
        }
        expected_count = max(0, (end_ms - start_ms) // width)
        incomplete = len(rows) < expected_count or any(
            candle.quote_volume is None or candle.taker_buy_quote is None for candle in rows.values()
        )
        if incomplete:
            for candidate in read_closed_candles(self.path, symbol, timeframe, start_ms, end_ms):
                current = rows.get(candidate.ts_ms)
                if current is None or self._quality(candidate) > self._quality(current):
                    rows[candidate.ts_ms] = candidate
        return tuple(
            rows[stamp] for stamp in sorted(rows)
            if not require_taker_buy_quote or self._quality(rows[stamp]) == 2
        )

    async def recover_window(self, symbol, timeframe, *, start_ms, end_ms, fetch):
        """Fill absent closed slots, preserving available RAM and archive data."""
        width = TIMEFRAME_MS[timeframe]
        opens = range(start_ms, end_ms - width + 1, width)
        if not opens:
            return (), ()
        memory = self.store.candles(
            symbol, timeframe, as_of_ms=end_ms, require_taker_buy_quote=False,
        ) if self.store is not None else ()
        try:
            cached = await asyncio.to_thread(
                self.window, symbol, timeframe, start_ms=start_ms, end_ms=end_ms, memory=memory,
            )
        except (OSError, pl.exceptions.PolarsError) as exc:
            logger.warning("Candle archive unavailable for %s %s: %s", symbol, timeframe, type(exc).__name__)
            cached = memory
        rows = {bar.ts_ms: bar for bar in cached if bar.ts_ms in opens}
        missing = set(opens) - rows.keys()
        recovered = await self._recover_missing(symbol, timeframe, width, missing, fetch)
        rows.update(recovered)
        return (tuple(rows[stamp] for stamp in opens if stamp in rows),
                tuple(recovered[stamp] for stamp in sorted(recovered)))

    @staticmethod
    async def _recover_missing(symbol, timeframe, width, missing, fetch):
        if not missing:
            return {}
        recovered = {}
        first, stop = min(missing), max(missing) + width
        for start in range(first, stop, 499 * width):
            end = min(start + 499 * width, stop)
            if not any(stamp in missing for stamp in range(start, end, width)):
                continue
            for bar in await fetch(symbol, timeframe, start, end):
                if start <= bar.ts_ms < end and bar.ts_ms in missing:
                    recovered[bar.ts_ms] = bar
        return recovered

    def candles(self, symbol, timeframe, *, as_of_ms, max_items, require_taker_buy_quote=False):
        if max_items <= 0:
            return ()
        width = TIMEFRAME_MS[timeframe]
        return self.window(
            symbol, timeframe, start_ms=as_of_ms - (max_items + 1) * width, end_ms=as_of_ms,
            require_taker_buy_quote=require_taker_buy_quote,
        )[-max_items:]

    def flow_bars(self, symbol: str, timeframe: str, *, start_ms: int, end_ms: int) -> tuple[FlowPoint, ...]:
        width = TIMEFRAME_MS[timeframe]
        return read_flow_bucketed(self.path, symbol, width, start_ms, end_ms)

    @staticmethod
    def _quality(candle):
        return int(candle.quote_volume is not None) + int(candle.taker_buy_quote is not None)
