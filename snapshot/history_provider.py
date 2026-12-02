"""Resolve closed candles through memory, the archive, and a bounded recovery callback."""

from pathlib import Path

from snapshot.store import TIMEFRAME_MS
from storage.parquet_recorder import read_closed_candles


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

    def candles(self, symbol, timeframe, *, as_of_ms, max_items, require_taker_buy_quote=False):
        width = TIMEFRAME_MS[timeframe]
        return self.window(
            symbol, timeframe, start_ms=as_of_ms - (max_items + 1) * width, end_ms=as_of_ms,
            require_taker_buy_quote=require_taker_buy_quote,
        )[-max_items:]

    @staticmethod
    def _quality(candle):
        return int(candle.quote_volume is not None) + int(candle.taker_buy_quote is not None)
