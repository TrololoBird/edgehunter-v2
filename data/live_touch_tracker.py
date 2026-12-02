"""Bounded intraminute paths for instruments with active statistical plans."""

from collections import OrderedDict
import math

MINUTE_MS = 60_000
_PATH_LIMIT = 32_000


def validated_path(candle, trades):
    """Use only complete observed paths with the candle's exact OHLC extremes."""
    ordered = sorted(set(trades))
    if not ordered or any(right[1] != left[1] + 1 for left, right in zip(ordered, ordered[1:])):
        return ()
    prices = [price for _, _, price in ordered]
    levels = (prices[0], max(prices), min(prices), prices[-1])
    if not all(math.isclose(actual, expected, rel_tol=1e-9)
               for actual, expected in zip(levels, (candle.open, candle.high, candle.low, candle.close))):
        return ()
    return tuple((stamp, price) for stamp, _, price in ordered)


class ActiveTradeTouchTracker:
    def __init__(self):
        self._by_symbol = {}

    def activate(self, symbol):
        self._by_symbol.setdefault(symbol, OrderedDict())

    def set_active(self, symbols):
        active = set(symbols)
        self._by_symbol = {symbol: self._by_symbol.get(symbol, OrderedDict()) for symbol in active}

    def observe(self, symbol, stamp, trade_id, price):
        minutes = self._by_symbol.get(symbol)
        if minutes is None or price is None or price <= 0:
            return
        try:
            trade_id = int(trade_id)
        except (TypeError, ValueError):
            return
        minute = stamp // MINUTE_MS * MINUTE_MS
        if minutes and minute < next(reversed(minutes)):
            return
        trades = minutes.setdefault(minute, [])
        if len(trades) <= _PATH_LIMIT:
            trades.append((stamp, trade_id, price))
        if len(minutes) > 3:
            minutes.popitem(last=False)

    def path(self, symbol, candle):
        trades = self._by_symbol.get(symbol, {}).get(candle.ts_ms, ())
        return validated_path(candle, trades) if len(trades) <= _PATH_LIMIT else ()


def needs_intraminute_order(row, candle):
    levels = (row.get("entry_price"), row.get("sl_price"), row.get("tp1_price"), row.get("tp2_price"))
    if any(price is None for price in levels):
        return False
    entry, sl, tp1, tp2 = levels
    fill = row.get("entry_fill_px") or entry
    cost = row.get("cost_pct") or 0
    if row["direction"] == "LONG":
        return candle.high >= min(tp1, tp2) and candle.low <= max(sl, fill * (1 + cost))
    return candle.low <= max(tp1, tp2) and candle.high >= min(sl, fill * (1 - cost))
