"""Bounded intraminute paths for instruments with active statistical plans."""

from collections import OrderedDict
from dataclasses import dataclass
import math

MINUTE_MS = 60_000
_PATH_LIMIT = 32_000


@dataclass(slots=True)
class _EntryWatch:
    signal_id: str
    sign: int
    price: float
    admitted_at_ms: int
    first_touch_ms: int | None = None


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
        self._entry_watches = {}

    def activate(self, symbol):
        self._by_symbol.setdefault(symbol, OrderedDict())

    def set_active(self, symbols):
        active = set(symbols)
        self._by_symbol = {symbol: self._by_symbol.get(symbol, OrderedDict()) for symbol in active}
        self._entry_watches = {symbol: watch for symbol, watch in self._entry_watches.items() if symbol in active}

    def watch_entry(self, signal_id: str, symbol: str, direction: str, entry: float, admitted_at_ms: int) -> None:
        self.activate(symbol)
        current = self._entry_watches.get(symbol)
        if current is None or current.signal_id != signal_id:
            self._entry_watches[symbol] = _EntryWatch(
                signal_id, 1 if direction == "LONG" else -1, entry, admitted_at_ms,
            )

    def entry_touch(self, signal_id: str, symbol: str) -> int | None:
        watch = self._entry_watches.get(symbol)
        return watch.first_touch_ms if watch is not None and watch.signal_id == signal_id else None

    def observe(self, symbol, stamp, trade_id, price):
        minutes = self._by_symbol.get(symbol)
        if minutes is None or price is None or price <= 0:
            return
        try:
            trade_id = int(trade_id)
        except (TypeError, ValueError):
            return
        watch = self._entry_watches.get(symbol)
        if (watch is not None and stamp >= watch.admitted_at_ms
                and watch.sign * (price - watch.price) <= 0
                and (watch.first_touch_ms is None or stamp < watch.first_touch_ms)):
            watch.first_touch_ms = stamp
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


def may_touch_plan(row, candle):
    entry, sl, tp1, tp2 = (row.get(key) for key in ("entry_price", "sl_price", "tp1_price", "tp2_price"))
    if any(level is None for level in (entry, sl, tp1, tp2)):
        return False
    sign = 1 if row["direction"] == "LONG" else -1
    worst = candle.low if sign > 0 else candle.high
    best = candle.high if sign > 0 else candle.low
    fill = row.get("entry_fill_px") or entry
    adverse = (entry if row["state"] == "PENDING" else
               fill * (1 + sign * (row.get("cost_pct") or 0)))
    return sign * (worst - adverse) <= 0 or sign * (best - tp1) >= 0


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
