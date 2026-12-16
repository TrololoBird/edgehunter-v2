"""Bounded intraminute paths for instruments with active statistical plans."""

from collections import OrderedDict
from dataclasses import dataclass
import math

MINUTE_MS = 60_000
_PATH_LIMIT = 32_000
_PATH_MINUTES = 3


@dataclass(slots=True)
class _EntryWatch:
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
        self._entry_watches: dict[tuple[str, str], _EntryWatch] = {}

    @property
    def active_symbols(self) -> frozenset[str]:
        return frozenset(self._by_symbol)

    def activate(self, symbol):
        self._by_symbol.setdefault(symbol, OrderedDict())

    def set_active(self, symbols):
        active = set(symbols)
        self._by_symbol = {symbol: self._by_symbol.get(symbol, OrderedDict()) for symbol in active}
        self._entry_watches = {key: watch for key, watch in self._entry_watches.items() if key[0] in active}

    def active_signal_scan(self):
        return self.active_symbols, frozenset(self._entry_watches)

    def set_active_signals(self, signals, *, scan=None):
        active = set(signals)
        symbols = {symbol for symbol, _ in active}
        if scan is not None:
            prior_symbols, prior_watches = scan
            # Admissions can install a watch while the DB read is in flight.
            active.update(self._entry_watches.keys() - prior_watches)
            symbols.update(self._by_symbol.keys() - prior_symbols)
            symbols.update(symbol for symbol, _ in active)
        self.set_active(symbols)
        self._entry_watches = {key: watch for key, watch in self._entry_watches.items() if key in active}

    def watch_entry(self, signal_id: str, symbol: str, direction: str, entry: float, admitted_at_ms: int) -> None:
        self.activate(symbol)
        key = symbol, signal_id
        if key not in self._entry_watches:
            self._entry_watches[key] = _EntryWatch(1 if direction == "LONG" else -1, entry, admitted_at_ms)

    def entry_touch(self, signal_id: str, symbol: str) -> int | None:
        watch = self._entry_watches.get((symbol, signal_id))
        return watch.first_touch_ms if watch is not None else None

    def observe(self, symbol, stamp, trade_id, price):
        minutes = self._by_symbol.get(symbol)
        if minutes is None or price is None or not math.isfinite(price) or price <= 0:
            return
        try:
            trade_id = int(trade_id)
        except (TypeError, ValueError):
            return
        for (watched_symbol, _), watch in self._entry_watches.items():
            if (watched_symbol == symbol and stamp >= watch.admitted_at_ms
                    and watch.sign * (price - watch.price) <= 0
                    and (watch.first_touch_ms is None or stamp < watch.first_touch_ms)):
                watch.first_touch_ms = stamp
        minute = stamp // MINUTE_MS * MINUTE_MS
        latest = next(reversed(minutes)) if minutes else minute
        if minute < latest and (minute not in minutes or latest - minute >= _PATH_MINUTES * MINUTE_MS):
            return
        trades = minutes.setdefault(minute, {})
        if len(trades) <= _PATH_LIMIT:
            trades.setdefault(trade_id, (stamp, trade_id, price))
        cutoff = minute - (_PATH_MINUTES - 1) * MINUTE_MS
        while next(iter(minutes)) < cutoff:
            minutes.popitem(last=False)

    def path(self, symbol, candle):
        minutes = self._by_symbol.get(symbol, {})
        start = candle.ts_ms
        trades = minutes.get(start, {})
        if not trades or len(trades) > _PATH_LIMIT:
            return ()
        first, last = min(trades), max(trades)
        before = minutes.get(start - MINUTE_MS, {}).get(first - 1)
        after = minutes.get(start + MINUTE_MS, {}).get(last + 1)
        if before is None or after is None:
            return ()
        # A consistent OHLC can still come from a truncated WebSocket minute.
        # Require adjoining aggregate IDs observed on either side of the minute.
        return validated_path(candle, trades.values())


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
    sign = 1 if row["direction"] == "LONG" else -1
    best, worst = (candle.high, candle.low) if sign > 0 else (candle.low, candle.high)
    be = fill * (1 + sign * cost)
    target = min(tp1, tp2) if sign > 0 else max(tp1, tp2)
    if sign * (best - target) >= 0 and (sign * (worst - sl) <= 0 or sign * (worst - be) <= 0):
        return True
    if row.get("state") != "IN_TRADE":
        return False
    one_r = fill + sign * abs(fill - sl)
    # For Track C the +1R trigger can occur before either configured target.
    return (sign * (candle.open - one_r) < 0 <= sign * (best - one_r)
            and sign * (worst - be) <= 0 < sign * (candle.close - be))
