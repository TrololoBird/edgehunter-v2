"""Unified trading rules shared across Course, SignalBook, ZoneWatch, and BingXVSTExecutor.

Single source of truth for:
1. Level invalidation / break: 2 consecutive closes beyond the outer zone boundary on the working TF.
2. Order TTL / expiration: min(6 * tf_ms, 24h) for LIMIT, 180s for next_open / MARKET.
3. Executable target_price: tp1_price for counter-trend / range (tp1_full=True), tp2_price for trend.
"""

from __future__ import annotations

from snapshot.store import TIMEFRAME_MS

NEXT_OPEN_TTL_MS = 180_000
LIMIT_MAX_TTL_MS = 24 * TIMEFRAME_MS["1h"]
LIMIT_TTL_BARS = 6
INVALIDATION_CONSECUTIVE_CLOSES = 2


def is_close_beyond_outer(close: float, outer: float, sign: int) -> bool:
    """Return True if a closed candle broke beyond the outer zone boundary."""
    return sign * (close - outer) < 0


def two_consecutive_closes_beyond(prev_close: float, curr_close: float, outer: float, sign: int) -> bool:
    """Unified level break rule: 2 consecutive closes beyond outer on the working timeframe."""
    return is_close_beyond_outer(prev_close, outer, sign) and is_close_beyond_outer(curr_close, outer, sign)


def order_ttl_ms(timeframe: str, entry_mode: str = "limit") -> int:
    """Unified order TTL: 180s for next_open/MARKET, min(6 * tf_ms, 24h) for LIMIT."""
    mode = entry_mode.lower()
    if mode in ("next_open", "market"):
        return NEXT_OPEN_TTL_MS
    tf_ms = TIMEFRAME_MS.get(timeframe, TIMEFRAME_MS["15m"])
    return min(LIMIT_TTL_BARS * tf_ms, LIMIT_MAX_TTL_MS)


def order_expiry_ms(created_at_ms: int, timeframe: str, entry_mode: str = "limit") -> int:
    """Absolute expiration timestamp (ms) for an order/signal."""
    return int(created_at_ms) + order_ttl_ms(timeframe, entry_mode)


def resolve_target_price(
    *,
    tp1_price: float | None,
    tp2_price: float | None,
    tp1_full: bool,
) -> float | None:
    """Single executable take-profit price (100% of position volume)."""
    if tp1_full:
        return tp1_price
    return tp2_price if tp2_price is not None else tp1_price
