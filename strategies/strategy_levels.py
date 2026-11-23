"""Small shared helpers for the initial close-confirmed v2 playbooks."""
from __future__ import annotations

import math
from typing import Iterable, Optional


def closed_bars(rows: Iterable, duration_ms: int, now_ms: int):
    source = () if rows is None else rows
    return [list(r) for r in source if len(r) >= 5 and int(r[0]) + duration_ms <= now_ms]


def ls_share(value) -> Optional[float]:
    """Binance longShortRatio is long accounts / short accounts; return long-account share."""
    try:
        ratio = float(value)
        return ratio / (1.0 + ratio) if math.isfinite(ratio) and ratio >= 0 else None
    except (TypeError, ValueError):
        return None


def level_bounds(level) -> tuple[float, float]:
    p = float(level.price)
    body = getattr(level, 'body', None)
    return (min(p, float(body)), max(p, float(body))) if body is not None else (p, p)


def price_targets(levels, entry: float, direction: int, count: int = 3):
    candidates = sorted({float(x.price) for x in levels
                         if math.isfinite(float(x.price)) and direction * (float(x.price) - entry) > 0},
                        reverse=direction < 0)
    return candidates[:count]
