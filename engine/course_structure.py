"""Deterministic closed-bar structure, ranges and fixed volume profiles."""

from __future__ import annotations

import math
from dataclasses import dataclass, replace
from functools import lru_cache
from statistics import median

from core.types import Candle, MarketSnapshot, StructureLevel, Zone
from snapshot.store import TIMEFRAME_MS

STRUCTURE_TFS = ("5m", "15m", "1h", "4h", "1d", "1w")
SENIOR_CHART_TFS = ("4h", "1d", "1w")
TF_RANK = {tf: index for index, tf in enumerate(STRUCTURE_TFS)}
LOOKBACK = 180
PIVOT_RIGHT = 2
LEVEL_CLUSTER_ATR = 0.35
LEVEL_PRIORITY = ("POC", "PP_TRUE", "STOP_VOLUME", "FLIP_POC", "PP_EARLY", "RANGE")


@dataclass(frozen=True, slots=True)
class Pivot:
    index: int
    side: int
    bar: Candle

    @property
    def price(self) -> float:
        return self.bar.high if self.side > 0 else self.bar.low


def closed_series(snapshot: MarketSnapshot, tf: str, *, lookback: int = LOOKBACK) -> tuple[Candle, ...]:
    width = TIMEFRAME_MS[tf]
    raw = getattr(snapshot, f"candles_{tf}") or ()
    if not raw:
        return ()
    if (
        isinstance(raw, tuple)
        and raw[-1].ts_ms + width <= snapshot.as_of_ms
        and all(raw[i].ts_ms < raw[i + 1].ts_ms for i in range(len(raw) - 1))
    ):
        rows = raw[-lookback:]
    else:
        rows = tuple(sorted(
            (b for b in raw if b.ts_ms + width <= snapshot.as_of_ms),
            key=lambda bar: bar.ts_ms,
        ))[-lookback:]
    if not rows or rows[-1].ts_ms + 2 * width <= snapshot.as_of_ms:
        return ()
    start = next((i + 1 for i in range(len(rows) - 2, -1, -1)
                  if rows[i + 1].ts_ms - rows[i].ts_ms != width), 0)
    return rows[start:]


@lru_cache(maxsize=512)
def confirmed_pivots(bars: tuple[Candle, ...]) -> tuple[Pivot, ...]:
    result = []
    for i in range(PIVOT_RIGHT, len(bars) - PIVOT_RIGHT):
        bar = bars[i]
        left, right = bars[i - PIVOT_RIGHT:i], bars[i + 1:i + PIVOT_RIGHT + 1]
        high = bar.high > max(c.high for c in left) and bar.high >= max(c.high for c in right)
        low = bar.low < min(c.low for c in left) and bar.low <= min(c.low for c in right)
        if high and low:
            high, low = bar.close < bar.open, bar.close > bar.open
        if high != low:
            result.append(Pivot(i, 1 if high else -1, bar))
    return tuple(result)


def atr14(bars: tuple[Candle, ...]) -> float | None:
    if len(bars) < 15:
        return None
    values = [max(b.high - b.low, abs(b.high - a.close), abs(b.low - a.close))
              for a, b in zip(bars, bars[1:])]
    atr = sum(values[:14]) / 14
    for value in values[14:]:
        atr += (value - atr) / 14
    return atr if math.isfinite(atr) and atr > 0 else None


def rsi14_series(bars: tuple[Candle, ...]) -> list[float | None]:
    closes = [bar.close for bar in bars]
    result: list[float | None] = [None] * len(closes)
    if len(closes) < 15:
        return result
    moves = [b - a for a, b in zip(closes, closes[1:])]
    gain = sum(max(0.0, d) for d in moves[:14]) / 14.0
    loss = sum(max(0.0, -d) for d in moves[:14]) / 14.0
    for i in range(14, len(closes)):
        if i > 14:
            delta = moves[i - 1]
            gain += (max(0.0, delta) - gain) / 14.0
            loss += (max(0.0, -delta) - loss) / 14.0
        total = gain + loss
        result[i] = (100.0 * gain / total) if total > 0 else 50.0
    return result


def rsi_trendline_broken(bars: tuple[Candle, ...], direction: str, *, lookback: int = 40) -> bool:
    """Detect an internal RSI(14) trendline break opposing the bounce direction."""
    if len(bars) < 20:
        return False
    rsi = rsi14_series(bars)
    last = len(bars) - 1
    last_rsi = rsi[last]
    if last_rsi is None or not math.isfinite(last_rsi):
        return False
    min_idx = max(14, len(bars) - lookback)
    pivots = confirmed_pivots(bars)
    if direction == "LONG":
        lows = [p for p in pivots if p.side < 0 and min_idx <= p.index < last and rsi[p.index] is not None]
        if len(lows) < 2:
            return False
        a, b = lows[-2], lows[-1]
        ra, rb = rsi[a.index], rsi[b.index]
        if ra is None or rb is None or b.index <= a.index or rb <= ra:
            return False
        projected = rb + (rb - ra) * (last - b.index) / (b.index - a.index)
        return last_rsi < projected
    if direction == "SHORT":
        highs = [p for p in pivots if p.side > 0 and min_idx <= p.index < last and rsi[p.index] is not None]
        if len(highs) < 2:
            return False
        a, b = highs[-2], highs[-1]
        ra, rb = rsi[a.index], rsi[b.index]
        if ra is None or rb is None or b.index <= a.index or rb >= ra:
            return False
        projected = rb + (rb - ra) * (last - b.index) / (b.index - a.index)
        return last_rsi > projected
    return False


def classical_rsi_divergence(bars: tuple[Candle, ...], direction: str, *, lookback: int = 60) -> str | None:
    """Detect classical RSI(14) convergence (LONG) or divergence (SHORT) on approach."""
    if len(bars) < 20:
        return None
    rsi = rsi14_series(bars)
    last = len(bars) - 1
    last_rsi = rsi[last]
    min_idx = max(14, len(bars) - lookback)
    pivots = confirmed_pivots(bars)
    if direction == "LONG":
        lows = [p for p in pivots if p.side < 0 and min_idx <= p.index < last and rsi[p.index] is not None]
        if len(lows) >= 2:
            a, b = lows[-2], lows[-1]
            ra, rb = rsi[a.index], rsi[b.index]
            if ra is not None and rb is not None and b.price < a.price and rb > ra:
                return "bullish"
        if lows and last_rsi is not None:
            ref = lows[-1]
            r_ref = rsi[ref.index]
            if r_ref is not None and bars[-1].low < ref.price and last_rsi > r_ref:
                return "bullish"
        return None
    if direction == "SHORT":
        highs = [p for p in pivots if p.side > 0 and min_idx <= p.index < last and rsi[p.index] is not None]
        if len(highs) >= 2:
            a, b = highs[-2], highs[-1]
            ra, rb = rsi[a.index], rsi[b.index]
            if ra is not None and rb is not None and b.price > a.price and rb < ra:
                return "bearish"
        if highs and last_rsi is not None:
            ref = highs[-1]
            r_ref = rsi[ref.index]
            if r_ref is not None and bars[-1].high > ref.price and last_rsi < r_ref:
                return "bearish"
        return None
    return None


def senior_timeframes(tf: str) -> tuple[str, ...]:
    return STRUCTURE_TFS[TF_RANK[tf] + 1:TF_RANK[tf] + 3]


def structural_trend(pivots: tuple[Pivot, ...], bars: tuple[Candle, ...] = ()) -> int:
    highs = [p.price for p in pivots if p.side > 0]
    lows = [p.price for p in pivots if p.side < 0]
    if len(highs) < 2 or len(lows) < 2:
        return 0
    atr = atr14(bars) if bars else None
    min_step = 0.5 * atr if atr is not None and atr > 0 else 0.0
    if highs[-1] - highs[-2] >= min_step and lows[-1] - lows[-2] >= min_step and highs[-1] > highs[-2] and lows[-1] > lows[-2]:
        return 0 if bars and bars[-1].close < lows[-1] else 1
    if highs[-2] - highs[-1] >= min_step and lows[-2] - lows[-1] >= min_step and highs[-1] < highs[-2] and lows[-1] < lows[-2]:
        return 0 if bars and bars[-1].close > highs[-1] else -1
    return 0


@lru_cache(maxsize=512)
def fixed_profile(bars: tuple[Candle, ...], low: float, high: float) -> tuple[float, float, float, float] | None:
    width = (high - low) / 48
    if width <= 0:
        return None
    weights = [0.0] * 48
    def allocate(left, right, value):
        start, end = max(low, left), min(high, right)
        if end < start or value <= 0:
            return
        first, last = min(47, int((start - low) / width)), min(47, int((end - low) / width))
        if start == end:
            weights[first] += value
            return
        for index in range(first, last + 1):
            overlap = min(end, low + (index + 1) * width) - max(start, low + index * width)
            weights[index] += value * max(0, overlap) / (end - start)

    for bar in bars:
        if not math.isfinite(bar.volume) or bar.volume < 0:
            return None
        lower, upper = sorted((bar.open, bar.close))
        allocate(lower, upper, .70 * bar.volume)
        tails = (lower - bar.low) + (bar.high - upper)
        if tails > 0:
            allocate(bar.low, lower, .30 * bar.volume * (lower - bar.low) / tails)
            allocate(upper, bar.high, .30 * bar.volume * (bar.high - upper) / tails)
        else:
            allocate(lower, upper, .30 * bar.volume)
    return _profile_levels(weights, low, width)


def _profile_levels(weights, low, width):
    total = sum(weights)
    if total <= 0:
        return None
    peak = left = right = max(range(48), key=weights.__getitem__)
    share = weights[peak]
    while share < 0.7 * total and (left > 0 or right < 47):
        if left > 0 and (right == 47 or weights[left - 1] >= weights[right + 1]):
            left -= 1
            share += weights[left]
        else:
            right += 1
            share += weights[right]
    return low + (peak + .5) * width, low + left * width, low + (right + 1) * width, share / total


def base_profile(bars, low, high, width_ms, minutes):
    width = (high - low) / 48
    if width <= 0:
        return None
    timestamps = range(bars[0].ts_ms, bars[-1].ts_ms + width_ms, 60_000)
    if len(timestamps) <= len(minutes) and all(stamp in minutes for stamp in timestamps):
        weights = [0.0] * 48
        for stamp in timestamps:
            bar = minutes[stamp]
            location = (bar.high + bar.low + bar.close) / 3
            if low <= location <= high:
                weights[min(47, int((location - low) / width))] += bar.quote_volume
        if result := _profile_levels(weights, low, width):
            return result, "typical_price_1m_quote_volume", 100.0
    fallback = fixed_profile(bars, low, high)
    if fallback is None:
        return None
    smaller, larger = sorted((timestamps, minutes), key=len)
    covered = sum(stamp in larger for stamp in smaller)
    return fallback, "body70_wicks30", 100 * covered / len(timestamps)


def _two_bodies(a: Candle, b: Candle, boundary: float, sign: int) -> bool:
    return all(sign * (p - boundary) > 0 for p in (a.open, a.close, b.open, b.close))


ZONE_HEIGHT_FRACTION = {"5m": 0.06, "15m": 0.06, "1h": 0.10, "4h": 0.14, "1d": 0.18}


def compact_zone(tf: str, low: float, high: float, atr: float) -> bool:
    cap = ZONE_HEIGHT_FRACTION.get(tf)
    return (cap is not None and all(math.isfinite(value) for value in (low, high, atr))
            and low > 0 and atr > 0 and 0 < high - low <= min(3.5 * atr, cap * (low + high) / 2))


def can_merge_ranges(tf: str, low: float, high: float, atr: float, intervening: tuple[Candle, ...]) -> bool:
    return compact_zone(tf, low, high, atr) and all(
        bar.low >= low - 1.5 * atr and bar.high <= high + 1.5 * atr for bar in intervening
    )


def structure_bounds(meta: StructureLevel) -> tuple[float, float]:
    return (meta.wick_low if meta.wick_low is not None else meta.base_low,
            meta.wick_high if meta.wick_high is not None else meta.base_high)


def range_wick_intact(meta: StructureLevel, bars: tuple[Candle, ...]) -> bool:
    subsequent = tuple(bar for bar in bars if bar.ts_ms >= meta.breakout_at_ms)
    if not subsequent or subsequent[0].ts_ms != meta.breakout_at_ms:
        return False
    if meta.direction == "LONG":
        return meta.wick_low is not None and all(bar.low >= meta.wick_low for bar in subsequent)
    return meta.wick_high is not None and all(bar.high <= meta.wick_high for bar in subsequent)


def poc_close_flips(meta: StructureLevel, bars: tuple[Candle, ...], *, window: int = 16) -> int:
    """Count closed-bar side alternations across meta.poc after breakout_at_ms."""
    post = [bar for bar in bars if bar.ts_ms >= meta.breakout_at_ms][-window:]
    flips = 0
    prev_side = 0
    for bar in post:
        if bar.close > meta.poc:
            side = 1
        elif bar.close < meta.poc:
            side = -1
        else:
            continue
        if prev_side and side != prev_side:
            flips += 1
        prev_side = side
    return flips


def is_level_sawed(
    zone: Zone,
    bars: tuple[Candle, ...],
    *,
    window: int = 16,
    min_flips: int = 3,
) -> tuple[bool, int]:
    """Detect a sawed/chopped level (PrizrakTrade Variant 7) for non-RANGE zones."""
    meta = zone.structure
    if meta is None or not (meta.kind in {"POC", "FLIP_POC", "STOP_VOLUME"} or meta.kind.startswith("PP_")):
        return False, 0
    flips = poc_close_flips(meta, bars, window=window)
    return flips >= min_flips, flips


def on_active_side(zone: Zone, price: float | None) -> bool:
    if not zone.is_active:
        return False
    if price is None:
        return True
    # A zone remains visible while price is inside/touching it.  Invalidate
    # only after a complete close beyond the outer boundary.
    low, high = structure_bounds(zone.structure) if zone.structure is not None else (zone.low, zone.high)
    if zone.side == "support":
        return price >= low
    if zone.side == "resistance":
        return price <= high
    return True


def zone_freshness(meta: StructureLevel, bars: tuple[Candle, ...], sign: int) -> tuple[str, int | None]:
    """Classify closed-bar reactions using distance measured toward the favorable side."""
    near, far = sorted((sign * meta.value_low, sign * meta.value_high), reverse=True)
    core_near = near - 0.15 * max(0.0, near - far)
    outer = sign * structure_bounds(meta)[0 if sign > 0 else 1]
    min_reaction = max(0.0, (near - outer) * 1.5)
    state, swing, approach_extreme = "FRESH", None, near
    state_at = None
    width = TIMEFRAME_MS[meta.timeframe]
    i = 0
    while i < len(bars):
        bar = bars[i]
        prev = bars[i - 1] if i else None
        favorable = sign * (bar.high if sign > 0 else bar.low)
        adverse = sign * (bar.low if sign > 0 else bar.high)
        close = sign * bar.close
        if swing is not None and favorable > swing and (favorable - near) >= min_reaction:
            return "USED", bar.ts_ms + width
        if adverse <= core_near and favorable >= far:
            approach = sign * (prev.close if prev else bar.open)
            if state in {"FRESH", "DOUBLE_TRAP"} and approach > near and adverse < outer:
                next_bar = bars[i + 1] if i + 1 < len(bars) else None
                if close > near or (close < far and next_bar is not None
                                   and sign * next_bar.close > near and sign * next_bar.open < far):
                    state = "DOUBLE_TRAP"
                    state_at = (bar if close > near else next_bar).ts_ms + width
                    i += 1 if close > near else 2
                    continue
            if swing is None:
                swing = approach_extreme
            if state != "WEAKENED":
                state, state_at = "WEAKENED", bar.ts_ms + width
        elif swing is None:
            approach_extreme = max(approach_extreme, favorable)
        i += 1
    return state, state_at


def _zone(symbol: str, meta: StructureLevel, bars: tuple[Candle, ...], sign: int) -> Zone:
    touches = 0
    contact = reacted = invalidated = False
    retest = invalidated_at = None
    bounds = structure_bounds(meta)
    outer = bounds[0 if sign > 0 else 1]
    edge = meta.value_high if sign > 0 else meta.value_low
    width = TIMEFRAME_MS[meta.timeframe]
    for i, bar in enumerate(bars):
        hit = bar.low <= meta.value_high and bar.high >= meta.value_low
        touches += int(hit and not contact)
        contact = hit
        if i and sign * (bars[i-1].close - outer) < 0 and sign * (bar.close - outer) < 0:
            invalidated = True
            invalidated_at = bar.ts_ms + width
            break
        protected = bar.low >= outer if sign > 0 else bar.high <= outer
        approach = bars[i-1].close if i else bar.open
        if hit and protected and sign * (approach - edge) >= 0 and sign * (bar.close - edge) > 0:
            retest = bar.ts_ms + width
        reacted |= hit and sign * (bar.close - edge) >= .1 * (meta.base_high - meta.base_low)
    freshness, freshness_at = zone_freshness(meta, bars, sign)
    meta = replace(meta, reacted=reacted, invalidated=invalidated, retest_at_ms=retest,
                   invalidated_at_ms=invalidated_at, freshness=freshness, freshness_at_ms=freshness_at)
    kind = meta.kind
    key = f"course6:{symbol}:{meta.timeframe}:{kind}:{meta.started_at_ms}:{meta.breakout_at_ms}:{meta.direction}"
    inside = not bars or (bars[-1].close >= outer if sign > 0 else bars[-1].close <= outer)
    return Zone(key, symbol, meta.value_low, meta.value_high, "support" if sign > 0 else "resistance",
                7.0, (f"course_{meta.kind.lower()}_{meta.timeframe}",), (), touches, meta.started_at_ms,
                meta.breakout_at_ms, not invalidated and inside, meta.breakout_at_ms, meta)


def _poc_zones(symbol: str, meta: StructureLevel, bars: tuple[Candle, ...], sign: int,
               history: tuple[Candle, ...] = ()) -> list[Zone]:
    parent = _zone(symbol, meta, bars, sign)
    broken_at = parent.structure.invalidated_at_ms
    if broken_at is None:
        return [parent]
    post = tuple(bar for bar in bars if bar.ts_ms >= broken_at)
    origin = next(i for i, bar in enumerate(bars)
                  if bar.ts_ms + TIMEFRAME_MS[meta.timeframe] == broken_at)
    atr = atr14((history + bars[:origin+1])[-LOOKBACK:])
    if atr is None:
        return [parent]
    radius = min(.25 * atr, (meta.value_high - meta.value_low) / 2)
    low, high = meta.poc - radius, meta.poc + radius
    protective = (min(meta.base_high, meta.poc + 1.5 * atr) if sign > 0
                  else max(meta.base_low, meta.poc - 1.5 * atr))
    # Use a confirmed post-break swing connected to a revisit of the volume area.
    nearby = [pivot for pivot in confirmed_pivots(post)
              if pivot.side == sign and 0 < sign * (pivot.price - meta.poc) <= 1.5 * atr
              and pivot.bar.low <= high and pivot.bar.high >= low]
    mirror = replace(meta, kind="FLIP_POC", direction="SHORT" if sign > 0 else "LONG",
                     breakout_at_ms=broken_at, value_low=low, value_high=high,
                     base_low=protective if sign < 0 else min(meta.base_low, low),
                     base_high=protective if sign > 0 else max(meta.base_high, high),
                     wick_low=None, wick_high=None, flipped_from=parent.zone_id,
                     setup_origin="atr_capped_parent")
    zone = _zone(symbol, mirror, post, -sign)
    if nearby:
        swing = nearby[0]
        usable = swing.index + PIVOT_RIGHT + 1
        before = _zone(symbol, mirror, post[:usable], -sign)
        if not before.structure.invalidated:
            local = replace(mirror, setup_origin="local_break_swing",
                            base_high=swing.price if sign > 0 else mirror.base_high,
                            base_low=swing.price if sign < 0 else mirror.base_low)
            updated = _zone(symbol, local, post[usable:], -sign)
            freshness, freshness_at = zone_freshness(local, post, -sign)
            zone = replace(updated, is_active=on_active_side(updated, post[-1].close),
                           touches=before.touches + updated.touches,
                           structure=replace(updated.structure,
                                             reacted=before.structure.reacted or updated.structure.reacted,
                                             freshness=freshness, freshness_at_ms=freshness_at,
                                             retest_at_ms=updated.structure.retest_at_ms or before.structure.retest_at_ms))
    return [parent, zone]


def _atr_envelope_levels(symbol, tf, bars, minutes):
    width = TIMEFRAME_MS[tf]
    boxes = []
    for end in range(15, len(bars) - 1):
        impulse, follow = bars[end:end + 2]
        atr = atr14(bars[max(0, end - 36):end])
        if atr is None or abs(impulse.close - impulse.open) < 0.75 * atr:
            continue
        sign = 1 if impulse.close > impulse.open else -1
        for size in range(min(36, end), 7, -1):
            start = end - size
            base = bars[start:end]
            closes = sorted(bar.close for bar in base)
            retained = math.ceil(0.8 * size)
            low, high = min(zip(closes, closes[retained - 1:]), key=lambda p: p[1] - p[0])
            if (high - low > 2.8 * atr
                    or sign * (impulse.close - (high if sign > 0 else low)) < 0.35 * atr
                    or sign * (follow.close - (high if sign > 0 else low)) <= 0):
                continue
            for i, (prior_start, prior_end, prior_sign, prior_low, prior_high, _) in enumerate(boxes):
                if prior_sign == sign and start < prior_end and min(high, prior_high) >= max(low, prior_low):
                    start = min(start, prior_start)
                    low, high = min(low, prior_low), max(high, prior_high)
                    boxes[i] = (start, end, sign, low, high, atr)
                    break
            else:
                boxes.append((start, end, sign, low, high, atr))
            break
    for start, end, sign, low, high, atr in boxes:
        base = bars[start:end]
        wick_low, wick_high = min(b.low for b in base), max(b.high for b in base)
        profile = base_profile(base, wick_low, wick_high, width, minutes)
        if profile is None:
            continue
        (poc, _, _, share), _, coverage = profile
        direction = "LONG" if sign > 0 else "SHORT"
        confirmed = bars[end + 1].ts_ms + width
        # The range retest trades the tested boundary. Keep its volume POC
        # separately as a reference rather than changing the entry contract.
        edge = low if sign > 0 else high
        meta = StructureLevel(tf, "RANGE", direction, base[0].ts_ms, confirmed,
                              low, high, edge, edge, edge, len(base), share, "range_boundary",
                              wick_low=wick_low, wick_high=wick_high, setup_origin="atr_envelope",
                              minute_coverage_pct=coverage, volume_poc=poc)
        if high > low:
            yield _zone(symbol, meta, bars[end + 2:], sign)
        reference = median(b.volume for b in bars[max(0, start - 50):start]) if start >= 8 else 0
        if reference > 0 and high - low <= 1.8 * atr and sum(b.volume >= 1.5 * reference for b in base) >= 2:
            volume = replace(meta, kind="STOP_VOLUME", poc=poc, value_low=poc, value_high=poc,
                             profile_method="atr_envelope_volume")
            yield from _poc_zones(symbol, volume, bars[end + 2:], sign, bars[:end + 2])


def range_levels(snapshot: MarketSnapshot, tf: str, bars: tuple[Candle, ...],
                 pivots: tuple[Pivot, ...], dominant, minutes=None) -> list[Zone]:
    levels = []
    ranges: list[Zone] = []
    used = set()
    width = TIMEFRAME_MS[tf]
    alternating = []
    for pivot in pivots:
        if alternating and alternating[-1].side == pivot.side:
            if pivot.side * pivot.price > pivot.side * alternating[-1].price:
                alternating[-1] = pivot
        else:
            alternating.append(pivot)
    pivots = tuple(alternating)
    for end in range(3, len(pivots)):
        for count in range(min(6, end + 1), 3, -1):
            points = pivots[end-count+1:end+1]
            if any(a.side == b.side for a, b in zip(points, points[1:])):
                continue
            start, finish = points[0].index, points[-1].index
            ready = finish + PIVOT_RIGHT
            if not 5 <= finish - start <= 72:
                continue
            first, second = points[:2]
            low, high = (first.price, second.price) if first.side < 0 else (second.price, first.price)
            if high <= low or any(abs(p.price - (high if p.side > 0 else low)) > .2 * (high - low) for p in points):
                continue
            base = bars[start:ready+1]
            if any(not low <= b.close <= high for b in base):
                continue
            wick_low, wick_high = min(b.low for b in base), max(b.high for b in base)
            trend = dominant(bars[ready].ts_ms + width)
            for sign in ((trend,) if trend else (1, -1)):
                entry = low if sign > 0 else high
                meta = StructureLevel(tf, "RANGE", "LONG" if sign > 0 else "SHORT",
                                      base[0].ts_ms, bars[ready].ts_ms + width, low, high,
                                      entry, entry, entry, count, 0.0, "range_boundary",
                                      wick_low=wick_low, wick_high=wick_high)
                atr = atr14(bars[:ready+1]) or 0
                if not compact_zone(tf, low, high, atr):
                    continue
                for index, previous in enumerate(ranges):
                    prior = previous.structure
                    prior_low, prior_high = structure_bounds(prior)
                    intersection = min(wick_high, prior_high) - max(wick_low, prior_low)
                    span = max(wick_high, prior_high) - min(wick_low, prior_low)
                    invalidated = prior.invalidated_at_ms
                    if (prior.direction != meta.direction
                            or prior.breakout_at_ms < meta.started_at_ms
                            or invalidated is not None and invalidated <= meta.breakout_at_ms
                            or not (intersection > 0.5 * span or abs(prior.poc - entry) <= LEVEL_CLUSTER_ATR * atr)):
                        continue
                    merged_low, merged_high = min(low, prior.base_low), max(high, prior.base_high)
                    between = tuple(bar for bar in bars[:ready + 1]
                                    if min(prior.breakout_at_ms, meta.started_at_ms) <= bar.ts_ms
                                    < max(prior.breakout_at_ms, meta.started_at_ms))
                    if not can_merge_ranges(tf, merged_low, merged_high, atr, between):
                        ranges[index] = _zone(snapshot.symbol, meta, bars[ready + 1:], sign)
                        break
                    edge = merged_low if sign > 0 else merged_high
                    updated = replace(meta, started_at_ms=prior.started_at_ms,
                                      base_low=merged_low, base_high=merged_high,
                                      poc=edge, value_low=edge, value_high=edge,
                                      wick_low=min(wick_low, prior_low), wick_high=max(wick_high, prior_high))
                    ranges[index] = _zone(snapshot.symbol, updated, bars[ready+1:], sign)
                    break
                else:
                    ranges.append(_zone(snapshot.symbol, meta, bars[ready+1:], sign))
            low, high = wick_low, wick_high
            for j in range(ready + 2, min(len(bars), ready + 73)):
                sign = (1 if _two_bodies(bars[j-1], bars[j], high, 1) else
                        -1 if _two_bodies(bars[j-1], bars[j], low, -1) else 0)
                if not sign:
                    continue
                full_base = bars[start : j - 1]
                full_low = min(bar.low for bar in full_base)
                full_high = max(bar.high for bar in full_base)
                if j not in used and (result := base_profile(full_base, full_low, full_high, width, minutes or {})):
                    used.add(j)
                    (poc, val, vah, share), method, coverage = result
                    meta = StructureLevel(tf, "POC", "LONG" if sign > 0 else "SHORT",
                                          full_base[0].ts_ms, bars[j].ts_ms + width, full_low, full_high,
                                          poc, val, vah, count, share, method, minute_coverage_pct=coverage)
                    levels.extend(_poc_zones(snapshot.symbol, meta, bars[j+1:], sign, bars[:j+1]))
                break
            break
    for zone in _atr_envelope_levels(snapshot.symbol, tf, bars, minutes or {}):
        meta = zone.structure
        peers = ranges if meta.kind == "RANGE" else levels
        if any(other.structure.direction == meta.direction and other.structure.kind == meta.kind
               and max(other.structure.started_at_ms, meta.started_at_ms)
               < min(other.structure.breakout_at_ms, meta.breakout_at_ms)
               and min(other.structure.base_high, meta.base_high) > max(other.structure.base_low, meta.base_low)
               for other in peers):
            continue
        peers.append(zone)
    return levels + ranges


def reversal_levels(symbol: str, tf: str, bars: tuple[Candle, ...], pivots: tuple[Pivot, ...], senior_trend=None) -> list[Zone]:
    levels = []
    width = TIMEFRAME_MS[tf]
    for i in range(2, len(pivots)):
        initial, reference, endpoint = pivots[i-2:i+1]
        if initial.side != endpoint.side or reference.side == endpoint.side:
            continue
        sign = reference.side
        true_reversal = i >= 3 and structural_trend(pivots[i-3:i+1]) == -sign
        if not true_reversal and initial.side * (endpoint.price - initial.price) >= 0:
            continue
        wick = reference.bar
        low, high = (max(wick.open, wick.close), wick.high) if sign > 0 else (wick.low, min(wick.open, wick.close))
        edge = high if sign > 0 else low

        ready = endpoint.index + PIVOT_RIGHT
        for j in range(ready + 1, min(len(bars), ready + 25)):
            if not _two_bodies(bars[j-1], bars[j], edge, sign):
                continue
            atr = atr14(bars[:j+1])
            if atr is None:
                continue
            base_low = max(min(low, endpoint.bar.low), edge - 2.5 * atr) if sign > 0 else low
            base_high = min(max(high, endpoint.bar.high), edge + 2.5 * atr) if sign < 0 else high
            interval = bars[reference.index:j + 1]
            broad = [p for p in pivots[:i + 1] if endpoint.index - p.index <= 48]
            broad_trend = structural_trend(tuple(broad[:-2]))
            senior = senior_trend(bars[j].ts_ms + width) if senior_trend else 0
            kind = ("POC" if broad_trend == sign and senior == sign else
                    "PP_TRUE" if true_reversal and broad_trend == -sign else "PP_EARLY")
            meta = StructureLevel(tf, kind, "LONG" if sign > 0 else "SHORT", wick.ts_ms,
                                  bars[j].ts_ms + width, base_low, base_high,
                                  edge, max(low, base_low), min(high, base_high), 0, 0.0, "pivot_wick",
                                  wick_low=min(bar.low for bar in interval),
                                  wick_high=max(bar.high for bar in interval))
            levels.append(_zone(symbol, meta, bars[j+1:], sign))
            break
    return levels


def figure_levels(symbol: str, tf: str, bars: tuple[Candle, ...], pivots: tuple[Pivot, ...], dominant) -> list[Zone]:
    levels = []
    width = TIMEFRAME_MS[tf]
    for end in range(4, len(pivots)):
        for count in (5, 6):
            if end + 1 < count:
                continue
            points = pivots[end-count+1:end+1]
            if any(a.side == b.side for a, b in zip(points, points[1:])):
                continue
            start, finish = points[0].index, points[-1].index
            if not 5 <= finish - start <= 72:
                continue
            ready = finish + PIVOT_RIGHT
            sign = points[0].side
            highs = [p for p in points if p.side > 0]
            lows = [p for p in points if p.side < 0]
            leg, other = (highs, lows) if sign > 0 else (lows, highs)
            confirmed = ready
            revision = None
            if count == 5:
                if not (all(a.price > b.price for a, b in zip(highs, highs[1:]))
                        and all(a.price < b.price for a, b in zip(lows, lows[1:]))):
                    continue
                kind = "TRIANGLE"
                def line(edge, index):
                    a, b = edge[0], edge[-1]
                    return b.price + (b.price - a.price) * (index - b.index) / (b.index - a.index)

                latest = len(bars) - 1
                entry = line(other, latest + 1)
                if sign * (line(leg, latest + 1) - entry) <= 0:
                    continue
                # There is no working projection after two closes outside either line.
                if any(
                    all((bar.open - line(edge, k)) * side > 0 and
                        (bar.close - line(edge, k)) * side > 0
                        for k, bar in ((j-1, bars[j-1]), (j, bars[j])))
                    for j in range(ready + 1, latest + 1)
                    for edge, side in ((highs, 1), (lows, -1))
                ):
                    continue
                first_entry = line(other, ready + 1)
                if any(sign * ((bar.low if sign > 0 else bar.high) - first_entry) <= 0
                       for bar in bars[finish+1:ready+1]):
                    continue
                if any(sign * ((bar.low if sign > 0 else bar.high) - line(other, k)) <= 0
                       for k, bar in enumerate(bars[ready+1:], start=ready+1)):
                    continue
                revision = bars[-1].ts_ms + width
            else:
                if not all(sign * (b.price - a.price) < 0 for edge in (leg, other)
                           for a, b in zip(edge, edge[1:])):
                    continue
                first_width = highs[0].price - lows[0].price
                last_width = highs[-1].price - lows[-1].price
                if first_width <= 0 or not 0 < last_width <= 1.25 * first_width:
                    continue
                kind = "WEDGE" if last_width < .75 * first_width else "FLAG"
                slope = (leg[-1].price - leg[0].price) / (leg[-1].index - leg[0].index)

                def boundary(index):
                    return leg[-1].price + slope * (index - leg[-1].index)

                confirmed = next((j for j in range(ready + 1, min(len(bars), ready + 25))
                                  if all(sign * (price - boundary(k)) > 0
                                         for k in (j-1, j) for price in (bars[k].open, bars[k].close))), None)
                if confirmed is None:
                    continue
                entry = points[-2].price
            if dominant(bars[ready].ts_ms + width) != sign:
                continue
            extent = bars[start:] if revision is not None else bars[start:ready+1]
            low = min(bar.low for bar in extent)
            high = max(bar.high for bar in extent)
            if not low < entry < high:
                continue
            meta = StructureLevel(tf, kind, "LONG" if sign > 0 else "SHORT", bars[start].ts_ms,
                                  bars[confirmed].ts_ms + width, low, high, entry, entry, entry,
                                  count, 0.0, "projected_sixth_touch" if revision is not None else "early_pp_horizontal",
                                  entry_revision_ms=revision)
            levels.append(_zone(symbol, meta, () if revision is not None else bars[confirmed+1:], sign))
    return levels


def stop_volume_levels(symbol: str, tf: str, bars: tuple[Candle, ...],
                       parents: list[Zone], minutes=None) -> list[Zone]:
    width = TIMEFRAME_MS[tf]
    if len(bars) < 56:
        return []
    parents = [z for z in parents if z.structure and z.structure.kind in {"RANGE", "POC", "PP_EARLY", "PP_TRUE"}
               and z.structure.breakout_at_ms <= bars[-1].ts_ms]
    if not parents:
        return []
    levels = []
    used = set()
    for j in range(55, len(bars)):
        a, b = bars[j-1:j+1]
        counts = sorted(range(4, min(20, j - 51) + 1), reverse=True,
                        key=lambda size: sum(row.volume for row in bars[j-1-size:j-1]) / size)
        for count in counts:
            end = j - 1
            start = end - count
            base = bars[start:end]
            low = min(bar.low for bar in base)
            high = max(bar.high for bar in base)
            span = high - low
            if span <= 0:
                continue
            sign = 1 if _two_bodies(a, b, high, 1) else -1 if _two_bodies(a, b, low, -1) else 0
            direction = "LONG" if sign > 0 else "SHORT"
            if not sign or (base[0].ts_ms, direction) in used:
                continue
            at = base[-1].ts_ms + width
            center = (low + high) / 2
            parent = None
            kind = None
            for candidate in parents:
                meta = candidate.structure
                if (meta.direction != direction or meta.breakout_at_ms > at
                        or (meta.invalidated_at_ms is not None and meta.invalidated_at_ms <= at)
                        or span >= meta.base_high - meta.base_low):
                    continue
                boundary = meta.base_high if sign > 0 else meta.base_low
                if meta.kind.startswith("PP_") and low <= meta.poc + span and high >= meta.poc - span:
                    kind = "pp_break"
                elif TF_RANK[meta.timeframe] > TF_RANK[tf] and (
                        meta.base_low <= low <= high <= meta.base_high and abs(center-boundary) <= 1.5*span):
                    kind = "nested"
                elif meta.kind == "POC" and 0 <= base[0].ts_ms - meta.breakout_at_ms <= 6 * width and (
                        -span <= sign * (center - boundary) <= 3 * span):
                    kind = "post_break"
                else:
                    continue
                parent = candidate
                break
            if parent is None:
                continue
            reference = median(bar.volume for bar in bars[start-50:start])
            if reference <= 0 or not (
                median(bar.volume for bar in base) >= reference
                or sum(bar.volume > 1.5 * reference for bar in base) >= 2
            ):
                continue
            profile = base_profile(base, low, high, width, minutes or {})
            if profile is None:
                continue
            (poc, val, vah, share), method, coverage = profile
            meta = StructureLevel(tf, "STOP_VOLUME", direction, base[0].ts_ms, b.ts_ms + width,
                                  low, high, poc, val, vah, count, share, method,
                                  parent_zone_id=parent.zone_id, setup_origin=kind, minute_coverage_pct=coverage)
            levels.extend(_poc_zones(symbol, meta, bars[j+1:], sign, bars[:j+1]))
            used.add((base[0].ts_ms, direction))
            break
    return levels

def course_levels(snapshot: MarketSnapshot, *, geometry_cache=None, counts=None) -> tuple[list[Zone], dict[str, int]]:
    rows = {tf: closed_series(snapshot, tf) for tf in STRUCTURE_TFS}
    minutes = {
        bar.ts_ms: bar for bar in snapshot.candles_1m or ()
        if bar.quote_volume is not None and math.isfinite(bar.quote_volume) and bar.quote_volume >= 0
        and bar.ts_ms + 60_000 <= snapshot.as_of_ms
    }
    pivots = {tf: confirmed_pivots(bars) for tf, bars in rows.items()}
    trends = {tf: structural_trend(points, rows[tf]) for tf, points in pivots.items()}
    levels = []
    @lru_cache(maxsize=None)
    def historical_trend(tf, stamp):
        bars = closed_series(replace(snapshot, as_of_ms=stamp), tf)
        return structural_trend(confirmed_pivots(bars), bars)

    def cached(tf, stage, key, build):
        if geometry_cache is None:
            return build()
        record = geometry_cache.get((tf, stage))
        if record is None or record[0] != key:
            record = key, tuple(build())
            geometry_cache[tf, stage] = record
        return record[1]

    minute_revisions = {}

    def minute_revision(tf, bars):
        if tf not in minute_revisions:
            first, end = bars[0].ts_ms, bars[-1].ts_ms + TIMEFRAME_MS[tf]
            minute_revisions[tf] = tuple(bar for stamp, bar in minutes.items() if first <= stamp < end)
        return minute_revisions[tf]

    for tf in STRUCTURE_TFS:
        bars = rows[tf]
        if not bars:
            continue
        close_ms = bars[-1].ts_ms + TIMEFRAME_MS[tf]
        senior = tuple(
            (other, tuple(bar for bar in (getattr(snapshot, f"candles_{other}") or ())
                          if bar.ts_ms + TIMEFRAME_MS[other] <= close_ms))
            for other in senior_timeframes(tf)
        )

        def structures():
            def dominant(stamp):
                return next((trend for other in senior_timeframes(tf)
                             if (trend := historical_trend(other, stamp))), 0)

            yield from range_levels(snapshot, tf, bars, pivots[tf], dominant, minutes)
            yield from reversal_levels(snapshot.symbol, tf, bars, pivots[tf], dominant)

        levels.extend(cached(tf, "structure", (bars[-1].ts_ms, bars, senior, minute_revision(tf, bars)), structures))
    atrs = {tf: atr14(bars) or 0 for tf, bars in rows.items()}
    def retain_compact(candidates):
        result = []
        for zone in candidates:
            meta = zone.structure
            count = counts.setdefault(meta.timeframe, {}) if counts is not None else None
            if count is not None:
                count["built"] = count.get("built", 0) + 1
            if compact_zone(meta.timeframe, meta.base_low, meta.base_high, atrs[meta.timeframe]):
                result.append(zone)
            elif count is not None:
                count["noncompact"] = count.get("noncompact", 0) + 1
        return result

    levels = retain_compact(levels)
    parents = sorted(levels, key=lambda z: (z.structure.breakout_at_ms, z.zone_id), reverse=True)
    stop_levels = []
    for tf in ("5m", "15m", "1h", "4h"):
        bars = rows[tf]
        if not bars:
            continue
        end = bars[-1].ts_ms
        eligible = [z for z in parents if TF_RANK[z.structure.timeframe] >= TF_RANK[tf]
                    and z.structure.kind in {"RANGE", "POC", "PP_EARLY", "PP_TRUE"}
                    and z.structure.breakout_at_ms <= end]
        parent_geometry = tuple(
            (z.zone_id, z.structure.base_low, z.structure.base_high, z.structure.poc,
             z.structure.invalidated_at_ms if (z.structure.invalidated_at_ms or end + 1) <= end else None)
            for z in eligible
        )
        stop_levels.extend(cached(tf, "stop_volume", (end, bars, parent_geometry, minute_revision(tf, bars)),
                             lambda: stop_volume_levels(snapshot.symbol, tf, bars, eligible, minutes)))
    levels.extend(retain_compact(stop_levels))
    pp_confirmations = {}
    for zone in levels:
        meta = zone.structure
        if meta.kind.startswith("PP_"):
            pp_confirmations.setdefault((meta.timeframe, meta.direction), []).append(meta.breakout_at_ms)
    for index, zone in enumerate(levels):
        meta = zone.structure
        if not meta.kind.startswith("PP_"):
            continue
        opposite = "SHORT" if meta.direction == "LONG" else "LONG"
        superseded_at = min((stamp for tf in (meta.timeframe, *senior_timeframes(meta.timeframe)[:1])
                             for stamp in pp_confirmations.get((tf, opposite), ())
                             if stamp > meta.breakout_at_ms), default=None)
        if superseded_at is not None and (meta.invalidated_at_ms is None or superseded_at < meta.invalidated_at_ms):
            if counts is not None:
                count = counts.setdefault(meta.timeframe, {})
                count["superseded"] = count.get("superseded", 0) + 1
            levels[index] = replace(zone, is_active=False, structure=replace(
                meta, invalidated=True, invalidated_at_ms=superseded_at))
    rank = {kind: index for index, kind in enumerate(LEVEL_PRIORITY)}
    accepted: dict[tuple[str, str], list[float]] = {}
    shadowed = set()
    for zone in sorted(levels, key=lambda item: (
        rank.get(item.structure.kind, len(rank)), -item.structure.breakout_at_ms, item.zone_id,
    )):
        meta = zone.structure
        if not zone.is_active or meta.kind not in rank:
            continue
        prices = accepted.setdefault((meta.timeframe, meta.direction), [])
        if any(abs(meta.poc - price) <= LEVEL_CLUSTER_ATR * atrs[meta.timeframe] for price in prices):
            shadowed.add(zone.zone_id)
            if counts is not None:
                count = counts.setdefault(meta.timeframe, {})
                count["clustered"] = count.get("clustered", 0) + 1
        else:
            prices.append(meta.poc)
    return [level for level in levels if level.zone_id not in shadowed], trends


def senior_display_levels(snapshot: MarketSnapshot, tf: str, side: str) -> list[Zone]:
    """Build read-only swing and volume references for a missing senior side."""
    bars = closed_series(snapshot, tf)
    atr = atr14(bars)
    price = snapshot.price
    if not bars or price is None:
        return []
    sign = 1 if side == "support" else -1
    width = TIMEFRAME_MS[tf]
    tick = snapshot.tick_size or 0.0
    radius = max(tick, .15 * (atr or bars[-1].high - bars[-1].low))
    levels = []

    def add(center, kind, origin, confirmed):
        low, high = max(center - radius, tick), center + radius
        if low <= 0 or (low > price if sign > 0 else high < price):
            return
        meta = StructureLevel(tf, kind, "LONG" if sign > 0 else "SHORT", origin, confirmed,
                              low, high, center, low, high, 0, 0.0, kind.lower())
        levels.append(Zone(f"display:{snapshot.symbol}:{tf}:{side}:{kind}:{origin}", snapshot.symbol,
                           low, high, side, 4.0, (f"{kind.lower()}_{tf}",), (), 0,
                           origin, confirmed, True, confirmed, meta))

    swings = [p for p in confirmed_pivots(bars) if p.side == -sign and sign * (price - p.price) > 0
              and all(sign * (bar.close - p.price) >= 0 for bar in bars[p.index + 1:])]
    if swings:
        pivot = min(swings, key=lambda p: abs(price - p.price))
        add(pivot.price, "HTF_SWING", pivot.bar.ts_ms, bars[pivot.index + PIVOT_RIGHT].ts_ms + width)
    for window in (20, 60):
        profile_bars = bars[-window:]
        if len(profile_bars) < 5:
            continue
        profile = fixed_profile(profile_bars, min(bar.low for bar in profile_bars), max(bar.high for bar in profile_bars))
        if profile and sign * (price - profile[0]) > 0:
            add(profile[0], "HTF_VOLUME", profile_bars[0].ts_ms, bars[-1].ts_ms + width)
            break
    return levels
