"""Causal, deterministic level discovery, clustering, scoring, and selection."""

import math
import threading
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Optional, Sequence

from core.math_utils import round_to_tick
from core.types import MarketSnapshot, Zone
from engine.course_structure import (
    SENIOR_CHART_TFS, TF_RANK, atr14, closed_series, course_levels, on_active_side, senior_display_levels,
)


def _same_chart_poc(parent_meta, flip_meta, tick: float) -> bool:
    parent_price = parent_meta.get("poc")
    flip_price = flip_meta.get("poc")
    return (
        parent_price is not None and flip_price is not None
        and round_to_tick(parent_price, tick, "nearest") == round_to_tick(flip_price, tick, "nearest")
    )


def coalesce_chart_flips(zones: Sequence[dict[str, Any]], tick: float | None) -> list[dict[str, Any]]:
    """Render linked same-price flips as one line without changing structural levels."""
    if not tick or not math.isfinite(tick) or tick <= 0:
        return list(zones)
    by_id = {zone["zone_id"]: zone for zone in zones}
    replacements: dict[str, dict[str, Any]] = {}
    hidden: set[str] = set()
    for flip in zones:
        meta = flip.get("structure") or {}
        if meta.get("kind") != "FLIP_POC":
            continue
        parent = by_id.get(meta.get("flipped_from"))
        if parent is None or parent["zone_id"] == flip["zone_id"] or parent["zone_id"] in hidden:
            continue
        if not _same_chart_poc(parent.get("structure") or {}, meta, tick):
            continue
        confirmed = bool(flip.get("is_active") and flip.get("confirmed_at") and not meta.get("invalidated"))
        keep, hide = (flip, parent) if confirmed else (parent, flip)
        replacements[keep["zone_id"]] = {
            **keep, "display_zone_ids": [parent["zone_id"], flip["zone_id"]],
            "display_role_conflict": not confirmed,
        }
        hidden.add(hide["zone_id"])
    return [replacements.get(zone["zone_id"], zone) for zone in zones if zone["zone_id"] not in hidden]


@dataclass(frozen=True, slots=True)
class CorridorDiagnostic:
    is_narrow_corridor: bool
    assessable: bool
    long_rr: Optional[float]
    short_rr: Optional[float]
    nearest_resistance_id: Optional[str]
    nearest_support_id: Optional[str]
    reason: Optional[str]


@dataclass(frozen=True, slots=True)
class LevelSelection:
    zones: tuple[Zone, ...]
    raw_count: int
    eligible_count: int
    future_or_unconfirmed_count: int
    required_count_met: bool
    is_narrow_corridor: bool
    corridor: CorridorDiagnostic
    score_breakdown: tuple[tuple[str, tuple[tuple[str, float], ...]], ...]
    structure_levels: tuple[Zone, ...] = ()
    structure_trends: Optional[dict[str, int]] = None
    structure_counts: Optional[dict[str, dict[str, int]]] = None


class LevelEngine:
    """Build at most five causal zones around price from structure and confluence."""

    def __init__(
        self,
        *,
        min_zones: int = 3,
        max_zones: int = 5,
        max_per_side: int = 3,
        geometry_cache_size: int = 0,
    ) -> None:
        if not 1 <= min_zones <= max_zones <= 5 or not 1 <= max_per_side <= 3:
            raise ValueError("Требуется 1 <= min_zones <= max_zones <= 5 и 1 <= max_per_side <= 3")
        self.min_zones = min_zones
        self.max_zones = max_zones
        self.max_per_side = max_per_side
        self._geometry_cache_size = geometry_cache_size
        self._geometry_cache = OrderedDict()
        self._geometry_lock = threading.Lock()

    def _geometry(self, snapshot, counts):
        if not self._geometry_cache_size:
            return course_levels(snapshot, counts=counts)
        key = (snapshot.symbol, snapshot.source_venue)
        with self._geometry_lock:
            existing = self._geometry_cache.get(key)
            local_cache = dict(existing) if existing is not None else {}
            if existing is not None:
                self._geometry_cache.move_to_end(key)
        result = course_levels(snapshot, geometry_cache=local_cache, counts=counts)
        with self._geometry_lock:
            merged = self._geometry_cache.get(key)
            if merged is not None:
                merged.update(local_cache)
                self._geometry_cache.move_to_end(key)
            else:
                self._geometry_cache[key] = local_cache
                while len(self._geometry_cache) > self._geometry_cache_size:
                    self._geometry_cache.popitem(last=False)
        return result

    def build(
        self, snapshot: MarketSnapshot, *, stop_atr: float = 1.0, min_rr: float = 2.0,
        cost_pct: Optional[float] = None,
    ) -> LevelSelection:
        return self._course_selection(snapshot, stop_atr, min_rr, cost_pct)

    def _course_selection(self, snapshot: MarketSnapshot, stop_atr: float, min_rr: float,
                       cost_pct: Optional[float]) -> LevelSelection:
        counts = {}
        structures, trends = self._geometry(snapshot, counts)
        nearby = sorted(structures, key=lambda zone: (
            max(zone.low - snapshot.price, snapshot.price - zone.high, 0.0) if snapshot.price else 0.0,
            -TF_RANK[zone.structure.timeframe],
            -zone.structure.breakout_at_ms,
        ))
        display: list[Zone] = []
        for zone in nearby:
            if not on_active_side(zone, snapshot.price):
                continue
            if sum(existing.side == zone.side for existing in display) >= self.max_per_side:
                continue
            if any(existing.side == zone.side and zone.low <= existing.high
                   and existing.low <= zone.high for existing in display):
                continue
            display.append(zone)
            if len(display) == self.max_zones:
                break
        zones = tuple(display)
        corridor = self._corridor(snapshot, zones, self._atr(snapshot), stop_atr, min_rr, cost_pct)
        return LevelSelection(zones, len(structures), len(structures), 0, len(zones) >= self.min_zones,
                              corridor.is_narrow_corridor, corridor, (), tuple(structures), dict(trends), counts)

    @staticmethod
    def _chart_side_valid(zone: Zone, price: float | None) -> bool:
        if price is None or not math.isfinite(price):
            return True
        if zone.side == "support":
            return price >= zone.low
        if zone.side == "resistance":
            return price <= zone.high
        return True

    @staticmethod
    def _chart_key_ranges(visible, price, key_kinds):
        ranges = [
            (z.structure.base_low, z.structure.base_high)
            if z.structure.kind == "RANGE" else (z.low, z.high)
            for z in visible if z.structure.kind in key_kinds
        ]
        return [(low, high) for low, high in ranges if low <= price <= high]

    @staticmethod
    def _chart_zone_rank(zone, price, vicinity, key_kinds, active_ranges):
        distance = max(zone.low - price, price - zone.high, 0.0)
        width = zone.high - zone.low
        micro_watch = zone.structure.freshness == "WEAKENED" and (
            (distance < vicinity and (zone.structure.kind not in key_kinds or width < vicinity))
            or any(low <= zone.low <= zone.high <= high and width < high - low for low, high in active_ranges)
        )
        return (
            micro_watch,
            math.floor(distance / vicinity) if vicinity > 0 else distance,
            zone.structure.freshness in {"WEAKENED", "USED"}, distance,
            -(zone.confirmed_at or 0),
        )

    @staticmethod
    def course_chart_zones(snapshot: MarketSnapshot, structures: Sequence[Zone], timeframe: str) -> tuple[Zone, ...]:
        minimum = TF_RANK["4h"] if timeframe == "1d" else TF_RANK.get(timeframe, 0)
        price = snapshot.price or 0.0
        visible = [zone for zone in structures if zone.structure is not None
                   and TF_RANK[zone.structure.timeframe] >= minimum
                   and on_active_side(zone, snapshot.price)
                   and LevelEngine._chart_side_valid(zone, snapshot.price)]
        key_kinds = {"RANGE", "POC", "PP_TRUE", "FLIP_POC"}
        active_ranges = LevelEngine._chart_key_ranges(visible, price, key_kinds)
        zones = []
        for tf in reversed(tuple(TF_RANK)):
            if TF_RANK[tf] < minimum:
                continue
            atr = getattr(snapshot, f"atr_{tf}", None) or atr14(closed_series(snapshot, tf)) or 0.0
            vicinity = 0.35 * atr
            for side in ("support", "resistance"):
                active = [zone for zone in visible if zone.structure is not None and zone.structure.timeframe == tf and zone.side == side]
                ranked = sorted(active, key=lambda zone, vicinity=vicinity: LevelEngine._chart_zone_rank(
                    zone, price, vicinity, key_kinds, active_ranges,
                ))
                if not ranked and tf in SENIOR_CHART_TFS:
                    ranked = list(senior_display_levels(snapshot, tf, side))
                zones.extend(ranked[:2])
        return tuple(zones)

    def _atr(self, snapshot: MarketSnapshot) -> Optional[float]:
        for value in (snapshot.atr_1h, snapshot.atr_4h, snapshot.atr_15m):
            if value is not None and math.isfinite(value) and value > 0:
                return value
        candles = snapshot.candles_1h or ()
        if len(candles) < 14:
            return None
        true_ranges = []
        previous: Optional[float] = None
        for candle in candles:
            if candle.ts_ms + 3_600_000 > snapshot.as_of_ms:
                continue
            tr = candle.high - candle.low
            if previous is not None:
                tr = max(tr, abs(candle.high - previous), abs(candle.low - previous))
            true_ranges.append(tr)
            previous = candle.close
        if len(true_ranges) < 14:
            return None
        value = sum(true_ranges[-14:]) / 14
        return value if value > 0 else None

    @staticmethod
    def _corridor_side_rr(reward, risk, price, cost):
        if reward is None or math.isnan(risk) or risk <= 0:
            return None
        net = reward - price * cost if cost is not None else reward
        return net / risk

    @staticmethod
    def _corridor(
        snapshot: MarketSnapshot,
        zones: Sequence[Zone],
        atr: Optional[float],
        stop_atr: float,
        min_rr: float,
        cost_pct: Optional[float],
    ) -> CorridorDiagnostic:
        if snapshot.price is None or atr is None or atr <= 0 or stop_atr <= 0 or min_rr <= 0:
            return CorridorDiagnostic(False, False, None, None, None, None, "Недостаточно цены/ATR для оценки коридора")
        above = min((z for z in zones if z.low > snapshot.price), key=lambda z: z.low, default=None)
        below = max((z for z in zones if z.high < snapshot.price), key=lambda z: z.high, default=None)
        cost = max(0.0, cost_pct) if cost_pct is not None and math.isfinite(cost_pct) else None
        risk = atr * stop_atr + (snapshot.price * cost if cost is not None else 0.0)
        long_reward = above.low - snapshot.price if above is not None else None
        short_reward = snapshot.price - below.high if below is not None else None
        long_rr = LevelEngine._corridor_side_rr(long_reward, risk, snapshot.price, cost)
        short_rr = LevelEngine._corridor_side_rr(short_reward, risk, snapshot.price, cost)
        long_ok = long_rr is not None and long_rr >= min_rr
        short_ok = short_rr is not None and short_rr >= min_rr
        narrow = not long_ok and not short_ok
        reason = "Ближайшие препятствия не оставляют целевой R:R" if narrow else None
        return CorridorDiagnostic(narrow, True, long_rr, short_rr,
                                  above.zone_id if above else None,
                                  below.zone_id if below else None, reason)
