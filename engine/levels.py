"""Causal, deterministic level discovery, clustering, scoring, and selection."""

import hashlib
import math
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Optional, Sequence

import numpy as np

from core.types import Candle, MarketSnapshot, Zone
from engine.course_structure import SENIOR_CHART_TFS, TF_RANK, course_levels, on_active_side, senior_display_levels


_TIMEFRAME_MS = {"1h": 3_600_000, "4h": 14_400_000, "1d": 86_400_000, "1w": 604_800_000}
_SOURCE_WEIGHTS = {
    "swing_1h": 1.4,
    "swing_4h": 1.8,
    "swing_1d": 2.1,
    "swing_1w": 2.4,
    "pdh": 1.7,
    "pdl": 1.7,
    "pwh": 2.0,
    "pwl": 2.0,
    "session_asia": 1.1,
    "session_london": 1.2,
    "session_ny": 1.2,
    "profile_poc": 1.8,
    "profile_vah": 1.5,
    "profile_val": 1.5,
    "fvg_4h": 1.7,
    "fvg_1d": 2.0,
}


@dataclass(frozen=True, slots=True)
class LevelCandidate:
    """One causal support/resistance observation before clustering."""

    level_id: str
    symbol: str
    low: float
    high: float
    source: str
    extreme_ts: Optional[int]
    confirmed_at: Optional[int]
    touches: int = 0
    side: Optional[str] = None

    @property
    def price(self) -> float:
        return (self.low + self.high) / 2


@dataclass(frozen=True, slots=True)
class TagObservation:
    """A confluence tag attached to a nearby structural zone, never a zone itself."""

    tag: str
    price: float
    confirmed_at: Optional[int]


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


class LevelEngine:
    """Build at most five causal zones around price from structure and confluence."""

    def __init__(
        self,
        *,
        min_zones: int = 3,
        max_zones: int = 5,
        max_per_side: int = 3,
        cluster_atr_multiple: float = 0.25,
        tag_atr_multiple: float = 0.5,
        max_distance_atr: Optional[float] = 10.0,
        swing_left: int = 2,
        swing_right: int = 2,
    ) -> None:
        if not 1 <= min_zones <= max_zones <= 5 or not 1 <= max_per_side <= 3:
            raise ValueError("Требуется 1 <= min_zones <= max_zones <= 5 и max_per_side <= 3")
        if cluster_atr_multiple <= 0 or tag_atr_multiple < 0 or swing_left < 1 or swing_right < 1:
            raise ValueError("Некорректные параметры кластеризации или свингов")
        if max_distance_atr is not None and max_distance_atr <= 0:
            raise ValueError("max_distance_atr должен быть > 0 или None")
        self.min_zones = min_zones
        self.max_zones = max_zones
        self.max_per_side = max_per_side
        self.cluster_atr_multiple = cluster_atr_multiple
        self.tag_atr_multiple = tag_atr_multiple
        self.max_distance_atr = max_distance_atr
        self.swing_left = swing_left
        self.swing_right = swing_right

    def build(
        self,
        snapshot: MarketSnapshot,
        levels: Optional[Sequence[LevelCandidate]] = None,
        tags: Optional[Sequence[TagObservation]] = None,
        *,
        course: bool = False,
        stop_atr: float = 1.0,
        min_rr: float = 2.0,
        cost_pct: Optional[float] = None,
    ) -> LevelSelection:
        """Filter future observations, cluster nearby candidates, and rank useful zones."""
        if course:
            return self._course_selection(snapshot, stop_atr, min_rr, cost_pct)
        candidates = list(levels) if levels is not None else self._derive_candidates(snapshot)
        tag_rows = list(tags) if tags is not None else self._derive_tags(snapshot, candidates)
        raw_count = len(candidates)
        visible = [
            level for level in candidates
            if level.symbol == snapshot.symbol
            and level.confirmed_at is not None
            and level.extreme_ts is not None
            and level.confirmed_at <= snapshot.as_of_ms
            and level.extreme_ts <= level.confirmed_at
            and math.isfinite(level.low)
            and math.isfinite(level.high)
            and level.low <= level.high
            and level.low > 0
        ]
        visible_tags = [
            tag for tag in tag_rows
            if tag.confirmed_at is not None
            and tag.confirmed_at <= snapshot.as_of_ms
            and math.isfinite(tag.price)
            and tag.price > 0
        ]
        future_count = raw_count - len(visible)
        atr = self._atr(snapshot)
        tick = snapshot.tick_size if snapshot.tick_size is not None and snapshot.tick_size > 0 else None
        cluster_distance = max((tick or 0.0) * 3, (atr or 0.0) * self.cluster_atr_multiple)
        tag_distance = max((tick or 0.0) * 3, (atr or 0.0) * self.tag_atr_multiple)
        clusters = self._cluster(visible, cluster_distance)
        attached_tags: list[list[TagObservation]] = [[] for _ in clusters]
        for tag in visible_tags:
            compatible = [
                index for index, cluster in enumerate(clusters)
                if tag.tag not in {"EQH", "EQL"}
                or any(row.side == ("resistance" if tag.tag == "EQH" else "support") for row in cluster)
            ]
            if not compatible:
                continue
            nearest_index = min(
                compatible,
                key=lambda index: max(
                    min(row.low for row in clusters[index]) - tag.price,
                    0.0,
                    tag.price - max(row.high for row in clusters[index]),
                ),
            )
            cluster_low = min(row.low for row in clusters[nearest_index])
            cluster_high = max(row.high for row in clusters[nearest_index])
            tag_gap = max(cluster_low - tag.price, 0.0, tag.price - cluster_high)
            if tag_gap <= tag_distance:
                attached_tags[nearest_index].append(tag)
        scored = [
            self._zone_for_cluster(snapshot, cluster, attached_tags[index], tag_distance)
            for index, cluster in enumerate(clusters)
        ]
        scored = [item for item in scored if item is not None]
        selected = self._select(scored, snapshot, atr)
        zones = tuple(item[0] for item in selected)
        breakdown = tuple((zone.zone_id, item[1]) for zone, item in selected)
        corridor = self._corridor(snapshot, zones, atr, stop_atr, min_rr, cost_pct)
        return LevelSelection(
            zones=zones,
            raw_count=raw_count,
            eligible_count=len(visible),
            future_or_unconfirmed_count=future_count,
            required_count_met=len(zones) >= self.min_zones,
            is_narrow_corridor=corridor.is_narrow_corridor,
            corridor=corridor,
            score_breakdown=breakdown,
        )

    def _course_selection(self, snapshot: MarketSnapshot, stop_atr: float, min_rr: float,
                       cost_pct: Optional[float]) -> LevelSelection:
        structures, trends = course_levels(snapshot)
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
                              corridor.is_narrow_corridor, corridor, (), tuple(structures), trends)

    @staticmethod
    def course_chart_zones(snapshot: MarketSnapshot, structures: Sequence[Zone], timeframe: str) -> tuple[Zone, ...]:
        minimum = TF_RANK["4h"] if timeframe == "1d" else TF_RANK.get(timeframe, 0)
        price = snapshot.price or 0.0
        visible = [zone for zone in structures if zone.structure is not None
                   and TF_RANK[zone.structure.timeframe] >= minimum and on_active_side(zone, snapshot.price)]
        zones = []
        for tf in reversed(tuple(TF_RANK)):
            if TF_RANK[tf] < minimum:
                continue
            for side in ("support", "resistance"):
                active = [zone for zone in visible if zone.structure.timeframe == tf and zone.side == side]
                if not active and tf in SENIOR_CHART_TFS:
                    active = senior_display_levels(snapshot, tf, side)
                zones.extend(sorted(active, key=lambda zone: (
                    max(zone.low - price, price - zone.high, 0.0), -zone.confirmed_at,
                ))[:2 if tf in SENIOR_CHART_TFS else 1])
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
    def _closed(candles: Optional[Sequence[Candle]], timeframe_ms: int, as_of_ms: int) -> list[Candle]:
        return sorted(
            (c for c in (candles or ()) if c.ts_ms + timeframe_ms <= as_of_ms
             and c.high >= c.low and c.low > 0),
            key=lambda candle: candle.ts_ms,
        )

    def _derive_candidates(self, snapshot: MarketSnapshot) -> list[LevelCandidate]:
        candidates: list[LevelCandidate] = []
        candles_by_tf = {
            "1h": self._closed(snapshot.candles_1h, _TIMEFRAME_MS["1h"], snapshot.as_of_ms),
            "4h": self._closed(snapshot.candles_4h, _TIMEFRAME_MS["4h"], snapshot.as_of_ms),
            "1d": self._closed(snapshot.candles_1d, _TIMEFRAME_MS["1d"], snapshot.as_of_ms),
        }
        weekly = self._weekly_candles(candles_by_tf["1d"], snapshot.as_of_ms)
        candles_by_tf["1w"] = weekly
        for timeframe, candles in candles_by_tf.items():
            if timeframe == "1w":
                candidates.extend(self._weekly_swings(
                    snapshot.symbol, weekly, candles_by_tf["1h"], snapshot.as_of_ms
                ))
            else:
                candidates.extend(self._swings(snapshot.symbol, timeframe, candles, snapshot.as_of_ms))
        candidates.extend(self._prior_day_and_week(
            snapshot.symbol, candles_by_tf["1d"], candles_by_tf["1h"], snapshot.as_of_ms
        ))
        candidates.extend(self._sessions(snapshot, snapshot.as_of_ms))
        candidates.extend(self._volume_profile(snapshot, candles_by_tf["1h"]))
        for timeframe in ("4h", "1d"):
            candidates.extend(self._fvgs(snapshot.symbol, timeframe, candles_by_tf[timeframe], snapshot.as_of_ms))
        if snapshot.zones:
            for zone in snapshot.zones:
                candidates.append(LevelCandidate(
                    level_id=zone.zone_id,
                    symbol=zone.symbol,
                    low=zone.low,
                    high=zone.high,
                    source=zone.sources[0] if zone.sources else "snapshot_zone",
                    extreme_ts=zone.extreme_ts,
                    confirmed_at=zone.confirmed_at,
                    touches=zone.touches,
                    side=zone.side,
                ))
        return candidates

    def _swings(
        self, symbol: str, timeframe: str, candles: Sequence[Candle], as_of_ms: int
    ) -> list[LevelCandidate]:
        result: list[LevelCandidate] = []
        width = _TIMEFRAME_MS[timeframe]
        left, right = self.swing_left, self.swing_right
        atr_placeholder = self._atr_placeholder(candles, width)
        for index in range(left, len(candles) - right):
            pivot = candles[index]
            confirmed_at = candles[index + right].ts_ms + width
            if confirmed_at > as_of_ms:
                continue
            window = candles[index - left:index + right + 1]
            highs = [c.high for c in window]
            lows = [c.low for c in window]
            touch_tolerance = max((atr_placeholder or 0.0) * 0.05, pivot.high * 1e-8)
            if pivot.high == max(highs) and highs.count(pivot.high) == 1:
                touches = self._touches_after(candles, index + right + 1, pivot.high, touch_tolerance)
                result.append(LevelCandidate(
                    f"{timeframe}-high-{pivot.ts_ms}", symbol, pivot.high, pivot.high,
                    f"swing_{timeframe}", pivot.ts_ms, confirmed_at, touches, "resistance",
                ))
            if pivot.low == min(lows) and lows.count(pivot.low) == 1:
                touches = self._touches_after(candles, index + right + 1, pivot.low, touch_tolerance)
                result.append(LevelCandidate(
                    f"{timeframe}-low-{pivot.ts_ms}", symbol, pivot.low, pivot.low,
                    f"swing_{timeframe}", pivot.ts_ms, confirmed_at, touches, "support",
                ))
        return result

    def _weekly_swings(
        self, symbol: str, weekly: Sequence[Candle], hourly: Sequence[Candle], as_of_ms: int
    ) -> list[LevelCandidate]:
        result: list[LevelCandidate] = []
        left, right = self.swing_left, self.swing_right
        atr_placeholder = self._atr_placeholder(weekly, _TIMEFRAME_MS["1w"])
        for index in range(left, len(weekly) - right):
            pivot = weekly[index]
            confirmed_at = weekly[index + right].ts_ms + _TIMEFRAME_MS["1w"]
            if confirmed_at > as_of_ms:
                continue
            window = weekly[index - left:index + right + 1]
            start_ms = pivot.ts_ms
            end_ms = start_ms + _TIMEFRAME_MS["1w"]
            highs = [c.high for c in window]
            lows = [c.low for c in window]
            high_ts = self._hourly_extreme_timestamp(hourly, start_ms, end_ms, pivot.high, "high")
            low_ts = self._hourly_extreme_timestamp(hourly, start_ms, end_ms, pivot.low, "low")
            tolerance = max((atr_placeholder or 0.0) * 0.05, pivot.high * 1e-8)
            if pivot.high == max(highs) and highs.count(pivot.high) == 1 and high_ts is not None:
                result.append(LevelCandidate(
                    f"1w-high-{high_ts}", symbol, pivot.high, pivot.high, "swing_1w", high_ts,
                    confirmed_at, self._touches_after(weekly, index + right + 1, pivot.high, tolerance),
                    "resistance",
                ))
            if pivot.low == min(lows) and lows.count(pivot.low) == 1 and low_ts is not None:
                result.append(LevelCandidate(
                    f"1w-low-{low_ts}", symbol, pivot.low, pivot.low, "swing_1w", low_ts,
                    confirmed_at, self._touches_after(weekly, index + right + 1, pivot.low, tolerance),
                    "support",
                ))
        return result

    @staticmethod
    def _hourly_extreme_timestamp(
        hourly: Sequence[Candle], start_ms: int, end_ms: int, price: float, field: str
    ) -> Optional[int]:
        matches = [
            candle.ts_ms for candle in hourly
            if start_ms <= candle.ts_ms < end_ms and getattr(candle, field) == price
        ]
        return min(matches) if matches else None

    @staticmethod
    def _atr_placeholder(candles: Sequence[Candle], timeframe_ms: int) -> Optional[float]:
        if len(candles) < 14:
            return None
        recent = candles[-14:]
        ranges = []
        previous: Optional[float] = None
        for candle in recent:
            value = candle.high - candle.low
            if previous is not None:
                value = max(value, abs(candle.high - previous), abs(candle.low - previous))
            ranges.append(value)
            previous = candle.close
        return sum(ranges) / len(ranges) if ranges else None

    @staticmethod
    def _touches_after(candles: Sequence[Candle], start: int, price: float, tolerance: float) -> int:
        touches = 0
        in_touch = False
        for candle in candles[start:]:
            touched = candle.low - tolerance <= price <= candle.high + tolerance
            if touched and not in_touch:
                touches += 1
            in_touch = touched
        return touches

    @staticmethod
    def _weekly_candles(candles: Sequence[Candle], as_of_ms: int) -> list[Candle]:
        groups: dict[tuple[int, int], list[Candle]] = {}
        for candle in candles:
            dt = datetime.fromtimestamp(candle.ts_ms / 1000, timezone.utc)
            iso = dt.isocalendar()
            monday = date.fromisocalendar(iso.year, iso.week, 1)
            end_ms = int((monday + timedelta(days=7) - date(1970, 1, 1)).total_seconds() * 1000)
            if end_ms <= as_of_ms:
                groups.setdefault((iso.year, iso.week), []).append(candle)
        result = []
        for (year, week), rows in groups.items():
            monday = date.fromisocalendar(year, week, 1)
            start_ms = int((monday - date(1970, 1, 1)).total_seconds() * 1000)
            result.append(Candle(
                ts_ms=start_ms,
                open=rows[0].open,
                high=max(row.high for row in rows),
                low=min(row.low for row in rows),
                close=rows[-1].close,
                volume=sum(row.volume for row in rows),
                quote_volume=sum(row.quote_volume for row in rows if row.quote_volume is not None)
                if any(row.quote_volume is not None for row in rows) else None,
                taker_buy_quote=None,
            ))
        return sorted(result, key=lambda candle: candle.ts_ms)

    def _prior_day_and_week(
        self, symbol: str, daily: Sequence[Candle], hourly: Sequence[Candle], as_of_ms: int
    ) -> list[LevelCandidate]:
        result: list[LevelCandidate] = []
        if daily:
            previous = daily[-1]
            confirmed = previous.ts_ms + _TIMEFRAME_MS["1d"]
            high_ts = self._hourly_extreme_timestamp(
                hourly, previous.ts_ms, confirmed, previous.high, "high"
            )
            low_ts = self._hourly_extreme_timestamp(
                hourly, previous.ts_ms, confirmed, previous.low, "low"
            )
            if high_ts is not None:
                result.append(LevelCandidate("PDH", symbol, previous.high, previous.high, "pdh",
                                             high_ts, confirmed, 0, "resistance"))
            if low_ts is not None:
                result.append(LevelCandidate("PDL", symbol, previous.low, previous.low, "pdl",
                                             low_ts, confirmed, 0, "support"))
        week_rows: dict[tuple[int, int], list[Candle]] = {}
        for candle in daily:
            dt = datetime.fromtimestamp(candle.ts_ms / 1000, timezone.utc)
            iso = dt.isocalendar()
            monday = date.fromisocalendar(iso.year, iso.week, 1)
            end = monday + timedelta(days=7)
            end_ms = int((end - date(1970, 1, 1)).total_seconds() * 86_400_000)
            if end_ms <= as_of_ms:
                week_rows.setdefault((iso.year, iso.week), []).append(candle)
        if week_rows:
            key = max(week_rows)
            rows = week_rows[key]
            end = date.fromisocalendar(key[0], key[1], 1) + timedelta(days=7)
            confirmed = int((end - date(1970, 1, 1)).total_seconds() * 86_400_000)
            high_candle = max(rows, key=lambda candle: candle.high)
            low_candle = min(rows, key=lambda candle: candle.low)
            week_start = int((end - timedelta(days=7) - date(1970, 1, 1)).total_seconds() * 86_400_000)
            high_ts = self._hourly_extreme_timestamp(hourly, week_start, confirmed, high_candle.high, "high")
            low_ts = self._hourly_extreme_timestamp(hourly, week_start, confirmed, low_candle.low, "low")
            if high_ts is not None:
                result.append(LevelCandidate("PWH", symbol, high_candle.high, high_candle.high, "pwh",
                                             high_ts, confirmed, 0, "resistance"))
            if low_ts is not None:
                result.append(LevelCandidate("PWL", symbol, low_candle.low, low_candle.low, "pwl",
                                             low_ts, confirmed, 0, "support"))
        return result

    def _sessions(self, snapshot: MarketSnapshot, as_of_ms: int) -> list[LevelCandidate]:
        timeframe_ms = 300_000 if snapshot.candles_5m else 60_000
        candles = self._closed(snapshot.candles_5m or snapshot.candles_1m, timeframe_ms, as_of_ms)
        if not candles:
            return []
        as_of = datetime.fromtimestamp(as_of_ms / 1000, timezone.utc).date()
        sessions = (("asia", time(0), time(8)), ("london", time(7), time(16)), ("ny", time(13), time(22)))
        output = []
        for name, start_time, end_time in sessions:
            for day in (as_of, as_of - timedelta(days=1)):
                start = datetime.combine(day, start_time, timezone.utc)
                end = datetime.combine(day, end_time, timezone.utc)
                start_ms, end_ms = int(start.timestamp() * 1000), int(end.timestamp() * 1000)
                if end_ms > as_of_ms:
                    continue
                rows = [c for c in candles if start_ms <= c.ts_ms and c.ts_ms + timeframe_ms <= end_ms]
                if not rows:
                    continue
                high_candle = max(rows, key=lambda candle: candle.high)
                low_candle = min(rows, key=lambda candle: candle.low)
                output.extend((
                    LevelCandidate(f"session-{name}-high-{day}", snapshot.symbol, high_candle.high, high_candle.high,
                                   f"session_{name}", high_candle.ts_ms, end_ms, 0, "resistance"),
                    LevelCandidate(f"session-{name}-low-{day}", snapshot.symbol, low_candle.low, low_candle.low,
                                   f"session_{name}", low_candle.ts_ms, end_ms, 0, "support"),
                ))
                break
        return output

    def _volume_profile(self, snapshot: MarketSnapshot, candles: Sequence[Candle]) -> list[LevelCandidate]:
        rows = [c for c in candles[-24:] if c.quote_volume is not None and c.quote_volume > 0]
        if not rows:
            return []
        price = snapshot.price
        if price is None or price <= 0:
            return []
        atr = snapshot.atr_1h or snapshot.atr_4h
        tick = snapshot.tick_size
        width = max(tick or 0.0, (atr / 20) if atr is not None and atr > 0 else price * 0.001)
        bins: dict[int, float] = {}
        volume_peaks: dict[int, tuple[float, int]] = {}
        for candle in rows:
            typical = (candle.high + candle.low + candle.close) / 3
            index = int(math.floor(typical / width))
            bins[index] = bins.get(index, 0.0) + float(candle.quote_volume)
            peak = volume_peaks.get(index)
            if peak is None or float(candle.quote_volume) > peak[0]:
                volume_peaks[index] = (float(candle.quote_volume), candle.ts_ms)
        poc = max(bins, key=bins.get)
        total = sum(bins.values())
        target = total * 0.70
        accumulated = bins[poc]
        low_bin = high_bin = poc
        remaining_left = sorted(index for index in bins if index < poc)
        remaining_right = sorted((index for index in bins if index > poc), reverse=True)
        while accumulated < target and (remaining_left or remaining_right):
            left = remaining_left[-1] if remaining_left else None
            right = remaining_right[-1] if remaining_right else None
            left_gap = low_bin - left if left is not None else math.inf
            right_gap = right - high_bin if right is not None else math.inf
            if left_gap < right_gap or (left_gap == right_gap and bins[left] >= bins[right]):
                low_bin = remaining_left.pop()
                accumulated += bins[low_bin]
            else:
                high_bin = remaining_right.pop()
                accumulated += bins[high_bin]
        end_ms = rows[-1].ts_ms + _TIMEFRAME_MS["1h"]
        values = (
            ("profile_poc", poc * width + width / 2, volume_peaks[poc][1]),
            ("profile_val", low_bin * width, volume_peaks[low_bin][1]),
            ("profile_vah", (high_bin + 1) * width, volume_peaks[high_bin][1]),
        )
        return [
            LevelCandidate(f"{source}-{timestamp}", snapshot.symbol, level_price, level_price, source,
                           timestamp, end_ms, 0, "support" if level_price <= price else "resistance")
            for source, level_price, timestamp in values
        ]

    def _fvgs(self, symbol: str, timeframe: str, candles: Sequence[Candle], as_of_ms: int) -> list[LevelCandidate]:
        width = _TIMEFRAME_MS[timeframe]
        result = []
        highs = np.fromiter((c.high for c in candles), dtype=float, count=len(candles))
        lows = np.fromiter((c.low for c in candles), dtype=float, count=len(candles))
        closed = np.fromiter((c.ts_ms + width <= as_of_ms for c in candles),
                             dtype=bool, count=len(candles))
        for index in range(2, len(candles)):
            first, third = candles[index - 2], candles[index]
            confirmed_at = third.ts_ms + width
            if not closed[index]:
                continue
            if first.high < third.low:
                low, high, side = first.high, third.low, "support"
            elif first.low > third.high:
                low, high, side = third.high, first.low, "resistance"
            else:
                continue
            tail = slice(index + 1, None)
            filled = np.any(closed[tail] & (lows[tail] <= high) & (highs[tail] >= low))
            if not filled:
                result.append(LevelCandidate(
                    f"fvg-{timeframe}-{third.ts_ms}", symbol, low, high, f"fvg_{timeframe}",
                    third.ts_ms, confirmed_at, 0, side,
                ))
        return result

    def _derive_tags(self, snapshot: MarketSnapshot, candidates: Sequence[LevelCandidate]) -> list[TagObservation]:
        output: list[TagObservation] = []
        atr = self._atr(snapshot)
        if atr is None or snapshot.price is None:
            return output
        tol = max(atr * 0.10, (snapshot.tick_size or 0.0) * 3)
        swings = [c for c in candidates if c.source.startswith("swing_") and c.confirmed_at is not None]
        for side, tag in (("resistance", "EQH"), ("support", "EQL")):
            rows = sorted((c for c in swings if c.side == side), key=lambda c: c.price)
            clusters: list[list[LevelCandidate]] = []
            for row in rows:
                if clusters and row.price - clusters[-1][-1].price <= tol:
                    clusters[-1].append(row)
                else:
                    clusters.append([row])
            for cluster in clusters:
                if len(cluster) > 1:
                    output.append(TagObservation(tag, sum(c.price for c in cluster) / len(cluster),
                                                 max(int(c.confirmed_at) for c in cluster)))
        # Round-number and VWAP observations are confluence tags only; neither enters the candidate list.
        magnitude = 10 ** math.floor(math.log10(snapshot.price))
        increments = sorted({magnitude / 10, magnitude / 5, magnitude / 2, magnitude})
        for increment in increments:
            nearest = round(snapshot.price / increment) * increment
            if abs(nearest - snapshot.price) <= atr * 2:
                output.append(TagObservation("ROUND", nearest, snapshot.as_of_ms))
        vwap_candles = self._closed(snapshot.candles_5m, 300_000, snapshot.as_of_ms)
        vwap_rows = [c for c in vwap_candles[-288:] if c.quote_volume is not None and c.quote_volume > 0]
        if vwap_rows:
            volume = sum(float(c.quote_volume) for c in vwap_rows)
            vwap = sum(((c.high + c.low + c.close) / 3) * float(c.quote_volume) for c in vwap_rows) / volume
            output.append(TagObservation("VWAP", vwap, vwap_rows[-1].ts_ms + 300_000))
        return output

    def _cluster(
        self, candidates: Sequence[LevelCandidate], distance: float
    ) -> list[list[LevelCandidate]]:
        ordered = sorted(candidates, key=lambda item: (item.price, item.source, item.level_id))
        clusters: list[list[LevelCandidate]] = []
        max_width = max(distance * 4, 1e-12)
        for candidate in ordered:
            candidate_width = candidate.high - candidate.low
            if candidate_width > max_width:
                clusters.append([candidate])
                continue
            attached = False
            for previous in reversed(clusters):
                previous_low = min(item.low for item in previous)
                previous_high = max(item.high for item in previous)
                previous_width = previous_high - previous_low
                if previous_width > max_width:
                    continue
                gap = max(previous_low - candidate.high, 0.0, candidate.low - previous_high)
                combined_width = max(previous_high, candidate.high) - min(previous_low, candidate.low)
                if gap <= distance and combined_width <= max_width:
                    previous.append(candidate)
                    attached = True
                    break
                if previous_high < candidate.low - distance:
                    break
            if attached:
                continue
            clusters.append([candidate])
        return clusters

    def _zone_for_cluster(
        self,
        snapshot: MarketSnapshot,
        cluster: Sequence[LevelCandidate],
        tags: Sequence[TagObservation],
        tag_distance: float,
    ) -> Optional[tuple[Zone, tuple[tuple[str, float], ...]]]:
        low, high = min(row.low for row in cluster), max(row.high for row in cluster)
        center = sum(row.price * _SOURCE_WEIGHTS.get(row.source, 1.0) for row in cluster) / sum(
            _SOURCE_WEIGHTS.get(row.source, 1.0) for row in cluster
        )
        current = snapshot.price
        side = "pivot" if current is not None and low <= current <= high else (
            "support" if current is not None and center < current else "resistance"
        )
        sources = tuple(sorted({row.source for row in cluster}))
        attached = set()
        if tag_distance > 0:
            for tag in tags:
                distance = max(low - tag.price, 0.0, tag.price - high)
                if distance > tag_distance:
                    continue
                if tag.tag in {"EQL", "EQH"}:
                    expected_side = "support" if tag.tag == "EQL" else "resistance"
                    if not any(row.side == expected_side for row in cluster):
                        continue
                attached.add(tag.tag)
        touches = max((row.touches for row in cluster), default=0)
        extreme = max((int(row.extreme_ts) for row in cluster if row.extreme_ts is not None), default=None)
        confirmed = max((int(row.confirmed_at) for row in cluster if row.confirmed_at is not None), default=None)
        if extreme is None or confirmed is None:
            return None
        saw_count = 0
        bars_1h = self._closed(snapshot.candles_1h, 3_600_000, snapshot.as_of_ms)
        for bar in bars_1h:
            if bar.ts_ms < confirmed:
                continue
            body_lo, body_hi = min(bar.open, bar.close), max(bar.open, bar.close)
            if body_lo < low and body_hi > high:
                saw_count += 1
        origin_sides = {row.side for row in cluster if row.side in {"support", "resistance"}}
        is_flip = (
            (side == "support" and "resistance" in origin_sides and "support" not in origin_sides)
            or (side == "resistance" and "support" in origin_sides and "resistance" not in origin_sides)
        ) and saw_count <= 2
        if is_flip:
            attached.add("SR_FLIP")
        base = min(8.0, sum(_SOURCE_WEIGHTS.get(source, 1.0) for source in sources))
        confluence = min(2.0, 0.45 * max(0, len(sources) - 1))
        tag_bonus = min(1.5, 0.35 * len(attached))
        touch_penalty = min(3.0, 0.45 * touches)
        raw_score = max(0.0, base + confluence + tag_bonus - touch_penalty)
        if saw_count >= 3:
            raw_score *= 0.5 ** min(saw_count - 2, 4)
        if is_flip:
            raw_score *= 1.15
        score = min(10.0, raw_score)
        identity = f"{snapshot.symbol}|{round(low, 12)}|{round(high, 12)}|{','.join(sources)}"
        zone_id = "lz-" + hashlib.sha1(identity.encode()).hexdigest()[:16]
        structure_stamp = max(
            (row.confirmed_at for row in cluster
             if row.source.startswith("swing_") and row.confirmed_at is not None),
            default=None,
        )
        zone = Zone(zone_id, snapshot.symbol, low, high, side, score, sources, tuple(sorted(attached)),
                    touches, extreme, confirmed, True, structure_stamp)
        details = (
            ("source_base", base), ("confluence", confluence), ("tag_bonus", tag_bonus),
            ("touch_penalty", touch_penalty), ("score", score),
        )
        return zone, details

    def _select(
        self,
        scored: Sequence[tuple[Zone, tuple[tuple[str, float], ...]]],
        snapshot: MarketSnapshot,
        atr: Optional[float],
    ) -> list[tuple[Zone, tuple[tuple[str, float], ...]]]:
        if snapshot.price is None or not math.isfinite(snapshot.price):
            return []
        def rank(item: tuple[Zone, tuple[tuple[str, float], ...]]) -> tuple[float, float, str]:
            zone = item[0]
            distance = max(zone.low - snapshot.price, 0.0, snapshot.price - zone.high)
            normalized = distance / atr if atr and atr > 0 else distance / max(snapshot.price, 1e-12)
            relevance = zone.score / (1.0 + normalized)
            return (-relevance, normalized, zone.zone_id)
        ordered = sorted(scored, key=rank)
        chosen: list[tuple[Zone, tuple[tuple[str, float], ...]]] = []
        counts = {"support": 0, "resistance": 0, "pivot": 0}
        max_distance = atr * self.max_distance_atr if atr and self.max_distance_atr is not None else None
        for item in ordered:
            zone = item[0]
            distance = max(zone.low - snapshot.price, 0.0, snapshot.price - zone.high)
            if max_distance is not None and distance > max_distance:
                continue
            if counts.get(zone.side, 0) >= self.max_per_side:
                continue
            chosen.append(item)
            counts[zone.side] = counts.get(zone.side, 0) + 1
            if len(chosen) >= self.max_zones:
                break
        return sorted(chosen, key=lambda item: (item[0].low, item[0].high))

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
        long_reward = (above.low - snapshot.price) if above is not None else None
        short_reward = (snapshot.price - below.high) if below is not None else None
        if cost is not None:
            long_reward = long_reward - snapshot.price * cost if long_reward is not None else None
            short_reward = short_reward - snapshot.price * cost if short_reward is not None else None
        long_rr = long_reward / risk if long_reward is not None and risk > 0 else None
        short_rr = short_reward / risk if short_reward is not None and risk > 0 else None
        long_ok = long_rr is not None and long_rr >= min_rr
        short_ok = short_rr is not None and short_rr >= min_rr
        narrow = not long_ok and not short_ok
        reason = "Ближайшие препятствия не оставляют целевой R:R" if narrow else None
        return CorridorDiagnostic(narrow, True, long_rr, short_rr,
                                  above.zone_id if above else None,
                                  below.zone_id if below else None, reason)
