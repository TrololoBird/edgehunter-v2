"""Preallocated per-symbol rings and immutable causal MarketSnapshot assembly."""

from __future__ import annotations

from copy import deepcopy
import math
from dataclasses import dataclass
from typing import Optional, Sequence

import numpy as np

from core.math_utils import wilder_atr
from core.types import Candle, MarketSnapshot


NEGATIVE_TIMESTAMP = "ts_ms не может быть отрицательным"
TIMEFRAME_MS = {
    "1m": 60_000,
    "5m": 300_000,
    "15m": 900_000,
    "1h": 3_600_000,
    "4h": 14_400_000,
    "1d": 86_400_000,
    "1w": 604_800_000,
}
def aggregate_closed_minutes(bars: Sequence[Candle], *, start_ms: int, end_ms: int) -> Candle | None:
    minute = TIMEFRAME_MS["1m"]
    if start_ms >= end_ms or start_ms % minute or end_ms % minute:
        return None
    if len(bars) != (end_ms - start_ms) // minute or any(
        bar.ts_ms != start_ms + i * minute for i, bar in enumerate(bars)
    ):
        return None

    def total(field):
        values = [getattr(bar, field) for bar in bars]
        return sum(values) if all(value is not None for value in values) else None

    return Candle(start_ms, bars[0].open, max(bar.high for bar in bars), min(bar.low for bar in bars),
                  bars[-1].close, sum(bar.volume for bar in bars), total("quote_volume"), total("taker_buy_quote"))


DEFAULT_CANDLE_CAPACITY = {
    "1m": 1440, "5m": 864, "15m": 672, "1h": 720,
    "4h": 540, "1d": 365, "1w": 104,
}

_CANDLE_DTYPE = np.dtype([
    ("ts_ms", "<i8"),
    ("open", "<f8"), ("high", "<f8"), ("low", "<f8"), ("close", "<f8"),
    ("volume", "<f8"), ("quote_volume", "<f8"), ("taker_buy_quote", "<f8"),
    ("quote_valid", "?"), ("taker_valid", "?"),
])
_FLOW_DTYPE = np.dtype([
    ("ts_ms", "<i8"),
    ("spot_cvd", "<f8"), ("futures_cvd", "<f8"), ("oi_usd", "<f8"),
    ("oi_agg_usd", "<f8"), ("oi_venues_mask", "<u2"),
    ("spot_valid", "?"), ("futures_valid", "?"), ("oi_valid", "?"), ("oi_agg_valid", "?"),
])
FLOW_FRESH_MAX_AGE_MS = 180_000
FLOW_VALID = {
    "spot_cvd": "spot_valid",
    "futures_cvd": "futures_valid",
    "oi_usd": "oi_valid",
    "oi_agg_usd": "oi_agg_valid",
}
VENUE_MASK_BITS = {
    "binanceusdm": 1,
    "bybit": 2,
    "bingx": 4,
    "hyperliquid": 8,
    "okx": 16,
}


def venues_mask(venues: Sequence[str]) -> int:
    mask = 0
    for venue in venues:
        mask |= VENUE_MASK_BITS.get(venue, 0)
    return mask
_LIQ_DTYPE = np.dtype([
    ("ts_ms", "<i8"), ("price", "<f8"), ("notional_usd", "<f8"),
    ("side", "i1"), ("layer", "u1"), ("venue", "U24"),
    ("price_kind", "U16"), ("qty_source", "U24"),
])


@dataclass(frozen=True, slots=True)
class AssetMetadata:
    symbol: str
    tick_size: Optional[float]
    step_size: Optional[float]
    min_notional: Optional[float]
    adv_24h: Optional[float]
    updated_at_ms: int
    has_spot_market: Optional[bool] = None


@dataclass(frozen=True, slots=True)
class FlowPoint:
    ts_ms: int
    spot_cvd: Optional[float]
    futures_cvd: Optional[float]
    oi_usd: Optional[float]
    oi_agg_usd: Optional[float] = None
    oi_venues_mask: Optional[int] = 0
    funding_rate: Optional[float] = None
    funding_interval_h: Optional[int] = None
    basis_pct: Optional[float] = None
    spot_quote_volume: Optional[float] = None
    obi_top5: Optional[float] = None
    mark_price: Optional[float] = None

    oi_ts_ms: Optional[int] = None
    oi_agg_ts_ms: Optional[int] = None
    spot_cvd_ts_ms: Optional[int] = None
    futures_cvd_ts_ms: Optional[int] = None

    @property
    def oi_binance_usd(self) -> Optional[float]:
        return self.oi_usd


@dataclass(frozen=True, slots=True)
class BookPoint:
    ts_ms: int
    bids: tuple[tuple[float, float], ...]
    asks: tuple[tuple[float, float], ...]


@dataclass(frozen=True, slots=True)
class LiquidationPoint:
    ts_ms: int
    price: float
    notional_usd: float
    side: str
    layer: str
    venue: str | None = None
    price_kind: str | None = None
    qty_source: str | None = None


class CandleRingBuffer:
    """Fixed-capacity NumPy ring; snapshots return new immutable Candle values."""

    def __init__(self, capacity: int) -> None:
        if capacity < 1:
            raise ValueError("capacity должен быть положительным")
        self.capacity = capacity
        self._rows = np.empty(capacity, dtype=_CANDLE_DTYPE)
        self._head = 0
        self._count = 0
        self.revision = 0
        self._full_cache: dict[tuple[int, bool], tuple[int, int, tuple[Candle, ...]]] = {}

    def __len__(self) -> int:
        return self._count

    def append(self, candle: Candle) -> bool:
        values = (candle.open, candle.high, candle.low, candle.close, candle.volume)
        if not all(math.isfinite(value) for value in values):
            raise ValueError("Свеча содержит нечисловые OHLCV")
        if candle.high < max(candle.open, candle.close, candle.low) or candle.low > min(candle.open, candle.close):
            raise ValueError("Некорректный диапазон свечи")
        if candle.ts_ms < 0:
            raise ValueError(NEGATIVE_TIMESTAMP)
        latest_idx = (self._head - 1) % self.capacity
        if self._count and candle.ts_ms < int(self._rows[latest_idx]["ts_ms"]):
            return False
        if self._count and candle.ts_ms == int(self._rows[latest_idx]["ts_ms"]):
            index = latest_idx
        else:
            index = self._head
            self._head = (self._head + 1) % self.capacity
            self._count = min(self._count + 1, self.capacity)
        quote_valid = candle.quote_volume is not None and math.isfinite(candle.quote_volume)
        taker_valid = candle.taker_buy_quote is not None and math.isfinite(candle.taker_buy_quote)
        qv = float(candle.quote_volume) if (candle.quote_volume is not None and quote_valid) else np.nan
        tv = float(candle.taker_buy_quote) if (candle.taker_buy_quote is not None and taker_valid) else np.nan
        self._rows[index] = (
            int(candle.ts_ms), float(candle.open), float(candle.high), float(candle.low),
            float(candle.close), float(candle.volume), qv, tv, quote_valid, taker_valid,
        )
        self.revision += 1
        return True

    def merge(self, candles: Sequence[Candle]) -> int:
        """Merge historical candles (including older bars) in ascending ts_ms order."""
        if not candles:
            return 0
        if self._count == 0:
            return sum(self.append(candle) for candle in sorted(candles, key=lambda c: c.ts_ms))
        start = (self._head - self._count) % self.capacity
        indices = (start + np.arange(self._count)) % self.capacity
        by_ts: dict[int, Candle] = {
            int(row["ts_ms"]): self._row_to_candle(row) for row in self._rows[indices]
        }
        before = len(by_ts)
        for candle in candles:
            if self._valid_merge_candle(candle):
                by_ts[candle.ts_ms] = self._preserve_candle_volume(candle, by_ts.get(candle.ts_ms))
        merged = [by_ts[ts] for ts in sorted(by_ts)[-self.capacity:]]
        self._head = 0
        self._count = 0
        for candle in merged:
            self.append(candle)
        self.revision += 1
        return max(0, len(by_ts) - before)

    @staticmethod
    def _valid_merge_candle(candle: Candle) -> bool:
        values = (candle.open, candle.high, candle.low, candle.close, candle.volume)
        return (
            all(math.isfinite(value) for value in values)
            and candle.ts_ms >= 0
            and candle.high >= max(candle.open, candle.close, candle.low)
            and candle.low <= min(candle.open, candle.close)
        )

    @staticmethod
    def _preserve_candle_volume(candle: Candle, existing: Candle | None) -> Candle:
        if existing is None or (candle.quote_volume is not None and candle.taker_buy_quote is not None):
            return candle
        return Candle(
            candle.ts_ms, candle.open, candle.high, candle.low, candle.close, candle.volume,
            candle.quote_volume if candle.quote_volume is not None else existing.quote_volume,
            candle.taker_buy_quote if candle.taker_buy_quote is not None else existing.taker_buy_quote,
        )

    def _row_to_candle(self, row) -> Candle:
        return Candle(
            int(row["ts_ms"]), float(row["open"]), float(row["high"]), float(row["low"]),
            float(row["close"]), float(row["volume"]),
            float(row["quote_volume"]) if bool(row["quote_valid"]) else None,
            float(row["taker_buy_quote"]) if bool(row["taker_valid"]) else None,
        )

    def snapshot(
        self,
        *,
        as_of_ms: int,
        interval_ms: int,
        require_taker_buy_quote: bool = True,
        max_items: Optional[int] = None,
    ) -> tuple[Candle, ...]:
        if interval_ms <= 0:
            raise ValueError("interval_ms должен быть положительным")
        if max_items is not None and max_items < 0:
            raise ValueError("max_items не может быть отрицательным")
        if self._count == 0 or max_items == 0:
            return ()
        cutoff = as_of_ms - interval_ms
        if max_items is not None:
            return self._limited_snapshot(cutoff, require_taker_buy_quote, max_items)
        return self._full_snapshot(cutoff, (interval_ms, require_taker_buy_quote))

    def _limited_snapshot(self, cutoff: int, require_taker_buy_quote: bool, max_items: int) -> tuple[Candle, ...]:
        matched_indices: list[int] = []
        rows = self._rows
        for offset in range(1, self._count + 1):
            idx = (self._head - offset) % self.capacity
            row = rows[idx]
            if int(row["ts_ms"]) > cutoff:
                continue
            if require_taker_buy_quote and (not bool(row["quote_valid"]) or not bool(row["taker_valid"])):
                continue
            matched_indices.append(idx)
            if len(matched_indices) >= max_items:
                break
        matched_indices.reverse()
        return tuple(self._row_to_candle(rows[idx]) for idx in matched_indices)

    def _full_snapshot(self, cutoff: int, cache_key: tuple[int, bool]) -> tuple[Candle, ...]:
        latest_ts = int(self._rows[(self._head - 1) % self.capacity]["ts_ms"])
        if cutoff >= latest_ts:
            cached = self._full_cache.get(cache_key)
            if cached is not None and cached[0] == self.revision and cached[1] <= cutoff:
                return cached[2]
        start = (self._head - self._count) % self.capacity
        indices = (start + np.arange(self._count)) % self.capacity
        rows = self._rows[indices]
        eligible = rows["ts_ms"] <= cutoff
        if cache_key[1]:
            eligible &= rows["quote_valid"] & rows["taker_valid"]
        sub = rows[eligible]
        result = self._decode_candle_rows(sub)
        if cutoff >= latest_ts:
            self._full_cache[cache_key] = (self.revision, latest_ts, result)
        return result

    @staticmethod
    def _decode_candle_rows(sub: np.ndarray) -> tuple[Candle, ...]:
        return tuple(
            Candle(ts, o, h, low_v, c, v, q if qv else None, t if tv else None)
            for ts, o, h, low_v, c, v, q, t, qv, tv in zip(
                sub["ts_ms"].tolist(),
                sub["open"].tolist(),
                sub["high"].tolist(),
                sub["low"].tolist(),
                sub["close"].tolist(),
                sub["volume"].tolist(),
                sub["quote_volume"].tolist(),
                sub["taker_buy_quote"].tolist(),
                sub["quote_valid"].tolist(),
                sub["taker_valid"].tolist(),
            )
        ) if len(sub) else ()

    def latest_closed(self, *, as_of_ms: int, interval_ms: int,
                      require_taker_buy_quote: bool = True) -> Optional[Candle]:
        if interval_ms <= 0:
            raise ValueError("interval_ms должен быть положительным")
        cutoff = as_of_ms - interval_ms
        rows = self._rows
        for offset in range(1, self._count + 1):
            row = rows[(self._head - offset) % self.capacity]
            if int(row["ts_ms"]) > cutoff:
                continue
            if require_taker_buy_quote and (not bool(row["quote_valid"]) or not bool(row["taker_valid"])):
                continue
            return self._row_to_candle(row)
        return None


class _FlowRing:
    def __init__(self, capacity: int) -> None:
        if capacity < 1:
            raise ValueError("capacity должен быть положительным")
        self.capacity = capacity
        self.rows = np.empty(capacity, dtype=_FLOW_DTYPE)
        self.head = 0
        self.count = 0
        self.latest_values: dict[str, tuple[int, float]] = {}

    def append(
        self, ts_ms: int, spot_cvd: Optional[float], futures_cvd: Optional[float],
        oi_usd: Optional[float], oi_agg_usd: Optional[float] = None,
        oi_venues_mask: int = 0,
    ) -> None:
        vals = [spot_cvd, futures_cvd, oi_usd, oi_agg_usd]
        valid = [value is not None and math.isfinite(value) for value in vals]
        mask = int(oi_venues_mask) if valid[3] else 0
        self._update_latest_values(ts_ms, vals, valid)
        if self.count and ts_ms <= self.rows[(self.head - 1) % self.capacity]["ts_ms"]:
            self._store_out_of_order(ts_ms, vals, valid, mask)
            return
        index = self.head
        self.head = (self.head + 1) % self.capacity
        self.count = min(self.count + 1, self.capacity)
        self.rows[index] = self._pack_row(ts_ms, vals, valid, mask)

    def _update_latest_values(self, ts_ms: int, vals, valid) -> None:
        for field, value, is_valid in zip(FLOW_VALID, vals, valid):
            previous = self.latest_values.get(field)
            if is_valid and value is not None and (previous is None or ts_ms >= previous[0]):
                self.latest_values[field] = (ts_ms, value)

    def _store_out_of_order(self, ts_ms: int, vals, valid, mask: int) -> None:
        start = (self.head - self.count) % self.capacity
        ordered = self.rows[(start + np.arange(self.count)) % self.capacity]
        timestamps = ordered["ts_ms"]
        position = int(np.searchsorted(timestamps, ts_ms))
        if position < self.count and int(timestamps[position]) == ts_ms:
            index = (start + position) % self.capacity
            mask = self._merge_existing_fields(self.rows[index], vals, valid, mask)
            self.rows[index] = self._pack_row(ts_ms, vals, valid, mask)
            return
        row = np.array([self._pack_row(ts_ms, vals, valid, mask)], dtype=self.rows.dtype)
        merged = np.concatenate((ordered[:position], row, ordered[position:]))
        if len(merged) > self.capacity:
            merged = merged[-self.capacity:]
        self.rows[:len(merged)] = merged
        self.count = len(merged)
        self.head = self.count % self.capacity

    @staticmethod
    def _merge_existing_fields(previous, vals, valid, mask: int) -> int:
        for offset, (value_field, valid_field) in enumerate(FLOW_VALID.items()):
            if not valid[offset] and previous[valid_field]:
                vals[offset] = float(previous[value_field])
                valid[offset] = True
        if (not valid[3] or not mask) and previous["oi_agg_valid"]:
            return int(previous["oi_venues_mask"])
        return mask

    @staticmethod
    def _pack_row(ts_ms: int, vals, valid, mask: int) -> tuple:
        return (
            ts_ms,
            float(vals[0]) if valid[0] else np.nan,
            float(vals[1]) if valid[1] else np.nan,
            float(vals[2]) if valid[2] else np.nan,
            float(vals[3]) if valid[3] else np.nan,
            mask,
            *valid,
        )

    def _at_or_before(self, field: str, stamp: int, max_age_ms: int) -> tuple[int, float] | None:
        if not self.count:
            return None
        start = (self.head - self.count) % self.capacity
        recent = self.latest_values.get(field)
        if recent and recent[0] <= stamp:
            return recent if recent[0] >= max(stamp - max_age_ms, int(self.rows[start]["ts_ms"])) else None
        left, right = 0, self.count
        while left < right:
            mid = (left + right) // 2
            if self.rows[(start + mid) % self.capacity]["ts_ms"] <= stamp:
                left = mid + 1
            else:
                right = mid
        for offset in range(left - 1, -1, -1):
            row = self.rows[(start + offset) % self.capacity]
            ts = int(row["ts_ms"])
            if stamp - ts > max_age_ms:
                break
            if row[FLOW_VALID[field]]:
                return ts, float(row[field])
        return None

    def latest_value(self, field: str, as_of_ms: int) -> float | None:
        sample = self._at_or_before(field, as_of_ms, FLOW_FRESH_MAX_AGE_MS)
        return sample[1] if sample else None

    def window_delta(self, field: str, as_of_ms: int, window_ms: int) -> float | None:
        end = self._at_or_before(field, as_of_ms, FLOW_FRESH_MAX_AGE_MS)
        start = self._at_or_before(field, as_of_ms - window_ms, FLOW_FRESH_MAX_AGE_MS)
        if start is None or end is None or end[0] <= start[0]:
            return None
        if field == "oi_agg_usd":
            # Never diff aggregated OI across mismatched venue sets.
            start_mask = self._mask_at(start[0])
            end_mask = self._mask_at(end[0])
            if not start_mask or start_mask != end_mask:
                return None
        return end[1] - start[1]

    def _mask_at(self, ts_ms: int) -> int:
        if not self.count:
            return 0
        start = (self.head - self.count) % self.capacity
        left, right = 0, self.count
        while left < right:
            mid = (left + right) // 2
            if int(self.rows[(start + mid) % self.capacity]["ts_ms"]) <= ts_ms:
                left = mid + 1
            else:
                right = mid
        for offset in range(left - 1, -1, -1):
            row = self.rows[(start + offset) % self.capacity]
            row_ts = int(row["ts_ms"])
            if row_ts < ts_ms:
                break
            if row_ts == ts_ms and row["oi_agg_valid"]:
                return int(row["oi_venues_mask"])
        return 0

    def snapshot(self, *, as_of_ms: int, max_items: Optional[int] = None) -> tuple[FlowPoint, ...]:
        if not self.count or max_items == 0:
            return ()
        if max_items is not None:
            return self._limited_snapshot(as_of_ms, max_items)
        start = (self.head - self.count) % self.capacity
        indices = (start + np.arange(self.count)) % self.capacity
        return tuple(self._as_flow_point(row) for row in self.rows[indices] if int(row["ts_ms"]) <= as_of_ms)

    def _limited_snapshot(self, as_of_ms: int, max_items: int) -> tuple[FlowPoint, ...]:
        out: list[FlowPoint] = []
        for offset in range(1, self.count + 1):
            row = self.rows[(self.head - offset) % self.capacity]
            if int(row["ts_ms"]) > as_of_ms:
                continue
            out.append(self._as_flow_point(row))
            if len(out) >= max_items:
                break
        out.reverse()
        return tuple(out)

    @staticmethod
    def _as_flow_point(row) -> FlowPoint:
        return FlowPoint(
            int(row["ts_ms"]),
            float(row["spot_cvd"]) if row["spot_valid"] else None,
            float(row["futures_cvd"]) if row["futures_valid"] else None,
            float(row["oi_usd"]) if row["oi_valid"] else None,
            float(row["oi_agg_usd"]) if row["oi_agg_valid"] else None,
            int(row["oi_venues_mask"]) if row["oi_agg_valid"] else 0,
        )

    def latest(self, *, as_of_ms: int) -> Optional[FlowPoint]:
        if not self.count:
            return None
        row = self.rows[(self.head - 1) % self.capacity]
        if int(row["ts_ms"]) > as_of_ms:
            return None
        return self._as_flow_point(row)


class _ChartFlowHistory:
    WIDTH_MS = TIMEFRAME_MS["5m"]
    WINDOW_MS = 24 * TIMEFRAME_MS["1h"]

    def __init__(self) -> None:
        self.buckets: dict[int, dict[str, tuple[int, float]]] = {}
        self.bucket_masks: dict[int, int] = {}

    def append(self, ts_ms: int, spot_cvd: float | None, futures_cvd: float | None,
               oi_usd: float | None, oi_agg_usd: float | None = None,
               oi_venues_mask: int = 0) -> None:
        bucket = ts_ms // self.WIDTH_MS * self.WIDTH_MS
        samples = self.buckets.get(bucket)
        if samples is None:
            samples = self.buckets[bucket] = {}
            if len(self.buckets) > self.WINDOW_MS // self.WIDTH_MS + 1:
                oldest = min(self.buckets)
                del self.buckets[oldest]
                self.bucket_masks.pop(oldest, None)
        for field, value in zip(FLOW_VALID, (spot_cvd, futures_cvd, oi_usd, oi_agg_usd)):
            previous = samples.get(field)
            if value is not None and math.isfinite(value) and (previous is None or ts_ms >= previous[0]):
                samples[field] = (ts_ms, value)
                if field == "oi_agg_usd":
                    self.bucket_masks[bucket] = int(oi_venues_mask)

    def reset_cvd(self, field: str) -> None:
        for samples in self.buckets.values():
            samples.pop(field, None)

    def snapshot(self, as_of_ms: int) -> tuple[FlowPoint, ...]:
        cutoff = as_of_ms - self.WINDOW_MS
        points = []
        for bucket, samples in sorted(self.buckets.items()):
            if bucket + self.WIDTH_MS <= cutoff or bucket > as_of_ms:
                continue
            visible = {field: sample for field, sample in samples.items() if cutoff <= sample[0] <= as_of_ms}
            if visible:
                points.append(FlowPoint(
                    max(stamp for stamp, _ in visible.values()),
                    *(visible[field][1] if field in visible else None for field in FLOW_VALID),  # type: ignore[misc]
                    oi_venues_mask=self.bucket_masks.get(bucket, 0) if "oi_agg_usd" in visible else 0,
                ))
        return tuple(points)


class SnapshotStore:
    """Owns all mutable rings on the asyncio thread and creates closed-bar snapshots."""

    def __init__(
        self,
        symbols: Sequence[str] = (),
        *,
        candle_capacity: Optional[dict[str, int]] = None,
        flow_capacity: int = 3900,
        book_capacity: int = 240,
        liquidation_capacity: int = 400,
    ) -> None:
        capacities = dict(DEFAULT_CANDLE_CAPACITY)
        if candle_capacity:
            unknown = set(candle_capacity) - set(TIMEFRAME_MS)
            if unknown:
                raise ValueError(f"Неизвестные таймфреймы: {sorted(unknown)}")
            capacities.update(candle_capacity)
        self._capacities = capacities
        self._flow_capacity = flow_capacity
        self._book_capacity = book_capacity
        self._liq_capacity = liquidation_capacity
        if min(flow_capacity, book_capacity, liquidation_capacity) < 1:
            raise ValueError("Вместимость потоковых колец должна быть положительной")
        self._candles: dict[str, dict[str, CandleRingBuffer]] = {}
        self._flows: dict[str, _FlowRing] = {}
        self._chart_flows: dict[str, _ChartFlowHistory] = {}
        self._flow_cvd_live: dict[str, tuple[bool, bool]] = {}
        self._oi_flows: dict[str, _FlowRing] = {}
        self._books: dict[str, list[Optional[BookPoint]]] = {}
        self._book_heads: dict[str, int] = {}
        self._latest_books: dict[str, BookPoint] = {}
        self._liquidations: dict[str, np.ndarray] = {}
        self._liq_heads: dict[str, int] = {}
        self._liq_counts: dict[str, int] = {}
        self._metadata: dict[str, AssetMetadata] = {}
        self._derivatives: dict[str, dict] = {}
        self._flow_aux: dict[str, dict[str, float | int | None]] = {}
        self._market_aux_ts: dict[str, int] = {}
        self._live_minutes: dict[str, tuple[int, Candle]] = {}
        self._last_market: dict[str, tuple[int, Optional[float], Optional[float], Optional[float], Optional[float]]] = {}
        self._atr_cache: dict[tuple[str, str], tuple[int, int, Optional[float]]] = {}
        for symbol in symbols:
            self.ensure_symbol(symbol)

    def ensure_symbol(self, symbol: str) -> None:
        if not symbol:
            raise ValueError("symbol не может быть пустым")
        if symbol in self._candles:
            return
        self._candles[symbol] = {
            timeframe: CandleRingBuffer(self._capacities[timeframe]) for timeframe in TIMEFRAME_MS
        }
        self._flows[symbol] = _FlowRing(self._flow_capacity)
        self._chart_flows[symbol] = _ChartFlowHistory()
        self._oi_flows[symbol] = _FlowRing(min(self._flow_capacity, 500))
        self._books[symbol] = [None] * self._book_capacity
        self._book_heads[symbol] = 0
        self._liquidations[symbol] = np.empty(self._liq_capacity, dtype=_LIQ_DTYPE)
        self._liq_heads[symbol] = 0
        self._liq_counts[symbol] = 0

    @property
    def symbols(self) -> tuple[str, ...]:
        return tuple(self._candles)

    def set_metadata(self, metadata: AssetMetadata) -> None:
        self.ensure_symbol(metadata.symbol)
        self._metadata[metadata.symbol] = metadata

    def asset_metadata(self, symbol: str) -> Optional[AssetMetadata]:
        return self._metadata.get(symbol)

    def candle_version(self, symbol: str, timeframe: str) -> int:
        buffers = self._candles.get(symbol)
        if buffers is None:
            return 0
        ring = buffers.get(timeframe)
        return ring.revision if ring is not None else 0

    def append_candle(self, symbol: str, timeframe: str, candle: Candle) -> bool:
        if timeframe not in TIMEFRAME_MS:
            raise ValueError(f"Неизвестный таймфрейм: {timeframe}")
        self.ensure_symbol(symbol)
        return self._candles[symbol][timeframe].append(candle)

    def merge_candles(self, symbol: str, timeframe: str, candles: Sequence[Candle]) -> int:
        if timeframe not in TIMEFRAME_MS:
            raise ValueError(f"Неизвестный таймфрейм: {timeframe}")
        self.ensure_symbol(symbol)
        return self._candles[symbol][timeframe].merge(candles)

    def _rollup_closed_bucket(self, symbol: str, timeframe: str, end_ms: int) -> Candle | None:
        minute = TIMEFRAME_MS["1m"]
        expected = TIMEFRAME_MS[timeframe] // minute
        bars = self.candles(symbol, "1m", as_of_ms=end_ms, max_items=expected, require_taker_buy_quote=False)
        return aggregate_closed_minutes(bars, start_ms=end_ms - expected * minute, end_ms=end_ms)

    def rollup_from_1m(self, symbol: str, candle_1m: Candle) -> list[str]:
        """Aggregate closed higher-timeframe bars when a minute bucket completes."""
        completed = []
        end_ms = candle_1m.ts_ms + TIMEFRAME_MS["1m"]
        for tf in ("5m", "15m", "1h", "4h"):
            if end_ms % TIMEFRAME_MS[tf]:
                continue
            aggregate = self._rollup_closed_bucket(symbol, tf, end_ms)
            if aggregate is not None and self.append_candle(symbol, tf, aggregate):
                completed.append(tf)
        return completed

    def repair_rollups_from_1m(self, symbol: str, restored: Sequence[Candle], *, as_of_ms: int) -> dict[str, tuple[Candle, ...]]:
        """Fill unavailable closed higher-timeframe buckets touched by the restored minutes."""
        result = {}
        for tf in ("5m", "15m", "1h", "4h"):
            width = TIMEFRAME_MS[tf]
            existing = {bar.ts_ms for bar in self.candles(symbol, tf, as_of_ms=as_of_ms,
                                                         require_taker_buy_quote=False)}
            starts = sorted({bar.ts_ms // width * width for bar in restored} - existing)
            recovered = tuple(
                aggregate for start in starts if start + width <= as_of_ms
                if (aggregate := self._rollup_closed_bucket(symbol, tf, start + width)) is not None
            )
            if recovered:
                self.merge_candles(symbol, tf, recovered)
                result[tf] = recovered
        return result

    def append_flow(
        self,
        symbol: str,
        ts_ms: int,
        *,
        spot_cvd: Optional[float],
        futures_cvd: Optional[float],
        oi_usd: Optional[float] = None,
        oi_binance_usd: Optional[float] = None,
        oi_agg_usd: Optional[float] = None,
        oi_venues_mask: int = 0,
        from_archive: bool = False,
    ) -> None:
        self.ensure_symbol(symbol)
        binance_oi = oi_binance_usd if oi_binance_usd is not None else oi_usd
        # Archived totals have no epoch identifier and cannot anchor the live seed.
        if from_archive:
            spot_cvd = futures_cvd = None
        self._flows[symbol].append(ts_ms, spot_cvd, futures_cvd, binance_oi, oi_agg_usd, oi_venues_mask)
        if spot_cvd is not None or futures_cvd is not None or binance_oi is not None or oi_agg_usd is not None:
            self._chart_flows[symbol].append(ts_ms, spot_cvd, futures_cvd, binance_oi, oi_agg_usd, oi_venues_mask)

    def reset_cvd(self, symbol: str, field: str | None = None) -> None:
        # A reseed changes the cumulative origin. Clear that channel's anchors
        # before inserting any samples from the new series.
        ring = self._flows.get(symbol)
        for channel in (field,) if field is not None else ("spot_cvd", "futures_cvd"):
            if ring is not None:
                ring.rows[FLOW_VALID[channel]].fill(False)
                ring.latest_values.pop(channel, None)
                self._chart_flows[symbol].reset_cvd(channel)
        spot, futures = self._flow_cvd_live.get(symbol, (False, False))
        self._flow_cvd_live[symbol] = (spot if field == "futures_cvd" else False,
                                       futures if field == "spot_cvd" else False)

    def set_flow_cvd_freshness(self, symbol: str, *, spot_live: bool, futures_live: bool) -> None:
        """Record WS liveness separately from the last trade timestamp."""
        self.ensure_symbol(symbol)
        self._flow_cvd_live[symbol] = (bool(spot_live), bool(futures_live))

    def append_book(
        self, symbol: str, ts_ms: int,
        bids: Sequence[Sequence[float]], asks: Sequence[Sequence[float]],
    ) -> None:
        if ts_ms < 0:
            raise ValueError(NEGATIVE_TIMESTAMP)
        self.ensure_symbol(symbol)
        bid_rows = _clean_book_side(bids, reverse=True)
        ask_rows = _clean_book_side(asks, reverse=False)
        if not bid_rows or not ask_rows:
            raise ValueError("Стакан должен содержать обе стороны")
        point = BookPoint(ts_ms, bid_rows, ask_rows)
        head = self._book_heads[symbol]
        self._books[symbol][head] = point
        self._book_heads[symbol] = (head + 1) % self._book_capacity
        prev_latest = self._latest_books.get(symbol)
        if prev_latest is None or point.ts_ms >= prev_latest.ts_ms:
            self._latest_books[symbol] = point

    def append_liquidation(
        self, symbol: str, *, ts_ms: int, price: float, notional_usd: float,
        side: str, layer: str = "cex_est", venue: str | None = None,
        price_kind: str | None = None, qty_source: str | None = None,
    ) -> None:
        if ts_ms < 0 or not all(math.isfinite(value) and value > 0 for value in (price, notional_usd)):
            raise ValueError("Цена и номинал ликвидации должны быть конечными и положительными")
        if side not in {"long", "short"} or layer not in {"cex_est", "hyperliquid_fact"}:
            raise ValueError("Неизвестная сторона или слой ликвидации")
        self.ensure_symbol(symbol)
        head = self._liq_heads[symbol]
        self._liquidations[symbol][head] = (
            ts_ms, price, notional_usd, 1 if side == "long" else -1,
            1 if layer == "hyperliquid_fact" else 0, venue or "", price_kind or "", qty_source or "",
        )
        self._liq_heads[symbol] = (head + 1) % self._liq_capacity
        self._liq_counts[symbol] = min(self._liq_counts[symbol] + 1, self._liq_capacity)

    def set_market_values(
        self,
        symbol: str,
        *,
        ts_ms: int,
        price: Optional[float],
        funding_rate: Optional[float],
        ls_global: Optional[float],
        top_ratio: Optional[float],
        update_last: bool = True,
    ) -> None:
        self.ensure_symbol(symbol)
        if ts_ms < 0:
            raise ValueError(NEGATIVE_TIMESTAMP)
        values = (price, funding_rate, ls_global, top_ratio)
        for value in values:
            if value is not None and not math.isfinite(value):
                raise ValueError("Рыночные значения должны быть конечными или None")
        old = self._last_market.get(symbol, (0, None, None, None, None))
        if not update_last or symbol not in self._market_aux_ts:
            self._market_aux_ts[symbol] = ts_ms
        if not update_last or ts_ms < old[0] or price is None:
            ts_ms, price = old[:2]
        self._last_market[symbol] = (ts_ms, price, funding_rate, ls_global, top_ratio)

    def candles(
        self, symbol: str, timeframe: str, *, as_of_ms: int, max_items: Optional[int] = None,
        require_taker_buy_quote: bool = True,
    ) -> tuple[Candle, ...]:
        if symbol not in self._candles:
            return ()
        return self._candles[symbol][timeframe].snapshot(
            as_of_ms=as_of_ms, interval_ms=TIMEFRAME_MS[timeframe],
            require_taker_buy_quote=require_taker_buy_quote, max_items=max_items,
        )

    def latest_candle(self, symbol: str, timeframe: str, *, as_of_ms: int,
                      require_taker_buy_quote: bool = True) -> Optional[Candle]:
        if symbol not in self._candles or timeframe not in TIMEFRAME_MS:
            return None
        return self._candles[symbol][timeframe].latest_closed(
            as_of_ms=as_of_ms, interval_ms=TIMEFRAME_MS[timeframe],
            require_taker_buy_quote=require_taker_buy_quote)

    def has_continuous_candles(
        self, symbol: str, timeframe: str, *, as_of_ms: int, min_bars: int,
        require_taker_buy_quote: bool = False,
    ) -> bool:
        """Return True when the trailing closed bars have no tail or internal gaps."""
        width = TIMEFRAME_MS.get(timeframe)
        if not width or min_bars < 1:
            return False
        bars = self.candles(
            symbol, timeframe, as_of_ms=as_of_ms, max_items=min_bars,
            require_taker_buy_quote=require_taker_buy_quote,
        )
        if len(bars) < min_bars:
            return False
        if not 0 <= as_of_ms - bars[-1].ts_ms - width < width:
            return False
        return all(bars[i].ts_ms - bars[i - 1].ts_ms == width for i in range(1, len(bars)))

    def find_candle_gaps(
        self, symbol: str, timeframe: str, *, as_of_ms: int, lookback_bars: int,
    ) -> list[tuple[int, int]]:
        """Return missing [start_ms, end_ms) intervals within the closed lookback window."""
        width = TIMEFRAME_MS.get(timeframe)
        if not width or lookback_bars < 1:
            return []
        latest_expected_start = (as_of_ms // width - 1) * width
        window_start = latest_expected_start - (lookback_bars - 1) * width
        if window_start < 0:
            window_start = 0
        bars = self.candles(
            symbol, timeframe, as_of_ms=as_of_ms, max_items=lookback_bars + 2,
            require_taker_buy_quote=False,
        )
        present = {bar.ts_ms for bar in bars if window_start <= bar.ts_ms <= latest_expected_start}
        gaps: list[tuple[int, int]] = []
        gap_start: int | None = None
        for ts in range(window_start, latest_expected_start + width, width):
            if ts not in present:
                if gap_start is None:
                    gap_start = ts
            elif gap_start is not None:
                gaps.append((gap_start, ts))
                gap_start = None
        if gap_start is not None:
            gaps.append((gap_start, latest_expected_start + width))
        return gaps

    def latest_flow_point(self, symbol: str, *, as_of_ms: int) -> Optional[FlowPoint]:
        ring = self._flows.get(symbol)
        return ring.latest(as_of_ms=as_of_ms) if ring is not None else None

    def set_derivatives(self, symbol: str, snapshot: dict) -> None:
        self._derivatives[symbol] = snapshot

    def set_flow_aux(
        self,
        symbol: str,
        *,
        ts_ms: int,
        mark_price: Optional[float] = None,
        basis_pct: Optional[float] = None,
        spot_quote_volume: Optional[float] = None,
    ) -> None:
        aux = self._flow_aux.setdefault(symbol, {})
        if mark_price is not None and math.isfinite(mark_price) and mark_price > 0:
            aux["mark_price"] = float(mark_price)
            aux["mark_ts_ms"] = ts_ms
        if basis_pct is not None and math.isfinite(basis_pct):
            aux["basis_pct"] = float(basis_pct)
            aux["basis_ts_ms"] = ts_ms
        if spot_quote_volume is not None and math.isfinite(spot_quote_volume) and spot_quote_volume >= 0:
            aux["spot_quote_volume"] = float(spot_quote_volume)
            aux["spot_vol_ts_ms"] = ts_ms

    def derivatives(self, symbol: str, *, as_of_ms: int) -> dict | None:
        snapshot = self._derivatives.get(symbol)
        if snapshot and 0 <= as_of_ms - snapshot["as_of_ms"] <= 300_000:
            return snapshot
        return None

    def course_entry_flow(self, symbol: str, *, as_of_ms: int) -> dict:
        """Reconstruct event-time context from retained samples, not feed arrival times."""
        ring = self._flows.get(symbol)
        context = {"source": "event_time_flow_buffer", "as_of_ms": as_of_ms}
        for field in ("spot_cvd", "futures_cvd", "oi_usd"):
            context[field] = self._course_flow_context(ring, field, as_of_ms)
        return context

    @staticmethod
    def _course_flow_context(ring, field, as_of_ms):
        window = TIMEFRAME_MS["15m"]
        sample = ring._at_or_before(field, as_of_ms, window) if ring is not None else None
        if sample is None:
            return {"value": None, "sample_age_ms": None, "sample_status": "missing", "delta_15m": None}
        age = as_of_ms - sample[0]
        max_age = 300_000 if field == "oi_usd" else FLOW_FRESH_MAX_AGE_MS
        if age > max_age:
            return {"value": None, "sample_age_ms": age, "sample_status": "stale", "delta_15m": None}
        baseline = ring._at_or_before(field, as_of_ms - window, max_age)
        return {
            "value": sample[1],
            "sample_age_ms": age,
            "sample_status": "fresh",
            "delta_15m": sample[1] - baseline[1] if baseline and sample[0] > baseline[0] else None,
        }

    def latest_cvd(self, symbol: str, field: str, *, as_of_ms: int) -> float | None:
        ring = self._flows.get(symbol)
        return ring.latest_value(field, as_of_ms) if ring is not None else None

    def latest_archival_flow(self, symbol: str, *, as_of_ms: int) -> FlowPoint | None:
        point = self.latest_flow_point(symbol, as_of_ms=as_of_ms)
        if point is None or point.ts_ms % 60_000 == 0:
            return None
        # Archive reference data only when it was already available at the flow event.
        ref_ms = point.ts_ms
        derivatives = self.derivatives(symbol, as_of_ms=ref_ms)
        aggregated = derivatives.get("oi_usd") if derivatives else None
        ring = self._flows[symbol]
        binance = ring._at_or_before("oi_usd", ref_ms, 300_000)
        spot, futures = self._recent_archival_cvd(ring, point)
        live = self._flow_cvd_live.get(symbol)
        spot_live, futures_live = (True, True) if live is None else (bool(live[0]), bool(live[1]))
        if not spot_live:
            spot = None
        if not futures_live:
            futures = None
        funding_rate, funding_interval_h = self._archival_funding(symbol, ref_ms, derivatives)
        aux = self._flow_aux.get(symbol) or {}
        mark_price = self._archival_aux_value(aux, "mark_price", "mark_ts_ms", ref_ms)
        basis_pct = self._archival_aux_value(aux, "basis_pct", "basis_ts_ms", ref_ms)
        spot_quote_volume = None
        if spot_live:
            spot_quote_volume = self._archival_aux_value(aux, "spot_quote_volume", "spot_vol_ts_ms", ref_ms)
        obi_top5 = self._archival_book_imbalance(symbol, ref_ms)

        return FlowPoint(
            point.ts_ms, spot, futures, binance[1] if binance else None,
            aggregated if aggregated is not None else point.oi_agg_usd,
            (derivatives or {}).get("oi_venues_mask", 0) if aggregated is not None else point.oi_venues_mask,
            funding_rate=funding_rate,
            funding_interval_h=funding_interval_h,
            basis_pct=basis_pct,
            spot_quote_volume=spot_quote_volume,
            obi_top5=obi_top5,
            mark_price=mark_price,
        )

    @classmethod
    def _recent_archival_cvd(cls, ring: _FlowRing, point: FlowPoint) -> tuple[float | None, float | None]:
        spot, futures = point.spot_cvd, point.futures_cvd
        for offset in range(1, ring.count + 1):
            if spot is not None and futures is not None:
                break
            row = ring.rows[(ring.head - offset) % ring.capacity]
            row_ts = int(row["ts_ms"])
            if row_ts % 60_000 == 0:
                continue
            age_ms = point.ts_ms - row_ts
            if age_ms < 0:
                continue
            if age_ms > 2_000:
                break
            if spot is None:
                spot = cls._archival_cvd_value(row, "spot_valid", "spot_cvd")
            if futures is None:
                futures = cls._archival_cvd_value(row, "futures_valid", "futures_cvd")
        return spot, futures

    @staticmethod
    def _archival_cvd_value(row, valid_field: str, value_field: str) -> float | None:
        return float(row[value_field]) if row[valid_field] else None

    def _archival_funding(self, symbol: str, ref_ms: int, derivatives: dict | None) -> tuple[float | None, int | None]:
        funding_rate, funding_interval_h = self._archival_binance_funding(derivatives)
        if funding_rate is None:
            funding_rate = self._archival_market_funding(symbol, ref_ms)
        if funding_rate is None and derivatives:
            funding_rate = self._finite_archival_funding(derivatives.get("funding_8h"))
            if funding_rate is not None and funding_interval_h is None:
                funding_interval_h = 8
        return funding_rate, funding_interval_h

    @classmethod
    def _archival_binance_funding(cls, derivatives: dict | None) -> tuple[float | None, int | None]:
        if not derivatives:
            return None, None
        b_venue = (derivatives.get("venues") or {}).get("binanceusdm")
        if not isinstance(b_venue, dict):
            return None, None
        funding_rate = cls._finite_archival_funding(b_venue.get("funding"))
        hours = b_venue.get("funding_hours")
        if isinstance(hours, (int, float)) and math.isfinite(hours) and hours > 0:
            return funding_rate, int(round(hours))
        return funding_rate, None

    @staticmethod
    def _finite_archival_funding(value) -> float | None:
        if isinstance(value, (int, float)) and math.isfinite(value):
            return float(value)
        return None

    def _archival_market_funding(self, symbol: str, ref_ms: int) -> float | None:
        market = self._last_market.get(symbol)
        aux_ts = self._market_aux_ts.get(symbol)
        if market is not None and aux_ts is not None and 0 <= ref_ms - aux_ts <= 300_000:
            rate = market[2]
            if rate is not None and math.isfinite(rate):
                return float(rate)
        return None

    @staticmethod
    def _archival_aux_value(aux: dict, value_field: str, ts_field: str, ref_ms: int) -> float | None:
        stamp = aux.get(ts_field)
        if isinstance(stamp, int) and 0 <= ref_ms - stamp <= 60_000 and aux.get(value_field) is not None:
            return float(aux[value_field])
        return None

    def _archival_book_imbalance(self, symbol: str, ref_ms: int) -> float | None:
        book = self.latest_book(symbol, as_of_ms=ref_ms, max_age_ms=10_000)
        if book is None or not book.bids or not book.asks:
            return None
        bid_vol = sum(q for _, q in book.bids[:5] if math.isfinite(q) and q > 0)
        ask_vol = sum(q for _, q in book.asks[:5] if math.isfinite(q) and q > 0)
        denom = bid_vol + ask_vol
        return (bid_vol - ask_vol) / denom if denom > 0 else None

    def latest_market(self, symbol: str) -> Optional[tuple[int, Optional[float], Optional[float], Optional[float], Optional[float]]]:
        return self._last_market.get(symbol)
    def flow_points(self, symbol: str, *, as_of_ms: int, max_items: Optional[int] = None) -> tuple[FlowPoint, ...]:
        return self._flows[symbol].snapshot(as_of_ms=as_of_ms, max_items=max_items) if symbol in self._flows else ()

    def chart_flow_points(self, symbol: str, *, as_of_ms: int) -> tuple[FlowPoint, ...]:
        history = self._chart_flows.get(symbol)
        return history.snapshot(as_of_ms) if history is not None else ()

    def append_oi(self, symbol: str, ts_ms: int, oi_usd: float) -> None:
        self.ensure_symbol(symbol)
        self._oi_flows[symbol].append(ts_ms, None, None, oi_usd)

    def oi_points(self, symbol: str, *, as_of_ms: int) -> tuple[FlowPoint, ...]:
        ring = self._oi_flows.get(symbol)
        return ring.snapshot(as_of_ms=as_of_ms) if ring is not None else ()

    def book_points(self, symbol: str, *, as_of_ms: int) -> tuple[BookPoint, ...]:
        ring = self._books.get(symbol)
        if ring is None:
            return ()
        head = self._book_heads[symbol]
        points = (point for point in ring[head:] + ring[:head] if point is not None and point.ts_ms <= as_of_ms)
        return tuple(sorted(points, key=lambda point: point.ts_ms))

    def latest_book(self, symbol: str, *, as_of_ms: int, max_age_ms: int = 2_000) -> Optional[BookPoint]:
        cached = self._latest_books.get(symbol)
        if cached is not None and cached.ts_ms <= as_of_ms:
            return cached if as_of_ms - cached.ts_ms <= max_age_ms else None
        ring = self._books.get(symbol)
        if ring is None:
            return None
        points = (point for point in ring if point is not None and point.ts_ms <= as_of_ms)
        latest = max(points, key=lambda point: point.ts_ms, default=None)
        return latest if latest is not None and as_of_ms - latest.ts_ms <= max_age_ms else None

    def liquidation_points(self, symbol: str, *, as_of_ms: int) -> tuple[LiquidationPoint, ...]:
        if symbol not in self._liquidations:
            return ()
        count, head = self._liq_counts[symbol], self._liq_heads[symbol]
        start = (head - count) % self._liq_capacity
        indices = (start + np.arange(count)) % self._liq_capacity
        result = []
        for row in self._liquidations[symbol][indices]:
            if int(row["ts_ms"]) > as_of_ms:
                continue
            result.append(LiquidationPoint(
                int(row["ts_ms"]), float(row["price"]), float(row["notional_usd"]),
                "long" if row["side"] == 1 else "short",
                "hyperliquid_fact" if row["layer"] == 1 else "cex_est", str(row["venue"]) or None,
                str(row["price_kind"]) or None, str(row["qty_source"]) or None,
            ))
        return tuple(result)

    def evict_symbol(self, symbol: str) -> None:
        for name in ("_candles", "_flows", "_oi_flows", "_books", "_book_heads", "_latest_books", "_liquidations",
                     "_liq_heads", "_liq_counts", "_metadata", "_last_market", "_market_aux_ts",
                     "_flow_cvd_live", "_live_minutes", "_derivatives", "_flow_aux", "_chart_flows"):
            getattr(self, name).pop(symbol, None)
        for tf in TIMEFRAME_MS:
            self._atr_cache.pop((symbol, tf), None)

    def copy_symbol(self, symbol: str) -> "SnapshotStore":
        """Copy one symbol's rings on their owning thread for worker calculations."""
        result = SnapshotStore()
        for name in ("_candles", "_flows", "_oi_flows", "_books", "_book_heads", "_latest_books", "_liquidations",
                     "_liq_heads", "_liq_counts", "_metadata", "_last_market", "_market_aux_ts",
                     "_flow_cvd_live", "_live_minutes"):
            source = getattr(self, name)
            if symbol in source:
                getattr(result, name)[symbol] = deepcopy(source[symbol])
        return result

    def set_live_minute(self, symbol: str, candle: Candle, *, observed_ms: int) -> None:
        self._live_minutes[symbol] = observed_ms, candle

    def live_daily(self, symbol: str, *, as_of_ms: int) -> Candle | None:
        minute, hour, day = (TIMEFRAME_MS[tf] for tf in ("1m", "1h", "1d"))
        start = as_of_ms // day * day
        hours = self.candles(
            symbol, "1h", as_of_ms=as_of_ms, max_items=(as_of_ms - start) // hour,
            require_taker_buy_quote=False,
        )
        closed_hours = sum(bar.ts_ms >= start for bar in hours)
        minutes = self.candles(
            symbol, "1m", as_of_ms=as_of_ms, max_items=(as_of_ms - start - closed_hours * hour) // minute,
            require_taker_buy_quote=False,
        )
        bars = {"1h": hours, "1m": minutes}
        return self._live_daily(symbol, bars, as_of_ms)

    def _live_daily(self, symbol, bars, as_of_ms):
        minute, hour, day = (TIMEFRAME_MS[tf] for tf in ("1m", "1h", "1d"))
        start = as_of_ms // day * day
        hours = [bar for bar in bars["1h"] if bar.ts_ms >= start]
        if any(bar.ts_ms != start + index * hour for index, bar in enumerate(hours)):
            return None
        minute_start = start + len(hours) * hour
        minutes = [bar for bar in bars["1m"] if bar.ts_ms >= minute_start]
        live = self._live_minutes.get(symbol)
        if live and live[0] <= as_of_ms and live[1].ts_ms == as_of_ms // minute * minute:
            minutes.append(live[1])
        if any(bar.ts_ms != minute_start + index * minute for index, bar in enumerate(minutes)):
            return None
        today = hours + minutes
        if not today or (minutes[-1].ts_ms + minute if minutes else minute_start) <= as_of_ms - minute:
            return None

        def total(field):
            values = [getattr(bar, field) for bar in today]
            return sum(values) if all(value is not None for value in values) else None

        return Candle(start, today[0].open, max(bar.high for bar in today), min(bar.low for bar in today),
                      today[-1].close, total("volume"), total("quote_volume"), total("taker_buy_quote"))

    def build_snapshot(self, symbol: str, *, as_of_ms: int) -> MarketSnapshot:
        buffers = self._candles.get(symbol)
        if buffers is None:
            return MarketSnapshot(symbol, as_of_ms)
        bars = {
            timeframe: buffers[timeframe].snapshot(
                as_of_ms=as_of_ms, interval_ms=interval, require_taker_buy_quote=False,
            )
            for timeframe, interval in TIMEFRAME_MS.items()
        }
        metadata = self._metadata.get(symbol)
        price, price_ts, aux = self._snapshot_market_values(symbol, as_of_ms, bars["1m"])
        meta = metadata
        liq = tuple((row.price, row.notional_usd, row.side) for row in self.liquidation_points(symbol, as_of_ms=as_of_ms))
        book = self.latest_book(symbol, as_of_ms=as_of_ms, max_age_ms=30_000)
        funding_rate, ls_global, top_ratio = aux[2:] if aux is not None else (None, None, None)
        bids, asks, book_ts = (book.bids, book.asks, book.ts_ms) if book is not None else (None, None, None)
        return MarketSnapshot(
            symbol=symbol,
            as_of_ms=as_of_ms,
            price=price,
            price_ts_ms=price_ts,
            tick_size=meta.tick_size if meta else None,
            adv_24h=meta.adv_24h if meta else None,
            atr_15m=self._snapshot_atr(symbol, "15m", bars["15m"], buffers["15m"].revision),
            atr_1h=self._snapshot_atr(symbol, "1h", bars["1h"], buffers["1h"].revision),
            atr_4h=self._snapshot_atr(symbol, "4h", bars["4h"], buffers["4h"].revision),
            candles_1m=bars["1m"] or None,
            candles_5m=bars["5m"] or None,
            candles_15m=bars["15m"] or None,
            candles_1h=bars["1h"] or None,
            candles_4h=bars["4h"] or None,
            candles_1d=bars["1d"] or None,
            candles_1w=bars["1w"] or None,
            zones=None,
            anomalies=None,
            liq_levels=liq or None,
            funding_rate=funding_rate,
            ls_global=ls_global,
            top_ratio=top_ratio,
            live_candle_1d=self._live_daily(symbol, bars, as_of_ms),
            bids=bids,
            asks=asks,
            orderbook_ts_ms=book_ts,
            has_spot_market=meta.has_spot_market if meta else None,
            **self._snapshot_flow_fields(symbol, as_of_ms, meta),  # type: ignore[arg-type]
        )

    def _snapshot_market_values(self, symbol, as_of_ms, minute_bars):
        market = self._last_market.get(symbol)
        aux_ts = self._market_aux_ts.get(symbol)
        aux = market if aux_ts is not None and 0 <= as_of_ms - aux_ts <= 300_000 else None
        fresh = market if market is not None and market[0] <= as_of_ms and as_of_ms - market[0] <= 60_000 else None
        price, price_ts = None, None
        if fresh is not None and fresh[1] is not None:
            price_ts, price = fresh[:2]
        elif minute_bars:
            closing_bar = minute_bars[-1]
            price = closing_bar.close
        return price, price_ts, aux

    def _snapshot_atr(self, symbol: str, tf: str, series: tuple[Candle, ...], revision: int) -> float | None:
        if len(series) < 14:
            return None
        width = TIMEFRAME_MS[tf]
        tail = series[-14:]
        if any(tail[i].ts_ms - tail[i - 1].ts_ms != width for i in range(1, len(tail))):
            return None
        last_ts = series[-1].ts_ms
        key = (symbol, tf)
        entry = self._atr_cache.get(key)
        if entry is not None and entry[0] == revision and entry[1] == last_ts:
            return entry[2]
        value = wilder_atr(series)
        self._atr_cache[key] = (revision, last_ts, value)
        return value

    def _snapshot_flow_fields(self, symbol, as_of_ms, meta) -> dict[str, float | None]:
        ring = self._flows.get(symbol)
        if ring is None:
            return {}
        spot_live, futures_live = self._flow_cvd_live.get(symbol, (True, True))
        spot_live = spot_live and (meta is None or meta.has_spot_market is not False)
        fields = {"oi_usd": ring.latest_value("oi_usd", as_of_ms)}
        for field, live in (("spot_cvd", spot_live), ("futures_cvd", futures_live)):
            if live:
                fields[field] = ring.latest_value(field, as_of_ms)
                fields[f"{field}_15m"] = ring.window_delta(field, as_of_ms, TIMEFRAME_MS["15m"])
                fields[f"{field}_1h"] = ring.window_delta(field, as_of_ms, TIMEFRAME_MS["1h"])
        return fields


def _clean_book_side(rows: Sequence[Sequence[float]], *, reverse: bool) -> tuple[tuple[float, float], ...]:
    clean: list[tuple[float, float]] = []
    for row in rows:
        if len(row) < 2:
            continue
        try:
            price, quantity = float(row[0]), float(row[1])
        except (TypeError, ValueError):
            continue
        if math.isfinite(price) and math.isfinite(quantity) and price > 0 and quantity > 0:
            clean.append((price, quantity))
    clean.sort(key=lambda item: item[0], reverse=reverse)
    return tuple(clean)
