"""Deterministic BTC/ETH V-rebound (flush + spot-led absorption) FSM detector."""

from __future__ import annotations

import logging
import math
from copy import deepcopy
from dataclasses import asdict, dataclass, field
from typing import Optional, Sequence

from core.math_utils import modified_zscore, vwap_contribution
from core.types import Candle
from snapshot.store import TIMEFRAME_MS, FlowPoint, LiquidationPoint

logger = logging.getLogger(__name__)

MINUTE_MS = 60_000
MACRO_REBOUND_SYMBOLS = ("BTCUSDT", "ETHUSDT")
MACRO_REBOUND_HORIZONS = {
    "15m": 15 * MINUTE_MS,
    "1h": 60 * MINUTE_MS,
    "4h": 4 * 60 * MINUTE_MS,
}


@dataclass(frozen=True, slots=True)
class MacroReboundConfig:
    dp_15m_thresholds: dict[str, float] = field(
        default_factory=lambda: {"BTCUSDT": -0.8, "ETHUSDT": -1.1},
    )
    dp_30m_thresholds: dict[str, float] = field(
        default_factory=lambda: {"BTCUSDT": -1.2, "ETHUSDT": -1.6},
    )
    price_z_30m_threshold: float = -3.0
    bounce_min_pct: dict[str, float] = field(
        default_factory=lambda: {"BTCUSDT": 0.45, "ETHUSDT": 0.65},
    )
    oi_flush_pct: dict[str, float] = field(
        default_factory=lambda: {"BTCUSDT": -0.35, "ETHUSDT": -0.50},
    )
    reclaim_min: float = 0.45
    sync_secondary_reclaim_min: float = 0.30
    coalesce_reclaim_min: float = 0.35
    coalesce_window_ms: int = 60_000
    sync_window_ms: int = 10 * MINUTE_MS
    arm_ttl_ms: int = 45 * MINUTE_MS
    bounce_max_ms: int = 20 * MINUTE_MS
    cooldown_ms: int = 45 * MINUTE_MS
    early_reset_break_pct: float = 0.30
    top_candle_fraction: float = 0.35
    short_cover_oi_drop_pct: float = -0.15
    min_obi: float = 0.15
    max_spread_bps: float = 8.0


@dataclass(frozen=True, slots=True)
class MacroReboundInput:
    symbol: str
    bar_close_ms: int
    bars_1m: tuple[Candle, ...]
    flows: tuple[FlowPoint, ...] = ()
    oi_samples: tuple[tuple[int, float], ...] = ()
    liquidations: tuple[LiquidationPoint, ...] = ()
    obi_binance: Optional[float] = None
    obi_bingx: Optional[float] = None
    spread_bps: Optional[float] = None
    thin_book_risk: bool = False
    crossed_book: bool = False
    data_gaps: tuple[str, ...] = ()
    structural_anchor: bool = False


@dataclass(slots=True)
class SymbolMacroReboundState:
    symbol: str
    phase: str = "IDLE"
    last_bar_ts_ms: int = 0
    flush_high: Optional[float] = None
    flush_high_ts_ms: Optional[int] = None
    flush_low: Optional[float] = None
    flush_low_ts_ms: Optional[int] = None
    oi_before_flush: Optional[float] = None
    oi_at_low: Optional[float] = None
    oi_before_flush_ts_ms: Optional[int] = None
    oi_at_low_ts_ms: Optional[int] = None
    cvd_spot_at_low: Optional[float] = None
    cvd_perp_at_low: Optional[float] = None
    breakdown_5m_open: Optional[float] = None
    episode_pv: float = 0.0
    episode_v: float = 0.0
    dp_15m_arm: Optional[float] = None
    dp_30m_arm: Optional[float] = None
    price_z_30m_arm: Optional[float] = None
    cooldown_until_ms: int = 0
    last_flush_low: Optional[float] = None


@dataclass(frozen=True, slots=True)
class MacroReboundEvent:
    signal_id: str
    ts_ms: int
    symbol: str
    pair_symbol: Optional[str]
    subtype: str  # SYNC_V_REBOUND | SINGLE_V_REBOUND | SHORT_COVER_ONLY
    send_to_telegram: bool
    entry_price: float
    flush_high: float
    flush_low: float
    flush_low_ts_ms: int
    reclaim_ratio: float
    bounce_pct: float
    dp_15m: Optional[float]
    dp_30m: Optional[float]
    price_z_30m: Optional[float]
    delta_cvd_spot: Optional[float]
    delta_cvd_perp: Optional[float]
    oi_flush_chg_pct: Optional[float]
    oi_bounce_chg_pct: Optional[float]
    obi_binance: Optional[float]
    obi_bingx: Optional[float]
    spread_bps: Optional[float]
    tags: tuple[str, ...] = ()
    pair_status: Optional[dict[str, object]] = None
    observation_kind: str = "V_REBOUND"
    is_trade_entry: bool = False
    direction: str = "LONG"
    first_ts_ms: int | None = None
    available_at_ms: int | None = None
    available_price: float | None = None
    long_liquidations_usd_by_venue: dict[str, float] | None = None


def _other_symbol(symbol: str) -> str:
    return "ETHUSDT" if symbol == "BTCUSDT" else "BTCUSDT"


def _contiguous_move_pct(bars: Sequence[Candle], minutes: int) -> Optional[float]:
    if len(bars) < minutes:
        return None
    window = bars[-minutes:]
    first, latest = window[0], window[-1]
    if (first.open <= 0 or latest.close <= 0
            or not math.isfinite(first.open) or not math.isfinite(latest.close)):
        return None
    if any(b.ts_ms - a.ts_ms != MINUTE_MS for a, b in zip(window, window[1:])):
        return None
    return 100.0 * (latest.close - first.open) / first.open


def _price_z_30m(bars: Sequence[Candle]) -> Optional[float]:
    dp_30m = _contiguous_move_pct(bars, 30)
    if dp_30m is None or len(bars) < 50:
        return None
    history: list[float] = []
    for end_idx in range(29, len(bars) - 1):
        start_bar, end_bar = bars[end_idx - 29], bars[end_idx]
        if (end_bar.ts_ms - start_bar.ts_ms == 29 * MINUTE_MS
                and start_bar.open > 0 and end_bar.close > 0):
            history.append(100.0 * (end_bar.close - start_bar.open) / start_bar.open)
    return modified_zscore(dp_30m, history, min_n=20)


def _latest_oi_at(
    oi_samples: Sequence[tuple[int, float]], target_ms: int,
) -> tuple[Optional[float], Optional[int]]:
    latest_ts = None
    latest_val = None
    for ts, val in oi_samples:
        if 0 <= target_ms - ts <= 300_000 and math.isfinite(val) and val > 0 and (latest_ts is None or ts > latest_ts):
            latest_ts, latest_val = ts, float(val)
    return latest_val, latest_ts


def _latest_cvd_at(flows: Sequence[FlowPoint], target_ms: int) -> tuple[Optional[float], Optional[float]]:
    spot: Optional[float] = None
    perp: Optional[float] = None
    spot_ts = perp_ts = -1
    for pt in flows:
        if pt.ts_ms > target_ms:
            continue
        if pt.spot_cvd is not None and math.isfinite(pt.spot_cvd) and pt.ts_ms >= spot_ts:
            spot_ts = pt.ts_ms
            spot = float(pt.spot_cvd)
        if pt.futures_cvd is not None and math.isfinite(pt.futures_cvd) and pt.ts_ms >= perp_ts:
            perp_ts = pt.ts_ms
            perp = float(pt.futures_cvd)
    return spot, perp


def _breakdown_5m_open(bars: Sequence[Candle], start_ts_ms: int, end_close_ms: int) -> Optional[float]:
    buckets: dict[int, list[Candle]] = {}
    for bar in bars:
        if bar.ts_ms < start_ts_ms or bar.ts_ms + MINUTE_MS > end_close_ms:
            continue
        bucket = (bar.ts_ms // TIMEFRAME_MS["5m"]) * TIMEFRAME_MS["5m"]
        buckets.setdefault(bucket, []).append(bar)
    worst_drop = 0.0
    worst_open: Optional[float] = None
    for bucket_bars in buckets.values():
        b_open = bucket_bars[0].open
        b_close = bucket_bars[-1].close
        if b_open > 0:
            drop = (b_close - b_open) / b_open
            if drop < worst_drop:
                worst_drop = drop
                worst_open = b_open
    return worst_open


def rebound_catchup_start(cursor_ms: int, latest_ms: int, *, limit: int = 60) -> int:
    return max(cursor_ms + MINUTE_MS, latest_ms - (limit - 1) * MINUTE_MS) if cursor_ms else latest_ms


def rebound_catchup_minutes(bars: Sequence[Candle], *, start_ms: int) -> tuple[Candle, ...]:
    ready = []
    for bar in bars:
        if bar.ts_ms < start_ms:
            continue
        if bar.ts_ms != start_ms + len(ready) * MINUTE_MS:
            break
        ready.append(bar)
    return tuple(ready)


class MacroReboundEngine:
    """Pair-coordinated deterministic V-rebound FSM for BTCUSDT and ETHUSDT."""

    def __init__(self, config: MacroReboundConfig = MacroReboundConfig()) -> None:
        self.config = config
        self.states: dict[str, SymbolMacroReboundState] = {
            sym: SymbolMacroReboundState(symbol=sym) for sym in MACRO_REBOUND_SYMBOLS
        }
        self._pending_coalesce: Optional[dict] = None
        self._last_confirmed: dict[str, dict] = {}
        self._live_metrics: dict[str, dict] = {}

    def checkpoint(self) -> dict:
        return {
            "states": {symbol: asdict(state) for symbol, state in self.states.items()},
            "pending_coalesce": deepcopy(self._pending_coalesce),
            "last_confirmed": deepcopy(self._last_confirmed),
            "live_metrics": deepcopy(self._live_metrics),
        }

    def restore(self, checkpoint: dict) -> None:
        self.states = {symbol: SymbolMacroReboundState(**state) for symbol, state in checkpoint["states"].items()}
        self._pending_coalesce = deepcopy(checkpoint["pending_coalesce"])
        self._last_confirmed = deepcopy(checkpoint["last_confirmed"])
        self._live_metrics = deepcopy(checkpoint["live_metrics"])

    def skip_missing_prefix(self, symbol: str, next_bar_ms: int) -> None:
        state = self.get_state(symbol)
        if state.phase == "FLUSH_ARMED":
            self._reset_armed(state)
        self._live_metrics.pop(symbol, None)
        state.last_bar_ts_ms = next_bar_ms - MINUTE_MS

    def get_state(self, symbol: str) -> SymbolMacroReboundState:
        if symbol not in self.states:
            self.states[symbol] = SymbolMacroReboundState(symbol=symbol)
        return self.states[symbol]

    def _reset_armed(self, st: SymbolMacroReboundState) -> None:
        st.phase = "IDLE"
        st.flush_high = st.flush_high_ts_ms = None
        st.flush_low = st.flush_low_ts_ms = None
        st.oi_before_flush = st.oi_at_low = None
        st.oi_before_flush_ts_ms = st.oi_at_low_ts_ms = None
        st.cvd_spot_at_low = st.cvd_perp_at_low = None
        st.breakdown_5m_open = None
        st.episode_pv = st.episode_v = 0.0
        st.dp_15m_arm = st.dp_30m_arm = st.price_z_30m_arm = None

    def _arm_flush(
        self,
        st: SymbolMacroReboundState,
        bars: Sequence[Candle],
        flows: Sequence[FlowPoint],
        oi_samples: Sequence[tuple[int, float]],
        dp15: Optional[float],
        dp30: Optional[float],
        pz30: Optional[float],
    ) -> None:
        lookback = bars[-30:] if len(bars) >= 30 else bars[-15:]
        peak_idx = max(range(len(lookback)), key=lambda i: lookback[i].high)
        peak_bar = lookback[peak_idx]
        after_peak = lookback[peak_idx:]
        low_idx = min(range(len(after_peak)), key=lambda i: after_peak[i].low)
        low_bar = after_peak[low_idx]
        low_close_ms = low_bar.ts_ms + MINUTE_MS
        pv_total = 0.0
        v_total = 0.0
        for item in after_peak:
            pv, v = vwap_contribution(item)
            pv_total += pv
            v_total += v
        spot_low, perp_low = _latest_cvd_at(flows, low_close_ms)
        st.phase = "FLUSH_ARMED"
        st.flush_high = peak_bar.high
        st.flush_high_ts_ms = peak_bar.ts_ms
        st.flush_low = low_bar.low
        st.flush_low_ts_ms = low_close_ms
        st.oi_before_flush, st.oi_before_flush_ts_ms = _latest_oi_at(oi_samples, peak_bar.ts_ms)
        st.oi_at_low, st.oi_at_low_ts_ms = _latest_oi_at(oi_samples, low_close_ms)
        st.cvd_spot_at_low = spot_low
        st.cvd_perp_at_low = perp_low
        st.breakdown_5m_open = _breakdown_5m_open(bars, peak_bar.ts_ms, low_close_ms)
        st.episode_pv = pv_total
        st.episode_v = v_total
        st.dp_15m_arm = dp15
        st.dp_30m_arm = dp30
        st.price_z_30m_arm = pz30

    def _snapshot_metrics(self, symbol: str, inp: MacroReboundInput, st: SymbolMacroReboundState) -> dict:
        bar = inp.bars_1m[-1]
        spot_now, perp_now = _latest_cvd_at(inp.flows, inp.bar_close_ms)
        delta_spot = (
            spot_now - st.cvd_spot_at_low
            if spot_now is not None and st.cvd_spot_at_low is not None else None
        )
        delta_perp = (
            perp_now - st.cvd_perp_at_low
            if perp_now is not None and st.cvd_perp_at_low is not None else None
        )
        reclaim = None
        if st.flush_high is not None and st.flush_low is not None and st.flush_high > st.flush_low:
            reclaim = (bar.close - st.flush_low) / (st.flush_high - st.flush_low)
        return {
            "symbol": symbol,
            "phase": st.phase,
            "ts_ms": inp.bar_close_ms,
            "reclaim_ratio": reclaim,
            "delta_cvd_spot": delta_spot,
            "delta_cvd_perp": delta_perp,
            "price": bar.close,
        }

    def _build_event(
        self,
        *,
        subtype: str,
        send_to_telegram: bool,
        lead: dict,
        pair_symbol: Optional[str] = None,
        pair_status: Optional[dict] = None,
        first_ts_ms: int | None = None,
        available_at_ms: int | None = None,
    ) -> MacroReboundEvent:
        sym = lead["symbol"]
        ts_ms = lead["ts_ms"]
        return MacroReboundEvent(
            signal_id=f"{sym}:{subtype}:{ts_ms}",
            ts_ms=ts_ms,
            symbol=sym,
            pair_symbol=pair_symbol,
            subtype=subtype,
            send_to_telegram=send_to_telegram,
            entry_price=lead["entry_price"],
            flush_high=lead["flush_high"],
            flush_low=lead["flush_low"],
            flush_low_ts_ms=lead["flush_low_ts_ms"],
            reclaim_ratio=lead["reclaim_ratio"],
            bounce_pct=lead["bounce_pct"],
            dp_15m=lead["dp_15m"],
            dp_30m=lead["dp_30m"],
            price_z_30m=lead["price_z_30m"],
            delta_cvd_spot=lead["delta_cvd_spot"],
            delta_cvd_perp=lead["delta_cvd_perp"],
            oi_flush_chg_pct=lead["oi_flush_chg_pct"],
            oi_bounce_chg_pct=lead["oi_bounce_chg_pct"],
            obi_binance=lead["obi_binance"],
            obi_bingx=lead["obi_bingx"],
            spread_bps=lead["spread_bps"],
            tags=tuple(lead["tags"]),
            pair_status=pair_status,
            first_ts_ms=ts_ms if first_ts_ms is None else first_ts_ms,
            available_at_ms=ts_ms if available_at_ms is None else available_at_ms,
            long_liquidations_usd_by_venue=lead.get("long_liquidations_usd_by_venue"),
        )

    def _finalize_confirmed(self, conf: dict) -> list[MacroReboundEvent]:
        cfg = self.config
        symbol = conf["symbol"]
        other = _other_symbol(symbol)
        ts_ms = conf["ts_ms"]
        pending = self._pending_coalesce
        if pending is not None and pending["symbol"] == other and ts_ms <= pending["expires_at_ms"]:
            first = pending["confirm"]
            self._pending_coalesce = None
            self._last_confirmed.pop(other, None)
            self._last_confirmed.pop(symbol, None)
            return [self._build_event(
                subtype="SYNC_V_REBOUND", send_to_telegram=True, lead=first, pair_symbol=symbol,
                available_at_ms=ts_ms,
                pair_status={
                    "pair_symbol": symbol,
                    "reclaim_ratio": conf["reclaim_ratio"],
                    "delta_cvd_spot": conf["delta_cvd_spot"],
                    "delta_cvd_perp": conf["delta_cvd_perp"],
                    "bounce_pct": conf["bounce_pct"],
                    "synced": True,
                },
            )]

        prev_other = self._last_confirmed.get(other)
        if prev_other is not None and 0 <= ts_ms - prev_other["ts_ms"] <= cfg.sync_window_ms:
            self._last_confirmed.pop(other, None)
            return [self._build_event(
                subtype="SYNC_V_REBOUND", send_to_telegram=True, lead=conf, pair_symbol=other,
                first_ts_ms=prev_other["ts_ms"],
                pair_status={
                    "pair_symbol": other,
                    "reclaim_ratio": prev_other["reclaim_ratio"],
                    "delta_cvd_spot": prev_other["delta_cvd_spot"],
                    "delta_cvd_perp": prev_other["delta_cvd_perp"],
                    "bounce_pct": prev_other["bounce_pct"],
                    "synced": True,
                },
            )]

        other_state = self.get_state(other)
        other_live = self._live_metrics.get(other) or {}
        other_live_ts = other_live.get("ts_ms")
        other_live_fresh = other_live_ts is not None and 0 <= ts_ms - other_live_ts <= cfg.sync_window_ms
        other_reclaim = other_live.get("reclaim_ratio") if other_live_fresh else None
        other_spot = other_live.get("delta_cvd_spot") if other_live_fresh else None
        if (other_state.phase == "FLUSH_ARMED" and other_reclaim is not None
                and other_reclaim >= cfg.coalesce_reclaim_min and self._pending_coalesce is None):
            self._pending_coalesce = {
                "symbol": symbol,
                "confirm": conf,
                "expires_at_ms": ts_ms + cfg.coalesce_window_ms,
            }
            return []

        if (other_state.phase == "FLUSH_ARMED" and other_reclaim is not None
                and other_reclaim >= cfg.sync_secondary_reclaim_min
                and other_spot is not None and other_spot > 0):
            return [self._build_event(
                subtype="SYNC_V_REBOUND", send_to_telegram=True, lead=conf, pair_symbol=other,
                pair_status={
                    "pair_symbol": other,
                    "reclaim_ratio": other_reclaim,
                    "delta_cvd_spot": other_spot,
                    "phase": other_state.phase,
                    "synced": True,
                },
            )]

        self._last_confirmed[symbol] = conf
        return [self._build_event(
            subtype="SINGLE_V_REBOUND", send_to_telegram=True, lead=conf, pair_symbol=other,
            pair_status={
                "pair_symbol": other,
                "phase": other_state.phase,
                "reclaim_ratio": other_reclaim,
                "delta_cvd_spot": other_spot,
                "synced": False,
            },
        )]

    def flush_pending(self, now_ms: int) -> list[MacroReboundEvent]:
        pending = self._pending_coalesce
        if pending is None or now_ms <= pending["expires_at_ms"]:
            return []
        conf = pending["confirm"]
        other = _other_symbol(conf["symbol"])
        other_state = self.get_state(other)
        # Keep event-clock (bar_close_ms) and wall-clock (now_ms) aligned:
        # give the paired symbol a 15s grace window if its expires_at_ms 1m bar has not closed/arrived yet.
        if (other_state.last_bar_ts_ms + MINUTE_MS < pending["expires_at_ms"]
                and now_ms <= pending["expires_at_ms"] + 15_000):
            return []
        self._pending_coalesce = None
        other_live = self._live_metrics.get(other) or {}
        other_reclaim = other_live.get("reclaim_ratio")
        other_spot = other_live.get("delta_cvd_spot")
        if (other_state.phase == "FLUSH_ARMED" and other_reclaim is not None
                and other_reclaim >= self.config.sync_secondary_reclaim_min
                and other_spot is not None and other_spot > 0):
            return [self._build_event(
                subtype="SYNC_V_REBOUND", send_to_telegram=True, lead=conf, pair_symbol=other,
                available_at_ms=pending["expires_at_ms"],
                pair_status={
                    "pair_symbol": other,
                    "reclaim_ratio": other_reclaim,
                    "delta_cvd_spot": other_spot,
                    "phase": other_state.phase,
                    "synced": True,
                },
            )]
        self._last_confirmed[conf["symbol"]] = conf
        return [self._build_event(
            subtype="SINGLE_V_REBOUND", send_to_telegram=True, lead=conf, pair_symbol=other,
            available_at_ms=pending["expires_at_ms"],
            pair_status={
                "pair_symbol": other,
                "phase": other_state.phase,
                "reclaim_ratio": other_reclaim,
                "delta_cvd_spot": other_spot,
                "synced": False,
            },
        )]

    def _detect_flush(self, inp):
        symbol = inp.symbol
        cfg = self.config
        dp15 = _contiguous_move_pct(inp.bars_1m, 15)
        dp30 = _contiguous_move_pct(inp.bars_1m, 30)
        pz30 = _price_z_30m(inp.bars_1m)
        flush_hit = (
            (dp15 is not None and dp15 <= cfg.dp_15m_thresholds[symbol])
            or (dp30 is not None and dp30 <= cfg.dp_30m_thresholds[symbol])
            or (pz30 is not None and pz30 <= cfg.price_z_30m_threshold)
        )

        return dp15, dp30, pz30, flush_hit

    def _clear_cooldown(self, st, inp, bar, flush_hit):
        if st.phase != "COOLDOWN":
            return True
        cfg = self.config
        if inp.bar_close_ms >= st.cooldown_until_ms:
            st.phase = "IDLE"
            return True
        if flush_hit and st.last_flush_low is not None and bar.low <= st.last_flush_low * (
            1.0 - cfg.early_reset_break_pct / 100.0
        ):
            st.phase = "IDLE"
            return True
        return False

    def _update_armed(self, st, inp, bar):
        pv, v = vwap_contribution(bar)
        st.episode_pv += pv
        st.episode_v += v
        if not (st.flush_low is None or bar.low < st.flush_low):
            return
        st.flush_low = bar.low
        st.flush_low_ts_ms = inp.bar_close_ms
        st.oi_at_low, st.oi_at_low_ts_ms = _latest_oi_at(inp.oi_samples, inp.bar_close_ms)
        st.cvd_spot_at_low, st.cvd_perp_at_low = _latest_cvd_at(inp.flows, inp.bar_close_ms)
        if st.flush_high_ts_ms is not None:
            st.breakdown_5m_open = _breakdown_5m_open(inp.bars_1m, st.flush_high_ts_ms, inp.bar_close_ms)

    def _record_and_flush(self, inp, st):
        self._live_metrics[inp.symbol] = self._snapshot_metrics(inp.symbol, inp, st)
        return self.flush_pending(inp.bar_close_ms)

    def _armed_gates(self, inp, st, bar, flush_range):
        cfg = self.config
        symbol = inp.symbol
        elapsed_ms = inp.bar_close_ms - st.flush_low_ts_ms
        reclaim_ratio = (bar.close - st.flush_low) / flush_range
        bounce_pct = (bar.close / st.flush_low - 1.0) * 100.0
        bar_range = bar.high - bar.low
        top_close_ok = bar_range > 0 and (bar.close - bar.low) / bar_range >= (1.0 - cfg.top_candle_fraction)
        episode_vwap = st.episode_pv / st.episode_v if st.episode_v > 0 else None
        above_vwap_or_5m = (
            (episode_vwap is not None and bar.close > episode_vwap)
            or (st.breakdown_5m_open is not None and bar.close > st.breakdown_5m_open)
        )
        gate_a = (
            0 <= elapsed_ms <= cfg.bounce_max_ms
            and reclaim_ratio >= cfg.reclaim_min
            and bounce_pct >= cfg.bounce_min_pct[symbol]
            and top_close_ok
            and above_vwap_or_5m
        )
        gate_c = (
            not inp.thin_book_risk
            and inp.spread_bps is not None and inp.spread_bps <= cfg.max_spread_bps
            and not inp.crossed_book
            and not inp.data_gaps
        )
        return gate_a, gate_c, reclaim_ratio, bounce_pct

    def _lead_payload(self, inp, st, bar, reclaim_ratio, bounce_pct):
        symbol = inp.symbol
        spot_now, perp_now = _latest_cvd_at(inp.flows, inp.bar_close_ms)
        delta_cvd_spot = (
            spot_now - st.cvd_spot_at_low
            if spot_now is not None and st.cvd_spot_at_low is not None else None
        )
        delta_cvd_perp = (
            perp_now - st.cvd_perp_at_low
            if perp_now is not None and st.cvd_perp_at_low is not None else None
        )
        oi_now, oi_now_ts = _latest_oi_at(inp.oi_samples, inp.bar_close_ms)
        oi_flush_chg_pct = (
            (st.oi_at_low / st.oi_before_flush - 1.0) * 100.0
            if (st.oi_at_low is not None and st.oi_before_flush is not None and st.oi_before_flush > 0
                and st.oi_at_low_ts_ms is not None and st.oi_before_flush_ts_ms is not None
                and st.oi_at_low_ts_ms > st.oi_before_flush_ts_ms)
            else None
        )
        oi_bounce_chg_pct = (
            (oi_now / st.oi_at_low - 1.0) * 100.0
            if (oi_now is not None and st.oi_at_low is not None and st.oi_at_low > 0
                and oi_now_ts is not None and st.oi_at_low_ts_ms is not None and oi_now_ts > st.oi_at_low_ts_ms)
            else None
        )

        tags = self._lead_tags(inp, st, oi_now, oi_flush_chg_pct, delta_cvd_spot, delta_cvd_perp)
        long_liquidations = self._flush_liquidations(inp, st)
        return {
            "symbol": symbol,
            "ts_ms": inp.bar_close_ms,
            "entry_price": bar.close,
            "flush_high": st.flush_high,
            "flush_low": st.flush_low,
            "flush_low_ts_ms": st.flush_low_ts_ms,
            "reclaim_ratio": reclaim_ratio,
            "bounce_pct": bounce_pct,
            "dp_15m": st.dp_15m_arm,
            "dp_30m": st.dp_30m_arm,
            "price_z_30m": st.price_z_30m_arm,
            "delta_cvd_spot": delta_cvd_spot,
            "delta_cvd_perp": delta_cvd_perp,
            "oi_flush_chg_pct": oi_flush_chg_pct,
            "oi_bounce_chg_pct": oi_bounce_chg_pct,
            "obi_binance": inp.obi_binance,
            "obi_bingx": inp.obi_bingx,
            "spread_bps": inp.spread_bps,
            "tags": tags,
            "long_liquidations_usd_by_venue": long_liquidations,
        }

    def _lead_tags(self, inp, st, oi_now, oi_flush_chg_pct, delta_cvd_spot, delta_cvd_perp):
        cfg = self.config
        symbol = inp.symbol
        # Tags
        tags: list[str] = []
        if inp.structural_anchor:
            tags.append("STRUCTURAL_ANCHOR")
        if (st.oi_before_flush is not None and st.oi_at_low is not None and oi_now is not None
                and oi_flush_chg_pct is not None and oi_flush_chg_pct <= cfg.oi_flush_pct[symbol]
                and st.oi_before_flush > st.oi_at_low
                and (oi_now - st.oi_at_low) >= 0.8 * (st.oi_before_flush - st.oi_at_low)):
            tags.append("OI_ROUND_TRIP_80")
        if delta_cvd_spot is not None and delta_cvd_spot > 0 and (
            delta_cvd_perp is None or delta_cvd_spot >= max(0.0, delta_cvd_perp)
        ):
            tags.append("SPOT_LED_DEMAND")
        if oi_flush_chg_pct is not None and oi_flush_chg_pct <= cfg.oi_flush_pct[symbol]:
            tags.append("DELEVERAGED_BOUNCE")

        return tags

    @staticmethod
    def _flush_liquidations(inp, st):
        flush_start = st.flush_high_ts_ms or (st.flush_low_ts_ms - 30 * MINUTE_MS)
        long_liquidations: dict[str, float] = {}
        for pt in inp.liquidations:
            if pt.venue and pt.side == "long" and flush_start <= pt.ts_ms <= st.flush_low_ts_ms:
                long_liquidations[pt.venue] = long_liquidations.get(pt.venue, 0.0) + pt.notional_usd

        return long_liquidations

    def _confirmation_b(self, inp, bar, lead):
        cfg = self.config
        symbol = inp.symbol
        oi_flush_chg_pct = lead["oi_flush_chg_pct"]
        oi_bounce_chg_pct = lead["oi_bounce_chg_pct"]
        long_liquidations = lead["long_liquidations_usd_by_venue"]
        liq_usd = max(long_liquidations.values(), default=0.0)
        liq_spike = liq_usd > 0 and (
            (bar.quote_volume is not None and bar.quote_volume > 0 and liq_usd >= 0.01 * bar.quote_volume)
            or liq_usd >= 250_000.0
        )
        oi_or_liq_ok = (
            (oi_flush_chg_pct is not None and oi_flush_chg_pct <= cfg.oi_flush_pct[symbol])
            or liq_spike
            or (oi_bounce_chg_pct is not None and oi_bounce_chg_pct >= 0.0)
        )
        obi_ok = (
            (inp.obi_binance is not None and inp.obi_binance >= cfg.min_obi)
            or (inp.obi_bingx is not None and inp.obi_bingx >= cfg.min_obi)
        )
        return oi_or_liq_ok or obi_ok

    def _enter_cooldown(self, inp, st):
        prev_low = st.flush_low
        self._reset_armed(st)
        st.phase = "COOLDOWN"
        st.cooldown_until_ms = inp.bar_close_ms + self.config.cooldown_ms
        st.last_flush_low = prev_low

    def _route_candidate(self, inp, st, bar, lead_payload):
        delta_cvd_spot = lead_payload["delta_cvd_spot"]
        oi_bounce_chg_pct = lead_payload["oi_bounce_chg_pct"]
        reclaim_ratio = lead_payload.get("reclaim_ratio", 0.0)
        cfg = self.config
        # Short-cover-only bounce: emit diagnostic event once without burning the armed episode
        if (delta_cvd_spot is not None and delta_cvd_spot <= 0.0
                and oi_bounce_chg_pct is not None and oi_bounce_chg_pct <= cfg.short_cover_oi_drop_pct):
            events = self.flush_pending(inp.bar_close_ms)
            if reclaim_ratio >= 1.0:
                self._reset_armed(st)
            events.append(self._build_event(
                subtype="SHORT_COVER_ONLY", send_to_telegram=False, lead=lead_payload,
            ))
            return events

        # Gate B mandatory positive spot CVD + 1 of 2 confirmations
        if delta_cvd_spot is None or delta_cvd_spot <= 0.0 or not self._confirmation_b(inp, bar, lead_payload):
            if reclaim_ratio >= 1.0:
                self._reset_armed(st)
            return self.flush_pending(inp.bar_close_ms)

        self._enter_cooldown(inp, st)
        events = self.flush_pending(inp.bar_close_ms)
        events.extend(self._finalize_confirmed(lead_payload))
        return events

    def _process_armed(self, inp, st, bar):
        symbol = inp.symbol
        cfg = self.config
        if st.flush_high is None or st.flush_low is None or st.flush_low_ts_ms is None:
            raise RuntimeError('Armed macro rebound is missing flush coordinates')
        if inp.bar_close_ms - st.flush_low_ts_ms > cfg.arm_ttl_ms:
            logger.info(
                "MacroRebound %s FLUSH_ARMED expired: flush_high=%.2f flush_low=%.2f",
                symbol, st.flush_high, st.flush_low,
            )
            self._reset_armed(st)
            return self._record_and_flush(inp, st)

        self._live_metrics[symbol] = self._snapshot_metrics(symbol, inp, st)

        # Check 3 gates on the closed 1m candle
        flush_range = st.flush_high - st.flush_low
        if flush_range <= 0 or st.flush_low <= 0:
            return self.flush_pending(inp.bar_close_ms)

        gate_a, gate_c, reclaim_ratio, bounce_pct = self._armed_gates(inp, st, bar, flush_range)
        if not (gate_a and gate_c):
            if reclaim_ratio >= cfg.reclaim_min:
                logger.info(
                    "MacroRebound %s skipped at reclaim=%.2f bounce=%.2f%%: gate_a=%s gate_c=%s spread=%s thin=%s gaps=%s",
                    symbol, reclaim_ratio, bounce_pct, gate_a, gate_c,
                    inp.spread_bps, inp.thin_book_risk, inp.data_gaps,
                )
            return self.flush_pending(inp.bar_close_ms)

        lead = self._lead_payload(inp, st, bar, reclaim_ratio, bounce_pct)
        return self._route_candidate(inp, st, bar, lead)

    def step_symbol(self, inp: MacroReboundInput) -> list[MacroReboundEvent]:
        symbol = inp.symbol
        if symbol not in self.config.dp_15m_thresholds or not inp.bars_1m:
            return self.flush_pending(inp.bar_close_ms)
        bar = inp.bars_1m[-1]
        if bar.ts_ms + MINUTE_MS != inp.bar_close_ms:
            return self.flush_pending(inp.bar_close_ms)
        st = self.get_state(symbol)
        if bar.ts_ms <= st.last_bar_ts_ms:
            return self.flush_pending(inp.bar_close_ms)
        st.last_bar_ts_ms = bar.ts_ms

        dp15, dp30, pz30, flush_hit = self._detect_flush(inp)
        if not self._clear_cooldown(st, inp, bar, flush_hit):
            return self._record_and_flush(inp, st)
        if st.phase == "IDLE":
            if not flush_hit:
                return self._record_and_flush(inp, st)
            self._arm_flush(st, inp.bars_1m, inp.flows, inp.oi_samples, dp15, dp30, pz30)
        else:
            self._update_armed(st, inp, bar)
        return self._process_armed(inp, st, bar)
