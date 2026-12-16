"""Deterministic minute impulse detector."""

from __future__ import annotations
import math
from dataclasses import dataclass, replace
from statistics import median
from typing import Sequence
from core.types import Candle


SEND_RAW_VOLUME_SPIKE_TO_TELEGRAM = False


@dataclass(frozen=True, slots=True)
class MinuteImpulse:
    symbol: str
    ts_ms: int
    direction: str
    kind: str
    price: float
    turnover: float
    rvol: float
    imbalance: float
    compact_break: bool
    quote_1m: float | None = None
    quote_24h: float | None = None
    trades: int | None = None
    dp1: float | None = None
    dp5: float | None = None
    dp15: float | None = None
    high: float | None = None
    low: float | None = None
    level: float | None = None


@dataclass(frozen=True, slots=True)
class MinuteAlertConfig:
    min_quote_vol_1m_usdt: float = 150_000
    min_quote_vol_1m_spike_usdt: float = 250_000
    min_quote_vol_24h_usdt: float = 10_000_000
    min_creeping_quote_vol_15m_usdt: float = 150_000
    min_trades_1m: int = 80
    min_dp1: float = 0.6
    min_dp5: float = 1.2
    min_creeping_dp15: float = 1.2
    delivery_ttl_ms: int = 120_000
    send_raw_volume_spike_to_telegram: bool = SEND_RAW_VOLUME_SPIKE_TO_TELEGRAM
    max_ingest_lag_ms: int = 5_000


def minute_delivery_channel(kind, config: MinuteAlertConfig):
    if kind in {"BREAKOUT", "CREEPING_PUMP", "CREEPING_DUMP"} or (
        kind == "WATCH" and not config.send_raw_volume_spike_to_telegram
    ):
        return "internal_trigger"
    return "telegram"


TIER1_MINUTE_KINDS = frozenset({"BREAKOUT", "CREEPING_PUMP", "CREEPING_DUMP"})


ALERT_PRIORITY = {
    "WATCH": 0, "CREEPING_PUMP": 1, "CREEPING_DUMP": 1,
    "BREAKOUT": 3,
}


def _creeping_liquidity_rejection(event, config: MinuteAlertConfig) -> str | None:
    adv = event.get("quote_24h")
    if adv is None:
        return "missing_quote_24h"
    if adv < config.min_quote_vol_24h_usdt:
        return "low_vol_24h"
    if event["turnover"] < config.min_creeping_quote_vol_15m_usdt:
        return "low_vol_15m"
    change = event.get("dp15")
    if change is None:
        return "missing_price_history"
    sign = 1 if event["direction"] == "LONG" else -1
    return "flat_price" if sign * change < config.min_creeping_dp15 else None


def liquidity_rejection(event, config: MinuteAlertConfig) -> str | None:
    if event["kind"].startswith("CREEPING_"):
        return _creeping_liquidity_rejection(event, config)
    minimum = (config.min_quote_vol_1m_spike_usdt if event["kind"] == "WATCH"
               else config.min_quote_vol_1m_usdt)
    for metric, threshold, reason in (
        ("quote_1m", minimum, "low_vol_1m"),
        ("quote_24h", config.min_quote_vol_24h_usdt, "low_vol_24h"),
        ("trades", config.min_trades_1m, "low_trades_1m"),
    ):
        value = event[metric]
        if value is None:
            return f"missing_{metric}"
        if value < threshold:
            return reason
    dp1, dp5 = event["dp1"], event["dp5"]
    if ((dp1 is not None and abs(dp1) >= config.min_dp1)
            or (dp5 is not None and abs(dp5) >= config.min_dp5)):
        return None
    return "missing_price_history" if dp1 is None or dp5 is None else "flat_price"


@dataclass(frozen=True, slots=True)
class MinuteBaseline:
    turnover: float
    high: float
    low: float
    recent_high: float
    recent_low: float
    end_ms: int

    @classmethod
    def from_bars(cls, bars):
        start = next((i + 1 for i in range(len(bars) - 2, -1, -1)
                      if bars[i + 1].ts_ms - bars[i].ts_ms != 60_000), 0)
        bars = tuple(bars)[start:]
        if len(bars) < 45:
            return None
        volumes: list[float] = []
        for b in bars:
            v = b.quote_volume
            if v is None or v < 0:
                return None
            volumes.append(v)
        volumes.sort()
        n = len(volumes)
        mid = n >> 1
        base = volumes[mid] if (n & 1) else 0.5 * (volumes[mid - 1] + volumes[mid])
        if base <= 0:
            return None
        recent = bars[-3:]
        return cls(base, max(b.high for b in bars), min(b.low for b in bars),
                   max(b.high for b in recent), min(b.low for b in recent), bars[-1].ts_ms + 60_000)

    def evaluate(self, symbol: str, bar: Candle, stamp: int, closed: bool):
        q, buy = bar.quote_volume, bar.taker_buy_quote
        if (bar.ts_ms != self.end_ms or math.isnan(bar.open) or bar.open <= 0 or q is None or buy is None
                or not 0 <= buy <= q or q < max(10_000, 8 * self.turnover)):
            return None
        delta = 2 * buy / q - 1
        move = bar.close / bar.open - 1
        sign = 1 if move > 0 else -1
        min_delta = 0.15 if sign == -1 else 0.18
        if sign * delta < min_delta or sign * move < 0.005:
            return None
        direction = "LONG" if sign == 1 else "SHORT"
        boundary = self.high if sign == 1 else self.low
        breakout = sign * (bar.close - boundary) > 0
        min_move = 0.012 if sign == -1 else 0.015
        confirmed = closed and breakout and sign * move >= min_move and q >= 75_000
        compact = self.recent_low > 0 and self.recent_high / self.recent_low <= 1.03
        return MinuteImpulse(symbol, stamp, direction, "BREAKOUT" if confirmed else "WATCH",
                             bar.close, q, q / self.turnover, delta, compact and breakout, level=boundary)


def cusum_seed_sigma(returns: Sequence[float]) -> float:
    return max(0.0010, median(abs(value) for value in returns[:15]) * 1.4826)


def _creeping_flow(w15, baseline_turnover):
    q15 = 0.0
    buy15 = 0.0
    for b in w15:
        qv = b.quote_volume
        bv = b.taker_buy_quote
        if qv is None or bv is None or not 0 <= bv <= qv:
            return None
        q15 += qv
        buy15 += bv
    if q15 < 150_000:
        return None
    rvol15 = (q15 / 15.0) / baseline_turnover
    if rvol15 < 1.30:
        return None
    di15 = (2.0 * buy15 / q15 - 1.0) if q15 > 0 else 0.0
    if abs(di15) < 0.06:
        return None
    return q15, rvol15, di15


def _consecutive_returns(recent):
    returns = []
    for prev, curr in zip(recent, recent[1:]):
        if prev.close <= 0 or curr.close <= 0 or curr.ts_ms - prev.ts_ms != 60_000:
            return None
        returns.append(curr.close / prev.close - 1.0)
    return returns


def _cusum_state(returns):
    # Winsorized slow EWMA volatility prevents self-blinding during a trend.
    alpha = 2.0 / 61.0
    sigma = cusum_seed_sigma(returns)
    s_pos_fast = s_neg_fast = 0.0
    s_pos_slow = s_neg_slow = 0.0
    for r in returns[15:]:
        z = max(-3.5, min(3.5, r / sigma))
        s_pos_fast = max(0.0, s_pos_fast + z - 0.35)
        s_neg_fast = max(0.0, s_neg_fast - z - 0.35)
        s_pos_slow = max(0.0, s_pos_slow + z - 0.20)
        s_neg_slow = max(0.0, s_neg_slow - z - 0.20)
        sigma = max(0.0010, (1.0 - alpha) * sigma + alpha * 1.2533 * min(abs(r), 3.0 * sigma))
    return s_pos_fast, s_neg_fast, s_pos_slow, s_neg_slow, sigma


def _efficiency_ratio(window: Sequence[Candle]) -> float:
    path = abs(window[0].close - window[0].open) + sum(
        abs(b.close - a.close) for a, b in zip(window, window[1:])
    )
    return abs(window[-1].close - window[0].open) / path if path > 0 else 0.0


def _creeping_direction(windows, efficiency, extremes, cusum, bar, ret_5m, threshold, di15, relative):
    w15, w30 = windows
    er15, er30 = efficiency
    hi60, lo60 = extremes
    s_pos_fast, s_neg_fast, s_pos_slow, s_neg_slow = cusum
    choices = []
    for direction, sign, extreme, fast, slow in (
        ("SHORT", -1, hi60, s_neg_fast, s_neg_slow),
        ("LONG", 1, lo60, s_pos_fast, s_pos_slow),
    ):
        ratio15 = sum(sign * (b.close - b.open) > 0 for b in w15) / len(w15)
        ratio30 = sum(sign * (b.close - b.open) > 0 for b in w30) / len(w30)
        impulse = (fast >= 7.5 and er15 >= .42 and ratio15 >= .65
                   or slow >= 9.5 and er30 >= .35 and ratio30 >= .60)
        if (impulse and sign * ret_5m > 0 and extreme > 0 and sign * (bar.close / extreme - 1) >= threshold
                and sign * di15 >= .06 and (relative is None or sign * relative >= .02)):
            choices.append((max(fast, slow), direction))
    return max(choices)[1] if choices else None


def detect_creeping_impulse(
    symbol: str,
    history: Sequence[Candle],
    bar: Candle,
    stamp: int,
    baseline_turnover: float,
    *,
    btc_return_15m: float | None = None,
    trades_1m: int | None = None,
) -> MinuteImpulse | None:
    """Detect gradual multi-minute dumps/pumps via winsorized CUSUM + Kaufman ER."""
    bars = (*history, bar)
    if len(bars) < 30 or baseline_turnover <= 0 or bar.close <= 0:
        return None
    if trades_1m is None or trades_1m < 250 or min(bars[-2].close, bars[-6].close) <= 0:
        return None
    ret_1m = bar.close / bars[-2].close - 1
    ret_5m = bar.close / bars[-6].close - 1
    if abs(ret_1m) > 0.05:
        return None
    w15 = bars[-15:]
    flow = _creeping_flow(w15, baseline_turnover)
    if flow is None:
        return None
    q15, rvol15, di15 = flow
    returns = _consecutive_returns(bars[-31:])
    if returns is None or len(returns) < 15:
        return None
    s_pos_fast, s_neg_fast, s_pos_slow, s_neg_slow, sigma = _cusum_state(returns)
    w30 = bars[-30:]
    er15, er30 = _efficiency_ratio(w15), _efficiency_ratio(w30)

    hi60 = max(b.high for b in bars[-60:])
    lo60 = min(b.low for b in bars[-60:])
    prior_open = history[-15].open
    prior_return = history[-1].close / prior_open - 1.0 if prior_open > 0 else 0.0

    threshold = max(0.015, 10 * sigma)
    relative = prior_return - btc_return_15m if btc_return_15m is not None else None
    direction = _creeping_direction(
        (w15, w30), (er15, er30), (hi60, lo60),
        (s_pos_fast, s_neg_fast, s_pos_slow, s_neg_slow),
        bar, ret_5m, threshold, di15, relative,
    )
    if direction is None:
        return None
    kind = "CREEPING_DUMP" if direction == "SHORT" else "CREEPING_PUMP"
    return MinuteImpulse(symbol, stamp, direction, kind, bar.close, q15, rvol15, di15, False)



MINUTE = 60_000


MAJOR_MOVE_THRESHOLDS = {"BTCUSDT": (1.0, 1.5), "ETHUSDT": (1.5, 2.0), "SOLUSDT": (2.0, 3.0)}


@dataclass(frozen=True, slots=True)
class MajorMove:
    minutes: int
    change_pct: float
    start_price: float
    price: float
    closes_at_ms: int

    @property
    def direction(self) -> str:
        return "LONG" if self.change_pct > 0 else "SHORT"


def detect_major_moves(symbol: str, bars: Sequence[Candle]) -> tuple[MajorMove, ...]:
    thresholds = MAJOR_MOVE_THRESHOLDS.get(symbol)
    if thresholds is None or not bars or not math.isfinite(bars[-1].close) or bars[-1].close <= 0:
        return ()
    latest = bars[-1]
    matches = []
    for minutes, threshold in zip((15, 30), thresholds, strict=True):
        window = bars[-minutes:]
        first = window[0]
        if (len(window) != minutes or not math.isfinite(first.open) or first.open <= 0
                or any(bar.ts_ms != latest.ts_ms - (minutes - 1 - i) * MINUTE for i, bar in enumerate(window))):
            continue
        change = 100 * (latest.close - first.open) / first.open
        if abs(change) >= threshold or math.isclose(abs(change), threshold, rel_tol=1e-12):
            matches.append((abs(change) / threshold, MajorMove(minutes, change, first.open, latest.close,
                                                                 latest.ts_ms + MINUTE)))
    return tuple(move for _, move in sorted(matches, key=lambda item: item[0], reverse=True))


def major_move_allowed(
    symbol: str,
    move: MajorMove,
    cooldowns: dict[tuple[str, str], int],
    *,
    recent_rebound_ms: int | None = None,
    allow_sol: bool = False,
    same_cooldown_ms: int = 45 * MINUTE,
    opposite_cooldown_ms: int = 25 * MINUTE,
    rebound_dedup_ms: int = 20 * MINUTE,
) -> bool:
    if symbol == "SOLUSDT" and not allow_sol:
        return False
    same_ts = cooldowns.get((symbol, move.direction), 0)
    if move.closes_at_ms - same_ts < same_cooldown_ms:
        return False
    opposite = "SHORT" if move.direction == "LONG" else "LONG"
    opp_ts = cooldowns.get((symbol, opposite), 0)
    if opp_ts and move.closes_at_ms - opp_ts < opposite_cooldown_ms:
        return False
    if (move.direction == "LONG" and recent_rebound_ms is not None
            and 0 <= move.closes_at_ms - recent_rebound_ms <= rebound_dedup_ms):
        return False
    return True


@dataclass(frozen=True, slots=True)
class ImpulseWave:
    direction: str
    origin_ms: int
    extreme: float
    atr: float
    last_ms: int
    kind: str = "BREAKOUT"
    retrace_dist: float | None = None


def _advance_impulse_wave(state, bar, event, stamp):
    if stamp <= state.last_ms:
        return state, False
    sign = 1 if state.direction == "LONG" else -1
    if state.retrace_dist is not None and state.retrace_dist > 0:
        threshold = state.retrace_dist
    else:
        threshold = (2.0 if state.kind.startswith("CREEPING_") else 0.5) * state.atr
    retraced = sign * bar.close <= sign * state.extreme - threshold
    reversed_impulse = event is not None and event.direction != state.direction
    if not retraced and not reversed_impulse:
        extreme = max(state.extreme, bar.high) if sign > 0 else min(state.extreme, bar.low)
        return replace(state, extreme=extreme, last_ms=stamp), False
    # Only a reversal rearms on this candle, never a same-direction creeping
    # event trying to replace a previous breakout as it closes.
    return None, reversed_impulse


def observe_impulse_wave(
    state: ImpulseWave | None, bar: Candle, event: MinuteImpulse | None, atr: float | None,
    *, retrace_dist: float | None = None,
) -> tuple[ImpulseWave | None, bool]:
    """Latch on a qualified close and rearm after an observed ATR retracement or reversal."""
    stamp = bar.ts_ms + MINUTE
    if state is not None:
        state, can_rearm = _advance_impulse_wave(state, bar, event, stamp)
        if not can_rearm:
            return state, False
    if event is None or not atr:
        return state, False
    extreme = bar.high if event.direction == "LONG" else bar.low
    dist = retrace_dist if event.kind in TIER1_MINUTE_KINDS else None
    return ImpulseWave(event.direction, stamp, extreme, atr, stamp, event.kind, dist), True
