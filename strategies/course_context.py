"""Passive indicators computed on the admit-time closed structure timeframe."""

from datetime import datetime, timezone
from math import isfinite
from statistics import pstdev
from zoneinfo import ZoneInfo

from core.types import MarketSnapshot, SignalPlan, StructureLevel
from engine.course_structure import PIVOT_RIGHT, atr14, closed_series, confirmed_pivots
from snapshot.store import TIMEFRAME_MS

MA_CONFLUENCE_ATR = .5
CME_TZ = ZoneInfo("America/Chicago")
CME_CRYPTO_24_7_START = datetime(2026, 5, 29, 16, tzinfo=CME_TZ)


def cme_weekend(as_of_ms):
    """Return the five-day weekend cohort and the actual crypto closure flag."""
    local = datetime.fromtimestamp(as_of_ms / 1000, CME_TZ)
    weekday = local.weekday()
    weekend = (weekday == 4 and local.hour >= 16) or weekday == 5 or (weekday == 6 and local.hour < 17)
    closed = weekend and (local < CME_CRYPTO_24_7_START or (local.weekday() == 5 and 2 <= local.hour < 4))
    return weekend, closed


def session_tag_utc(as_of_ms: int) -> str:
    """Classify a UTC timestamp into deterministic trading session buckets."""
    dt = datetime.fromtimestamp(as_of_ms / 1000, timezone.utc)
    if dt.weekday() >= 5:
        return "WEEKEND"
    hour = dt.hour
    if hour < 7:
        return "ASIA"
    if hour < 13:
        return "LONDON_OPEN"
    if hour < 20:
        return "NY_OPEN"
    return "OFF_HOURS"


def daily_keltner(snapshot):
    bars = closed_series(snapshot, "1d")
    live = snapshot.live_candle_1d
    daily_ms = TIMEFRAME_MS["1d"]
    if len(bars) < 21 or live is None or live.ts_ms != bars[-1].ts_ms + daily_ms:
        return {"lower": None, "touched": None}
    if not live.ts_ms <= snapshot.as_of_ms < live.ts_ms + daily_ms:
        return {"lower": None, "touched": None}
    closes = [bar.close for bar in bars]
    ranges = [max(bar.high - bar.low, abs(bar.high - prior.close), abs(bar.low - prior.close))
              for prior, bar in zip(bars, bars[1:])]
    atr = sum(ranges[:20]) / 20
    for value in ranges[20:]:
        atr += (value - atr) / 20
    lower = _ema(closes, 20)[-1] - 2 * atr
    return {"lower": lower, "touched": live.low <= lower}



def _btc_changes(snapshot, store):
    if store is None:
        return None, None
    minute = TIMEFRAME_MS["1m"]
    as_of_ms = snapshot.as_of_ms
    if snapshot.symbol == "BTCUSDT":
        stamp, price = snapshot.price_ts_ms, snapshot.price
    else:
        stamp, price, *_ = store.latest_market("BTCUSDT") or (None, None)
    live_price = stamp is not None and price is not None and isfinite(price) and price > 0 and 0 <= as_of_ms - stamp <= minute
    boundary = (stamp if live_price else as_of_ms) // minute * minute
    bars = store.candles("BTCUSDT", "1m", as_of_ms=boundary, max_items=30, require_taker_buy_quote=False)
    if not live_price or not bars or bars[-1].ts_ms + minute != boundary:
        if not bars:
            return None, None
        boundary = bars[-1].ts_ms + minute
        # The BTC kline can arrive after the ticker at a minute boundary.
        if not 0 <= as_of_ms - boundary < minute + 3_000:
            return None, None
        price = bars[-1].close
        if not isfinite(price) or price <= 0:
            return None, None

    return _btc_window_move(bars, boundary, price, minute, 15), _btc_window_move(bars, boundary, price, minute, 30)


def _btc_window_move(bars, boundary, price, minute, window):
    selected = bars[-window:]
    if (len(selected) != window or not isfinite(selected[0].open) or selected[0].open <= 0
            or any(bar.ts_ms != boundary - (window - i) * minute for i, bar in enumerate(selected))):
        return None
    return 100 * (price / selected[0].open - 1)


async def course_admission_context(snapshot, store, state, repo):
    btc_dp15, btc_dp30 = _btc_changes(snapshot, store)
    anomalies, breakouts = await repo.recent_course_events(snapshot.symbol, snapshot.as_of_ms) if repo else ((), ())
    return {"recent_anomalies": anomalies, "recent_breakouts": breakouts,
            "spot_cvd_15m": state.spot_cvd_15m, "futures_cvd_15m": state.futures_cvd_15m,
            "oi_chg_15m": state.oi_chg_15m, "btc_dp15": btc_dp15, "btc_dp30": btc_dp30,
            "orderbook_walls": state.orderbook_walls}


def _rsi14(closes: list[float]) -> list[float | None]:
    result: list[float | None] = [None] * len(closes)
    if len(closes) < 15:
        return result
    moves = [b - a for a, b in zip(closes, closes[1:])]
    gain = sum(max(0., d) for d in moves[:14]) / 14
    loss = sum(max(0., -d) for d in moves[:14]) / 14
    for i in range(14, len(closes)):
        if i > 14:
            delta = moves[i - 1]
            gain += (max(0., delta) - gain) / 14
            loss += (max(0., -delta) - loss) / 14
        result[i] = 100 * gain / (gain + loss) if gain + loss else 50.
    return result


def _ema(values, length):
    result = [None] * len(values)
    if len(values) < length:
        return result
    ema = sum(values[:length]) / length
    result[length - 1] = ema
    for i in range(length, len(values)):
        ema += (values[i] - ema) * 2 / (length + 1)
        result[i] = ema
    return result


def _macd(prices):
    fast, slow = _ema(prices, 12), _ema(prices, 26)
    line = [a - b for a, b in zip(fast[25:], slow[25:])]
    signal = _ema(line, 9)
    return [None] * min(25, len(prices)) + line, (
        [None] * min(25, len(prices)) + [None if value is None else a - value for a, value in zip(line, signal)]
    )


def _divergence(pivots, values, side):
    if len(pivots) < 2:
        return None
    a, b = pivots[-2:]
    if values[a.index] is None or values[b.index] is None:
        return None
    price_move = side * (b.price - a.price)
    indicator_move = side * (values[b.index] - values[a.index])
    label = "bullish" if side < 0 else "bearish"
    if price_move > 0 and indicator_move < 0:
        return label
    if price_move < 0 and indicator_move > 0:
        return "hidden_" + label
    return None


def indicator_context(snapshot: MarketSnapshot, plan: SignalPlan, structure: StructureLevel) -> dict:
    return _indicator_context(snapshot, structure.timeframe, plan.direction, plan.entry, plan.tp1, plan.tp2, structure)


def market_indicator_context(snapshot: MarketSnapshot, timeframe: str, direction: str | None) -> dict:
    return _indicator_context(snapshot, timeframe, direction, snapshot.price)


def structure_telemetry(
    snapshot: MarketSnapshot, structure: StructureLevel, flipped_from: StructureLevel | None = None,
) -> dict:
    tf = structure.timeframe
    width = TIMEFRAME_MS[tf]
    # Structure timestamps mark the breakout candle's close.
    anchor = structure.breakout_at_ms - width
    bars = closed_series(snapshot, tf, lookback=512)
    base_level = flipped_from if structure.kind == "FLIP_POC" else structure
    return {
        "is_weekend_base": _weekend_base_share(bars, base_level, width),
        "price_vs_breakout_avwap_pct": _breakout_avwap_distance(bars, structure.kind, anchor, width, snapshot.price),
    }


def _weekend_base_share(bars, base_level, width):
    if base_level is None:
        return None
    base_end = base_level.breakout_at_ms - width
    if base_level.kind in {"POC", "STOP_VOLUME"}:
        base_end -= width  # The profile excludes both breakout confirmation candles.
    elif base_level.kind == "RANGE":
        base_end += width  # The range confirmation candle is still part of its base.
    base = [bar for bar in bars if base_level.started_at_ms <= bar.ts_ms < base_end]
    expected = (base_end - base_level.started_at_ms) // width
    if not base or len(base) != expected:
        return None
    return sum(datetime.fromtimestamp(bar.ts_ms / 1000, timezone.utc).weekday() >= 5 for bar in base) / len(base)


def _breakout_avwap_distance(bars, kind, anchor, width, price):
    post = [bar for bar in bars if bar.ts_ms >= anchor]
    if not (kind != "RANGE" and post and post[0].ts_ms == anchor
            and price is not None and isfinite(price) and price > 0
            and all(bar.ts_ms == anchor + i * width and isfinite(bar.volume) and bar.volume >= 0
                    for i, bar in enumerate(post))):
        return None
    volume = sum(bar.volume for bar in post)
    if volume <= 0:
        return None
    avwap = sum((bar.high + bar.low + bar.close) / 3 * bar.volume for bar in post) / volume
    if not isfinite(avwap) or avwap <= 0:
        return None
    distance = 100 * (price / avwap - 1)
    return distance if isfinite(distance) else None


def _indicator_pivots(bars, tf, structure, side):
    width = TIMEFRAME_MS[tf]
    # Pivots and their right confirmation bars must precede admission.
    pivots = [p for p in confirmed_pivots(bars) if p.side == side and
              (structure is None or (p.bar.ts_ms < structure.started_at_ms
               and p.bar.ts_ms + (PIVOT_RIGHT + 1) * width <= structure.breakout_at_ms))]
    if structure is not None and tf == "15m" and len(pivots) >= 2:
        first, last = pivots[-2:]
        if all(structure.base_low <= p.price <= structure.base_high for p in (first, last)):
            # Two pivots inside the base band don't independently confirm it.
            return []
    return pivots


def _bb_width_metrics(prices):
    if len(prices) < 119:
        return None, None
    widths = [4 * pstdev(prices[i-19:i+1]) / (sum(prices[i-19:i+1]) / 20)
              for i in range(len(prices) - 100, len(prices))]
    ranked = sorted(widths)
    threshold = ranked[24] + .75 * (ranked[25] - ranked[24])
    squeezes = ranked[-1] > ranked[0] and widths[-1] <= threshold
    percentile = sum(value <= widths[-1] for value in widths)
    return squeezes, percentile


def _ma200_distances(prices, atr, anchors):
    distances = {f"{name}200_{anchor}_atr": None for name in ("ema", "sma") for anchor, _ in anchors}
    if len(prices) >= 200 and atr:
        for name, average in (("ema", _ema(prices, 200)[-1]), ("sma", sum(prices[-200:]) / 200)):
            for anchor, price in anchors:
                if price is not None:
                    distances[f"{name}200_{anchor}_atr"] = abs(price - average) / atr
    return distances


def _indicator_context(snapshot, tf, direction, entry, tp1=None, tp2=None, structure=None):
    bars = closed_series(snapshot, tf, lookback=512)
    prices = [bar.close for bar in bars]
    rsi = _rsi14(prices)
    macd, histogram = _macd(prices)
    side = 0
    if direction is not None:
        side = -1 if direction == "LONG" else 1
    pivots = _indicator_pivots(bars, tf, structure, side)
    squeezes, percentile = _bb_width_metrics(prices)
    anchors = (("entry", entry), ("tp1", tp1), ("tp2", tp2))
    atr = atr14(closed_series(snapshot, tf))
    distances = _ma200_distances(prices, atr, anchors)
    return {
        "rsi14": rsi[-1] if rsi else None, "rsi_divergence": _divergence(pivots, rsi, side),
        "macd_line_divergence": _divergence(pivots, macd, side),
        "macd_hist_divergence": _divergence(pivots, histogram, side),
        "bb_squeeze": squeezes, "bb_width_percentile": percentile,
        **distances,
        "ma200_confluence": [key for key, value in distances.items()
                               if value is not None and value <= MA_CONFLUENCE_ATR],
        "ema200_dist_atr": distances["ema200_entry_atr"], "sma200_dist_atr": distances["sma200_entry_atr"],
    }



def course_score_threshold(timeframe: str) -> int:
    return 75 if timeframe == "15m" else 70


def course_score_route(timeframe: str, score: int) -> str | None:
    if score >= course_score_threshold(timeframe):
        return None
    return "COURSE_SCORE_WATCH" if score >= 50 else "COURSE_SCORE_BELOW_THRESHOLD"


def normalized_flow_score(perp: float | None, turnover: float, spot: float | None = None,
                          spot_turnover: float = 0, *, adverse: bool = False) -> tuple[int, float | None]:
    ratio = perp / max(turnover, 100_000.0) if perp is not None and isfinite(perp) else None
    level = ratio or 0.0
    strength = min(1.0, max(0.0, (abs(level) - .02) / .12))
    spot_ratio = (spot or 0.0) / max(spot_turnover or turnover, 50_000.0)
    bonus = 4 * min(1.0, max(0.0, (spot_ratio - .03) / .11)) if isfinite(spot_ratio) else 0.0
    score = round((11 if level >= 0 else -10) * strength + bonus)
    return (min(score, -5) if adverse else score), ratio


def trapped_open_interest(series: tuple[tuple[int, float], ...], start: int, end: int,
                          now: int) -> tuple[int, float | None, float | None]:
    tolerance = 20 * 60_000
    start_point = next(((t, q) for t, q in reversed(series) if t <= start), None)
    current = next(((t, q) for t, q in reversed(series) if t <= now), None)
    base = [(t, q) for t, q in series if start < t <= end]
    if (not start_point or not base or not current or start - start_point[0] > tolerance
            or end - base[-1][0] > tolerance or not max(end, now - tolerance) <= current[0] <= now):
        return 0, None, None
    points = [start_point, *base]
    if any(not isfinite(q) or q <= 0 for _, q in [*points, current]):
        return 0, None, None
    if any(b[0] - a[0] > tolerance for a, b in zip(points, points[1:])):
        return 0, None, None
    initial = start_point[1]
    peak = max(q for _, q in points)
    increase = (peak - initial) / initial
    if increase < .015:
        decline = (base[-1][1] - initial) / initial
        if decline <= -.02:
            return -round(5 * min(1.0, -decline / .04)), decline, None
        return 0, increase, None
    trapped = (current[1] - initial) / (peak - initial)
    if trapped <= 0:
        return -round(5 * min(1.0, increase / .04 - trapped)), increase, trapped
    if trapped < .40:
        return 0, increase, trapped
    build_strength = min(1.0, (increase - .015) / .025)
    retained_strength = min(1.0, (trapped - .40) / .25)
    return round(2 + 6 * min(build_strength, retained_strength)), increase, trapped


def _higher_timeframe_score(htf_trends, sign, *, counter_trend, confirmed_counter):
    if counter_trend:
        return -5 if confirmed_counter else -20
    if htf_trends and all(trend == sign for trend in htf_trends):
        return 25
    if sign in htf_trends:
        return 15
    return 10 if htf_trends and all(trend == 0 for trend in htf_trends) else 0


def score_course(*, htf_trends: tuple[int, ...], sign: int, counter_trend: bool, confirmed_counter: bool,
                 freshness: str, kind: str, confirmed: bool, flow: int, oi_context: int = 0,
                 indicator_confirmed: bool, structural_tp1: bool, context_penalties: int = 0) -> tuple[int, dict[str, int]]:
    htf = _higher_timeframe_score(htf_trends, sign, counter_trend=counter_trend,
                                  confirmed_counter=confirmed_counter)
    if freshness == "DOUBLE_TRAP":
        structure = 15
    elif freshness == "WEAKENED":
        structure = 5 if confirmed else -10
    elif kind == "PP_EARLY":
        structure = 8 if confirmed else -10
    else:
        structure = 15 if freshness == "FRESH" else 0
    breakdown = {
        "base": 35, "htf": htf, "structure": structure,
        "flow": flow, "oi_context": oi_context,
        "indicators": 5 if indicator_confirmed else 0,
        "tp1": 5 if structural_tp1 else 0,
        "context_penalties": context_penalties,
    }
    return max(0, min(100, sum(breakdown.values()))), breakdown
