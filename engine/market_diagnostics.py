"""Passive flow, L2 and replay diagnostics."""

from math import isfinite, log
from statistics import median
from core.types import FLAT_R_EPS

MINUTE_MS = 60_000
HOUR_MS = 60 * MINUTE_MS


def percentile(values, fraction):
    ordered = sorted(values)
    if not ordered:
        return None
    position = (len(ordered) - 1) * fraction
    left = int(position)
    return ordered[left] + (ordered[min(left + 1, len(ordered) - 1)] - ordered[left]) * (position - left)


WIDE_SPREAD_BPS = 10
KYLE_MIN_NET_FLOW_USD = 100.0


def primary_book_checklist(bids, asks) -> tuple[bool, bool]:
    if not bids or not asks:
        return False, False
    bid, bid_qty = bids[0]
    ask, ask_qty = asks[0]
    if not all(isfinite(value) and value > 0 for value in (bid, ask, bid_qty, ask_qty)) or ask <= bid:
        return False, False
    return True, 20_000 * (ask - bid) / (ask + bid) > WIDE_SPREAD_BPS


def book_imbalance(bids, asks):
    if not bids or not asks:
        return None, None, "missing_book"
    bid, ask = bids[0][0], asks[0][0]
    if not (isfinite(bid) and isfinite(ask) and bid > 0 and ask > 0):
        return None, None, "invalid_book"
    if ask <= bid:
        return None, None, "crossed_book"
    spread = 20_000 * (ask - bid) / (ask + bid)
    if spread > WIDE_SPREAD_BPS:
        return None, spread, "wide_spread"
    if len(bids) < 20 or len(asks) < 20:
        return None, spread, "insufficient_depth"
    depth = (*bids[:20], *asks[:20])
    if any(not (isfinite(price) and isfinite(qty) and price > 0 and qty > 0) for price, qty in depth):
        return None, spread, "invalid_depth"
    buy = sum(price * qty for price, qty in bids[:20])
    sell = sum(price * qty for price, qty in asks[:20])
    return (buy - sell) / (buy + sell), spread, "ok"


def _kyle_observation(window, close):
    if len(window) != 16 or not all(b[0] - a[0] == MINUTE_MS for a, b in zip(window, window[1:])):
        return None
    venues = window[-1][2]
    if not venues or not all(point[2] == venues for point in window[1:]):
        return None
    net_flow = abs(sum(point[3] for point in window[1:]))
    start = window[0][1]
    if not (net_flow >= KYLE_MIN_NET_FLOW_USD and isfinite(start) and start > 0 and isfinite(close) and close > 0):
        return None
    return venues, abs(close - start) / start / net_flow


def _liquidity_observations(bars):
    amihud = []
    lambdas = []
    window = []
    for bar in bars[-1440:]:
        quote, delta = {}, {}
        if bar.quote_volume is not None and isfinite(bar.quote_volume) and bar.quote_volume > 0:
            quote["binanceusdm"] = bar.quote_volume
            buy = bar.taker_buy_quote
            if buy is not None and 0 <= buy <= bar.quote_volume:
                delta["binanceusdm"] = 2 * buy - bar.quote_volume
        # Use one continuous, canonical venue. Intermittent secondary streams
        # otherwise change the venue set every minute and invalidate the tail.

        if quote and isfinite(bar.close) and isfinite(bar.open) and min(bar.close, bar.open) > 0:
            amihud.append((bar.ts_ms, frozenset(quote), abs(log(bar.close) - log(bar.open)) / sum(quote.values())))
        window.append((bar.ts_ms, bar.close, frozenset(delta), sum(delta.values())))
        if len(window) > 16:
            window.pop(0)
        estimate = _kyle_observation(window, bar.close)
        if estimate is not None:
            venues, value = estimate
            lambdas.append((bar.ts_ms, venues, value))
    return amihud, lambdas


def _amihud_tail(amihud, expected):
    illiq = None
    quote_venues = frozenset()
    amihud_count = 0
    if len(amihud) >= 5 and expected is not None:
        tail = amihud[-5:]
        quote_venues = tail[-1][1]
        tail_end = tail[-1][0]
        if expected - MINUTE_MS <= tail_end <= expected and all(
            stamp == tail_end - (4 - i) * MINUTE_MS and venues == quote_venues
            for i, (stamp, venues, _) in enumerate(tail)
        ):
            baseline = [value for _, venues, value in amihud[:-5] if venues == quote_venues]
            amihud_count = len(baseline)
            if len(baseline) >= 20 and sum(value > 0 for value in baseline) >= 12:
                typical = median(baseline)
                if typical > 0:
                    illiq = median(value for _, _, value in tail) / typical
    return illiq, quote_venues, amihud_count


def _kyle_tail(lambdas, expected):
    kyle = p90 = None
    delta_venues = frozenset()
    kyle_count = 0
    if lambdas and expected is not None and expected - MINUTE_MS <= lambdas[-1][0] <= expected:
        _, delta_venues, kyle = lambdas[-1]
        history = [value for _, venues, value in lambdas[:-1] if venues == delta_venues]
        kyle_count = len(history)
        if len(history) >= 20:
            p90 = percentile(history, .9)
    return kyle, p90, delta_venues, kyle_count


def thin_book_metrics(bars, trade_minutes, books, *, as_of_ms=None):
    """Compute book and closed-candle diagnostics. trade_minutes is kept for older callers."""
    if as_of_ms is not None:
        bars = tuple(bar for bar in bars if bar.ts_ms + MINUTE_MS <= as_of_ms)
        expected = as_of_ms // MINUTE_MS * MINUTE_MS - MINUTE_MS
    else:
        expected = bars[-1].ts_ms if bars else None
    amihud, lambdas = _liquidity_observations(bars)
    illiq, quote_venues, amihud_count = _amihud_tail(amihud, expected)
    kyle, p90, delta_venues, kyle_count = _kyle_tail(lambdas, expected)
    breach = kyle is not None and p90 is not None and kyle > max(p90, 0.0)
    views = {venue: ((None, None, frame["status"]) if "status" in frame
                     else book_imbalance(frame.get("bids", ()), frame.get("asks", ())))
             for venue in ("binance", "bingx") if (frame := books.get(venue)) is not None}
    binance = views.get("binance", (None, None, "missing_book"))
    bingx = views.get("bingx", (None, None, "missing_book"))
    risk = any(status in {"wide_spread", "insufficient_depth"} for status in (binance[2], bingx[2]))
    return {
        "thin_book_risk": risk,
        "illiq_ratio": illiq,
        "kyle_lambda": kyle,
        "kyle_lambda_p90": p90,
        "kyle_lambda_p90_breach": breach,
        "obi_binance": binance[0],
        "obi_bingx": bingx[0],
        "spread_bps_binance": binance[1],
        "spread_bps_bingx": bingx[1],
        "execution_venue": "bingx",
        "book_checks": {"binance": binance[2], "bingx": bingx[2]},
        "amihud_quote_venues": sorted(quote_venues, key=lambda venue: (venue != "binanceusdm", venue)),
        "kyle_delta_venues": sorted(delta_venues),
        "amihud_sample_count": amihud_count,
        "kyle_sample_count": kyle_count,
    }


def trajectory_metrics(rows, entry_flags, *, n_eff):
    winners = [abs(row["mae_r"]) for row in rows
               if (row.get("track_b_r") or 0) >= FLAT_R_EPS and row.get("mae_r") is not None]
    all_mfe = [row["mfe_r"] for row in rows if row.get("mfe_r") is not None]
    losers = [row["mfe_r"] for row in rows
              if (row.get("track_b_r") or 0) <= -FLAT_R_EPS and row.get("mfe_r") is not None]
    flags = [flag for flag in entry_flags if flag is not None]
    return {
        "mae_p85_winners_r": percentile(winners, .85),
        "mfe_median_all_r": median(all_mfe) if all_mfe else None,
        "mfe_median_losers_r": median(losers) if losers else None,
        "touch_only_fill_rate_pct": sum(flags) * 100 / len(flags) if flags else None,
        "touch_only_fill_sample_count": len(flags),
        "sample_label": "LOW_SAMPLE (N_eff < 50)" if n_eff < 50 else None,
    }


def funding_history_metrics(
    samples, *, as_of_ms: int | None = None, extreme_threshold: float = 0.0005,
    funding_hours: float | None = None,
) -> dict:
    """Sum settled rates over 24h and classify streaks at a 0.05% per 8h default threshold."""
    points = sorted(
        (int(ts), float(rate))
        for ts, rate in (samples or ())
        if (as_of_ms is None or int(ts) <= as_of_ms) and rate is not None and isfinite(float(rate))
    )
    if not points:
        return {"funding_cum_24h": None, "funding_extreme_streak": None, "funding_crowded_tag": None}
    ref_ms = as_of_ms if as_of_ms is not None else points[-1][0]
    window_24h = [rate for ts, rate in points if ts > ref_ms - 24 * HOUR_MS]
    cum_24h = sum(window_24h) if window_24h else None
    streak, last_sign = _funding_extreme_streak(points, extreme_threshold, funding_hours)
    crowded = "CROWDED_SHORTS" if last_sign < 0 else "CROWDED_LONGS"
    if streak < 3:
        crowded = None
    return {
        "funding_cum_24h": cum_24h,
        "funding_extreme_streak": streak,
        "funding_crowded_tag": crowded,
    }


def _settlement_interval_hr(points, index: int, fallback_hours: float) -> float | None:
    if len(points) == 1:
        return fallback_hours
    if index:
        elapsed = points[index][0] - points[index - 1][0]
    else:
        elapsed = points[1][0] - points[0][0]
    hours = round(elapsed / HOUR_MS)
    # Real settlement times can drift by milliseconds. Reject missing intervals.
    if not (1 <= hours <= 8 and abs(elapsed - hours * HOUR_MS) <= MINUTE_MS):
        return None
    return hours


def _funding_extreme_streak(points, threshold, funding_hours):
    streak = 0
    last_sign = 0
    fallback_hours = funding_hours if funding_hours is not None and 0 < funding_hours <= 8 else 8.0
    for index in range(len(points) - 1, -1, -1):
        hours = _settlement_interval_hr(points, index, fallback_hours)
        rate = points[index][1]
        if hours is None or abs(rate) * 8 / hours < threshold:
            break
        sign = 1 if rate > 0 else -1
        if last_sign not in {0, sign}:
            break
        last_sign = sign
        streak += 1
    return streak, last_sign


def _basis_regime_tag(current, values, p10, p90):
    if current is None or len(values) < 8:
        return None
    low_thresh = min(values) if p10 is None else p10
    high_thresh = max(values) if p90 is None else p90
    if current <= -0.0015 and current <= low_thresh:
        return "EXTREME_DISCOUNT"
    if current >= 0.0015 and current >= high_thresh:
        return "EXTREME_PREMIUM"
    return None


def _basis_window_values(samples, as_of_ms):
    points = sorted(
        (int(ts), float(val))
        for ts, val in (samples or ())
        if (as_of_ms is None or int(ts) <= as_of_ms) and val is not None and isfinite(float(val))
    )
    ref_ms = as_of_ms
    if ref_ms is None and points:
        ref_ms = points[-1][0]
    return [
        val for ts, val in points
        if ref_ms is None or ts >= ref_ms - 86_400_000
    ]


def basis_history_metrics(
    samples, *, current_basis: float | None = None, as_of_ms: int | None = None,
) -> dict:
    """Use fractional rates throughout: 0.0015 is a basis of 0.15%."""
    vals = _basis_window_values(samples, as_of_ms)
    med = median(vals) if vals else None
    p10 = percentile(vals, 0.10) if len(vals) >= 8 else None
    p90 = percentile(vals, 0.90) if len(vals) >= 8 else None
    if current_basis is not None and isfinite(current_basis):
        cur = current_basis
    else:
        cur = vals[-1] if vals else None
    dev = (cur - med) if (cur is not None and med is not None) else None
    tag = _basis_regime_tag(cur, vals, p10, p90)
    return {
        "basis_median_24h": med,
        "basis_deviation_24h": dev,
        "basis_p10_24h": p10,
        "basis_p90_24h": p90,
        "basis_regime_tag": tag,
    }


def homogeneous_basis_context(mark_history, premium_history, *, current_mark_basis, as_of_ms):
    def recent(history):
        return sorted((ts, value) for ts, value in history
                      if as_of_ms - 24 * HOUR_MS <= ts <= as_of_ms and isfinite(value))

    marks = recent(mark_history)
    if len(marks) >= 12 and current_mark_basis is not None and isfinite(current_mark_basis):
        samples, basis, source = marks, current_mark_basis, "mark_index"
    else:
        premium = recent(premium_history)
        if premium and as_of_ms - premium[-1][0] <= 20 * MINUTE_MS:
            samples, basis, source = premium, premium[-1][1], "premium_index"
        else:
            samples, basis, source = (), None, None
    return {
        **basis_history_metrics(samples, current_basis=basis, as_of_ms=as_of_ms),
        "basis": basis,
        "basis_series_source": source,
        "basis_warning": abs(basis) >= 0.0015 if basis is not None else None,
        "mark_index_basis": current_mark_basis,
    }


def _funding_window(next_funding, normalized, interval, as_of_ms, pre_ms, post_ms):
    if normalized is None or interval is None or next_funding is None:
        return "NORMAL"
    remaining = next_funding - as_of_ms
    elapsed = -remaining if remaining < 0 else interval * HOUR_MS - remaining
    if 0 <= remaining <= pre_ms:
        return "PRE_30M"
    if 0 <= elapsed <= post_ms:
        return "POST_15M"
    return "NORMAL"


def funding_provenance(derivatives, *, as_of_ms, pre_ms=30 * MINUTE_MS, post_ms=15 * MINUTE_MS):
    derivatives = derivatives or {}
    venue = (derivatives.get("venues") or {}).get("binanceusdm") or {}
    raw, interval = venue.get("funding"), venue.get("funding_hours")
    observed = venue.get("funding_observed_at_ms")
    if observed is not None and not 0 <= as_of_ms - observed <= venue.get("funding_max_age_ms", 300_000):
        raw, interval = None, None
    if raw is not None and not isfinite(raw):
        raw = None
    if interval is not None and (not isfinite(interval) or interval <= 0):
        interval = None
    normalized = raw * 8 / interval if raw is not None and interval is not None else None
    tag = _funding_window(venue.get("next_funding_ms"), normalized, interval, as_of_ms, pre_ms, post_ms)
    return {
        "binance_funding_raw": raw,
        "binance_funding_8h": normalized,
        "funding_interval_h": interval,
        "funding_window_tag": tag,
        "funding_source": "binance" if raw is not None else None,
        "cross_venue_funding_8h": derivatives.get("cross_venue_funding_8h", derivatives.get("funding_8h")),
        "funding_venues_count": len(set(derivatives.get("funding_venues") or ())),
    }
