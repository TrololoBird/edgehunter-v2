"""Compare recorded radar alerts and a shadow 5m rule on archived closed candles."""

import argparse
from bisect import bisect_left
from collections import Counter
from dataclasses import dataclass
import json
from pathlib import Path
import sqlite3
from statistics import median

from engine.detectors.minute_impulse import MINUTE, MinuteAlertConfig
from engine.detectors.radar_shadow import HISTORY, WIDTH, shadow_impulse_5m
from storage.parquet_recorder import read_closed_candles


@dataclass(frozen=True, slots=True)
class Alert:
    ts_ms: int
    mode: str
    direction: str
    price: float


def known_alerts(db, symbol, start, end):
    for ts, kind, direction, price in db.execute("""
        SELECT ts_ms,kind,direction,price FROM minute_impulses
        WHERE symbol=? AND ts_ms>=? AND ts_ms<? AND kind IN ('WATCH','BREAKOUT')
        ORDER BY ts_ms
    """, (symbol, start, end)):
        yield Alert(ts, "WATCH" if kind == "WATCH" else "BREAKOUT_1M", direction, price)
    for ts, kind, direction, price, rules in db.execute("""
        SELECT COALESCE(bar_close_ms,ts_ms),signal_type,direction,price_last,rules_json
        FROM pump_dump_signals WHERE symbol=? AND ts_ms>=? AND ts_ms<?
        AND signal_type IN ('DUMP_CONFIRMATION','MARKET_DUMP_BREAKDOWN','EARLY_EXPANSION',
            'EARLY_IGNITION','PUMP_EXHAUSTION')
    """, (symbol, start, end)):
        matched = json.loads(rules or "[]")
        if kind == "DUMP_CONFIRMATION" and "STANDALONE_SELLOFF" in matched:
            kind = "MARKET_DUMP_BREAKDOWN"
        yield Alert(ts, kind, direction, price)


def reference_episodes(bars, start, end, move_pct):
    """Label directional 15m moves independently of alerts, using future bars only as labels."""
    next_start = {"LONG": start, "SHORT": start}
    for ts, bar in bars.items():
        if not start <= ts <= end - 15 * MINUTE or bar.open <= 0:
            continue
        window = [bars.get(ts + i * MINUTE) for i in range(15)]
        if any(item is None for item in window):
            continue
        move = 100 * (window[-1].close / bar.open - 1)
        direction = "LONG" if move > 0 else "SHORT"
        if abs(move) >= move_pct and ts >= next_start[direction]:
            next_start[direction] = ts + 15 * MINUTE
            yield ts, direction, bar.open, abs(move)


def replay_symbol(db, archive, symbol, start, end, move_pct):
    config = MinuteAlertConfig()
    history = read_closed_candles(archive, symbol, "1m", start - (HISTORY + 1440) * MINUTE, end)
    bars = {bar.ts_ms: bar for bar in history}
    alerts = list(known_alerts(db, symbol, start, end))
    for i, bar in enumerate(history):
        stamp = bar.ts_ms + MINUTE
        if start <= stamp < end and stamp % WIDTH == 0:
            # Reconstruct the turnover filter only when the full trailing day is present.
            adv = history[max(0, i - 1439):i+1]
            if (len(adv) != 1440 or bar.ts_ms - adv[0].ts_ms != 1439 * MINUTE
                    or any(b.quote_volume is None for b in adv)
                    or sum(b.quote_volume for b in adv) < config.min_quote_vol_24h_usdt):
                continue
            candidate = shadow_impulse_5m(
                history[max(0, i - HISTORY + 1):i+1], min_turnover=config.min_quote_vol_1m_spike_usdt,
            )
            if candidate:
                alerts.append(Alert(stamp, "SHADOW_5M", candidate.direction, candidate.price))
    alerts.sort(key=lambda item: item.ts_ms)
    stamps = [item.ts_ms for item in alerts]
    metrics = Counter((alert.direction, alert.mode, "alerts") for alert in alerts)
    times = {}
    progress = {}
    for ts, direction, origin, move in reference_episodes(bars, start, end, move_pct):
        metrics[direction, "all", "episodes"] += 1
        first = {}
        a, b = bisect_left(stamps, ts), bisect_left(stamps, ts + 15 * MINUTE + 1)
        for alert in alerts[a:b]:
            if alert.direction == direction and alert.price is not None:
                first.setdefault(alert.mode, alert)
        for mode, alert in first.items():
            key = (direction, mode)
            metrics[*key, "episodes_detected"] += 1
            times.setdefault(key, []).append((alert.ts_ms - ts) / MINUTE)
            sign = 1 if direction == "LONG" else -1
            move_at_alert_pct = 100 * sign * (alert.price / origin - 1)
            progress.setdefault(key, []).append(100 * move_at_alert_pct / move)
    for alert in alerts:
        if not alert.price or alert.price <= 0:
            continue
        sign = 1 if alert.direction == "LONG" else -1
        # For intrabar WATCH, exclude the partial candle from outcome measurement.
        next_open = (alert.ts_ms + MINUTE - 1) // MINUTE * MINUTE
        for horizon in (5, 15, 60):
            window = [bars.get(next_open + i * MINUTE) for i in range(horizon)]
            if any(item is None for item in window):
                continue
            key = (alert.direction, alert.mode)
            metrics[*key, f"known_{horizon}m"] += 1
            change = sign * (window[-1].close / alert.price - 1)
            if change >= .01:
                metrics[*key, f"continued_1pct_{horizon}m"] += 1
            if change <= -.01:
                metrics[*key, f"reversed_1pct_{horizon}m"] += 1
    return {
        "symbol": symbol,
        "closed_minutes": sum(start <= ts < end for ts in bars),
        "expected_minutes": (end - start) // MINUTE,
        "metrics": {"/".join(k): v for k, v in sorted(metrics.items())},
        "median_alert_delay_min": {"/".join(k): median(v) for k, v in sorted(times.items())},
        "median_fraction_of_15m_move_elapsed_pct": {"/".join(k): median(v) for k, v in sorted(progress.items())},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=Path("data/edgehunter_v2_clean.db"))
    parser.add_argument("--parquet", type=Path, default=Path("data/parquet"))
    parser.add_argument("--start-ms", type=int, required=True)
    parser.add_argument("--end-ms", type=int, required=True)
    parser.add_argument("--symbols", nargs="+", required=True)
    parser.add_argument("--move-pct", type=float, default=5.0)
    args = parser.parse_args()
    if args.end_ms <= args.start_ms or args.move_pct <= 0:
        parser.error("Specify a positive interval and move threshold")
    with sqlite3.connect(args.db.resolve().as_uri() + "?mode=ro", uri=True, timeout=5) as db:
        db.execute("PRAGMA query_only=ON")
        print(json.dumps({
            "start_ms": args.start_ms,
            "end_ms": args.end_ms,
            "reference_move_pct": args.move_pct,
            "symbols": [replay_symbol(db, args.parquet, s.upper(), args.start_ms, args.end_ms, args.move_pct)
                        for s in dict.fromkeys(args.symbols)],
        }, indent=2))


if __name__ == "__main__":
    main()
