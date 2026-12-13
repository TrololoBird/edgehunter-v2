"""Paired reaction audit of Course ranges and deterministic controls."""

import argparse
import json
from collections import Counter, defaultdict
from functools import lru_cache
from pathlib import Path

from engine.course_structure import atr14, closed_series
from snapshot.history_provider import CandleHistoryProvider
from storage.course_decision_archive import iter_packets, restore_inputs

MINUTE = 60_000
TOUCH_WINDOW = 360 * MINUTE
REACTION_WINDOW = 60 * MINUTE


def control_range(low, high, atr, price, direction, occupied):
    # Same side and width. Exact signed distance would reproduce the original range.
    for ticks in range(1, 6):
        for sign in (direction, -direction):
            delta = sign * ticks * .05 * atr
            other_low, other_high = low + delta, high + delta
            if (other_low <= 0 or (direction == 1 and other_high >= price)
                    or (direction == -1 and other_low <= price)):
                continue
            if any(other_low <= end and start <= other_high for start, end in occupied):
                continue
            return other_low, other_high
    return None


def reaction(bars, start, low, high, atr, direction):
    touch = None
    expected = start
    for bar in bars:
        if bar.ts_ms != expected:
            return "data_gap"
        expected += MINUTE
        if touch is None:
            if bar.ts_ms >= start + TOUCH_WINDOW:
                return "no_touch"
            if direction == 1 and bar.low <= high <= bar.high:
                touch = bar.ts_ms
            elif direction == -1 and bar.low <= low <= bar.high:
                touch = bar.ts_ms
            elif (direction == 1 and bar.high < low) or (direction == -1 and bar.low > high):
                return "gap_through"
            else:
                continue
        if bar.ts_ms >= touch + REACTION_WINDOW:
            return "no_reaction"
        away = bar.high >= high + .5 * atr if direction == 1 else bar.low <= low - .5 * atr
        through = bar.low <= low - .5 * atr if direction == 1 else bar.high >= high + .5 * atr
        if away and through:
            return "ambiguous"
        if away and bar.ts_ms == touch:
            # Favorable extremum on the touch bar might precede the touch.
            return "ambiguous"
        if away or through:
            return "bounce" if away else "break"
    if touch is None and expected >= start + TOUCH_WINDOW:
        return "no_touch"
    if touch is not None and expected >= touch + REACTION_WINDOW:
        return "no_reaction"
    return "data_gap"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--parquet", type=Path, default=Path("data/parquet"))
    parser.add_argument("--from-ms", type=int, required=True)
    parser.add_argument("--to-ms", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    history = CandleHistoryProvider(args.parquet)

    @lru_cache(maxsize=64)
    def candles(symbol, hour):
        return history.window(symbol, "1m", start_ms=hour, end_ms=hour + 60 * MINUTE + TOUCH_WINDOW + REACTION_WINDOW)

    pairs = []
    counts = Counter()
    seen = set()
    for packet in iter_packets(args.archive):
        stamp = packet["snapshot"]["as_of_ms"]
        if not args.from_ms <= stamp < args.to_ms:
            continue
        try:
            snapshot, _ = restore_inputs(args.archive, packet)
        except (OSError, ValueError, TypeError, KeyError):
            counts["unreadable_packet"] += 1
            continue
        price = snapshot.price
        if not price:
            counts["price_unavailable"] += 1
            continue
        tfs = ("15m", "1h", "4h")
        atrs = {tf: atr14(closed_series(snapshot, tf)) for tf in tfs}
        zones = [z for z in packet["structures"] if z.get("structure") and z["is_active"]]
        start = (stamp + MINUTE - 1) // MINUTE * MINUTE
        hour = start // (60 * MINUTE) * 60 * MINUTE
        for zone in zones:
            meta = zone["structure"]
            tf = meta["timeframe"]
            atr = atrs.get(tf)
            low, high = zone["low"], zone["high"]
            direction = 1 if zone["side"] == "support" else -1
            distance = price - high if direction == 1 else low - price
            key = (zone["zone_id"], meta["freshness"])
            if key in seen or not atr or not .25 * atr <= distance <= 3 * atr:
                continue
            occupied = [(z["low"], z["high"]) for z in zones if z["structure"]["timeframe"] == tf]
            control = control_range(low, high, atr, price, direction, occupied)
            if control is None:
                counts["control_unavailable"] += 1
                continue
            seen.add(key)
            bars = tuple(bar for bar in candles(snapshot.symbol, hour) if bar.ts_ms >= start)
            pairs.append({
                "zone_id": zone["zone_id"], "symbol": snapshot.symbol, "timestamp": stamp, "tf": tf,
                "freshness": meta["freshness"], "side": zone["side"], "zone": [low, high], "control": control,
                "atr": atr, "distance_atr": distance / atr, "spread_bps": (
                    (snapshot.asks[0][0] - snapshot.bids[0][0]) / price * 10_000
                    if snapshot.asks and snapshot.bids else None
                ), "turnover": snapshot.adv_24h, "contour": packet["universe"].get("symbol_contour"),
                "zone_result": reaction(bars, start, low, high, atr, direction),
                "control_result": reaction(bars, start, *control, atr, direction),
            })

    summary = defaultdict(Counter)
    for pair in pairs:
        group = f"{pair['tf']}.{pair['freshness']}"
        summary[group][f"zone.{pair['zone_result']}"] += 1
        summary[group][f"control.{pair['control_result']}"] += 1
    # Pair contemporary observed CORE and external inputs by conditions at decision time.
    external = [p for p in pairs if p["contour"] and p["contour"] != "COURSE_CORE"]
    candidates = defaultdict(list)
    for p in pairs:
        if p["contour"] == "COURSE_CORE":
            candidates[p["timestamp"] // (15 * MINUTE), p["tf"], p["side"], p["freshness"]].append(p)
    matched = []
    for pair in external:
        if not pair["turnover"] or not pair["spread_bps"] or "data_gap" in (pair["zone_result"], pair["control_result"]):
            continue
        group = pair["timestamp"] // (15 * MINUTE), pair["tf"], pair["side"], pair["freshness"]
        options = [p for p in candidates[group] if p["turnover"] and p["spread_bps"]
                   and "data_gap" not in (p["zone_result"], p["control_result"])
                   and .8 <= p["turnover"] / pair["turnover"] <= 1.25
                   and .8 <= p["spread_bps"] / pair["spread_bps"] <= 1.25
                   and abs(p["distance_atr"] - pair["distance_atr"]) <= .25]
        if options:
            core = min(options, key=lambda p: (abs(p["distance_atr"] - pair["distance_atr"]), p["zone_id"]))
            candidates[group].remove(core)
            matched.append({"core": core, "external": pair})
    with args.output.open("x", encoding="utf-8") as output:
        json.dump({"pairs": pairs, "summary": summary, "exclusions": counts, "core_matches": matched},
                  output, indent=2, sort_keys=True, allow_nan=False)
        output.write("\n")


if __name__ == "__main__":
    main()
