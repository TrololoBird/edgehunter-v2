"""Compare stored v2 outcomes against a read-only, minute-bar TP1/SL replay."""

import argparse
import math
import sqlite3
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path
from statistics import fmean

if not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from storage.parquet_recorder import read_closed_candles  # noqa: E402

MINUTE = 60_000
STRATEGY_SQL = """
SELECT s.signal_id, s.symbol, s.strategy_id AS kind, s.direction,
       s.triggered_at_ms AS ts_ms, s.sl_price, s.entered_at_ms, s.entry_fill_px,
       COALESCE(json_extract(s.setup_json,'$.entry_mode'),'limit') AS entry_mode, s.tp1_price, 100.0*o.pnl_pct_net AS reported
FROM signals AS s
LEFT JOIN trades_outcomes AS o ON s.signal_id=o.signal_id AND o.track_type='TRACK_B_HOLD'
WHERE s.formed_at_ms>=? AND s.formed_at_ms<?
"""
PUMP_SQL = """
SELECT s.signal_id, s.symbol, s.signal_type AS kind, s.direction,
       s.ts_ms, s.sl_price, s.tp1_price, o.ret_close_pct AS reported,
       NULL AS entered_at_ms,NULL AS entry_fill_px,'next_open' AS entry_mode
FROM pump_dump_signals AS s
LEFT JOIN pump_dump_outcomes AS o ON s.signal_id=o.signal_id AND o.horizon='1h'
WHERE s.ts_ms>=? AND s.ts_ms<?
"""
MINUTE_SQL = """
SELECT symbol,direction,ts_ms,kind,turnover
FROM minute_impulses
WHERE ts_ms>=? AND ts_ms<?
"""


def replay_trade(candles, direction, stop, target, start, horizon, *, recorded_fill=None):
    by_timestamp = {bar.ts_ms: bar for bar in candles}
    first = by_timestamp.get(start)
    if first is None:
        return None, "missing_entry_candle"
    entry = recorded_fill if recorded_fill is not None else first.open
    sign = 1 if direction == "LONG" else -1
    if not (entry > 0 and sign * (entry - stop) > 0 and sign * (target - entry) > 0):
        return None, "entry_outside_levels"
    return _replay_path(by_timestamp, sign, stop, target, start, horizon, entry)


def _replay_path(by_timestamp, sign, stop, target, start, horizon, entry):
    for stamp in range(start, start + horizon, MINUTE):
        candle = by_timestamp.get(stamp)
        if candle is None:
            return None, "missing_path_candle"
        result = _bar_exit(candle, sign, stop, target, entry)
        if result is not None:
            return result
    return None, "unresolved_at_horizon"


def _bar_exit(candle, sign, stop, target, entry):
    hit_stop = candle.low <= stop if sign == 1 else candle.high >= stop
    hit_target = candle.high >= target if sign == 1 else candle.low <= target
    if hit_stop:
        exit_price = min(stop, candle.open) if sign == 1 else max(stop, candle.open)
        return sign * (exit_price / entry - 1) * 100, "stop_first" if hit_target else "stop"
    if hit_target:
        return sign * (target / entry - 1) * 100, "tp1"
    return None


def metrics(values):
    wins, losses = [v for v in values if v > 0], [v for v in values if v < 0]
    gross_loss = -sum(losses)
    win_pct = 100 * len(wins) / len(values)
    pf = math.inf if wins else None
    if gross_loss:
        pf = sum(wins) / gross_loss
    return win_pct, fmean(wins) if wins else None, fmean(losses) if losses else None, fmean(values), pf


def _plan_inputs(row):
    if row["ts_ms"] is None or row["direction"] not in {"LONG", "SHORT"}:
        return None, "missing_trigger_or_side"
    if row["sl_price"] is None or row["tp1_price"] is None:
        return None, "missing_tp_sl"
    if row["reported"] is None:
        return None, "no_stored_outcome"
    signal_candle = (row["ts_ms"] - 1) // MINUTE * MINUTE
    if row["entry_mode"] != "limit":
        return (signal_candle, signal_candle + MINUTE, None), None
    if row["entered_at_ms"] is None or row["entry_fill_px"] is None:
        return None, "unknown_limit_fill"
    entry = (row["entered_at_ms"] - 1) // MINUTE * MINUTE
    return (signal_candle, entry, row["entry_fill_px"]), None


def _evaluate_row(row, parquet_path, end, horizon, *, source, examples, skipped):
    kind = f"{source}/{row['entry_mode']}/{row['kind']}"
    inputs, reason = _plan_inputs(row)
    if inputs is None:
        skipped[kind, reason] += 1
        return
    signal_candle, entry, fill = inputs
    candles = read_closed_candles(
        parquet_path, row["symbol"], "1m", min(signal_candle, entry), min(entry + horizon, end),
    )
    result, reason = replay_trade(
        candles, row["direction"], row["sl_price"], row["tp1_price"], entry, horizon, recorded_fill=fill,
    )
    if result is None:
        skipped[kind, reason] += 1
        return
    signal_bar = next((bar for bar in candles if bar.ts_ms == signal_candle), None)
    quote = signal_bar.quote_volume if signal_bar else None
    liquidity = "unknown"
    if quote is not None:
        liquidity = "<150k" if quote < 150_000 else ">=150k"
    for label in ("ALL", kind, f"{kind} [{liquidity}]", f"ALL [{liquidity}]"):
        examples[label].append((row["reported"], result))
    skipped["resolved_exit", reason] += 1


def audit(db_path, parquet_path, end, horizon_minutes):
    start = end - 24 * 60 * MINUTE
    horizon = horizon_minutes * MINUTE
    examples = defaultdict(list)
    skipped = Counter()
    with sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro", uri=True) as db:
        db.execute("PRAGMA query_only=ON")
        db.row_factory = sqlite3.Row
        for row in db.execute(MINUTE_SQL, (start, end)):
            skipped["minute/no_recorded_tp_sl", row["kind"]] += 1
        for source, sql in (("strategy_track_b", STRATEGY_SQL), ("pump_dump_1h_close", PUMP_SQL)):
            for row in db.execute(sql, (start, end)):
                _evaluate_row(row, parquet_path, end, horizon, source=source, examples=examples, skipped=skipped)
    _print_report(start, end, horizon_minutes, examples, skipped)


def _print_report(start, end, horizon_minutes, examples, skipped):
    print("Scope: local v2 proxy cohort, not Telegram pin #19933.")
    print(f"24h (ms) {start}..{end}; TP1/SL within {horizon_minutes}m; same resolved rows in all three columns.")
    print("Candles support gap-aware stops and fee scenarios. Intraminute spread/slippage unavailable.")
    print("| Event / segment | N | Model | Winrate % | Avg Win % | Avg Loss % | Expectancy % | Profit Factor |")
    print("|---|---:|---|---:|---:|---:|---:|---:|")
    for label, pairs in sorted(examples.items()):
        for name, values in (
            ("Reported (stored v2)", [p[0] for p in pairs]),
            ("Honest (0.08% fee)", [p[1] - 0.08 for p in pairs]),
            ("Honest (0.10% fee)", [p[1] - 0.10 for p in pairs]),
        ):
            numbers = " | ".join("—" if value is None else f"{value:.3f}" for value in metrics(values))
            print(f"| {label} | {len(pairs)} | {name} | {numbers} |")
    print("Coverage and exclusions:")
    for (kind, reason), count in sorted(skipped.items()):
        print(f"{kind} | {reason} | {count}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=Path("data/edgehunter_v2_clean.db"))
    parser.add_argument("--parquet", type=Path, default=Path("data/parquet"))
    parser.add_argument("--end-ms", type=int, default=None)
    parser.add_argument("--horizon-minutes", type=int, default=60)
    opts = parser.parse_args()
    if opts.horizon_minutes < 1:
        parser.error("--horizon-minutes must be positive")
    audit(opts.db, opts.parquet, opts.end_ms or time.time_ns() // 1_000_000, opts.horizon_minutes)
