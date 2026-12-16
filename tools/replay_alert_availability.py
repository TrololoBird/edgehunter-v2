"""Compare modeled alert outcomes before and after publication using read-only inputs."""

import argparse
import json
import sqlite3
from pathlib import Path

from engine.detectors.pump_dump import evaluate_outcome_horizon, outcome_window, pump_round_trip_cost_pct
from snapshot.history_provider import CandleHistoryProvider
from snapshot.store import TIMEFRAME_MS

HORIZONS = ("15m", "1h", "4h")
EVENTS = """
    SELECT 'pump_dump' AS family,signal_id,symbol,direction,ts_ms,tg_ack_ms,
           entry_price,sl_price,tp1_price,spread_bps,NULL AS available_at_ms,NULL AS available_price
    FROM microstructure_events WHERE family='phase' AND signal_id IS NOT NULL
    UNION ALL
    SELECT 'macro_rebound',signal_id,symbol,direction,ts_ms,tg_ack_ms,entry_price,
           NULL,NULL,NULL,available_at_ms,available_price FROM macro_rebound_events
    ORDER BY ts_ms,symbol,signal_id
"""


def _entry_plan(row, bars, start, full_plan, macro_baseline, use_macro_availability):
    if full_plan:
        return row["entry_price"], row["sl_price"], row["tp1_price"]
    if macro_baseline:
        entry = row["available_price"] if use_macro_availability else row["entry_price"]
    else:
        entry = bars[0].open if bars and bars[0].ts_ms == start else None
    return entry, None, None


def evaluate(history, row, horizon, *, published):
    stamp = row["tg_ack_ms"] if published else row["ts_ms"]
    if stamp is None:
        return {"reason": "ACK_UNAVAILABLE"}
    macro = row["family"] == "macro_rebound"
    use_macro_availability = macro and not published and row["available_at_ms"] is not None
    if use_macro_availability:
        stamp = row["available_at_ms"]
    start, end = outcome_window(stamp, horizon)
    bars = history.window(row["symbol"], "1m", start_ms=start, end_ms=end)
    full_plan = not macro and all((row[key] or 0) > 0 for key in ("entry_price", "sl_price", "tp1_price"))
    entry, stop, target = _entry_plan(row, bars, start, full_plan, macro and not published, use_macro_availability)
    if not entry:
        return {"reason": "ENTRY_PRICE_UNAVAILABLE", "anchor_ms": stamp}
    outcome = evaluate_outcome_horizon(
        direction=row["direction"], entry_price=entry, candles_1m=bars, ts_ms=stamp, horizon_ms=horizon,
        sl_price=stop, tp1_price=target, require_entry=full_plan,
        cost_pct=pump_round_trip_cost_pct(row["spread_bps"]) if full_plan else None,
    )
    return {"anchor_ms": stamp, "entry_price": entry, "kind": "plan" if full_plan else "observation",
            **(outcome._asdict() if outcome is not None else {"reason": "INCOMPLETE_CANDLES"})}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=Path("data/edgehunter_v2_clean.db"))
    parser.add_argument("--parquet", type=Path, default=Path("data/parquet"))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    history = CandleHistoryProvider(args.parquet)
    with sqlite3.connect(args.db.resolve().as_uri() + "?mode=ro", uri=True) as db:
        db.execute("PRAGMA query_only=ON")
        db.row_factory = sqlite3.Row
        with args.output.open("x", encoding="utf-8") as output:
            for row in db.execute(EVENTS):
                if row["direction"] not in {"LONG", "SHORT"}:
                    continue
                for label in HORIZONS:
                    horizon = TIMEFRAME_MS[label]
                    output.write(json.dumps({
                        "signal_id": row["signal_id"], "family": row["family"], "symbol": row["symbol"],
                        "horizon": label, "baseline": evaluate(history, row, horizon, published=False),
                        "published": evaluate(history, row, horizon, published=True),
                    }, allow_nan=False) + "\n")


if __name__ == "__main__":
    main()
