"""Causal labels on already recorded statistical signal outcomes."""

from snapshot.store import TIMEFRAME_MS


def classify_outcome(row, symbol_bars, btc_bars):
    sign = 1 if row["direction"] == "LONG" else -1
    tags = []
    if row["exit_reason"].removeprefix("AMBIGUOUS_") == "SL":
        if len(btc_bars) >= 2 and sign * (btc_bars[-1].close / btc_bars[0].open - 1) < -.01:
            tags.append("SL_BY_BTC_SHOCK")
        closing = next((bar for bar in symbol_bars if bar.ts_ms <= row["exit_ts_ms"] < bar.ts_ms + 60_000), None)
        if closing and row["protective_boundary"] is not None and sign * (closing.close - row["protective_boundary"]) < 0:
            tags.append("SL_STRUCTURAL_BREAK")
        if any(sign * ((bar.high if sign > 0 else bar.low) - row["tp1_price"]) >= 0
               for bar in symbol_bars if bar.ts_ms > row["exit_ts_ms"]):
            tags.append("SL_STOP_HUNT_REVERSAL")
    if row.get("slippage_bps") is not None and abs(row["slippage_bps"]) > 15:
        tags.append("VST_DIVERGENCE")
    return tags


def diagnosis_deadline(row):
    interval = TIMEFRAME_MS.get(row["structure_tf"], TIMEFRAME_MS["15m"])
    return (row["entered_at_ms"] or row["exit_ts_ms"]) + min(12 * interval, TIMEFRAME_MS["1d"])
