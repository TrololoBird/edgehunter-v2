"""Causal labels on already recorded statistical signal outcomes."""

from execution.signal_book import TRADE_TTL_BY_TF_V18
from snapshot.store import TIMEFRAME_MS


def classify_outcome(row, symbol_bars, btc_bars):
    sign = 1 if row["direction"] == "LONG" else -1
    tags = []
    if row["exit_reason"].removeprefix("AMBIGUOUS_") == "SL":
        if len(btc_bars) >= 2 and sign * (btc_bars[-1].close / btc_bars[0].open - 1) < -.01:
            tags.append("SL_BY_BTC_SHOCK")
        exit_bar_open = (row["exit_ts_ms"] - 1) // 60_000 * 60_000
        closing = next((bar for bar in symbol_bars if bar.ts_ms == exit_bar_open), None)
        if closing and row["protective_boundary"] is not None and sign * (closing.close - row["protective_boundary"]) < 0:
            tags.append("SL_STRUCTURAL_BREAK")
        if any(sign * ((bar.high if sign > 0 else bar.low) - row["tp1_price"]) >= 0
               for bar in symbol_bars if bar.ts_ms >= exit_bar_open + 60_000):
            tags.append("SL_STOP_HUNT_REVERSAL")
    if row.get("slippage_bps") is not None and abs(row["slippage_bps"]) > 15:
        tags.append("VST_DIVERGENCE")
    return tags


def diagnosis_deadline(row):
    tf = row.get("structure_tf") or "15m"
    interval = TIMEFRAME_MS.get(tf, TIMEFRAME_MS["15m"])
    ttl = TRADE_TTL_BY_TF_V18.get(tf, 48 * interval)
    return (row["entered_at_ms"] or row["exit_ts_ms"]) + ttl
