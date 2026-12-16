"""Causal labels on already recorded statistical signal outcomes."""

from execution.signal_book import TRADE_TTL_BY_TF
from snapshot.store import TIMEFRAME_MS


def _stop_exit_tags(item, symbol_bars, btc_bars, sign):
    tags = []
    if len(btc_bars) >= 2 and btc_bars[0].open > 0 and sign * (btc_bars[-1].close / btc_bars[0].open - 1) < -.01:
        tags.append("SL_BY_BTC_SHOCK")
    exit_bar_open = (item["exit_ts_ms"] - 1) // 60_000 * 60_000
    closing = next((bar for bar in symbol_bars if bar.ts_ms == exit_bar_open), None)
    boundary = item.get("protective_boundary")
    if closing and boundary is not None and sign * (closing.close - boundary) < 0:
        tags.append("SL_STRUCTURAL_BREAK")
    tp1 = item.get("tp1_price")
    if tp1 is not None and any(
        sign * ((bar.high if sign > 0 else bar.low) - tp1) >= 0
        for bar in symbol_bars if bar.ts_ms >= exit_bar_open + 60_000
    ):
        tags.append("SL_STOP_HUNT_REVERSAL")
    return tags


def classify_outcome(row, symbol_bars, btc_bars):
    item = row if isinstance(row, dict) else dict(row)
    sign = 1 if item["direction"] == "LONG" else -1
    exit_reason = str(item.get("exit_reason") or "")
    tags = _stop_exit_tags(item, symbol_bars, btc_bars, sign) if exit_reason.removeprefix("AMBIGUOUS_") == "SL" else []
    slippage = item.get("slippage_bps")
    if slippage is not None and abs(slippage) > 15:
        tags.append("VST_DIVERGENCE")
    return tags


def diagnosis_deadline(row):
    item = row if isinstance(row, dict) else dict(row)
    tf = item.get("structure_tf") or "15m"
    interval = TIMEFRAME_MS.get(tf, TIMEFRAME_MS["15m"])
    ttl = TRADE_TTL_BY_TF.get(tf, 48 * interval)
    return (item.get("entered_at_ms") or item["exit_ts_ms"]) + ttl
