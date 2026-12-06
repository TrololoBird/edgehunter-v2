"""Read engine projections without access to market transports."""

import asyncio
import json

from snapshot.store import TIMEFRAME_MS


def _candle_dict(bar) -> dict:
    return {
        "ts_ms": bar.ts_ms, "open": bar.open, "high": bar.high, "low": bar.low,
        "close": bar.close, "volume": bar.volume,
        "quote_volume": bar.quote_volume, "taker_buy_quote": bar.taker_buy_quote,
    }


async def read_snapshot(pool, kind, key):
    rows = await pool.fetch_all(
        "SELECT payload_json FROM runtime_snapshots WHERE kind=? AND snapshot_key=?", (kind, key),
    )
    return json.loads(rows[0]["payload_json"]) if rows else None


async def coin_view(pool, history, symbol, timeframe):
    payload = await read_snapshot(pool, "coin", symbol)
    if payload is None:
        return None
    stamp = payload["as_of_ms"]
    candles = await asyncio.to_thread(
        history.candles, symbol, timeframe, as_of_ms=stamp, max_items=500,
    )
    rows = [_candle_dict(bar) for bar in candles]
    live = payload.pop("live_candles", {}).get(timeframe)
    if live is not None and (not rows or live["ts_ms"] > rows[-1]["ts_ms"]):
        rows.append(live)
    checklist = dict(payload.get("checklist") or {})
    atr_by_tf = checklist.pop("atr_by_tf", None)
    if isinstance(atr_by_tf, dict) and timeframe in atr_by_tf:
        checklist["atr"] = bool(atr_by_tf[timeframe])
    payload.update(
        timeframe=timeframe,
        candles=rows,
        flows=payload.get("flows", ()),
        checklist=checklist,
    )
    return payload


def distance_to_zone(price, atr, zone):
    low, high = zone.get("low"), zone.get("high")
    if price is None or not atr or low is None or high is None:
        return None
    return max(low - price, 0.0, price - high) / atr


def recent_snapshot_cutoff(now_ms):
    return now_ms - 3 * TIMEFRAME_MS["1m"]
