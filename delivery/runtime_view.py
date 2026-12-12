"""Read engine projections without access to market transports."""

import asyncio
import json
import logging

from core.types import Candle, MarketSnapshot
from engine.detectors.pump_dump import daily_volume_reference
from snapshot.store import TIMEFRAME_MS

logger = logging.getLogger(__name__)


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


def _rollup_from_1m(history, symbol: str, timeframe: str, start_ms: int, end_ms: int) -> list[dict]:
    width = TIMEFRAME_MS[timeframe]
    min_start = end_ms - 48 * TIMEFRAME_MS["1h"]
    scan_start = max((start_ms // width) * width, (min_start // width) * width)
    if scan_start >= end_ms:
        return []
    bars_1m = history.window(symbol, "1m", start_ms=scan_start, end_ms=end_ms)
    if not bars_1m:
        return []
    buckets: dict[int, list] = {}
    for bar in bars_1m:
        bucket_ts = (bar.ts_ms // width) * width
        if bucket_ts >= scan_start and bucket_ts + width <= end_ms:
            buckets.setdefault(bucket_ts, []).append(bar)
    rolled: list[dict] = []
    for bucket_ts in sorted(buckets):
        group = buckets[bucket_ts]
        if len(group) != width // TIMEFRAME_MS["1m"]:
            continue
        qvs = [b.quote_volume for b in group if b.quote_volume is not None]
        tbqs = [b.taker_buy_quote for b in group if b.taker_buy_quote is not None]
        rolled.append({
            "ts_ms": bucket_ts,
            "open": group[0].open,
            "high": max(b.high for b in group),
            "low": min(b.low for b in group),
            "close": group[-1].close,
            "volume": sum(b.volume for b in group),
            "quote_volume": sum(qvs) if len(qvs) == len(group) else None,
            "taker_buy_quote": sum(tbqs) if len(tbqs) == len(group) else None,
        })
    return rolled


def _load_coin_candles(
    history, symbol: str, timeframe: str, *, end_ms: int, snapshot_ms: int, live: dict | None,
) -> list[dict]:
    width = TIMEFRAME_MS[timeframe]
    candles = history.candles(symbol, timeframe, as_of_ms=end_ms, max_items=500)
    effective_end = end_ms
    if not candles and isinstance(snapshot_ms, int) and 0 < snapshot_ms < end_ms:
        fallback = history.candles(symbol, timeframe, as_of_ms=snapshot_ms, max_items=500)
        if fallback:
            candles = fallback
            effective_end = snapshot_ms
    rows = [_candle_dict(bar) for bar in candles]
    snapshot_fresh = snapshot_ms >= recent_snapshot_cutoff(end_ms)
    need_rollup = (
        timeframe in {"5m", "15m", "1h", "4h"}
        and (not rows or effective_end - rows[-1]["ts_ms"] > width)
        and (live is None or not snapshot_fresh or live["ts_ms"] <= (rows[-1]["ts_ms"] if rows else -1))
    )
    if need_rollup:
        rollup_start = (rows[-1]["ts_ms"] + width) if rows else (effective_end - 500 * width)
        for rolled in _rollup_from_1m(history, symbol, timeframe, rollup_start, effective_end):
            if not rows or rolled["ts_ms"] > rows[-1]["ts_ms"]:
                rows.append(rolled)
        if not rows and effective_end != snapshot_ms and isinstance(snapshot_ms, int) and 0 < snapshot_ms < end_ms:
            rows = _rollup_from_1m(history, symbol, timeframe, snapshot_ms - 500 * width, snapshot_ms)
    if live is not None:
        if not rows or live["ts_ms"] > rows[-1]["ts_ms"]:
            rows.append(live)
        elif live["ts_ms"] == rows[-1]["ts_ms"] and snapshot_fresh:
            rows[-1] = live
    return rows[-500:]


def contiguous_candle_tail(candles: list[dict], timeframe: str) -> list[dict]:
    width = TIMEFRAME_MS[timeframe]
    for index in range(len(candles) - 1, 0, -1):
        if candles[index]["ts_ms"] - candles[index - 1]["ts_ms"] != width:
            return candles[index:]
    return candles


def _load_coin_flows(history, symbol, timeframe, *, start_ms: int, end_ms: int, live_flows) -> tuple[list[dict], str | None]:
    width = TIMEFRAME_MS[timeframe]
    origin = 4 * 86_400_000 if width == 7 * 86_400_000 else 0
    buckets: dict[int, dict] = {}

    def _merge(ts_ms: int, oi_usd, oi_agg_usd, spot_cvd, futures_cvd, oi_venues_mask=None) -> None:
        if ts_ms < start_ms or ts_ms > end_ms:
            return
        bucket = ((ts_ms - origin) // width) * width + origin
        row = buckets.get(bucket)
        if row is None:
            row = {
                "ts_ms": ts_ms,
                "oi_usd": oi_usd,
                "oi_binance_usd": oi_usd,
                "oi_agg_usd": oi_agg_usd,
                "oi_venues_mask": oi_venues_mask,
                "spot_cvd": spot_cvd,
                "futures_cvd": futures_cvd,
            }
            buckets[bucket] = row
            return
        newer = ts_ms >= row["ts_ms"]
        if newer:
            row["ts_ms"] = ts_ms
        if oi_usd is not None and (newer or row["oi_usd"] is None):
            row["oi_usd"] = oi_usd
            row["oi_binance_usd"] = oi_usd
        if oi_agg_usd is not None and (newer or row["oi_agg_usd"] is None):
            row["oi_agg_usd"] = oi_agg_usd
            if oi_venues_mask is not None:
                row["oi_venues_mask"] = oi_venues_mask
        if spot_cvd is not None and (newer or row["spot_cvd"] is None):
            row["spot_cvd"] = spot_cvd
        if futures_cvd is not None and (newer or row["futures_cvd"] is None):
            row["futures_cvd"] = futures_cvd

    archive_error: str | None = None
    if history is not None and hasattr(history, "flow_bars"):
        try:
            for pt in history.flow_bars(symbol, timeframe, start_ms=start_ms, end_ms=end_ms):
                _merge(
                    pt.ts_ms, pt.oi_usd, pt.oi_agg_usd, pt.spot_cvd, pt.futures_cvd,
                    getattr(pt, "oi_venues_mask", None),
                )
        except Exception as exc:
            archive_error = f"{type(exc).__name__}: {exc}"
            logger.warning("Flow archive read degraded for %s %s: %s", symbol, timeframe, archive_error)
    for item in live_flows or ():
        ts = item.get("ts_ms")
        if isinstance(ts, int):
            _merge(
                ts,
                item.get("oi_usd"),
                item.get("oi_agg_usd"),
                item.get("spot_cvd"),
                item.get("futures_cvd"),
                item.get("oi_venues_mask"),
            )
    return [buckets[k] for k in sorted(buckets)[-600:]], archive_error


def load_daily_reference(history, symbol: str, now_ms: int, timeframe: str, candles) -> dict[str, float]:
    width = TIMEFRAME_MS["1d"]
    start = now_ms // width * width - width
    series = {}
    for tf in ("1m", "15m", "1h"):
        by_stamp = {bar.ts_ms: bar for bar in history.window(symbol, tf, start_ms=start, end_ms=now_ms)}
        if tf == timeframe:
            for row in candles:
                if start <= row["ts_ms"] <= now_ms - TIMEFRAME_MS[tf] and row.get("quote_volume") is not None:
                    by_stamp.setdefault(row["ts_ms"], Candle(**row))
        series[f"candles_{tf}"] = tuple(by_stamp[ts] for ts in sorted(by_stamp))
    return daily_volume_reference(MarketSnapshot(symbol, now_ms, **series))


async def coin_view(pool, history, symbol, timeframe, *, now_ms: int | None = None):
    payload = await read_snapshot(pool, "coin", symbol)
    if payload is None:
        return None
    stamp = payload["as_of_ms"]
    candle_end_ms = now_ms if now_ms is not None else stamp
    live = payload.pop("live_candles", {}).get(timeframe)
    rows = await asyncio.to_thread(
        _load_coin_candles, history, symbol, timeframe,
        end_ms=candle_end_ms, snapshot_ms=stamp, live=live,
    )
    width = TIMEFRAME_MS[timeframe]
    live_flows = payload.get("flows", ())
    flow_archive_error: str | None = None
    if rows:
        flows, flow_archive_error = await asyncio.to_thread(
            _load_coin_flows, history, symbol, timeframe,
            start_ms=(rows[0]["ts_ms"] if payload.get("in_core") else candle_end_ms - 500 * width),
            end_ms=rows[-1]["ts_ms"] + width, live_flows=live_flows,
        )
    else:
        flows = live_flows
    checklist = dict(payload.get("checklist") or {})
    atr_by_tf = checklist.pop("atr_by_tf", None)
    if isinstance(atr_by_tf, dict) and timeframe in atr_by_tf:
        checklist["atr"] = bool(atr_by_tf[timeframe])
    payload.update(
        timeframe=timeframe,
        candles=rows,
        flows=flows,
        flow_archive_degraded=flow_archive_error is not None,
        flow_archive_error=flow_archive_error,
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
