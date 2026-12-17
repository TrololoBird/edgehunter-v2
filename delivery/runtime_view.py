"""Read engine projections without access to market transports."""

import asyncio
import hashlib
import json
import logging
import math

from core.types import Candle, MarketSnapshot
from engine.detectors.pump_dump import daily_volume_reference
from snapshot.store import TIMEFRAME_MS, aggregate_closed_minutes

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


def _rollup_from_1m(history, symbol: str, timeframe: str, start_ms: int, end_ms: int, tail=()) -> list[dict]:
    width = TIMEFRAME_MS[timeframe]
    min_start = end_ms - 48 * TIMEFRAME_MS["1h"]
    scan_start = max((start_ms // width) * width, (min_start // width) * width)
    if scan_start >= end_ms:
        return []
    minutes = list(history.window(symbol, "1m", start_ms=scan_start, end_ms=end_ms))
    stamps = {bar.ts_ms for bar in minutes}
    for row in tail:
        if row["ts_ms"] not in stamps and scan_start <= row["ts_ms"] <= end_ms - TIMEFRAME_MS["1m"]:
            minutes.append(_row_candle(row))
            stamps.add(row["ts_ms"])
    buckets: dict[int, list] = {}
    for bar in sorted(minutes, key=lambda bar: bar.ts_ms):
        bucket_ts = (bar.ts_ms // width) * width
        if bucket_ts >= scan_start and bucket_ts + width <= end_ms:
            buckets.setdefault(bucket_ts, []).append(bar)
    rolled: list[dict] = []
    for bucket_ts in sorted(buckets):
        aggregated = aggregate_closed_minutes(buckets[bucket_ts], start_ms=bucket_ts, end_ms=bucket_ts + width)
        if aggregated is not None:
            rolled.append(_candle_dict(aggregated))
    return rolled


def _coin_candle_rollups(history, symbol, timeframe, end_ms, effective_end, rows, tail) -> list[dict]:
    if timeframe not in {"5m", "15m", "1h", "4h"}:
        return []
    width = TIMEFRAME_MS[timeframe]
    last_final_ts = max(rows, default=effective_end - 501 * width)
    if last_final_ts + 2 * width > end_ms:
        return []
    return _rollup_from_1m(history, symbol, timeframe, last_final_ts + width, end_ms, tail)


def _load_coin_candles(
    history, symbol: str, timeframe: str, *, end_ms: int, snapshot_ms: int, live: dict | None, tail,
) -> list[dict]:
    width = TIMEFRAME_MS[timeframe]
    candles = history.candles(symbol, timeframe, as_of_ms=end_ms, max_items=500)
    effective_end = end_ms
    if not candles and isinstance(snapshot_ms, int) and 0 < snapshot_ms < end_ms:
        fallback = history.candles(symbol, timeframe, as_of_ms=snapshot_ms, max_items=500)
        if fallback:
            candles = fallback
            effective_end = snapshot_ms
    rows = {bar.ts_ms: _candle_dict(bar) for bar in candles}
    tail = [row for row in tail
            if row.get("bar_status") == "final" and row["ts_ms"] + TIMEFRAME_MS["1m"] <= end_ms]
    if timeframe == "1m":
        additional = tail
    else:
        additional = _coin_candle_rollups(history, symbol, timeframe, end_ms, effective_end, rows, tail)
    for row in additional:
        rows.setdefault(row["ts_ms"], row)
    ordered = [{**rows[ts], "bar_status": "final"} for ts in sorted(rows)[-500:]]
    if live is not None and live["ts_ms"] not in rows and live["ts_ms"] <= end_ms < live["ts_ms"] + width:
        ordered.append({**live, "bar_status": "provisional"})
    return ordered[-500:]


def _row_candle(row: dict) -> Candle:
    return Candle(
        row["ts_ms"], row["open"], row["high"], row["low"], row["close"], row["volume"],
        row.get("quote_volume"), row.get("taker_buy_quote"),
    )


def candle_metadata(rows: list[dict], timeframe: str, now_ms: int) -> dict:
    width = TIMEFRAME_MS[timeframe]
    final = {row["ts_ms"]: row for row in rows if row["bar_status"] == "final"}
    missing = []
    if final:
        # Bound the report to the same horizon as the chart.
        first = min(final)
        earliest = first + max(0, (now_ms - first) // width - 500) * width
        missing = [ts for ts in range(earliest, now_ms - width + 1, width) if ts not in final]
    if not final:
        completeness = "empty"
    else:
        completeness = "gapped" if missing else "complete"
    fields = ("ts_ms", "open", "high", "low", "close", "volume", "bar_status")
    fingerprint = (timeframe, completeness, missing, [
        tuple(float(row[field]) if field in fields[1:6] else row[field] for field in fields)
        for row in rows
    ])
    revision = hashlib.sha256(json.dumps(fingerprint, separators=(",", ":")).encode()).hexdigest()
    return {
        "candle_revision": revision,
        "bar_completeness": completeness,
        "missing_closed_slots": missing,
    }


def contiguous_candle_tail(candles: list[dict], timeframe: str) -> list[dict]:
    width = TIMEFRAME_MS[timeframe]
    for index in range(len(candles) - 1, 0, -1):
        if candles[index]["ts_ms"] - candles[index - 1]["ts_ms"] != width:
            return candles[index:]
    return candles


def _update_flow_chart_bucket(row, ts_ms, values, oi_venues_mask):
    row["ts_ms"] = max(ts_ms, row["ts_ms"])
    for field, value, stamp in values:
        if not isinstance(value, (int, float)) or not math.isfinite(value):
            continue
        clock = "oi_ts_ms" if field == "oi_usd" else f"{field.removesuffix('_usd')}_ts_ms"
        stamp = ts_ms if stamp is None else stamp
        if stamp < row.get(clock, -1):
            continue
        row[field] = value
        row[clock] = stamp
        if field == "oi_usd":
            row["oi_binance_usd"] = value
        elif field == "oi_agg_usd":
            row["oi_venues_mask"] = oi_venues_mask


def _load_coin_flows(history, symbol, timeframe, *, start_ms: int, end_ms: int, live_flows) -> tuple[list[dict], str | None]:
    width = TIMEFRAME_MS[timeframe]
    origin = 4 * 86_400_000 if width == 7 * 86_400_000 else 0
    buckets: dict[int, dict] = {}
    def _merge(ts_ms: int, oi_usd, oi_agg_usd, spot_cvd, futures_cvd, oi_venues_mask=None,
               *, oi_ts_ms=None, oi_agg_ts_ms=None, spot_cvd_ts_ms=None, futures_cvd_ts_ms=None) -> None:
        if ts_ms < start_ms or ts_ms > end_ms:
            return
        bucket = ((ts_ms - origin) // width) * width + origin
        row = buckets.setdefault(bucket, {
            "ts_ms": ts_ms, "oi_usd": None, "oi_binance_usd": None, "oi_agg_usd": None,
            "oi_venues_mask": None, "spot_cvd": None, "futures_cvd": None,
        })
        _update_flow_chart_bucket(row, ts_ms, (
            ("oi_usd", oi_usd, oi_ts_ms), ("oi_agg_usd", oi_agg_usd, oi_agg_ts_ms),
            ("spot_cvd", spot_cvd, spot_cvd_ts_ms), ("futures_cvd", futures_cvd, futures_cvd_ts_ms),
        ), oi_venues_mask)

    archive_error: str | None = None
    if history is not None and hasattr(history, "flow_bars"):
        try:
            for pt in history.flow_bars(symbol, timeframe, start_ms=start_ms, end_ms=end_ms):
                _merge(
                    pt.ts_ms, pt.oi_usd, pt.oi_agg_usd, pt.spot_cvd, pt.futures_cvd,
                    getattr(pt, "oi_venues_mask", None),
                    oi_ts_ms=getattr(pt, "oi_ts_ms", None),
                    oi_agg_ts_ms=getattr(pt, "oi_agg_ts_ms", None),
                    spot_cvd_ts_ms=getattr(pt, "spot_cvd_ts_ms", None),
                    futures_cvd_ts_ms=getattr(pt, "futures_cvd_ts_ms", None),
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
                oi_ts_ms=item.get("oi_ts_ms"),
                oi_agg_ts_ms=item.get("oi_agg_ts_ms"),
                spot_cvd_ts_ms=item.get("spot_cvd_ts_ms"),
                futures_cvd_ts_ms=item.get("futures_cvd_ts_ms"),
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
                    by_stamp.setdefault(row["ts_ms"], _row_candle(row))
        series[f"candles_{tf}"] = tuple(by_stamp[ts] for ts in sorted(by_stamp))
    return daily_volume_reference(MarketSnapshot(symbol, now_ms, **series))


async def coin_view(pool, history, symbol, timeframe, *, now_ms: int | None = None,
                    parquet_sem: asyncio.Semaphore | None = None):
    payload = await read_snapshot(pool, "coin", symbol)
    if payload is None:
        return None
    stamp = payload["as_of_ms"]
    candle_end_ms = now_ms if now_ms is not None else stamp
    live = payload.pop("live_candles", {}).get(timeframe)
    tail = payload.pop("final_candles_1m", ())
    if parquet_sem is not None:
        async with parquet_sem:
            rows = await asyncio.to_thread(
                _load_coin_candles, history, symbol, timeframe,
                end_ms=candle_end_ms, snapshot_ms=stamp, live=live, tail=tail,
            )
    else:
        rows = await asyncio.to_thread(
            _load_coin_candles, history, symbol, timeframe,
            end_ms=candle_end_ms, snapshot_ms=stamp, live=live, tail=tail,
        )
    width = TIMEFRAME_MS[timeframe]
    live_flows = payload.get("flows", ())
    flow_archive_error: str | None = None
    if rows:
        if parquet_sem is not None:
            async with parquet_sem:
                flows, flow_archive_error = await asyncio.to_thread(
                    _load_coin_flows, history, symbol, timeframe,
                    start_ms=(rows[0]["ts_ms"] if payload.get("in_core") else candle_end_ms - 500 * width),
                    end_ms=rows[-1]["ts_ms"] + width, live_flows=live_flows,
                )
        else:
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
        **candle_metadata(rows, timeframe, candle_end_ms),
    )
    return payload


def distance_to_zone(price, atr, zone):
    low, high = zone.get("low"), zone.get("high")
    if price is None or not atr or low is None or high is None:
        return None
    return max(low - price, 0.0, price - high) / atr


def recent_snapshot_cutoff(now_ms):
    return now_ms - 3 * TIMEFRAME_MS["1m"]
