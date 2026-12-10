"""FastAPI routes for grid/DCA screener snapshots."""

from __future__ import annotations

import asyncio
import json
import time
from decimal import Decimal, InvalidOperation
from typing import Any, Literal, Optional

from fastapi import APIRouter, Query, Request

from core.instruments import binance_usdm_symbol

router = APIRouter(prefix="/api/screener", tags=["grid-dca-screener"])
CLASSIFICATION_RANK = {
    "BOTH_READY": 0, "GRID_READY": 1, "DCA_READY": 2, "SKIP": 3, "DATA_INSUFFICIENT": 4,
}


@router.get("/grid-dca")
async def grid_dca(
    request: Request,
    mode: Literal["all", "grid", "dca", "both"] = Query("all"),
) -> dict[str, Any]:
    rows = await request.app.state.read_pool.fetch_all(
        """SELECT symbol,as_of_ms,classification,direction,warning_flags_json,reject_reasons_json,
                  metrics_json,grid_preset_json,dca_preset_json,hours_in_regime
           FROM screener_grid_dca_latest"""
    )
    now_ms = time.time_ns() // 1_000_000
    alerts = await request.app.state.read_pool.fetch_all(
        """SELECT as_of_ms,payload_json FROM runtime_snapshots
           WHERE kind='grid_alert' AND as_of_ms>=?
           ORDER BY as_of_ms DESC,snapshot_key LIMIT 50""",
        (now_ms - 24 * 3_600_000,),
    )
    max_age = request.app.state.screener_snapshot_max_age_ms
    items = [_screener_item(row, age_ms=max(0, now_ms - row["as_of_ms"]), max_age_ms=max_age)
             for row in rows]
    if mode == "both":
        items = [item for item in items if item["data_status"] == "OK" and item["classification"] == "BOTH_READY"]
    elif mode == "grid":
        items = [item for item in items if item["data_status"] == "OK" and item["classification"] in {"BOTH_READY", "GRID_READY"}]
    elif mode == "dca":
        items = [item for item in items if item["data_status"] == "OK" and item["classification"] in {"BOTH_READY", "DCA_READY"}]
    items.sort(key=lambda item: (
        CLASSIFICATION_RANK.get(item["classification"], 99),
        item["er"] is None,
        item["er"] if item["er"] is not None else 0.0,
        item["symbol"],
    ))
    return {
        "mode": mode,
        "items": items,
        "count": len(items),
        "total_count": len(rows),
        "latest_as_of_ms": max((row["as_of_ms"] for row in rows), default=None),
        "recent_alerts": [{**_json_object(row["payload_json"]), "observed_at_ms": row["as_of_ms"]}
                          for row in alerts],
    }


def _compute_episodes(
    rows: list[dict[str, Any]], *, now_ms: int, since_ms: int, max_gap: int,
) -> list[dict[str, Any]]:
    ready = {"GRID_READY", "DCA_READY", "BOTH_READY"}
    active: dict[str, list[dict[str, Any]]] = {}
    last: dict[str, dict[str, Any]] = {}
    episodes: list[dict[str, Any]] = []
    for row in rows:
        symbol, stamp = row["symbol"], row["as_of_ms"]
        previous = last.get(symbol)
        last[symbol] = row
        continuous = previous is not None and stamp - previous["as_of_ms"] <= max_gap
        observing = active.setdefault(symbol, [])
        still_observing = []
        for episode in observing:
            if not continuous:
                episode["status"] = "DATA_GAP"
                continue
            if stamp > episode["observation_ends_at_ms"]:
                episode["status"] = "WINDOW_COMPLETE"
                continue
            metrics_obj = _json_object(row["metrics_json"])
            close = metrics_obj.get("close")
            candle_ts = metrics_obj.get("candle_ts_ms")
            obs_stamp = (
                min(stamp, int(candle_ts) + 4 * 3_600_000)
                if isinstance(candle_ts, int) and candle_ts > 0
                else stamp
            )
            try:
                price = Decimal(str(close))
                bounds = Decimal(episode["range_low"]), Decimal(episode["range_high"])
                if price.is_finite():
                    prev_candle_ts = episode.get("_last_candle_ts_ms")
                    is_new_bar = isinstance(candle_ts, int) and (prev_candle_ts is None or candle_ts > prev_candle_ts)
                    if is_new_bar or episode.get("_last_price") != str(price):
                        episode["last_observed_at_ms"] = max(episode["last_observed_at_ms"], obs_stamp)
                        if isinstance(candle_ts, int):
                            episode["_last_candle_ts_ms"] = candle_ts
                        episode["_last_price"] = str(price)
                    if obs_stamp >= episode["started_at_ms"] and not bounds[0] <= price <= bounds[1]:
                        episode["first_observed_range_exit_ms"] = obs_stamp
                        episode["minutes_to_range_exit"] = max(0.0, (obs_stamp - episode["started_at_ms"]) / 60_000)
                        episode["status"] = "EXIT_OBSERVED"
                        continue
            except InvalidOperation:
                pass
            still_observing.append(episode)
        active[symbol] = still_observing
        if row["classification"] not in ready or stamp < since_ms:
            continue
        if not continuous or previous["classification"] in ready:
            continue
        metrics = _json_object(row["metrics_json"])
        grid = _json_object(row["grid_preset_json"])
        try:
            lower = Decimal(str(grid.get("grid_lower", metrics.get("range_low"))))
            upper = Decimal(str(grid.get("grid_upper", metrics.get("range_high"))))
            if not lower.is_finite() or not upper.is_finite() or not 0 < lower < upper:
                continue
        except InvalidOperation:
            continue
        episode = {"symbol": symbol, "classification": row["classification"], "started_at_ms": stamp,
                   "range_low": str(lower), "range_high": str(upper), "last_observed_at_ms": stamp,
                   "first_observed_range_exit_ms": None, "minutes_to_range_exit": None,
                   "status": "OBSERVING", "observation_ends_at_ms": stamp + 4 * 3_600_000}
        episodes.append(episode)
        active[symbol].append(episode)
    for ongoing in active.values():
        for episode in ongoing:
            if now_ms - episode["last_observed_at_ms"] > max_gap:
                episode["status"] = "DATA_GAP"
            elif now_ms >= episode["observation_ends_at_ms"]:
                episode["status"] = "WINDOW_COMPLETE"
    for ep in episodes:
        ep.pop("_last_candle_ts_ms", None)
        ep.pop("_last_price", None)
    episodes.sort(key=lambda item: item["started_at_ms"], reverse=True)
    return episodes


@router.get("/grid-dca/episodes")
async def grid_dca_episodes(
    request: Request,
    hours: int = Query(24, ge=1, le=72),
    limit: int = Query(50, ge=1, le=200),
) -> dict[str, Any]:
    now_ms = time.time_ns() // 1_000_000
    since_ms = now_ms - hours * 3_600_000
    pool = request.app.state.read_pool
    rows = await pool.fetch_all(
        """SELECT symbol,as_of_ms,classification,metrics_json,grid_preset_json
           FROM screener_grid_dca_history WHERE as_of_ms >= ?
           ORDER BY symbol,as_of_ms,id""",
        (since_ms - 3_600_000,),
    )
    max_gap = request.app.state.screener_snapshot_max_age_ms or 40 * 60_000
    episodes = await asyncio.to_thread(_compute_episodes, rows, now_ms=now_ms, since_ms=since_ms, max_gap=max_gap)
    limited = episodes[:limit]
    return {"hours": hours, "limit": limit, "observation": "screener_snapshot_close",
            "count": len(limited), "total_count": len(episodes),
            "observed_range_exits": sum(item["first_observed_range_exit_ms"] is not None for item in limited),
            "items": limited}


def _screener_item(row: dict[str, Any], *, age_ms: int = 0,
                   max_age_ms: int | None = None) -> dict[str, Any]:
    metrics = _json_object(row.get("metrics_json"))
    reject_reasons = _json_list(row.get("reject_reasons_json"))
    stale = (any(str(reason).startswith("STALE:") for reason in reject_reasons)
             or (row["classification"] != "DATA_INSUFFICIENT" and max_age_ms is not None and age_ms > max_age_ms))
    data_status = "STALE" if stale else (
        "INSUFFICIENT" if row["classification"] == "DATA_INSUFFICIENT" else "OK"
    )
    grid = _json_object_or_none(row.get("grid_preset_json")) if not stale else None
    if grid:
        try:
            lower, upper = Decimal(str(grid["grid_lower"])), Decimal(str(grid["grid_upper"]))
            levels = Decimal(str(grid["levels"]))
            if lower.is_finite() and upper.is_finite() and levels.is_finite() and upper > lower > 0 and levels > 0:
                grid["grid_interval_usdt"] = format((upper - lower) / levels, "f")
        except (KeyError, InvalidOperation):
            pass
    dca = _json_object_or_none(row.get("dca_preset_json")) if not stale else None
    if dca and "tp_pct" in dca:
        dca["tp_price_pct"] = dca["tp_pct"]
    try:
        binance_symbol = binance_usdm_symbol(row["symbol"])
    except ValueError:
        binance_symbol = row["symbol"]
    result = {
        "symbol": row["symbol"], "binance_symbol": binance_symbol, "classification": row["classification"],
        "direction": row.get("direction") or "NEUTRAL",
        "hours_in_regime": row["hours_in_regime"], "warning_flags": _json_list(row.get("warning_flags_json")),
        "reject_reasons": reject_reasons, "data_status": data_status,
        "as_of_ms": row["as_of_ms"], "age_ms": age_ms,
        "grid_preset": grid, "dca_preset": dca,
    }
    result.update(_public_metrics(metrics))
    return result


def _public_metrics(metrics: dict[str, Any]) -> dict[str, Any]:
    return {
        "phase": metrics.get("phase"),
        "natr": metrics.get("natr"), "er": metrics.get("er"), "adx": metrics.get("adx"),
        "range_pos_pct": metrics.get("range_pos_pct"),
        "oi_change_24h_pct": metrics.get("oi_change_24h_pct"),
        "oi_basis": metrics.get("oi_basis") or "legacy_notional",
        "funding_rate": metrics.get("bingx_funding_rate"),
        "volume_24h_usdt": metrics.get("volume_24h_usdt"),
        "spread_pct": metrics.get("spread_pct"),
        "grid_tier": metrics.get("grid_tier"),
        "size_mult": metrics.get("size_mult"),
        "pump_dump_tags": metrics.get("pump_dump_tags") or [],
    }


def _json_object(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    try:
        parsed = json.loads(value) if value else {}
    except (ValueError, TypeError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _json_object_or_none(value: Any) -> Optional[dict[str, Any]]:
    if not value:
        return None
    return _json_object(value)


def _json_list(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    try:
        parsed = json.loads(value) if value else []
    except (ValueError, TypeError):
        return []
    return parsed if isinstance(parsed, list) else []
