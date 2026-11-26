"""FastAPI routes for grid/DCA screener snapshots and manual-bot watchlist."""

from __future__ import annotations

import hmac
import json
import math
import time
from typing import Any, Literal, Optional

from fastapi import APIRouter, Header, HTTPException, Query, Request, status
from pydantic import BaseModel, Field

from screener.symbols import canonical_asset_key

router = APIRouter(prefix="/api/screener", tags=["grid-dca-screener"])
ALERT_COOLDOWN_MS = 4 * 60 * 60 * 1000
CLASSIFICATION_RANK = {
    "BOTH_READY": 0, "GRID_READY": 1, "DCA_READY": 2, "SKIP": 3, "DATA_INSUFFICIENT": 4,
}


class ManualBotRequest(BaseModel):
    symbol: str = Field(min_length=2, max_length=40)
    exchange: str = "bingx"
    bot_type: Literal["GRID", "DCA"]
    side: Literal["LONG", "SHORT", "NEUTRAL"] = "NEUTRAL"
    grid_lower: Optional[float] = None
    grid_upper: Optional[float] = None
    dca_entry: Optional[float] = None


@router.get("/grid-dca")
async def grid_dca(
    request: Request,
    mode: Literal["all", "grid", "dca"] = Query("all"),
) -> dict[str, Any]:
    rows = await request.app.state.read_pool.fetch_all(
        """SELECT symbol,as_of_ms,classification,warning_flags_json,reject_reasons_json,
                  metrics_json,grid_preset_json,dca_preset_json,hours_in_regime
           FROM screener_grid_dca_latest"""
    )
    items = [_screener_item(row) for row in rows]
    if mode == "grid":
        items = [item for item in items if item["classification"] in {"BOTH_READY", "GRID_READY"}]
    elif mode == "dca":
        items = [item for item in items if item["classification"] in {"BOTH_READY", "DCA_READY"}]
    items.sort(key=lambda item: (
        CLASSIFICATION_RANK.get(item["classification"], 99),
        item["er"] is None,
        item["er"] if item["er"] is not None else 0.0,
        item["symbol"],
    ))
    return {"mode": mode, "items": items, "count": len(items)}


@router.get("/watchlist")
async def watchlist(request: Request) -> dict[str, Any]:
    pool = request.app.state.read_pool
    bots = await pool.fetch_all("SELECT * FROM active_manual_bots WHERE active=1 ORDER BY bot_id")
    latest = await pool.fetch_all(
        "SELECT symbol,as_of_ms,classification,metrics_json FROM screener_grid_dca_latest"
    )
    by_asset = {}
    for row in latest:
        try:
            by_asset[str(row["symbol"]).upper()] = row
        except (AttributeError, TypeError):
            continue

    now_ms = int(time.time() * 1000)
    items = []
    for bot in bots:
        try:
            asset_key = canonical_asset_key(bot["symbol"])
        except ValueError:
            asset_key = ""
        snapshot = by_asset.get(asset_key)
        metrics = _json_object(snapshot.get("metrics_json")) if snapshot else {}
        last_alert_at = bot.get("last_alert_at_ms")
        alert_age = now_ms - int(last_alert_at) if last_alert_at is not None else None
        alert_active = (bot.get("active") == 1 and alert_age is not None
                        and 0 <= alert_age < ALERT_COOLDOWN_MS)
        items.append({
            "bot_id": bot["bot_id"], "symbol": bot["symbol"], "exchange": bot["exchange"],
            "bot_type": bot["bot_type"], "side": bot["side"], "active": bool(bot["active"]),
            "grid_lower": bot["grid_lower"], "grid_upper": bot["grid_upper"],
            "dca_entry": bot["dca_entry"], "status": "ALERT" if alert_active else "OK",
            "last_alert_code": bot.get("last_alert_code") if alert_active else None,
            "last_alert_at_ms": last_alert_at if alert_active else None,
            "classification": snapshot.get("classification") if snapshot else None,
            "as_of_ms": snapshot.get("as_of_ms") if snapshot else None,
            "metrics": _public_metrics(metrics) if snapshot else None,
        })
    return {"items": items, "count": len(items)}


@router.post("/watchlist", status_code=status.HTTP_200_OK)
async def add_watchlist_bot(
    request: Request,
    body: ManualBotRequest,
    x_screener_token: Optional[str] = Header(default=None, alias="X-Screener-Token"),
) -> dict[str, Any]:
    _require_write_token(request, x_screener_token)
    exchange = body.exchange.strip().lower()
    if exchange != "bingx":
        raise HTTPException(status_code=422, detail="Поддерживается только exchange='bingx'")
    try:
        symbol = f"{canonical_asset_key(body.symbol)}/USDT:USDT"
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="Ожидается USDT perpetual symbol") from exc
    if body.bot_type == "GRID":
        if (body.grid_lower is None or body.grid_upper is None
                or not math.isfinite(body.grid_lower) or not math.isfinite(body.grid_upper)
                or body.grid_lower <= 0 or body.grid_lower >= body.grid_upper):
            raise HTTPException(status_code=422, detail="Для GRID нужны 0 < grid_lower < grid_upper")
    elif (body.dca_entry is None or not math.isfinite(body.dca_entry) or body.dca_entry <= 0):
        raise HTTPException(status_code=422, detail="Для DCA требуется положительный dca_entry")
    try:
        bot_id = await request.app.state.repository.add_manual_bot(
            symbol=symbol, exchange="BingX", bot_type=body.bot_type, side=body.side,
            now_ms=int(time.time() * 1000), grid_lower=body.grid_lower,
            grid_upper=body.grid_upper, dca_entry=body.dca_entry,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return {"bot_id": bot_id, "symbol": symbol, "exchange": "bingx",
            "bot_type": body.bot_type, "side": body.side, "active": True}


@router.delete("/watchlist/{bot_id}")
async def remove_watchlist_bot(
    request: Request,
    bot_id: int,
    x_screener_token: Optional[str] = Header(default=None, alias="X-Screener-Token"),
) -> dict[str, Any]:
    _require_write_token(request, x_screener_token)
    existing = await request.app.state.repository.get_manual_bot(bot_id)
    if existing is None:
        raise HTTPException(status_code=404, detail="Бот не найден")
    await request.app.state.repository.update_manual_bot(
        bot_id, active=0, updated_at_ms=int(time.time() * 1000),
    )
    return {"bot_id": bot_id, "active": False}


def _require_write_token(request: Request, supplied: Optional[str]) -> None:
    expected = getattr(request.app.state, "screener_write_token", "")
    if (not expected or not supplied
            or not hmac.compare_digest(supplied.encode("utf-8"), expected.encode("utf-8"))):
        raise HTTPException(status_code=403, detail="Неверный или не настроенный X-Screener-Token")


def _screener_item(row: dict[str, Any]) -> dict[str, Any]:
    metrics = _json_object(row.get("metrics_json"))
    reject_reasons = _json_list(row.get("reject_reasons_json"))
    stale = any(str(reason).startswith("STALE:") for reason in reject_reasons)
    data_status = "STALE" if stale else (
        "INSUFFICIENT" if row["classification"] == "DATA_INSUFFICIENT" else "OK"
    )
    result = {
        "symbol": row["symbol"], "classification": row["classification"],
        "hours_in_regime": row["hours_in_regime"], "warning_flags": _json_list(row.get("warning_flags_json")),
        "reject_reasons": reject_reasons, "data_status": data_status,
        "as_of_ms": row["as_of_ms"],
        "grid_preset": _json_object_or_none(row.get("grid_preset_json")),
        "dca_preset": _json_object_or_none(row.get("dca_preset_json")),
    }
    result.update(_public_metrics(metrics))
    return result


def _public_metrics(metrics: dict[str, Any]) -> dict[str, Any]:
    return {
        "natr": metrics.get("natr"), "er": metrics.get("er"), "adx": metrics.get("adx"),
        "range_pos_pct": metrics.get("range_pos_pct"),
        "oi_change_24h_pct": metrics.get("oi_change_24h_pct"),
        "funding_rate": metrics.get("bingx_funding_rate"),
        "volume_24h_usdt": metrics.get("volume_24h_usdt"),
        "spread_pct": metrics.get("spread_pct"),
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
