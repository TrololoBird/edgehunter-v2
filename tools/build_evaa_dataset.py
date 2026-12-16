"""Collect comprehensive EVAAUSDT dataset (Binance Futures, Bybit Linear, local DB/Parquet)."""

from __future__ import annotations

import asyncio
import glob
import json
from pathlib import Path
import shutil
import sqlite3
from typing import Any
import zipfile

from tools.live_smoke import get_json

import aiohttp
import polars as pl

from tools.build_ibr67_dataset import (
    BYBIT_BASE,
    FAPI_BASE,
    _fetch_bybit_oi_5m,
    _fetch_futures_data_5m,
    _fetch_klines_paginated,
    _get_json,
    _iso,
    _klines_to_df,
)

EXPORT_DIR = Path("/opt/edgehunter-v2-live/exports/evaa_all_data")
ZIP_PATH = Path("/opt/edgehunter-v2-live/exports/evaa_all_data.zip")
DB_PATH = Path("/opt/edgehunter-v2-live/data/edgehunter_v2_clean.db")
PARQUET_DIR = Path("/opt/edgehunter-v2-live/data/parquet/EVAAUSDT")
SYMBOL = "EVAAUSDT"


def _bybit_open_ms_rows(batch, start_ms, end_ms, earliest):
    rows = []
    for k in batch:
        ts = int(k[0])
        earliest = min(earliest, ts)
        if start_ms <= ts <= end_ms:
            rows.append({
                "open_ms": ts,
                "open": float(k[1]),
                "high": float(k[2]),
                "low": float(k[3]),
                "close": float(k[4]),
                "base_volume": float(k[5]),
                "quote_volume": float(k[6]),
            })
    return earliest, rows


def _bybit_funding_time_ms_rows(batch, start_ms, end_ms, earliest):
    rows = []
    for r in batch:
        ts = int(r["fundingRateTimestamp"])
        earliest = min(earliest, ts)
        if start_ms <= ts <= end_ms:
            rows.append({
                "funding_time_ms": ts,
                "funding_rate": float(r["fundingRate"]),
            })
    return earliest, rows


async def _fetch_bybit_klines(
    session: aiohttp.ClientSession,
    interval: str,
    step_ms: int,
    start_ms: int,
    end_ms: int,
) -> pl.DataFrame:
    rows: list[dict[str, Any]] = []
    cur_end = end_ms
    for _ in range(30):
        params = {
            "category": "linear",
            "symbol": SYMBOL,
            "interval": interval,
            "start": start_ms,
            "end": cur_end,
            "limit": 1000,
        }
        data = await _get_json(session, f"{BYBIT_BASE}/v5/market/kline", params)
        batch = (data.get("result") or {}).get("list") or []
        if not batch:
            break
        earliest, current_rows = _bybit_open_ms_rows(batch, start_ms, end_ms, cur_end)
        rows.extend(current_rows)
        if earliest <= start_ms or len(batch) < 1000:
            break
        cur_end = earliest - step_ms
        await asyncio.sleep(0.05)
    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(rows).sort("open_ms").unique(subset=["open_ms"], keep="last")


async def _fetch_bybit_funding(
    session: aiohttp.ClientSession, start_ms: int, end_ms: int,
) -> pl.DataFrame:
    rows: list[dict[str, Any]] = []
    cur_end = end_ms
    for _ in range(10):
        params = {
            "category": "linear",
            "symbol": SYMBOL,
            "startTime": start_ms,
            "endTime": cur_end,
            "limit": 200,
        }
        data = await _get_json(session, f"{BYBIT_BASE}/v5/market/funding/history", params)
        batch = (data.get("result") or {}).get("list") or []
        if not batch:
            break
        earliest, current_rows = _bybit_funding_time_ms_rows(batch, start_ms, end_ms, cur_end)
        rows.extend(current_rows)
        if earliest <= start_ms or len(batch) < 200:
            break
        cur_end = earliest - 1
        await asyncio.sleep(0.05)
    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(rows).sort("funding_time_ms").unique(subset=["funding_time_ms"], keep="last")


def _export_local_sqlite(out_dir: Path) -> dict[str, int]:
    counts: dict[str, int] = {}
    conn = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        meta = [dict(r) for r in conn.execute("SELECT * FROM assets_meta WHERE symbol = ?", (SYMBOL,)).fetchall()]
        (out_dir / "edgehunter_assets_meta.json").write_text(
            json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8",
        )
        counts["assets_meta"] = len(meta)

        for tbl in ("zones", "anomalies", "signals", "minute_impulses", "pump_dump_signals"):
            rows = [dict(r) for r in conn.execute(f"SELECT * FROM {tbl} WHERE symbol = ?", (SYMBOL,)).fetchall()]  # nosec B608 # Relation comes from the fixed export tuple; symbol is bound.
            counts[tbl] = len(rows)
            if rows:
                pl.DataFrame(rows, infer_schema_length=None).write_parquet(
                    out_dir / f"edgehunter_{tbl}.parquet", compression="zstd",
                )
    finally:
        conn.close()
    return counts


def _export_local_liquidations(out_dir: Path) -> int:
    files = sorted(glob.glob(str(PARQUET_DIR / "liquidations" / "*.parquet")))
    if not files:
        return 0
    df = pl.concat([pl.read_parquet(f) for f in files], how="vertical_relaxed").sort("ts_ms")
    df.write_parquet(out_dir / "edgehunter_liquidations.parquet", compression="zstd")
    return df.height


def _fetch_live_api(out_dir: Path) -> dict[str, bool]:
    res: dict[str, bool] = {}
    for name in ("coin", "liquidations"):
        try:
            response = get_json(f"/api/{name}?symbol={SYMBOL}")
            if response["http_status"] != 200:
                res[name] = False
                continue
            data = json.dumps(response["body"], ensure_ascii=False, allow_nan=False)
            (out_dir / f"edgehunter_live_{name}.json").write_text(data, encoding="utf-8")
            res[name] = True
        except Exception:
            res[name] = False
    return res


async def _export_binance_oi(session, summary, start_28d, now_ms):
    # 2. Binance OI 5m (28d)
    oi_rows = await _fetch_futures_data_5m(session, "/futures/data/openInterestHist", SYMBOL, start_28d, now_ms)
    oi_df = pl.DataFrame([
        {
            "ts_ms": int(r["timestamp"]),
            "sum_open_interest_contracts": float(r["sumOpenInterest"]),
            "sum_open_interest_usd": float(r["sumOpenInterestValue"]),
        }
        for r in oi_rows
    ]).sort("ts_ms").unique(subset=["ts_ms"], keep="last") if oi_rows else pl.DataFrame()
    if not oi_df.is_empty():
        oi_df.write_parquet(EXPORT_DIR / "binance_oi_5m.parquet", compression="zstd")
        summary["files"]["binance_oi_5m.parquet"] = {"rows": oi_df.height, "min_ms": oi_df["ts_ms"].min(), "max_ms": oi_df["ts_ms"].max()}


async def _export_binance_lsr(session, summary, start_28d, now_ms):
    # 3. Binance LSR & Taker 5m (28d)
    lsr_map: dict[int, dict[str, Any]] = {}
    for endpoint, kind in (
        ("/futures/data/topLongShortAccountRatio", "top_acc"),
        ("/futures/data/topLongShortPositionRatio", "top_pos"),
        ("/futures/data/globalLongShortAccountRatio", "glob"),
        ("/futures/data/takerlongshortRatio", "taker"),
    ):
        batch = await _fetch_futures_data_5m(session, endpoint, SYMBOL, start_28d, now_ms)
        for r in batch:
            ts = int(r["timestamp"])
            rec = lsr_map.setdefault(ts, {"ts_ms": ts})
            if kind == "top_acc":
                rec["top_trader_ls_accounts"] = float(r["longShortRatio"])
            elif kind == "top_pos":
                rec["top_trader_ls_positions"] = float(r["longShortRatio"])
            elif kind == "glob":
                rec["global_ls_ratio"] = float(r["longShortRatio"])
                rec["long_account_pct"] = float(r["longAccount"])
                rec["short_account_pct"] = float(r["shortAccount"])
            elif kind == "taker":
                rec["taker_buy_sell_ratio"] = float(r["buySellRatio"])
                rec["taker_buy_vol"] = float(r["buyVol"])
                rec["taker_sell_vol"] = float(r["sellVol"])
    if lsr_map:
        lsr_df = pl.DataFrame([lsr_map[k] for k in sorted(lsr_map)])
        lsr_df.write_parquet(EXPORT_DIR / "binance_lsr_5m.parquet", compression="zstd")
        summary["files"]["binance_lsr_5m.parquet"] = {"rows": lsr_df.height, "min_ms": lsr_df["ts_ms"].min(), "max_ms": lsr_df["ts_ms"].max()}


async def _export_binance_mark(session, summary, start_28d, now_ms):
    # 4. Binance Mark/Index 5m (28d)
    mark_rows = await _fetch_klines_paginated(
        session, f"{FAPI_BASE}/fapi/v1/markPriceKlines", "symbol", SYMBOL, "5m", start_28d, now_ms, 300_000,
    )
    idx_rows = await _fetch_klines_paginated(
        session, f"{FAPI_BASE}/fapi/v1/indexPriceKlines", "pair", SYMBOL, "5m", start_28d, now_ms, 300_000,
    )
    mark_map = {int(k[0]): float(k[4]) for k in mark_rows}
    idx_map = {int(k[0]): float(k[4]) for k in idx_rows}
    all_mi = sorted(set(mark_map) | set(idx_map))
    if all_mi:
        mi_df = pl.DataFrame([
            {
                "ts_ms": ts,
                "mark_price": mark_map.get(ts),
                "index_price": idx_map.get(ts),
                "basis_pct": ((mark_map[ts] / idx_map[ts] - 1.0) * 100.0) if (mark_map.get(ts) and idx_map.get(ts)) else None,
            }
            for ts in all_mi
        ])
        mi_df.write_parquet(EXPORT_DIR / "binance_mark_index_5m.parquet", compression="zstd")
        summary["files"]["binance_mark_index_5m.parquet"] = {"rows": mi_df.height}


async def _export_binance_funding(session, summary, start_28d, now_ms, f_interval):
    # 5. Binance Funding (28d)
    f_hist = await _get_json(
        session, f"{FAPI_BASE}/fapi/v1/fundingRate",
        {"symbol": SYMBOL, "startTime": start_28d, "endTime": now_ms, "limit": 1000},
    )
    if f_hist:
        f_df = pl.DataFrame([
            {
                "funding_time_ms": int(r["fundingTime"]),
                "funding_rate": float(r["fundingRate"]),
                "funding_interval_hours": f_interval,
                "mark_price": float(r["markPrice"]) if r.get("markPrice") else None,
            }
            for r in f_hist
        ]).sort("funding_time_ms")
        f_df.write_parquet(EXPORT_DIR / "binance_funding.parquet", compression="zstd")
        summary["files"]["binance_funding.parquet"] = {"rows": f_df.height}


async def _export_bybit(session, summary, start_28d, now_ms, start_7d):
    # 6. Bybit Linear (klines, OI, funding)
    for tf_b, step_b, s_b, fname_b in (
        ("5", 300_000, start_7d, "bybit_futures_5m.parquet"),
        ("60", 3_600_000, start_28d, "bybit_futures_1h.parquet"),
    ):
        bdf = await _fetch_bybit_klines(session, tf_b, step_b, s_b, now_ms)
        if not bdf.is_empty():
            bdf.write_parquet(EXPORT_DIR / fname_b, compression="zstd")
            summary["files"][fname_b] = {"rows": bdf.height}

    boi = await _fetch_bybit_oi_5m(session, SYMBOL, start_7d, now_ms)
    if not boi.is_empty():
        boi.write_parquet(EXPORT_DIR / "bybit_oi_5m.parquet", compression="zstd")
        summary["files"]["bybit_oi_5m.parquet"] = {"rows": boi.height}

    bfund = await _fetch_bybit_funding(session, start_28d, now_ms)
    if not bfund.is_empty():
        bfund.write_parquet(EXPORT_DIR / "bybit_funding.parquet", compression="zstd")
        summary["files"]["bybit_funding.parquet"] = {"rows": bfund.height}


async def main() -> None:
    if EXPORT_DIR.exists():
        shutil.rmtree(EXPORT_DIR)
    EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    ZIP_PATH.parent.mkdir(parents=True, exist_ok=True)

    summary: dict[str, Any] = {"symbol": SYMBOL, "files": {}}

    async with aiohttp.ClientSession() as session:
        now_ms = int((await _get_json(session, f"{FAPI_BASE}/fapi/v1/time"))["serverTime"])
        start_7d = now_ms - 7 * 86_400_000
        start_28d = now_ms - 28 * 86_400_000
        start_180d = now_ms - 180 * 86_400_000

        funding_info = await _get_json(session, f"{FAPI_BASE}/fapi/v1/fundingInfo")
        interval_map = {r["symbol"]: int(r["fundingIntervalHours"]) for r in funding_info if "symbol" in r}
        f_interval = interval_map.get(SYMBOL, 8)

        ticker_24h = await _get_json(session, f"{FAPI_BASE}/fapi/v1/ticker/24hr", {"symbol": SYMBOL})
        summary["generated_at_utc"] = _iso(now_ms)
        summary["binance_24h"] = ticker_24h
        summary["funding_interval_hours"] = f_interval
        summary["has_binance_spot"] = False

        # 1. Binance Futures klines
        for tf, step, s_ms in (
            ("1m", 60_000, start_7d),
            ("5m", 300_000, start_28d),
            ("15m", 900_000, start_28d),
            ("1h", 3_600_000, start_28d),
            ("4h", 14_400_000, start_180d),
            ("1d", 86_400_000, start_180d),
        ):
            rows = await _fetch_klines_paginated(
                session, f"{FAPI_BASE}/fapi/v1/klines", "symbol", SYMBOL, tf, s_ms, now_ms, step,
            )
            df = _klines_to_df(rows, include_taker=True)
            fname = f"binance_futures_{tf}.parquet"
            df.write_parquet(EXPORT_DIR / fname, compression="zstd")
            summary["files"][fname] = {"rows": df.height, "min_ms": df["open_ms"].min(), "max_ms": df["open_ms"].max()}

        await _export_binance_oi(session, summary, start_28d, now_ms)

        await _export_binance_lsr(session, summary, start_28d, now_ms)

        await _export_binance_mark(session, summary, start_28d, now_ms)

        await _export_binance_funding(session, summary, start_28d, now_ms, f_interval)

        await _export_bybit(session, summary, start_28d, now_ms, start_7d)

    summary["sqlite_counts"] = _export_local_sqlite(EXPORT_DIR)
    summary["liquidations_rows"] = _export_local_liquidations(EXPORT_DIR)
    summary["live_api"] = _fetch_live_api(EXPORT_DIR)

    (EXPORT_DIR / "manifest.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    (EXPORT_DIR / "README.md").write_text(
        "# EVAAUSDT Full Dataset\n\n"
        "Содержит полную рыночную историю и локальную аналитику EdgeHunter v2 по `EVAAUSDT` (`PERP-ONLY` на Binance, плюс Bybit Linear):\n"
        "- `binance_futures_{1m,5m,15m,1h,4h,1d}.parquet` (`1m`: 7д, `5m/15m/1h`: 28д, `4h/1d`: 180д)\n"
        "- `binance_oi_5m.parquet`, `binance_lsr_5m.parquet`, `binance_mark_index_5m.parquet`, `binance_funding.parquet` (28д)\n"
        "- `bybit_futures_{5m,1h}.parquet`, `bybit_oi_5m.parquet`, `bybit_funding.parquet`\n"
        "- `edgehunter_{zones,anomalies,signals,minute_impulses,liquidations}.parquet` и `edgehunter_live_{coin,liquidations}.json`\n",
        encoding="utf-8",
    )

    with zipfile.ZipFile(ZIP_PATH, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
        for path in sorted(EXPORT_DIR.rglob("*")):
            if path.is_file():
                zf.write(path, path.relative_to(EXPORT_DIR))
    shutil.rmtree(EXPORT_DIR)
    size_mb = ZIP_PATH.stat().st_size / (1024 * 1024)
    print(f"DONE: {ZIP_PATH} ({size_mb:.2f} MB), files={len(summary['files'])}")


if __name__ == "__main__":
    asyncio.run(main())
