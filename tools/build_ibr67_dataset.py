"""Build compact multi-market IBR-67 calibration & stress-test dataset (<20 MB ZIP)."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from datetime import datetime, timezone
import glob
import json
from pathlib import Path
import shutil
from typing import Any
import zipfile

import aiohttp
import polars as pl

FAPI_BASE = "https://fapi.binance.com"
SPOT_BASE = "https://api.binance.com"
BYBIT_BASE = "https://api.bybit.com"
EXPORT_ROOT = Path("/opt/edgehunter-v2-live/exports/ibr67_dataset")
ZIP_PATH = Path("/opt/edgehunter-v2-live/exports/ibr67_dataset.zip")
PARQUET_DIR = Path("/opt/edgehunter-v2-live/data/parquet")

WINDOW_HOURS = 84
WINDOW_MS = WINDOW_HOURS * 3_600_000


@dataclass(frozen=True)
class CaseSpec:
    case_id: str
    symbol_futures: str
    symbol_spot: str
    exchange: str
    archetype: str
    window_start_ms: int
    window_end_ms: int
    event_start_ms: int
    spot_multiplier: int = 1
    notes: str = ""


def _iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


async def _get_json(session: aiohttp.ClientSession, url: str, params: dict[str, Any] | None = None) -> Any:
    for attempt in range(5):
        async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=20)) as resp:
            if resp.status == 429:
                await asyncio.sleep(2.0 * (attempt + 1))
                continue
            if resp.status >= 400:
                text = await resp.text()
                raise RuntimeError(f"HTTP {resp.status} for {url}: {text[:200]}")
            return await resp.json()
    raise RuntimeError(f"Rate limited on {url}")


async def _fetch_klines_paginated(
    session: aiohttp.ClientSession,
    url: str,
    symbol_param: str,
    symbol: str,
    interval: str,
    start_ms: int,
    end_ms: int,
    step_ms: int,
) -> list[list[Any]]:
    rows: list[list[Any]] = []
    cur = start_ms
    while cur <= end_ms:
        params = {
            symbol_param: symbol,
            "interval": interval,
            "startTime": cur,
            "endTime": end_ms,
            "limit": 1000,
        }
        batch = await _get_json(session, url, params)
        if not batch:
            break
        rows.extend(batch)
        last_open = int(batch[-1][0])
        if last_open <= cur or len(batch) < 1000:
            break
        cur = last_open + step_ms
        await asyncio.sleep(0.05)
    cutoff_ms = min(end_ms + 1, time.time_ns() // 1_000_000)
    # Keep complete, grid-aligned bars in the requested interval.
    dedup: dict[int, list[Any]] = {}
    for row in rows:
        ts = int(row[0])
        if start_ms <= ts and ts % step_ms == 0 and int(row[6]) < cutoff_ms:
            dedup[ts] = row
    stamps = sorted(dedup)
    if any(right - left != step_ms for left, right in zip(stamps, stamps[1:])):
        raise ValueError(f"Discontinuous {interval} candles for {symbol}")
    return [dedup[k] for k in stamps]


def _klines_to_df(rows: list[list[Any]], *, include_taker: bool = True) -> pl.DataFrame:
    if not rows:
        return pl.DataFrame()
    records = []
    for k in rows:
        qv = float(k[7])
        tbq = float(k[10])
        rec: dict[str, Any] = {
            "open_ms": int(k[0]),
            "close_ms": int(k[6]),
            "open": float(k[1]),
            "high": float(k[2]),
            "low": float(k[3]),
            "close": float(k[4]),
            "base_volume": float(k[5]),
            "quote_volume": qv,
            "trade_count": int(k[8]),
        }
        if include_taker:
            rec["taker_buy_base"] = float(k[9])
            rec["taker_buy_quote"] = tbq
            rec["taker_quote_delta"] = 2.0 * tbq - qv
        records.append(rec)
    return pl.DataFrame(records).sort("open_ms").unique(subset=["open_ms"], keep="last")


async def _fetch_futures_data_5m(
    session: aiohttp.ClientSession,
    endpoint: str,
    symbol: str,
    start_ms: int,
    end_ms: int,
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    cur = start_ms
    while cur <= end_ms:
        chunk_end = min(end_ms, cur + 499 * 300_000)
        params = {"symbol": symbol, "period": "5m", "startTime": cur, "endTime": chunk_end, "limit": 500}
        try:
            batch = await _get_json(session, f"{FAPI_BASE}{endpoint}", params)
        except Exception:
            break
        if batch:
            out.extend(batch)
        cur = chunk_end + 300_000
        await asyncio.sleep(0.08)
    dedup = {int(r["timestamp"]): r for r in out if start_ms <= int(r["timestamp"]) <= end_ms}
    return [dedup[k] for k in sorted(dedup)]


async def _fetch_bybit_oi_5m(
    session: aiohttp.ClientSession,
    symbol: str,
    start_ms: int,
    end_ms: int,
) -> pl.DataFrame:
    rows: list[dict[str, Any]] = []
    cursor = None
    for _ in range(10):
        params: dict[str, Any] = {
            "category": "linear",
            "symbol": symbol,
            "intervalTime": "5min",
            "startTime": start_ms,
            "endTime": end_ms,
            "limit": 200,
        }
        if cursor:
            params["cursor"] = cursor
        data = await _get_json(session, f"{BYBIT_BASE}/v5/market/open-interest", params)
        res = data.get("result") or {}
        batch = res.get("list") or []
        if not batch:
            break
        for item in batch:
            ts = int(item["timestamp"])
            if start_ms <= ts <= end_ms:
                rows.append({"ts_ms": ts, "bybit_oi_contracts": float(item["openInterest"])})
        cursor = res.get("nextPageCursor")
        if not cursor:
            break
        await asyncio.sleep(0.05)
    if not rows:
        return pl.DataFrame()
    return pl.DataFrame(rows).sort("ts_ms").unique(subset=["ts_ms"], keep="last")


def _load_local_liquidations(symbol: str, start_ms: int, end_ms: int) -> list[dict[str, Any]]:
    pattern = str(PARQUET_DIR / symbol / "liquidations" / "*.parquet")
    files = sorted(glob.glob(pattern))
    if not files:
        return []
    out: list[dict[str, Any]] = []
    for f in files:
        try:
            df = pl.read_parquet(f).filter((pl.col("ts_ms") >= start_ms) & (pl.col("ts_ms") <= end_ms))
            for row in df.iter_rows(named=True):
                out.append({
                    "ts_ms": int(row["ts_ms"]),
                    "venue": str(row.get("venue", "binance")),
                    "side": str(row.get("side", "")),
                    "price": float(row["price"]),
                    "notional_usd": float(row["notional_usd"]),
                })
        except Exception as exc:
            raise ValueError(f"Cannot build a complete liquidation dataset from {f}") from exc
    return sorted(out, key=lambda x: x["ts_ms"])


async def _find_chop_case(session: aiohttp.ClientSession, now_ms: int) -> CaseSpec:
    """Find a clean 84h wide-range chop case on a liquid altcoin (e.g. XRPUSDT / DOGEUSDT / AVAXUSDT)."""
    start_scan = now_ms - 25 * 86_400_000
    best: tuple[float, str, int, int] | None = None
    for sym in ("XRPUSDT", "DOGEUSDT", "AVAXUSDT", "LINKUSDT", "SUIUSDT"):
        kl = await _get_json(
            session,
            f"{FAPI_BASE}/fapi/v1/klines",
            {"symbol": sym, "interval": "1h", "startTime": start_scan, "endTime": now_ms, "limit": 700},
        )
        closes = [float(k[4]) for k in kl]
        highs = [float(k[2]) for k in kl]
        lows = [float(k[3]) for k in kl]
        times = [int(k[0]) for k in kl]
        for i in range(0, len(kl) - WINDOW_HOURS, 6):
            w_h, w_l, w_c = highs[i : i + WINDOW_HOURS], lows[i : i + WINDOW_HOURS], closes[i : i + WINDOW_HOURS]
            rng = (max(w_h) - min(w_l)) / min(w_l)
            net = abs(w_c[-1] / w_c[0] - 1.0)
            if 0.08 <= rng <= 0.22 and net < 0.025:
                score = rng - net
                if best is None or score > best[0]:
                    best = (score, sym, times[i], times[i + WINDOW_HOURS - 1])
    if best is None:
        raise ValueError("No Binance window met the wide-chop case criteria")
    _, sym, w_start, w_end = best
    return CaseSpec(
        "CASE_07", sym, sym, "binance", "wide_chop_fakeouts",
        w_start, w_end + 3_599_999, w_start + 36 * 3_600_000, 1,
        "Боковик с выносами границ и возвратами в диапазон",
    )


async def build() -> None:
    if EXPORT_ROOT.exists():
        shutil.rmtree(EXPORT_ROOT)
    EXPORT_ROOT.mkdir(parents=True, exist_ok=True)
    ZIP_PATH.parent.mkdir(parents=True, exist_ok=True)

    async with aiohttp.ClientSession() as session:
        server_time = await _get_json(session, f"{FAPI_BASE}/fapi/v1/time")
        now_ms = int(server_time["serverTime"])

        funding_info = await _get_json(session, f"{FAPI_BASE}/fapi/v1/fundingInfo")
        interval_map = {r["symbol"]: int(r["fundingIntervalHours"]) for r in funding_info if "symbol" in r}

        chop_case = await _find_chop_case(session, now_ms)

        # Align end times to last closed 1h bar
        def _win(start_h_ms: int, end_h_ms: int, event_h_ms: int) -> tuple[int, int, int]:
            return start_h_ms, end_h_ms + 3_599_999, event_h_ms

        cases = [
            CaseSpec("CASE_01", "PORTALUSDT", "PORTALUSDT", "binance", "multi_wave_pump",
                     *_win(1795525200000, 1795824000000, 1795654800000), 1,
                     "Многоволновой памп +277% после базы"),
            CaseSpec("CASE_02", "MMTUSDT", "MMTUSDT", "binance", "multi_wave_pump",
                     *_win(1794708000000, 1795006800000, 1794837600000), 1,
                     "Многоволновой памп +160% с удержанием и консолидацией"),
            CaseSpec("CASE_03", "INITUSDT", "INITUSDT", "binance", "v_shape_scam_pump",
                     *_win(1795507200000, 1795806000000, 1795712400000), 1,
                     "V-образный импульс +73.9% и быстрый слив к базе"),
            CaseSpec("CASE_04", "KAVAUSDT", "KAVAUSDT", "binance", "slow_bleed_dump",
                     *_win(1794405600000, 1794704400000, 1794535200000), 1,
                     "Затяжной Slow Bleed дамп -61.8% после узкой базы"),
            CaseSpec("CASE_05", "CFGUSDT", "CFGUSDT", "binance", "slow_bleed_dump",
                     *_win(1794880800000, 1795179600000, 1795010400000), 1,
                     "Скрытая дистрибуция и ступенчатый слив -22.6%"),
            CaseSpec("CASE_06", "SOLUSDT", "SOLUSDT", "binance", "large_cap_smooth_trend",
                     *_win(1795485600000, 1795784400000, 1795615200000), 1,
                     "Плавный направленный рост крупной монеты (+7.6%)"),
            chop_case,
            CaseSpec("CASE_08", "1000PEPEUSDT", "PEPEUSDT", "binance+bybit", "multiplier_contract",
                     *_win(1795525200000, 1795824000000, 1795654800000), 1000,
                     "1000x контракт Binance Futures vs Spot PEPEUSDT + Bybit OI"),
        ]

        manifest_cases: list[dict[str, Any]] = []
        tfs = (("1m", 60_000), ("5m", 300_000), ("15m", 900_000), ("1h", 3_600_000))

        for spec in cases:
            cdir = EXPORT_ROOT / "cases" / f"{spec.case_id}_{spec.symbol_futures}"
            cdir.mkdir(parents=True, exist_ok=True)
            print(f"Downloading {spec.case_id} {spec.symbol_futures} ({spec.archetype})...")

            gap_notes: list[str] = []
            # 1. Futures & Spot candles
            for tf, step in tfs:
                f_rows = await _fetch_klines_paginated(
                    session, f"{FAPI_BASE}/fapi/v1/klines", "symbol",
                    spec.symbol_futures, tf, spec.window_start_ms, spec.window_end_ms, step,
                )
                s_rows = await _fetch_klines_paginated(
                    session, f"{SPOT_BASE}/api/v3/klines", "symbol",
                    spec.symbol_spot, tf, spec.window_start_ms, spec.window_end_ms, step,
                )
                f_df = _klines_to_df(f_rows, include_taker=True)
                s_df = _klines_to_df(s_rows, include_taker=True)
                f_df.write_parquet(cdir / f"futures_{tf}.parquet", compression="zstd")
                s_df.write_parquet(cdir / f"spot_{tf}.parquet", compression="zstd")
                if tf == "1m":
                    expected = (spec.window_end_ms - spec.window_start_ms + 1) // 60_000
                    if f_df.height < expected:
                        gap_notes.append(f"futures_1m={f_df.height}/{expected}")
                    if s_df.height < expected:
                        gap_notes.append(f"spot_1m={s_df.height}/{expected}")

            # 2. OI 5m
            oi_rows = await _fetch_futures_data_5m(
                session, "/futures/data/openInterestHist",
                spec.symbol_futures, spec.window_start_ms, spec.window_end_ms,
            )
            oi_df = pl.DataFrame([
                {
                    "ts_ms": int(r["timestamp"]),
                    "sum_open_interest_contracts": float(r["sumOpenInterest"]),
                    "sum_open_interest_usd": float(r["sumOpenInterestValue"]),
                }
                for r in oi_rows
            ]) if oi_rows else pl.DataFrame()
            if spec.case_id == "CASE_08":
                bybit_df = await _fetch_bybit_oi_5m(
                    session, spec.symbol_futures, spec.window_start_ms, spec.window_end_ms,
                )
                if not bybit_df.is_empty() and not oi_df.is_empty():
                    oi_df = oi_df.join(bybit_df, on="ts_ms", how="left")
            if not oi_df.is_empty():
                oi_df.sort("ts_ms").unique(subset=["ts_ms"], keep="last").write_parquet(
                    cdir / "oi_5m.parquet", compression="zstd",
                )

            # 3. LSR & Taker Long/Short 5m
            top_acc = await _fetch_futures_data_5m(
                session, "/futures/data/topLongShortAccountRatio",
                spec.symbol_futures, spec.window_start_ms, spec.window_end_ms,
            )
            top_pos = await _fetch_futures_data_5m(
                session, "/futures/data/topLongShortPositionRatio",
                spec.symbol_futures, spec.window_start_ms, spec.window_end_ms,
            )
            glob_ls = await _fetch_futures_data_5m(
                session, "/futures/data/globalLongShortAccountRatio",
                spec.symbol_futures, spec.window_start_ms, spec.window_end_ms,
            )
            taker_ls = await _fetch_futures_data_5m(
                session, "/futures/data/takerlongshortRatio",
                spec.symbol_futures, spec.window_start_ms, spec.window_end_ms,
            )
            lsr_map: dict[int, dict[str, Any]] = {}
            for r in top_acc:
                ts = int(r["timestamp"])
                lsr_map.setdefault(ts, {"ts_ms": ts})["top_trader_ls_accounts"] = float(r["longShortRatio"])
            for r in top_pos:
                ts = int(r["timestamp"])
                lsr_map.setdefault(ts, {"ts_ms": ts})["top_trader_ls_positions"] = float(r["longShortRatio"])
            for r in glob_ls:
                ts = int(r["timestamp"])
                rec = lsr_map.setdefault(ts, {"ts_ms": ts})
                rec["global_ls_ratio"] = float(r["longShortRatio"])
                rec["long_account_pct"] = float(r["longAccount"])
                rec["short_account_pct"] = float(r["shortAccount"])
            for r in taker_ls:
                ts = int(r["timestamp"])
                rec = lsr_map.setdefault(ts, {"ts_ms": ts})
                rec["taker_buy_sell_ratio"] = float(r["buySellRatio"])
                rec["taker_buy_vol"] = float(r["buyVol"])
                rec["taker_sell_vol"] = float(r["sellVol"])
            if lsr_map:
                pl.DataFrame([lsr_map[k] for k in sorted(lsr_map)]).write_parquet(
                    cdir / "lsr_5m.parquet", compression="zstd",
                )

            # 4. Mark / Index 5m
            mark_rows = await _fetch_klines_paginated(
                session, f"{FAPI_BASE}/fapi/v1/markPriceKlines", "symbol",
                spec.symbol_futures, "5m", spec.window_start_ms, spec.window_end_ms, 300_000,
            )
            idx_rows = await _fetch_klines_paginated(
                session, f"{FAPI_BASE}/fapi/v1/indexPriceKlines", "pair",
                spec.symbol_futures, "5m", spec.window_start_ms, spec.window_end_ms, 300_000,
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
                        "basis_pct": ((mark_map[ts] / idx_map[ts] - 1.0) * 100.0)
                        if (mark_map.get(ts) and idx_map.get(ts)) else None,
                    }
                    for ts in all_mi
                ])
                mi_df.write_parquet(cdir / "mark_index_5m.parquet", compression="zstd")

            # 5. Funding rate history
            f_hist = await _get_json(
                session, f"{FAPI_BASE}/fapi/v1/fundingRate",
                {"symbol": spec.symbol_futures, "startTime": spec.window_start_ms, "endTime": spec.window_end_ms, "limit": 1000},
            )
            f_interval = interval_map.get(spec.symbol_futures, 8)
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
                f_df.write_parquet(cdir / "funding.parquet", compression="zstd")

            # 6. Local liquidations if available
            liqs = _load_local_liquidations(spec.symbol_futures, spec.window_start_ms, spec.window_end_ms)
            if liqs:
                (cdir / "liquidations.json").write_text(json.dumps(liqs, ensure_ascii=False))

            manifest_cases.append({
                "case_id": spec.case_id,
                "symbol_futures": spec.symbol_futures,
                "symbol_spot": spec.symbol_spot,
                "exchange": spec.exchange,
                "archetype": spec.archetype,
                "window_start_utc": _iso(spec.window_start_ms),
                "window_end_utc": _iso(spec.window_end_ms),
                "event_start_utc": _iso(spec.event_start_ms),
                "window_start_ms": spec.window_start_ms,
                "window_end_ms": spec.window_end_ms,
                "event_start_ms": spec.event_start_ms,
                "funding_interval_h": f_interval,
                "spot_multiplier": spec.spot_multiplier,
                "oi_unit": "base_and_usd",
                "has_spot": True,
                "has_oi": not oi_df.is_empty(),
                "has_liquidations": bool(liqs),
                "data_gaps_notes": ", ".join(gap_notes) if gap_notes else "none",
                "notes": spec.notes,
            })

        manifest = {
            "dataset": "IBR-67 Microstructure Calibration & Stress-Test Dataset",
            "generated_at_utc": _iso(now_ms),
            "format": "parquet (zstd)",
            "window_hours": WINDOW_HOURS,
            "cases": manifest_cases,
        }
        (EXPORT_ROOT / "manifest.json").write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8",
        )

        readme = """# IBR-67 Multi-Market Calibration & Stress-Test Dataset

## Состав архива
- `manifest.json` — метаданные по всем 8 кейсам (`case_id`, `archetype`, UTC-границы, `funding_interval_h`, `spot_multiplier`, `data_gaps_notes`).
- `cases/<CASE_ID>_<SYMBOL>/`:
  - `futures_{1m,5m,15m,1h}.parquet` — закрытые фьючерсные свечи Binance USD-M (`open_ms`, `close_ms`, OHLCV, `quote_volume`, `trade_count`, `taker_buy_base`, `taker_buy_quote`, `taker_quote_delta`).
  - `spot_{1m,5m,15m,1h}.parquet` — закрытые спотовые свечи Binance Spot с аналогичной схемой.
  - `oi_5m.parquet` — открытый интерес каждые 5 минут (`sum_open_interest_contracts`, `sum_open_interest_usd`; для `CASE_08` также `bybit_oi_contracts`).
  - `lsr_5m.parquet` — `top_trader_ls_accounts`, `top_trader_ls_positions`, `global_ls_ratio`, `long_account_pct`, `short_account_pct`, `taker_buy_sell_ratio`, `taker_buy_vol`, `taker_sell_vol`.
  - `mark_index_5m.parquet` — `mark_price`, `index_price`, `basis_pct`.
  - `funding.parquet` — история фандинга (`funding_time_ms`, `funding_rate`, `funding_interval_hours`, `mark_price`).
  - `liquidations.json` — события ликвидаций в окне (при наличии в локальной базе).
"""
        (EXPORT_ROOT / "README.md").write_text(readme, encoding="utf-8")

        with zipfile.ZipFile(ZIP_PATH, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
            for path in sorted(EXPORT_ROOT.rglob("*")):
                if path.is_file():
                    zf.write(path, path.relative_to(EXPORT_ROOT))

        size_mb = ZIP_PATH.stat().st_size / (1024 * 1024)
        print(f"DONE: {ZIP_PATH} ({size_mb:.2f} MB)")


if __name__ == "__main__":
    asyncio.run(build())
