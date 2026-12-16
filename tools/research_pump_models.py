#!/usr/bin/env python3
"""Offline read-only research & backtest of SS-IGN-LONG, BSE-SHORT, and PF-WASH-LONG on Parquet."""

from __future__ import annotations

import math
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from statistics import fmean
from typing import Any

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from storage.parquet_recorder import partition_lock  # noqa: E402

PARQUET_ROOT = Path("data/parquet")
MS_1M = 60_000
MS_5M = 300_000
MS_15M = 900_000
MS_1H = 3_600_000
MS_4H = 14_400_000
MS_DAY = 86_400_000

COST_1X = 0.0035  # 10 bps round-trip fees + 25 bps slippage = 35 bps
COST_2X = 0.0070  # 2x stress test = 70 bps


@dataclass(frozen=True)
class TradeResult:
    model: str
    variant: str
    symbol: str
    entry_ts: int
    exit_ts: int
    side: str  # "LONG" | "SHORT"
    entry_px: float
    sl_px: float
    risk_pct: float
    r_gross: float
    r_1x: float
    r_2x: float
    exit_reason: str
    used_1m: bool


def _read_parquet_dir(subdir: Path) -> pl.DataFrame:
    if not subdir.is_dir():
        return pl.DataFrame()
    frames: list[pl.DataFrame] = []
    # Closed date folders (<= today) may hold day.parquet or stage-*.parquet
    for day_dir in sorted(p for p in subdir.iterdir() if p.is_dir()):
        day_file = day_dir / "day.parquet"
        stage_files = sorted(day_dir.glob("stage-*.parquet"))
        try:
            with partition_lock(day_file, shared=True):
                if day_file.exists():
                    frames.append(pl.read_parquet(day_file))
                for sf in stage_files:
                    if sf.exists():
                        frames.append(pl.read_parquet(sf))
        except FileNotFoundError:
            # Compaction can rename stage files into day.parquet; re-read day.parquet safely.
            if day_file.exists():
                frames.append(pl.read_parquet(day_file))
    if not frames:
        return pl.DataFrame()
    return pl.concat(frames, how="diagonal_relaxed")


def load_candles(tf: str) -> pl.DataFrame:
    df = _read_parquet_dir(PARQUET_ROOT / "candles" / tf)
    if df.is_empty():
        return df
    return (
        df.sort(["symbol", "ts_ms", "ingested_ns"])
        .unique(subset=["symbol", "ts_ms"], keep="last")
        .sort(["symbol", "ts_ms"])
    )


def load_flow_5m() -> pl.DataFrame:
    """Load flow archive and aggregate causally onto 5m bar boundaries [ts_ms, ts_ms+300s).

    Important Parquet hygiene:
    - Exact-minute rows (ts_ms % 60_000 == 0) mix backfill/candle-seeded epochs with
      live aggTrade CVD epochs (jumps up to ~$294M). We keep ONLY sub-second live rows
      (ts_ms % 60_000 != 0) for cumulative spot_cvd / perp_cvd differences, while using
      all rows for point-in-time oi_usd snapshots.
    """
    raw = _read_parquet_dir(PARQUET_ROOT / "flow")
    if raw.is_empty():
        return raw

    raw = raw.sort(["symbol", "ts_ms", "ingested_ns"]).unique(subset=["symbol", "ts_ms"], keep="last")
    raw = raw.with_columns(((pl.col("ts_ms") // MS_5M) * MS_5M).alias("bar_ts_ms"))

    # Ensure new derivative columns exist even on legacy Parquet files
    for col_name, dtype in (
        ("funding_rate", pl.Float64),
        ("funding_interval_h", pl.Int16),
        ("basis_pct", pl.Float64),
        ("spot_quote_volume", pl.Float64),
        ("obi_top5", pl.Float64),
        ("mark_price", pl.Float64),
    ):
        if col_name not in raw.columns:
            raw = raw.with_columns(pl.lit(None).cast(dtype).alias(col_name))

    # Point-in-time OI & derivatives: take last valid non-null inside each 5m bucket
    oi_5m = (
        raw.sort(["symbol", "ts_ms"])
        .group_by(["symbol", "bar_ts_ms"])
        .agg([
            pl.col("oi_usd").filter(pl.col("oi_usd").is_not_null() & (pl.col("oi_usd") > 0)).last().alias("oi_usd"),
            pl.col("oi_agg_usd").drop_nulls().last().alias("oi_agg_usd"),
            pl.col("funding_rate").drop_nulls().last().alias("funding_rate"),
            pl.col("funding_interval_h").drop_nulls().last().alias("funding_interval_h"),
            pl.col("basis_pct").drop_nulls().last().alias("basis_pct"),
            pl.col("spot_quote_volume").drop_nulls().last().alias("spot_quote_volume_end"),
            pl.col("obi_top5").drop_nulls().last().alias("obi_top5"),
            pl.col("mark_price").drop_nulls().last().alias("mark_price"),
        ])
    )

    # Live sub-second CVD stream only (avoids exact-minute seed-epoch oscillation)
    live = (
        raw.filter((pl.col("ts_ms") % MS_1M) != 0)
        .filter(pl.col("spot_cvd").is_not_null() | pl.col("perp_cvd").is_not_null())
        .sort(["symbol", "ts_ms"])
    )

    # Detect restart/reseed jumps inside sub-second stream:
    # gap > 120s or step jump where cumulative value jumps abruptly near 0
    live = live.with_columns([
        (pl.col("ts_ms") - pl.col("ts_ms").shift(1).over("symbol")).alias("dt_ms"),
        (pl.col("spot_cvd") - pl.col("spot_cvd").shift(1).over("symbol")).alias("step_spot"),
        (pl.col("perp_cvd") - pl.col("perp_cvd").shift(1).over("symbol")).alias("step_perp"),
    ])

    cvd_5m = (
        live.group_by(["symbol", "bar_ts_ms"])
        .agg([
            pl.col("spot_cvd").drop_nulls().last().alias("spot_cvd_end"),
            pl.col("perp_cvd").drop_nulls().last().alias("perp_cvd_end"),
            pl.col("dt_ms").max().alias("max_dt_ms"),
            pl.len().alias("flow_ticks"),
        ])
        .sort(["symbol", "bar_ts_ms"])
    )

    joined = oi_5m.join(cvd_5m, on=["symbol", "bar_ts_ms"], how="full", coalesce=True).sort(
        ["symbol", "bar_ts_ms"]
    )
    return joined.rename({"bar_ts_ms": "ts_ms"})


def print_data_audit(c1m: pl.DataFrame, c5m: pl.DataFrame, c15m: pl.DataFrame, c1h: pl.DataFrame, flow_raw: pl.DataFrame) -> None:
    print("=== 1. PARQUET COVERAGE & FEATURE AVAILABILITY AUDIT ===")
    for name, df in [("candles/1m", c1m), ("candles/5m", c5m), ("candles/15m", c15m), ("candles/1h", c1h)]:
        ts_arr = df["ts_ms"].to_numpy()
        t0 = datetime.fromtimestamp(int(np.min(ts_arr)) / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")
        t1 = datetime.fromtimestamp(int(np.max(ts_arr)) / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")
        print(f"  {name:11s}: syms={df['symbol'].n_unique():3d}, rows={df.height:8d}, range={t0} .. {t1} UTC")
    fts_arr = flow_raw["ts_ms"].to_numpy()
    ft0 = datetime.fromtimestamp(int(np.min(fts_arr)) / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")
    ft1 = datetime.fromtimestamp(int(np.max(fts_arr)) / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")
    print(f"  {'flow/5m_agg':11s}: syms={flow_raw['symbol'].n_unique():3d}, rows={flow_raw.height:8d}, range={ft0} .. {ft1} UTC")
    print("  Available in Parquet: 1m/5m/15m/1h/4h/1d Futures OHLCV + quote_volume + taker_buy_quote;")
    print("                        flow: spot_cvd, perp_cvd, oi_usd, oi_agg_usd, oi_venues_mask,")
    print("                              funding_rate, funding_interval_h, basis_pct, spot_quote_volume, obi_top5, mark_price.")
    print("  Hygiene rules       : coin_oi = oi_usd / mark_price (fallback close); CVD reset-gaps masked;")
    print("                        BTC 15m return computed causally from BTCUSDT 5m bars; 1m intrabar SL-first execution.\n")


@dataclass
class SymbolSeries:
    symbol: str
    ts: np.ndarray          # (N,) int64 bar open ts_ms (5m)
    open: np.ndarray
    high: np.ndarray
    low: np.ndarray
    close: np.ndarray
    vol: np.ndarray         # quote_volume
    perp_delta_bar: np.ndarray  # 2*taker_buy_quote - quote_volume (exact Binance futures bar delta)
    oi_usd: np.ndarray      # float64 (nan if missing)
    coin_oi: np.ndarray     # oi_usd / mark_price (fallback close)
    d_spot_cvd: np.ndarray  # 5m delta of Spot CVD (nan across resets/missing)
    d_perp_cvd: np.ndarray  # 5m delta of Perp CVD (from flow, fallback nan)
    funding_rate: np.ndarray
    funding_interval_h: np.ndarray
    basis_pct: np.ndarray
    d_spot_vol: np.ndarray
    obi_top5: np.ndarray
    mark_price: np.ndarray
    session_vwap: np.ndarray
    atr_5m: np.ndarray
    atr_15m: np.ndarray     # causal ATR(14) mapped from closed 15m bars (at close <= ts+300s)
    atr_1h: np.ndarray      # causal ATR(14) mapped from closed 1h bars
    btc_ret_15m: np.ndarray # causal BTCUSDT 15m return aligned at bar close
    m1_ts: np.ndarray       # (M,) int64 1m open ts_ms
    m1_open: np.ndarray
    m1_high: np.ndarray
    m1_low: np.ndarray
    m1_close: np.ndarray


def _wilder_atr(high: np.ndarray, low: np.ndarray, close: np.ndarray, period: int = 14) -> np.ndarray:
    n = len(close)
    atr = np.full(n, np.nan, dtype=np.float64)
    if n < period + 1:
        return atr
    prev_c = np.roll(close, 1)
    prev_c[0] = close[0]
    tr = np.maximum(high - low, np.maximum(np.abs(high - prev_c), np.abs(low - prev_c)))
    val = float(np.mean(tr[1 : period + 1]))
    atr[period] = val
    alpha = 1.0 / period
    for i in range(period + 1, n):
        val = val * (1.0 - alpha) + tr[i] * alpha
        atr[i] = val
    return atr


def _bounded_delta(values, i, low, high):
    if math.isnan(values[i]) or math.isnan(values[i - 1]):
        return np.nan
    value = values[i] - values[i - 1]
    return value if low <= value <= high else np.nan


def _flow_deltas(ts, qvol, max_dt, spot_end, perp_end, spot_vol_end):
    d_spot, d_perp, d_spot_vol = (np.full(len(ts), np.nan, dtype=np.float64) for _ in range(3))
    for i in range(1, len(ts)):
        if ts[i] - ts[i - 1] != MS_5M or math.isnan(max_dt[i]) or max_dt[i] > 120_000:
            continue
        # Mask gap/reseed transitions, keeping signed CVD but nonnegative spot volume.
        thresh = max(5.0 * max(qvol[i], qvol[i - 1], 0.0), 250_000.0)
        d_spot[i] = _bounded_delta(spot_end, i, -thresh, thresh)
        d_perp[i] = _bounded_delta(perp_end, i, -thresh, thresh)
        d_spot_vol[i] = _bounded_delta(spot_vol_end, i, 0.0, thresh)
    return d_spot, d_perp, d_spot_vol


def _session_vwap(ts, hi, lo, cl, qvol):
    n = len(ts)
    # Session VWAP resetting at 00:00 UTC each day
    session_vwap = np.full(n, np.nan, dtype=np.float64)
    cum_pv = 0.0
    cum_v = 0.0
    cur_day = -1
    for i in range(n):
        day = int(ts[i] // MS_DAY)
        if day != cur_day:
            cur_day = day
            cum_pv = 0.0
            cum_v = 0.0
        tp = (hi[i] + lo[i] + cl[i]) / 3.0
        v = qvol[i] if qvol[i] > 0 else 0.0
        cum_pv += tp * v
        cum_v += v
        session_vwap[i] = cum_pv / cum_v if cum_v > 0 else cl[i]
    return session_vwap


def _mapped_atr(candles, ts, width):
    # Only higher timeframe bars closed by the current 5m close are visible.
    mapped = np.full(len(ts), np.nan, dtype=np.float64)
    if candles is None or candles.height < 16:
        return mapped
    stamps = candles["ts_ms"].to_numpy().astype(np.int64) + width
    values = _wilder_atr(
        candles["high"].to_numpy().astype(np.float64),
        candles["low"].to_numpy().astype(np.float64),
        candles["close"].to_numpy().astype(np.float64),
        14,
    )
    indices = np.searchsorted(stamps, ts + MS_5M, side="right") - 1
    valid = indices >= 0
    mapped[valid] = values[indices[valid]]
    return mapped


def _btc_returns(ts, btc_close_map):
    # Causal BTC 15m return at ts[i] close
    btc_ret = np.full(len(ts), np.nan, dtype=np.float64)
    for i in range(len(ts)):
        c_now = btc_close_map.get(int(ts[i]))
        c_prev = btc_close_map.get(int(ts[i] - 3 * MS_5M))
        if c_now and c_prev and c_prev > 0:
            btc_ret[i] = (c_now - c_prev) / c_prev
    return btc_ret


def _minute_bars(df1):
    if df1 is not None and df1.height > 0:
        m1_ts = df1["ts_ms"].to_numpy().astype(np.int64)
        m1_op = df1["open"].to_numpy().astype(np.float64)
        m1_hi = df1["high"].to_numpy().astype(np.float64)
        m1_lo = df1["low"].to_numpy().astype(np.float64)
        m1_cl = df1["close"].to_numpy().astype(np.float64)
    else:
        m1_ts = np.empty(0, dtype=np.int64)
        m1_op = m1_hi = m1_lo = m1_cl = np.empty(0, dtype=np.float64)
    return m1_ts, m1_op, m1_hi, m1_lo, m1_cl


def build_symbol_series(
    c1m: pl.DataFrame, c5m: pl.DataFrame, c15m: pl.DataFrame, c1h: pl.DataFrame, flow5m: pl.DataFrame
) -> dict[str, SymbolSeries]:
    # Precompute BTC 15m return series aligned by 5m bar_close_ms
    btc_5m = c5m.filter(pl.col("symbol") == "BTCUSDT").sort("ts_ms")
    btc_close_map: dict[int, float] = {}
    btc_ts = btc_5m["ts_ms"].to_numpy()
    btc_c = btc_5m["close"].to_numpy()
    for i in range(len(btc_ts)):
        btc_close_map[int(btc_ts[i])] = float(btc_c[i])

    # Join 5m + flow5m cleanly per symbol
    joined_5m = c5m.join(flow5m, on=["symbol", "ts_ms"], how="left").sort(["symbol", "ts_ms"])

    m1_parts = c1m.partition_by("symbol", as_dict=True, maintain_order=True)
    m15_parts = c15m.partition_by("symbol", as_dict=True, maintain_order=True)
    h1_parts = c1h.partition_by("symbol", as_dict=True, maintain_order=True)
    m5_parts = joined_5m.partition_by("symbol", as_dict=True, maintain_order=True)

    series_map: dict[str, SymbolSeries] = {}
    for key, df5 in m5_parts.items():
        sym = str(key[0] if isinstance(key, tuple) else key)
        if df5.height < 60:
            continue
        ts = df5["ts_ms"].to_numpy().astype(np.int64)
        op = df5["open"].to_numpy().astype(np.float64)
        hi = df5["high"].to_numpy().astype(np.float64)
        lo = df5["low"].to_numpy().astype(np.float64)
        cl = df5["close"].to_numpy().astype(np.float64)
        qvol = df5["quote_volume"].to_numpy().astype(np.float64)
        tbq = df5["taker_buy_quote"].to_numpy().astype(np.float64)
        perp_delta_bar = 2.0 * tbq - qvol

        oi_usd = df5["oi_usd"].fill_null(np.nan).to_numpy().astype(np.float64)
        mark_price = df5["mark_price"].fill_null(np.nan).to_numpy().astype(np.float64)
        ref_px = np.where(np.isfinite(mark_price) & (mark_price > 0), mark_price, cl)
        coin_oi = np.where((oi_usd > 0) & (ref_px > 0), oi_usd / ref_px, np.nan)
        funding_rate = df5["funding_rate"].fill_null(np.nan).to_numpy().astype(np.float64)
        funding_interval_h = df5["funding_interval_h"].fill_null(8).to_numpy().astype(np.float64)
        basis_pct = df5["basis_pct"].fill_null(np.nan).to_numpy().astype(np.float64)
        obi_top5 = df5["obi_top5"].fill_null(np.nan).to_numpy().astype(np.float64)
        spot_vol_end = df5["spot_quote_volume_end"].fill_null(np.nan).to_numpy().astype(np.float64)

        spot_end = df5["spot_cvd_end"].fill_null(np.nan).to_numpy().astype(np.float64)
        perp_end = df5["perp_cvd_end"].fill_null(np.nan).to_numpy().astype(np.float64)
        max_dt = df5["max_dt_ms"].fill_null(999_999_999).to_numpy().astype(np.float64)

        d_spot, d_perp, d_spot_vol = _flow_deltas(ts, qvol, max_dt, spot_end, perp_end, spot_vol_end)

        session_vwap = _session_vwap(ts, hi, lo, cl, qvol)

        atr_5m = _wilder_atr(hi, lo, cl, 14)

        atr_15m = _mapped_atr(m15_parts.get((sym,)), ts, MS_15M)
        atr_1h = _mapped_atr(h1_parts.get((sym,)), ts, MS_1H)

        btc_ret = _btc_returns(ts, btc_close_map)

        m1_ts, m1_op, m1_hi, m1_lo, m1_cl = _minute_bars(m1_parts.get((sym,)))

        series_map[sym] = SymbolSeries(
            symbol=sym,
            ts=ts,
            open=op,
            high=hi,
            low=lo,
            close=cl,
            vol=qvol,
            perp_delta_bar=perp_delta_bar,
            oi_usd=oi_usd,
            coin_oi=coin_oi,
            d_spot_cvd=d_spot,
            d_perp_cvd=d_perp,
            funding_rate=funding_rate,
            funding_interval_h=funding_interval_h,
            basis_pct=basis_pct,
            d_spot_vol=d_spot_vol,
            obi_top5=obi_top5,
            mark_price=mark_price,
            session_vwap=session_vwap,
            atr_5m=atr_5m,
            atr_15m=atr_15m,
            atr_1h=atr_1h,
            btc_ret_15m=btc_ret,
            m1_ts=m1_ts,
            m1_open=m1_op,
            m1_high=m1_hi,
            m1_low=m1_lo,
            m1_close=m1_cl,
        )
    return series_map


def _anchored_vwap(s: SymbolSeries, anchor_idx: int, end_idx: int) -> np.ndarray:
    """Compute Anchored VWAP from bar `anchor_idx` through `end_idx` inclusive."""
    sub_h = s.high[anchor_idx : end_idx + 1]
    sub_l = s.low[anchor_idx : end_idx + 1]
    sub_c = s.close[anchor_idx : end_idx + 1]
    sub_v = np.maximum(s.vol[anchor_idx : end_idx + 1], 0.0)
    tp = (sub_h + sub_l + sub_c) / 3.0
    cum_v = np.cumsum(sub_v)
    cum_pv = np.cumsum(tp * sub_v)
    return np.where(cum_v > 0, cum_pv / np.where(cum_v > 0, cum_v, 1.0), sub_c)


def _sum_valid(arr: np.ndarray, start: int, end: int, min_valid: int) -> float | None:
    if start < 0 or end > len(arr) or end <= start:
        return None
    sl = arr[start:end]
    valid = ~np.isnan(sl)
    if int(np.sum(valid)) < min_valid:
        return None
    return float(np.sum(sl[valid]))


def _coin_oi_pct_change(s: SymbolSeries, idx_end: int, bars_back: int) -> float | None:
    j = idx_end - bars_back
    if j < 0 or s.ts[idx_end] - s.ts[j] != bars_back * MS_5M:
        return None
    v1 = s.coin_oi[idx_end]
    v0 = s.coin_oi[j]
    if math.isnan(v1) or math.isnan(v0) or v0 <= 0:
        return None
    return (v1 - v0) / v0


def _coin_oi_p90_ok(s: SymbolSeries, idx: int, lookback: int = 288, min_pts: int = 48) -> bool:
    start = max(0, idx - lookback + 1)
    win = s.coin_oi[start : idx + 1]
    win = win[~np.isnan(win)]
    if len(win) < min_pts or math.isnan(s.coin_oi[idx]):
        return False
    return bool(s.coin_oi[idx] >= np.quantile(win, 0.90))


def _target_price(entry, risk, side, multiple):
    if multiple is None:
        return None
    distance = multiple * risk
    return entry + distance if side == "LONG" else entry - distance


def _trade_entry(s, entry_bar_idx):
    entry_ts = int(s.ts[entry_bar_idx] + MS_5M)
    # Taker entry: next 1m open, then aligned 5m open, then signal close.
    j1 = int(np.searchsorted(s.m1_ts, entry_ts, side="left"))
    use_1m = j1 < len(s.m1_ts) and abs(int(s.m1_ts[j1]) - entry_ts) <= MS_1M
    if use_1m:
        entry_px = float(s.m1_open[j1])
    elif entry_bar_idx + 1 < len(s.ts) and s.ts[entry_bar_idx + 1] == entry_ts:
        entry_px = float(s.open[entry_bar_idx + 1])
    else:
        entry_px = float(s.close[entry_bar_idx])
    return entry_ts, entry_px, j1, use_1m


def _trade_risk(entry_px, sl_px, side):
    if side == "LONG":
        return entry_px - sl_px if 0.0 < sl_px < entry_px else None
    return sl_px - entry_px if sl_px > entry_px > 0.0 else None


def _trade_bars(s, entry_bar_idx, entry_ts, j1, use_1m):
    if use_1m and s.m1_ts[-1] >= entry_ts:
        return j1, MS_1M, s.m1_ts, s.m1_high, s.m1_low, s.m1_close
    return entry_bar_idx + 1, MS_5M, s.ts, s.high, s.low, s.close


@dataclass(frozen=True, slots=True)
class _ExitRules:
    side: str
    entry: float
    risk: float
    stop: float
    target: float | None
    target_r: float | None
    partial_target: float | None
    partial_r: float | None
    partial_fraction: float
    horizon: int
    checkpoint_min_r: float

    def reached(self, price, high, low):
        return high >= price if self.side == "LONG" else low <= price

    def stopped(self, high, low):
        return low <= self.stop if self.side == "LONG" else high >= self.stop

    def return_at(self, close):
        if self.side == "LONG":
            return (close - self.entry) / self.risk
        return (self.entry - close) / self.risk


@dataclass(slots=True)
class _ExitState:
    checkpoint: int | None
    realized_r: float = 0.0
    remaining: float = 1.0
    partial_taken: bool = False

    def apply(self, rules, ts, high, low, close):
        # Conservative stop-first ordering remains the same for 1m and 5m.
        if rules.stopped(high, low):
            self.realized_r += self.remaining * (-1.0)
            reason = "PARTIAL_THEN_SL" if self.partial_taken else "SL"
            return self.realized_r, ts, reason
        self.take_partial(rules, high, low)
        if rules.target is not None and rules.target_r is not None and rules.reached(rules.target, high, low):
            self.realized_r += self.remaining * rules.target_r
            return self.realized_r, ts, "TP"
        if self.checkpoint is not None and ts >= self.checkpoint:
            cur_r = rules.return_at(close)
            if cur_r < rules.checkpoint_min_r:
                self.realized_r += self.remaining * cur_r
                return self.realized_r, ts, "COND_TS"
            self.checkpoint = None
        if ts >= rules.horizon:
            self.realized_r += self.remaining * rules.return_at(close)
            reason = "PARTIAL_THEN_TS" if self.partial_taken else "HARD_TS"
            return self.realized_r, ts, reason
        return None

    def take_partial(self, rules, high, low):
        if self.partial_taken or rules.partial_target is None or rules.partial_r is None:
            return
        if rules.reached(rules.partial_target, high, low):
            self.realized_r += rules.partial_fraction * rules.partial_r
            self.remaining -= rules.partial_fraction
            self.partial_taken = True


def _simulate_exits(bars, rules, checkpoint):
    start, interval, timestamps, highs, lows, closes = bars
    state = _ExitState(checkpoint)
    last = None
    for k in range(start, len(timestamps)):
        ts = int(timestamps[k])
        if ts >= rules.horizon:
            break
        last = float(closes[k]), ts + interval
        result = state.apply(rules, last[1], float(highs[k]), float(lows[k]), last[0])
        if result is not None:
            return result
    if last is None:
        return None
    close, close_ts = last
    return state.realized_r + state.remaining * rules.return_at(close), close_ts, "EOD"


def simulate_trade(
    s: SymbolSeries,
    entry_bar_idx: int,
    side: str,
    sl_px: float,
    *,
    model: str,
    variant: str,
    tp_r: float | None,
    hard_ts_min: int,
    cond_ts_min: int | None = None,
    cond_min_r: float = 0.0,
    partial_tp_r: float | None = None,
    partial_frac: float = 0.5,
) -> TradeResult | None:
    """Strictly causal bar-by-bar simulation starting at close of `entry_bar_idx`."""
    entry_ts, entry_px, j1, use_1m = _trade_entry(s, entry_bar_idx)
    risk = _trade_risk(entry_px, sl_px, side)
    if risk is None:
        return None
    risk_pct = risk / entry_px
    if risk_pct <= 1e-5:
        return None

    horizon_ts = entry_ts + hard_ts_min * MS_1M
    cond_ts = entry_ts + cond_ts_min * MS_1M if cond_ts_min is not None else None
    rules = _ExitRules(
        side, entry_px, risk, sl_px, _target_price(entry_px, risk, side, tp_r), tp_r,
        _target_price(entry_px, risk, side, partial_tp_r), partial_tp_r, partial_frac,
        horizon_ts, cond_min_r,
    )
    bars = _trade_bars(s, entry_bar_idx, entry_ts, j1, use_1m)
    result = _simulate_exits(bars, rules, cond_ts)
    if result is None:
        return None
    r_gross, exit_ts, exit_reason = result

    cost_1x_r = COST_1X / risk_pct
    cost_2x_r = COST_2X / risk_pct
    return TradeResult(
        model=model,
        variant=variant,
        symbol=s.symbol,
        entry_ts=entry_ts,
        exit_ts=exit_ts,
        side=side,
        entry_px=entry_px,
        sl_px=sl_px,
        risk_pct=risk_pct,
        r_gross=r_gross,
        r_1x=r_gross - cost_1x_r,
        r_2x=r_gross - cost_2x_r,
        exit_reason=exit_reason,
        used_1m=use_1m,
    )


def _valid_ignition_context(s, i, require_flow, oi_thresh):
    if math.isnan(s.atr_5m[i]) or math.isnan(s.atr_15m[i]) or s.atr_15m[i] <= 0:
        return False
    if not math.isnan(s.btc_ret_15m[i]) and s.btc_ret_15m[i] < -0.015:
        return False
    oi_1b = _coin_oi_pct_change(s, i, 1)
    if oi_1b is not None and oi_1b < -0.15:
        return False
    return not require_flow or _ignition_flow_ok(s, i, oi_thresh)


def _ignition_flow_ok(s, i, oi_thresh):
    oi_4h = _coin_oi_pct_change(s, i, 48)
    if not (_coin_oi_p90_ok(s, i) or (oi_4h is not None and oi_4h >= oi_thresh)):
        return False
    spot_1h = _sum_valid(s.d_spot_cvd, i - 11, i + 1, min_valid=8)
    if spot_1h is None or spot_1h <= 0.0:
        return False
    d_spot_5m = s.d_spot_cvd[i]
    return not (math.isnan(d_spot_5m) or d_spot_5m <= 0.0)


def _ignition_breakout_stop(s, i, vol_mult):
    atr_prev_win = s.atr_5m[i - 24 : i]
    atr_prev_win = atr_prev_win[~np.isnan(atr_prev_win)]
    vol_win = s.vol[i - 20 : i]
    vol_sma = float(np.mean(vol_win)) if len(vol_win) == 20 else 0.0
    hi_2h = float(np.max(s.high[i - 24 : i]))
    if not (
        len(atr_prev_win) >= 12
        and not math.isnan(s.atr_5m[i - 1])
        and s.atr_5m[i - 1] < float(np.median(atr_prev_win))
        and s.close[i] > hi_2h
        and vol_sma > 0
        and s.vol[i] > vol_mult * vol_sma
        and s.close[i] > s.session_vwap[i]
    ):
        return None
    return _ignition_stop(s, i, i - 11)


def _ignition_reset_stop(s, i, reset_min, reset_max):
    start = max(0, i - 72)
    anchor_idx = start + int(np.argmin(s.low[start : i - 3]))
    if i - anchor_idx < 5:
        return None
    peak_idx = anchor_idx + int(np.argmax(s.high[anchor_idx : i - 1]))
    if not _valid_reset(s, i, anchor_idx, peak_idx, reset_min, reset_max):
        return None
    avwap = _anchored_vwap(s, anchor_idx, i)
    touched = bool(np.any(s.low[peak_idx + 1 : i + 1] <= avwap[peak_idx - anchor_idx + 1 :] * 1.002))
    if not (touched and s.close[i] > avwap[-1] and s.close[i - 1] <= avwap[-2] * 1.003):
        return None
    return _ignition_stop(s, i, peak_idx)


def _valid_reset(s, i, anchor_idx, peak_idx, reset_min, reset_max):
    l_base = float(s.low[anchor_idx])
    h_imp = float(s.high[peak_idx])
    imp_pct = (h_imp - l_base) / l_base if l_base > 0 else 0.0
    oi_peak, oi_prev = s.coin_oi[peak_idx], s.coin_oi[i - 1]
    oi_15m = _coin_oi_pct_change(s, i, 3)
    if not (
        0.05 <= imp_pct <= 0.15
        and peak_idx < i - 1
        and not math.isnan(oi_peak)
        and oi_peak > 0
        and not math.isnan(oi_prev)
        and oi_15m is not None
        and oi_15m > 0.0
    ):
        return False
    return reset_min <= (oi_peak - oi_prev) / oi_peak <= reset_max


def _ignition_stop(s, i, start):
    low_base = float(np.min(s.low[start : i + 1]))
    sl_px = min(low_base - 0.5 * s.atr_15m[i], s.close[i] - 1.8 * s.atr_15m[i])
    risk_dist = s.close[i] - sl_px
    if 0 < risk_dist <= 3.5 * s.atr_15m[i] and (risk_dist / s.close[i]) <= 0.06:
        return sl_px
    return None


def _ignition_trades(s, i, cooldown_until, vol_mult, require_flow, reset_min, reset_max):
    ts_close = int(s.ts[i] + MS_5M)
    trades = []
    if ts_close >= cooldown_until.get("A_condTS", 0):
        sl_px = _ignition_breakout_stop(s, i, vol_mult)
        trades.extend(_ignition_pair(s, i, sl_px, "A", cooldown_until))
    if require_flow and ts_close >= cooldown_until.get("B_condTS", 0):
        sl_px = _ignition_reset_stop(s, i, reset_min, reset_max)
        trades.extend(_ignition_pair(s, i, sl_px, "B", cooldown_until))
    return trades


def _ignition_pair(s, i, sl_px, variant, cooldown_until):
    if sl_px is None:
        return []
    tr_cond = simulate_trade(
        s, i, "LONG", sl_px,
        model="SS-IGN-LONG", variant=f"{variant}_condTS(60m/240m+TP2.5R)",
        tp_r=2.5, hard_ts_min=240, cond_ts_min=60, cond_min_r=0.5,
    )
    tr_pure = simulate_trade(
        s, i, "LONG", sl_px,
        model="SS-IGN-LONG", variant=f"{variant}_noCondTS(240m+TP2.5R)",
        tp_r=2.5, hard_ts_min=240, cond_ts_min=None,
    )
    if tr_cond is None or tr_pure is None:
        return []
    cooldown_until[f"{variant}_condTS"] = tr_cond.exit_ts
    return [tr_cond, tr_pure]


def run_ss_ign_long(
    series_map: dict[str, SymbolSeries],
    *,
    require_flow: bool = True,
    oi_chg_4h_thresh: float = 0.08,
    vol_mult: float = 2.5,
    reset_min: float = 0.05,
    reset_max: float = 0.20,
) -> list[TradeResult]:
    """Model 1: SS-IGN-LONG (Variants A Ignition Breakout & B Constructive OI Reset)."""
    trades: list[TradeResult] = []

    for series in series_map.values():
        cooldown_until: dict[str, int] = {}
        for idx in range(60, len(series.ts) - 2):
            if not _valid_ignition_context(series, idx, require_flow, oi_chg_4h_thresh):
                continue
            trades.extend(_ignition_trades(
                series, idx, cooldown_until, vol_mult, require_flow, reset_min, reset_max,
            ))

    return trades


def _higher_atr_valid(s, i):
    return not (math.isnan(s.atr_15m[i]) or math.isnan(s.atr_1h[i]) or s.atr_15m[i] <= 0 or s.atr_1h[i] <= 0)


def _largest_pump(s, i, horizons_5m, roll_1h_vol, pump_min_pct, vol_1h_mult):
    best_anchor = None
    for h_bars in horizons_5m:
        anchor = _pump_anchor(s, i, h_bars, roll_1h_vol, pump_min_pct, vol_1h_mult)
        if anchor is not None and (best_anchor is None or anchor[3] > best_anchor[3]):
            best_anchor = anchor
    return best_anchor


def _pump_anchor(s, i, h_bars, roll_1h_vol, pump_min_pct, vol_1h_mult):
    w0 = max(12, i - h_bars)
    if i - 3 <= w0:
        return None
    pk_idx = w0 + int(np.argmax(s.high[w0 : i - 2]))
    if pk_idx <= w0 + 1:
        return None
    low_idx = w0 + int(np.argmin(s.low[w0:pk_idx]))
    l_base = float(s.low[low_idx])
    h_pump = float(s.high[pk_idx])
    if l_base <= 0:
        return None
    move = (h_pump - l_base) / l_base
    min_move = max(pump_min_pct, 4.0 * s.atr_1h[pk_idx] / l_base if not math.isnan(s.atr_1h[pk_idx]) else pump_min_pct)
    if move < min_move:
        return None
    # Require enough 1h rolling volume around the pump peak.
    sma24_base = float(np.mean(roll_1h_vol[max(12, pk_idx - 288) : pk_idx - 11])) if pk_idx >= 24 else 0.0
    max_1h_pump = float(np.max(roll_1h_vol[max(12, low_idx) : pk_idx + 1]))
    if sma24_base <= 0 or max_1h_pump <= vol_1h_mult * sma24_base:
        return None
    return low_idx, pk_idx, l_base, h_pump


def _bse_spot_context(s, i, pk_idx):
    # Pump derivative qualification: PerpShare >= 5.0 OR Perp_OI >= 2*Spot_Vol_24h OR Spot_CVD <= 0
    spot_since_peak = _sum_valid(s.d_spot_cvd, pk_idx, i + 1, min_valid=max(2, (i + 1 - pk_idx) // 2))
    spot_1h = _sum_valid(s.d_spot_cvd, i - 11, i + 1, min_valid=6)
    spot_div_ok = (spot_since_peak is not None and spot_since_peak <= 0.0) or (spot_1h is not None and spot_1h <= 0.0)
    spot_vol_4h = _sum_valid(s.d_spot_vol, max(0, i - 47), i + 1, min_valid=12)
    perp_vol_4h = float(np.sum(s.vol[max(0, i - 47) : i + 1]))
    perp_share_ok = spot_vol_4h is not None and spot_vol_4h > 0 and (perp_vol_4h / spot_vol_4h) >= 5.0
    spot_vol_24h = _sum_valid(s.d_spot_vol, max(0, i - 287), i + 1, min_valid=48)
    oi_dom_ok = (
        not math.isnan(s.oi_usd[i]) and spot_vol_24h is not None and spot_vol_24h > 0
        and s.oi_usd[i] >= 2.0 * spot_vol_24h
    )
    return bool(spot_div_ok or perp_share_ok or oi_dom_ok)


def _bse_funding_ok(s, i):
    # Anti-squeeze funding veto (Section 5.2)
    f_now = s.funding_rate[i]
    f_int = s.funding_interval_h[i]
    if not math.isnan(f_now):
        if f_now < -0.0005:
            return False
        if int(round(f_int)) == 1 and f_now < 0.0:
            return False
    return True


def _bse_deathline_high(s, i, pk_idx, low_idx, h_pump):
    # Structure after H_pump: pullback to L_1, then LH < H_pump, then Deathline breakdown close[i] < L_1
    # Search split point between L_1 and LH inside (pk_idx, i)
    seg_after_pk = s.low[pk_idx + 1 : i]
    if len(seg_after_pk) < 2:
        return None
    l1_rel = int(np.argmin(seg_after_pk))
    l1_idx = pk_idx + 1 + l1_rel
    if i - l1_idx < 2:
        return None  # Need at least 1 bar for LH after L_1
    l1_px = float(s.low[l1_idx])
    lh_px = float(np.max(s.high[l1_idx + 1 : i]))
    if not (l1_px < lh_px < h_pump):
        return None

    # Deathline break on bar i AND previous bars did not already break L_1
    if s.close[i] >= l1_px or float(np.min(s.close[l1_idx + 1 : i])) < l1_px:
        return None

    # Anti-squeeze & Anchored VWAP condition: close[i] below Anchored_VWAP (anchored at pump low_idx)
    avwap = _anchored_vwap(s, low_idx, i)
    if s.close[i] >= avwap[-1]:
        return None
    # Also require at least one prior 5m close below Anchored_VWAP or current break below both
    if not np.any(s.close[pk_idx : i + 1] < avwap[pk_idx - low_idx :]):
        return None
    return lh_px


def _bse_derivatives_ok(s, i, low_idx):
    # OI / Delta_Perp confirmation + Basis compression + OBI_top5 < -0.25 (when available)
    oi_30m = _coin_oi_pct_change(s, i, 6)
    oi_15m = _coin_oi_pct_change(s, i, 3)
    perp_15m = float(np.sum(s.perp_delta_bar[i - 2 : i + 1]))
    ok_oi = (oi_30m is not None and oi_30m <= 0.0) or (oi_15m is not None and oi_15m > 0.0 and perp_15m < 0.0)
    if not ok_oi:
        return False
    b_now = s.basis_pct[i]
    if not math.isnan(b_now):
        b_seg = s.basis_pct[low_idx : i + 1]
        b_valid = b_seg[np.isfinite(b_seg)]
        b_peak = float(np.max(b_valid)) if len(b_valid) else np.nan
        b_prev = s.basis_pct[i - 1]
        basis_ok = (
            (not math.isnan(b_peak) and b_peak > 0 and b_now < 0.5 * b_peak)
            or (not math.isnan(b_prev) and b_now < b_prev)
        )
        if not basis_ok:
            return False
    obi_now = s.obi_top5[i]
    if not math.isnan(obi_now) and obi_now >= -0.25:
        return False
    return True


def _bse_stop(s, i, horizons_5m, roll_1h_vol, pump_min_pct, vol_1h_mult, require_spot_cvd_div, require_oi_confirm):
    best_anchor = _largest_pump(s, i, horizons_5m, roll_1h_vol, pump_min_pct, vol_1h_mult)

    if best_anchor is None:
        return None
    low_idx, pk_idx, _, h_pump = best_anchor
    if i - pk_idx < 3:
        return None

    if require_spot_cvd_div and not _bse_spot_context(s, i, pk_idx):
        return None

    if not _bse_funding_ok(s, i):
        return None

    lh_px = _bse_deathline_high(s, i, pk_idx, low_idx, h_pump)
    if lh_px is None:
        return None

    if require_oi_confirm and not _bse_derivatives_ok(s, i, low_idx):
        return None

    sl_px = max(lh_px + 0.75 * s.atr_15m[i], s.close[i] + 1.5 * s.atr_15m[i])
    risk_dist = sl_px - s.close[i]
    if risk_dist <= 0 or risk_dist > 2.8 * s.atr_15m[i]:
        return None
    return sl_px


def run_bse_short(
    series_map: dict[str, SymbolSeries],
    *,
    require_spot_cvd_div: bool = True,
    require_oi_confirm: bool = True,
    pump_min_pct: float = 0.15,
    vol_1h_mult: float = 4.0,
) -> list[TradeResult]:
    """Model 2: BSE-SHORT with Deathline breakdown below L_1 & Exit A/B test."""
    trades: list[TradeResult] = []
    horizons_5m = (12, 48, 96, 144)  # 1h, 4h, 8h, 12h

    for s in series_map.values():
        n = len(s.ts)
        cooldown_until = 0
        # 1h rolling volume (sum of 12 5m bars)
        roll_1h_vol = np.convolve(s.vol, np.ones(12), mode="full")[:n]

        for i in range(288, n - 2):
            ts_close = int(s.ts[i] + MS_5M)
            if ts_close < cooldown_until or not _higher_atr_valid(s, i):
                continue

            sl_px = _bse_stop(
                s, i, horizons_5m, roll_1h_vol, pump_min_pct, vol_1h_mult,
                require_spot_cvd_div, require_oi_confirm,
            )
            if sl_px is None:
                continue

            tr_a = simulate_trade(
                s, i, "SHORT", sl_px,
                model="BSE-SHORT", variant="ExitA(30m<0.3R/90m+TP2.2R)",
                tp_r=2.2, hard_ts_min=90, cond_ts_min=30, cond_min_r=0.3,
            )
            tr_b = simulate_trade(
                s, i, "SHORT", sl_px,
                model="BSE-SHORT", variant="ExitB(50%@1R+TP2.5R/90m_noBE)",
                tp_r=2.5, hard_ts_min=90, partial_tp_r=1.0, partial_frac=0.5,
            )
            if tr_a is not None and tr_b is not None:
                trades.append(tr_a)
                trades.append(tr_b)
                cooldown_until = max(tr_a.exit_ts, tr_b.exit_ts)

    return trades


def _washout_stop(s, i, horizons_5m, atr_mult, require_flow, oi_flush_min):
    trough = _washout_trough(s, i, horizons_5m, atr_mult, require_flow, oi_flush_min)
    if trough is None:
        return None
    l_idx, l_wick = trough
    if require_flow and not _spot_recovery(s, i, l_idx):
        return None
    # Require a close above the rolling three-bar (15m) VWAP.
    tp15 = (s.high[i - 2 : i + 1] + s.low[i - 2 : i + 1] + s.close[i - 2 : i + 1]) / 3.0
    v15 = np.maximum(s.vol[i - 2 : i + 1], 0.0)
    vwap_15m = float(np.sum(tp15 * v15) / np.sum(v15)) if float(np.sum(v15)) > 0 else float(s.close[i])
    if s.close[i] <= vwap_15m:
        return None
    sl_px = l_wick - 0.5 * s.atr_15m[i]
    if (s.close[i] - sl_px) / s.close[i] > 0.06 or sl_px <= 0:
        return None
    return sl_px


def _spot_recovery(s, i, l_idx):
    spot_bar = s.d_spot_cvd[i]
    spot_pause = _sum_valid(s.d_spot_cvd, l_idx + 1, i + 1, min_valid=2)
    return not (math.isnan(spot_bar) or spot_bar <= 0.0 or spot_pause is None or spot_pause <= 0.0)


def _washout_trough(s, i, horizons_5m, atr_mult, require_flow, oi_flush_min):
    # Pause for 3–6 complete bars without a new lower low.
    for pause_bars in range(3, 7):
        l_idx = i - pause_bars
        if l_idx < 48:
            continue
        l_wick = float(s.low[l_idx])
        if float(np.min(s.low[l_idx + 1 : i + 1])) <= l_wick:
            continue
        for h_bars in horizons_5m:
            if _washout_window(s, i, l_idx, l_wick, h_bars, atr_mult, require_flow, oi_flush_min):
                return l_idx, l_wick
    return None


def _washout_window(s, i, l_idx, l_wick, h_bars, atr_mult, require_flow, oi_flush_min):
    w0 = l_idx - h_bars
    if w0 < 0:
        return False
    pk_idx = w0 + int(np.argmax(s.high[w0:l_idx]))
    drop = float(s.high[pk_idx]) - l_wick
    req_drop = atr_mult * s.atr_1h[i] * math.sqrt(h_bars / 12.0)
    if drop <= req_drop:
        return False
    return not require_flow or _oi_washout(s, pk_idx, l_idx, oi_flush_min)


def _oi_washout(s, pk_idx, l_idx, oi_flush_min):
    segment = s.coin_oi[pk_idx : l_idx + 1]
    oi_pre = float(np.nanmax(segment)) if not np.all(np.isnan(segment)) else math.nan
    oi_low = s.coin_oi[l_idx]
    if math.isnan(oi_pre) or math.isnan(oi_low) or oi_pre <= 0:
        return False
    flush = (oi_pre - oi_low) / oi_pre
    if flush < oi_flush_min:
        return False
    return True


def run_pf_wash_long(
    series_map: dict[str, SymbolSeries],
    *,
    require_flow: bool = True,
    atr_mult: float = 2.5,
    oi_flush_min: float = 0.20,
) -> list[TradeResult]:
    """Model 3: PF-WASH-LONG cascade washout + 15-30m pause without lower low + Spot_CVD reversal."""
    trades: list[TradeResult] = []
    horizons_5m = (12, 24, 36, 48)  # 1h..4h

    for s in series_map.values():
        n = len(s.ts)
        cooldown_until = 0

        for i in range(60, n - 2):
            ts_close = int(s.ts[i] + MS_5M)
            if ts_close < cooldown_until or not _higher_atr_valid(s, i):
                continue

            sl_px = _washout_stop(s, i, horizons_5m, atr_mult, require_flow, oi_flush_min)
            if sl_px is None:
                continue

            tr_240 = simulate_trade(
                s, i, "LONG", sl_px,
                model="PF-WASH-LONG", variant="TP2.0R_TS240m",
                tp_r=2.0, hard_ts_min=240,
            )
            tr_480 = simulate_trade(
                s, i, "LONG", sl_px,
                model="PF-WASH-LONG", variant="TP2.0R_TS480m",
                tp_r=2.0, hard_ts_min=480,
            )
            if tr_240 is not None and tr_480 is not None:
                trades.append(tr_240)
                trades.append(tr_480)
                cooldown_until = tr_240.exit_ts

    return trades


def summarize(trades: list[TradeResult]) -> list[dict[str, Any]]:
    by_key: dict[tuple[str, str], list[TradeResult]] = {}
    for t in trades:
        by_key.setdefault((t.model, t.variant), []).append(t)

    return [_summarize_group(model, variant, grp) for (model, variant), grp in sorted(by_key.items())]


def _summarize_group(model, variant, grp):
    grp_sorted = sorted(grp, key=lambda x: (x.entry_ts, x.symbol))
    # Calendar episode clustering (overlapping [entry_ts, exit_ts])
    episodes: list[list[TradeResult]] = []
    ep_end = -1
    for t in grp_sorted:
        if not episodes or t.entry_ts > ep_end:
            episodes.append([t])
            ep_end = t.exit_ts
        else:
            episodes[-1].append(t)
            ep_end = max(ep_end, t.exit_ts)

    r0 = [t.r_gross for t in grp_sorted]
    r1 = [t.r_1x for t in grp_sorted]
    r2 = [t.r_2x for t in grp_sorted]
    wins_1x = sum(1 for x in r1 if x > 0)
    pos1 = sum(x for x in r1 if x > 0)
    neg1 = abs(sum(x for x in r1 if x < 0))
    if neg1 > 0:
        pf_1x = pos1 / neg1
    else:
        pf_1x = math.inf if pos1 > 0 else 0.0

    # Max drawdown in R at 1x cost
    eq = 0.0
    peak = 0.0
    max_dd = 0.0
    for x in r1:
        eq += x
        if eq > peak:
            peak = eq
        dd = peak - eq
        if dd > max_dd:
            max_dd = dd

    ep_ev_1x = fmean(fmean(t.r_1x for t in ep) for ep in episodes) if episodes else 0.0
    return {
        "model": model,
        "variant": variant,
        "n": len(grp_sorted),
        "n_eff": len(episodes),
        "wr_gross": sum(1 for x in r0 if x > 0) / len(r0),
        "wr_1x": wins_1x / len(r1),
        "avg_r_gross": fmean(r0),
        "ev_1x": fmean(r1),
        "ev_2x": fmean(r2),
        "ep_ev_1x": ep_ev_1x,
        "pf_1x": pf_1x,
        "max_dd_r": max_dd,
        "m1_pct": sum(1 for t in grp_sorted if t.used_1m) / len(grp_sorted),
    }


def print_table(title: str, rows: list[dict[str, Any]]) -> None:
    print(f"\n=== {title} ===")
    if not rows:
        print("  (0 trades triggered under these constraints)")
        return
    hdr = (
        f"{'Model':13s} | {'Variant':29s} | {'N':>4s} | {'Neff':>4s} | {'WR1x':>6s} | "
        f"{'AvgR0':>7s} | {'PF1x':>6s} | {'MaxDD':>6s} | {'EV_1x':>7s} | {'EV_2x':>7s} | {'EpEV1x':>7s} | {'1m%':>5s}"
    )
    print(hdr)
    print("-" * len(hdr))
    for r in rows:
        pf_str = f"{r['pf_1x']:.2f}" if math.isfinite(r["pf_1x"]) else "inf"
        print(
            f"{r['model']:13s} | {r['variant']:29s} | {r['n']:4d} | {r['n_eff']:4d} | "
            f"{100*r['wr_1x']:5.1f}% | {r['avg_r_gross']:+7.3f} | {pf_str:>6s} | "
            f"{r['max_dd_r']:6.2f} | {r['ev_1x']:+7.3f} | {r['ev_2x']:+7.3f} | "
            f"{r['ep_ev_1x']:+7.3f} | {100*r['m1_pct']:4.0f}%"
        )


def main() -> None:
    c1m = load_candles("1m")
    c5m = load_candles("5m")
    c15m = load_candles("15m")
    c1h = load_candles("1h")
    flow5m = load_flow_5m()

    print_data_audit(c1m, c5m, c15m, c1h, flow5m)
    series_map = build_symbol_series(c1m, c5m, c15m, c1h, flow5m)
    print(f"Loaded {len(series_map)} symbols (>=60 5m bars) across full Parquet universe.\n")

    # 1. Base runs with observable Parquet flow constraints
    t_m1 = run_ss_ign_long(series_map, require_flow=True)
    t_m2 = run_bse_short(series_map, require_spot_cvd_div=True, require_oi_confirm=True)
    t_m3 = run_pf_wash_long(series_map, require_flow=True)
    print_table("BASE RUNS (Observable Flow + Price/OI Constraints, loaded Parquet flow window)", summarize(t_m1 + t_m2 + t_m3))

    # 2. Structural/Price-Only Ablation across full 9.3-day 5m archive (281 symbols)
    t_m1_nf = run_ss_ign_long(series_map, require_flow=False)
    t_m2_nf = run_bse_short(series_map, require_spot_cvd_div=False, require_oi_confirm=False)
    t_m3_nf = run_pf_wash_long(series_map, require_flow=False)
    print_table("ABLATION WITHOUT FLOW GATES (Price+ATR+Vol Structure Only, Full 9.3d / 281 syms)", summarize(t_m1_nf + t_m2_nf + t_m3_nf))

    # 3. ±20% Parameter Sensitivity Sweep (Plateau Test)
    print("\n=== +/-20% PARAMETER SENSITIVITY SWEEP (Observable Flow Runs) ===")
    for label, mult in [("-20% (looser)", 0.8), ("0% (base)", 1.0), ("+20% (stricter)", 1.2)]:
        s_m1 = run_ss_ign_long(
            series_map,
            require_flow=True,
            oi_chg_4h_thresh=0.08 * mult,
            vol_mult=2.5 * mult,
            reset_min=0.05 * (1.0 / mult if mult != 0 else 1.0),
            reset_max=0.20 * (2.0 - mult),
        )
        # Keep reset band cleanly scaled ±20% on width/center
        s_m2 = run_bse_short(
            series_map,
            require_spot_cvd_div=True,
            require_oi_confirm=True,
            pump_min_pct=0.15 * mult,
            vol_1h_mult=4.0 * mult,
        )
        s_m3 = run_pf_wash_long(
            series_map,
            require_flow=True,
            atr_mult=2.5 * mult,
            oi_flush_min=0.20 * mult,
        )
        print_table(f"Sensitivity {label}", summarize(s_m1 + s_m2 + s_m3))


if __name__ == "__main__":
    main()
