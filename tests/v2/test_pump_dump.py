"""Deterministic tests for the anomalous pump/dump microstructure detector (no mocks)."""

from __future__ import annotations

import asyncio
from pathlib import Path

from fastapi.testclient import TestClient

from core.types import Candle, MarketSnapshot
from delivery.web_api import create_app
from engine.pump_dump import PumpDumpConfig, PumpDumpEngine, evaluate_outcome_horizon
from snapshot.store import FlowPoint, LiquidationPoint, TIMEFRAME_MS
from storage.sqlite_repo import SQLiteRepo


def _make_candles_15m(
    count: int,
    *,
    start_ms: int = 1_700_000_000_000,
    base_price: float = 100.0,
    qvol: float = 100_000.0,
) -> list[Candle]:
    bars: list[Candle] = []
    tf = TIMEFRAME_MS["15m"]
    for i in range(count):
        ts = start_ms + i * tf
        c = base_price + ((i % 3) - 1) * 0.05
        bars.append(Candle(ts, c - 0.02, c + 0.08, c - 0.08, c, qvol / c, qvol, qvol * 0.52))
    return bars


def test_compression_ignition_climax_dump_and_short_reload() -> None:
    cfg = PumpDumpConfig(min_comp_bars=12, min_pump_pct=20.0)
    engine = PumpDumpEngine(cfg)
    tf = TIMEFRAME_MS["15m"]
    t0 = 1_700_000_000_000
    bars = _make_candles_15m(60, start_ms=t0, base_price=100.0, qvol=100_000.0)
    as_of = bars[-1].ts_ms + tf

    # Seed 4h OI growth (+15%)
    flows = [
        FlowPoint(as_of - 4 * 3600_000, 0.0, 0.0, 10_000_000.0),
        FlowPoint(as_of - 15 * 60_000, 0.0, 0.0, 11_000_000.0),
        FlowPoint(as_of, 10_000.0, 50_000.0, 11_500_000.0),
    ]
    snap = MarketSnapshot(
        symbol="TESTUSDT", as_of_ms=as_of, price=100.0,
        candles_15m=tuple(bars), funding_rate=-0.0002,
        bids=((99.9, 500.0),), asks=((100.0, 500.0),), has_spot_market=True,
    )
    sig_comp = engine.evaluate(snap, flows, ())
    assert sig_comp is not None and sig_comp.signal_type == "PRE_PUMP_COMPRESSION"
    assert engine.get_state("TESTUSDT").phase == "COMPRESSION"

    # Breakout ignition bar with RVOL > 4 and positive delta + OI +5%
    ign_ts = as_of
    ign_bar = Candle(ign_ts, 100.0, 104.5, 99.9, 104.0, 6000.0, 624_000.0, 480_000.0)
    bars.append(ign_bar)
    as_of_ign = ign_ts + tf
    flows.extend([
        FlowPoint(ign_ts, 10_000.0, 50_000.0, 11_500_000.0),
        FlowPoint(as_of_ign, 60_000.0, 250_000.0, 12_200_000.0),
    ])
    snap_ign = MarketSnapshot(
        symbol="TESTUSDT", as_of_ms=as_of_ign, price=104.0,
        candles_15m=tuple(bars), funding_rate=-0.0012,
        bids=((103.9, 500.0),), asks=((104.0, 500.0),), has_spot_market=True,
    )
    sig_ign = engine.evaluate(
        snap_ign, flows, (LiquidationPoint(as_of_ign, 104.0, 50_000.0, "short", "hyperliquid_fact"),),
    )
    assert sig_ign is not None and sig_ign.signal_type == "PUMP_IGNITION"
    assert sig_ign.direction == "LONG"
    assert sig_ign.entry_price == 104.0 and sig_ign.sl_price < sig_ign.entry_price < sig_ign.tp1_price < sig_ign.tp2_price
    assert sig_ign.rr_net > 1.0

    # Advance into EXPANSION and pump >= 20%
    st = engine.get_state("TESTUSDT")
    st.phase = "EXPANSION"
    st.base_price = 100.0
    st.impulse_high = 128.0
    st.last_protected_hl = 118.0
    st.imp_vwap = 120.0

    # Climax bar: huge volume, huge upper wick, low body efficiency, OI drop (-5%)
    climax_ts = as_of_ign
    climax_bar = Candle(climax_ts, 126.0, 134.0, 125.0, 126.5, 8000.0, 1_000_000.0, 600_000.0)
    bars.append(climax_bar)
    as_of_climax = climax_ts + tf
    flows.append(FlowPoint(as_of_climax, 40_000.0, 400_000.0, 11_400_000.0))
    snap_climax = MarketSnapshot(
        symbol="TESTUSDT", as_of_ms=as_of_climax, price=126.5,
        candles_15m=tuple(bars), funding_rate=-0.0004,
        bids=((126.0, 100.0),), asks=((126.5, 500.0),), has_spot_market=True,
    )
    sig_climax = engine.evaluate(snap_climax, flows, ())
    assert sig_climax is not None and sig_climax.signal_type == "CLIMAX_WARNING"
    assert sig_climax.direction == "SHORT"

    # Dump confirmation: close below last_protected_hl (118) & imp_vwap (120) with negative delta & OI drop
    dump_ts = as_of_climax
    dump_bar = Candle(dump_ts, 125.0, 125.5, 115.0, 116.0, 5000.0, 580_000.0, 150_000.0)
    bars.append(dump_bar)
    as_of_dump = dump_ts + tf
    flows.append(FlowPoint(as_of_dump, 30_000.0, 200_000.0, 10_800_000.0))
    snap_dump = MarketSnapshot(
        symbol="TESTUSDT", as_of_ms=as_of_dump, price=116.0,
        candles_15m=tuple(bars), funding_rate=0.0001,
        bids=((115.9, 100.0),), asks=((116.0, 500.0),), has_spot_market=True,
    )
    sig_dump = engine.evaluate(snap_dump, flows, ())
    assert sig_dump is not None and sig_dump.signal_type == "DUMP_CONFIRMATION"
    assert sig_dump.direction == "SHORT"

    # Short reload invalidation: reclaim imp_vwap and break impulse_high with negative funding & rising OI
    reload_ts = as_of_dump
    reload_bar = Candle(reload_ts, 117.0, 136.0, 117.0, 135.0, 6000.0, 780_000.0, 650_000.0)
    bars.append(reload_bar)
    as_of_reload = reload_ts + tf
    flows.append(FlowPoint(as_of_reload, 50_000.0, 500_000.0, 11_600_000.0))
    snap_reload = MarketSnapshot(
        symbol="TESTUSDT", as_of_ms=as_of_reload, price=135.0,
        candles_15m=tuple(bars), funding_rate=-0.0015,
        bids=((134.9, 500.0),), asks=((135.0, 500.0),), has_spot_market=True,
    )
    sig_reload = engine.evaluate(snap_reload, flows, ())
    assert sig_reload is not None and sig_reload.signal_type == "SIGNAL_INVALIDATED_SHORT_RELOAD"
    assert sig_reload.invalidated_by_signal_id == sig_dump.signal_id


def test_outcome_horizon_and_api_roundtrip(tmp_path: Path) -> None:
    t0 = 1_700_000_000_000
    candles_1m = [
        Candle(t0 + i * 60_000, 100.0, 106.0 if i == 5 else 102.0, 98.0 if i == 2 else 99.5, 104.0, 10.0)
        for i in range(1, 20)
    ]
    res = evaluate_outcome_horizon(
        direction="LONG", entry_price=100.0, candles_1m=candles_1m,
        ts_ms=t0, horizon_ms=15 * 60_000,
    )
    assert res is not None
    mfe, mae, ret, tag = res
    assert mfe == 6.0 and mae == -2.0 and ret == 4.0 and tag == "CLEAN_WIN"

    db_path = tmp_path / "pd.db"
    repo = SQLiteRepo(db_path)
    engine = PumpDumpEngine()
    engine.get_state("BTCUSDT").phase = "EXPANSION"

    async def seed() -> None:
        await repo.initialize()

    asyncio.run(seed())
    app = create_app(db_path=db_path, initialize_db=False, pump_dump_engine=engine)
    with TestClient(app) as client:
        resp = client.get("/api/pump-dump")
        assert resp.status_code == 200
        payload = resp.json()
        assert payload["phases"][0]["symbol"] == "BTCUSDT"
        assert payload["phases"][0]["phase"] == "EXPANSION"
