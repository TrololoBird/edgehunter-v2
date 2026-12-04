import asyncio

from fastapi.testclient import TestClient

from app import EdgeHunterApp
from core.types import Candle, MarketSnapshot
from data.market_feed import MarketFeed
from delivery.web_api import create_app
from engine.detectors.pump_dump import (
    PumpDumpEngine,
    PumpDumpSignal,
    compute_pump_dump_features,
)
from snapshot.store import TIMEFRAME_MS
from storage.parquet_recorder import read_closed_candles
from storage.sqlite_repo import SQLiteRepo


def test_pump_observation_schema_is_idempotent(tmp_path):
    async def exercise():
        repo = SQLiteRepo(tmp_path / "observations.db")
        try:
            await repo.initialize()
            await repo.initialize()
            with repo._connection() as db:
                columns = {row["name"] for row in db.execute("PRAGMA table_info(pump_dump_signals)")}
            assert {"oi_adv_available", "observation_kind", "is_trade_entry"} <= columns
        finally:
            await repo.close()

    asyncio.run(exercise())


def test_radar_pair_oi_adv_available_fallback_and_phase_derivatives():
    w15 = TIMEFRAME_MS["15m"]
    bars_15m = tuple(
        Candle(i * w15, 1.0, 1.02, 0.99, 1.01, 1000.0, 1010.0, 600.0)
        for i in range(25)
    )
    bars_1h = tuple(
        Candle(i * TIMEFRAME_MS["1h"], 1.0, 1.02, 0.99, 1.01, 4000.0, 4040.0, 2400.0)
        for i in range(8)
    )
    as_of = 25 * w15
    snap = MarketSnapshot(
        symbol="EVAAUSDT", as_of_ms=as_of, price=2.0, price_ts_ms=as_of,
        adv_24h=20_000_000.0, candles_15m=bars_15m, candles_1h=bars_1h,
    )
    oi_samples = (
        (as_of - 4 * TIMEFRAME_MS["1h"], 1_000_000.0),
        (as_of - TIMEFRAME_MS["1h"], 1_200_000.0),
        (as_of - w15, 1_500_000.0),
        (as_of, 2_000_000.0),
    )
    # No oi_usd in derivatives -> fallback to oi_coin * snapshot.price (2_000_000 * 2.0 = 4_000_000)
    feat = compute_pump_dump_features(snap, (), (), derivatives={"venues": {}}, oi_samples=oi_samples)
    assert feat is not None
    assert feat.oi_usd == 4_000_000.0
    assert feat.oi_to_adv_24h == 0.2

    eng = PumpDumpEngine()
    sig = eng._emit(eng.get_state("EVAAUSDT"), feat, "ORGANIC_OR_RESTART_EXPANSION", "LONG", "NEUTRAL", 2, ("TEST",))
    assert sig.oi_adv_available is True

    # MarketFeed.phase_derivatives enriches oi_usd from _binance_oi_qty + latest candle
    feed = MarketFeed()
    feed.store.ensure_symbol("EVAAUSDT")
    feed.store.append_candle("EVAAUSDT", "1m", Candle(as_of - 60_000, 1.9, 2.1, 1.9, 2.0, 100.0, 200.0, 100.0))
    feed._append_binance_oi_qty("EVAAUSDT", as_of, 2_000_000.0)
    derivs = feed.phase_derivatives("EVAAUSDT", as_of)
    assert derivs["venues"]["binanceusdm"]["oi_usd"] == 4_000_000.0


def test_radar_hot_pair_archives_1m_parquet_and_api_reports_coverage(tmp_path):
    async def exercise():
        db_path = tmp_path / "radar.db"
        pq_dir = tmp_path / "parquet"
        app = EdgeHunterApp(db_path=db_path, parquet_path=pq_dir)
        await app.repo.initialize()
        await app.recorder.start()
        feed = MarketFeed()
        feed.symbols = ("BTCUSDT",)
        feed.hot_symbols = {"EVAAUSDT": 9e18}
        app.feed = feed
        try:
            now_ms = 1_800_000_000_000
            bar = Candle(now_ms - 120_000, 1.0, 1.1, 0.95, 1.05, 500.0, 520.0, 300.0)
            feed.store.append_candle("EVAAUSDT", "1m", bar)
            await app._archive_market_updates(now_ms)
            await app.recorder.flush()
            loaded = read_closed_candles(pq_dir, "EVAAUSDT", "1m", now_ms - 300_000, now_ms)
            assert len(loaded) == 1 and loaded[0].ts_ms == bar.ts_ms

            # Persist 2 signals (one evaluated, one missing history) + verify /api/pump-dump coverage
            sig1 = PumpDumpSignal(
                signal_id="EVAAUSDT:ORGANIC_OR_RESTART_EXPANSION:1000", ts_ms=1000,
                symbol="EVAAUSDT", signal_type="ORGANIC_OR_RESTART_EXPANSION", direction="LONG",
                prev_state="NEUTRAL", phase="EXPANSION", config_hash="h", soft_score=2,
                price_last=1.0, bid1=0.99, ask1=1.01, is_perp_only=True, pump_pct_from_base=25.0,
                vwap_dist_pct=1.0, poc_dist_pct=1.0, mss_level=0.9, rvol_15m=3.0, vol_z_15m=2.0,
                eff_ratio=0.7, upper_wick=0.1, oi_coin=100.0, oi_usd=100.0,
                oi_chg_15m=5.0, oi_chg_1h=10.0, oi_chg_4h=20.0, funding_8h_norm=0.0,
                funding_interval_h=8, funding_window_tag="NORMAL", perp_norm_delta_15m=0.2,
                spot_norm_delta_15m=0.1, liq_short_5m_usd=0.0, liq_long_5m_usd=0.0,
                top_pos_ls_ratio=1.0, global_acc_ls_ratio=1.0, spread_bps=2.0, obi_20=0.1, lvi_bid=1.0,
                rules_matched=("TEST",), oi_adv_available=True,
            )
            sig2 = PumpDumpSignal(
                signal_id="EVAAUSDT:ORGANIC_OR_RESTART_EXPANSION:2000", ts_ms=2000,
                symbol="EVAAUSDT", signal_type="ORGANIC_OR_RESTART_EXPANSION", direction="LONG",
                prev_state="NEUTRAL", phase="EXPANSION", config_hash="h", soft_score=2,
                price_last=1.2, bid1=1.19, ask1=1.21, is_perp_only=True, pump_pct_from_base=45.0,
                vwap_dist_pct=1.0, poc_dist_pct=1.0, mss_level=1.0, rvol_15m=3.0, vol_z_15m=2.0,
                eff_ratio=0.7, upper_wick=0.1, oi_coin=100.0, oi_usd=120.0,
                oi_chg_15m=5.0, oi_chg_1h=10.0, oi_chg_4h=20.0, funding_8h_norm=0.0,
                funding_interval_h=8, funding_window_tag="NORMAL", perp_norm_delta_15m=0.2,
                spot_norm_delta_15m=0.1, liq_short_5m_usd=0.0, liq_long_5m_usd=0.0,
                top_pos_ls_ratio=1.0, global_acc_ls_ratio=1.0, spread_bps=2.0, obi_20=0.1, lvi_bid=1.0,
                rules_matched=("TEST",), oi_adv_available=True,
            )
            await app.repo.save_pump_dump_state(sig1, None, "h")
            await app.repo.save_pump_dump_state(sig2, None, "h")
            await app.repo.record_pump_dump_outcome(sig1.signal_id, "15m", 905_000, 1.0, 5.0, -1.0, 3.0, "NONE")
        finally:
            await app.recorder.close()
            await app.repo.close()

        web = create_app(db_path=db_path, parquet_dir=pq_dir, projections_only=True, initialize_db=False)
        with TestClient(web) as client:
            resp = client.get("/api/pump-dump").json()
            assert resp["coverage"]["total_signals"] == 2
            assert resp["coverage"]["oi_adv_true"] == 2
            s15 = next(r for r in resp["event_stats"] if r["horizon"] == "15m")
            assert s15["total_signals"] == 2
            assert s15["evaluated"] == 1
            assert s15["missing_history"] == 1

    asyncio.run(exercise())
