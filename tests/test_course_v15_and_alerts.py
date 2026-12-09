"""Deterministic tests for Course v15, session/CVD/OI tags, Grid Kill-Switch, and Watchdog."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal

from config import load_runtime_config
from core.types import Candle, MarketSnapshot, StructureLevel, Zone
from data.market_feed import MarketFeed
from delivery.course_card import render_course_card
from delivery.web_api import create_app
from engine.course_structure import _zone
from engine.detectors.minute_impulse import MINUTE
from engine.detectors.pump_dump import PumpDumpEngine, PumpDumpFeatures
from engine.detectors.zone_watch import ZoneWatch, observe_breakout
from engine.watchdog import WatchdogAlertMonitor
from screener.grid_dca import (
    ScreenerMetrics,
    classify_direction,
    classify_metrics,
    detect_grid_kill_switches,
    format_grid_kill_switch_alert,
)
from storage.sqlite_repo import SQLiteRepo
from strategies.course import SIGNAL_LOGIC_VERSION, _nested_geometry, course_decisions
from strategies.course_context import session_tag_utc
from strategies.market_context import classify_cvd_oi_tags


def _bars(tf_ms: int, end_ms: int, count: int = 30, base_price: float = 100.0, spread: float = 0.5) -> tuple[Candle, ...]:
    start = end_ms - count * tf_ms
    return tuple(
        Candle(start + i * tf_ms, base_price, base_price + spread, base_price - spread, base_price + 0.1, 100.0, 10_000.0, 5_000.0)
        for i in range(count)
    )


def _snapshot(as_of_ms: int, *, price: float = 104.0, tf_price: float = 100.0, candles_1m: tuple[Candle, ...] = ()) -> MarketSnapshot:
    return MarketSnapshot(
        "BTCUSDT", as_of_ms, price=price, price_ts_ms=as_of_ms, tick_size=0.1,
        bids=((price - 0.01, 10.0),), asks=((price + 0.01, 10.0),),
        candles_1m=candles_1m,
        candles_15m=_bars(900_000, as_of_ms, base_price=tf_price),
        candles_1h=_bars(3_600_000, as_of_ms, base_price=tf_price),
        candles_4h=_bars(14_400_000, as_of_ms, base_price=tf_price),
    )


def test_course_v15_flush_catch22_distance_and_bob_cap():
    assert SIGNAL_LOGIC_VERSION == 17
    cfg = load_runtime_config(environ={"EDGEHUNTER_COURSE_ADVERSE_FLUSH_OI_PCT": "1.8"})
    assert cfg.course_adverse_flush_oi_pct == 1.8

    as_of = int(datetime(2026, 12, 3, 14, 0, tzinfo=timezone.utc).timestamp() * 1000)
    # ATR = 1.0; price = 103.5 is 3.5 ATR above POC=100 (allowed for 1h/4h in v15, blocked for 15m)
    snap_1h_far = _snapshot(as_of, price=103.5)
    z_1h = _zone("BTCUSDT", StructureLevel("1h", "POC", "LONG", as_of - 7_200_000, as_of - 3_600_000,
                                           98.0, 102.0, 100.0, 99.0, 101.0, 4, 0.7, "fixture"), (), 1)
    z_4h = _zone("BTCUSDT", StructureLevel("4h", "POC", "LONG", as_of - 28_800_000, as_of - 14_400_000,
                                           98.0, 102.0, 100.0, 99.0, 101.0, 4, 0.7, "fixture"), (), 1)
    z_15m = _zone("BTCUSDT", StructureLevel("15m", "POC", "LONG", as_of - 1_800_000, as_of - 900_000,
                                            98.0, 102.0, 100.0, 99.0, 101.0, 4, 0.7, "fixture"), (), 1)
    target = _zone("BTCUSDT", StructureLevel("4h", "POC", "SHORT", as_of - 28_800_000, as_of - 14_400_000,
                                             120.0, 124.0, 122.0, 121.0, 123.0, 4, 0.7, "fixture"), (), -1)
    tp1_15m = _zone("BTCUSDT", StructureLevel("15m", "POC", "SHORT", as_of - 1_800_000, as_of - 900_000,
                                              112.0, 114.0, 113.0, 112.5, 113.5, 4, 0.7, "fixture"), (), -1)
    tp1_1h = _zone("BTCUSDT", StructureLevel("1h", "POC", "SHORT", as_of - 7_200_000, as_of - 3_600_000,
                                             113.5, 115.5, 114.5, 114.0, 115.0, 4, 0.7, "fixture"), (), -1)

    anomalies = ({"kind": "price_z", "z_score": -3.5, "ts_ms": as_of - 120_000},)
    diag: dict = {}
    out = dict(
        (z.zone_id, (plan, reason))
        for z, plan, reason in course_decisions(
            snap_1h_far, [z_1h, z_15m, tp1_15m, target], {"15m": 1, "1h": 1, "4h": 1, "1d": 1},
            diagnostics=diag, recent_anomalies=anomalies, oi_chg_15m=-0.5, futures_cvd_15m=-100.0,
        )
    )
    out_4h = dict(
        (z.zone_id, (plan, reason))
        for z, plan, reason in course_decisions(
            snap_1h_far, [z_4h, tp1_1h, target], {"15m": 1, "1h": 1, "4h": 1, "1d": 1},
            recent_anomalies=anomalies, oi_chg_15m=-0.5, futures_cvd_15m=-100.0,
        )
    )
    # 1h FRESH limit (3.5 ATR <= 4 ATR) & 4h limit survive with ADVERSE_FLUSH_CONTEXT; 15m (>2 ATR or flush) rejected
    assert out[z_1h.zone_id][0] is not None and out[z_1h.zone_id][1] is None, f"1h reason={out[z_1h.zone_id][1]}"
    assert out_4h[z_4h.zone_id][0] is not None and out_4h[z_4h.zone_id][1] is None, f"4h reason={out_4h[z_4h.zone_id][1]}"
    assert diag[z_1h.zone_id]["geometry"]["adverse_flush_context"] is True
    assert diag[z_1h.zone_id]["price_z_age_s"] == 120.0
    assert diag[z_1h.zone_id]["session_tag"] == "NY_OPEN"
    assert out[z_15m.zone_id] == (None, "COURSE_ADVERSE_FLUSH")

    # next_open still hard-rejects under adverse flush
    z_pp = _zone("BTCUSDT", StructureLevel("1h", "PP_TRUE", "LONG", as_of - 7_200_000, as_of - 3_600_000,
                                           98.0, 102.0, 100.1, 99.0, 101.0, 4, 0.7, "fixture"), (), 1)
    z_pp = replace(z_pp, structure=replace(z_pp.structure, retest_at_ms=as_of))
    pp_res = course_decisions(snap_1h_far, [z_pp, tp1_15m, target], {"1h": 1, "4h": 1, "1d": 1}, recent_anomalies=anomalies)
    assert dict((z.zone_id, reason) for z, _, reason in pp_res)[z_pp.zone_id] == "COURSE_ADVERSE_FLUSH"

    # Distance limits: 1h rejects at 4.5 ATR, 4h accepts 4.5 ATR and rejects 5.5 ATR
    snap_45 = _snapshot(as_of, price=104.5)
    res_1h_45 = dict((z.zone_id, reason) for z, _, reason in course_decisions(snap_45, [z_1h, tp1_15m, target], {"1h": 1, "4h": 1, "1d": 1}))
    res_4h_45 = dict((z.zone_id, reason) for z, _, reason in course_decisions(snap_45, [z_4h, tp1_1h, target], {"1h": 1, "4h": 1, "1d": 1}))
    assert res_1h_45[z_1h.zone_id] == "COURSE_ENTRY_TOO_FAR"
    assert res_4h_45[z_4h.zone_id] is None

    snap_55 = _snapshot(as_of, price=105.5)
    res_55 = dict((z.zone_id, reason) for z, _, reason in course_decisions(snap_55, [z_4h, tp1_1h, target], {"1h": 1, "4h": 1, "1d": 1}))
    assert res_55[z_4h.zone_id] == "COURSE_ENTRY_TOO_FAR"

    # BASE_ON_BASE buffer capped at min(0.05 * entry, 0.15 * W) even if fraction=0.20 and large base width
    primary = _zone("BTCUSDT", StructureLevel("1h", "POC", "LONG", 0, 3_600_000, 95.0, 105.0, 100.0, 99.0, 101.0, 4, 0.7, "fixture"), (), 1)
    wide_base = _zone("BTCUSDT", StructureLevel("4h", "POC", "LONG", 0, 14_400_000, 45.0, 95.0, 94.0, 93.0, 95.0, 4, 0.7, "fixture"), (), 1)
    geom = _nested_geometry(primary, [primary, wide_base], 1, 5.0, 0.01, 0.20, 100.0, 94.0, 130.0, 0.001)
    # Cap: min(0.05 * 100 = 5.0, 0.15 * 50 = 7.5) = 5.0 -> 45.0 - 5.0 = 40.0 (not 45.0 - 0.20*50 = 35.0)
    assert geom["base_on_base"]["sl"] == 40.0


def test_session_tag_utc_cvd_oi_tags_and_reclaim_metrics():
    assert session_tag_utc(int(datetime(2026, 12, 3, 2, 0, tzinfo=timezone.utc).timestamp() * 1000)) == "ASIA"
    assert session_tag_utc(int(datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc).timestamp() * 1000)) == "LONDON_OPEN"
    assert session_tag_utc(int(datetime(2026, 12, 3, 15, 0, tzinfo=timezone.utc).timestamp() * 1000)) == "NY_OPEN"
    assert session_tag_utc(int(datetime(2026, 12, 3, 21, 0, tzinfo=timezone.utc).timestamp() * 1000)) == "OFF_HOURS"

    end_ms = 3_600_000
    # Heavy selling delta (taker_buy = 2000 out of 10000 -> -6000 per min), price stays flat (100 -> 100.1)
    abs_bars = tuple(
        Candle(end_ms - (20 - i) * MINUTE, 100.0, 100.2, 99.9, 100.05, 100.0, 10_000.0, 2_000.0)
        for i in range(20)
    )
    sup_zone = Zone("z-sup", "BTCUSDT", 99.5, 100.2, "support", 1, (), (), 0, None, None, True)
    oi_samples = ((end_ms - 20 * 3_600_000, 1000.0), (end_ms - 10 * 3_600_000, 1500.0), (end_ms, 1050.0))
    res_abs = classify_cvd_oi_tags(_snapshot(end_ms, candles_1m=abs_bars), oi_samples, (sup_zone,))
    assert res_abs["cvd_pattern"] == "CVD_ABSORPTION"
    assert res_abs["oi_round_trip_pct"] == 90.0
    assert res_abs["oi_round_trip_80"] is True

    # BreakoutUpdate reclaim_bars & reclaim_displacement_atr
    w = ZoneWatch("BTCUSDT", "z1", "1h", "support", 100.0, 0, 0)
    bar1 = Candle(0, 100.0, 100.2, 99.0, 99.2, 500.0, 50_000.0, 20_000.0)
    w, upd1 = observe_breakout(w, bar1, atr=2.0, volume_spike=True, oi_qty=100.0)
    assert upd1 is None and w.status == "SWEEP_PENDING" and w.sweep_start_ms == MINUTE
    bar2 = Candle(MINUTE, 99.2, 101.5, 99.2, 101.0, 500.0, 50_000.0, 35_000.0)
    w, upd2 = observe_breakout(w, bar2, atr=2.0, volume_spike=False, oi_qty=100.0)
    assert upd2 is not None and upd2.kind == "RECLAIMED"
    assert upd2.reclaim_bars == 2
    assert upd2.reclaim_displacement_atr == 0.5


def test_feed_oi_retention_pump_oi_adv_grid_kill_switch_and_watchdog():
    feed = MarketFeed(top_n=3)
    now_ms = 30 * 3_600_000
    feed._append_binance_oi_qty("BTCUSDT", now_ms - 25 * 3_600_000, 1000.0)
    feed._append_binance_oi_qty("BTCUSDT", now_ms - 12 * 3_600_000, 1200.0)
    feed._append_binance_oi_qty("BTCUSDT", now_ms, 1500.0)
    kept = feed._binance_oi_qty["BTCUSDT"]
    assert now_ms - 25 * 3_600_000 in kept  # 26h retention keeps >= 24h baseline!

    # PumpDump oi_to_adv_24h gating low OI/ADV on SQUEEZE_FUEL_ACTIVE while letting high OI/ADV through
    engine = PumpDumpEngine()
    st = engine.get_state("FIGHTUSDT")
    st.phase = "COMPRESSION"
    st.range_low, st.range_high = 98.0, 102.0
    feat_low = PumpDumpFeatures(
        symbol="FIGHTUSDT", as_of_ms=960_000, price_last=104.0, bid1=103.9, ask1=104.1, is_perp_only=False,
        comp_count=8, compression_started_at_ms=0, range_high=102.0, range_low=98.0, range_mid=100.0,
        rvol_15m=4.0, vol_z_15m=3.0, eff_ratio=0.7, upper_wick=0.1, oi_coin=100.0, oi_usd=1_000.0,
        oi_chg_15m=6.0, oi_chg_1h=8.0, oi_chg_4h=12.0, funding_raw=-0.001, funding_8h_norm=-0.001,
        funding_interval_h=8, funding_window_tag="MID_CYCLE", sec_to_funding=3600,
        perp_norm_delta_15m=0.3, spot_norm_delta_15m=0.2, liq_short_5m_usd=0.0, liq_long_5m_usd=0.0,
        top_pos_ls_ratio=1.0, global_acc_ls_ratio=1.0, spread_bps=5.0, obi_20=0.2, lvi_bid=1.0,
        last_closed_15m=Candle(60_000, 101.0, 105.0, 100.5, 104.0, 5000.0, 500_000.0, 400_000.0),
        piv_low=99.0, piv_high=103.0, quote_volume_5m=200_000.0, adv_24h=100_000_000.0,
        oi_to_adv_24h=0.01,
    )
    engine.evaluate_features("FIGHTUSDT", 960_000, feat_low)
    assert st.fuel_state is None

    # Grid direction NEUTRAL for chop & Kill-Switch detection
    chop = ScreenerMetrics(
        asset_key="UNI", as_of_ms=100_000, candle_count=72, close=4.64, atr=0.18, natr=3.78,
        er=0.01, adx=23.1, range_low=4.4, range_high=4.9, range_pos_pct=49.8, max_wick_pct=1.2,
        volume_24h_usdt=Decimal("80000000"), spread_pct=0.02, bingx_funding_rate=0.0001,
        bingx_funding_as_of_ms=99_000, oi_change_24h_pct=2.0, oi_status="OK",
        bingx_tick_size=Decimal("0.001"), bingx_min_notional_usdt=Decimal("5"),
        bingx_contract_size=Decimal("1"),
        bingx_max_leverage=Decimal("20"), ema21=4.73,
    )
    assert classify_direction(chop) == "NEUTRAL"
    assert classify_metrics(chop).classification == "BOTH_READY"

    kill_events = detect_grid_kill_switches(
        [{"symbol": "UNI", "classification": "BOTH_READY"}],
        [{"symbol": "UNI", "classification": "SKIP", "reject_reasons": ["RE_IGNITION_WATCH"], "as_of_ms": 200_000}],
    )
    assert len(kill_events) == 1
    alert_txt = format_grid_kill_switch_alert(kill_events[0])
    assert "Стоп-сигнал Grid" in alert_txt
    assert "BOTH_READY" not in alert_txt
    assert "RE_IGNITION_WATCH" not in alert_txt

    # Watchdog deduplication + 2x lag streak
    monitor = WatchdogAlertMonitor(cooldown_ms=1_200_000)
    assert monitor.check({"ok": True, "spot_stale_count": 0, "loop_lag_p95_ms": 250.0}, 10_000) == []
    assert monitor.check({"ok": True, "spot_stale_count": 0, "loop_lag_p95_ms": 260.0}, 40_000) == []
    due = monitor.check({"ok": True, "spot_stale_count": 0, "loop_lag_p95_ms": 260.0}, 70_000)
    assert len(due) == 1 and due[0][0] == "loop_lag"
    assert monitor.check({"ok": True, "spot_stale_count": 0, "loop_lag_p95_ms": 260.0}, 100_000) == []


def test_stats_session_cohorts_and_card_rendering(tmp_path):
    from fastapi.testclient import TestClient

    repo = SQLiteRepo(tmp_path / "stats.db")
    asyncio.run(repo.initialize())
    app = create_app(db_path=tmp_path / "stats.db", initialize_db=False, projections_only=True)
    with TestClient(app) as client:
        data = client.get("/api/stats").json()
        assert data["logic_version"] == SIGNAL_LOGIC_VERSION
        assert set(data["session_cohorts"]) == {"ASIA", "LONDON_OPEN", "NY_OPEN", "OFF_HOURS", "WEEKEND"}

    card = render_course_card({
        "signal_id": "v15-card", "symbol": "BTCUSDT", "direction": "LONG", "state": "PENDING",
        "formed_at_ms": 60_000, "triggered_at_ms": 60_000, "entry_price": 100, "sl_price": 98,
        "tp1_price": 104, "tp2_price": 110, "rr_net": 5,
        "setup": {"setup_kind": "POC", "structure_tf": "4h", "entry_mode": "limit",
                  "context_snapshot": {"geometry": {"adverse_flush_context": True, "session_tag": "NY_OPEN"},
                                       "context_tags": {"cvd_pattern": "CVD_ABSORPTION", "oi_round_trip_80": True}}},
    }, tick_size=0.01, market_price=102)
    assert "ADVERSE_FLUSH_CONTEXT" in card
    assert "NY_OPEN" in card


def test_course_v16_core_freshness_active_symbol_decoupling_and_track_c_be_1r(tmp_path):
    from core.types import Candle, SignalPlan, StructureLevel, Zone
    from delivery.tg_bot import caption_units
    from engine.course_structure import zone_freshness
    from execution.signal_book import SignalBook

    # 1. Core-touch freshness: outer-edge touch (<15% into VA) preserves FRESH; core touch -> WEAKENED; reaction >=1.5W -> USED
    meta = StructureLevel(
        timeframe="1h", kind="POC", direction="LONG",
        poc=100.0, value_low=99.0, value_high=101.0, base_low=98.0, base_high=102.0,
        contacts=4, volume_share=0.7,
        wick_low=98.0, wick_high=102.0, started_at_ms=0, breakout_at_ms=3_600_000,
        profile_method="typical_price_1m_quote_volume", minute_coverage_pct=100.0,
    )
    # Outer edge touch at 100.9 (> core_near = 100.7) -> stays FRESH
    st1, _ = zone_freshness(meta, (Candle(3_600_000, 102.0, 103.0, 100.9, 102.5, 10.0),), 1)
    assert st1 == "FRESH"
    # Core touch at 100.2 (<= 100.7) -> WEAKENED
    st2, _ = zone_freshness(meta, (Candle(3_600_000, 102.0, 102.5, 100.2, 101.5, 10.0),), 1)
    assert st2 == "WEAKENED"
    # Confirmed reaction >= 1.5 * (101 - 98) = 4.5 above 101 -> 105.6 -> USED
    st3, _ = zone_freshness(meta, (
        Candle(3_600_000, 102.0, 102.5, 100.2, 101.5, 10.0),
        Candle(7_200_000, 101.5, 106.0, 101.4, 105.5, 10.0),
    ), 1)
    assert st3 == "USED"

    # 2. COURSE_ACTIVE_SYMBOL decoupling: 1h PENDING allowed alongside far 4h PENDING (>=3 ATR), cancelled on fill
    async def exercise_decoupling_and_track_c():
        repo = SQLiteRepo(tmp_path / "v16.db")
        await repo.initialize()
        try:
            z4 = Zone("z4", "BTCUSDT", 90.0, 91.0, "support", 1.0, (), (), 0, None, None, True, structure=meta)
            p4 = SignalPlan(
                "sig4h", "BTCUSDT", "TREND_BREAKOUT", "LONG", "PENDING",
                1000, 1000, 90.0, 88.0, 94.0, 98.0, 0.001, 3.5, "z4", None,
                "POC", "4h", "4h", "limit", 88.0, 92.0, 2.0,
            )
            ctx = lambda: {"data_complete": True, "data_gaps": [], "geometry": {"freshness": "FRESH"}}  # noqa: E731
            assert await repo.admit_signal(z4, p4, 1000, context=ctx) is None
            z1 = Zone("z1", "BTCUSDT", 99.0, 101.0, "support", 1.0, (), (), 0, None, None, True, structure=meta)
            p1 = SignalPlan(
                "sig1h", "BTCUSDT", "TREND_BREAKOUT", "LONG", "PENDING",
                2000, 2000, 100.0, 98.0, 104.0, 108.0, 0.001, 3.5, "z1", None,
                "POC", "1h", "1h", "limit", 98.0, 102.0, 1.0,
            )
            # Distance |100 - 90| = 10 >= 3 * 2.0 (4h ATR) -> admitted!
            assert await repo.admit_signal(z1, p1, 2000, context=ctx) is None
            assert len(await repo.active_signals("BTCUSDT")) == 2

            # SignalBook TRACK_C_BE_1R: reaches +1R (102.1) -> arms BE -> retraces to be_price -> BE exit (0.0 R)
            book = SignalBook(repo)
            await repo.update_signal_state("sig1h", "IN_TRADE", entered_at_ms=3000, entry_fill_px=100.0)
            active = await repo.active_signals("BTCUSDT")
            assert len(active) == 1 and active[0]["signal_id"] == "sig1h"  # sig4h invalidated on fill!
            from dataclasses import replace as dc_replace
            book.open_trade(dc_replace(p1, state="IN_TRADE"), entry_ms=3000, entry_price=100.0, deadline_ms=86_400_000, timeframe_ms=60_000)
            # Bar 1: hits +1.2R (102.5) without hitting TP1 (104) or TP2 (108)
            await book.on_closed_candle("sig1h", Candle(60_000, 100.5, 102.5, 100.2, 102.0, 10.0), as_of_ms=120_000)
            # Bar 2: drops to 99.5 (hits be_price=100.1 for TRACK_C, does NOT hit SL=98 for TRACK_A/B)
            await book.on_closed_candle("sig1h", Candle(120_000, 102.0, 102.0, 99.5, 99.6, 10.0), as_of_ms=180_000)
            # Bar 3: hits TP2=108 for TRACK_A/B
            res = await book.on_closed_candle("sig1h", Candle(180_000, 99.6, 108.5, 99.5, 108.2, 10.0), as_of_ms=240_000)
            assert res is not None
            assert res["track_c"].exit_reason == "BE"
            assert res["track_b"].exit_reason == "TP2"
        finally:
            await repo.close()

    asyncio.run(exercise_decoupling_and_track_c())

    # 3. COUNTER_TREND card rendering
    ct_card = render_course_card({
        "signal_id": "v16-ct", "symbol": "ETHUSDT", "direction": "LONG", "state": "PENDING",
        "formed_at_ms": 60_000, "triggered_at_ms": 60_000, "entry_price": 3000, "sl_price": 2950,
        "tp1_price": 3100, "tp2_price": 3200, "rr_net": 3.8,
        "setup": {"setup_kind": "POC", "structure_tf": "1h", "entry_mode": "limit",
                  "context_snapshot": {"geometry": {"counter_trend": True}, "context_tags": {}}},
    }, tick_size=0.1, market_price=3020)
    assert "Контртренд" in ct_card
    assert caption_units(ct_card) <= 750

    # 4. PP_EARLY disabled on 4h and MAX_STOP_ATR_BY_TF allows up to 4.5 ATR on 1h/4h (within 5% cap)
    from core.types import MarketSnapshot
    from strategies.course import MAX_STOP_ATR_BY_TF, course_decisions

    assert MAX_STOP_ATR_BY_TF == {"15m": 3.0, "1h": 4.5, "4h": 4.5}
    h4_ms = 4 * 3_600_000
    bars_4h = tuple(
        Candle(i * h4_ms, 100.0, 101.0, 99.0, 100.0, 10.0, 1000.0, 500.0)
        for i in range(30)
    )
    snap_4h = MarketSnapshot(
        symbol="BTCUSDT", as_of_ms=30 * h4_ms, price=102.0, price_ts_ms=30 * h4_ms,
        tick_size=0.1, atr_4h=1.0, candles_4h=bars_4h,
    )
    pp_early_4h = StructureLevel(
        timeframe="4h", kind="PP_EARLY", direction="LONG",
        poc=100.0, value_low=99.5, value_high=100.5, base_low=98.0, base_high=101.0,
        contacts=3, volume_share=0.5, wick_low=98.0, wick_high=101.0,
        started_at_ms=0, breakout_at_ms=25 * h4_ms, profile_method="pivot_wick",
    )
    z_4h = Zone("z4_early", "BTCUSDT", 99.5, 100.5, "support", 1.0, (), (), 0, None, None, True, structure=pp_early_4h)
    res_4h = course_decisions(snap_4h, [z_4h], {"4h": 1})
    assert res_4h[0][1] is None and res_4h[0][2] == "COURSE_PP_EARLY_4H_DISABLED"


def test_course_base_on_base_checks_the_final_limit_entry():
    stamp = 3600_000 * 500
    primary = _zone("BTCUSDT", StructureLevel(
        "1h", "PP_EARLY", "LONG", stamp - 7_200_000, stamp - 3_600_000,
        98.8, 102, 100, 99.5, 100.5, 4, .7, "fixture",
    ), (), 1)
    nested = _zone("BTCUSDT", StructureLevel(
        "1h", "POC", "LONG", stamp - 10_800_000, stamp - 7_200_000,
        95.8, 98.7, 98.4, 98.1, 98.6, 4, .7, "fixture",
    ), (), 1)
    tp1_mid = _zone("BTCUSDT", StructureLevel(
        "15m", "POC", "SHORT", stamp - 1_800_000, stamp - 900_000,
        104, 105, 104.5, 104.2, 104.8, 4, .7, "fixture",
    ), (), -1)
    target = _zone("BTCUSDT", StructureLevel(
        "4h", "POC", "SHORT", stamp - 28_800_000, stamp - 14_400_000,
        109, 113, 111, 110, 112, 4, .7, "fixture",
    ), (), -1)
    levels = [primary, nested, tp1_mid, target]
    valid_diag = {}
    valid = next(item for item in course_decisions(
        _snapshot(stamp, price=100.1), levels, {"4h": 1, "1d": 1}, diagnostics=valid_diag,
    ) if item[0] == primary)
    assert valid[2] is None
    assert valid[1].entry == 98.4
    geometry = valid_diag[primary.zone_id]["geometry"]
    assert geometry["tp2_dist_atr"] == abs(valid[1].tp2 - valid[1].entry)
    assert geometry["protective_boundary"] == 95.8
    assert abs(valid[1].sl - (geometry["protective_boundary"] - geometry["stop_buffer"])) < 1e-8
    blocked = next(item for item in course_decisions(
        _snapshot(stamp, price=103), levels, {"4h": 1, "1d": 1},
    ) if item[0] == primary)
    assert blocked[1:] == (None, "COURSE_ENTRY_TOO_FAR")


def test_course_weakened_waits_for_protected_retest_and_uses_next_open():
    stamp = 3600_000 * 500
    meta = StructureLevel(
        "1h", "POC", "LONG", stamp-7_200_000, stamp-3_600_000, 98, 102, 100, 99.9, 100.15, 4, .7, "fixture",
    )
    t = _zone("BTCUSDT", StructureLevel(
        "4h", "POC", "SHORT", stamp-28_800_000, stamp-14_400_000, 111, 114, 112, 111, 113, 4, .7, "fixture",
    ), (), -1)
    approach = Candle(stamp-7_200_000, 100.4, 100.7, 100.2, 100.3, 100)
    retest = Candle(stamp-3_600_000, 100.3, 100.5, 99.9, 100.25, 100)
    snap = _snapshot(stamp, price=100.3)
    snap = replace(snap, candles_1h=(*snap.candles_1h[:-2], approach, retest))
    z = _zone("BTCUSDT", meta, (approach, retest), 1)
    assert z.structure.freshness == "WEAKENED" and z.structure.retest_at_ms == stamp
    awaiting = replace(z, structure=replace(z.structure, retest_at_ms=None))
    diag = {}
    assert next(r for r in course_decisions(
        snap, [awaiting, t], {"4h": 1, "1d": 1}, diagnostics=diag,
    ) if r[0] == awaiting)[2] == "COURSE_WATCH_CONFIRMATION"
    assert diag[awaiting.zone_id]["watch_confirmation"]["state"] == "awaiting_retest"
    accepted = next(r for r in course_decisions(snap, [z, t], {"4h": 1, "1d": 1}) if r[0] == z)
    assert accepted[2] is None
    assert accepted[1].entry_mode == "next_open"


def test_course_diagnostics_distinguishes_evaluations_and_latest_zone_decision():
    from strategies.diagnostics import StrategyRejectDiagnostics

    diag = StrategyRejectDiagnostics(window_ms=100)
    first = {"zone_id": "one", "reject_reason": "COURSE_ENTRY_TOO_FAR"}
    second = {"zone_id": "two", "reject_reason": "COURSE_WATCH_CONFIRMATION"}
    diag.record(100, {"TREND_BREAKOUT": {"COURSE_ENTRY_TOO_FAR": 1}}, zone_decisions=[first])
    diag.record(120, {"TREND_BREAKOUT": {"COURSE_ENTRY_TOO_FAR": 1}}, zone_decisions=[first])
    diag.record(160, {"TREND_BREAKOUT": {"MATCHED": 1, "COURSE_WATCH_CONFIRMATION": 1}},
                zone_decisions=[dict(first, reject_reason=None), second])
    result = diag.snapshot(as_of_ms=160)
    assert result["evaluations"] == 4
    assert result["top_rejections"][0]["count"] == 2
    assert result["unique_zones"]["evaluated"] == 2
    assert result["unique_zones"]["matched"] == 1
    assert [r["code"] for r in result["unique_zones"]["top_rejections"]] == ["COURSE_WATCH_CONFIRMATION"]
    assert diag.snapshot(as_of_ms=261)["unique_zones"]["evaluated"] == 0
