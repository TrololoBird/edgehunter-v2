import asyncio
import json

from app import BREAKOUT_BATCH_MS, EdgeHunterApp
from core.types import Candle
from delivery.course_card import _money, _percent, with_market_context
from delivery.minute_card import render_macro_rebound_card, render_pump_dump_card, render_zone_breakout_card
from delivery.tg_bot import caption_units
from engine.detectors.minute_impulse import MajorMove, major_move_allowed
from engine.detectors.pump_dump import PumpDumpEngine, PumpDumpFeatures
from engine.detectors.zone_watch import ZoneWatch, observe_breakout
from snapshot.store import TIMEFRAME_MS
from storage.sqlite_repo import SQLiteRepo


def test_zone_watch_separates_displaced_reclaimed_and_early_watch_cards():
    displaced_card = render_zone_breakout_card("VANAUSDT", {
        "kind": "DISPLACED", "side": "support", "level_tf": "4h",
        "support": 0.5983, "price": 0.5564, "sweep_extreme": 0.5528,
    }, tick_size=0.0001)
    assert "WATCH" not in displaced_card
    assert "Сквиз до" not in displaced_card
    assert "Пробой 4h уровня" in displaced_card
    assert "Закрытие 1m: 0.5564" in displaced_card
    assert "Экстремум 0.5528" in displaced_card

    reclaimed_card = render_zone_breakout_card("ETHUSDT", {
        "kind": "RECLAIMED", "side": "support", "level_tf": "1h",
        "support": 3000.0, "price": 3015.0, "sweep_extreme": 2980.0,
    }, tick_size=0.1)
    assert "WATCH" not in reclaimed_card
    assert "Ложный пробой 1h уровня" in reclaimed_card
    assert "Закрытие 1m: 3015.0" in reclaimed_card
    assert "Сквиз до 2980.0" in reclaimed_card

    watch_card = render_zone_breakout_card("BTCUSDT", {
        "kind": "SWEEP_WATCH", "side": "resistance", "level_tf": "1h",
        "support": 95000.0, "price": 95100.0, "sweep_extreme": 95250.0,
    }, tick_size=0.1)
    assert "Наблюдение у 1h уровня" in watch_card

    # 10s batch coalesce (eliminates 3-minute XX:03 lag)
    assert BREAKOUT_BATCH_MS == 10_000


def test_zone_watch_saves_latency_timestamps_and_displaced_status(tmp_path):
    w4 = TIMEFRAME_MS["4h"]
    state = ZoneWatch("VANAUSDT", "z4h", "4h", "support", 0.5983, last_ms=w4, zone_close_ms=0, outer_boundary=0.595)
    zone_close = Candle(0, 0.60, 0.605, 0.5528, 0.5564, 10_000.0, 5_800.0, 2_000.0)
    next_state, upd = observe_breakout(state, None, atr=0.02, zone_close=zone_close)
    assert next_state.status == "DISPLACED"
    assert upd is not None and upd.status == "DISPLACED" and upd.kind == "DISPLACED"

    async def exercise():
        repo = SQLiteRepo(tmp_path / "zw.db")
        await repo.initialize()
        try:
            await repo.save_zone_watches([(next_state, upd)], observed_ms=w4 + 5_000, retired=())
            pending = await repo.pending_zone_alerts()
            assert len(pending) == 1
            ev = json.loads(pending[0]["event_json"])
            assert ev["status"] == "DISPLACED"
            assert ev["detected_at_ms"] == w4 + 5_000
            assert ev["bar_close_ms"] == w4
        finally:
            await repo.close()

    asyncio.run(exercise())


def test_compression_phase_invalidated_on_breakdown_and_fresh_phase_context(tmp_path):
    eng = PumpDumpEngine()
    st = eng.get_state("VANAUSDT")
    st.phase = "COMPRESSION"
    st.range_low = 0.5983
    st.range_high = 0.6150
    st.base_price = 0.6050
    w15 = TIMEFRAME_MS["15m"]
    bar = Candle(w15, 0.6000, 0.6010, 0.5528, 0.5564, 50_000.0, 28_000.0, 8_000.0)
    feat = PumpDumpFeatures(
        symbol="VANAUSDT", as_of_ms=2 * w15,
        price_last=0.5564, bid1=0.5563, ask1=0.5565, is_perp_only=False,
        comp_count=12, range_high=0.6150, range_low=0.5500, range_mid=0.5825,
        rvol_15m=1.4, vol_z_15m=1.2, eff_ratio=0.8, upper_wick=0.05,
        oi_coin=1_000_000.0, oi_usd=556_400.0, oi_chg_15m=0.5, oi_chg_1h=-1.0, oi_chg_4h=2.0,
        funding_raw=0.0001, funding_8h_norm=0.0001, funding_interval_h=8.0,
        funding_window_tag="NORMAL", sec_to_funding=3600,
        perp_norm_delta_15m=-0.25, spot_norm_delta_15m=-0.20,
        liq_short_5m_usd=0.0, liq_long_5m_usd=10_000.0,
        top_pos_ls_ratio=1.2, global_acc_ls_ratio=1.1,
        spread_bps=3.6, obi_20=-0.1, lvi_bid=0.0,
        last_closed_15m=bar, piv_low=None, piv_high=None,
    )
    eng.evaluate_features("VANAUSDT", 2 * w15, feat)
    assert st.phase == "NEUTRAL"

    # Also test live app._fresh_phase_context invalidation when cached phase is stale COMPRESSION
    app = EdgeHunterApp(db_path=tmp_path / "phase.db", parquet_path=tmp_path / "pq")
    st_live = app.pump_dump_engine.get_state("VANAUSDT")
    st_live.phase = "COMPRESSION"
    st_live.range_low = 0.5983
    st_live.range_high = 0.6150
    st_live.base_price = 0.6050
    ctx = app._fresh_phase_context("VANAUSDT", 0.5564, breakout_item={"kind": "DISPLACED"})
    assert ctx["phase"] == "NEUTRAL"


def test_major_move_filters_sol_flip_flops_and_rebound_dedup():
    m = 60_000
    sol = MajorMove(15, 2.5, 100.0, 102.5, 60 * m)
    assert major_move_allowed("SOLUSDT", sol, {}, allow_sol=False) is False
    assert major_move_allowed("SOLUSDT", sol, {}, allow_sol=True) is True

    # Anti flip-flop: LONG at 60m blocks SHORT at 75m (< 25m), allows SHORT at 86m (>= 25m)
    cooldowns = {("BTCUSDT", "LONG"): 60 * m}
    btc_short_early = MajorMove(15, -1.2, 100.0, 98.8, 75 * m)
    btc_short_late = MajorMove(15, -1.2, 100.0, 98.8, 86 * m)
    assert major_move_allowed("BTCUSDT", btc_short_early, cooldowns) is False
    assert major_move_allowed("BTCUSDT", btc_short_late, cooldowns) is True

    # Dedup upward bounce with recent V-rebound <= 20m
    btc_long = MajorMove(15, 1.3, 98.0, 99.27, 90 * m)
    assert major_move_allowed("BTCUSDT", btc_long, {}, recent_rebound_ms=80 * m) is False
    assert major_move_allowed("BTCUSDT", btc_long, {}, recent_rebound_ms=65 * m) is True


def test_telegram_signs_use_non_breaking_joiners_and_bound_caption():
    assert "\u2060" in _money(-18_300.0, signed=True)
    assert "\u2060" in _money(77_900.0, signed=True)
    assert "\u2060" in _percent(-7.0, signed=True)
    ctx_text = with_market_context(
        "Тест",
        {"phase": "NEUTRAL", "oi_chg_15m": -1.25, "spot_cvd_15m": -84_400.0, "futures_cvd_15m": 77_900.0},
    )
    assert "-\u2060$\u206084.4K" in ctx_text
    assert "+\u2060$\u206077.9K" in ctx_text

    card = render_macro_rebound_card({
        "symbol": "BTCUSDT", "pair_symbol": "ETHUSDT", "subtype": "SYNC_V_REBOUND",
        "entry_price": 94500.0, "flush_high": 95800.0, "flush_low": 93900.0,
        "bounce_pct": 0.64, "reclaim_ratio": 0.55,
        "dp_15m": -1.2, "dp_30m": -1.6, "price_z_30m": -3.1,
        "delta_cvd_spot": 420_000.0, "delta_cvd_perp": -120_000.0,
        "oi_flush_chg_pct": -0.45, "oi_bounce_chg_pct": 0.22,
        "obi_binance": 0.25, "obi_bingx": 0.18, "spread_bps": 1.1,
        "pair_status": {"pair_symbol": "ETHUSDT", "synced": True, "reclaim_ratio": 0.51, "delta_cvd_spot": 210_000.0},
        "tags": ["STRUCTURAL_ANCHOR", "SPOT_LED_DEMAND"],
    })
    assert "-\u2060$\u2060120k" in card
    assert caption_units(card) <= 750


def test_pump_dump_card_and_market_context_ux_fixes():
    from types import SimpleNamespace

    pd_sig = SimpleNamespace(
        symbol="BTWUSDT",
        signal_type="ORGANIC_OR_RESTART_EXPANSION",
        direction="LONG",
        price_last=0.04215,
        pump_pct_from_base=80.5,
        rvol_15m=3.42,
        oi_chg_15m=-0.34,
        funding_8h_norm=-0.0012,
        soft_score=2,
        funding_window_tag="POST_15M",
        rules_matched=("UNSUPPORTED_PUMP", "EARLY_IGNITION"),
    )
    state = SimpleNamespace(tags=("UNSUPPORTED_PUMP",))
    body = render_pump_dump_card(pd_sig, state)
    full = with_market_context(
        body,
        {
            "phase": "EXPANSION",
            "oi_chg_15m": -0.76,
            "spot_cvd_15m": None,
            "futures_cvd_15m": None,
            "bottom_magnet": {"price": 0.038, "layers": ("oi_estimate",)},  # >9% away -> filtered out
            "top_magnet": {"price": 0.043, "layers": ("hyperliquid_fact",)},  # +2.0% -> kept
        },
        anomalies=[{"kind": "price_z", "z_score": -5.40}],
        show_oi=False,
        market_price=0.04215,
    )
    assert "(LONG)" not in full
    assert "Перегретый памп" in full
    assert "ORGANIC_OR_RESTART_EXPANSION" not in full
    assert "UNSUPPORTED_PUMP" not in full
    assert "POST_15M" not in full
    assert "Score:" not in full
    assert "Сила сигнала: 2/5" in full
    assert "после фандинга до 15 мин" in full
    assert full.count("ΔOI 15m") == 1
    assert "-0.76%" not in full
    assert "ΔCVD 15m" not in full
    assert "[HL]" not in full and "[оценка OI]" not in full
    assert "0.038" not in full
    assert "0.043" in full and "Hyperliquid" in full
    assert "z=-5.40" not in full
    assert "Фон 30м: После резкого пролива" in full
    assert caption_units(full) <= 750
