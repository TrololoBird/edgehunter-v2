import asyncio
import sqlite3

from fastapi.testclient import TestClient

from core.types import Candle
from delivery.minute_card import render_macro_rebound_card
from delivery.outbox import TelegramOutbox
from delivery.tg_bot import caption_units
from delivery.web_api import create_app
from engine.detectors.macro_rebound import (
    MACRO_REBOUND_HORIZONS,
    MacroReboundEngine,
    MacroReboundInput,
)
from engine.microstructure import evaluate_outcome_horizon
from snapshot.store import FlowPoint, LiquidationPoint
from storage.sqlite_repo import SQLiteRepo

MINUTE = 60_000


def _flow(ts_ms: int, spot_cvd: float | None, futures_cvd: float | None) -> FlowPoint:
    return FlowPoint(ts_ms=ts_ms, spot_cvd=spot_cvd, futures_cvd=futures_cvd, oi_usd=None)


def _liq(ts_ms: int, notional_usd: float) -> LiquidationPoint:
    return LiquidationPoint(ts_ms=ts_ms, price=99.0, notional_usd=notional_usd, side="LONG", layer="cluster")


def _series(
    closes: list[float],
    *,
    start_ts: int = 0,
    start_open: float | None = None,
    lows: dict[int, float] | None = None,
    highs: dict[int, float] | None = None,
    volume: float = 100.0,
) -> tuple[Candle, ...]:
    lows = lows or {}
    highs = highs or {}
    bars: list[Candle] = []
    prev = start_open if start_open is not None else closes[0]
    for i, close in enumerate(closes):
        low = lows.get(i, min(prev, close) - 0.1)
        high = highs.get(i, max(prev, close) + 0.1)
        qvol = close * volume
        bars.append(Candle(
            ts_ms=start_ts + i * MINUTE,
            open=prev,
            high=high,
            low=low,
            close=close,
            volume=volume,
            quote_volume=qvol,
            taker_buy_quote=0.5 * qvol,
        ))
        prev = close
    return tuple(bars)


def _flush_and_reclaim_closes() -> list[float]:
    # 55 quiet bars around 100.0 -> 15m flush down to 98.8 (-1.2% on BTC, -1.2% on ETH)
    quiet = [100.0] * 55
    drop = [99.9, 99.7, 99.5, 99.3, 99.1, 98.95, 98.85, 98.8]
    return quiet + drop


def test_macro_rebound_arming_dynamic_low_and_ttl():
    eng = MacroReboundEngine()
    # Mild drop (-0.4%) stays IDLE for BTCUSDT (needs <= -0.8% 15m)
    mild = _series([100.0] * 40 + [99.6] * 15)
    ev = eng.step_symbol(MacroReboundInput(
        symbol="BTCUSDT",
        bar_close_ms=len(mild) * MINUTE,
        bars_1m=mild,
        spread_bps=1.5,
    ))
    assert ev == []
    assert eng.get_state("BTCUSDT").phase == "IDLE"

    # ETHUSDT -0.9% stays IDLE (needs <= -1.1%), -1.15% arms FLUSH_ARMED
    mild_eth = _series([100.0] * 40 + [99.1] * 15)
    assert eng.step_symbol(MacroReboundInput(
        symbol="ETHUSDT", bar_close_ms=len(mild_eth) * MINUTE, bars_1m=mild_eth, spread_bps=1.5,
    )) == []
    assert eng.get_state("ETHUSDT").phase == "IDLE"

    # Flush drop <= -0.8% arms FLUSH_ARMED and sets flush_high / flush_low
    closes = _flush_and_reclaim_closes()
    bars = _series(
        closes,
        highs={54: 100.4},
        lows={len(closes) - 1: 98.6},
    )
    t_arm = len(bars) * MINUTE
    flows = (
        _flow(t_arm, -500_000.0, -700_000.0),
    )
    oi = ((54 * MINUTE, 1000.0), (t_arm, 995.0))
    eng.step_symbol(MacroReboundInput(
        symbol="BTCUSDT",
        bar_close_ms=t_arm,
        bars_1m=bars,
        flows=flows,
        oi_samples=oi,
        spread_bps=1.5,
    ))
    st = eng.get_state("BTCUSDT")
    assert st.phase == "FLUSH_ARMED"
    assert st.flush_high == 100.4
    assert st.flush_low == 98.6
    assert st.flush_low_ts_ms == t_arm
    assert st.cvd_spot_at_low == -500_000.0

    # Lower low shifts flush_low & resets timer/CVD/OI low anchors
    closes2 = closes + [98.5]
    bars2 = _series(
        closes2,
        highs={54: 100.4},
        lows={len(closes) - 1: 98.6, len(closes2) - 1: 98.3},
    )
    t_low2 = len(bars2) * MINUTE
    flows2 = flows + (
        _flow(t_low2, -600_000.0, -850_000.0),
    )
    oi2 = oi + ((t_low2, 994.0),)
    eng.step_symbol(MacroReboundInput(
        symbol="BTCUSDT",
        bar_close_ms=t_low2,
        bars_1m=bars2,
        flows=flows2,
        oi_samples=oi2,
        spread_bps=1.5,
    ))
    assert st.flush_low == 98.3
    assert st.flush_low_ts_ms == t_low2
    assert st.cvd_spot_at_low == -600_000.0

    # Advance 46 minutes sideways without confirming -> arm TTL expires -> IDLE
    stale = bars2
    for step in range(1, 47):
        ts = len(stale) * MINUTE
        next_bar = Candle(ts, 98.5, 98.6, 98.4, 98.5, 50.0, 4925.0, 2400.0)
        stale = stale + (next_bar,)
        eng.step_symbol(MacroReboundInput(
            symbol="BTCUSDT",
            bar_close_ms=ts + MINUTE,
            bars_1m=stale,
            flows=flows2,
            oi_samples=oi2,
            spread_bps=1.5,
        ))
    assert st.phase == "IDLE"


def test_macro_rebound_gates_and_short_cover_only():
    closes = _flush_and_reclaim_closes()
    bars = _series(closes, highs={54: 100.2}, lows={len(closes) - 1: 98.6})
    t_arm = len(bars) * MINUTE
    flows = (_flow(t_arm, -500_000.0, -800_000.0),)
    oi = ((54 * MINUTE, 1000.0), (t_arm, 995.0))

    # Gate C blocks thin_book_risk / wide spread / crossed_book / data_gaps
    bounce_bar = Candle(t_arm, 98.8, 99.62, 98.75, 99.60, 250.0, 24_900.0, 20_000.0)
    bars_bounce = bars + (bounce_bar,)
    t_bounce = t_arm + MINUTE
    flows_spot_ok = flows + (_flow(t_bounce, -100_000.0, -650_000.0),)
    oi_bounce = oi + ((t_bounce, 999.2),)

    for bad_kwargs in (
        {"thin_book_risk": True, "spread_bps": 1.2},
        {"spread_bps": 9.5},
        {"crossed_book": True, "spread_bps": 1.2},
        {"data_gaps": ("binanceusdm_stale",), "spread_bps": 1.2},
    ):
        eng = MacroReboundEngine()
        eng.step_symbol(MacroReboundInput(
            symbol="BTCUSDT", bar_close_ms=t_arm, bars_1m=bars, flows=flows, oi_samples=oi, spread_bps=1.2,
        ))
        out = eng.step_symbol(MacroReboundInput(
            symbol="BTCUSDT", bar_close_ms=t_bounce, bars_1m=bars_bounce,
            flows=flows_spot_ok, oi_samples=oi_bounce, obi_binance=0.25, **bad_kwargs,
        ))
        assert out == []

    # Gate A blocks weak close (not in top 35% of bar range)
    weak_close_bar = Candle(t_arm, 98.8, 100.3, 98.75, 99.5, 250.0, 24_875.0, 15_000.0)
    eng = MacroReboundEngine()
    eng.step_symbol(MacroReboundInput(
        symbol="BTCUSDT", bar_close_ms=t_arm, bars_1m=bars, flows=flows, oi_samples=oi, spread_bps=1.2,
    ))
    assert eng.step_symbol(MacroReboundInput(
        symbol="BTCUSDT", bar_close_ms=t_bounce, bars_1m=bars + (weak_close_bar,),
        flows=flows_spot_ok, oi_samples=oi_bounce, obi_binance=0.25, spread_bps=1.2,
    )) == []

    # SHORT_COVER_ONLY: delta_cvd_spot <= 0 and oi_bounce_chg_pct <= -0.15 -> stored, NOT sent to TG
    eng_sc = MacroReboundEngine()
    eng_sc.step_symbol(MacroReboundInput(
        symbol="BTCUSDT", bar_close_ms=t_arm, bars_1m=bars, flows=flows, oi_samples=oi, spread_bps=1.2,
    ))
    flows_sc = flows + (_flow(t_bounce, -520_000.0, -400_000.0),)
    oi_sc = oi + ((t_bounce, 993.0),)  # (993/995 - 1)*100 = -0.201% <= -0.15%
    sc_events = eng_sc.step_symbol(MacroReboundInput(
        symbol="BTCUSDT", bar_close_ms=t_bounce, bars_1m=bars_bounce,
        flows=flows_sc, oi_samples=oi_sc, spread_bps=1.2,
    ))
    assert len(sc_events) == 1
    assert sc_events[0].subtype == "SHORT_COVER_ONLY"
    assert sc_events[0].send_to_telegram is False
    assert sc_events[0].is_trade_entry is False
    assert sc_events[0].observation_kind == "V_REBOUND"
    assert eng_sc.get_state("BTCUSDT").phase == "COOLDOWN"


def test_macro_rebound_sync_coalesce_single_cooldown_and_early_reset():
    closes_btc = _flush_and_reclaim_closes()
    bars_btc = _series(closes_btc, highs={54: 100.2}, lows={len(closes_btc) - 1: 98.6})
    t_arm = len(bars_btc) * MINUTE
    # ETHUSDT arms at t_arm - 1m on 15m drop (-1.65% <= -1.1%), then bounces to 198.0 at t_arm (reclaim >= 0.35)
    closes_eth = [200.0] * 54 + [199.4, 198.8, 198.2, 197.6, 197.1, 196.9, 196.7, 196.7]
    bars_eth = _series(closes_eth, highs={53: 200.4}, lows={len(closes_eth) - 1: 196.5})

    flows_btc = (_flow(t_arm, -500_000.0, -700_000.0),)
    flows_eth = (_flow(t_arm - MINUTE, -300_000.0, -450_000.0),)
    oi_btc = ((54 * MINUTE, 1000.0), (t_arm, 995.0))
    oi_eth = ((53 * MINUTE, 1000.0), (t_arm - MINUTE, 993.0))

    # Case 1: Coalesce 60s -> ETH confirms on next closed 1m candle -> SYNC_V_REBOUND
    eng = MacroReboundEngine()
    eng.step_symbol(MacroReboundInput(
        symbol="BTCUSDT", bar_close_ms=t_arm, bars_1m=bars_btc, flows=flows_btc, oi_samples=oi_btc, spread_bps=1.2,
    ))
    eng.step_symbol(MacroReboundInput(
        symbol="ETHUSDT", bar_close_ms=t_arm - MINUTE, bars_1m=bars_eth,
        flows=flows_eth, oi_samples=oi_eth, spread_bps=1.5,
    ))
    eth_partial = Candle(t_arm - MINUTE, 196.7, 198.1, 196.5, 198.0, 200.0, 39_600.0, 25_000.0)
    eng.step_symbol(MacroReboundInput(
        symbol="ETHUSDT", bar_close_ms=t_arm, bars_1m=bars_eth + (eth_partial,),
        flows=flows_eth, oi_samples=oi_eth, spread_bps=1.5,
    ))

    # BTC confirms at t_arm + 1m -> enters 60s coalesce window (no immediate emission)
    t_btc_conf = t_arm + MINUTE
    btc_conf_bar = Candle(t_arm, 98.8, 99.65, 98.75, 99.62, 300.0, 29_886.0, 24_000.0)
    flows_btc2 = flows_btc + (_flow(t_btc_conf, -50_000.0, -650_000.0),)
    oi_btc2 = oi_btc + ((t_btc_conf, 999.5),)
    ev1 = eng.step_symbol(MacroReboundInput(
        symbol="BTCUSDT",
        bar_close_ms=t_btc_conf,
        bars_1m=bars_btc + (btc_conf_bar,),
        flows=flows_btc2,
        oi_samples=oi_btc2,
        liquidations=(_liq(t_arm, 300_000.0),),
        obi_binance=0.22,
        spread_bps=1.2,
        structural_anchor=True,
    ))
    assert ev1 == []

    # ETH confirms at t_arm + 2m (= t_btc_conf + 60s) -> SYNC_V_REBOUND!
    t_eth_conf = t_btc_conf + MINUTE
    eth_conf_bar = Candle(t_btc_conf, 198.0, 199.15, 197.9, 199.10, 400.0, 79_640.0, 60_000.0)
    flows_eth2 = flows_eth + (_flow(t_eth_conf, -50_000.0, -400_000.0),)
    oi_eth2 = oi_eth + ((t_eth_conf, 999.0),)
    ev2 = eng.step_symbol(MacroReboundInput(
        symbol="ETHUSDT",
        bar_close_ms=t_eth_conf,
        bars_1m=bars_eth + (eth_partial, eth_conf_bar),
        flows=flows_eth2,
        oi_samples=oi_eth2,
        obi_bingx=0.20,
        spread_bps=1.4,
    ))
    assert len(ev2) == 1
    sync_ev = ev2[0]
    assert sync_ev.subtype == "SYNC_V_REBOUND"
    assert sync_ev.send_to_telegram is True
    assert sync_ev.pair_symbol == "ETHUSDT"
    assert sync_ev.pair_status and sync_ev.pair_status["synced"] is True
    assert {"STRUCTURAL_ANCHOR", "OI_ROUND_TRIP_80", "SPOT_LED_DEMAND", "DELEVERAGED_BOUNCE"}.issubset(set(sync_ev.tags))
    card_sync = render_macro_rebound_card(sync_ev)
    assert "SYNC V-REBOUND" in card_sync
    assert caption_units(card_sync) <= 750

    # Early cooldown reset test on BTCUSDT: minor low (98.5 > 98.6 * 0.997 = 98.3042) stays COOLDOWN;
    # breaking <= 98.3042 resets COOLDOWN early back into FLUSH_ARMED.
    assert eng.get_state("BTCUSDT").phase == "COOLDOWN"
    no_break_bars = bars_btc + (btc_conf_bar,) + _series(
        [99.4, 99.1, 98.9, 98.6], start_ts=t_btc_conf, start_open=99.62, lows={3: 98.5},
    )
    eng.step_symbol(MacroReboundInput(
        symbol="BTCUSDT", bar_close_ms=t_btc_conf + 4 * MINUTE, bars_1m=no_break_bars, spread_bps=1.2,
    ))
    assert eng.get_state("BTCUSDT").phase == "COOLDOWN"

    break_bars = no_break_bars + (Candle(t_btc_conf + 4 * MINUTE, 98.6, 98.65, 98.2, 98.25, 200.0, 19_650.0, 5_000.0),)
    eng.step_symbol(MacroReboundInput(
        symbol="BTCUSDT", bar_close_ms=t_btc_conf + 5 * MINUTE, bars_1m=break_bars, spread_bps=1.2,
    ))
    assert eng.get_state("BTCUSDT").phase == "FLUSH_ARMED"
    assert eng.get_state("BTCUSDT").flush_low == 98.2

    # Case 2: SINGLE_V_REBOUND when pair lags after coalesce expiration
    eng_single = MacroReboundEngine()
    eng_single.step_symbol(MacroReboundInput(
        symbol="BTCUSDT", bar_close_ms=t_arm, bars_1m=bars_btc, flows=flows_btc, oi_samples=oi_btc, spread_bps=1.2,
    ))
    eng_single.step_symbol(MacroReboundInput(
        symbol="ETHUSDT", bar_close_ms=t_arm - MINUTE, bars_1m=bars_eth,
        flows=flows_eth, oi_samples=oi_eth, spread_bps=1.5,
    ))
    eng_single.step_symbol(MacroReboundInput(
        symbol="ETHUSDT", bar_close_ms=t_arm, bars_1m=bars_eth + (eth_partial,),
        flows=flows_eth, oi_samples=oi_eth, spread_bps=1.5,
    ))
    assert eng_single.step_symbol(MacroReboundInput(
        symbol="BTCUSDT",
        bar_close_ms=t_btc_conf,
        bars_1m=bars_btc + (btc_conf_bar,),
        flows=flows_btc2,
        oi_samples=oi_btc2,
        obi_binance=0.22,
        spread_bps=1.2,
    )) == []
    expired = eng_single.flush_pending(t_btc_conf + 61_000)
    assert len(expired) == 1
    single_ev = expired[0]
    assert single_ev.subtype == "SINGLE_V_REBOUND"
    assert single_ev.pair_symbol == "ETHUSDT"
    assert single_ev.pair_status and single_ev.pair_status["synced"] is False
    card_single = render_macro_rebound_card(single_ev)
    assert "ETHUSDT" in card_single
    assert caption_units(card_single) <= 750


def test_macro_rebound_sqlite_migration_outbox_outcomes_and_api(tmp_path):
    # Test migration from existing user_version=8 DB -> 9 cleanly
    db_path = tmp_path / "v8_to_v9.sqlite"
    base_repo = SQLiteRepo(db_path)
    asyncio.run(base_repo.initialize())
    asyncio.run(base_repo.close())
    with sqlite3.connect(db_path) as db:
        db.execute("DROP TABLE macro_rebound_outcomes")
        db.execute("DROP TABLE macro_rebound_events")
        db.execute("PRAGMA user_version=8")

    migrated = SQLiteRepo(db_path)
    asyncio.run(migrated.initialize())
    with sqlite3.connect(db_path) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 11
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert {"macro_rebound_events", "macro_rebound_outcomes"}.issubset(tables)

    # Produce a real SYNC_V_REBOUND event and evaluate 15m/1h/4h outcomes + Outbox tg_ack_ms
    closes_btc = _flush_and_reclaim_closes()
    bars_btc = _series(closes_btc, highs={54: 100.2}, lows={len(closes_btc) - 1: 98.6})
    t_arm = len(bars_btc) * MINUTE
    t_conf = t_arm + MINUTE
    btc_conf = Candle(t_arm, 98.8, 99.65, 98.75, 99.62, 300.0, 29_886.0, 24_000.0)
    eng = MacroReboundEngine()
    eng.step_symbol(MacroReboundInput(
        symbol="BTCUSDT",
        bar_close_ms=t_arm,
        bars_1m=bars_btc,
        flows=(_flow(t_arm, -500_000.0, -700_000.0),),
        oi_samples=((54 * MINUTE, 1000.0), (t_arm, 995.0)),
        spread_bps=1.2,
    ))
    events = eng.step_symbol(MacroReboundInput(
        symbol="BTCUSDT",
        bar_close_ms=t_conf,
        bars_1m=bars_btc + (btc_conf,),
        flows=(
            _flow(t_arm, -500_000.0, -700_000.0),
            _flow(t_conf, -100_000.0, -600_000.0),
        ),
        oi_samples=((54 * MINUTE, 1000.0), (t_arm, 995.0), (t_conf, 999.2)),
        obi_binance=0.25,
        spread_bps=1.2,
        structural_anchor=True,
    ))
    assert len(events) == 1
    ev = events[0]

    outbox = TelegramOutbox(repository=migrated)

    async def exercise_repo():
        await migrated.save_macro_rebound_event(ev)
        r1 = await outbox.send(render_macro_rebound_card(ev), topic=None, rebound_signal_id=ev.signal_id)
        r2 = await outbox.send(render_macro_rebound_card(ev), topic=None, rebound_signal_id=ev.signal_id)
        assert r1["outbox_id"] == r2["outbox_id"]
        claimed = await migrated.claim_delivery()
        assert claimed and claimed["id"] == r1["outbox_id"]
        assert await migrated.recover_delivery_claims() == 1
        with sqlite3.connect(db_path) as check_db:
            check_db.row_factory = sqlite3.Row
            status_row = check_db.execute(
                "SELECT tg_delivery_status FROM macro_rebound_events WHERE signal_id=?", (ev.signal_id,),
            ).fetchone()
            assert status_row["tg_delivery_status"] == "AMBIGUOUS"
            # Re-enable SENDING so finish_delivery transitions cleanly to SENT
            check_db.execute("UPDATE delivery_outbox SET state='SENDING' WHERE id=?", (claimed["id"],))
            check_db.commit()
        await migrated.finish_delivery(claimed["id"], "SENT", ack_ms=t_conf + 1500)

        # Synthetic 4h post-signal 1m candles: rises +2.0% then fades to +1.0%
        future_candles = tuple(
            Candle(
                t_conf + i * MINUTE,
                ev.entry_price,
                ev.entry_price * (1.02 if i == 30 else 1.012),
                ev.entry_price * (0.996 if i == 5 else 0.999),
                ev.entry_price * 1.01,
                100.0,
                ev.entry_price * 100.0,
                55.0 * ev.entry_price,
            )
            for i in range(245)
        )
        for label, h_ms in MACRO_REBOUND_HORIZONS.items():
            res = evaluate_outcome_horizon(
                direction=ev.direction,
                entry_price=ev.entry_price,
                candles_1m=future_candles,
                ts_ms=t_conf,
                horizon_ms=h_ms,
                legacy_window=False,
            )
            assert res is not None
            await migrated.record_macro_rebound_outcome(
                ev.signal_id, label, t_conf + h_ms + 1000, ev.entry_price, *res,
            )
        assert await migrated.pending_macro_rebound_signals(since_ms=0) == []

    asyncio.run(exercise_repo())

    # Validate /api/macro-rebound response
    app = create_app(db_path=db_path, parquet_dir=tmp_path / "parquet", projections_only=True, initialize_db=False)
    with TestClient(app) as client:
        resp = client.get("/api/macro-rebound")
        assert resp.status_code == 200
        payload = resp.json()
        assert payload["total"] == 1
        assert len(payload["events"]) == 1
        row = payload["events"][0]
        assert row["signal_id"] == ev.signal_id
        assert row["tg_delivery_status"] == "SENT"
        assert row["tg_ack_ms"] == t_conf + 1500
        assert row["observation_only"] is True
        assert "STRUCTURAL_ANCHOR" in row["tags"]
        assert set(row["outcomes"].keys()) == {"15m", "1h", "4h"}
        assert row["outcomes"]["4h"]["mfe_pct"] > 1.5
        assert payload["event_stats"]
        assert any(s["subtype"] == "SINGLE_V_REBOUND" and s["horizon"] == "4h" for s in payload["event_stats"])

    asyncio.run(migrated.close())
