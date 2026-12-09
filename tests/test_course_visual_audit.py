"""Regression tests from the visual audit cases (targets, stops, zone_tier, geometry)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from core.types import Candle, MarketSnapshot, StructureLevel, Zone
from strategies.course import course_decisions

AUDIT_DIR = Path("/tmp/edgehunter_visual_audit")


def _make_bars(tf_ms: int, count: int, *, base_ts: int, open_: float, high: float, low: float, close: float,
               overrides: dict[int, tuple[float, float, float, float]] | None = None) -> tuple[Candle, ...]:
    overrides = overrides or {}
    bars = []
    for i in range(count):
        o, h, l, c = overrides.get(i, (open_, high, low, close))
        bars.append(Candle(ts_ms=base_ts + i * tf_ms, open=o, high=h, low=l, close=c, volume=1000.0))
    return tuple(bars)


def _make_level(*, timeframe: str, kind: str, direction: str, started_at_ms: int, breakout_at_ms: int,
                base_low: float, base_high: float, poc: float, value_low: float | None = None,
                value_high: float | None = None, wick_low: float | None = None,
                wick_high: float | None = None, freshness: str = "FRESH") -> StructureLevel:
    return StructureLevel(
        timeframe=timeframe, kind=kind, direction=direction,
        started_at_ms=started_at_ms, breakout_at_ms=breakout_at_ms,
        base_low=base_low, base_high=base_high, poc=poc,
        value_low=poc if value_low is None else value_low,
        value_high=poc if value_high is None else value_high,
        contacts=1, volume_share=0.5, profile_method="approx",
        wick_low=wick_low, wick_high=wick_high, freshness=freshness,
    )


def test_xrp_1h_fallback_swing_target_skips_anomalous_spike():
    tf_ms = 3_600_000
    base_ts = 1_796_300_000_000
    # 20 bars with ATR ~ 0.023; bar 12 has anomalous spike low 0.6431 (>1.5 ATR wick),
    # bar 16 has clean 5-bar swing low 0.7056.
    overrides = {
        11: (0.81, 0.82, 0.79, 0.795),
        12: (0.795, 0.80, 0.6431, 0.785),  # wick = 0.1419 > 1.5 * ATR
        13: (0.785, 0.795, 0.77, 0.775),
        14: (0.775, 0.785, 0.76, 0.765),
        15: (0.765, 0.77, 0.74, 0.745),
        16: (0.745, 0.75, 0.7056, 0.715),  # clean swing low 0.7056
        17: (0.715, 0.75, 0.71, 0.74),
        18: (0.74, 0.79, 0.74, 0.78),
        19: (0.78, 0.80, 0.78, 0.795),
    }
    bars = _make_bars(tf_ms, 20, base_ts=base_ts, open_=0.82, high=0.825, low=0.815, close=0.82, overrides=overrides)
    meta = _make_level(
        timeframe="1h", kind="PP_EARLY", direction="SHORT",
        started_at_ms=base_ts + 4 * tf_ms, breakout_at_ms=base_ts + 8 * tf_ms,
        base_low=0.8107, base_high=0.8341, poc=0.8107,
        freshness="FRESH",
    )
    zone = Zone(
        zone_id="course6:XRPUSDT:1h:PP_EARLY:test:SHORT", symbol="XRPUSDT",
        low=0.8107, high=0.8138, side="resistance", score=1.0,
        sources=("PP_EARLY",), tags=(), touches=0,
        extreme_ts=meta.started_at_ms, confirmed_at=meta.breakout_at_ms,
        is_active=True, structure=meta,
    )
    snap = MarketSnapshot(
        symbol="XRPUSDT", as_of_ms=base_ts + 20 * tf_ms,
        price=0.800, price_ts_ms=base_ts + 20 * tf_ms,
        tick_size=0.0001, bids=((0.7999, 1000.0),), asks=((0.8001, 1000.0),),
        candles_1h=bars,
    )
    diag = {}
    _, plan, reason = course_decisions(snap, [zone], {"4h": -1}, diagnostics=diag)[0]
    assert reason is None
    assert plan is not None
    assert plan.tp2 == 0.7056
    assert diag[zone.zone_id]["zone_tier"] == "LIMIT_READY"
    assert diag[zone.zone_id]["geometry"]["tp2"] == 0.7056


def test_tao_4h_fallback_base_low_target():
    tf_ms = 14_400_000
    base_ts = 1_795_900_000_000
    overrides = {
        26: (176.0, 178.0, 130.73, 172.0),  # anomalous spike
        27: (172.0, 176.0, 170.0, 174.0),
        28: (174.0, 179.0, 173.0, 178.0),
        29: (178.0, 182.0, 177.0, 180.0),
    }
    bars = _make_bars(tf_ms, 30, base_ts=base_ts, open_=180.0, high=181.5, low=178.5, close=180.0, overrides=overrides)
    meta = _make_level(
        timeframe="4h", kind="POC", direction="SHORT",
        started_at_ms=base_ts + 12 * tf_ms, breakout_at_ms=base_ts + 22 * tf_ms,
        base_low=162.0, base_high=188.51, poc=186.02,
        freshness="FRESH",
    )
    zone = Zone(
        zone_id="course6:TAOUSDT:4h:POC:test:SHORT", symbol="TAOUSDT",
        low=174.70, high=186.85, side="resistance", score=1.0,
        sources=("POC",), tags=(), touches=0,
        extreme_ts=meta.started_at_ms, confirmed_at=meta.breakout_at_ms,
        is_active=True, structure=meta,
    )
    snap = MarketSnapshot(
        symbol="TAOUSDT", as_of_ms=base_ts + 30 * tf_ms,
        price=184.0, price_ts_ms=base_ts + 30 * tf_ms,
        tick_size=0.01, bids=((183.99, 10.0),), asks=((184.01, 10.0),),
        candles_4h=bars,
    )
    diag = {}
    _, plan, reason = course_decisions(snap, [zone], {"4h": -1, "1d": 0}, diagnostics=diag)[0]
    assert reason is None
    assert plan is not None
    assert plan.tp2 == 162.0
    assert diag[zone.zone_id]["zone_tier"] == "LIMIT_READY"


def test_render_passes_65_pct_stop_while_jup_105_pct_rejects():
    tf_ms = 3_600_000
    base_ts = 1_796_300_000_000
    # RENDERUSDT 1h: entry=1.194, base_high=1.252, atr~0.034 -> stop ~1.262 (~5.7%, ~2.0 ATR)
    bars_r = _make_bars(tf_ms, 20, base_ts=base_ts, open_=1.18, high=1.20, low=1.166, close=1.18)
    meta_r = _make_level(
        timeframe="1h", kind="PP_EARLY", direction="SHORT",
        started_at_ms=base_ts + 2 * tf_ms, breakout_at_ms=base_ts + 10 * tf_ms,
        base_low=1.194, base_high=1.252, poc=1.194, freshness="FRESH",
    )
    zone_r = Zone(
        zone_id="course6:RENDERUSDT:1h:PP_EARLY:test:SHORT", symbol="RENDERUSDT",
        low=1.194, high=1.199, side="resistance", score=1.0,
        sources=("PP_EARLY",), tags=(), touches=0,
        extreme_ts=meta_r.started_at_ms, confirmed_at=meta_r.breakout_at_ms,
        is_active=True, structure=meta_r,
    )
    tgt_r = Zone(
        zone_id="course6:RENDERUSDT:1h:POC:target:LONG", symbol="RENDERUSDT",
        low=0.90, high=0.92, side="support", score=1.0,
        sources=("POC",), tags=(), touches=0,
        extreme_ts=base_ts, confirmed_at=base_ts + tf_ms,
        is_active=True,
        structure=_make_level(
            timeframe="1h", kind="POC", direction="LONG",
            started_at_ms=base_ts, breakout_at_ms=base_ts + tf_ms,
            base_low=0.90, base_high=0.92, poc=0.91, freshness="FRESH",
        ),
    )
    snap_r = MarketSnapshot(
        symbol="RENDERUSDT", as_of_ms=base_ts + 20 * tf_ms,
        price=1.165, price_ts_ms=base_ts + 20 * tf_ms,
        tick_size=0.001, bids=((1.164, 500.0),), asks=((1.166, 500.0),),
        candles_1h=bars_r,
    )
    diag_r = {}
    res_r = dict((z.zone_id, (p, r)) for z, p, r in course_decisions(snap_r, [zone_r, tgt_r], {"4h": -1}, diagnostics=diag_r))
    plan_r, reason_r = res_r[zone_r.zone_id]
    assert reason_r is None
    assert plan_r is not None
    assert 5.0 < diag_r[zone_r.zone_id]["risk_pct"] < 6.5

    # JUPUSDT 1h: entry=0.2183, base_high=0.2382 -> stop > 10% -> STOP_TOO_WIDE
    bars_j = _make_bars(tf_ms, 20, base_ts=base_ts, open_=0.21, high=0.214, low=0.207, close=0.21)
    meta_j = _make_level(
        timeframe="1h", kind="PP_TRUE", direction="SHORT",
        started_at_ms=base_ts + 2 * tf_ms, breakout_at_ms=base_ts + 10 * tf_ms,
        base_low=0.2183, base_high=0.2382, poc=0.2183, freshness="FRESH",
    )
    zone_j = Zone(
        zone_id="course6:JUPUSDT:1h:PP_TRUE:test:SHORT", symbol="JUPUSDT",
        low=0.2183, high=0.2241, side="resistance", score=1.0,
        sources=("PP_TRUE",), tags=(), touches=0,
        extreme_ts=meta_j.started_at_ms, confirmed_at=meta_j.breakout_at_ms,
        is_active=True, structure=meta_j,
    )
    snap_j = MarketSnapshot(
        symbol="JUPUSDT", as_of_ms=base_ts + 20 * tf_ms,
        price=0.20, price_ts_ms=base_ts + 20 * tf_ms,
        tick_size=0.0001, bids=((0.1999, 1000.0),), asks=((0.2001, 1000.0),),
        candles_1h=bars_j,
    )
    diag_j = {}
    _, plan_j, reason_j = course_decisions(snap_j, [zone_j], {"4h": -1}, diagnostics=diag_j)[0]
    assert plan_j is None
    assert reason_j == "STOP_TOO_WIDE"
    assert diag_j[zone_j.zone_id]["zone_tier"] is None
    assert diag_j[zone_j.zone_id]["geometry"]["sl"] > 0.2382


def test_range_invalid_geometry_and_zone_tiers():
    tf_ms = 900_000
    base_ts = 1_796_400_000_000
    bars = _make_bars(tf_ms, 20, base_ts=base_ts, open_=0.325, high=0.328, low=0.323, close=0.326)
    # APTUSDT 15m RANGE: entry == wick_high -> COURSE_INVALID_GEOMETRY
    meta_apt = _make_level(
        timeframe="15m", kind="RANGE", direction="SHORT",
        started_at_ms=base_ts + 2 * tf_ms, breakout_at_ms=base_ts + 10 * tf_ms,
        base_low=0.3227, base_high=0.3292, poc=0.3292,
        wick_low=0.3227, wick_high=0.3292, freshness="FRESH",
    )
    zone_apt = Zone(
        zone_id="course6:APTUSDT:15m:RANGE:test:SHORT", symbol="APTUSDT",
        low=0.3292, high=0.3292, side="resistance", score=1.0,
        sources=("RANGE",), tags=(), touches=0,
        extreme_ts=meta_apt.started_at_ms, confirmed_at=meta_apt.breakout_at_ms,
        is_active=True, structure=meta_apt,
    )
    # HTF conflict zone -> WATCH_BY_FACT with geometry populated
    meta_htf = _make_level(
        timeframe="15m", kind="PP_EARLY", direction="LONG",
        started_at_ms=base_ts + 2 * tf_ms, breakout_at_ms=base_ts + 10 * tf_ms,
        base_low=0.3100, base_high=0.3180, poc=0.3180, freshness="FRESH",
    )
    zone_htf = Zone(
        zone_id="course6:APTUSDT:15m:PP_EARLY:htf:LONG", symbol="APTUSDT",
        low=0.3160, high=0.3180, side="support", score=1.0,
        sources=("PP_EARLY",), tags=(), touches=0,
        extreme_ts=meta_htf.started_at_ms, confirmed_at=meta_htf.breakout_at_ms,
        is_active=True, structure=meta_htf,
    )
    # USED zone -> USED_RETEST
    meta_used = _make_level(
        timeframe="15m", kind="POC", direction="SHORT",
        started_at_ms=base_ts, breakout_at_ms=base_ts + tf_ms,
        base_low=0.3300, base_high=0.3350, poc=0.3320, freshness="USED",
    )
    zone_used = Zone(
        zone_id="course6:APTUSDT:15m:POC:used:SHORT", symbol="APTUSDT",
        low=0.3310, high=0.3330, side="resistance", score=1.0,
        sources=("POC",), tags=(), touches=1,
        extreme_ts=meta_used.started_at_ms, confirmed_at=meta_used.breakout_at_ms,
        is_active=True, structure=meta_used,
    )
    snap = MarketSnapshot(
        symbol="APTUSDT", as_of_ms=base_ts + 20 * tf_ms,
        price=0.326, price_ts_ms=base_ts + 20 * tf_ms,
        tick_size=0.0001, candles_15m=bars,
    )
    diag = {}
    res = dict((z.zone_id, (p, r)) for z, p, r in course_decisions(snap, [zone_apt, zone_htf, zone_used], {"1h": -1, "4h": -1}, diagnostics=diag))
    assert res[zone_apt.zone_id] == (None, "COURSE_INVALID_GEOMETRY")
    assert diag[zone_apt.zone_id]["zone_tier"] is None

    assert res[zone_htf.zone_id] == (None, "COURSE_HTF_CONFLICT")
    assert diag[zone_htf.zone_id]["zone_tier"] == "WATCH_BY_FACT"
    assert diag[zone_htf.zone_id]["geometry"]["entry"] == 0.3180

    assert res[zone_used.zone_id] == (None, "COURSE_USED_LEVEL")
    assert diag[zone_used.zone_id]["zone_tier"] == "USED_RETEST"


def _load_audit_case(filename: str):
    data = json.loads((AUDIT_DIR / filename).read_text())

    def to_zone(zd: dict) -> Zone:
        st = zd.get("structure")
        meta = StructureLevel(**st) if st else None
        return Zone(
            zone_id=zd["zone_id"], symbol=zd["symbol"], low=zd["low"], high=zd["high"],
            side=zd["side"], score=zd["score"], sources=tuple(zd["sources"]),
            tags=tuple(zd.get("tags") or ()), touches=zd["touches"],
            extreme_ts=zd["extreme_ts"], confirmed_at=zd["confirmed_at"],
            is_active=zd["is_active"], structure=meta,
        )

    zone = to_zone(data["zone"])
    levels = [zone] + [to_zone(rz) for rz in (data.get("related_zones") or []) if rz.get("zone_id") != zone.zone_id]
    tf = data["tf"]
    bars = tuple(
        Candle(ts_ms=c["ts_ms"], open=c["open"], high=c["high"], low=c["low"], close=c["close"], volume=c.get("volume", 1.0))
        for c in data["browser"]["candles"]
    )
    tick = data.get("tick")
    if not tick:
        s = str(zone.structure.poc)
        tick = 10 ** (-len(s.split(".")[1])) if "." in s else 0.01
    snap = MarketSnapshot(
        symbol=data["symbol"], as_of_ms=data["snapshot_ms"], price=data["price"],
        price_ts_ms=data["snapshot_ms"], tick_size=tick, **{f"candles_{tf}": bars},
    )
    diag: dict = {}
    res = course_decisions(snap, levels, data.get("trends") or {}, diagnostics=diag)
    _, plan, reason = next(item for item in res if item[0].zone_id == zone.zone_id)
    return plan, reason, diag[zone.zone_id]


@pytest.mark.skipif(not AUDIT_DIR.exists(), reason="Visual audit snapshots not present in /tmp")
def test_real_visual_audit_snapshots():
    plan_xrp, reason_xrp, diag_xrp = _load_audit_case("XRPUSDT_1h_COURSE_NO_STRUCTURAL_TARGET.json")
    assert reason_xrp != "COURSE_NO_STRUCTURAL_TARGET"
    assert diag_xrp["geometry"]["tp2"] == 0.7056
    assert diag_xrp["geometry"]["rr"] > 3.0

    plan_tao, reason_tao, diag_tao = _load_audit_case("TAOUSDT_4h_COURSE_NO_STRUCTURAL_TARGET.json")
    assert reason_tao != "COURSE_NO_STRUCTURAL_TARGET"
    assert diag_tao["geometry"]["tp2"] == 162.0
    assert diag_tao["geometry"]["rr"] > 3.0

    _, reason_render, diag_render = _load_audit_case("RENDERUSDT_1h_STOP_TOO_WIDE.json")
    assert reason_render != "STOP_TOO_WIDE"
    assert diag_render["geometry"]["sl"] == 1.262

    plan_jup, reason_jup, diag_jup = _load_audit_case("JUPUSDT_1h_STOP_TOO_WIDE.json")
    assert plan_jup is None and reason_jup == "STOP_TOO_WIDE"
    assert diag_jup["zone_tier"] is None

    for fname in ("APTUSDT_15m_COURSE_INVALID_GEOMETRY.json", "DOGEUSDT_4h_COURSE_INVALID_GEOMETRY.json"):
        plan_r, reason_r, diag_r = _load_audit_case(fname)
        assert plan_r is None and reason_r == "COURSE_INVALID_GEOMETRY"
        assert diag_r["zone_tier"] is None

    for fname in ("ALGOUSDT_1h_COURSE_HTF_CONFLICT.json", "PAXGUSDT_4h_COURSE_HTF_CONFLICT.json"):
        plan_h, reason_h, diag_h = _load_audit_case(fname)
        assert plan_h is None and reason_h == "COURSE_HTF_CONFLICT"
        assert diag_h["zone_tier"] == "WATCH_BY_FACT"
        assert diag_h["geometry"]["entry"] > 0

    for fname in ("BNBUSDT_1h_COURSE_ENTRY_TOO_FAR.json", "HYPEUSDT_15m_COURSE_ENTRY_TOO_FAR.json"):
        plan_e, reason_e, diag_e = _load_audit_case(fname)
        assert plan_e is None and reason_e == "COURSE_ENTRY_TOO_FAR"
        assert diag_e["zone_tier"] is None
