"""Boundary tests for the v2 numerical contract and real temporary SQLite storage."""

import asyncio
import sqlite3

import pytest

from core.friction import estimate_friction, is_viable_target
from core.math_utils import modified_zscore, round_to_tick, volatility_regime, wilder_atr
from core.types import AnomalyEvent, SignalPlan, Zone
from storage.sqlite_repo import SQLiteRepo


def test_none_inputs_remain_missing() -> None:
    assert modified_zscore(None, [1.0] * 20) is None
    assert modified_zscore(1.0, None) is None
    assert modified_zscore(1.0, [None] * 20) is None
    assert wilder_atr(None) is None
    assert volatility_regime(None, 1.0) is None
    with pytest.raises(ValueError):
        round_to_tick(None, 0.01)
    with pytest.raises(ValueError):
        estimate_friction(None, None, None, None, 100.0)
    assert is_viable_target(None, 101.0, 99.0, 0.001)[0] is False


def test_modified_zscore_uses_iqr_then_rejects_degenerate_distribution() -> None:
    mad_zero_iqr_positive = [0.0] * 11 + [1.0] * 9
    score = modified_zscore(2.0, mad_zero_iqr_positive, min_n=20)
    assert score is not None and score > 0

    constant = [5.0] * 20
    assert modified_zscore(6.0, constant, min_n=20) is None


def test_decimal_tick_rounding_and_conservative_modes() -> None:
    assert round_to_tick(1.234, 0.01, "nearest") == 1.23
    assert round_to_tick(1.231, 0.01, "floor") == 1.23
    assert round_to_tick(1.231, 0.01, "ceil") == 1.24
    assert round_to_tick(0.00000019, 0.0000001, "nearest") == 0.0000002


def test_friction_rejects_micro_targets_and_negative_rr() -> None:
    costs = estimate_friction(100.0, None, None, None, 1_000.0)
    assert costs.is_estimated is True
    viable, reason = is_viable_target(100.0, 100.1, 99.0, costs.total_pct)
    assert viable is False
    assert reason is not None and "Микро-цель" in reason

    viable, reason = is_viable_target(100.0, 110.0, 105.0, 0.001)
    assert viable is False
    assert reason is not None and "R:R" in reason


def _zone() -> Zone:
    return Zone("z1", "BTC/USDT:USDT", 99.0, 101.0, "support", 7.0,
                ("swing_1h",), (), 0, 100, 200, True)


def _plan() -> SignalPlan:
    return SignalPlan("s1", "BTC/USDT:USDT", "SFP_REVERSAL", "LONG", "WATCHING", 300,
                      None, 100.0, 98.0, 104.0, None, None, None, "z1", None)


def test_sqlite_funnel_transitions_and_busy_timeout(tmp_path) -> None:
    async def scenario() -> None:
        repo = SQLiteRepo(tmp_path / "stage1.db")
        await repo.initialize()
        connection = repo._connect()
        try:
            assert connection.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
        finally:
            connection.close()
        await repo.upsert_zone(_zone())
        await repo.create_signal(_plan())
        await repo.update_signal_state("s1", "FORMING")
        await repo.update_signal_state("s1", "PENDING", triggered_at_ms=400)
        await repo.update_signal_state("s1", "IN_TRADE", entered_at_ms=500)
        await repo.update_signal_state("s1", "OUTCOME", closed_at_ms=600)
        assert (await repo.get_signal("s1"))["state"] == "OUTCOME"
        with pytest.raises(ValueError, match="Недопустимый переход"):
            await repo.update_signal_state("s1", "PENDING")

    asyncio.run(scenario())


def test_sqlite_serializes_concurrent_writes(tmp_path) -> None:
    async def scenario() -> None:
        path = tmp_path / "concurrent.db"
        repo = SQLiteRepo(path)
        await repo.initialize()
        await asyncio.gather(*(
            repo.upsert_asset_meta(
                f"S{index}", tick_size=None, step_size=None, min_notional=None,
                adv_24h=float(index), updated_at_ms=index, has_spot_market=index % 2 == 0,
            )
            for index in range(32)
        ))
        connection = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        try:
            assert connection.execute("SELECT COUNT(*) FROM assets_meta").fetchone()[0] == 32
            assert connection.execute(
                "SELECT has_spot_market FROM assets_meta WHERE symbol='S0'"
            ).fetchone()[0] == 1
            assert connection.execute(
                "SELECT has_spot_market FROM assets_meta WHERE symbol='S1'"
            ).fetchone()[0] == 0
        finally:
            connection.close()

    asyncio.run(scenario())


def test_sqlite_migrates_legacy_anomalies_without_inventing_zone_state(tmp_path) -> None:
    path = tmp_path / "legacy_anomalies.db"
    connection = sqlite3.connect(path)
    connection.execute("""CREATE TABLE anomalies (
        event_id TEXT PRIMARY KEY, symbol TEXT NOT NULL, ts_ms INTEGER NOT NULL,
        kind TEXT NOT NULL, z_score REAL, value_usd REAL,
        near_zone_id TEXT, near_zone_label TEXT)""")
    connection.execute("INSERT INTO anomalies VALUES ('legacy','BTCUSDT',100,'price_z',3.0,NULL,NULL,NULL)")
    connection.commit()
    connection.close()

    async def scenario() -> None:
        repo = SQLiteRepo(path)
        await repo.initialize()
        await repo.write_anomaly(AnomalyEvent("new", "BTCUSDT", 200, "oi_z", 4.0,
                                                100.0, None, None, False, None))

    asyncio.run(scenario())
    connection = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        rows = {row[0]: row[1:] for row in connection.execute(
            "SELECT event_id,in_zone,zone_distance_atr FROM anomalies")}
        assert rows["legacy"] == (None, None)
        assert rows["new"] == (0, None)
    finally:
        connection.close()


def test_active_zones_replace_stale_rows_and_preserve_spot_none(tmp_path) -> None:
    async def scenario() -> None:
        path = tmp_path / "zone-metadata.db"
        repo = SQLiteRepo(path)
        await repo.initialize()
        first = _zone()
        second = Zone("z2", first.symbol, 103.0, 104.0, "resistance", 6.0,
                      ("swing_4h",), (), 0, 150, 250, True)
        await repo.replace_active_zones(first.symbol, (first, second))
        await repo.replace_active_zones(first.symbol, (second,))
        await repo.upsert_asset_meta(
            "NO-SPOT/USDT:USDT", tick_size=None, step_size=None, min_notional=None,
            adv_24h=None, updated_at_ms=500, has_spot_market=False,
        )
        await repo.upsert_asset_meta(
            "UNKNOWN/USDT:USDT", tick_size=None, step_size=None, min_notional=None,
            adv_24h=None, updated_at_ms=500,
        )

    asyncio.run(scenario())
    connection = sqlite3.connect(f"file:{tmp_path / 'zone-metadata.db'}?mode=ro", uri=True)
    try:
        active = connection.execute(
            "SELECT zone_id FROM zones WHERE symbol=? AND is_active=1", (_zone().symbol,)
        ).fetchall()
        all_zones = connection.execute("SELECT zone_id,is_active FROM zones ORDER BY zone_id").fetchall()
        metadata = dict(connection.execute(
            "SELECT symbol,has_spot_market FROM assets_meta"
        ).fetchall())
        assert active == [("z2",)]
        assert all_zones == [("z1", 0), ("z2", 1)]
        assert metadata["NO-SPOT/USDT:USDT"] == 0
        assert metadata["UNKNOWN/USDT:USDT"] is None
    finally:
        connection.close()


def test_assets_meta_migrates_and_persists_spot_listing_state(tmp_path) -> None:
    path = tmp_path / "legacy_assets.db"
    connection = sqlite3.connect(path)
    connection.execute("""CREATE TABLE assets_meta (
        symbol TEXT PRIMARY KEY,tick_size REAL,step_size REAL,min_notional REAL,
        adv_24h REAL,updated_at_ms INTEGER NOT NULL)""")
    connection.commit()
    connection.close()

    async def scenario() -> None:
        repo = SQLiteRepo(path)
        await repo.initialize()
        await repo.upsert_asset_meta(
            "NO-SPOTUSDT", tick_size=0.01, step_size=0.1, min_notional=5.0,
            adv_24h=100.0, updated_at_ms=1_000, has_spot_market=False,
        )

    asyncio.run(scenario())
    connection = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        columns = {row[1] for row in connection.execute("PRAGMA table_info(assets_meta)")}
        value = connection.execute(
            "SELECT has_spot_market FROM assets_meta WHERE symbol='NO-SPOTUSDT'"
        ).fetchone()[0]
        assert "has_spot_market" in columns and value == 0
    finally:
        connection.close()
