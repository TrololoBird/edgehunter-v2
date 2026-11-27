"""Deterministic indicator, classification and preset checks; no network mocks."""

import asyncio
import sqlite3
import time
from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest

from screener.grid_dca import (
    ScreenerMetrics,
    calculate_oi_change_24h,
    classify_metrics,
)
from screener.indicators import FOUR_HOURS_MS, calculate_indicators
from screener.presets import build_dca_preset, build_grid_preset, round_price_to_tick
from screener.public_feeds import BinanceOpenInterestPoint
from screener.watchlist import (
    ALERT_COOLDOWN_MS,
    detect_phase_alerts,
    process_watchlist_cycle,
    run_periodic,
)
from delivery.web_api import create_app
from storage.sqlite_repo import SQLiteRepo
from fastapi.testclient import TestClient


def _candles(*, spike: bool = False, include_open: bool = True) -> pl.DataFrame:
    rows = []
    start_ms = 1_700_000_000_000
    for index in range(60):
        close = 100.0 + index * 0.12 + ((index % 5) - 2) * 0.18
        open_price = close - (0.07 if index % 2 else -0.06)
        high = max(open_price, close) + 0.4 + (index % 3) * 0.03
        low = min(open_price, close) - 0.35 - (index % 4) * 0.02
        if spike and index == 59:
            open_price, close, low, high = 100.0, 100.0, 99.0, 120.0
        row = {
            "symbol": "BTCUSDT", "ts_ms": start_ms + index * FOUR_HOURS_MS,
            "high": high, "low": low, "close": close,
        }
        if include_open:
            row["open"] = open_price
        rows.append(row)
    return pl.DataFrame(rows)


def test_polars_indicator_golden_values_use_classic_wilder_seed() -> None:
    start_ms = 1_700_000_000_000
    result = calculate_indicators(
        _candles(), as_of_ms=start_ms + 60 * FOUR_HOURS_MS,
    ).to_dicts()[0]
    assert result["candle_count"] == 60
    assert result["close"] == pytest.approx(107.44)
    assert result["atr"] == pytest.approx(0.9026373209948739, rel=1e-10)
    assert result["natr"] == pytest.approx(0.8401315348053554, rel=1e-10)
    assert result["er"] == pytest.approx(1 / 3, rel=1e-10)
    assert result["adx"] == pytest.approx(34.48934901884474, rel=1e-10)


def test_incomplete_candle_is_excluded_by_as_of_timestamp() -> None:
    start_ms = 1_700_000_000_000
    result = calculate_indicators(
        _candles(), as_of_ms=start_ms + 59 * FOUR_HOURS_MS,
    ).to_dicts()[0]
    assert result["candle_count"] == 59
    assert result["candle_ts_ms"] == start_ms + 58 * FOUR_HOURS_MS


def test_quantiles_resist_one_extreme_wick_and_warning_flags_it() -> None:
    start_ms = 1_700_000_000_000
    result = calculate_indicators(
        _candles(spike=True), as_of_ms=start_ms + 60 * FOUR_HOURS_MS,
    ).to_dicts()[0]
    assert result["range_high"] < 110.0
    assert result["max_wick_pct"] == pytest.approx(20.0)
    classified = classify_metrics(_metrics(max_wick_pct=result["max_wick_pct"]))
    assert "HIGH_WICK_SPIKE" in classified.warning_flags


def test_ohlc_input_must_include_open_for_wick_formula() -> None:
    with pytest.raises(ValueError, match="open"):
        calculate_indicators(_candles(include_open=False), as_of_ms=2_000_000_000_000)


def test_decimal_tick_rounding_and_grid_dca_deposit_fallbacks() -> None:
    tick = Decimal("0.01")
    assert round_price_to_tick(95.223, tick, mode="floor") == Decimal("95.22")
    assert round_price_to_tick(105.288, tick, mode="ceil") == Decimal("105.29")
    grid = build_grid_preset(
        close=100.0, atr=2.0, natr=4.0, range_low=95.223, range_high=105.288,
        tick_size=tick, min_notional_usdt=None, bingx_max_leverage=None,
    )
    assert grid is not None
    assert (grid.grid_lower, grid.grid_upper, grid.grid_sl_lower, grid.grid_sl_upper) == (
        Decimal("95.22"), Decimal("105.29"), Decimal("93.22"), Decimal("107.29"),
    )
    assert grid.recommended_max_leverage == 5
    assert grid.grid_min_deposit_usdt == Decimal("15.00")

    dca = build_dca_preset(
        natr=4.0, min_notional_usdt=None, bingx_max_leverage=None,
        dca_base_order_usdt=Decimal("10.0"),
    )
    assert dca is not None
    assert dca.recommended_max_leverage == 5
    assert dca.base_order_usdt == Decimal("10.0")
    assert dca.max_additions == 6
    assert dca.side == "LONG"
    assert dca.dca_min_deposit_usdt == Decimal("86.86")

    dca_short = build_dca_preset(
        natr=2.8, min_notional_usdt=Decimal("2"), bingx_max_leverage=None,
        dca_base_order_usdt=Decimal("10.0"), direction="SHORT",
        close=100.0, tick_size=tick,
    )
    assert dca_short is not None and dca_short.side == "SHORT"
    assert dca_short.max_additions == 8
    assert dca_short.tp_roi_pct == pytest.approx(dca_short.tp_pct * dca_short.recommended_max_leverage)
    assert dca_short.sl_price is not None and dca_short.sl_price > Decimal("100.0")
    assert dca_short.dca_min_deposit_usdt > Decimal("86.86")

    grid_clamped = build_grid_preset(
        close=100.0, atr=2.0, natr=2.5, range_low=97.0, range_high=103.0,
        tick_size=tick, min_notional_usdt=Decimal("2"), bingx_max_leverage=None,
        min_qty=Decimal("0.1"), contract_size=Decimal("1"), direction="LONG",
    )
    assert grid_clamped is not None and grid_clamped.side == "LONG"
    assert grid_clamped.levels == 12
    expected_step = (float(grid_clamped.grid_upper / grid_clamped.grid_lower) ** (1.0 / 12) - 1.0) * 100.0
    assert grid_clamped.step_pct == pytest.approx(expected_step)
    assert grid_clamped.grid_min_deposit_usdt == Decimal("30.00")

    capped = build_dca_preset(
        natr=4.0, min_notional_usdt=Decimal("2"), bingx_max_leverage=Decimal("3"),
        max_leverage_cap=5,
    )
    assert capped is not None and capped.recommended_max_leverage == 3


def test_oi_change_uses_causal_4h_samples_and_reports_stale_or_missing() -> None:
    as_of = 1_700_000_000_000
    history = [
        BinanceOpenInterestPoint("BTCUSDT", as_of - 28 * 60 * 60 * 1000, Decimal("100")),
        BinanceOpenInterestPoint("BTCUSDT", as_of - 24 * 60 * 60 * 1000, Decimal("100")),
        BinanceOpenInterestPoint("BTCUSDT", as_of - 4 * 60 * 60 * 1000, Decimal("84")),
    ]
    result = calculate_oi_change_24h(history, as_of_ms=as_of)
    assert result.status == "OK" and result.pct == pytest.approx(-16.0)
    assert calculate_oi_change_24h([], as_of_ms=as_of).status == "MISSING"
    assert calculate_oi_change_24h(
        history[:2], as_of_ms=as_of, max_age_ms=2 * 60 * 60 * 1000,
    ).status == "STALE"


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        ({}, "BOTH_READY"),
        ({"natr": 2.2}, "GRID_READY"),
        ({"natr": 8.0, "er": 0.40, "adx": 29.0,
          "bingx_funding_rate": 0.0004, "oi_change_24h_pct": -18.0}, "DCA_READY"),
        ({"natr": 10.0}, "SKIP"),
        ({"oi_change_24h_pct": None, "oi_status": "STALE"}, "DATA_INSUFFICIENT"),
        ({"bingx_funding_as_of_ms": 1_700_000_000_000 - 8 * 60 * 60 * 1000 - 1},
         "DATA_INSUFFICIENT"),
    ],
)
def test_all_classification_values(overrides: dict[str, object], expected: str) -> None:
    result = classify_metrics(_metrics(**overrides))
    assert result.classification == expected
    if expected == "SKIP":
        assert result.grid_preset is None and result.dca_preset is None
    elif expected == "GRID_READY":
        assert result.grid_preset is not None and result.dca_preset is None
    elif expected == "DCA_READY":
        assert result.grid_preset is None and result.dca_preset is not None
    elif expected == "BOTH_READY":
        assert result.grid_preset is not None and result.dca_preset is not None


def test_direction_classification_rules() -> None:
    assert classify_metrics(_metrics(adx=18.0, er=0.15, range_pos_pct=50.0, close=105.0, ema21=100.0)).direction == "NEUTRAL"
    assert classify_metrics(_metrics(adx=24.0, er=0.25, range_pos_pct=50.0, close=105.0, ema21=100.0)).direction == "LONG"
    assert classify_metrics(_metrics(adx=24.0, er=0.25, range_pos_pct=50.0, close=95.0, ema21=100.0)).direction == "SHORT"
    assert classify_metrics(_metrics(adx=15.0, er=0.15, range_pos_pct=95.0, close=105.0, ema21=100.0)).direction == "LONG"
    high_long = classify_metrics(_metrics(adx=15.0, er=0.15, range_pos_pct=95.0, close=105.0, ema21=100.0))
    assert high_long.classification == "SKIP" and "DCA_RANGE_EXTREME" in high_long.reject_reasons
    low_short = classify_metrics(_metrics(adx=15.0, er=0.15, range_pos_pct=10.0, close=95.0, ema21=100.0))
    assert low_short.classification == "SKIP" and "DCA_RANGE_EXTREME" in low_short.reject_reasons


def test_config_env_and_toml_defaults_and_interval_validation(tmp_path: Path) -> None:
    from config import load_runtime_config

    defaults = load_runtime_config(environ={}, config_path=tmp_path / "missing.toml")
    assert defaults.grid_dca_enabled is False
    assert defaults.grid_dca_interval_minutes == 20
    assert defaults.grid_dca_base_order_usdt == 10.0
    assert defaults.screener_write_token == ""

    config_path = tmp_path / "edgehunter.toml"
    config_path.write_text(
        "[v2.grid_dca_screener]\nenabled = true\ninterval_minutes = 25\n"
        "min_volume_24h_usdt = 40000000\nbase_order_usdt = 12.5\nwrite_token = 'toml-token'\n",
        encoding="utf-8",
    )
    configured = load_runtime_config(environ={}, config_path=config_path)
    assert configured.grid_dca_enabled is True
    assert configured.grid_dca_interval_minutes == 25
    assert configured.grid_dca_min_volume_usdt == 40_000_000
    assert configured.grid_dca_base_order_usdt == 12.5
    assert configured.screener_write_token == "toml-token"
    overridden = load_runtime_config(
        environ={"EDGEHUNTER_GRID_DCA_INTERVAL_MINUTES": "18",
                 "EDGEHUNTER_SCREENER_WRITE_TOKEN": "env-token"}, config_path=config_path,
    )
    assert overridden.grid_dca_interval_minutes == 18
    assert overridden.screener_write_token == "env-token"
    with pytest.raises(ValueError, match="от 15 до 30"):
        load_runtime_config(
            environ={"EDGEHUNTER_GRID_DCA_INTERVAL_MINUTES": "31"}, config_path=config_path,
        )


def test_sqlite_grid_screener_upsert_history_regime_and_ttl(tmp_path: Path) -> None:
    async def scenario() -> None:
        repo = SQLiteRepo(tmp_path / "grid.db")
        await repo.initialize()
        now_ms = 1_700_000_000_000
        await repo.save_screener_cycle([_db_row("BTC", now_ms - 4 * 3_600_000, "GRID_READY")],
                                       now_ms=now_ms - 4 * 3_600_000, history_hours=72)
        await repo.save_screener_cycle([_db_row("BTC", now_ms - 2 * 3_600_000, "GRID_READY")],
                                       now_ms=now_ms - 2 * 3_600_000, history_hours=72)
        await repo.save_screener_cycle([_db_row("BTC", now_ms, "GRID_READY")],
                                       now_ms=now_ms, history_hours=72)
        assert await repo.hours_in_regime("BTC", "GRID_READY", now_ms=now_ms) == pytest.approx(4.0)

        await repo.upsert_screener_latest_batch([_db_row("BTC", now_ms + 1, "DCA_READY")])
        connection = sqlite3.connect(f"file:{repo.db_path}?mode=ro", uri=True)
        try:
            row = connection.execute(
                "SELECT classification,as_of_ms FROM screener_grid_dca_latest WHERE symbol='BTC'"
            ).fetchone()
            assert row == ("DCA_READY", now_ms + 1)
            assert connection.execute("SELECT count(*) FROM screener_grid_dca_history").fetchone()[0] == 3
        finally:
            connection.close()

        await repo.record_screener_history([
            _db_row("OLD", now_ms - 73 * 3_600_000, "SKIP"),
            _db_row("BOUNDARY", now_ms - 72 * 3_600_000, "SKIP"),
        ])
        deleted = await repo.prune_screener_history(
            now_ms=now_ms, history_hours=72, batch_size=1,
        )
        assert deleted == 1
        assert await repo.hours_in_regime("BTC", "DCA_READY", now_ms=now_ms) == 0.0
        await repo.close()

    asyncio.run(scenario())


def test_sqlite_grid_screener_serializes_concurrent_cycle_writes(tmp_path: Path) -> None:
    async def scenario() -> None:
        repo = SQLiteRepo(tmp_path / "grid-concurrent.db")
        await repo.initialize()
        as_of = 1_700_000_000_000
        await asyncio.gather(*(
            repo.save_screener_cycle(
                [_db_row(f"S{index}", as_of + index, "SKIP")],
                now_ms=as_of + index, history_hours=72,
            ) for index in range(40)
        ))
        connection = sqlite3.connect(f"file:{repo.db_path}?mode=ro", uri=True)
        try:
            assert connection.execute("SELECT count(*) FROM screener_grid_dca_latest").fetchone()[0] == 1
            assert connection.execute("SELECT count(*) FROM screener_grid_dca_history").fetchone()[0] == 40
        finally:
            connection.close()
        await repo.close()

    asyncio.run(scenario())


def test_manual_bot_crud_and_independent_four_hour_alert_cooldowns(tmp_path: Path) -> None:
    async def scenario() -> None:
        repo = SQLiteRepo(tmp_path / "watchlist.db")
        await repo.initialize()
        bot_id = await repo.add_manual_bot(
            symbol="BTC/USDT:USDT", bot_type="GRID", side="LONG", now_ms=1000,
            grid_lower=90.0, grid_upper=110.0,
        )
        assert (await repo.get_manual_bot(bot_id))["active"] == 1
        assert len(await repo.list_active_manual_bots()) == 1
        assert await repo.register_manual_bot_alert(bot_id, "ADX_ABOVE_30", now_ms=1000,
                                                    cooldown_ms=ALERT_COOLDOWN_MS)
        assert not await repo.register_manual_bot_alert(bot_id, "ADX_ABOVE_30", now_ms=1001,
                                                        cooldown_ms=ALERT_COOLDOWN_MS)
        assert await repo.register_manual_bot_alert(bot_id, "OI_CHANGE_ABOVE_20", now_ms=1001,
                                                    cooldown_ms=ALERT_COOLDOWN_MS)
        await repo.release_manual_bot_alert(bot_id, "OI_CHANGE_ABOVE_20", now_ms=1001)
        assert (await repo.get_manual_bot(bot_id))["last_alert_code"] == "ADX_ABOVE_30"
        assert await repo.register_manual_bot_alert(
            bot_id, "ADX_ABOVE_30", now_ms=1000 + ALERT_COOLDOWN_MS,
            cooldown_ms=ALERT_COOLDOWN_MS,
        )
        await repo.update_manual_bot(bot_id, active=0, updated_at_ms=2000)
        assert await repo.list_active_manual_bots() == []
        assert (await repo.get_manual_bot(bot_id))["last_alert_code"] == "ADX_ABOVE_30"
        await repo.delete_manual_bot(bot_id)
        assert await repo.get_manual_bot(bot_id) is None
        await repo.close()

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("side", "funding", "expected"),
    [
        ("LONG", 0.0006, True), ("LONG", -0.0006, False),
        ("SHORT", -0.0006, True), ("SHORT", 0.0006, False),
        ("NEUTRAL", 0.0006, True), ("NEUTRAL", -0.0006, True),
        ("NEUTRAL", 0.0005, False),
    ],
)
def test_watchlist_funding_alert_respects_position_side(side: str, funding: float, expected: bool) -> None:
    bot = {"bot_type": "DCA", "side": side, "dca_entry": 100}
    alerts = detect_phase_alerts(bot, _metrics(bingx_funding_rate=funding))
    assert ("FUNDING_AGAINST_POSITION" in alerts) is expected


def test_watchlist_detects_all_phase_changes_and_uses_persisted_cooldown(tmp_path: Path) -> None:
    async def scenario() -> None:
        repo = SQLiteRepo(tmp_path / "watchlist-alerts.db")
        await repo.initialize()
        bot_id = await repo.add_manual_bot(
            symbol="BTCUSDT", bot_type="GRID", side="LONG", now_ms=1000,
            grid_lower=95, grid_upper=105,
        )
        changed = _metrics(
            close=106.0, adx=30.1, er=0.51, oi_change_24h_pct=-20.1,
            bingx_funding_rate=0.0006,
        )
        codes = set(detect_phase_alerts(await repo.get_manual_bot(bot_id), changed))
        assert codes == {
            "ADX_ABOVE_30", "ER_ABOVE_050", "GRID_RANGE_EXIT",
            "OI_CHANGE_ABOVE_20", "FUNDING_AGAINST_POSITION",
        }

        first = await process_watchlist_cycle(repo, [changed], now_ms=10_000)
        second = await process_watchlist_cycle(repo, [changed], now_ms=10_001)
        after_cooldown = await process_watchlist_cycle(
            repo, [changed], now_ms=10_000 + ALERT_COOLDOWN_MS + 1,
        )
        assert len(first) == 5 and second == () and len(after_cooldown) == 5
        await repo.close()

    asyncio.run(scenario())


def test_periodic_scheduler_stops_cleanly_without_overlap() -> None:
    async def scenario() -> None:
        stop = asyncio.Event()
        calls = 0
        in_flight = 0
        maximum_in_flight = 0

        async def cycle() -> None:
            nonlocal calls, in_flight, maximum_in_flight
            calls += 1
            in_flight += 1
            maximum_in_flight = max(maximum_in_flight, in_flight)
            await asyncio.sleep(0.005)
            in_flight -= 1
            if calls == 3:
                stop.set()

        task = asyncio.create_task(run_periodic(cycle, stop, interval_seconds=0.01))
        await asyncio.wait_for(task, timeout=5.0)
        assert calls == 3
        assert maximum_in_flight == 1
        assert task.done() and not task.cancelled()

    asyncio.run(scenario())


def test_screener_api_modes_presets_and_read_only_watchlist(tmp_path: Path) -> None:
    db_path = tmp_path / "screener-api.db"
    repo = SQLiteRepo(db_path)

    async def seed() -> None:
        await repo.initialize()
        await repo.upsert_screener_latest_batch([
            _api_row("BTC", "BOTH_READY", 0.10, 3.5),
            _api_row("ETH", "GRID_READY", 0.20, 2.0),
            _api_row("SOL", "DCA_READY", 0.35, 5.0),
            _api_row("DOGE", "SKIP", 0.80, 0.0),
            _api_row("MISSING", "DATA_INSUFFICIENT", None, None),
        ])
        bot_id = await repo.add_manual_bot(
            symbol="BTC/USDT:USDT", bot_type="GRID", side="LONG", now_ms=1000,
            grid_lower=90, grid_upper=110,
        )
        alert_time = time.time_ns() // 1_000_000
        await repo.register_manual_bot_alert(
            bot_id, "ADX_ABOVE_30", now_ms=alert_time, cooldown_ms=ALERT_COOLDOWN_MS,
        )

    asyncio.run(seed())
    app = create_app(db_path=db_path, initialize_db=False, screener_write_token="test-secret",
                     screener_snapshot_max_age_ms=40 * 60_000)
    with TestClient(app) as client:
        assert client.get("/favicon.ico").status_code == 204
        all_rows = client.get("/api/screener/grid-dca?mode=all").json()["items"]
        assert [row["symbol"] for row in all_rows] == ["BTC", "ETH", "SOL", "DOGE", "MISSING"]
        assert all_rows[0]["hours_in_regime"] == 3.5
        assert all_rows[0]["direction"] == "NEUTRAL"
        assert all_rows[0]["grid_preset"]["grid_lower"] == "95.2"
        assert all_rows[0]["data_status"] == "STALE"
        assert all_rows[0]["age_ms"] > 40 * 60_000
        assert all_rows[0]["classification"] == "BOTH_READY"
        assert Decimal(all_rows[0]["grid_preset"]["grid_interval_usdt"]) == Decimal("10.1") / 12
        assert all_rows[0]["dca_preset"]["tp_price_pct"] == 1.2
        assert all_rows[0]["dca_preset"]["max_additions"] == 6
        assert all_rows[-1]["data_status"] == "INSUFFICIENT"
        assert [row["symbol"] for row in client.get(
            "/api/screener/grid-dca?mode=grid").json()["items"]] == ["BTC", "ETH"]
        assert [row["symbol"] for row in client.get(
            "/api/screener/grid-dca?mode=dca").json()["items"]] == ["BTC", "SOL"]
        assert client.get("/api/screener/grid-dca?mode=invalid").status_code == 422

        watch = client.get("/api/screener/watchlist").json()["items"]
        assert len(watch) == 1
        assert watch[0]["status"] == "ALERT"
        assert watch[0]["last_alert_code"] == "ADX_ABOVE_30"
        assert watch[0]["metrics"]["er"] == 0.10
        bot_id = watch[0]["bot_id"]
        payload = {
            "symbol": "BTCUSDT", "bot_type": "GRID", "side": "LONG",
            "grid_lower": 90, "grid_upper": 110,
        }
        assert client.post("/api/screener/watchlist", json=payload,
                           headers={"X-Screener-Token": "test-secret"}).status_code == 403
        assert client.delete(f"/api/screener/watchlist/{bot_id}",
                             headers={"X-Screener-Token": "test-secret"}).status_code == 403
        assert len(client.get("/api/screener/watchlist").json()["items"]) == 1


def test_screener_watchlist_write_routes_always_fail_closed(tmp_path: Path) -> None:
    db_path = tmp_path / "screener-no-write-token.db"
    app = create_app(db_path=db_path, screener_write_token="configured-token")
    payload = {
        "symbol": "BTCUSDT", "bot_type": "GRID", "side": "LONG",
        "grid_lower": 90, "grid_upper": 110,
    }
    with TestClient(app) as client:
        assert client.post("/api/screener/watchlist", json=payload).status_code == 403
        assert client.post("/api/screener/watchlist", json=payload,
                           headers={"X-Screener-Token": "any-token"}).status_code == 403
        assert client.delete("/api/screener/watchlist/1").status_code == 403
        assert client.delete("/api/screener/watchlist/1",
                             headers={"X-Screener-Token": "any-token"}).status_code == 403
        assert client.delete("/api/screener/watchlist/1",
                             headers={"X-Screener-Token": "configured-token"}).status_code == 403


def _metrics(**overrides: object) -> ScreenerMetrics:
    fields: dict[str, object] = {
        "asset_key": "BTC", "as_of_ms": 1_700_000_000_000,
        "candle_count": 60, "close": 100.0, "atr": 4.0, "natr": 4.0,
        "er": 0.20, "adx": 20.0, "range_low": 95.0, "range_high": 105.0,
        "range_pos_pct": 50.0, "max_wick_pct": 1.0,
        "volume_24h_usdt": Decimal("100000000"), "spread_pct": Decimal("0.01"),
        "bingx_funding_rate": 0.0001, "bingx_funding_as_of_ms": 1_700_000_000_000,
        "oi_change_24h_pct": 2.0,
        "bingx_tick_size": Decimal("0.01"), "bingx_min_notional_usdt": None,
        "bingx_max_leverage": None,
    }
    fields.update(overrides)
    return ScreenerMetrics(**fields)  # type: ignore[arg-type]


def _db_row(symbol: str, as_of_ms: int, classification: str) -> dict[str, object]:
    return {
        "symbol": symbol, "as_of_ms": as_of_ms, "classification": classification,
        "warning_flags": [], "reject_reasons": [], "metrics": {"natr": 4.0},
        "grid_preset": None, "dca_preset": None, "updated_at_ms": as_of_ms,
    }


def _api_row(symbol: str, classification: str, er: object, hours: object) -> dict[str, object]:
    metrics = {"natr": 4.0, "er": er, "adx": 18.0, "range_pos_pct": 50.0,
               "oi_change_24h_pct": 3.0, "bingx_funding_rate": 0.0001,
               "volume_24h_usdt": "80000000", "spread_pct": "0.012"}
    grid = {"grid_lower": "95.2", "grid_upper": "105.3", "grid_sl_lower": "93.2",
            "grid_sl_upper": "107.3", "step_pct": 0.8, "levels": 12,
            "recommended_max_leverage": 5, "grid_min_deposit_usdt": "15.00"}
    dca = {"step_pct": 2.4, "tp_pct": 1.2, "multiplier": 1.5,
           "max_additions": 6, "recommended_max_leverage": 5,
           "dca_min_deposit_usdt": "86.86"}
    if classification == "DATA_INSUFFICIENT":
        return {
            "symbol": symbol, "as_of_ms": 1_700_000_000_000, "classification": classification,
            "warning_flags": [], "reject_reasons": ["MISSING:er"], "metrics": {},
            "hours_in_regime": hours, "updated_at_ms": 1_700_000_000_000,
        }
    return {
        "symbol": symbol, "as_of_ms": 1_700_000_000_000, "classification": classification,
        "warning_flags": ["HIGH_WICK_SPIKE"], "reject_reasons": [], "metrics": metrics,
        "grid_preset": grid, "dca_preset": dca, "hours_in_regime": hours,
        "updated_at_ms": 1_700_000_000_000,
    }
