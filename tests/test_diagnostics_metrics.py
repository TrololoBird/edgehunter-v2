import asyncio
from dataclasses import replace

import httpx
import pytest

from core.types import Candle, Zone
from delivery.web_api import create_app
from engine.liq_map import stop_liquidation_magnet
from engine.market_diagnostics import book_imbalance, thin_book_metrics, trajectory_metrics
from execution.signal_book import SignalBook, touch_only_fill


def test_multivenue_amihud_kyle_and_book_guards():
    bars = tuple(Candle(i * 60_000, 100, 200, 100, 101 + i, 1, 100, 75) for i in range(61))
    secondary = {"bingx": {bar.ts_ms: (100.0, 50.0) for bar in bars}}
    book = {"bids": [(99.99, 2.0)] * 20, "asks": [(100.01, 1.0)] * 20}
    crossed = {"bids": book["asks"], "asks": book["bids"]}
    result = thin_book_metrics(bars, secondary, {"binance": book, "bingx": crossed})
    assert result["amihud_quote_venues"] == ["binanceusdm", "bingx"]
    assert result["kyle_lambda"] == pytest.approx(15 / 1500)
    assert result["obi_binance"] == pytest.approx((199.98 - 100.01) / (199.98 + 100.01))
    assert result["obi_bingx"] is None
    assert result["book_checks"]["bingx"] == "crossed_book"
    assert result["illiq_ratio"] > 1
    wide = book_imbalance(book["bids"], [(101, 1)] * 20)
    assert wide[0] is None and wide[2] == "wide_spread"


def test_stop_magnet_prefers_fact_on_stop_side_inside_window():
    bins = [
        {"price": 99.99, "side": "long", "cex_est_usd": 150_000},
        {"price": 99.6, "side": "long", "hyperliquid_usd": 1000},
        {"price": 100, "side": "short", "hyperliquid_usd": 5000},
    ]
    assert stop_liquidation_magnet("LONG", 100, 1, bins)["price"] == 99.6
    assert stop_liquidation_magnet("SHORT", 100.3, 1, bins) is None


def test_touch_range_and_trajectory_metrics():
    assert touch_only_fill("LONG", 100, Candle(0, 101, 102, 99.99, 101, 1))
    assert touch_only_fill("SHORT", 100, Candle(0, 99, 100.02, 98, 99, 1))
    assert not touch_only_fill("LONG", 100, Candle(0, 101, 102, 99.97, 101, 1))
    rows = [{"track_b_r": 2, "mae_r": -.5, "mfe_r": 3}, {"track_b_r": 1, "mae_r": -1, "mfe_r": 2},
            {"track_b_r": -1, "mae_r": -1.5, "mfe_r": .5}]
    result = trajectory_metrics(rows, [True, None, False], n_eff=3)
    assert result["mae_p85_winners_r"] == pytest.approx(.925)
    assert result["mfe_median_all_r"] == 2
    assert result["mfe_median_losers_r"] == .5
    assert result["touch_only_fill_rate_pct"] == 50
    assert result["sample_label"] == "LOW_SAMPLE (N_eff < 50)"


def test_missing_noncore_liquidations_is_an_available_response(repo, tmp_path):
    async def exercise():
        app = create_app(db_path=repo.db_path, parquet_dir=tmp_path / "archive",
                         initialize_db=False, projections_only=True)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                reply = await client.get("/api/liquidations", params={"symbol": "ELSAUSDT"})
                assert reply.status_code == 200
                assert reply.json() == {"symbol": "ELSAUSDT", "available": False, "clusters": [],
                                        "top_magnet": None, "bottom_magnet": None}
                stats = (await client.get("/api/stats")).json()
                assert all(x["sample_label"] == "LOW_SAMPLE (N_eff < 50)" for x in stats["strategies"].values())

    asyncio.run(exercise())

def test_replayed_touch_is_visible_in_stats(repo, tmp_path, plan):
    plan = replace(plan, zone_id="precise-touch", setup_kind="POC", structure_tf="15m",
                   entry_mode="limit", sl=95, tp1=105, tp2=130)
    zone = Zone(plan.zone_id, plan.symbol, 99, 105, "support", 1, (), (), 0, 0, 0, True)
    candle = Candle(60_000, 101, 102, 99.99, 101, 1)

    async def exercise():
        assert await repo.admit_signal(zone, plan, 60_000, lambda: {"data_complete": True}) is None
        book = SignalBook(repo)
        await book.replay_active(await repo.get_signal(plan.signal_id), [candle], as_of_ms=120_000)
        app = create_app(db_path=repo.db_path, parquet_dir=tmp_path / "archive",
                         initialize_db=False, projections_only=True)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                stats = (await client.get("/api/stats")).json()["strategies"][plan.strategy_id]
                assert stats["touch_only_fill_sample_count"] == 1
                assert stats["touch_only_fill_rate_pct"] == 100

    asyncio.run(exercise())
