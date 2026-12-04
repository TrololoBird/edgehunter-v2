import asyncio
import json
import threading

import delivery.web_api as web_api
from core.types import Candle, MarketSnapshot
from delivery.web_api import ReadOnlySQLitePool, scalp_projection
from snapshot.store import TIMEFRAME_MS, CandleRingBuffer
from storage.sqlite_repo import SQLiteRepo
from strategies.post_impulse import snapshot_post_impulse


def test_candle_ring_buffer_reuses_immutable_candles_and_normalizes_nan():
    ring = CandleRingBuffer(16)
    nan_bar = Candle(60_000, 100.0, 105.0, 99.0, 102.0, 10.0, float("nan"), None)
    full_bar = Candle(120_000, 102.0, 106.0, 101.0, 104.0, 12.0, 1200.0, 700.0)
    assert ring.append(nan_bar) is True
    assert ring.append(full_bar) is True

    all_no_req = ring.snapshot(as_of_ms=200_000, interval_ms=60_000, require_taker_buy_quote=False)
    assert len(all_no_req) == 2
    assert all_no_req[0].quote_volume is None and all_no_req[0].taker_buy_quote is None
    assert all_no_req[1] == full_bar

    second_call = ring.snapshot(as_of_ms=200_000, interval_ms=60_000, require_taker_buy_quote=False)
    assert all_no_req[1] is second_call[1]
    assert ring.latest_closed(as_of_ms=200_000, interval_ms=60_000, require_taker_buy_quote=True) is second_call[1]

    older = Candle(0, 98.0, 101.0, 97.0, 100.0, 8.0, 800.0, 400.0)
    assert ring.merge([older]) == 1
    merged = ring.snapshot(as_of_ms=200_000, interval_ms=60_000, require_taker_buy_quote=False, max_items=2)
    assert [bar.ts_ms for bar in merged] == [60_000, 120_000]
    full_merged = ring.snapshot(as_of_ms=200_000, interval_ms=60_000, require_taker_buy_quote=False)
    assert [bar.ts_ms for bar in full_merged] == [0, 60_000, 120_000]


def test_snapshot_post_impulse_daily_trend_boundary_is_exact():
    day = TIMEFRAME_MS["1d"]
    bar_15m = TIMEFRAME_MS["15m"]
    anchor = 10 * day
    daily = tuple(
        Candle(i * day, 100.0, 102.0, 99.0, 100.0 + (2.0 if i == 9 else 0.0), 1000.0, 100_000.0, 50_000.0)
        for i in range(10)
    )
    bars_15m = tuple(
        Candle(
            anchor - 4 * bar_15m + j * bar_15m,
            100.0,
            107.0 if j == 119 else 101.0 + (j % 2) * 0.2,
            99.0,
            106.0 if j == 119 else 100.0 + (j % 2) * 0.1,
            100.0, 10_000.0, 6_000.0,
        )
        for j in range(120)
    )
    snap = MarketSnapshot(symbol="BTCUSDT", as_of_ms=bars_15m[-1].ts_ms + bar_15m, candles_15m=bars_15m, candles_1d=daily)
    result = snapshot_post_impulse(snap)
    assert result is not None
    assert result.trend_1d == "UP"


def test_scalp_projection_runs_json_parsing_off_event_loop(tmp_path):
    db_path = tmp_path / "scalp.db"
    payload = json.dumps({
        "symbol": "BTCUSDT", "price": 50_000.0, "atr_15m": 250.0, "rvol": 1.5,
        "coin_state": {
            "spot_cvd_15m": 1000.0, "futures_cvd_15m": 2000.0,
            "oi_delta_15m_usd": 5000.0, "top_magnet": {"price": 50_500.0},
        },
        "zones": [], "structure_decisions": [], "latest_anomaly": None,
    })

    async def exercise():
        repo = SQLiteRepo(db_path)
        await repo.initialize()
        await repo.publish_runtime_snapshot("coin", "BTCUSDT", 990_000, payload)
        await repo.close()

        pool = ReadOnlySQLitePool(db_path, size=1)
        await pool.open()
        main_thread = threading.get_ident()
        seen_threads: set[int] = set()
        orig_builder = web_api._build_scalp_projection

        def wrapped_builder(rows, snapshots, now_ms):
            seen_threads.add(threading.get_ident())
            return orig_builder(rows, snapshots, now_ms)

        web_api._build_scalp_projection = wrapped_builder
        try:
            out = await scalp_projection(pool.fetch_all, 1_000_000)
        finally:
            web_api._build_scalp_projection = orig_builder
            await pool.close()
        assert out["items"][0]["symbol"] == "BTCUSDT"
        assert out["items"][0]["top_magnet"] == 50_500.0
        assert seen_threads and main_thread not in seen_threads

    asyncio.run(exercise())
