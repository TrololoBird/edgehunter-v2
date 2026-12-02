import asyncio

import pytest

from core.types import Candle, SignalPlan
from storage.sqlite_repo import SQLiteRepo


@pytest.fixture
def repo(tmp_path):
    repository = SQLiteRepo(tmp_path / "journal.sqlite")
    asyncio.run(repository.initialize())
    yield repository
    asyncio.run(repository.close())


@pytest.fixture
def plan():
    return SignalPlan(
        signal_id="synthetic", symbol="BTCUSDT", strategy_id="SFP_REVERSAL",
        direction="LONG", state="PENDING", formed_at_ms=60_000, triggered_at_ms=None,
        entry=100, sl=90, tp1=120, tp2=140, cost_pct=0.001, rr_net=3.5,
        zone_id=None, reject_reason=None,
    )


@pytest.fixture
def candle():
    return Candle(60_000, 101, 105, 99, 103, 12, 1200, 610)


@pytest.fixture
def stop_order():
    return {
        "orderId": "synthetic-stop", "symbol": "BTC-USDT", "positionSide": "BOTH",
        "side": "SELL", "type": "STOP_MARKET", "stopPrice": "90", "status": "NEW",
        "origQty": "2", "time": 60_000,
    }
