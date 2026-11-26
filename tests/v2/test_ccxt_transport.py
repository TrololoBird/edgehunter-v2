"""Checks for instrument units, cooldown and matched-source aggregation."""

import time

import pytest

from data.ccxt_transport import (
    VENUES, DerivativePoint, MultiExchangeTransport, VenueBudget,
    aggregate_derivatives, normalize_liquidation,
)
from data.instruments import InstrumentId


def test_perpetual_market_units():
    market = {"id": "1000PEPEUSDT", "symbol": "1000PEPE/USDT:USDT", "base": "1000PEPE",
              "quote": "USDT", "settle": "USDT", "swap": True, "linear": True, "contractSize": 1}
    instrument = InstrumentId.from_market("binanceusdm", market)
    assert instrument is not None
    assert instrument.asset.base == "PEPE"
    assert instrument.multiplier == 1000
    row = {"timestamp": 1000, "side": "sell", "price": 0.012, "contracts": 300}
    event = normalize_liquidation(instrument, row)
    assert event is not None
    assert event.side == "long"
    assert event.notional_usd == pytest.approx(3.6)
    assert InstrumentId.from_market("binanceusdm", {**market, "linear": False}) is None


def test_oi_change_uses_only_matching_venues_and_funding_uses_fresh_oi():
    now = 1_000_000
    current = {"a": DerivativePoint(now, 120, 0.01, 4),
               "b": DerivativePoint(now, 80, 0.005, 8),
               "stale": DerivativePoint(now - 5000, 2000, 1, 8)}
    previous = {"a": DerivativePoint(now - 10000, 100),
                "lost": DerivativePoint(now - 10000, 400)}
    oi, change, funding = aggregate_derivatives(
        current, previous, now_ms=now, max_age_ms=1000, previous_as_of_ms=now - 10000)
    assert oi == 200
    assert change == pytest.approx(20)
    assert funding == pytest.approx(0.014)


def test_budget_uses_response_headers():
    budget = VenueBudget(1800)
    budget.observe(200, {"X-MBX-USED-WEIGHT-1M": "120"}, "")
    assert budget.used == 120
    budget.observe(429, {"Retry-After": "9"}, "")
    assert budget.http_429 == 1
    assert budget.resume_at > time.monotonic() + 8


def test_installed_adapters():
    transport = MultiExchangeTransport()
    assert tuple(transport.clients) == VENUES
    assert all(client.has["fetchOHLCV"] for client in transport.clients.values())
    assert transport.clients["binanceusdm"].has["watchLiquidationsForSymbols"]
    assert not transport.clients["hyperliquid"].has["fetchOpenInterestHistory"]
