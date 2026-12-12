import pytest

from core.types import MarketSnapshot
from engine.detectors.pump_dump import compute_pump_dump_features
from engine.market_diagnostics import homogeneous_basis_context


def test_basis_never_compares_binance_mark_with_premium_index_median():
    stamp = 86_400_000
    premium = [(stamp - n * 900_000, 0.) for n in range(1, 13)]
    mark_basis = (100.2 - 100) / 100
    context = homogeneous_basis_context([], premium, current_mark_basis=mark_basis, as_of_ms=stamp)
    assert context["basis_series_source"] == "premium_index"
    assert context["basis"] == context["basis_deviation_24h"] == 0.
    assert context["basis_regime_tag"] is None
    context = homogeneous_basis_context(
        [(stamp - n * 60_000, .001) for n in range(1, 13)], premium,
        current_mark_basis=mark_basis, as_of_ms=stamp,
    )
    assert context["basis_series_source"] == "mark_index"
    assert context["basis_deviation_24h"] == pytest.approx(.001)


@pytest.mark.parametrize("raw,normalized", [(.0001,.0008), (.0008,.0064)])
def test_pump_funding_uses_binance_rate_and_its_own_interval(raw, normalized):
    stamp = 86_400_000
    snapshot = MarketSnapshot("TESTUSDT", stamp)
    features = compute_pump_dump_features(snapshot, (), (), derivatives={
        "funding_8h": -.001,
        "funding_venues": ["binanceusdm", "bybit"],
        "venues": {"binanceusdm": {"funding": raw, "funding_hours": 1,
                                  "next_funding_ms": stamp + 600_000},
                   "bybit": {"funding": -.001, "funding_hours": 8}},
    })
    assert features.funding_source == "binance"
    assert features.funding_raw == raw
    assert features.funding_8h_norm == pytest.approx(normalized)
    assert features.funding_interval_h == 1
    assert features.funding_window_tag == "PRE_30M"
    assert features.cross_venue_funding_8h == -.001
    assert features.funding_venues_count == 2
