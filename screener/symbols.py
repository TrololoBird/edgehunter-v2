"""Canonical symbol handling for USDT-margined perpetual contracts."""

from __future__ import annotations

import re
from dataclasses import dataclass
from decimal import Decimal
from typing import Iterable


_USDT_SUFFIX = re.compile(r"USDT$", re.IGNORECASE)
_MULTIPLIER_PREFIXES = (("1000000", Decimal("1000000")), ("1000", Decimal("1000")))


def _raw_base(symbol: str) -> str:
    value = symbol.strip().upper()
    if not value:
        raise ValueError("symbol must not be empty")
    value = value.split(":", 1)[0].removesuffix(".P").replace("/", "-")
    if "-" in value:
        base, quote = value.rsplit("-", 1)
        if quote != "USDT":
            raise ValueError(f"unsupported quote asset in {symbol!r}")
    else:
        match = _USDT_SUFFIX.search(value)
        if match is None:
            raise ValueError(f"unsupported or malformed USDT symbol {symbol!r}")
        base = value[: match.start()]
    if not base or not re.fullmatch(r"[A-Z0-9]+", base):
        raise ValueError(f"unsupported or malformed base asset in {symbol!r}")
    return base


def _normalise_base(base: str) -> tuple[str, Decimal]:
    for prefix, multiplier in _MULTIPLIER_PREFIXES:
        if base.startswith(prefix) and len(base) > len(prefix):
            return base[len(prefix):], multiplier
    return base, Decimal("1")


def canonical_asset_key(symbol: str) -> str:
    """Return a stable base-asset key for common Binance/BingX/CCXT symbols.

    Examples: ``BTCUSDT``, ``BTC-USDT`` and ``BTC/USDT:USDT`` all map to
    ``BTC``. Only USDT-quoted perpetual symbols are accepted.
    """
    base, _ = _normalise_base(_raw_base(symbol))
    return base


def symbol_multiplier(symbol: str) -> Decimal:
    """Return the quote-price multiplier encoded by a venue's 1000x alias."""
    _, multiplier = _normalise_base(_raw_base(symbol))
    return multiplier


@dataclass(frozen=True, slots=True)
class PerpetualSymbolPair:
    asset_key: str
    binance_symbol: str
    bingx_symbol: str
    binance_multiplier: Decimal = Decimal("1")
    bingx_multiplier: Decimal = Decimal("1")

    @property
    def price_scale_to_bingx(self) -> Decimal:
        """Scale Binance alias prices into the BingX contract's quote units."""
        if self.binance_multiplier == 0:
            return Decimal("1")
        return self.bingx_multiplier / self.binance_multiplier


def intersect_perpetual_symbols(
    binance_symbols: Iterable[str], bingx_symbols: Iterable[str]
) -> tuple[PerpetualSymbolPair, ...]:
    """Intersect USDT perpetual symbols by canonical base-asset key.

    Ambiguous duplicate base assets are excluded instead of being paired
    arbitrarily (for example, a venue listing both ``BTC-USDT`` and an alias).
    """
    binance_by_asset = _unique_by_asset(binance_symbols)
    bingx_by_asset = _unique_by_asset(bingx_symbols)
    return tuple(
        PerpetualSymbolPair(
            asset, binance_by_asset[asset], bingx_by_asset[asset],
            symbol_multiplier(binance_by_asset[asset]), symbol_multiplier(bingx_by_asset[asset]),
        )
        for asset in sorted(binance_by_asset.keys() & bingx_by_asset.keys())
    )


def _unique_by_asset(symbols: Iterable[str]) -> dict[str, str]:
    found: dict[str, str] = {}
    ambiguous: set[str] = set()
    for symbol in symbols:
        try:
            asset = canonical_asset_key(symbol)
        except (AttributeError, ValueError):
            continue
        if asset in found and found[asset] != symbol:
            ambiguous.add(asset)
        else:
            found[asset] = symbol
    for asset in ambiguous:
        found.pop(asset, None)
    return found
