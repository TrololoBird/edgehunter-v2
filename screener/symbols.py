"""Canonical symbol handling for USDT-margined perpetual contracts."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Iterable


_USDT_SUFFIX = re.compile(r"USDT$", re.IGNORECASE)


def canonical_asset_key(symbol: str) -> str:
    """Return a stable base-asset key for common Binance/BingX/CCXT symbols.

    Examples: ``BTCUSDT``, ``BTC-USDT`` and ``BTC/USDT:USDT`` all map to
    ``BTC``. Only USDT-quoted perpetual symbols are accepted.
    """
    value = symbol.strip().upper()
    if not value:
        raise ValueError("symbol must not be empty")

    # CCXT derivative notation puts the settlement asset after ':'; the quote
    # pair remains before it (for example BTC/USDT:USDT).
    value = value.split(":", 1)[0]
    value = value.removesuffix(".P")
    value = value.replace("/", "-")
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


@dataclass(frozen=True, slots=True)
class PerpetualSymbolPair:
    asset_key: str
    binance_symbol: str
    bingx_symbol: str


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
        PerpetualSymbolPair(asset, binance_by_asset[asset], bingx_by_asset[asset])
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
