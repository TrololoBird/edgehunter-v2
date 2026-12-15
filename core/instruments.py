"""Market identity and units shared by exchange adapters."""

from __future__ import annotations

import re
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Iterable

_MULTIPLIER = re.compile(r"^(1000000|100000|10000|1000|100)([A-Z][A-Z0-9]*)$")
# Restrict aliases to known wrapper contracts. A numeric prefix alone is not
# proof that two instruments reference the same asset (for example 1000SATS).
_WRAPPED_ASSETS = {"PEPE", "SHIB", "BONK", "FLOKI", "LUNC", "XEC", "RATS", "CAT"}


def split_contract_base(base: str) -> tuple[str, int]:
    if base == "1000000MOG":
        return "MOG", 1_000_000
    match = _MULTIPLIER.fullmatch(base)
    return (match[2], int(match[1])) if match and match[2] in _WRAPPED_ASSETS else (base, 1)


@dataclass(frozen=True, slots=True)
class AssetId:
    base: str


@dataclass(frozen=True, slots=True)
class InstrumentId:
    venue: str
    native_id: str
    symbol: str
    asset: AssetId
    quote: str
    settle: str
    contract_size: float | None
    multiplier: int

    @classmethod
    def from_market(cls, venue: str, market: dict[str, Any]) -> InstrumentId | None:
        if not market.get("swap") or not market.get("linear") or market.get("active") is not True:
            return None
        expected = "USDC" if venue == "hyperliquid" else "USDT"
        if market.get("quote") != expected or market.get("settle") != expected:
            return None
        base = str(market["base"]).upper()
        base, multiplier = split_contract_base(base)
        return cls(venue, str(market["id"]), str(market["symbol"]), AssetId(base),
                   expected, expected, market.get("contractSize"), multiplier)


_USDT_SUFFIX = re.compile(r"USDT$", re.IGNORECASE)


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
    if not base.isalnum():
        raise ValueError(f"unsupported or malformed base asset in {symbol!r}")
    return base


def canonical_asset_key(symbol: str) -> str:
    """Return a stable base-asset key for common Binance/BingX/CCXT symbols.

    Examples: ``BTCUSDT``, ``BTC-USDT`` and ``BTC/USDT:USDT`` all map to
    ``BTC``. Only USDT-quoted perpetual symbols are accepted.
    """
    base, _ = split_contract_base(_raw_base(symbol))
    return base


def symbol_multiplier(symbol: str) -> Decimal:
    """Return the quote-price multiplier encoded by a venue's 1000x alias."""
    _, multiplier = split_contract_base(_raw_base(symbol))
    return Decimal(multiplier)


def binance_usdm_symbol(symbol: str) -> str:
    """Normalize a symbol or base asset to its Binance USDM perpetual symbol."""
    value = symbol.strip().upper().replace("/", "").replace(":USDT", "").replace("-", "")
    if not value:
        raise ValueError("symbol must not be empty")
    if value.endswith("USDT") and len(value) > 4:
        base = _raw_base(value)
    else:
        base = value
    if not base.isalnum():
        raise ValueError(f"unsupported or malformed symbol {symbol!r}")
    asset, multiplier = split_contract_base(base)
    if base == "MOG":
        return "1000000MOGUSDT"
    if multiplier == 1 and asset in _WRAPPED_ASSETS:
        return f"1000{asset}USDT"
    return f"{base}USDT"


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
