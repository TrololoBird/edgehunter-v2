"""Market identity and units shared by exchange adapters."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

_MULTIPLIER = re.compile(r"^(1000000|100000|10000|1000|100)([A-Z][A-Z0-9]*)$")
# Restrict aliases to known wrapper contracts. A numeric prefix alone is not
# proof that two instruments reference the same asset (for example 1000SATS).
_WRAPPED_ASSETS = {"PEPE", "SHIB", "BONK", "FLOKI", "LUNC", "XEC", "RATS", "CAT"}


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
        if not market.get("swap") or not market.get("linear") or market.get("active") is False:
            return None
        quote, settle = market.get("quote"), market.get("settle")
        if (quote, settle) != (("USDC", "USDC") if venue == "hyperliquid" else ("USDT", "USDT")):
            return None
        base = str(market["base"]).upper()
        match = _MULTIPLIER.fullmatch(base)
        multiplier = 1
        if match and match[2] in _WRAPPED_ASSETS:
            multiplier, base = int(match[1]), match[2]
        return cls(venue, str(market["id"]), str(market["symbol"]), AssetId(base),
                   quote, settle, market.get("contractSize"), multiplier)
