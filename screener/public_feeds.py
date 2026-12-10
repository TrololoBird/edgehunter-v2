"""Unauthenticated public REST adapters for Binance USD-M and BingX swaps."""

from __future__ import annotations

import time
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, Optional

from core.instruments import canonical_asset_key, symbol_multiplier

class PublicFeedError(RuntimeError):
    """A public market-data request failed or returned an invalid payload."""


@dataclass(frozen=True, slots=True)
class BinancePerpetual:
    symbol: str
    asset_key: str
    tick_size: Optional[Decimal]
    step_size: Optional[Decimal]
    min_notional_usdt: Optional[Decimal]
    price_multiplier: Decimal = Decimal("1")


@dataclass(frozen=True, slots=True)
class BinanceTicker24h:
    symbol: str
    quote_volume_usdt: Optional[Decimal]
    observed_at_ms: Optional[int]
    change_24h_pct: Optional[Decimal] = None


@dataclass(frozen=True, slots=True)
class BinanceBookTicker:
    symbol: str
    bid: Optional[Decimal]
    ask: Optional[Decimal]
    spread_pct: Optional[Decimal]
    observed_at_ms: Optional[int]


@dataclass(frozen=True, slots=True)
class BinanceOpenInterestPoint:
    symbol: str
    timestamp_ms: Optional[int]
    open_interest_value_usdt: Optional[Decimal]
    open_interest_quantity: Optional[Decimal] = None


@dataclass(frozen=True, slots=True)
class BingXContractSpec:
    symbol: str
    asset_key: str
    tick_size: Optional[Decimal]
    min_notional_usdt: Optional[Decimal]
    max_leverage: Optional[Decimal]
    cached_at_ms: int
    min_qty: Optional[Decimal] = None
    contract_size: Optional[Decimal] = None
    price_multiplier: Decimal = Decimal("1")


@dataclass(frozen=True, slots=True)
class BingXFundingRate:
    symbol: str
    asset_key: str
    rate: Optional[Decimal]
    observed_at_ms: Optional[int]
    next_funding_at_ms: Optional[int]
    interval_hours: Optional[Decimal]


class BinancePublicFeed:
    def __init__(self, transport) -> None:
        self.transport = transport

    def _active_usdt_rows(self):
        client = self.transport.clients["binanceusdm"]
        for instrument in self.transport.instruments["binanceusdm"].values():
            row = client.market(instrument.symbol)["info"]
            if (isinstance(row, dict) and row.get("status") == "TRADING"
                    and row.get("contractType") == "PERPETUAL" and row.get("quoteAsset") == "USDT"
                    and isinstance(row.get("symbol"), str)):
                yield row

    async def active_perpetuals(self) -> dict[str, BinancePerpetual]:
        result: dict[str, BinancePerpetual] = {}
        ambiguous: set[str] = set()
        for row in self._active_usdt_rows():
            symbol = row["symbol"]
            try:
                asset_key = canonical_asset_key(str(symbol))
            except ValueError:
                continue
            filters = {
                item.get("filterType"): item
                for item in row.get("filters", []) if isinstance(item, dict)
            }
            price_filter = filters.get("PRICE_FILTER", {})
            lot_filter = filters.get("LOT_SIZE", {})
            min_filter = filters.get("MIN_NOTIONAL", {})
            item = BinancePerpetual(
                str(symbol), asset_key, _decimal(price_filter.get("tickSize")),
                _decimal(lot_filter.get("stepSize")),
                _decimal(min_filter.get("notional", min_filter.get("minNotional"))),
                price_multiplier=symbol_multiplier(str(symbol)),
            )
            _store_unique(result, ambiguous, asset_key, item)
        return result

    async def tickers_24h(self) -> dict[str, BinanceTicker24h]:
        payload = await self.transport.rest("binanceusdm", "fapiPublicGetTicker24hr", weight=40)
        if not isinstance(payload, list):
            raise PublicFeedError("Binance ticker/24hr: ожидался список")
        result: dict[str, BinanceTicker24h] = {}
        ambiguous: set[str] = set()
        active = {row["symbol"] for row in self._active_usdt_rows()}
        for row in payload:
            if not isinstance(row, dict) or not isinstance(row.get("symbol"), str) or row["symbol"] not in active:
                continue
            try:
                key = canonical_asset_key(row["symbol"])
            except ValueError:
                continue
            _store_unique(result, ambiguous, key, BinanceTicker24h(
                row["symbol"], _decimal(row.get("quoteVolume")),
                _int(row.get("closeTime")), _decimal(row.get("priceChangePercent")),
            ))
        return result

    async def book_tickers(self) -> dict[str, BinanceBookTicker]:
        payload = await self.transport.rest("binanceusdm", "fapiPublicGetTickerBookTicker", weight=5)
        if not isinstance(payload, list):
            raise PublicFeedError("Binance bookTicker: ожидался список")
        result: dict[str, BinanceBookTicker] = {}
        ambiguous: set[str] = set()
        active = {row["symbol"] for row in self._active_usdt_rows()}
        for row in payload:
            if not isinstance(row, dict) or not isinstance(row.get("symbol"), str) or row["symbol"] not in active:
                continue
            try:
                key = canonical_asset_key(row["symbol"])
            except ValueError:
                continue
            bid, ask = _decimal(row.get("bidPrice")), _decimal(row.get("askPrice"))
            if bid is None or ask is None or not 0 < bid < ask:
                continue
            spread = (ask - bid) * Decimal(100) / ((ask + bid) / Decimal(2))
            _store_unique(result, ambiguous, key, BinanceBookTicker(
                row["symbol"], bid, ask, spread, _int(row.get("time")),
            ))
        return result

    async def klines_4h(self, symbol: str, *, limit: int = 60) -> list[list[Any]]:
        if not 1 <= limit <= 1500:
            raise ValueError("limit должен быть от 1 до 1500")
        payload = await self.transport.binance_klines(symbol, "4h", limit)
        if not isinstance(payload, list):
            raise PublicFeedError("Binance klines: ожидался список свечей")
        return [row for row in payload if isinstance(row, list) and len(row) >= 12]

    async def open_interest_history_4h(
        self, symbol: str, *, limit: int = 7
    ) -> list[BinanceOpenInterestPoint]:
        """Fetch 4-hour OI notional history for a prefiltered candidate.

        Call only after volume and spread prefilters have passed: Binance's
        endpoint is separate from the bulk ticker snapshots.
        """
        if not 1 <= limit <= 500:
            raise ValueError("limit должен быть от 1 до 500")
        payload = await self.transport.rest(
            "binanceusdm", "fapiDataGetOpenInterestHist",
            {"symbol": symbol, "period": "4h", "limit": limit},
        )
        if not isinstance(payload, list):
            raise PublicFeedError("Binance openInterestHist: ожидался список")
        result: list[BinanceOpenInterestPoint] = []
        for row in payload:
            if not isinstance(row, dict):
                continue
            result.append(BinanceOpenInterestPoint(
                str(row.get("symbol", symbol)), _int(row.get("timestamp")),
                _decimal(row.get("sumOpenInterestValue")), _decimal(row.get("sumOpenInterest")),
            ))
        return result


class BingXPublicFeed:
    def __init__(self, transport) -> None:
        self.transport = transport
        self._specs: dict[str, BingXContractSpec] = {}
        self._specs_expire_at = 0.0

    async def contract_specs(self, *, force_refresh: bool = False) -> dict[str, BingXContractSpec]:
        """Return active contract specs, cached for six hours by default."""
        if not force_refresh and time.monotonic() < self._specs_expire_at:
            return self._specs
        markets = await self.transport.rest("bingx", "load_markets", True)
        fetched_at_ms = _now_ms()
        expires_at = time.monotonic() + 6 * 3600
        result: dict[str, BingXContractSpec] = {}
        ambiguous: set[str] = set()
        for market in markets.values():
            if not market.get("swap") or market.get("quote") != "USDT" or market.get("settle") != "USDT":
                continue
            row = market.get("info")
            if not isinstance(row, dict) or row.get("status") not in (1, "1"):
                continue
            symbol = row.get("symbol")
            try:
                asset_key = canonical_asset_key(str(symbol))
            except ValueError:
                continue
            precision = _int(row.get("pricePrecision"))
            tick_size = Decimal(1).scaleb(-precision) if precision is not None and precision >= 0 else None
            limits = market.get("limits") or {}
            max_values = [
                value for value in (
                    _decimal((limits.get("leverage") or {}).get("max")),
                    _decimal(row.get("maxLeverage")),
                    _decimal(row.get("maxLongLeverage")),
                    _decimal(row.get("maxShortLeverage")),
                ) if value is not None and value > 0
            ]
            min_qty = _decimal((limits.get("amount") or {}).get("min")) or _decimal(row.get("tradeMinQuantity"))
            contract_size = _decimal(market.get("contractSize"))
            item = BingXContractSpec(
                str(symbol), asset_key, tick_size, _decimal(row.get("tradeMinUSDT")),
                min(max_values) if max_values else None, fetched_at_ms,
                min_qty=min_qty, contract_size=contract_size,
                price_multiplier=symbol_multiplier(str(symbol)),
            )
            _store_unique(result, ambiguous, asset_key, item)
        self._specs = result
        self._specs_expire_at = expires_at
        return result

    async def funding_rates(self) -> dict[str, BingXFundingRate]:
        """Fetch the full public funding snapshot; deliberately never cached."""
        payload = await self.transport.rest("bingx", "swapV2PublicGetQuotePremiumIndex")
        rows = _bingx_data_list(payload, "premiumIndex")
        result: dict[str, BingXFundingRate] = {}
        ambiguous: set[str] = set()
        for row in rows:
            if (not isinstance(row, dict) or not isinstance(row.get("symbol"), str)
                    or row["symbol"].partition("-")[2] != "USDT"):
                continue
            try:
                asset_key = canonical_asset_key(row["symbol"])
            except ValueError:
                continue
            _store_unique(result, ambiguous, asset_key, BingXFundingRate(
                row["symbol"], asset_key, _decimal(row.get("lastFundingRate")),
                _int(row.get("updateTime")), _int(row.get("nextFundingTime")),
                _decimal(row.get("fundingIntervalHours")),
            ))
        return result


def _bingx_data_list(payload: Any, endpoint: str) -> list[Any]:
    if not isinstance(payload, dict):
        raise PublicFeedError(f"BingX {endpoint}: ожидался объект ответа")
    code = payload.get("code")
    if code not in (0, "0"):
        raise PublicFeedError(f"BingX {endpoint}: API code={code!r}")
    data = payload.get("data")
    if isinstance(data, dict):
        return [data]
    if isinstance(data, list):
        return data
    raise PublicFeedError(f"BingX {endpoint}: отсутствует ожидаемый data")


def _store_unique(result: dict[str, Any], ambiguous: set[str], key: str, value: Any) -> None:
    """Keep venue aliases deterministic; never overwrite a conflicting duplicate."""
    if key in ambiguous:
        return
    previous = result.get(key)
    if previous is not None and getattr(previous, "symbol", None) != getattr(value, "symbol", None):
        result.pop(key, None)
        ambiguous.add(key)
        return
    result[key] = value


def _decimal(value: object) -> Optional[Decimal]:
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None
    return parsed if parsed.is_finite() else None


def _int(value: object) -> Optional[int]:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (ValueError, TypeError, OverflowError):
        return None


def _now_ms() -> int:
    return int(time.time() * 1000)
