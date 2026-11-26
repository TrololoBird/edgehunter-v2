"""Unauthenticated public REST adapters for Binance USD-M and BingX swaps."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, Optional

import aiohttp

from screener.symbols import canonical_asset_key

logger = logging.getLogger(__name__)

BINANCE_FUTURES_REST = "https://fapi.binance.com"
BINGX_PUBLIC_REST = "https://open-api.bingx.com"
CONTRACT_CACHE_TTL_S = 6 * 60 * 60


class PublicFeedError(RuntimeError):
    """A public market-data request failed or returned an invalid payload."""


@dataclass(frozen=True, slots=True)
class BinancePerpetual:
    symbol: str
    asset_key: str
    tick_size: Optional[Decimal]
    step_size: Optional[Decimal]
    min_notional_usdt: Optional[Decimal]


@dataclass(frozen=True, slots=True)
class BinanceTicker24h:
    symbol: str
    quote_volume_usdt: Optional[Decimal]
    observed_at_ms: Optional[int]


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


@dataclass(frozen=True, slots=True)
class BingXContractSpec:
    symbol: str
    asset_key: str
    tick_size: Optional[Decimal]
    min_notional_usdt: Optional[Decimal]
    max_leverage: Optional[Decimal]
    cached_at_ms: int


@dataclass(frozen=True, slots=True)
class BingXFundingRate:
    symbol: str
    asset_key: str
    rate: Optional[Decimal]
    observed_at_ms: Optional[int]
    next_funding_at_ms: Optional[int]
    interval_hours: Optional[Decimal]


class _AsyncRateGate:
    """Simple serialized request pacing; semaphore separately bounds in-flight IO."""

    def __init__(self, min_interval_s: float) -> None:
        self._min_interval_s = max(0.0, min_interval_s)
        self._lock = asyncio.Lock()
        self._last_request = 0.0

    async def wait(self) -> None:
        async with self._lock:
            delay = self._min_interval_s - (time.monotonic() - self._last_request)
            if delay > 0:
                await asyncio.sleep(delay)
            self._last_request = time.monotonic()


class _PublicRestClient:
    def __init__(
        self,
        *,
        base_url: str,
        timeout_s: float,
        concurrency: int,
        min_interval_s: float,
        session: Optional[aiohttp.ClientSession],
        user_agent: str,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = aiohttp.ClientTimeout(total=timeout_s)
        self._semaphore = asyncio.Semaphore(max(1, concurrency))
        self._rate_gate = _AsyncRateGate(min_interval_s)
        self._session = session
        self._owns_session = session is None
        self._user_agent = user_agent

    async def __aenter__(self) -> "_PublicRestClient":
        if self._session is None:
            self._session = aiohttp.ClientSession(
                timeout=self.timeout,
                headers={"User-Agent": self._user_agent, "Accept": "application/json"},
            )
        return self

    async def __aexit__(self, *_: object) -> None:
        if self._owns_session and self._session is not None:
            await self._session.close()
            self._session = None

    async def _get_json(self, path: str, params: Optional[dict[str, object]] = None) -> Any:
        if self._session is None:
            raise RuntimeError("Откройте клиент через async with перед запросом")
        await self._rate_gate.wait()
        async with self._semaphore:
            try:
                async with self._session.get(
                    f"{self.base_url}{path}", params=params, timeout=self.timeout
                ) as response:
                    text = await response.text()
                    if response.status == 429 or response.status >= 500:
                        retry_after = response.headers.get("Retry-After")
                        raise PublicFeedError(
                            f"HTTP {response.status} для {path}; retry_after={retry_after or 'unknown'}"
                        )
                    if response.status < 200 or response.status >= 300:
                        raise PublicFeedError(f"HTTP {response.status} для {path}")
                    try:
                        payload = json.loads(text)
                    except (ValueError, TypeError) as exc:
                        raise PublicFeedError(f"Некорректный JSON от {path}") from exc
                    return payload
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                raise PublicFeedError(f"Ошибка запроса {path}: {type(exc).__name__}") from exc


class BinancePublicFeed(_PublicRestClient):
    """Read-only market data for active USDT-M perpetual contracts."""

    def __init__(
        self,
        *,
        base_url: str = BINANCE_FUTURES_REST,
        timeout_s: float = 12.0,
        concurrency: int = 4,
        min_interval_s: float = 0.05,
        session: Optional[aiohttp.ClientSession] = None,
    ) -> None:
        super().__init__(base_url=base_url, timeout_s=timeout_s,
                         concurrency=concurrency, min_interval_s=min_interval_s,
                         session=session, user_agent="EdgeHunter-GridDCA-Screener/1.0")

    async def active_perpetuals(self) -> dict[str, BinancePerpetual]:
        payload = await self._get_json("/fapi/v1/exchangeInfo")
        if not isinstance(payload, dict) or not isinstance(payload.get("symbols"), list):
            raise PublicFeedError("Binance exchangeInfo: ожидался объект symbols[]")
        result: dict[str, BinancePerpetual] = {}
        for row in payload["symbols"]:
            if not isinstance(row, dict):
                continue
            if (row.get("status") != "TRADING" or row.get("contractType") != "PERPETUAL"
                    or row.get("quoteAsset") != "USDT"):
                continue
            symbol = row.get("symbol")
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
            result[asset_key] = BinancePerpetual(
                str(symbol), asset_key, _decimal(price_filter.get("tickSize")),
                _decimal(lot_filter.get("stepSize")),
                _decimal(min_filter.get("notional", min_filter.get("minNotional"))),
            )
        return result

    async def tickers_24h(self) -> dict[str, BinanceTicker24h]:
        payload = await self._get_json("/fapi/v1/ticker/24hr")
        if not isinstance(payload, list):
            raise PublicFeedError("Binance ticker/24hr: ожидался список")
        result: dict[str, BinanceTicker24h] = {}
        for row in payload:
            if not isinstance(row, dict) or not isinstance(row.get("symbol"), str):
                continue
            try:
                key = canonical_asset_key(row["symbol"])
            except ValueError:
                continue
            result[key] = BinanceTicker24h(
                row["symbol"], _decimal(row.get("quoteVolume")),
                _int(row.get("closeTime")),
            )
        return result

    async def book_tickers(self) -> dict[str, BinanceBookTicker]:
        payload = await self._get_json("/fapi/v1/ticker/bookTicker")
        if not isinstance(payload, list):
            raise PublicFeedError("Binance bookTicker: ожидался список")
        result: dict[str, BinanceBookTicker] = {}
        for row in payload:
            if not isinstance(row, dict) or not isinstance(row.get("symbol"), str):
                continue
            try:
                key = canonical_asset_key(row["symbol"])
            except ValueError:
                continue
            bid, ask = _decimal(row.get("bidPrice")), _decimal(row.get("askPrice"))
            spread = None
            if bid is not None and ask is not None and bid > 0 and ask >= bid:
                spread = (ask - bid) * Decimal(100) / ((ask + bid) / Decimal(2))
            result[key] = BinanceBookTicker(
                row["symbol"], bid, ask, spread, _int(row.get("time")),
            )
        return result

    async def klines_4h(self, symbol: str, *, limit: int = 60) -> list[list[Any]]:
        if not 1 <= limit <= 1500:
            raise ValueError("limit должен быть от 1 до 1500")
        payload = await self._get_json(
            "/fapi/v1/klines", {"symbol": symbol, "interval": "4h", "limit": limit}
        )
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
        payload = await self._get_json(
            "/futures/data/openInterestHist",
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
                _decimal(row.get("sumOpenInterestValue")),
            ))
        return result


class BingXPublicFeed(_PublicRestClient):
    """Read-only BingX swap market data; no API credentials are accepted."""

    def __init__(
        self,
        *,
        base_url: str = BINGX_PUBLIC_REST,
        timeout_s: float = 12.0,
        concurrency: int = 4,
        min_interval_s: float = 0.025,
        session: Optional[aiohttp.ClientSession] = None,
        contract_cache_ttl_s: float = CONTRACT_CACHE_TTL_S,
    ) -> None:
        super().__init__(base_url=base_url, timeout_s=timeout_s,
                         concurrency=concurrency, min_interval_s=min_interval_s,
                         session=session, user_agent="EdgeHunter-GridDCA-Screener/1.0")
        self.contract_cache_ttl_s = max(0.0, contract_cache_ttl_s)
        self._contract_cache: Optional[dict[str, BingXContractSpec]] = None
        self._contract_cache_until = 0.0

    async def contract_specs(self, *, force_refresh: bool = False) -> dict[str, BingXContractSpec]:
        """Return active contract specs, cached for six hours by default."""
        now = time.monotonic()
        if (not force_refresh and self._contract_cache is not None
                and now < self._contract_cache_until):
            return self._contract_cache.copy()
        payload = await self._get_json("/openApi/swap/v2/quote/contracts")
        rows = _bingx_data_list(payload, "contracts")
        fetched_at_ms = _now_ms()
        result: dict[str, BingXContractSpec] = {}
        for row in rows:
            if not isinstance(row, dict) or row.get("status") not in (1, "1"):
                continue
            symbol = row.get("symbol")
            try:
                asset_key = canonical_asset_key(str(symbol))
            except ValueError:
                continue
            precision = _int(row.get("pricePrecision"))
            tick_size = Decimal(1).scaleb(-precision) if precision is not None and precision >= 0 else None
            max_values = [
                value for value in (
                    _decimal(row.get("maxLeverage")),
                    _decimal(row.get("maxLongLeverage")),
                    _decimal(row.get("maxShortLeverage")),
                ) if value is not None and value > 0
            ]
            result[asset_key] = BingXContractSpec(
                str(symbol), asset_key, tick_size, _decimal(row.get("tradeMinUSDT")),
                min(max_values) if max_values else None, fetched_at_ms,
            )
        self._contract_cache = result
        self._contract_cache_until = time.monotonic() + self.contract_cache_ttl_s
        return result.copy()

    async def funding_rates(self) -> dict[str, BingXFundingRate]:
        """Fetch the full public funding snapshot; deliberately never cached."""
        payload = await self._get_json("/openApi/swap/v2/quote/premiumIndex")
        rows = _bingx_data_list(payload, "premiumIndex")
        result: dict[str, BingXFundingRate] = {}
        for row in rows:
            if not isinstance(row, dict) or not isinstance(row.get("symbol"), str):
                continue
            try:
                asset_key = canonical_asset_key(row["symbol"])
            except ValueError:
                continue
            result[asset_key] = BingXFundingRate(
                row["symbol"], asset_key, _decimal(row.get("lastFundingRate")),
                _int(row.get("updateTime")), _int(row.get("nextFundingTime")),
                _decimal(row.get("fundingIntervalHours")),
            )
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
