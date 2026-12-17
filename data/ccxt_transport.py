"""Shared public exchange clients, budgets and conversion for EdgeHunter v2."""

from __future__ import annotations

import aiohttp
import asyncio
import logging
import math
import re
import time
from collections import Counter, defaultdict, deque
from contextvars import ContextVar
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from typing import Any

import ccxt.pro as pro
from ccxt.base.errors import BadRequest, BadResponse, NetworkError, NotSupported, RequestTimeout

from core.retry_delay import jitter_uniform
from core.instruments import AssetId, InstrumentId

BINANCE_VENUE = "binanceusdm"
_DEFAULT_MMR = 0.005

logger = logging.getLogger(__name__)
VENUES = ("binanceusdm", "bybit", "bingx", "hyperliquid", "okx")
_MARKET_OPTIONS = {
    "binanceusdm": ["linear"],
    "bybit": ["linear"],
    "bingx": ["swap"],
    "hyperliquid": ["swap"],
    "okx": ["swap"],
}
_priority: ContextVar[tuple[bool, int]] = ContextVar("exchange_priority", default=(False, 1))
_watch_oi_budget: ContextVar[bool] = ContextVar("watch_oi_budget", default=False)
_http_status: ContextVar[int | None] = ContextVar("http_status", default=None)
_BAN_UNTIL = re.compile(r"banned until (\d{12,})")


class RestCircuitOpen(RuntimeError):
    pass


class IncompleteTradePagination(RuntimeError):
    pass


class RestStageTimeout(TimeoutError):
    def __init__(self, stage: str, cause: BaseException):
        self.stage = stage
        super().__init__(f"stage={stage} cause={type(cause).__name__}")


def batch_oi_allows_fallback(exc: Exception) -> bool:
    return isinstance(exc, (NotSupported, BadRequest, BadResponse, ValueError, TypeError))


def log_rest_failure(log, venue: str, operation: str, exc: Exception) -> None:
    status = (getattr(exc, "status", None) or getattr(exc, "status_code", None)
              or getattr(getattr(exc, "response", None), "status", None)
              or getattr(getattr(exc, "response", None), "status_code", None))
    log.warning("CCXT %s %s failed (%s): http_status=%s %s",
                venue, operation, type(exc).__name__, status or "—", str(exc)[:180])


class RestBreaker:
    def __init__(self, venue: str):
        self.venue = venue
        self.failures = 0
        self.openings = 0
        self.until = 0.0
        self.probe = False

    def allow(self, now: float) -> bool:
        if not self.until:
            return True
        if now < self.until or self.probe:
            return False
        self.probe = True
        return True

    def finish(self, now: float, *, network_failure: bool = False) -> None:
        was_open = bool(self.until)
        if was_open and not self.probe:
            return
        self.probe = False
        if network_failure:
            self.failures += 1
            if self.failures >= 3:
                backoff_s = min(120, 30 * (1 + max(0, self.failures - 3))) * jitter_uniform(0.85, 1.15)
                self.until = now + backoff_s
                if not was_open:
                    self.openings += 1
                    logger.warning("CCXT %s REST circuit opened for %.0fs (failures=%d)", self.venue, backoff_s, self.failures)
        else:
            if was_open:
                logger.info("CCXT %s REST circuit closed", self.venue)
            self.failures = 0
            self.until = 0.0


class VenueBudget:
    """Local reserve for interactive traffic with shared exchange cooldown."""

    def __init__(self, limit: int, *, window_sec: float = 60.0, reserve_p0: int = 0) -> None:
        self.limit = limit
        self.window_sec = window_sec
        self.reserve_p0 = reserve_p0
        self.used = 0
        self.minute = -1
        self.resume_at = 0.0
        self.backoff = 1.0
        self.http_429 = 0

    def roll(self, now: float) -> None:
        bucket = int(now // self.window_sec)
        if self.minute != bucket:
            self.minute, self.used = bucket, 0

    async def acquire(self, *, interactive: bool, weight: int) -> None:
        if interactive:
            ceiling = self.limit
        else:
            ceiling = self.limit - self.reserve_p0 if self.reserve_p0 > 0 else int(self.limit * 0.75)
        if not 0 < weight <= ceiling:
            raise ValueError("REST weight exceeds request budget")
        while True:
            blocked = self.resume_at - time.monotonic()
            if blocked > 0:
                if interactive and blocked > 10.0:
                    raise RuntimeError(f"REST cooldown active ({int(blocked)}s)")
                await asyncio.sleep(blocked)
                continue
            now = time.monotonic()
            self.roll(now)
            if self.used + weight <= ceiling:
                self.used += weight
                return
            await asyncio.sleep(min(1.0, self.window_sec - now % self.window_sec + 0.05))

    def observe(self, status: int, headers: Any, body: str, *, url: str = "") -> None:
        self.roll(time.monotonic())
        headers = {k.lower(): v for k, v in (headers or {}).items()}
        if "bookticker" not in url.lower() and "/futures/data/" not in url.lower():
            try:
                self.used = max(self.used, int(headers.get("x-mbx-used-weight-1m", 0)))
            except (TypeError, ValueError):
                pass
        if status not in (418, 429):
            if 200 <= status < 300:
                self.backoff = 1.0
            return
        self.http_429 += status == 429
        delay = self.backoff * jitter_uniform(0.85, 1.15)
        retry_delay = self._retry_after_seconds(headers.get("retry-after"))
        if retry_delay is not None:
            delay = retry_delay
        ban = _BAN_UNTIL.search(body or "")
        if ban:
            ban_delay = int(ban[1]) / 1000 - time.time()
            if math.isfinite(ban_delay):
                delay = max(delay, ban_delay)
        # An explicit exchange deadline can exceed the local fallback backoff.
        delay = max(1.0, delay) if math.isfinite(delay) else 60.0
        self.resume_at = max(self.resume_at, time.monotonic() + delay)
        self.backoff = min(60.0, self.backoff * 2)

    @staticmethod
    def _retry_after_seconds(retry: str | None) -> float | None:
        if not retry:
            return None
        try:
            seconds = float(retry)
        except ValueError:
            try:
                seconds = parsedate_to_datetime(retry).timestamp() - time.time()
            except (TypeError, ValueError, OverflowError):
                return None
        return seconds if math.isfinite(seconds) else None


class _BudgetedClient:
    def __init__(self, config: dict[str, Any], budget: VenueBudget,
                 extra_budgets: dict[str, VenueBudget] | None = None) -> None:
        self.budget = budget
        self.extra_budgets = extra_budgets or {}
        super().__init__(config)  # type: ignore[call-arg]

    def _pool_for_url(self, url: str) -> VenueBudget:
        low = str(url).lower()
        if "/futures/data/" in low and "fapiData" in self.extra_budgets:
            return self.extra_budgets["fapiData"]
        if ("/fapi/v1/fundingrate" in low or "/fapi/v1/fundinginfo" in low) and "fapiFunding" in self.extra_budgets:
            return self.extra_budgets["fapiFunding"]
        return self.budget

    async def fetch(self, url, method="GET", headers=None, body=None):
        interactive, weight = _priority.get()
        budget = self._pool_for_url(url)
        try:
            async with asyncio.timeout(1 if _watch_oi_budget.get() else 15):
                await budget.acquire(interactive=interactive, weight=weight)
        except TimeoutError as exc:
            raise RestStageTimeout("budget", exc) from exc
        except RuntimeError as exc:
            raise RuntimeError(f"stage=budget cause={type(exc).__name__}: {exc}") from exc
        _http_status.set(None)
        try:
            return await super().fetch(url, method, headers, body)
        except Exception as exc:
            if _http_status.get() is not None:
                exc.status = _http_status.get()
            raise

    def on_rest_response(self, status_code, status_text, url, method,
                         response_headers, response_body, request_headers, request_body):
        _http_status.set(status_code)
        pool = self._pool_for_url(url)
        pool.observe(status_code, response_headers, response_body, url=str(url))
        if status_code == 418:
            for other in (self.budget, *self.extra_budgets.values()):
                other.resume_at = max(other.resume_at, pool.resume_at)
        return super().on_rest_response(status_code, status_text, url, method,
                                        response_headers, response_body, request_headers, request_body)


@dataclass(frozen=True, slots=True)
class DerivativePoint:
    ts_ms: int
    oi_usd: float | None
    funding_rate: float | None = None
    funding_hours: float | None = None
    funding_observed_at_ms: int | None = None
    next_funding_ms: int | None = None
    oi_qty: float | None = None


def aggregate_derivatives(
    current: dict[str, DerivativePoint],
    previous: dict[str, DerivativePoint],
    *,
    now_ms: int,
    max_age_ms: int,
    previous_as_of_ms: int,
) -> tuple[float | None, float | None, float | None]:
    """Fresh OI, matched-source OI change in percent, OI-weighted 8h funding."""
    fresh = {venue: p for venue, p in current.items()
             if 0 <= now_ms - p.ts_ms <= max_age_ms
             and p.oi_usd is not None and math.isfinite(p.oi_usd) and p.oi_usd > 0}
    matched = {venue: previous[venue] for venue in fresh if venue in previous
               and 0 <= previous_as_of_ms - previous[venue].ts_ms <= max_age_ms
               and (prev_oi := previous[venue].oi_usd) is not None and math.isfinite(prev_oi)
               and prev_oi > 0}
    baseline = sum(float(p.oi_usd or 0.0) for p in matched.values())
    change = (sum(float(fresh[key].oi_usd or 0.0) for key in matched) / baseline - 1) * 100 if baseline else None
    funded = [p for p in fresh.values() if p.funding_rate is not None and math.isfinite(p.funding_rate)
              and p.funding_hours is not None and math.isfinite(p.funding_hours) and p.funding_hours > 0]
    weight = sum(float(p.oi_usd or 0.0) for p in funded)
    funding = sum(
        float(p.funding_rate or 0.0) * 8 / float(p.funding_hours or 8.0) * float(p.oi_usd or 0.0)
        for p in funded
    ) / weight if weight else None
    return sum(float(p.oi_usd or 0.0) for p in fresh.values()) if fresh else None, change, funding


@dataclass(frozen=True, slots=True)
class Liquidation:
    instrument: InstrumentId
    ts_ms: int
    price: float
    notional_usd: float
    side: str
    price_kind: str | None = None
    qty_source: str | None = None


def normalize_liquidation(instrument: InstrumentId, row: dict[str, Any]) -> Liquidation | None:
    if row.get("side") not in {"buy", "sell"}:
        return None
    try:
        price = float(row["price"])
        ts_ms = int(row["timestamp"])
        value = row.get("quoteValue")
        if value is None:
            value = float(row["contracts"]) * float(instrument.contract_size or 1.0) * price
        value = float(value)
    except (TypeError, ValueError, OverflowError, KeyError):
        return None
    if ts_ms <= 0 or not math.isfinite(price) or price <= 0 or not math.isfinite(value) or value <= 0:
        return None
    return Liquidation(
        instrument, ts_ms, price, value, "long" if row["side"] == "sell" else "short",
        row.get("price_kind"), row.get("qty_source"),
    )


class _BingXSwapOnly:
    async def fetch_markets(self, params=None):
        return await self.fetch_swap_markets(params or {})


class _BinanceClosedCandles:
    on_closed_candle = None
    on_live_candle = None
    def handle_ohlcv(self, client, message):
        super().handle_ohlcv(client, message)
        row = message.get("k") or {}
        if row.get("x") is True and self.on_closed_candle is not None:
            self.on_closed_candle(row)
        elif row.get("x") is False and self.on_live_candle is not None:
            self.on_live_candle(row)


class _BatchedLiquidations:
    on_liquidation_frame = None

    def handle_liquidation(self, client, message):
        raw_rows = message.get("data")
        if not isinstance(raw_rows, list):
            return super().handle_liquidation(client, message)
        rows = []
        by_symbol = defaultdict(list)
        for entry in self._liquidation_entries(raw_rows):
            row = self.parse_ws_liquidation(entry)
            row.update(
                price_kind="bankruptcy",
                qty_source="reported_size" if self.id == "okx" else "executed_size",
            )
            rows.append(row)
            by_symbol[row.get("symbol")].append(row)
        if not rows:
            return
        if self.on_liquidation_frame is not None:
            self.on_liquidation_frame(rows)
        client.resolve(rows, "liquidations")
        for symbol, batch in by_symbol.items():
            client.resolve(batch, "liquidations::" + symbol)

    def _liquidation_entries(self, raw_rows):
        for raw in raw_rows:
            if not isinstance(raw, dict):
                continue
            if self.id != "okx":
                yield raw
                continue
            details = raw.get("details")
            if isinstance(details, list):
                for detail in details:
                    if isinstance(detail, dict):
                        yield {**raw, "details": [detail]}


class MultiExchangeTransport:
    def __init__(self, venues=VENUES, *, include_spot: bool = True) -> None:
        self.clients: dict[str, Any] = {}
        self.include_spot = include_spot
        self.rest_breakers = {venue: RestBreaker(venue) for venue in venues}
        if include_spot and "binanceusdm" in self.rest_breakers:
            self.rest_breakers["binance-spot"] = RestBreaker("binance-spot")
        self.instruments: dict[str, dict[str, InstrumentId]] = {}
        self.by_asset: dict[AssetId, list[InstrumentId]] = defaultdict(list)
        self.oi_samples: dict[InstrumentId, deque[DerivativePoint]] = {}
        self._spot = None
        self._spot_lock = asyncio.Lock()
        self._sessions: list[aiohttp.ClientSession] = []
        self._market_retries: set[asyncio.Task] = set()
        self.catalog_updated = asyncio.Event()
        self._liquidations_seen: dict[tuple, float] = {}
        for venue in venues:
            mixin = {
                "bingx": (_BingXSwapOnly,), "binanceusdm": (_BinanceClosedCandles,),
                "bybit": (_BatchedLiquidations,), "okx": (_BatchedLiquidations,),
            }.get(venue, ())
            adapter = type(f"Budgeted{venue}", (_BudgetedClient, *mixin, getattr(pro, venue)), {})
            opts: dict[str, Any] = {
                "defaultType": "swap",
                "adjustForTimeDifference": True,
                "fetchMarkets": {"types": _MARKET_OPTIONS[venue]},
                "tradesLimit": 200,
                "OHLCVLimit": 10,
                "ordersLimit": 100,
                "liquidationsLimit": 256,
            }
            if venue == "binanceusdm":
                budget = VenueBudget(1800, window_sec=60.0, reserve_p0=300)
                extra = {
                    "fapiData": VenueBudget(650, window_sec=300.0, reserve_p0=150),
                    "fapiFunding": VenueBudget(350, window_sec=300.0, reserve_p0=50),
                }
            else:
                budget = VenueBudget(1200)
                extra = None
            self.clients[venue] = adapter({
                "enableRateLimit": True,
                "timeout": 12000,
                "newUpdates": True,
                "options": opts,
            }, budget, extra)

    def _attach_session(self, client: Any) -> None:
        if getattr(client, "session", None) is None:
            session = aiohttp.ClientSession(
                connector=aiohttp.TCPConnector(limit=100, limit_per_host=24, ttl_dns_cache=120),
                timeout=aiohttp.ClientTimeout(total=30.0, connect=5.0, sock_read=10.0),
            )
            client.session = session
            client.own_session = False
            self._sessions.append(session)

    def clear_dns_caches(self) -> None:
        for session in self._sessions:
            connector = getattr(session, "connector", None)
            if connector is not None and hasattr(connector, "clear_dns_cache"):
                connector.clear_dns_cache()

    def ccxt_ws_clients_count(self) -> int:
        total = 0
        for client in self.clients.values():
            total += len(getattr(client, "clients", None) or ())
        if self._spot is not None:
            total += len(getattr(self._spot, "clients", None) or ())
        return total

    async def reload_secondary_catalogs(self) -> None:
        catalog_changed = False
        for venue in tuple(self.clients):
            if venue == BINANCE_VENUE:
                continue
            try:
                async with asyncio.timeout(15):
                    markets = await self.rest(venue, "load_markets", True)
                instruments = {}
                for market in markets.values():
                    instrument = InstrumentId.from_market(venue, market)
                    if instrument is not None:
                        instruments[instrument.native_id] = instrument
                previous = self.instruments.get(venue, {})
                if instruments and instruments != previous:
                    self._apply_secondary_catalog(venue, instruments, previous)
                    catalog_changed = True
            except Exception as error:
                logger.warning("CCXT %s secondary catalog reload failed: %s", venue, type(error).__name__)
        if catalog_changed:
            self.catalog_updated.set()

    def _apply_secondary_catalog(self, venue, instruments, previous) -> None:
        added = instruments.keys() - previous.keys()
        removed = previous.keys() - instruments.keys()
        changed = {key for key in instruments.keys() & previous.keys() if instruments[key] != previous[key]}
        self.instruments[venue] = instruments
        by_asset = defaultdict(list)
        for asset, contracts in self.by_asset.items():
            by_asset[asset].extend(item for item in contracts if item.venue != venue)
        for instrument in instruments.values():
            by_asset[instrument.asset].append(instrument)
        self.by_asset = by_asset
        logger.info("CCXT %s secondary catalog diff added=%s removed=%s changed=%s",
                    venue, sorted(added), sorted(removed), sorted(changed))

    async def __aenter__(self) -> MultiExchangeTransport:
        for client in self.clients.values():
            self._attach_session(client)

        venues = tuple(self.clients)
        try:
            jobs = [self._load_initial_catalog(venue) for venue in venues]
            if self.include_spot and "binanceusdm" in self.clients:
                jobs.append(self.binance_spot())
            results = await asyncio.gather(*jobs, return_exceptions=True)
            if len(results) > len(venues) and isinstance(results[-1], BaseException):
                raise results[-1]
            for venue, result in zip(venues, results[:len(venues)], strict=True):
                if isinstance(result, BaseException):
                    if venue == "binanceusdm":
                        raise result
                    logger.warning("CCXT %s catalog deferred: %s", venue, type(result).__name__)
                    task = asyncio.create_task(self._retry_initial_catalog(venue), name=f"ccxt-catalog-retry-{venue}")
                    self._market_retries.add(task)
                    task.add_done_callback(self._market_retries.discard)
        except BaseException:
            await self.close()
            raise
        return self

    async def _load_initial_catalog(self, venue: str) -> None:
        async with asyncio.timeout(24 if venue == "binanceusdm" else 15):
            markets = await self.rest(venue, "load_markets")
        instruments = {}
        for market in markets.values():
            instrument = InstrumentId.from_market(venue, market)
            if instrument is not None:
                instruments[instrument.native_id] = instrument
                self.by_asset[instrument.asset].append(instrument)
        if not instruments:
            raise RuntimeError(f"{venue}: no eligible perpetual markets")
        self.instruments[venue] = instruments
        logger.info("CCXT %s loaded %d perpetual markets", venue, len(instruments))

    async def _retry_initial_catalog(self, venue: str) -> None:
        while True:
            await asyncio.sleep(30)
            try:
                await self._load_initial_catalog(venue)
            except Exception as error:
                logger.warning("CCXT %s catalog retry failed: %s", venue, type(error).__name__)
            else:
                self.catalog_updated.set()
                return

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def reload_binance_catalog(self) -> None:
        venue = "binanceusdm"
        await self.binance_spot()
        markets, _ = await asyncio.gather(self.rest(venue, "load_markets", True), self.rest("binance-spot", "load_markets", True))
        instruments = {}
        by_asset = defaultdict(list)
        for asset, contracts in self.by_asset.items():
            by_asset[asset].extend(item for item in contracts if item.venue != venue)
        for market in markets.values():
            instrument = InstrumentId.from_market(venue, market)
            if instrument is not None:
                instruments[instrument.native_id] = instrument
                by_asset[instrument.asset].append(instrument)
        self.instruments[venue] = instruments
        self.by_asset = by_asset

    async def binance_spot(self):
        async with self._spot_lock:
            if self._spot is not None:
                return self._spot
            adapter = type("BudgetedBinanceSpot", (_BudgetedClient, pro.binance), {})
            session = aiohttp.ClientSession(
                connector=aiohttp.TCPConnector(limit=100, limit_per_host=24, ttl_dns_cache=120),
                timeout=aiohttp.ClientTimeout(total=30.0, connect=5.0, sock_read=10.0),
            )
            client = None
            try:
                client = adapter({
                    "enableRateLimit": True, "timeout": 12000, "newUpdates": True,
                    "session": session,
                    "options": {"defaultType": "spot", "fetchMarkets": {"types": ["spot"]},
                                "tradesLimit": 200, "OHLCVLimit": 10},
                }, VenueBudget(4500, window_sec=60.0, reserve_p0=500))
                async with asyncio.timeout(24):
                    await client.load_markets()
            except BaseException:
                try:
                    if client is not None:
                        await client.close()
                finally:
                    await session.close()
                raise
            self._sessions.append(session)
            self._spot = client
            return client

    async def close(self) -> None:
        retries = tuple(self._market_retries)
        for task in retries:
            task.cancel()
        await asyncio.gather(*retries, return_exceptions=True)
        clients = list(self.clients.values())
        if self._spot is not None:
            clients.append(self._spot)
        results = await asyncio.gather(*(client.close() for client in clients), return_exceptions=True)
        for client, result in zip(clients, results, strict=True):
            if isinstance(result, BaseException):
                logger.warning("CCXT %s close failed: %s", client.id, result)
        for session in self._sessions:
            try:
                if not session.closed:
                    await session.close()
            except Exception as exc:
                logger.warning("Transport session close error: %s", type(exc).__name__)
        self._sessions.clear()

    async def rest(self, venue: str, method: str, *args: Any,
                   interactive: bool = False, weight: int = 1, watch_oi: bool = False, **kwargs: Any) -> Any:
        breaker = self.rest_breakers[venue]
        if not breaker.allow(time.monotonic()):
            raise RestCircuitOpen(f"{venue}: REST circuit open")
        probe = breaker.probe
        token = _priority.set((interactive, weight))
        stage_token = _watch_oi_budget.set(watch_oi)
        try:
            client = self._spot if venue == "binance-spot" else self.clients[venue]
            async with asyncio.timeout(30):
                result = await getattr(client, method)(*args, **kwargs)
        except asyncio.CancelledError:
            if probe:
                breaker.probe = False
            raise
        except Exception as exc:
            self._finish_rest_attempt(breaker, probe, exc)
            if watch_oi and isinstance(exc, RequestTimeout):
                raise RestStageTimeout("http", exc) from exc
            raise
        else:
            self._finish_rest_attempt(breaker, probe)
            return result
        finally:
            _watch_oi_budget.reset(stage_token)
            _priority.reset(token)

    def _finish_rest_attempt(self, breaker: RestBreaker, probe: bool, error: Exception | None = None) -> None:
        if breaker.until and not probe:
            return
        if error is None:
            breaker.finish(time.monotonic())
        else:
            breaker.finish(time.monotonic(), network_failure=self._is_rest_network_failure(error))

    @staticmethod
    def _is_rest_network_failure(exc: Exception) -> bool:
        if isinstance(exc, RestStageTimeout):
            return exc.stage in ("http", "network")
        return isinstance(exc, (NetworkError, TimeoutError))

    async def binance_klines(self, symbol: str, timeframe: str, limit: int,
                             *, interactive: bool = False, start_ms: int | None = None,
                             end_ms: int | None = None) -> list[list[Any]]:
        # Unified OHLCV omits quote volume and taker-buy quote volume.
        if limit < 100:
            weight = 1
        elif limit < 500:
            weight = 2
        elif limit <= 1000:
            weight = 5
        else:
            weight = 10
        params = {"symbol": symbol, "interval": timeframe, "limit": limit}
        if start_ms is not None:
            params["startTime"] = start_ms
        if end_ms is not None:
            params["endTime"] = end_ms - 1
        return await self.rest("binanceusdm", "fapiPublicGetKlines", params,
                               interactive=interactive, weight=weight)

    async def binance_minute_trades(self, symbol: str, start_ms: int):
        stop_ms = start_ms + 60_000
        base = {"symbol": symbol, "limit": 1000}
        query = {**base, "startTime": start_ms, "endTime": stop_ms - 1}
        trades = []
        last_id = None
        for _ in range(32):
            page = await self.rest("binanceusdm", "fapiPublicGetAggTrades", query, weight=20)
            for row in page:
                stamp, agg_id = int(row["T"]), int(row["a"])
                if start_ms <= stamp < stop_ms:
                    trades.append((stamp, agg_id, float(row["p"])))
            if len(page) < 1000 or int(page[-1]["T"]) >= stop_ms:
                return trades
            newest = int(page[-1]["a"])
            if last_id is not None and newest <= last_id:
                reason = "non-increasing aggTrade ID"
                break
            last_id = newest
            query = {**base, "fromId": newest + 1}
        else:
            reason = "32-page limit"
        detail = f"{symbol} minute={start_ms} last_agg_id={last_id}: {reason}"
        logger.warning("Incomplete Binance aggTrade replay: %s", detail)
        raise IncompleteTradePagination(detail)


    async def positions(self, address: str) -> list[dict[str, Any]]:
        return await self.rest("hyperliquid", "fetch_positions", None, {"user": address}, weight=2)

    async def hyperliquid_predicted_fundings(self) -> dict[str, dict[str, float]]:
        rows = await self.rest("hyperliquid", "publicPostInfo", {"type": "predictedFundings"}, weight=20)
        out: dict[str, dict[str, float]] = {}
        for entry in rows or ():
            if not isinstance(entry, (list, tuple)) or len(entry) < 2:
                continue
            coin = str(entry[0] or "").upper()
            venues_raw = entry[1]
            if not coin or not isinstance(venues_raw, (list, tuple)):
                continue
            by_venue = self._normalize_funding_rows(venues_raw)
            if by_venue:
                out[coin] = by_venue
        return out

    @staticmethod
    def _normalize_funding_rows(venues_raw) -> dict[str, float]:
        by_venue: dict[str, float] = {}
        for pair in venues_raw:
            if not isinstance(pair, (list, tuple)) or len(pair) < 2 or not isinstance(pair[1], dict):
                continue
            venue_name = str(pair[0] or "")
            if venue_name not in {"BinPerp", "BybitPerp", "HlPerp"}:
                continue
            try:
                rate = float(pair[1]["fundingRate"])
                hours = float(pair[1].get("fundingIntervalHours") or 8.0)
            except (KeyError, TypeError, ValueError):
                continue
            if math.isfinite(rate) and math.isfinite(hours) and hours > 0:
                by_venue[venue_name] = rate * 8.0 / hours
        return by_venue

    async def hyperliquid_hlp_children(self, vault_address: str) -> tuple[str, ...]:
        details = await self.rest(
            "hyperliquid", "publicPostInfo",
            {"type": "vaultDetails", "vaultAddress": vault_address},
            weight=20,
        )
        rel = (details or {}).get("relationship") or {}
        children = ((rel.get("data") or {}).get("childAddresses")) or ()
        return tuple(str(addr) for addr in children if addr)

    async def hyperliquid_clearinghouse_positions(self, address: str) -> dict[str, float]:
        state = await self.rest(
            "hyperliquid", "publicPostInfo",
            {"type": "clearinghouseState", "user": address},
            weight=2,
        )
        out: dict[str, float] = {}
        for row in (state or {}).get("assetPositions") or ():
            if (position := self._signed_clearinghouse_position(row)) is not None:
                coin, notional = position
                out[coin] = out.get(coin, 0.0) + notional
        return out

    def _signed_clearinghouse_position(self, row) -> tuple[str, float] | None:
        pos = (row or {}).get("position") or {}
        coin = str(pos.get("coin") or "").upper()
        try:
            size = float(pos.get("szi") or 0.0)
            val = abs(float(pos.get("positionValue") or 0.0))
        except (TypeError, ValueError):
            return None
        if not coin or not self._is_valid_open_position(size, val):
            return None
        return coin, val if size > 0.0 else -val

    @staticmethod
    def _is_valid_open_position(size: float, value: float) -> bool:
        return math.isfinite(size) and (size > 0.0 or size < 0.0) and math.isfinite(value) and value > 0.0

    async def open_interest_history(self, instrument: InstrumentId, timeframe: str,
                                    limit: int, *, interactive: bool = False) -> list[dict[str, Any]]:
        exchange = self.clients[instrument.venue]
        if exchange.has.get("fetchOpenInterestHistory"):
            req_tf = timeframe
            req_limit = limit
            if instrument.venue == "okx" and req_tf == "15m":
                req_tf = "5m"
                req_limit = min(100, req_limit)
            return await self.rest(instrument.venue, "fetch_open_interest_history",
                                   instrument.symbol, req_tf, None, req_limit,
                                   interactive=interactive)
        samples = list(self.oi_samples.get(instrument, ()))
        return [{"timestamp": p.ts_ms, "openInterestValue": p.oi_usd} for p in samples[-limit:]]

    async def top_long_short_position_history(
        self, symbol: str, timeframe: str = "15m", limit: int = 96, *, interactive: bool = False,
    ) -> list[dict[str, Any]]:
        instrument = self.instruments.get(BINANCE_VENUE, {}).get(symbol)
        if instrument is None:
            return []
        rows = await self.rest(
            BINANCE_VENUE,
            "fapiDataGetTopLongShortPositionRatio",
            {"symbol": instrument.native_id, "period": timeframe, "limit": limit},
            interactive=interactive,
            weight=1,
        )
        out: list[dict[str, Any]] = []
        for row in rows or ():
            try:
                ts_ms = int(row["timestamp"])
                long_acc = float(row["longAccount"])
                ratio = float(row["longShortRatio"]) if row.get("longShortRatio") is not None else None
            except (KeyError, TypeError, ValueError):
                continue
            if ts_ms > 0 and math.isfinite(long_acc) and 0.0 <= long_acc <= 1.0:
                out.append({"ts_ms": ts_ms, "long_share": long_acc, "long_short_ratio": ratio})
        return out

    async def public_leverage_tiers(
        self, asset: AssetId, *, native_symbol: str | None = None, interactive: bool = False,
    ) -> tuple[float | None, float]:
        # Binance fetchLeverageTiers requires private API credentials; use Bybit/OKX public endpoints.
        for venue in ("bybit", "okx"):
            client = self.clients.get(venue)
            if client is None or not client.has.get("fetchMarketLeverageTiers"):
                continue
            matches = [inst for inst in self.by_asset.get(asset, ()) if inst.venue == venue]
            if not matches:
                continue
            inst = matches[0]
            try:
                params = {"tdMode": "cross"} if venue == "okx" else {}
                tiers = await self.rest(
                    venue, "fetch_market_leverage_tiers", inst.symbol, params,
                    interactive=interactive, weight=1,
                )
            except Exception as exc:
                log_rest_failure(logger, venue, f"leverage_tiers {inst.symbol}", exc)
                continue
            limits = self._tier_limits(tiers)
            if limits is not None:
                return limits
        return self._binance_leverage_fallback(native_symbol)

    @staticmethod
    def _tier_limits(tiers) -> tuple[float, float] | None:
        if not tiers:
            return None
        tier0 = min(
            (t for t in tiers if isinstance(t, dict) and t.get("maxLeverage") is not None),
            key=lambda t: (int(t.get("tier") or 9999), -float(t.get("maxLeverage") or 0)),
            default=None,
        )
        if tier0 is None:
            return None
        try:
            max_lev = float(tier0["maxLeverage"])
        except (TypeError, ValueError):
            max_lev = None
        if max_lev is not None and (not math.isfinite(max_lev) or max_lev <= 1.0):
            max_lev = None
        try:
            mmr_raw = tier0.get("maintenanceMarginRate")
            mmr = float(mmr_raw) if mmr_raw is not None else _DEFAULT_MMR
        except (TypeError, ValueError):
            mmr = _DEFAULT_MMR
        if not math.isfinite(mmr) or not 0.0 < mmr < 0.5:
            mmr = _DEFAULT_MMR
        if max_lev is not None:
            return max_lev, mmr
        return None

    def _binance_leverage_fallback(self, native_symbol: str | None) -> tuple[float | None, float]:
        # Fallback: Binance exchangeInfo limits.leverage.max (if present) and default MMR=0.005.
        bn_client = self.clients.get(BINANCE_VENUE)
        bn_inst = self.instruments.get(BINANCE_VENUE, {}).get(native_symbol or "")
        if bn_client is not None and bn_inst is not None:
            try:
                market = bn_client.market(bn_inst.symbol)
                raw_max = ((market.get("limits") or {}).get("leverage") or {}).get("max")
                max_lev = float(raw_max) if raw_max is not None else None
                if max_lev is not None and (not math.isfinite(max_lev) or max_lev <= 1.0):
                    max_lev = None
                return max_lev, _DEFAULT_MMR
            except Exception as exc:
                logger.warning("Leverage metadata fallback failed for %s (%s)",
                               bn_inst.symbol, type(exc).__name__)
        return None, _DEFAULT_MMR

    async def funding_rate_history(
        self, instrument: InstrumentId, limit: int = 24, *, interactive: bool = False,
        start_ms: int | None = None, end_ms: int | None = None,
    ) -> list[tuple[int, float]]:
        client = self.clients.get(instrument.venue)
        if client is None or not client.has.get("fetchFundingRateHistory"):
            return []
        rows = await self.rest(
            instrument.venue, "fetch_funding_rate_history",
            instrument.symbol, start_ms, limit, {"until": end_ms} if end_ms is not None else {},
            interactive=interactive, weight=1,
        )
        out: list[tuple[int, float]] = []
        for row in rows or ():
            try:
                ts_ms = int(row["timestamp"])
                rate = float(row["fundingRate"])
            except (KeyError, TypeError, ValueError):
                continue
            if ts_ms > 0 and math.isfinite(rate):
                out.append((ts_ms, rate))
        out.sort(key=lambda item: item[0])
        return out

    async def premium_index_ohlcv(
        self, symbol: str, timeframe: str = "15m", limit: int = 96, *, interactive: bool = False,
    ) -> list[tuple[int, float]]:
        client = self.clients.get(BINANCE_VENUE)
        instrument = self.instruments.get(BINANCE_VENUE, {}).get(symbol)
        if client is None or instrument is None or not client.has.get("fetchPremiumIndexOHLCV"):
            return []
        weight = 1 if limit < 100 else 2
        rows = await self.rest(
            BINANCE_VENUE, "fetch_premium_index_ohlcv",
            instrument.symbol, timeframe, None, limit, interactive=interactive, weight=weight,
        )
        out: list[tuple[int, float]] = []
        for row in rows or ():
            try:
                ts_ms = int(row[0])
                close_val = float(row[4])
            except (IndexError, TypeError, ValueError):
                continue
            if ts_ms > 0 and math.isfinite(close_val):
                out.append((ts_ms, close_val))
        out.sort(key=lambda item: item[0])
        return out

    def record_derivative(self, instrument: InstrumentId, point: DerivativePoint) -> None:
        samples = self.oi_samples.setdefault(instrument, deque(maxlen=4096))
        if not samples or point.ts_ms > samples[-1].ts_ms:
            samples.append(point)

    def new_liquidations(self, venue: str, rows: list[dict]) -> list[Liquidation]:
        instruments = self.instruments.get(venue)
        if not instruments:
            return []
        by_symbol = {item.symbol: item for item in instruments.values()}
        now = time.monotonic()
        self._liquidations_seen = {key: stamp for key, stamp in self._liquidations_seen.items()
                                   if now - stamp < 300}
        result = []
        occurrences: Counter[tuple] = Counter()
        for row in rows:
            sym_key = row.get("symbol")
            instrument = by_symbol.get(sym_key) if isinstance(sym_key, str) else None
            if instrument is None:
                continue
            event = normalize_liquidation(instrument, row)
            if event is None:
                continue
            if event_id := row.get("id"):
                key = (instrument, event_id)
            else:
                identity = (instrument, event.ts_ms, event.side, event.price, event.notional_usd / event.price)
                occurrences[identity] += 1
                key = (*identity, occurrences[identity])
            if key not in self._liquidations_seen:
                self._liquidations_seen[key] = now
                result.append(event)
        return result
