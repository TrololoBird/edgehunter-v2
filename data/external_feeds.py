"""Best-effort external sources; unavailable or stale providers remain None."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import csv
import io
import json
import logging
import math
import os
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from html.parser import HTMLParser
from pathlib import Path
from typing import Any, Mapping, Optional, Sequence

try:
    import tomllib
except ImportError:  # Python < 3.11
    tomllib = None  # type: ignore[assignment]

import aiohttp

from data.feed_values import now_ms as _exchange_now_ms
from engine.liq_map import HyperliquidPosition

logger = logging.getLogger(__name__)


MACRO_KEYS = ("US10Y", "DXY", "USDJPY", "Gold", "Oil", "Nasdaq", "SPY", "VIX", "ETF_flows", "macro_calendar")
DEFAULT_MACRO_ENDPOINTS = {
    "US10Y": "https://query1.finance.yahoo.com/v8/finance/chart/%5ETNX?range=5d&interval=1d",
    "DXY": "https://query1.finance.yahoo.com/v8/finance/chart/DX-Y.NYB?range=5d&interval=1d",
    "USDJPY": "https://query1.finance.yahoo.com/v8/finance/chart/JPY=X?range=5d&interval=1d",
    "Gold": "https://query1.finance.yahoo.com/v8/finance/chart/GC=F?range=5d&interval=1d",
    "Oil": "https://query1.finance.yahoo.com/v8/finance/chart/CL=F?range=5d&interval=1d",
    "Nasdaq": "https://query1.finance.yahoo.com/v8/finance/chart/%5EIXIC?range=5d&interval=1d",
    "SPY": "https://query1.finance.yahoo.com/v8/finance/chart/SPY?range=5d&interval=1d",
    "VIX": "https://query1.finance.yahoo.com/v8/finance/chart/%5EVIX?range=5d&interval=1d",
    "ETF_flows": "https://farside.co.uk/bitcoin-etf-flow-all-data/",
    "macro_calendar": "https://nfs.faireconomy.media/ff_calendar_thisweek.json",
}
MACRO_SOURCES = {
    "US10Y": "Yahoo Finance chart ^TNX (percent yield)",
    "DXY": "Yahoo Finance chart DX-Y.NYB",
    "USDJPY": "Yahoo Finance chart JPY=X",
    "Gold": "Yahoo Finance chart GC=F",
    "Oil": "Yahoo Finance chart CL=F",
    "Nasdaq": "Yahoo Finance chart ^IXIC",
    "SPY": "Yahoo Finance chart SPY",
    "VIX": "Yahoo Finance chart ^VIX",
    "ETF_flows": "Farside Investors Bitcoin ETF daily net flows",
    "macro_calendar": "Forex Factory weekly calendar JSON",
}
DEFAULT_ETF_FLOWS_PATH = Path(__file__).resolve().parent.parent / "etf_flows.json"


@dataclass(frozen=True, slots=True)
class ExternalSnapshot:
    as_of_ms: int
    hyperliquid_positions: Optional[tuple[HyperliquidPosition, ...]]
    hyperliquid_catalog_loaded: Optional[bool]
    macro: Mapping[str, Optional[Any]]
    hl_wallet_coverage: Optional[dict] = None
    external_feed_errors: int = 0
    macro_freshness: Mapping[str, dict[str, Any]] = field(default_factory=dict)


class _SessionOwner:
    _session: Optional[aiohttp.ClientSession] = None

    @asynccontextmanager
    async def session(self, **options: Any):
        if self._session is not None:
            yield self._session
        else:
            async with aiohttp.ClientSession(**options) as session:
                yield session

    async def close(self) -> None:
        if self._session is not None:
            await self._session.close()
            self._session = None


class HyperliquidFeed:
    """Poll clearinghouse states for explicitly curated wallet addresses."""

    def __init__(
        self,
        wallets: Optional[Sequence[str]] = None,
        *,
        min_poll_interval_s: float = 2.0,
        wallet_batch_size: Optional[int] = None,
    ) -> None:
        configured = wallets if wallets is not None else _configured_hl_wallets()
        try:
            max_wallets = (wallet_batch_size if wallet_batch_size is not None
                           else int(os.getenv("EDGEHUNTER_HL_MAX_WALLETS", "100")))
        except ValueError:
            max_wallets = 100
        self.wallets = tuple(dict.fromkeys(address for address in configured if _valid_address(address)))
        self.wallet_batch_size = min(100, max(0, max_wallets))
        self._wallet_cursor = 0
        self.transport = None
        self.min_poll_interval_s = min_poll_interval_s
        self._last_poll: dict[str, float] = {}
        self._position_cache: dict[str, tuple[float, tuple[HyperliquidPosition, ...]]] = {}
        self.error_count = 0
        self.errors_by_reason: Counter[str] = Counter()
        self.last_batch_successful_wallets = 0
        self.last_batch_failed_wallets = 0
        self.last_batch_positions = 0

    def _record_error(self, reason: str) -> None:
        self.error_count += 1
        self.errors_by_reason[reason] += 1

    def _next_wallet_batch(self) -> tuple[str, ...]:
        count = min(len(self.wallets), self.wallet_batch_size)
        if count == 0:
            return ()
        batch = tuple(self.wallets[(self._wallet_cursor + offset) % len(self.wallets)]
                      for offset in range(count))
        self._wallet_cursor = (self._wallet_cursor + count) % len(self.wallets)
        return batch

    async def fetch_positions(self) -> Optional[tuple[HyperliquidPosition, ...]]:
        batch = self._next_wallet_batch()
        if not batch:
            return None
        if self.transport is None:
            return None
        semaphore = asyncio.Semaphore(10)

        payloads = await asyncio.gather(*(self._fetch_wallet(wallet, semaphore) for wallet in batch))
        successful = [(wallet, payload) for wallet, payload in zip(batch, payloads, strict=True)
                      if payload is not None]
        self.last_batch_successful_wallets = len(successful)
        self.last_batch_failed_wallets = len(batch) - len(successful)
        positions: list[HyperliquidPosition] = []
        fetched_at = time.monotonic()
        for wallet, (received_mono, received_ms, payload) in successful:
            self._position_cache[wallet] = (received_mono, self._wallet_positions(wallet, received_ms, payload))
        cache_ttl = 40 * 60 if not successful and self._position_cache else 20 * 60
        self._position_cache = {wallet: row for wallet, row in self._position_cache.items()
                                if fetched_at - row[0] <= cache_ttl}
        for _, wallet_positions in self._position_cache.values():
            positions.extend(wallet_positions)
        self.last_batch_positions = len(positions)
        if not successful and not self._position_cache:
            return None
        return tuple(positions)

    async def _fetch_wallet(self, wallet: str, semaphore: asyncio.Semaphore) -> Optional[tuple[float, int, dict[str, Any]]]:
        remaining = self.min_poll_interval_s - (time.monotonic() - self._last_poll.get(wallet, 0.0))
        if remaining > 0:
            await asyncio.sleep(remaining)
        async with semaphore:
            try:
                transport: Any = self.transport
                positions = await transport.positions(wallet)
                received_mono = time.monotonic()
                received_ms = _exchange_now_ms()
                payload = {"assetPositions": [
                    {"position": position["info"].get("position", position["info"])}
                    for position in positions
                ]}
            except Exception as exc:
                if type(exc).__name__ != "RestCircuitOpen":
                    self._record_error(type(exc).__name__)
                return None
            self._last_poll[wallet] = received_mono
            return received_mono, received_ms, payload

    @staticmethod
    def _wallet_positions(wallet: str, received_ms: int, payload: dict[str, Any]) -> tuple[HyperliquidPosition, ...]:
        wallet_positions = []
        for row in payload.get("assetPositions", []):
            position = row.get("position", {})
            try:
                size = float(position["szi"])
                notional = abs(float(position["positionValue"]))
                liq = _optional_float(position.get("liquidationPx"))
            except (KeyError, TypeError, ValueError):
                continue
            if not size or notional <= 0 or liq is None:
                continue
            side = "long" if size > 0 else "short"
            wallet_positions.append(HyperliquidPosition(
                position_id=f"{wallet}:{position.get('coin', '')}", side=side,
                liquidation_price=liq, notional_usd=notional,
                source_as_of_ms=received_ms, confirmed_at=received_ms,
                coin=str(position.get("coin", "")).upper() or None,
            ))
        return tuple(wallet_positions)

    def wallet_coverage(self) -> dict:
        attempted = self.last_batch_successful_wallets + self.last_batch_failed_wallets
        return {
            "configured": len(self.wallets),
            "cached": len(self._position_cache),
            "attempted": attempted,
            "refreshed": self.last_batch_successful_wallets,
            "refresh_fraction": self.last_batch_successful_wallets / attempted if attempted else None,
            "cache_fraction": len(self._position_cache) / len(self.wallets) if self.wallets else None,
        }

    def catalog_loaded(self) -> Optional[bool]:
        return (bool(self.transport.instruments.get("hyperliquid"))
                if self.transport is not None else None)


class MacroFeed(_SessionOwner):
    """Fetch public market/calendar series; failed providers remain None."""

    def __init__(self, endpoints: Optional[Mapping[str, str]] = None, *, timeout_s: float = 8.0,
                 etf_flows_path: Optional[Path | str] = None) -> None:
        if endpoints is None:
            self.endpoints = {**DEFAULT_MACRO_ENDPOINTS, **_macro_endpoints_from_env()}
        elif endpoints:
            self.endpoints = {**DEFAULT_MACRO_ENDPOINTS, **endpoints}
        else:
            self.endpoints = dict(endpoints)
        self.timeout_s = timeout_s
        self.etf_flows_path = Path(etf_flows_path) if etf_flows_path is not None else DEFAULT_ETF_FLOWS_PATH
        self.error_count = 0
        self.errors_by_source: Counter[str] = Counter()
        self.last_error_by_source: dict[str, str] = {}
        self._cache: dict[str, tuple[float, Any]] = {}
        self.fetched_at_ms: dict[str, int] = {}
        self.source_ts_ms: dict[str, int] = {}
        self._cooldown_until: dict[str, float] = {}

    def _record_error(self, key: str, reason: str) -> None:
        self.error_count += 1
        self.errors_by_source[key] += 1
        self.last_error_by_source[key] = reason
        logger.warning("Macro feed error source=%s reason=%s", key, reason)

    async def fetch(self) -> dict[str, Optional[Any]]:
        result: dict[str, Optional[Any]] = dict.fromkeys(MACRO_KEYS)
        if not self.endpoints:
            return result
        timeout = aiohttp.ClientTimeout(total=self.timeout_s, connect=5.0, sock_read=self.timeout_s)
        now = time.monotonic()
        async with self.session(timeout=timeout, headers={"User-Agent": "Mozilla/5.0 EdgeHunterV2/2.0"}) as session:
            rows = await asyncio.gather(*(
                self._fetch_macro_endpoint(session, key, url, now) for key, url in self.endpoints.items()
                if key in result
            ))
        result.update(rows)
        return result

    CACHE_TTL_SECONDS = {"macro_calendar": 4 * 3600.0, "ETF_flows": 1800.0}

    async def _fetch_macro_endpoint(self, session, key: str, url: str, now: float) -> tuple[str, Optional[Any]]:
        cached = self._cache.get(key)
        cached_value = cached[1] if cached is not None else None
        if cached is not None and now - cached[0] < self.CACHE_TTL_SECONDS.get(key, 0.0):
            return key, cached_value
        if key == "ETF_flows" and (local_value := self._read_local_etf_flows(key, now)) is not None:
            return key, local_value
        if now < self._cooldown_until.get(key, 0.0):
            return key, cached_value
        try:
            return key, await self._request_macro_value(session, key, url, now, cached_value)
        except asyncio.TimeoutError:
            self._record_error(key, "timeout")
        except aiohttp.ClientResponseError as exc:
            self._record_error(key, f"http_{exc.status}")
        except aiohttp.ClientError:
            self._record_error(key, "client_error")
        except (ValueError, TypeError, csv.Error):
            self._record_error(key, "parse_error")
        return key, None

    def _read_local_etf_flows(self, key: str, now: float) -> Optional[Any]:
        local_value = _load_local_etf_flows(self.etf_flows_path)
        if local_value is None:
            return None
        try:
            file_mtime_ms = int(self.etf_flows_path.stat().st_mtime * 1000)
        except OSError:
            file_mtime_ms = time.time_ns() // 1_000_000
        self.fetched_at_ms[key] = file_mtime_ms
        self._cache[key] = (now, local_value)
        return local_value

    async def _request_macro_value(self, session, key: str, url: str, now: float, cached_value: Any) -> Optional[Any]:
        async with session.get(url) as response:
            if response.status != 200:
                if response.status == 429:
                    self._cooldown_until[key] = now + 1800.0
                self._record_error(key, f"http_{response.status}")
                await response.read()
                return cached_value
            body = await response.read()
        value, source_ts_ms = _parse_macro_payload_with_ts(key, url, body)
        if value is None:
            self._record_error(key, "unrecognized_or_empty_payload")
            return cached_value
        self.fetched_at_ms[key] = time.time_ns() // 1_000_000
        if source_ts_ms is not None:
            self.source_ts_ms[key] = source_ts_ms
        if key in self.CACHE_TTL_SECONDS:
            self._cache[key] = (now, value)
        return value


class ExternalFeeds:
    def __init__(self, hyperliquid: Optional[HyperliquidFeed] = None, macro: Optional[MacroFeed] = None) -> None:
        self.hyperliquid = hyperliquid or HyperliquidFeed()
        self.macro = macro or MacroFeed()
        self._macro_cache: dict[str, Any] = {}

    async def __aenter__(self) -> "ExternalFeeds":
        self.macro._session = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(limit=32, limit_per_host=12, ttl_dns_cache=120),
            timeout=aiohttp.ClientTimeout(total=self.macro.timeout_s, connect=5.0, sock_read=self.macro.timeout_s),
            headers={"User-Agent": "Mozilla/5.0 EdgeHunterV2/2.0"})
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.macro.close()

    @property
    def error_count(self) -> int:
        return self.hyperliquid.error_count + self.macro.error_count

    async def fetch(self) -> ExternalSnapshot:
        hl, macro = await asyncio.gather(self.hyperliquid.fetch_positions(), self.macro.fetch())
        self._macro_cache.update((key, value) for key, value in macro.items() if value is not None)
        now_ms = _exchange_now_ms()
        freshness = {}
        for key in macro:
            stamp = self.macro.fetched_at_ms.get(key)
            source_ts = self.macro.source_ts_ms.get(key)
            ttl_ms = (24 if key in {"ETF_flows", "macro_calendar"} else 6) * 3_600_000
            freshness[key] = {
                "fetched_at_ms": stamp,
                "source_ts_ms": source_ts,
                "stale": stamp is None or now_ms - stamp >= ttl_ms,
            }
        return ExternalSnapshot(now_ms, hl, self.hyperliquid.catalog_loaded(), {**macro, **self._macro_cache},
                                hl_wallet_coverage=self.hyperliquid.wallet_coverage(),
                                external_feed_errors=self.error_count, macro_freshness=freshness)


def _valid_address(value: str) -> bool:
    return value.startswith("0x") and len(value) == 42 and all(c in "0123456789abcdefABCDEF" for c in value[2:])


def _optional_float(value: Any) -> Optional[float]:
    try:
        result = float(value) if value is not None else None
        return result if result is not None and math.isfinite(result) else None
    except (TypeError, ValueError):
        return None


def _macro_endpoints_from_env() -> dict[str, str]:
    configured = _config_external_feeds().get("macro_endpoints", {})
    from_config = {key: str(value) for key, value in configured.items()
                   if key in MACRO_KEYS and isinstance(value, str) and value.startswith("https://")}
    result = dict(from_config)
    result.update({key: value for key in MACRO_KEYS
                   if (value := os.getenv(f"EDGEHUNTER_MACRO_{key.upper()}_URL"))})
    return result


def _parse_macro_payload_with_ts(key: str, url: str, body: bytes) -> tuple[Optional[Any], Optional[int]]:
    if "query1.finance.yahoo.com/v8/finance/chart/" in url:
        return _parse_yahoo_price_with_ts(json.loads(body))
    return _parse_macro_payload(key, url, body), None


def _parse_macro_payload(key: str, url: str, body: bytes) -> Optional[Any]:
    if key == "ETF_flows":
        return _parse_farside_flows(body.decode("utf-8", errors="replace"))
    if key == "macro_calendar":
        return _parse_calendar(json.loads(body))
    if "query1.finance.yahoo.com/v8/finance/chart/" in url:
        return _parse_yahoo_price_with_ts(json.loads(body))[0]
    if "fred.stlouisfed.org/graph/fredgraph.csv" in url or url.lower().endswith(".csv"):
        return _parse_last_csv_value(body.decode("utf-8-sig", errors="replace"))
    try:
        return json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None


def _parse_yahoo_price_with_ts(payload: Any) -> tuple[Optional[float], Optional[int]]:
    try:
        result = payload["chart"]["result"][0]
        meta = result["meta"]
        if not isinstance(meta, dict):
            return None, None
        value = meta.get("regularMarketPrice")
        if value is None:
            closes = result.get("indicators", {}).get("quote", [{}])[0].get("close", [])
            value = next((item for item in reversed(closes) if item is not None), None)
        raw_ts = meta.get("regularMarketTime")
        ts_ms = int(raw_ts) * 1000 if isinstance(raw_ts, (int, float)) and raw_ts > 0 else None
        return _optional_float(value), ts_ms
    except (KeyError, IndexError, TypeError, AttributeError):
        return None, None


def _parse_last_csv_value(text: str) -> Optional[float]:
    rows = list(csv.reader(io.StringIO(text)))
    for row in reversed(rows[1:]):
        if len(row) >= 2:
            value = row[1].strip()
            if value and value != ".":
                return _optional_float(value)
    return None


def _parse_calendar(payload: Any) -> Optional[list[dict[str, Any]]]:
    if not isinstance(payload, list):
        return None
    events: list[dict[str, Any]] = []
    for item in payload:
        if not isinstance(item, dict):
            continue
        raw_date = item.get("date")
        if not isinstance(raw_date, str):
            continue
        try:
            stamp = datetime.fromisoformat(raw_date.replace("Z", "+00:00"))
        except ValueError:
            continue
        if stamp.tzinfo is None:
            continue
        events.append({
            "ts_ms": int(stamp.timestamp() * 1000),
            "currency": item.get("country") or item.get("currency"),
            "event_name": item.get("title") or item.get("event"),
            "impact": item.get("impact"),
            "forecast": item.get("forecast"),
            "previous": item.get("previous"),
            "actual": item.get("actual"),
        })
    return events


class _TableRows(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.rows: list[list[str]] = []
        self._row: Optional[list[str]] = None
        self._cell: Optional[list[str]] = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, Optional[str]]]) -> None:
        if tag == "tr":
            self._row = []
        elif tag in {"td", "th"} and self._row is not None:
            self._cell = []

    def handle_data(self, data: str) -> None:
        if self._cell is not None:
            self._cell.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag in {"td", "th"} and self._row is not None and self._cell is not None:
            self._row.append(" ".join("".join(self._cell).split()))
            self._cell = None
        elif tag == "tr" and self._row is not None:
            if self._row:
                self.rows.append(self._row)
            self._row = None


def _flow_number(value: str) -> Optional[float]:
    text = value.strip().replace(",", "").replace("$", "").replace("£", "")
    if not text or text in {"-", "–", "—", "N/A"}:
        return None
    negative = text.startswith("(") and text.endswith(")")
    if negative:
        text = text[1:-1]
    number = _optional_float(text)
    return -number if negative and number is not None else number


def _parse_farside_flows(html: str) -> Optional[dict[str, Any]]:
    parser = _TableRows()
    parser.feed(html)
    for index, header in enumerate(parser.rows):
        normalized = [cell.casefold() for cell in header]
        date_index = next((i for i, cell in enumerate(normalized) if "date" in cell), None)
        total_index = next((i for i, cell in enumerate(normalized) if "total" in cell), None)
        if date_index is None or total_index is None:
            continue
        dated_rows: list[tuple[datetime, str, float]] = []
        for row in parser.rows[index + 1:]:
            if len(row) <= max(date_index, total_index):
                continue
            row_date = _parse_farside_date(row[date_index])
            value = _flow_number(row[total_index])
            if row_date is not None and value is not None:
                dated_rows.append((row_date, row[date_index], value))
        if dated_rows:
            _, date_label, value = max(dated_rows, key=lambda item: item[0])
            return {"date": date_label, "net_flow_usd_m": value}
    return None


def _load_local_etf_flows(path: Path) -> Optional[dict[str, Any]]:
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return None
    if not isinstance(payload, dict) or not payload:
        return None
    dated_rows: list[tuple[datetime, str, float]] = []
    for raw_date, raw_value in payload.items():
        if not isinstance(raw_date, str):
            continue
        row_date = _parse_farside_date(raw_date)
        value = _optional_float(raw_value)
        if row_date is not None and value is not None:
            dated_rows.append((row_date, raw_date.strip(), value))
    if not dated_rows:
        return None
    _, date_label, value = max(dated_rows, key=lambda item: item[0])
    return {"date": date_label, "net_flow_usd_m": value}


def _parse_farside_date(value: str) -> Optional[datetime]:
    text = value.strip()
    for fmt in ("%d %b %Y", "%d %B %Y", "%b %d, %Y", "%B %d, %Y",
                "%d/%m/%Y", "%m/%d/%Y", "%Y-%m-%d", "%d-%b-%Y", "%d-%b-%y"):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    return None


def _config_external_feeds() -> dict[str, Any]:
    path = Path(os.getenv("EDGEHUNTER_V2_CONFIG", "config.local.toml"))
    if tomllib is None or not path.is_file():
        return {}
    try:
        with path.open("rb") as handle:
            data = tomllib.load(handle)
        value = data.get("v2", {}).get("external_feeds", {})
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError, TypeError):
        return {}


def _configured_hl_wallets() -> tuple[str, ...]:
    env = tuple(item.strip() for item in os.getenv("EDGEHUNTER_HL_WALLETS", "").split(",") if item.strip())
    if env:
        return env
    config = _config_external_feeds().get("hyperliquid_wallets", ())
    if isinstance(config, list) and config:
        return tuple(str(item) for item in config)
    file_name = os.getenv("EDGEHUNTER_HL_WALLETS_FILE")
    candidate = Path(file_name) if file_name else Path(__file__).resolve().parents[1] / "hl_accounts.json"
    try:
        payload = json.loads(candidate.read_text(encoding="utf-8"))
        wallets = payload.get("accounts", ()) if isinstance(payload, dict) else ()
        return tuple(str(item) for item in wallets) if isinstance(wallets, list) else ()
    except (OSError, ValueError, TypeError):
        return ()
