"""Best-effort external sources; unavailable or stale providers remain None."""

from __future__ import annotations

import asyncio
import json
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Optional, Sequence

try:
    import tomllib
except ImportError:  # Python < 3.11
    tomllib = None  # type: ignore[assignment]

import aiohttp

from v2.engine.liq_map import HyperliquidPosition


HYPERLIQUID_INFO = "https://api.hyperliquid.xyz/info"
MACRO_KEYS = ("US10Y", "DXY", "USDJPY", "Gold", "Oil", "Nasdaq", "SPY", "VIX", "ETF_flows", "macro_calendar")


@dataclass(frozen=True, slots=True)
class ExternalSnapshot:
    as_of_ms: int
    hyperliquid_positions: Optional[tuple[HyperliquidPosition, ...]]
    hyperliquid_public_info: Optional[bool]
    macro: Mapping[str, Optional[Any]]
    external_feed_errors: int = 0


class HyperliquidFeed:
    """Poll clearinghouse states for explicitly curated wallet addresses."""

    def __init__(
        self,
        wallets: Optional[Sequence[str]] = None,
        *,
        endpoint: str = HYPERLIQUID_INFO,
        timeout_s: float = 8.0,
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
        self.endpoint = endpoint
        self.timeout_s = timeout_s
        self.min_poll_interval_s = min_poll_interval_s
        self._last_poll: dict[str, float] = {}
        self._position_cache: dict[str, tuple[float, tuple[HyperliquidPosition, ...]]] = {}
        self.error_count = 0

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
        timeout = aiohttp.ClientTimeout(total=self.timeout_s)
        now_ms = time.time_ns() // 1_000_000
        semaphore = asyncio.Semaphore(2)

        async def get(wallet: str, session: aiohttp.ClientSession) -> Optional[dict[str, Any]]:
            remaining = self.min_poll_interval_s - (time.monotonic() - self._last_poll.get(wallet, 0.0))
            if remaining > 0:
                await asyncio.sleep(remaining)
            async with semaphore:
                try:
                    async with session.post(self.endpoint, json={"type": "clearinghouseState", "user": wallet}) as response:
                        response.raise_for_status()
                        payload = await response.json()
                        if not isinstance(payload, dict) or not isinstance(payload.get("assetPositions"), list):
                            self.error_count += 1
                            return None
                        self._last_poll[wallet] = time.monotonic()
                        return payload
                except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
                    self.error_count += 1
                    return None

        async with aiohttp.ClientSession(timeout=timeout) as session:
            payloads = await asyncio.gather(*(get(wallet, session) for wallet in batch))
        if any(payload is None for payload in payloads):
            # A partial wallet sample is not mislabeled as a complete fact layer.
            return None
        positions: list[HyperliquidPosition] = []
        fetched_at = time.monotonic()
        for wallet, payload in zip(batch, payloads, strict=True):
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
                    source_as_of_ms=now_ms, confirmed_at=now_ms,
                ))
            self._position_cache[wallet] = (fetched_at, tuple(wallet_positions))
        cache_ttl = 20 * 60
        self._position_cache = {wallet: row for wallet, row in self._position_cache.items()
                                if fetched_at - row[0] <= cache_ttl}
        for _, wallet_positions in self._position_cache.values():
            positions.extend(wallet_positions)
        return tuple(positions)

    async def probe_public_info(self) -> Optional[bool]:
        """Check public Hyperliquid API reachability without inventing wallet facts."""
        timeout = aiohttp.ClientTimeout(total=self.timeout_s)
        try:
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.post(self.endpoint, json={"type": "meta"}) as response:
                    response.raise_for_status()
                    payload = await response.json()
                    available = isinstance(payload, dict) and payload.get("universe") is not None
                    if not available:
                        self.error_count += 1
                    return bool(available)
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
            self.error_count += 1
            return None


class MacroFeed:
    """Fetch configured JSON providers; unconfigured series are explicitly None."""

    def __init__(self, endpoints: Optional[Mapping[str, str]] = None, *, timeout_s: float = 8.0) -> None:
        self.endpoints = dict(endpoints or _macro_endpoints_from_env())
        self.timeout_s = timeout_s
        self.error_count = 0

    async def fetch(self) -> dict[str, Optional[Any]]:
        result: dict[str, Optional[Any]] = {key: None for key in MACRO_KEYS}
        if not self.endpoints:
            return result
        timeout = aiohttp.ClientTimeout(total=self.timeout_s)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async def request(key: str, url: str) -> tuple[str, Optional[Any]]:
                try:
                    async with session.get(url) as response:
                        response.raise_for_status()
                        return key, await response.json()
                except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
                    self.error_count += 1
                    return key, None
            rows = await asyncio.gather(*(request(key, url) for key, url in self.endpoints.items() if key in result))
        result.update(rows)
        return result


class ExternalFeeds:
    def __init__(self, hyperliquid: Optional[HyperliquidFeed] = None, macro: Optional[MacroFeed] = None) -> None:
        self.hyperliquid = hyperliquid or HyperliquidFeed()
        self.macro = macro or MacroFeed()

    @property
    def error_count(self) -> int:
        return self.hyperliquid.error_count + self.macro.error_count

    async def fetch(self) -> ExternalSnapshot:
        hl, public_info, macro = await asyncio.gather(
            self.hyperliquid.fetch_positions(), self.hyperliquid.probe_public_info(), self.macro.fetch()
        )
        return ExternalSnapshot(time.time_ns() // 1_000_000, hl, public_info, macro,
                                external_feed_errors=self.error_count)


def _valid_address(value: str) -> bool:
    return value.startswith("0x") and len(value) == 42 and all(c in "0123456789abcdefABCDEF" for c in value[2:])


def _optional_float(value: Any) -> Optional[float]:
    try:
        return float(value) if value is not None else None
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
    candidate = Path(file_name) if file_name else Path(__file__).resolve().parents[2] / "hl_accounts.json"
    try:
        payload = json.loads(candidate.read_text(encoding="utf-8"))
        wallets = payload.get("accounts", ()) if isinstance(payload, dict) else ()
        return tuple(str(item) for item in wallets) if isinstance(wallets, list) else ()
    except (OSError, ValueError, TypeError):
        return ()
