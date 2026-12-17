"""Autonomous BingX VST Demo Executor — Single Source of Truth for live demo orders.

Completely decoupled from SignalBook. Uses:
- Strict VST-only host enforcement (open-api-vst.bingx.com / vst-open-api-ws.bingx.com)
- Non-blocking priority token-bucket rate limiter (urgent SL/close never blocked by reconcile)
- Server time synchronization (/openApi/swap/v2/server/time)
- Atomic entry + stopLoss + takeProfit in a single POST /openApi/swap/v2/trade/order
- BingX VST Private WebSocket (listenKey + GZIP + Ping/Pong) for instant ORDER_TRADE_UPDATE
- Lightweight 45s REST reconcile as safety net
- Honest risk sizing with cost_pct (fees + spread) in denominator; forbids risk_usdt <= 0
- Deterministic fill deduplication and per-symbol asyncio.Lock
"""

from __future__ import annotations

import asyncio
import gzip
import hashlib
import hmac
import json
import logging
import math
import sqlite3
import time
from dataclasses import dataclass
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Callable, Mapping
from urllib.parse import urlencode, urlparse

import aiohttp

from config import RuntimeConfig, VST_BASE_URL
from core.retry_delay import jitter_uniform

logger = logging.getLogger(__name__)

VST_HOST = "open-api-vst.bingx.com"
VST_WS_HOST = "vst-open-api-ws.bingx.com"
VST_WS_BASE = f"wss://{VST_WS_HOST}/swap-market"

RETRYABLE_VST_CODES = frozenset({109500, 106551, 100410, 100421})
TIMESTAMP_VST_CODES = frozenset({100421})
RETRY_BACKOFFS_S = (0.5, 1.5, 3.0)

DEFAULT_TAKER_FEE_PCT = 0.0005
DEFAULT_MAKER_FEE_PCT = 0.0002
DEFAULT_SPREAD_PCT = 0.0004


def assert_vst_rest_url(url: str) -> None:
    parsed = urlparse(url)
    if parsed.scheme != "https" or parsed.hostname != VST_HOST or parsed.netloc != VST_HOST:
        raise ValueError(f"Refusing non-VST BingX REST URL: {url}")


def assert_vst_ws_url(url: str) -> None:
    parsed = urlparse(url)
    if parsed.scheme != "wss" or parsed.hostname != VST_WS_HOST:
        raise ValueError(f"Refusing non-VST BingX WS URL: {url}")


def to_bingx_symbol(symbol: str) -> str:
    clean = symbol.strip().upper().replace("/", "").replace(":USDT", "")
    if "-" in clean:
        return clean
    if clean.endswith("USDT") and len(clean) > 4:
        return f"{clean[:-4]}-USDT"
    return clean


def from_bingx_symbol(exchange_symbol: str) -> str:
    return exchange_symbol.strip().upper().replace("-", "")


class BingXVSTError(RuntimeError):
    """Structured BingX VST API error preserving endpoint, code, and raw message."""

    def __init__(self, endpoint: str, code: int, msg: str) -> None:
        self.endpoint = endpoint
        self.code = code
        self.msg = msg
        super().__init__(f"BingX VST API error endpoint={endpoint} code={code} msg={msg}")


class BingXVSTUnavailable(RuntimeError):
    """Network or transport failure talking to BingX VST."""


class OrderState:
    QUEUED = "QUEUED"
    PENDING_SUBMIT = "PENDING_SUBMIT"
    SUBMITTED = "SUBMITTED"
    WORKING = "WORKING"
    FILLED = "FILLED"
    CLOSED = "CLOSED"
    CANCELLED = "CANCELLED"
    EXPIRED = "EXPIRED"
    REJECTED = "REJECTED"
    EMERGENCY_CLOSED = "EMERGENCY_CLOSED"

    TERMINAL = frozenset({CLOSED, CANCELLED, EXPIRED, REJECTED, EMERGENCY_CLOSED})
    ACTIVE = frozenset({QUEUED, PENDING_SUBMIT, SUBMITTED, WORKING, FILLED})


_VALID_ORDER_TRANSITIONS: dict[str, frozenset[str]] = {
    OrderState.QUEUED: frozenset({
        OrderState.SUBMITTED, OrderState.WORKING, OrderState.FILLED,
        OrderState.REJECTED, OrderState.EXPIRED, OrderState.CANCELLED,
    }),
    OrderState.PENDING_SUBMIT: frozenset({
        OrderState.SUBMITTED, OrderState.WORKING, OrderState.FILLED,
        OrderState.REJECTED, OrderState.EXPIRED, OrderState.CANCELLED,
    }),
    OrderState.SUBMITTED: frozenset({
        OrderState.WORKING, OrderState.FILLED, OrderState.CANCELLED,
        OrderState.EXPIRED, OrderState.REJECTED, OrderState.CLOSED, OrderState.EMERGENCY_CLOSED,
    }),
    OrderState.WORKING: frozenset({
        OrderState.FILLED, OrderState.CANCELLED, OrderState.EXPIRED,
        OrderState.CLOSED, OrderState.EMERGENCY_CLOSED,
    }),
    OrderState.FILLED: frozenset({OrderState.CLOSED, OrderState.EMERGENCY_CLOSED}),
    OrderState.CLOSED: frozenset(),
    OrderState.CANCELLED: frozenset(),
    OrderState.EXPIRED: frozenset(),
    OrderState.REJECTED: frozenset(),
    OrderState.EMERGENCY_CLOSED: frozenset(),
}


def resolve_position_direction(position: Mapping[str, Any], managed: Mapping[str, Any] | None = None) -> str:
    """Resolve effective LONG/SHORT direction safely in both hedge and one-way (BOTH) modes."""
    if managed is not None:
        m_dir = str(managed.get("direction") or "").upper()
        if m_dir in ("LONG", "SHORT"):
            return m_dir
    pos_side = str(position.get("positionSide") or "").upper()
    if pos_side in ("LONG", "SHORT"):
        return pos_side
    amt = float(position.get("positionAmt") or 0.0)
    return "LONG" if amt >= 0 else "SHORT"


def close_side_for_direction(direction: str) -> str:
    if direction == "LONG":
        return "SELL"
    if direction == "SHORT":
        return "BUY"
    raise ValueError(f"Expected LONG or SHORT direction for close side, got {direction!r}")


def infer_close_reason(
    *,
    direction: str,
    sl_price: float,
    tp1_price: float,
    close_order_type: str = "",
    close_price: float | None = None,
) -> str:
    otype = close_order_type.upper()
    if "STOP" in otype:
        return "VST_EXIT_SL"
    if "TAKE_PROFIT" in otype:
        return "VST_EXIT_TP"
    if close_price is not None and math.isfinite(close_price) and close_price > 0:
        if direction == "LONG":
            if close_price <= sl_price * 1.003:
                return "VST_EXIT_SL"
            if close_price >= tp1_price * 0.997:
                return "VST_EXIT_TP"
        else:
            if close_price >= sl_price * 0.997:
                return "VST_EXIT_SL"
            if close_price <= tp1_price * 1.003:
                return "VST_EXIT_TP"
    return "VST_EXIT_CLOSED"


def validate_order_transition(current: str, target: str) -> None:
    if current == target:
        return
    allowed = _VALID_ORDER_TRANSITIONS.get(current)
    if allowed is None or target not in allowed:
        raise ValueError(f"Invalid VST order FSM transition: {current} -> {target}")


@dataclass(frozen=True, slots=True)
class ContractSpec:
    symbol: str
    exchange_symbol: str
    tick_size: float
    step_size: float
    min_qty: float
    max_qty: float = 0.0
    price_precision: int = 4
    quantity_precision: int = 4


@dataclass(frozen=True, slots=True)
class OrderIntent:
    intent_id: str
    signal_id: str
    symbol: str
    direction: str  # "LONG" or "SHORT"
    timeframe: str
    order_type: str  # "MARKET" or "LIMIT"
    entry_price: float
    sl_price: float
    tp1_price: float
    tp2_price: float | None = None
    target_price: float | None = None
    risk_multiplier: float = 1.0
    created_at_ms: int = 0
    expires_at_ms: int = 0

    @property
    def effective_target_price(self) -> float:
        return float(self.target_price) if self.target_price is not None else float(self.tp1_price)


@dataclass(frozen=True, slots=True)
class OrderSizing:
    qty: float
    entry_price: float
    sl_price: float
    tp1_price: float
    effective_risk_usdt: float
    notional_usdt: float
    effective_stop_dist: float
    cost_pct: float


def _decimal_step(value: float, step: float, *, rounding: str) -> float:
    if not (math.isfinite(value) and math.isfinite(step) and step > 0):
        raise ValueError(f"Invalid value/step: value={value}, step={step}")
    d_val = Decimal(str(value))
    d_step = Decimal(str(step))
    steps = (d_val / d_step).to_integral_value(rounding=rounding)
    return float(steps * d_step)


def round_price(price: float, tick_size: float, *, mode: str = "nearest") -> float:
    rounding = {
        "floor": ROUND_FLOOR,
        "ceil": ROUND_CEILING,
        "nearest": ROUND_HALF_UP,
    }[mode]
    return _decimal_step(price, tick_size, rounding=rounding)


def round_qty(qty: float, step_size: float) -> float:
    return _decimal_step(qty, step_size, rounding=ROUND_FLOOR)


def format_decimal(value: float, precision: int) -> str:
    if precision <= 0:
        return str(int(round(value)))
    return f"{value:.{precision}f}".rstrip("0").rstrip(".") or "0"


def validate_live_quote_for_intent(
    intent: OrderIntent,
    bid: float,
    ask: float,
    mark: float,
) -> tuple[str | None, float, float]:
    """Validate live exchange quote before submitting a queued LIMIT or MARKET intent.

    Returns (reject_reason, ref_entry, spread_pct). Fail-closed on missing quotes for MARKET
    and on crossed entry_price for LIMIT (prevents unintended taker fills).
    """
    is_market = intent.order_type.upper() == "MARKET"
    has_mark = math.isfinite(mark) and mark > 0
    has_spread = math.isfinite(bid) and math.isfinite(ask) and bid > 0 and ask >= bid and has_mark
    if is_market:
        if not has_spread:
            return "VST_QUOTE_UNAVAILABLE", 0.0, 0.0
        return None, mark, (ask - bid) / mark
    if not has_mark:
        return "VST_QUOTE_UNAVAILABLE", 0.0, 0.0
    sign = 1 if intent.direction.upper() == "LONG" else -1
    if sign * (mark - intent.entry_price) <= 0:
        return "VST_LIMIT_PRICE_CROSSED", intent.entry_price, 0.0
    spread_pct = (ask - bid) / mark if has_spread else DEFAULT_SPREAD_PCT
    return None, intent.entry_price, spread_pct


def compute_order_sizing(
    *,
    direction: str,
    entry_price: float,
    sl_price: float,
    tp1_price: float,
    risk_usdt: float,
    risk_multiplier: float = 1.0,
    contract: ContractSpec,
    taker_fee_pct: float = DEFAULT_TAKER_FEE_PCT,
    maker_fee_pct: float = DEFAULT_MAKER_FEE_PCT,
    spread_pct: float = DEFAULT_SPREAD_PCT,
    is_market: bool = True,
    max_notional_usdt: float | None = None,
) -> OrderSizing:
    """Pure risk-based position sizing including fees + spread in stop_dist denominator."""
    if risk_usdt <= 0 or not math.isfinite(risk_usdt):
        raise ValueError(f"risk_usdt must be > 0, got {risk_usdt}")
    if risk_multiplier <= 0 or not math.isfinite(risk_multiplier):
        raise ValueError(f"risk_multiplier must be > 0, got {risk_multiplier}")
    if direction not in ("LONG", "SHORT"):
        raise ValueError(f"Invalid direction: {direction}")
    if not all(math.isfinite(x) and x > 0 for x in (entry_price, sl_price, tp1_price)):
        raise ValueError("Prices must be positive finite numbers")

    if direction == "LONG":
        r_entry = round_price(entry_price, contract.tick_size, mode="nearest")
        r_sl = round_price(sl_price, contract.tick_size, mode="floor")
        r_tp1 = round_price(tp1_price, contract.tick_size, mode="floor")
        if not (r_sl < r_entry < r_tp1):
            raise ValueError(f"Invalid LONG geometry after tick rounding: sl={r_sl} entry={r_entry} tp1={r_tp1}")
    else:
        r_entry = round_price(entry_price, contract.tick_size, mode="nearest")
        r_sl = round_price(sl_price, contract.tick_size, mode="ceil")
        r_tp1 = round_price(tp1_price, contract.tick_size, mode="ceil")
        if not (r_tp1 < r_entry < r_sl):
            raise ValueError(f"Invalid SHORT geometry after tick rounding: tp1={r_tp1} entry={r_entry} sl={r_sl}")

    cost_pct = (taker_fee_pct * 2.0 if is_market else maker_fee_pct + taker_fee_pct) + max(0.0, spread_pct)
    stop_dist = abs(r_entry - r_sl)
    effective_stop_dist = stop_dist + r_entry * cost_pct
    if effective_stop_dist <= 0:
        raise ValueError("effective_stop_dist must be positive")

    effective_risk = risk_usdt * risk_multiplier
    raw_qty = effective_risk / effective_stop_dist
    if max_notional_usdt is not None and max_notional_usdt > 0:
        raw_qty = min(raw_qty, max_notional_usdt / r_entry)
    if contract.max_qty > 0:
        raw_qty = min(raw_qty, contract.max_qty)

    qty = round_qty(raw_qty, contract.step_size)
    if qty < contract.min_qty or qty <= 0:
        raise ValueError(f"Rounded qty {qty} below min_qty {contract.min_qty} for {contract.symbol}")

    notional = qty * r_entry
    return OrderSizing(
        qty=qty,
        entry_price=r_entry,
        sl_price=r_sl,
        tp1_price=r_tp1,
        effective_risk_usdt=effective_risk,
        notional_usdt=notional,
        effective_stop_dist=effective_stop_dist,
        cost_pct=cost_pct,
    )


def make_client_order_id(prefix: str, key: str) -> str:
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]
    return f"{prefix}_{digest}"


def fill_dedup_key(
    *,
    order_id: str,
    fill_ts_ms: int,
    price: float,
    qty: float,
    side: str,
    trade_id: str | None = None,
) -> str:
    if trade_id:
        return f"tid:{trade_id}"
    raw = f"{order_id}:{fill_ts_ms}:{price:.10g}:{qty:.10g}:{side.upper()}"
    return f"det:{hashlib.sha256(raw.encode('utf-8')).hexdigest()[:24]}"


class PriorityTokenBucket:
    """Non-blocking token-bucket rate limiter giving urgent orders priority over reconcile."""

    def __init__(self, *, rate: float = 8.0, burst: float = 12.0) -> None:
        self._rate = rate
        self._burst = burst
        self._tokens = burst
        self._updated = time.monotonic()

    def _refill(self) -> None:
        now = time.monotonic()
        elapsed = max(0.0, now - self._updated)
        self._tokens = min(self._burst, self._tokens + elapsed * self._rate)
        self._updated = now

    async def acquire(self, *, urgent: bool = False) -> None:
        reserve = 0.0 if urgent else 3.0
        while True:
            self._refill()
            if self._tokens >= 1.0 + reserve:
                self._tokens -= 1.0
                return
            needed = (1.0 + reserve) - self._tokens
            await asyncio.sleep(min(0.5, max(0.02, needed / self._rate)))


class BingXVSTClient:
    """Clean async REST client strictly locked to BingX VST demo host."""

    def __init__(
        self,
        api_key: str,
        api_secret: str,
        *,
        base_url: str = VST_BASE_URL,
        timeout_s: float = 12.0,
    ) -> None:
        assert_vst_rest_url(base_url)
        self._api_key = api_key
        self._api_secret = api_secret
        self._base_url = base_url.rstrip("/")
        self._timeout = aiohttp.ClientTimeout(total=timeout_s)
        self._session: aiohttp.ClientSession | None = None
        self._bucket = PriorityTokenBucket(rate=8.0, burst=12.0)
        self._server_offset_ms: int = 0
        self._last_time_sync_mono: float = 0.0
        self._contracts: dict[str, ContractSpec] = {}
        self._dual_side_position: bool = True

    async def __aenter__(self) -> BingXVSTClient:
        await self.open()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    async def open(self) -> None:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(timeout=self._timeout)

    async def close(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    @property
    def server_offset_ms(self) -> int:
        return self._server_offset_ms

    def now_ms(self) -> int:
        return int(time.time() * 1000) + self._server_offset_ms

    @property
    def dual_side_position(self) -> bool:
        return self._dual_side_position

    def cached_contract_available(self, symbol: str) -> bool | None:
        if not self._contracts:
            return None
        return symbol.upper() in self._contracts

    def get_cached_contract(self, symbol: str) -> ContractSpec | None:
        return self._contracts.get(symbol.upper())

    def _sign_params(self, params: dict[str, Any]) -> str:
        filtered = {k: v for k, v in params.items() if v is not None}
        filtered.setdefault("recvWindow", 10_000)
        filtered["timestamp"] = int(time.time() * 1000) + self._server_offset_ms
        ordered = sorted(filtered.items())
        # BingX Swap V2 signs the raw unencoded key=value pairs, then sends URL-encoded query params.
        sign_payload = "&".join(f"{k}={v}" for k, v in ordered)
        sig = hmac.new(
            self._api_secret.encode("utf-8"),
            sign_payload.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        return f"{urlencode(ordered)}&signature={sig}"

    async def request(
        self,
        method: str,
        path: str,
        params: dict[str, Any] | None = None,
        *,
        signed: bool = True,
        urgent: bool = False,
        retries: int = 3,
    ) -> Any:
        await self.open()
        if self._session is None:
            raise BingXVSTUnavailable("VST HTTP session was not initialized")
        url_base = f"{self._base_url}{path}"
        assert_vst_rest_url(url_base)
        headers = {"X-BX-APIKEY": self._api_key} if signed else {}

        last_exc: Exception | None = None
        for attempt in range(retries + 1):
            await self._bucket.acquire(urgent=urgent)
            req_params = dict(params or {})
            if signed:
                qs = self._sign_params(req_params)
            else:
                qs = urlencode(sorted((k, v) for k, v in req_params.items() if v is not None))
            full_url = f"{url_base}?{qs}" if qs else url_base
            try:
                async with self._session.request(method.upper(), full_url, headers=headers) as resp:
                    text = await resp.text()
                    if resp.status >= 500:
                        raise BingXVSTUnavailable(f"HTTP {resp.status} on {path}: {text[:160]}")
                    try:
                        payload = json.loads(text) if text else {}
                    except json.JSONDecodeError as exc:
                        raise BingXVSTUnavailable(f"Invalid JSON from {path}: {text[:160]}") from exc
            except (aiohttp.ClientError, TimeoutError, OSError, BingXVSTUnavailable) as exc:
                last_exc = exc
                if attempt < retries:
                    delay = RETRY_BACKOFFS_S[min(attempt, len(RETRY_BACKOFFS_S) - 1)] * jitter_uniform(0.85, 1.15)
                    await asyncio.sleep(delay)
                    continue
                raise BingXVSTUnavailable(f"{method} {path} failed: {exc}") from exc

            code = int(payload.get("code", 0) or 0)
            if code == 0:
                return payload["data"] if "data" in payload else payload
            msg = str(payload.get("msg") or payload.get("message") or "")
            err = BingXVSTError(path, code, msg)
            if (code in TIMESTAMP_VST_CODES or (code == 109400 and "timestamp" in msg.lower())) and attempt < retries:
                try:
                    await self.sync_server_time()
                except Exception as sync_exc:
                    logger.warning("BingX VST server time resync failed: %s", sync_exc)
                continue
            if code in RETRYABLE_VST_CODES and attempt < retries:
                delay = RETRY_BACKOFFS_S[min(attempt, len(RETRY_BACKOFFS_S) - 1)] * jitter_uniform(0.85, 1.15)
                logger.warning("BingX VST retryable error (%s), retry in %.2fs", err, delay)
                await asyncio.sleep(delay)
                continue
            raise err
        raise BingXVSTUnavailable(f"{method} {path} exhausted retries: {last_exc}")

    async def sync_server_time(self) -> int:
        t0 = int(time.time() * 1000)
        data = await self.request("GET", "/openApi/swap/v2/server/time", signed=False, urgent=True)
        t1 = int(time.time() * 1000)
        raw_time = data.get("serverTime") if isinstance(data, dict) else data
        if raw_time is None:
            raise BingXVSTUnavailable(f"Missing serverTime in response: {data}")
        server_time = int(raw_time)
        local_mid = (t0 + t1) // 2
        self._server_offset_ms = server_time - local_mid
        self._last_time_sync_mono = time.monotonic()
        return self._server_offset_ms

    async def refresh_contracts(self) -> dict[str, ContractSpec]:
        data = await self.request("GET", "/openApi/swap/v2/quote/contracts", signed=False)
        specs: dict[str, ContractSpec] = {}
        if isinstance(data, list):
            for row in data:
                if not isinstance(row, dict):
                    continue
                ex_sym = str(row.get("symbol") or "").strip().upper()
                if not ex_sym or not ex_sym.endswith("-USDT"):
                    continue
                sym = from_bingx_symbol(ex_sym)
                price_prec = int(row.get("pricePrecision", 4))
                qty_prec = int(row.get("quantityPrecision", 4))
                tick_size = float(row.get("tickSize") or (10.0 ** -price_prec))
                step_size = float(row.get("stepSize") or row.get("size") or (10.0 ** -qty_prec))
                min_qty = float(row.get("tradeMinQuantity") or step_size)
                max_qty = float(row.get("tradeMaxQuantity") or 0.0)
                if tick_size <= 0:
                    tick_size = 10.0 ** -price_prec
                if step_size <= 0:
                    step_size = 10.0 ** -qty_prec
                if min_qty <= 0:
                    min_qty = step_size
                specs[sym] = ContractSpec(
                    symbol=sym,
                    exchange_symbol=ex_sym,
                    tick_size=tick_size,
                    step_size=step_size,
                    min_qty=min_qty,
                    max_qty=max_qty,
                    price_precision=price_prec,
                    quantity_precision=qty_prec,
                )
        self._contracts = specs
        return specs

    async def detect_position_mode(self) -> bool:
        try:
            data = await self.request("GET", "/openApi/swap/v1/positionSide/dual", signed=True)
            if isinstance(data, dict) and "dualSidePosition" in data:
                val = data["dualSidePosition"]
                self._dual_side_position = str(val).lower() == "true" if not isinstance(val, bool) else val
        except Exception as exc:
            logger.warning("BingX VST positionSide/dual query failed (%s), defaulting dual=False (One-way)", exc)
            self._dual_side_position = False
        return self._dual_side_position

    async def get_balance(self) -> dict[str, Any]:
        data = await self.request("GET", "/openApi/swap/v2/user/balance", signed=True)
        if isinstance(data, dict) and isinstance(data.get("balance"), dict):
            return data["balance"]
        return data if isinstance(data, dict) else {}

    async def get_ticker_price(self, exchange_symbol: str) -> tuple[float, float, float]:
        """Returns (bid, ask, mark_price) for a BingX contract."""
        book = await self.request(
            "GET", "/openApi/swap/v2/quote/bookTicker",
            {"symbol": exchange_symbol}, signed=False,
        )
        row: Any = book.get("book_ticker") if isinstance(book, dict) and "book_ticker" in book else book
        if isinstance(row, list) and row:
            row = row[0]
        row_dict = row if isinstance(row, dict) else {}
        bid = float(row_dict.get("bid_price") or row_dict.get("bidPrice") or 0.0)
        ask = float(row_dict.get("ask_price") or row_dict.get("askPrice") or 0.0)
        mark = (bid + ask) / 2.0 if bid > 0 and ask > 0 else max(bid, ask)
        return bid, ask, mark

    async def get_positions(self, exchange_symbol: str | None = None) -> list[dict[str, Any]]:
        params = {"symbol": exchange_symbol} if exchange_symbol else {}
        data = await self.request("GET", "/openApi/swap/v2/user/positions", params, signed=True)
        if not isinstance(data, list):
            return []
        target = exchange_symbol.upper() if exchange_symbol else None
        return [
            p for p in data
            if isinstance(p, dict)
            and abs(float(p.get("positionAmt") or 0.0)) > 0
            and (target is None or str(p.get("symbol", "")).upper() == target)
        ]

    async def get_open_orders(self, exchange_symbol: str | None = None) -> list[dict[str, Any]]:
        params = {"symbol": exchange_symbol} if exchange_symbol else {}
        data = await self.request("GET", "/openApi/swap/v2/trade/openOrders", params, signed=True)
        orders = data.get("orders") if isinstance(data, dict) else data
        target = exchange_symbol.upper() if exchange_symbol else None
        return [
            o for o in (orders or [])
            if isinstance(o, dict)
            and (target is None or str(o.get("symbol", "")).upper() == target)
        ]

    async def set_leverage(self, exchange_symbol: str, direction: str, leverage: int) -> None:
        side = direction if self._dual_side_position else "BOTH"
        await self.request(
            "POST", "/openApi/swap/v2/trade/leverage",
            {"symbol": exchange_symbol, "side": side, "leverage": int(leverage)},
            signed=True, urgent=True,
        )

    async def place_order_atomic(
        self,
        *,
        exchange_symbol: str,
        direction: str,
        order_type: str,
        qty: float,
        price: float | None,
        sl_price: float,
        tp_price: float | None,
        contract: ContractSpec,
        client_order_id: str,
    ) -> dict[str, Any]:
        """Place entry order with atomic stopLoss and takeProfit in a single POST."""
        side = "BUY" if direction == "LONG" else "SELL"
        pos_side = direction if self._dual_side_position else "BOTH"
        sl_str = format_decimal(sl_price, contract.price_precision)
        stop_loss_obj = {
            "type": "STOP_MARKET",
            "stopPrice": float(sl_str),
            "price": float(sl_str),
            "workingType": "MARK_PRICE",
        }
        params: dict[str, Any] = {
            "symbol": exchange_symbol,
            "side": side,
            "positionSide": pos_side,
            "type": order_type.upper(),
            "quantity": format_decimal(qty, contract.quantity_precision),
            "clientOrderId": client_order_id,
            "stopLoss": json.dumps(stop_loss_obj, separators=(",", ":")),
        }
        if order_type.upper() == "LIMIT":
            if price is None or price <= 0:
                raise ValueError("LIMIT order requires positive price")
            params["price"] = format_decimal(price, contract.price_precision)
        if tp_price is not None and tp_price > 0:
            tp_str = format_decimal(tp_price, contract.price_precision)
            take_profit_obj = {
                "type": "TAKE_PROFIT_MARKET",
                "stopPrice": float(tp_str),
                "price": float(tp_str),
                "workingType": "MARK_PRICE",
            }
            params["takeProfit"] = json.dumps(take_profit_obj, separators=(",", ":"))
        data = await self.request("POST", "/openApi/swap/v2/trade/order", params, signed=True, urgent=True)
        if isinstance(data, dict) and isinstance(data.get("order"), dict):
            return dict(data["order"])
        return dict(data) if isinstance(data, dict) else {}

    async def place_stop_market(
        self,
        *,
        exchange_symbol: str,
        direction: str,
        qty: float,
        stop_price: float,
        contract: ContractSpec,
        client_order_id: str,
    ) -> dict[str, Any]:
        close_side = close_side_for_direction(direction)
        pos_side = direction if self._dual_side_position else "BOTH"
        params: dict[str, Any] = {
            "symbol": exchange_symbol,
            "side": close_side,
            "positionSide": pos_side,
            "type": "STOP_MARKET",
            "quantity": format_decimal(qty, contract.quantity_precision),
            "stopPrice": format_decimal(stop_price, contract.price_precision),
            "workingType": "MARK_PRICE",
            "clientOrderId": client_order_id,
        }
        if not self._dual_side_position:
            params["reduceOnly"] = "true"
        data = await self.request("POST", "/openApi/swap/v2/trade/order", params, signed=True, urgent=True)
        if isinstance(data, dict) and isinstance(data.get("order"), dict):
            return dict(data["order"])
        return dict(data) if isinstance(data, dict) else {}

    async def place_take_profit_market(
        self,
        *,
        exchange_symbol: str,
        direction: str,
        qty: float,
        stop_price: float,
        contract: ContractSpec,
        client_order_id: str,
    ) -> dict[str, Any]:
        close_side = close_side_for_direction(direction)
        pos_side = direction if self._dual_side_position else "BOTH"
        params: dict[str, Any] = {
            "symbol": exchange_symbol,
            "side": close_side,
            "positionSide": pos_side,
            "type": "TAKE_PROFIT_MARKET",
            "quantity": format_decimal(qty, contract.quantity_precision),
            "stopPrice": format_decimal(stop_price, contract.price_precision),
            "workingType": "MARK_PRICE",
            "clientOrderId": client_order_id,
        }
        if not self._dual_side_position:
            params["reduceOnly"] = "true"
        data = await self.request("POST", "/openApi/swap/v2/trade/order", params, signed=True, urgent=True)
        if isinstance(data, dict) and isinstance(data.get("order"), dict):
            return dict(data["order"])
        return dict(data) if isinstance(data, dict) else {}

    async def close_position_market(
        self,
        *,
        exchange_symbol: str,
        direction: str,
        qty: float,
        contract: ContractSpec | None,
        client_order_id: str,
    ) -> dict[str, Any]:
        close_side = close_side_for_direction(direction)
        pos_side = direction if self._dual_side_position else "BOTH"
        qty_str = (
            format_decimal(qty, contract.quantity_precision)
            if contract is not None
            else (f"{qty:.10f}".rstrip("0").rstrip(".") or "0")
        )
        params: dict[str, Any] = {
            "symbol": exchange_symbol,
            "side": close_side,
            "positionSide": pos_side,
            "type": "MARKET",
            "quantity": qty_str,
            "clientOrderId": client_order_id,
        }
        if not self._dual_side_position:
            params["reduceOnly"] = "true"
        data = await self.request("POST", "/openApi/swap/v2/trade/order", params, signed=True, urgent=True)
        if isinstance(data, dict) and isinstance(data.get("order"), dict):
            return dict(data["order"])
        return dict(data) if isinstance(data, dict) else {}

    async def cancel_order(self, exchange_symbol: str, *, order_id: str | None = None,
                           client_order_id: str | None = None) -> dict[str, Any]:
        params: dict[str, Any] = {"symbol": exchange_symbol}
        if order_id:
            params["orderId"] = order_id
        if client_order_id:
            params["clientOrderId"] = client_order_id
        data = await self.request("DELETE", "/openApi/swap/v2/trade/order", params, signed=True, urgent=True)
        return data if isinstance(data, dict) else {}

    async def cancel_all_open_orders(self, exchange_symbol: str) -> dict[str, Any]:
        data = await self.request(
            "DELETE", "/openApi/swap/v2/trade/allOpenOrders",
            {"symbol": exchange_symbol}, signed=True, urgent=True,
        )
        return data if isinstance(data, dict) else {}

    async def get_order(
        self, exchange_symbol: str, *, order_id: str | None = None, client_order_id: str | None = None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"symbol": exchange_symbol}
        if order_id:
            params["orderId"] = order_id
        if client_order_id:
            params["clientOrderId"] = client_order_id
        data = await self.request("GET", "/openApi/swap/v2/trade/order", params, signed=True, urgent=False)
        if isinstance(data, dict) and isinstance(data.get("order"), dict):
            return dict(data["order"])
        return dict(data) if isinstance(data, dict) else {}

    async def get_fill_orders(self, exchange_symbol: str, *, start_ts_ms: int | None = None) -> list[dict[str, Any]]:
        params: dict[str, Any] = {"symbol": exchange_symbol, "limit": 50}
        if start_ts_ms is not None and start_ts_ms > 0:
            params["startTs"] = int(start_ts_ms)
        data = await self.request("GET", "/openApi/swap/v2/trade/allFillOrders", params, signed=True, urgent=False)
        rows = data.get("fill_orders") if isinstance(data, dict) else data
        target = exchange_symbol.upper()
        return [
            r for r in (rows or [])
            if isinstance(r, dict) and str(r.get("symbol", "")).upper() == target
        ]

    async def create_listen_key(self) -> str:
        data = await self.request("POST", "/openApi/user/auth/userDataStream", signed=True, urgent=True)
        key = data.get("listenKey") if isinstance(data, dict) else None
        if not key:
            raise BingXVSTUnavailable(f"No listenKey in response: {data}")
        return str(key)

    async def keepalive_listen_key(self, listen_key: str) -> None:
        await self.request(
            "PUT", "/openApi/user/auth/userDataStream",
            {"listenKey": listen_key}, signed=True, urgent=False,
        )


class BingXVSTPrivateWS:
    """BingX VST User Data Stream (listenKey + GZIP + 5s Ping/Pong)."""

    def __init__(
        self,
        client: BingXVSTClient,
        *,
        on_order_update: Callable[[dict[str, Any]], Any] | None = None,
        on_account_update: Callable[[dict[str, Any]], Any] | None = None,
    ) -> None:
        self._client = client
        self._on_order_update = on_order_update
        self._on_account_update = on_account_update
        self._stop = asyncio.Event()
        self.connected = False
        self.messages_received = 0
        self.last_event_ms = 0

    def stop(self) -> None:
        self._stop.set()

    async def run(self) -> None:
        backoff = 1.0
        while not self._stop.is_set():
            try:
                listen_key = await self._client.create_listen_key()
                ws_url = f"{VST_WS_BASE}?listenKey={listen_key}"
                assert_vst_ws_url(ws_url)
                await self._consume_stream(ws_url, listen_key)
                backoff = 1.0
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.connected = False
                logger.warning("BingX VST Private WS disconnected (%s): %s", type(exc).__name__, str(exc)[:180])
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=backoff * jitter_uniform(0.85, 1.15))
                except TimeoutError:
                    pass
                backoff = min(30.0, backoff * 2.0)

    async def _consume_stream(self, ws_url: str, listen_key: str) -> None:
        keepalive_task: asyncio.Task[Any] | None = None
        try:
            async with aiohttp.ClientSession() as session:
                async with session.ws_connect(ws_url, heartbeat=20.0, autoping=False) as ws:
                    self.connected = True
                    awaiting_pong = False
                    keepalive_task = asyncio.create_task(self._keepalive_loop(listen_key, ws))
                    logger.info("BingX VST Private WS connected")
                    while not self._stop.is_set():
                        try:
                            msg = await asyncio.wait_for(ws.receive(), timeout=15.0 if awaiting_pong else 30.0)
                        except TimeoutError:
                            if awaiting_pong:
                                logger.warning("BingX VST Private WS Pong timeout — forcing reconnect")
                                break
                            awaiting_pong = True
                            await ws.send_str("Ping")
                            continue
                        if msg.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
                        awaiting_pong = False
                        if msg.type == aiohttp.WSMsgType.BINARY:
                            try:
                                text = gzip.decompress(msg.data).decode("utf-8")
                            except OSError:
                                text = msg.data.decode("utf-8", errors="replace")
                        elif msg.type == aiohttp.WSMsgType.TEXT:
                            text = msg.data
                        else:
                            continue
                        if text == "Ping":
                            await ws.send_str("Pong")
                            continue
                        if text == "Pong":
                            continue
                        try:
                            payload = json.loads(text)
                        except json.JSONDecodeError:
                            continue
                        if not isinstance(payload, dict):
                            continue
                        if "ping" in payload:
                            await ws.send_str(json.dumps({"pong": payload["ping"]}))
                            continue
                        self.messages_received += 1
                        self.last_event_ms = int(time.time() * 1000)
                        event_type = payload.get("e")
                        if event_type == "ORDER_TRADE_UPDATE" and self._on_order_update is not None:
                            res = self._on_order_update(payload)
                            if asyncio.iscoroutine(res):
                                await res
                        elif event_type == "ACCOUNT_UPDATE" and self._on_account_update is not None:
                            res = self._on_account_update(payload)
                            if asyncio.iscoroutine(res):
                                await res
        finally:
            self.connected = False
            if keepalive_task is not None:
                keepalive_task.cancel()
                await asyncio.gather(keepalive_task, return_exceptions=True)

    async def _keepalive_loop(self, listen_key: str, ws: aiohttp.ClientWebSocketResponse) -> None:
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=25 * 60.0)
                return
            except TimeoutError:
                pass
            try:
                await self._client.keepalive_listen_key(listen_key)
            except Exception as exc:
                logger.warning("BingX VST listenKey keepalive failed (%s) — closing WS to reconnect with fresh key", exc)
                await ws.close()
                return


_VST_EXECUTOR_SCHEMA = """
CREATE TABLE IF NOT EXISTS vst_orders (
    intent_id TEXT PRIMARY KEY,
    signal_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    exchange_symbol TEXT NOT NULL,
    direction TEXT NOT NULL,
    timeframe TEXT NOT NULL,
    order_type TEXT NOT NULL,
    state TEXT NOT NULL,
    client_order_id TEXT NOT NULL,
    exchange_order_id TEXT,
    qty REAL NOT NULL,
    filled_qty REAL NOT NULL DEFAULT 0.0,
    entry_price REAL NOT NULL,
    avg_fill_price REAL,
    sl_price REAL NOT NULL,
    tp1_price REAL NOT NULL,
    tp2_price REAL,
    target_price REAL,
    risk_usdt REAL NOT NULL,
    risk_multiplier REAL NOT NULL DEFAULT 1.0,
    realized_pnl_usdt REAL,
    reason TEXT,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    expires_at_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_vst_orders_state ON vst_orders(state, symbol);
CREATE INDEX IF NOT EXISTS idx_vst_orders_signal ON vst_orders(signal_id);

CREATE TABLE IF NOT EXISTS vst_positions (
    symbol TEXT NOT NULL,
    direction TEXT NOT NULL,
    exchange_symbol TEXT NOT NULL,
    intent_id TEXT,
    qty REAL NOT NULL,
    entry_price REAL NOT NULL,
    sl_price REAL,
    tp_price REAL,
    unrealized_pnl_usdt REAL,
    has_exchange_sl INTEGER NOT NULL DEFAULT 0,
    updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY (symbol, direction)
);

CREATE TABLE IF NOT EXISTS vst_fills_v2 (
    dedup_key TEXT PRIMARY KEY,
    intent_id TEXT,
    order_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    price REAL NOT NULL,
    qty REAL NOT NULL,
    realized_pnl REAL,
    commission REAL,
    fill_ts_ms INTEGER NOT NULL
);
"""


def ensure_vst_schema(db_path: str | Path) -> None:
    conn = sqlite3.connect(Path(db_path), timeout=30.0)
    try:
        conn.execute("PRAGMA busy_timeout=15000")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.executescript(_VST_EXECUTOR_SCHEMA)
        cols = {row[1] for row in conn.execute("PRAGMA table_info(vst_orders)").fetchall()}
        if "risk_multiplier" not in cols:
            conn.execute("ALTER TABLE vst_orders ADD COLUMN risk_multiplier REAL NOT NULL DEFAULT 1.0")
        if "target_price" not in cols:
            conn.execute("ALTER TABLE vst_orders ADD COLUMN target_price REAL")
        conn.commit()
    finally:
        conn.close()


def persist_queued_intent(db_path: str | Path, intent: OrderIntent) -> bool:
    """Persist an immutable OrderIntent into vst_orders (QUEUED) — completely independent of SignalBook."""
    ensure_vst_schema(db_path)
    now_ms = intent.created_at_ms or int(time.time() * 1000)
    client_oid = make_client_order_id("eh", intent.intent_id)
    ex_sym = to_bingx_symbol(intent.symbol)
    conn = sqlite3.connect(Path(db_path), timeout=30.0)
    try:
        conn.execute("PRAGMA busy_timeout=15000")
        conn.execute("PRAGMA synchronous=NORMAL")
        cur = conn.execute(
            """INSERT OR IGNORE INTO vst_orders (
                   intent_id, signal_id, symbol, exchange_symbol, direction, timeframe,
                   order_type, state, client_order_id, qty, entry_price, sl_price,
                   tp1_price, tp2_price, target_price, risk_usdt, risk_multiplier,
                   created_at_ms, updated_at_ms, expires_at_ms
               ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                intent.intent_id, intent.signal_id, intent.symbol.upper(), ex_sym,
                intent.direction.upper(), intent.timeframe, intent.order_type.upper(),
                OrderState.QUEUED, client_oid, 0.0, intent.entry_price,
                intent.sl_price, intent.tp1_price, intent.tp2_price,
                intent.effective_target_price, 0.0,
                intent.risk_multiplier, now_ms, now_ms, intent.expires_at_ms,
            ),
        )
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()


class BingXVSTExecutor:
    """Autonomous order executor owning vst_orders and vst_positions — zero SignalBook coupling."""

    def __init__(
        self,
        client: BingXVSTClient,
        db_path: str | Path,
        settings: RuntimeConfig,
        status: dict[str, Any] | None = None,
    ) -> None:
        if settings.vst_mode == "active" and settings.bingx_vst_risk_usdt <= 0:
            raise ValueError(
                "Invalid config: bingx_vst_risk_usdt must be > 0 when BingX VST execution is active "
                "(silent $500 notional fallback is forbidden)."
            )
        self.client = client
        self.db_path = Path(db_path)
        self.settings = settings
        self.status = status if status is not None else {}
        self._symbol_locks: dict[str, asyncio.Lock] = {}
        self._reported_orphans: set[tuple[str, str, float]] = set()
        self._private_ws = BingXVSTPrivateWS(
            client,
            on_order_update=self._handle_ws_order_update,
            on_account_update=self._handle_ws_account_update,
        )
        self._ws_task: asyncio.Task[Any] | None = None
        self._stop = asyncio.Event()
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=15000")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def _init_schema(self) -> None:
        ensure_vst_schema(self.db_path)

    def _lock_for(self, symbol: str) -> asyncio.Lock:
        return self._symbol_locks.setdefault(symbol.upper(), asyncio.Lock())

    async def start(self) -> None:
        await self.client.open()
        await self.client.sync_server_time()
        await self.client.refresh_contracts()
        await self.client.detect_position_mode()
        self.status.update(authenticated=True, submission_enabled=True, last_error=None)
        self._ws_task = asyncio.create_task(self._private_ws.run(), name="bingx-vst-private-ws")

    async def stop(self) -> None:
        self._stop.set()
        self._private_ws.stop()
        if self._ws_task is not None:
            self._ws_task.cancel()
            await asyncio.gather(self._ws_task, return_exceptions=True)
            self._ws_task = None
        await self.client.close()

    async def process_queued_intents(self) -> int:
        """Drain all persisted QUEUED intents from vst_orders (survives restarts without reading signals)."""
        rows = await asyncio.to_thread(self._queued_orders_sync)
        processed = 0
        for row in rows:
            intent = OrderIntent(
                intent_id=str(row["intent_id"]),
                signal_id=str(row["signal_id"]),
                symbol=str(row["symbol"]),
                direction=str(row["direction"]),
                timeframe=str(row["timeframe"]),
                order_type=str(row["order_type"]),
                entry_price=float(row["entry_price"]),
                sl_price=float(row["sl_price"]),
                tp1_price=float(row["tp1_price"]),
                tp2_price=float(row["tp2_price"]) if row["tp2_price"] is not None else None,
                target_price=float(row["target_price"]) if row.get("target_price") is not None else float(row["tp1_price"]),
                risk_multiplier=float(row.get("risk_multiplier") or 1.0),
                created_at_ms=int(row["created_at_ms"]),
                expires_at_ms=int(row["expires_at_ms"]),
            )
            await self.submit_intent(intent)
            processed += 1
        return processed

    async def submit_intent(self, intent: OrderIntent) -> tuple[bool, str]:
        """Accept an immutable OrderIntent once and execute atomically with SL/TP on BingX VST."""
        if self.settings.vst_mode != "active":
            return False, "VST_PAUSED"
        if self.settings.bingx_vst_symbol_allowlist and intent.symbol not in self.settings.bingx_vst_symbol_allowlist:
            await asyncio.to_thread(
                self._update_order_state_sync, intent.intent_id, OrderState.REJECTED,
                reason="VST_SYMBOL_NOT_ALLOWED",
            )
            return False, "VST_SYMBOL_NOT_ALLOWED"

        now_ms = self.client.now_ms()
        if intent.expires_at_ms > 0 and now_ms > intent.expires_at_ms:
            await asyncio.to_thread(
                self._update_order_state_sync, intent.intent_id, OrderState.EXPIRED,
                reason="VST_ENTRY_WINDOW_EXPIRED",
            )
            return False, "VST_ENTRY_WINDOW_EXPIRED"

        async with self._lock_for(intent.symbol):
            existing_state = await asyncio.to_thread(self._intent_state_sync, intent.intent_id)
            if existing_state is not None and existing_state != OrderState.QUEUED:
                return False, "VST_DUPLICATE_INTENT"

            contract = self.client.get_cached_contract(intent.symbol)
            if contract is None:
                await self.client.refresh_contracts()
                contract = self.client.get_cached_contract(intent.symbol)
            if contract is None:
                await asyncio.to_thread(
                    self._update_order_state_sync, intent.intent_id, OrderState.REJECTED,
                    reason="VST_CONTRACT_UNAVAILABLE",
                )
                return False, "VST_CONTRACT_UNAVAILABLE"

            # Fresh exchange check (never stale submit_view)
            positions = await self.client.get_positions()
            open_orders = await self.client.get_open_orders()

            same_side_count = sum(
                1 for p in positions
                if resolve_position_direction(p) == intent.direction
            )
            if self.settings.bingx_vst_max_same_side > 0 and same_side_count >= self.settings.bingx_vst_max_same_side:
                await asyncio.to_thread(
                    self._update_order_state_sync, intent.intent_id, OrderState.REJECTED,
                    reason="VST_MAX_SAME_SIDE_LIMIT",
                )
                return False, "VST_MAX_SAME_SIDE_LIMIT"

            ex_sym = contract.exchange_symbol
            if any(str(p.get("symbol", "")).upper() == ex_sym for p in positions):
                await asyncio.to_thread(
                    self._update_order_state_sync, intent.intent_id, OrderState.REJECTED,
                    reason="VST_SYMBOL_BUSY",
                )
                return False, "VST_SYMBOL_BUSY"
            if any(str(o.get("symbol", "")).upper() == ex_sym for o in open_orders):
                await asyncio.to_thread(
                    self._update_order_state_sync, intent.intent_id, OrderState.REJECTED,
                    reason="VST_SYMBOL_BUSY",
                )
                return False, "VST_SYMBOL_BUSY"

            bid, ask, mark = await self.client.get_ticker_price(ex_sym)
            quote_reject, ref_entry, spread_pct = validate_live_quote_for_intent(intent, bid, ask, mark)
            if quote_reject is not None:
                logger.info(
                    "BingX VST quote gate rejected %s %s %s: %s (bid=%s ask=%s mark=%s entry=%s)",
                    intent.symbol, intent.direction, intent.order_type, quote_reject,
                    bid, ask, mark, intent.entry_price,
                )
                await asyncio.to_thread(
                    self._update_order_state_sync, intent.intent_id, OrderState.REJECTED,
                    reason=quote_reject, ignore_stale=True,
                )
                return False, quote_reject
            max_notional = self.settings.bingx_vst_order_margin_usdt * self.settings.bingx_vst_leverage

            try:
                sizing = compute_order_sizing(
                    direction=intent.direction,
                    entry_price=ref_entry,
                    sl_price=intent.sl_price,
                    tp1_price=intent.effective_target_price,
                    risk_usdt=self.settings.bingx_vst_risk_usdt,
                    risk_multiplier=intent.risk_multiplier,
                    contract=contract,
                    spread_pct=spread_pct,
                    is_market=(intent.order_type.upper() == "MARKET"),
                    max_notional_usdt=max_notional,
                )
            except ValueError as exc:
                logger.info("BingX VST sizing rejected %s: %s", intent.symbol, exc)
                await asyncio.to_thread(
                    self._update_order_state_sync, intent.intent_id, OrderState.REJECTED,
                    reason="VST_GEOMETRY_OR_SIZE_REJECTED",
                )
                return False, "VST_GEOMETRY_OR_SIZE_REJECTED"

            client_oid = make_client_order_id("eh", intent.intent_id)
            await asyncio.to_thread(
                self._upsert_submitted_order_sync, intent, contract, sizing, client_oid, now_ms,
            )

            try:
                await self.client.set_leverage(ex_sym, intent.direction, self.settings.bingx_vst_leverage)
                order_resp = await self.client.place_order_atomic(
                    exchange_symbol=ex_sym,
                    direction=intent.direction,
                    order_type=intent.order_type,
                    qty=sizing.qty,
                    price=sizing.entry_price if intent.order_type.upper() == "LIMIT" else None,
                    sl_price=sizing.sl_price,
                    tp_price=sizing.tp1_price,
                    contract=contract,
                    client_order_id=client_oid,
                )
            except (BingXVSTError, BingXVSTUnavailable) as exc:
                await asyncio.to_thread(
                    self._update_order_state_sync, intent.intent_id, OrderState.REJECTED,
                    reason=str(exc)[:240],
                )
                logger.warning("BingX VST order rejected %s: %s", intent.symbol, exc)
                return False, "VST_ENTRY_REJECTED"

            ex_order_id = str(order_resp.get("orderId") or "")
            raw_status = str(order_resp.get("status") or "").upper()
            new_state = OrderState.FILLED if raw_status == "FILLED" else OrderState.WORKING
            avg_px = float(order_resp.get("avgPrice") or 0.0) or None
            exec_qty = float(order_resp.get("executedQty") or 0.0)
            await asyncio.to_thread(
                self._update_order_state_sync,
                intent.intent_id,
                new_state,
                exchange_order_id=ex_order_id or None,
                filled_qty=exec_qty,
                avg_fill_price=avg_px,
            )
            if new_state == OrderState.FILLED:
                filled_qty_eff = exec_qty if exec_qty > 0 else sizing.qty
                await self._ensure_filled_protection(
                    intent=intent,
                    ex_sym=ex_sym,
                    qty=filled_qty_eff,
                    sl_price=sizing.sl_price,
                    tp_price=sizing.tp1_price,
                    contract=contract,
                )
            logger.info(
                "BingX VST order placed %s %s %s qty=%s entry=%s sl=%s tp=%s orderId=%s state=%s",
                intent.symbol, intent.direction, intent.order_type, sizing.qty,
                sizing.entry_price, sizing.sl_price, sizing.tp1_price, ex_order_id, new_state,
            )
            return True, ex_order_id or client_oid

    async def _ensure_filled_protection(
        self,
        *,
        intent: OrderIntent,
        ex_sym: str,
        qty: float,
        sl_price: float,
        tp_price: float,
        contract: ContractSpec,
    ) -> None:
        """Verify atomic SL/TP child orders materialized after immediate fill; place if missing."""
        try:
            sym_orders = await self.client.get_open_orders(ex_sym)
        except (BingXVSTError, BingXVSTUnavailable):
            sym_orders = []
        has_sl = any(str(o.get("type", "")).upper() in ("STOP_MARKET", "STOP") for o in sym_orders)
        has_tp = any(str(o.get("type", "")).upper() in ("TAKE_PROFIT_MARKET", "TAKE_PROFIT") for o in sym_orders)
        if not has_sl:
            try:
                await self.client.place_stop_market(
                    exchange_symbol=ex_sym,
                    direction=intent.direction,
                    qty=qty,
                    stop_price=sl_price,
                    contract=contract,
                    client_order_id=make_client_order_id("sl", f"{intent.intent_id}:init"),
                )
            except (BingXVSTError, BingXVSTUnavailable) as exc:
                logger.error("BingX VST post-fill SL failed for %s (%s) — emergency closing!", ex_sym, exc)
                await self.client.close_position_market(
                    exchange_symbol=ex_sym,
                    direction=intent.direction,
                    qty=qty,
                    contract=contract,
                    client_order_id=make_client_order_id("emg", f"{intent.intent_id}:init"),
                )
                await asyncio.to_thread(
                    self._update_order_state_sync, intent.intent_id, OrderState.EMERGENCY_CLOSED,
                    reason="VST_STOP_NOT_CONFIRMED",
                )
                return
        if not has_tp and tp_price > 0:
            try:
                await self.client.place_take_profit_market(
                    exchange_symbol=ex_sym,
                    direction=intent.direction,
                    qty=qty,
                    stop_price=tp_price,
                    contract=contract,
                    client_order_id=make_client_order_id("tp", f"{intent.intent_id}:init"),
                )
            except (BingXVSTError, BingXVSTUnavailable) as exc:
                logger.warning("BingX VST post-fill TP failed for %s: %s", ex_sym, exc)

    async def reconcile(self) -> dict[str, Any]:
        """Full FSM reconcile against fresh BingX VST positions, open orders, and fills."""
        now_ms = self.client.now_ms()
        if time.monotonic() - self.client._last_time_sync_mono >= 300.0:
            await self.client.sync_server_time()

        positions = await self.client.get_positions()
        open_orders = await self.client.get_open_orders()

        pos_by_sym: dict[str, dict[str, Any]] = {}
        for pos in positions:
            ex_sym = str(pos.get("symbol", "")).upper()
            if abs(float(pos.get("positionAmt") or 0.0)) > 0:
                pos_by_sym[ex_sym] = pos

        orders_by_sym: dict[str, list[dict[str, Any]]] = {}
        for o in open_orders:
            orders_by_sym.setdefault(str(o.get("symbol", "")).upper(), []).append(o)

        active_db_orders = await asyncio.to_thread(self._active_orders_sync)

        # Step A: Reconcile SUBMITTED / WORKING orders against openOrders, positions, and get_order
        for row in active_db_orders:
            if row["state"] not in (OrderState.SUBMITTED, OrderState.WORKING):
                continue
            ex_sym = str(row["exchange_symbol"]).upper()
            async with self._lock_for(row["symbol"]):
                current_state = await asyncio.to_thread(self._intent_state_sync, row["intent_id"])
                if current_state not in (OrderState.SUBMITTED, OrderState.WORKING):
                    if current_state is not None:
                        row["state"] = current_state
                    continue
                sym_open = orders_by_sym.get(ex_sym, [])
                still_open = any(
                    (row["exchange_order_id"] and str(o.get("orderId") or "") == str(row["exchange_order_id"]))
                    or (row["client_order_id"] and str(o.get("clientOrderId") or "") == str(row["client_order_id"]))
                    for o in sym_open
                )
                if still_open:
                    if current_state == OrderState.WORKING and row["expires_at_ms"] > 0 and now_ms > row["expires_at_ms"]:
                        cancel_ok = False
                        try:
                            await self.client.cancel_order(
                                ex_sym,
                                order_id=row["exchange_order_id"],
                                client_order_id=row["client_order_id"],
                            )
                            cancel_ok = True
                        except (BingXVSTError, BingXVSTUnavailable) as cancel_exc:
                            logger.warning(
                                "BingX VST cancel expired WORKING order failed for %s intent=%s: %s — verifying status",
                                ex_sym, row["intent_id"], cancel_exc,
                            )
                        if cancel_ok:
                            await asyncio.to_thread(
                                self._update_order_state_sync, row["intent_id"], OrderState.EXPIRED,
                                reason="VST_ENTRY_EXPIRED", ignore_stale=True,
                            )
                            row["state"] = OrderState.EXPIRED
                            continue
                        # Cancel failed -> verify actual exchange order status and live position before transitioning!
                        verify_info: dict[str, Any] = {}
                        try:
                            verify_info = await self.client.get_order(
                                ex_sym,
                                order_id=row["exchange_order_id"],
                                client_order_id=row["client_order_id"],
                            )
                        except (BingXVSTError, BingXVSTUnavailable) as ver_exc:
                            logger.warning("BingX VST get_order after cancel failure failed for %s: %s", ex_sym, ver_exc)
                        try:
                            fresh_pos = await self.client.get_positions(ex_sym)
                        except (BingXVSTError, BingXVSTUnavailable):
                            fresh_pos = []
                        v_status = str(verify_info.get("status") or "").upper()
                        if v_status == "FILLED" or fresh_pos:
                            filled_qty = float(
                                verify_info.get("executedQty")
                                or (abs(float(fresh_pos[0]["positionAmt"])) if fresh_pos else row["qty"])
                                or 0.0
                            )
                            avg_px = float(
                                verify_info.get("avgPrice")
                                or (float(fresh_pos[0].get("avgPrice") or 0.0) if fresh_pos else 0.0)
                                or 0.0
                            ) or None
                            await asyncio.to_thread(
                                self._update_order_state_sync, row["intent_id"], OrderState.FILLED,
                                filled_qty=filled_qty, avg_fill_price=avg_px, ignore_stale=True,
                            )
                            row["state"] = OrderState.FILLED
                        elif v_status in ("CANCELED", "CANCELLED", "EXPIRED"):
                            await asyncio.to_thread(
                                self._update_order_state_sync, row["intent_id"], OrderState.EXPIRED,
                                reason="VST_ENTRY_EXPIRED", ignore_stale=True,
                            )
                            row["state"] = OrderState.EXPIRED
                    continue

                # Not in openOrders anymore -> check exchange order status & live position before expiring!
                live_pos = pos_by_sym.get(ex_sym)
                order_info: dict[str, Any] = {}
                try:
                    if row["exchange_order_id"] or row["client_order_id"]:
                        order_info = await self.client.get_order(
                            ex_sym,
                            order_id=row["exchange_order_id"],
                            client_order_id=row["client_order_id"],
                        )
                except (BingXVSTError, BingXVSTUnavailable) as exc:
                    logger.warning("BingX VST get_order failed during reconcile for %s: %s", ex_sym, exc)
                    order_info = {}

                ex_status = str(order_info.get("status") or "").upper()
                if ex_status == "FILLED" or live_pos is not None:
                    filled_qty = float(order_info.get("executedQty") or (abs(float(live_pos["positionAmt"])) if live_pos else row["qty"]) or 0.0)
                    avg_px = float(order_info.get("avgPrice") or (float(live_pos.get("avgPrice") or 0.0) if live_pos else 0.0) or 0.0) or None
                    await asyncio.to_thread(
                        self._update_order_state_sync,
                        row["intent_id"],
                        OrderState.FILLED,
                        filled_qty=filled_qty,
                        avg_fill_price=avg_px,
                        ignore_stale=True,
                    )
                    row["state"] = OrderState.FILLED
                    logger.info("BingX VST reconcile recovered WORKING->FILLED for %s intent=%s qty=%s avgPx=%s",
                                ex_sym, row["intent_id"], filled_qty, avg_px)
                elif ex_status in ("CANCELED", "CANCELLED"):
                    await asyncio.to_thread(
                        self._update_order_state_sync, row["intent_id"], OrderState.CANCELLED,
                        reason="VST_ENTRY_CANCELLED", ignore_stale=True,
                    )
                    row["state"] = OrderState.CANCELLED
                elif ex_status == "EXPIRED" or (row["expires_at_ms"] > 0 and now_ms > row["expires_at_ms"]):
                    await asyncio.to_thread(
                        self._update_order_state_sync, row["intent_id"], OrderState.EXPIRED,
                        reason="VST_ENTRY_EXPIRED", ignore_stale=True,
                    )
                    row["state"] = OrderState.EXPIRED
                elif ex_status == "REJECTED":
                    await asyncio.to_thread(
                        self._update_order_state_sync, row["intent_id"], OrderState.REJECTED,
                        reason="VST_ENTRY_REJECTED", ignore_stale=True,
                    )
                    row["state"] = OrderState.REJECTED

        # Step B: Reconcile FILLED orders whose exchange position is now flat -> CLOSED (with fills)
        for row in active_db_orders:
            if row["state"] != OrderState.FILLED:
                continue
            ex_sym = str(row["exchange_symbol"]).upper()
            if ex_sym in pos_by_sym:
                continue
            async with self._lock_for(row["symbol"]):
                current_state = await asyncio.to_thread(self._intent_state_sync, row["intent_id"])
                if current_state != OrderState.FILLED:
                    if current_state is not None:
                        row["state"] = current_state
                    continue
                await self._finalize_closed_order(row, ex_sym)
                row["state"] = OrderState.CLOSED

        # Step C: Protect active managed positions & log unmanaged/legacy orphans once
        managed_by_sym = {
            str(row["exchange_symbol"]).upper(): row
            for row in active_db_orders
            if row["state"] in (OrderState.SUBMITTED, OrderState.WORKING, OrderState.FILLED)
        }
        for pos in positions:
            ex_sym = str(pos.get("symbol", "")).upper()
            sym = from_bingx_symbol(ex_sym)
            pos_side = str(pos.get("positionSide", "")).upper()
            qty = abs(float(pos.get("positionAmt") or 0.0))
            if qty <= 0:
                continue
            sym_orders = orders_by_sym.get(ex_sym, [])
            has_sl = any(str(o.get("type", "")).upper() in ("STOP_MARKET", "STOP") for o in sym_orders)
            managed = managed_by_sym.get(ex_sym)

            if managed is None:
                orphan_key = (ex_sym, pos_side, round(qty, 8))
                if orphan_key not in self._reported_orphans:
                    self._reported_orphans.add(orphan_key)
                    logger.warning(
                        "VST_ORPHAN_POSITION_DETECTED symbol=%s side=%s qty=%s has_sl=%s (unmanaged, logged once)",
                        ex_sym, pos_side, qty, has_sl,
                    )
                continue

            if not has_sl:
                effective_dir = resolve_position_direction(pos, managed)
                await self._protect_or_emergency_close(sym, ex_sym, effective_dir, qty, managed)

        await asyncio.to_thread(self._sync_positions_table_sync, positions, orders_by_sym, managed_by_sym, now_ms)
        self.status.update(
            authenticated=True,
            last_reconcile_ms=now_ms,
            open_positions_count=len(positions),
            open_orders_count=len(open_orders),
            ws_connected=self._private_ws.connected,
            last_error=None,
        )
        return {
            "as_of_ms": now_ms,
            "open_positions_count": len(positions),
            "open_orders_count": len(open_orders),
            "ws_connected": self._private_ws.connected,
        }

    async def _finalize_closed_order(self, row: dict[str, Any], ex_sym: str) -> None:
        # Cancel any leftover reduceOnly SL/TP orders on the now-flat symbol.
        try:
            leftover = await self.client.get_open_orders(ex_sym)
            for o in leftover:
                otype = str(o.get("type") or "").upper()
                if otype in ("STOP_MARKET", "STOP", "TAKE_PROFIT_MARKET", "TAKE_PROFIT"):
                    try:
                        await self.client.cancel_order(ex_sym, order_id=str(o.get("orderId") or ""))
                    except (BingXVSTError, BingXVSTUnavailable) as cancel_exc:
                        logger.warning("BingX VST leftover %s cancel failed for %s: %s", otype, ex_sym, cancel_exc)
        except (BingXVSTError, BingXVSTUnavailable) as exc:
            logger.warning("BingX VST get_open_orders failed during flat cleanup for %s: %s", ex_sym, exc)

        close_side = close_side_for_direction(str(row["direction"]))
        fills: list[dict[str, Any]] = []
        try:
            fills = await self.client.get_fill_orders(ex_sym, start_ts_ms=int(row["created_at_ms"]))
        except (BingXVSTError, BingXVSTUnavailable) as exc:
            logger.warning("BingX VST get_fill_orders failed for %s: %s", ex_sym, exc)

        closing_fills = [
            f for f in fills
            if str(f.get("side") or "").upper() == close_side
        ]
        total_pnl = 0.0
        last_close_px: float | None = None
        last_order_type = ""
        for f in closing_fills:
            oid = str(f.get("orderId") or "")
            tid = str(f.get("tradeId") or "") or None
            px = float(f.get("price") or 0.0)
            qty = float(f.get("qty") or f.get("volume") or 0.0)
            pnl = float(f.get("realizedPNL") or f.get("realizedPnl") or 0.0)
            comm = float(f.get("commission") or 0.0)
            ts = int(f.get("filledTm") or f.get("time") or self.client.now_ms())
            last_order_type = str(f.get("orderType") or f.get("type") or last_order_type)
            if px > 0:
                last_close_px = px
            total_pnl += pnl
            if px > 0 and qty > 0:
                await asyncio.to_thread(
                    self._record_fill_sync,
                    fill_dedup_key(order_id=oid, fill_ts_ms=ts, price=px, qty=qty, side=close_side, trade_id=tid),
                    row["intent_id"], oid, row["symbol"], close_side, px, qty, pnl, comm, ts,
                )

        reason = infer_close_reason(
            direction=str(row["direction"]),
            sl_price=float(row["sl_price"]),
            tp1_price=float(row.get("target_price") or row["tp1_price"]),
            close_order_type=last_order_type,
            close_price=last_close_px,
        )
        await asyncio.to_thread(
            self._update_order_state_sync,
            row["intent_id"],
            OrderState.CLOSED,
            realized_pnl_usdt=total_pnl if closing_fills else None,
            reason=reason,
            ignore_stale=True,
        )
        logger.info("BingX VST reconcile closed %s intent=%s reason=%s pnl=%.4f",
                    ex_sym, row["intent_id"], reason, total_pnl)

    async def _protect_or_emergency_close(
        self, symbol: str, ex_sym: str, direction: str, qty: float, managed: dict[str, Any],
    ) -> None:
        async with self._lock_for(symbol):
            contract = self.client.get_cached_contract(symbol)
            if contract is None:
                try:
                    await self.client.refresh_contracts()
                    contract = self.client.get_cached_contract(symbol)
                except (BingXVSTError, BingXVSTUnavailable) as ref_exc:
                    logger.error("BingX VST refresh_contracts failed during SL protection for %s: %s", symbol, ref_exc)
            if contract is not None:
                sl_price = float(managed["sl_price"])
                sl_cid = make_client_order_id("sl", f"{managed['intent_id']}:{int(time.time())}")
                try:
                    await self.client.place_stop_market(
                        exchange_symbol=ex_sym,
                        direction=direction,
                        qty=qty,
                        stop_price=sl_price,
                        contract=contract,
                        client_order_id=sl_cid,
                    )
                    logger.info("BingX VST restored missing SL for %s @ %s", ex_sym, sl_price)
                    return
                except (BingXVSTError, BingXVSTUnavailable) as exc:
                    logger.error("BingX VST SL restore failed for %s (%s) — firing immediate emergency close!", ex_sym, exc)
            else:
                logger.critical(
                    "BingX VST contract %s unavailable after refresh during SL protection — emergency closing raw qty=%s!",
                    symbol, qty,
                )
                self.status["last_error"] = f"VST_CONTRACT_MISSING_EMERGENCY_CLOSE:{ex_sym}"

            close_cid = make_client_order_id("emg", f"{managed['intent_id']}:{int(time.time())}")
            try:
                await self.client.close_position_market(
                    exchange_symbol=ex_sym,
                    direction=direction,
                    qty=qty,
                    contract=contract,
                    client_order_id=close_cid,
                )
                await asyncio.to_thread(
                    self._update_order_state_sync, managed["intent_id"], OrderState.EMERGENCY_CLOSED,
                    reason="VST_STOP_NOT_CONFIRMED", ignore_stale=True,
                )
            except Exception as close_exc:
                logger.critical("BingX VST emergency close FAILED for %s: %s", ex_sym, close_exc)
                self.status["last_error"] = f"VST_EMERGENCY_CLOSE_FAILED:{ex_sym}:{str(close_exc)[:120]}"

    async def _handle_ws_order_update(self, payload: dict[str, Any]) -> None:
        order = payload.get("o")
        if not isinstance(order, dict):
            return
        ex_order_id = str(order.get("i") or "")
        client_oid = str(order.get("c") or "")
        status = str(order.get("X") or "").upper()
        order_type = str(order.get("o") or "").upper()
        reduce_only = bool(order.get("R"))
        filled_qty = float(order.get("z") or 0.0)
        avg_price = float(order.get("ap") or order.get("L") or 0.0)
        realized_pnl = float(order.get("rp") or 0.0)
        commission = float(order.get("n") or 0.0)
        fill_ts_ms = int(payload.get("E") or order.get("T") or time.time() * 1000)
        ex_sym = str(order.get("s") or "").upper()
        side = str(order.get("S") or "").upper()

        if ex_sym:
            async with self._lock_for(from_bingx_symbol(ex_sym)):
                await asyncio.to_thread(
                    self._apply_ws_order_sync,
                    ex_order_id, client_oid, ex_sym, side, order_type, reduce_only, status,
                    filled_qty, avg_price, realized_pnl, commission, fill_ts_ms,
                )
        else:
            await asyncio.to_thread(
                self._apply_ws_order_sync,
                ex_order_id, client_oid, ex_sym, side, order_type, reduce_only, status,
                filled_qty, avg_price, realized_pnl, commission, fill_ts_ms,
            )

    async def _handle_ws_account_update(self, payload: dict[str, Any]) -> None:
        self.status["last_ws_account_ms"] = int(time.time() * 1000)

    def _intent_state_sync(self, intent_id: str) -> str | None:
        with self._connect() as conn:
            row = conn.execute("SELECT state FROM vst_orders WHERE intent_id=?", (intent_id,)).fetchone()
            return str(row["state"]) if row is not None else None

    def _queued_orders_sync(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM vst_orders WHERE state=? ORDER BY created_at_ms ASC",
                (OrderState.QUEUED,),
            ).fetchall()
            return [dict(r) for r in rows]

    def _upsert_submitted_order_sync(
        self, intent: OrderIntent, contract: ContractSpec, sizing: OrderSizing, client_oid: str, now_ms: int,
    ) -> None:
        with self._connect() as conn:
            existing = conn.execute("SELECT state FROM vst_orders WHERE intent_id=?", (intent.intent_id,)).fetchone()
            if existing is not None:
                validate_order_transition(str(existing["state"]), OrderState.SUBMITTED)
                conn.execute(
                    """UPDATE vst_orders
                       SET state=?, exchange_symbol=?, client_order_id=?, qty=?, entry_price=?,
                           sl_price=?, tp1_price=?, tp2_price=?, target_price=?, risk_usdt=?, risk_multiplier=?,
                           updated_at_ms=?, expires_at_ms=?
                       WHERE intent_id=?""",
                    (
                        OrderState.SUBMITTED, contract.exchange_symbol, client_oid, sizing.qty,
                        sizing.entry_price, sizing.sl_price, intent.tp1_price, intent.tp2_price,
                        sizing.tp1_price, sizing.effective_risk_usdt, intent.risk_multiplier,
                        now_ms, intent.expires_at_ms, intent.intent_id,
                    ),
                )
            else:
                conn.execute(
                    """INSERT INTO vst_orders (
                           intent_id, signal_id, symbol, exchange_symbol, direction, timeframe,
                           order_type, state, client_order_id, qty, entry_price, sl_price,
                           tp1_price, tp2_price, target_price, risk_usdt, risk_multiplier,
                           created_at_ms, updated_at_ms, expires_at_ms
                       ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        intent.intent_id, intent.signal_id, intent.symbol, contract.exchange_symbol,
                        intent.direction, intent.timeframe, intent.order_type.upper(),
                        OrderState.SUBMITTED, client_oid, sizing.qty, sizing.entry_price,
                        sizing.sl_price, intent.tp1_price, intent.tp2_price, sizing.tp1_price,
                        sizing.effective_risk_usdt, intent.risk_multiplier, now_ms, now_ms, intent.expires_at_ms,
                    ),
                )

    def _record_fill_sync(
        self,
        dedup_key: str,
        intent_id: str | None,
        order_id: str,
        symbol: str,
        side: str,
        price: float,
        qty: float,
        realized_pnl: float,
        commission: float,
        fill_ts_ms: int,
    ) -> None:
        with self._connect() as conn:
            conn.execute(
                """INSERT OR IGNORE INTO vst_fills_v2
                   (dedup_key, intent_id, order_id, symbol, side, price, qty, realized_pnl, commission, fill_ts_ms)
                   VALUES (?,?,?,?,?,?,?,?,?,?)""",
                (dedup_key, intent_id, order_id, symbol, side, price, qty, realized_pnl, commission, fill_ts_ms),
            )

    def _update_order_state_sync(
        self,
        intent_id: str,
        new_state: str,
        *,
        exchange_order_id: str | None = None,
        filled_qty: float | None = None,
        avg_fill_price: float | None = None,
        realized_pnl_usdt: float | None = None,
        reason: str | None = None,
        ignore_stale: bool = False,
    ) -> bool:
        now_ms = int(time.time() * 1000)
        with self._connect() as conn:
            row = conn.execute("SELECT state FROM vst_orders WHERE intent_id=?", (intent_id,)).fetchone()
            if row is None:
                return False
            current = str(row["state"])
            if current != new_state:
                allowed = _VALID_ORDER_TRANSITIONS.get(current, frozenset())
                if new_state not in allowed:
                    if ignore_stale:
                        return False
                    validate_order_transition(current, new_state)
            conn.execute(
                """UPDATE vst_orders
                   SET state=?,
                       exchange_order_id=COALESCE(?, exchange_order_id),
                       filled_qty=COALESCE(?, filled_qty),
                       avg_fill_price=COALESCE(?, avg_fill_price),
                       realized_pnl_usdt=COALESCE(?, realized_pnl_usdt),
                       reason=COALESCE(?, reason),
                       updated_at_ms=?
                   WHERE intent_id=?""",
                (new_state, exchange_order_id, filled_qty, avg_fill_price,
                 realized_pnl_usdt, reason, now_ms, intent_id),
            )
            return True

    def _active_orders_sync(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM vst_orders WHERE state IN ('SUBMITTED','WORKING','FILLED')"
            ).fetchall()
            return [dict(r) for r in rows]

    def _apply_ws_order_sync(
        self,
        ex_order_id: str,
        client_oid: str,
        ex_sym: str,
        side: str,
        order_type: str,
        reduce_only: bool,
        status: str,
        filled_qty: float,
        avg_price: float,
        realized_pnl: float,
        commission: float,
        fill_ts_ms: int,
    ) -> None:
        now_ms = int(time.time() * 1000)
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM vst_orders WHERE exchange_order_id=? OR client_order_id=?",
                (ex_order_id, client_oid),
            ).fetchone()
            is_child_close = False
            if row is None and ex_sym:
                # Match child SL / TP / reduceOnly close orders against an active FILLED order on the same symbol.
                candidate = conn.execute(
                    "SELECT * FROM vst_orders WHERE exchange_symbol=? AND state=? ORDER BY updated_at_ms DESC LIMIT 1",
                    (ex_sym, OrderState.FILLED),
                ).fetchone()
                if candidate is not None:
                    expected_close_side = close_side_for_direction(str(candidate["direction"]))
                    if (
                        order_type in ("STOP_MARKET", "TAKE_PROFIT_MARKET", "STOP", "TAKE_PROFIT")
                        or reduce_only
                        or side == expected_close_side
                    ):
                        row = candidate
                        is_child_close = True

            intent_id = row["intent_id"] if row else None
            if status == "FILLED" and filled_qty > 0 and avg_price > 0:
                dkey = fill_dedup_key(
                    order_id=ex_order_id or client_oid,
                    fill_ts_ms=fill_ts_ms,
                    price=avg_price,
                    qty=filled_qty,
                    side=side,
                )
                conn.execute(
                    """INSERT OR IGNORE INTO vst_fills_v2
                       (dedup_key, intent_id, order_id, symbol, side, price, qty, realized_pnl, commission, fill_ts_ms)
                       VALUES (?,?,?,?,?,?,?,?,?,?)""",
                    (dkey, intent_id, ex_order_id or client_oid, from_bingx_symbol(ex_sym),
                     side, avg_price, filled_qty, realized_pnl, commission, fill_ts_ms),
                )
            if row is None:
                return

            if is_child_close:
                if status == "FILLED":
                    target_px = float(row["target_price"]) if row["target_price"] is not None else float(row["tp1_price"])
                    reason = infer_close_reason(
                        direction=str(row["direction"]),
                        sl_price=float(row["sl_price"]),
                        tp1_price=target_px,
                        close_order_type=order_type,
                        close_price=avg_price if avg_price > 0 else None,
                    )
                    try:
                        validate_order_transition(str(row["state"]), OrderState.CLOSED)
                    except ValueError:
                        return
                    conn.execute(
                        """UPDATE vst_orders
                           SET state=?,
                               realized_pnl_usdt=COALESCE(realized_pnl_usdt, 0.0) + ?,
                               reason=?,
                               updated_at_ms=?
                           WHERE intent_id=?""",
                        (OrderState.CLOSED, realized_pnl, reason, now_ms, intent_id),
                    )
                return

            mapped = {
                "NEW": OrderState.WORKING,
                "PARTIALLY_FILLED": OrderState.WORKING,
                "FILLED": OrderState.FILLED,
                "CANCELED": OrderState.CANCELLED,
                "CANCELLED": OrderState.CANCELLED,
                "EXPIRED": OrderState.EXPIRED,
                "REJECTED": OrderState.REJECTED,
            }.get(status)
            if mapped and mapped != row["state"]:
                try:
                    validate_order_transition(row["state"], mapped)
                except ValueError:
                    return
                conn.execute(
                    """UPDATE vst_orders
                       SET state=?, filled_qty=MAX(filled_qty, ?),
                           avg_fill_price=CASE WHEN ? > 0 THEN ? ELSE avg_fill_price END,
                           realized_pnl_usdt=COALESCE(realized_pnl_usdt, 0.0) + ?,
                           updated_at_ms=?
                       WHERE intent_id=?""",
                    (mapped, filled_qty, avg_price, avg_price, realized_pnl, now_ms, intent_id),
                )

    def _sync_positions_table_sync(
        self,
        positions: list[dict[str, Any]],
        orders_by_sym: Mapping[str, list[dict[str, Any]]],
        managed_by_sym: Mapping[str, dict[str, Any]],
        now_ms: int,
    ) -> None:
        with self._connect() as conn:
            conn.execute("DELETE FROM vst_positions")
            for pos in positions:
                ex_sym = str(pos.get("symbol", "")).upper()
                sym = from_bingx_symbol(ex_sym)
                qty = abs(float(pos.get("positionAmt") or 0.0))
                if qty <= 0:
                    continue
                entry_px = float(pos.get("avgPrice") or 0.0)
                upnl = float(pos.get("unrealizedProfit") or 0.0)
                sym_orders = orders_by_sym.get(ex_sym, [])
                has_sl = int(any(str(o.get("type", "")).upper() in ("STOP_MARKET", "STOP") for o in sym_orders))
                managed = managed_by_sym.get(ex_sym)
                direction = resolve_position_direction(pos, managed)
                tp_px = (managed.get("target_price") or managed["tp1_price"]) if managed else None
                conn.execute(
                    """INSERT OR REPLACE INTO vst_positions
                       (symbol, direction, exchange_symbol, intent_id, qty, entry_price,
                        sl_price, tp_price, unrealized_pnl_usdt, has_exchange_sl, updated_at_ms)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        sym, direction, ex_sym,
                        managed["intent_id"] if managed else None,
                        qty, entry_px,
                        managed["sl_price"] if managed else None,
                        tp_px,
                        upnl, has_sl, now_ms,
                    ),
                )
