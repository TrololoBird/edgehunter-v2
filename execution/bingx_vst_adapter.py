"""Swap v2 demo execution and reconciliation against the BingX VST account."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_CEILING, ROUND_FLOOR
from urllib.parse import urlencode, urlsplit

import aiohttp
from yarl import URL

from config import VST_BASE_URL
from execution.signal_book import _activation_ms, _replay_limits
from core.instruments import canonical_asset_key, symbol_multiplier
from strategies.course import SIGNAL_LOGIC_VERSION, TARGET_NET_R, beyond_tp1_progress_limit

logger = logging.getLogger(__name__)
VST_HOST = "open-api-vst.bingx.com"
SWAP = "/openApi/swap/v2/"
ORDER = SWAP + "trade/order"
ORDER_ACTIVE = {"NEW", "PENDING", "PARTIALLYFILLED"}
ORDER_TERMINAL = {"FILLED", "CANCELLED", "EXPIRED", "FAILED", "REJECTED"}
MUTATION_UNCERTAIN = {100410, 100500, 101481, 109500, 110500}


def assert_vst_endpoint(base_url: str) -> None:
    parsed = urlsplit(base_url)
    if (parsed.hostname != VST_HOST or parsed.scheme != "https" or parsed.netloc != VST_HOST
            or parsed.path not in ("", "/") or parsed.query or parsed.fragment):
        raise ValueError("BingX demo requires the official HTTPS VST endpoint")


def now_ms() -> int:
    return time.time_ns() // 1_000_000


def decimal(value) -> Decimal | None:
    try:
        result = Decimal(str(value))
        return result if result.is_finite() else None
    except (InvalidOperation, ValueError):
        return None


def numeric(value) -> float | None:
    result = decimal(value)
    return float(result) if result is not None else None


def quantize(value: Decimal, step: Decimal, rounding=ROUND_FLOOR) -> Decimal:
    return (value / step).to_integral_value(rounding=rounding) * step


def decimal_str(value: Decimal) -> str:
    return format(value, "f")


def identifier(row, *fields) -> str | None:
    for field in fields:
        value = row.get(field)
        if value is not None and str(value) not in ("0", ""):
            return str(value)
    return None


def order_id(row) -> str | None:
    return identifier(row, "orderID", "orderId")


def order_status(row) -> str:
    return str(row.get("status") or "").upper().replace("_", "").replace("CANCELED", "CANCELLED")


def timestamp(row, fallback: int) -> int:
    for key in ("time", "createTime", "updateTime"):
        value = decimal(row.get(key))
        if value and value > 0:
            return int(value)
    filled_at = row.get("filledTime") or row.get("filledTm")
    if isinstance(filled_at, str):
        try:
            parsed = datetime.fromisoformat(filled_at.replace("Z", "+00:00"))
            if parsed.tzinfo is not None:
                return int(parsed.timestamp() * 1000)
        except ValueError:
            pass
    return fallback


def records(data, *keys) -> list[dict]:
    if isinstance(data, dict):
        data = next((data[key] for key in keys if key in data), None)
    if not isinstance(data, list) or any(not isinstance(row, dict) for row in data):
        raise VSTUnavailable("unexpected list response")
    return data


def trade_fill(row, orders) -> dict | None:
    fill_id = identifier(row, "tradeID", "tradeId", "fillId", "id")
    oid = order_id(row)
    parent = orders.get(oid, {})
    symbol = row.get("symbol") or parent.get("symbol")
    stamp = timestamp(row, 0)
    price = numeric(row.get("price"))
    qty = numeric(row.get("qty", row.get("volume")))
    if not (oid and symbol and stamp and price and price > 0 and qty and qty > 0):
        return None
    if fill_id is None:
        fill_id = "legacy-" + hashlib.sha256(json.dumps(row, sort_keys=True).encode()).hexdigest()
    fee = numeric(row.get("fee", row.get("commission")))
    if fee is not None and fee > 0:
        logger.warning("BingX VST returned a positive fee; treating it as a debit")
        fee = -fee
    return {"fill_id": fill_id, "order_id": oid, "symbol": symbol, "ts_ms": stamp, "price": price,
            "qty": qty, "pnl": numeric(row.get("realizedPnl", row.get("profit"))),
            "fee": fee,
            "client_order_id": (identifier(row, "clientOrderId", "clientOrderID") or
                                identifier(parent, "clientOrderId", "clientOrderID")),
            "trigger_order_id": identifier(row, "triggerOrderId", "triggerOrderID"),
            "side": row.get("side") or parent.get("side"), "raw": row}


class VSTUnavailable(RuntimeError):
    """A transport failure or malformed response with no execution guarantee."""


class VSTRejected(RuntimeError):
    def __init__(self, code: int) -> None:
        super().__init__(f"BingX VST API code {code}")
        self.code = code


@dataclass(frozen=True, slots=True)
class Contract:
    symbol: str
    price_step: Decimal
    qty_step: Decimal
    min_qty: Decimal
    min_notional: Decimal

    @classmethod
    def from_row(cls, row):
        if (row.get("currency") != "USDT" or str(row.get("status")) != "1"
                or str(row.get("apiStateOpen")).lower() == "false"
                or str(row.get("apiStateClose")).lower() == "false"):
            return None
        price_precision = row.get("pricePrecision")
        qty_precision = row.get("quantityPrecision")
        if price_precision is None or qty_precision is None or not row.get("symbol"):
            return None
        return cls(row["symbol"], Decimal(1).scaleb(-int(price_precision)),
                   Decimal(1).scaleb(-int(qty_precision)),
                   decimal(row.get("tradeMinQuantity")) or Decimal(0),
                   decimal(row.get("tradeMinUSDT")) or Decimal(0))


@dataclass(slots=True)
class AccountView:
    positions: list[dict]
    open_orders: list[dict]
    orders: dict[str, dict]
    dual_side: bool
    observed_ms: int

    def position(self, symbol, direction):
        sign = 1 if direction == "LONG" else -1
        for row in self.positions:
            if row.get("symbol") != symbol:
                continue
            quantity = decimal(row.get("positionAmt"))
            side = row.get("positionSide")
            if quantity and (side == direction or (side == "BOTH" and sign * quantity > 0)):
                return row
        return None

    def match_entry(self, client_id):
        return next((row for row in self.orders.values()
                     if identifier(row, "clientOrderId", "clientOrderID") == client_id), None)


class BingXVSTClient:
    def __init__(self, api_key: str, api_secret: str, *, base_url: str = VST_BASE_URL) -> None:
        assert_vst_endpoint(base_url)
        self.base_url = base_url
        self._key = api_key
        self._secret = api_secret.encode()
        self._session: aiohttp.ClientSession | None = None
        self._request_lock = asyncio.Lock()
        self._last_request = 0.0
        self._contracts: dict[str, Contract] = {}
        self._contracts_at = 0
        self._fills_through = 0

    async def __aenter__(self):
        self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=12), trust_env=False)
        return self

    async def __aexit__(self, *_):
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def request(self, method, path, params=None, *, signed=True):
        async with self._request_lock:
            await asyncio.sleep(max(0, 0.22 - (time.monotonic() - self._last_request)))
            assert_vst_endpoint(self.base_url)
            if not path.startswith("/openApi/"):
                raise ValueError("Invalid BingX VST route")
            if self._session is None:
                raise RuntimeError("BingX VST session is closed")
            params = dict(params or {})
            headers = {}
            if signed:
                params.update(timestamp=now_ms(), recvWindow=5000)
                values = sorted((name, str(value)) for name, value in params.items())
                raw = "&".join(f"{name}={value}" for name, value in values)
                signature = hmac.new(self._secret, raw.encode(), hashlib.sha256).hexdigest()
                query = urlencode([*values, ("signature", signature)])
                headers["X-BX-APIKEY"] = self._key
            else:
                query = urlencode(params)
            url = URL(self.base_url.rstrip("/") + path + ("?" + query if query else ""), encoded=True)
            if url.host != VST_HOST:
                raise ValueError("Unexpected BingX VST request host")
            self._last_request = time.monotonic()
            try:
                async with self._session.request(method, url, headers=headers, allow_redirects=False) as response:
                    if 300 <= response.status < 400 or response.status >= 500:
                        raise VSTUnavailable(f"HTTP {response.status}")
                    result = await response.json()
            except (aiohttp.ClientError, TimeoutError, ValueError) as exc:
                raise VSTUnavailable(type(exc).__name__) from None
            if not isinstance(result, dict) or not str(result.get("code")).isdigit():
                raise VSTUnavailable("invalid API response")
            code = int(result["code"])
            if code:
                raise VSTRejected(code)
            return result.get("data")

    async def contracts(self):
        if self._contracts and now_ms() - self._contracts_at < 3_600_000:
            return self._contracts
        rows = records(await self.request("GET", SWAP + "quote/contracts", signed=False), "contracts")
        updated = {contract.symbol: contract for row in rows if (contract := Contract.from_row(row)) is not None}
        if not updated:
            raise VSTUnavailable("empty contracts catalog")
        self._contracts = updated
        self._contracts_at = now_ms()
        return updated

    async def lookup(self, symbol, *, client_id=None, oid=None):
        params = {"symbol": symbol}
        params.update({"orderId": oid} if oid else {"clientOrderId": client_id})
        try:
            data = await self.request("GET", ORDER, params)
        except VSTRejected as exc:
            if exc.code == 109421:
                return None
            raise
        row = (data.get("order") or data) if isinstance(data, dict) else {}
        return row if order_id(row) else None

    async def place_entry(self, request):
        # Any outcome that might have reached the exchange is resolved by client ID.
        error = None
        try:
            data = await self.request("POST", ORDER, request)
            row = (data.get("order") or data) if isinstance(data, dict) else {}
            if order_id(row):
                return row, None
        except (VSTUnavailable, VSTRejected) as exc:
            error = exc
        # 101400 also covers duplicate IDs. Resolve ambiguous outcomes by client ID.
        if isinstance(error, VSTRejected) and error.code not in MUTATION_UNCERTAIN | {101400}:
            return None, str(error)
        row = await self.lookup(request["symbol"], client_id=request["clientOrderId"])
        if row is not None:
            return row, None
        return None, None

    async def _order_history(self, start_ms, end_ms):
        rows = records(await self.request("GET", SWAP + "trade/allOrders", {
            "limit": 500, "startTime": start_ms, "endTime": end_ms,
        }), "orders")
        if len(rows) < 500:
            return rows
        if start_ms >= end_ms:
            raise VSTUnavailable("allOrders reached the page limit inside one millisecond")
        middle = (start_ms + end_ms) // 2
        return await self._order_history(start_ms, middle) + await self._order_history(middle + 1, end_ms)

    async def reconcile(self, repo, *, fill_floor_ms=0, oldest_intent_ms=None):
        stamp = now_ms()
        mode = await self.request("GET", "/openApi/swap/v1/positionSide/dual")
        if not isinstance(mode, dict) or str(mode.get("dualSidePosition")).lower() not in {"true", "false"}:
            raise VSTUnavailable("unknown position mode")
        dual_side = str(mode["dualSidePosition"]).lower() == "true"
        floor = stamp - 7 * 86_400_000
        if oldest_intent_ms is not None:
            floor = max(floor, oldest_intent_ms - 60_000)
        orders = await self._order_history(floor, stamp)
        orders_by_id = {oid: row for row in orders if (oid := order_id(row)) is not None}
        open_orders = records(await self.request("GET", SWAP + "trade/openOrders"), "orders")
        orders_by_id.update({oid: row for row in open_orders if (oid := order_id(row)) is not None})
        fills = []
        # Resume from the last successfully persisted cursor with overlap for late fills.
        begin = max(fill_floor_ms, stamp - 7 * 86_400_000 + 60_000, self._fills_through - 60_000)
        while begin < stamp:
            end = min(stamp, begin + 86_400_000 - 1)
            data = await self.request("GET", SWAP + "trade/allFillOrders", {
                "startTs": begin, "endTs": end, "tradingUnit": "COIN",
            })
            if data is not None:
                fills.extend(
                    fill for row in records(data, "fills", "fill_orders", "fillOrders", "orders", "list")
                    if (fill := trade_fill(row, orders_by_id)) and fill["ts_ms"] >= fill_floor_ms
                )
            begin = end + 1
        positions = [row for row in records(await self.request("GET", SWAP + "user/positions"), "positions")
                     if decimal(row.get("positionAmt"))]
        observed = now_ms()
        await repo.save_vst_snapshot(observed, positions, open_orders, len(orders), fills)
        self._fills_through = stamp
        return AccountView(positions, open_orders, orders_by_id, dual_side, observed), len(fills)

    async def market_price(self, contract):
        data = await self.request("GET", SWAP + "quote/premiumIndex",
                                  {"symbol": contract}, signed=False)
        if isinstance(data, list):
            data = next((row for row in data if row.get("symbol") == contract), None)
        price = decimal(data.get("markPrice")) if isinstance(data, dict) else None
        if price is None or price <= 0:
            raise VSTUnavailable("missing VST mark price")
        return price


def resolve_contract(symbol, contracts) -> Contract | None:
    exact = symbol.removesuffix("USDT") + "-USDT"
    if exact in contracts:
        return contracts[exact]
    key = canonical_asset_key(symbol)
    options = [contract for venue_symbol, contract in contracts.items()
               if canonical_asset_key(venue_symbol) == key]
    return options[0] if len(options) == 1 else None


def leg_client_id(entry_id, label):
    if not entry_id:
        return None
    suffix = "_" + label.lower()
    return entry_id[:40 - len(suffix)] + suffix


def entry_client_id(signal_id: str) -> str:
    namespace = signal_id.partition(":")[0]
    version = namespace.removeprefix("v")
    if not (namespace.startswith("v") and 1 <= len(version) <= 3 and version.isascii() and version.isdecimal()):
        version = "10"
    prefix = f"eh{version}-"
    return prefix + hashlib.sha256(signal_id.encode()).hexdigest()[:34 - len(prefix)]


def _entry_rejection(mark, entry, stop, tp1, tp2, cost, *, sign, mode):
    reference = mark if mode == "next_open" else entry
    risk = sign * (reference - stop)
    if not (min(entry, stop, tp1, tp2) > 0 and risk > 0 and cost is not None and cost >= 0
            and sign * (tp1 - reference) > 0 and sign * (mark - stop) > 0 and sign * (tp1 - mark) > 0):
        return "VST_GEOMETRY_REJECTED"
    if mode == "limit" and beyond_tp1_progress_limit(mark, entry, tp1, sign, ratio=Decimal("0.65")):
        return "VST_TOO_CLOSE_TO_TP1"
    net_risk = risk / reference + cost
    net_reward = sign * (tp2 - reference) / reference - cost
    if net_reward < Decimal(str(TARGET_NET_R)) * net_risk:
        return "VST_GEOMETRY_REJECTED"
    return None


def make_entry(row, contract, dual_side, mark, margin, leverage, *, risk_usdt: float = 0.0):
    scale = symbol_multiplier(contract.symbol) / symbol_multiplier(row["symbol"])
    long = row["direction"] == "LONG"
    sign = 1 if long else -1
    mode = json.loads(row["setup_json"] or "{}").get("entry_mode", "limit")
    rounding = ROUND_FLOOR if long else ROUND_CEILING
    entry, stop, tp1, tp2 = (quantize(Decimal(str(row[field])) * scale, contract.price_step, rounding)
                             for field in ("entry_price", "sl_price", "tp1_price", "tp2_price"))
    cost = decimal(row.get("cost_pct"))
    if cost is None:
        return None, "VST_GEOMETRY_REJECTED"
    if reason := _entry_rejection(mark, entry, stop, tp1, tp2, cost, sign=sign, mode=mode):
        return None, reason
    reference = mark if mode == "next_open" else entry
    cap_qty = Decimal(str(margin)) * Decimal(str(leverage)) / reference
    risk_budget = Decimal(str(risk_usdt or 0.0))
    if risk_budget > 0:
        stop_dist = abs(reference - stop)
        if stop_dist <= 0:
            return None, "VST_GEOMETRY_REJECTED"
        raw_qty = min(risk_budget / stop_dist, cap_qty)
    else:
        raw_qty = cap_qty
    qty = quantize(raw_qty, contract.qty_step)
    min_lot = max(contract.min_qty, contract.qty_step)
    min_px = min(reference, tp1, tp2)
    if qty <= 0 or qty < min_lot or qty * min_px < contract.min_notional:
        return None, "VST_SIZE_BELOW_MINIMUM"
    half = quantize(qty / 2, contract.qty_step)
    if half <= 0 or half < min_lot or half * min_px < contract.min_notional:
        return None, "VST_SIZE_BELOW_MINIMUM"
    position_side = row["direction"] if dual_side else "BOTH"
    request = {
        "symbol": contract.symbol, "type": "MARKET" if mode == "next_open" else "LIMIT",
        "side": "BUY" if long else "SELL", "positionSide": position_side,
        "quantity": decimal_str(qty), "clientOrderId": entry_client_id(row["signal_id"]),
    }
    if mode == "limit":
        request.update(price=decimal_str(entry), timeInForce="GTC")
    expiry, ttl = _replay_limits(row)
    return {"request": request, "targets": {name: decimal_str(px) for name, px in
            (("SL", stop), ("TP1", tp1), ("TP2", tp2))}, "entry_expires_ms": expiry,
            "trade_ttl_ms": ttl, "margin_usdt": margin, "leverage": leverage,
            "risk_usdt": float(risk_budget), "reference_price": float(reference),
            "cost_pct": decimal_str(cost), "legs": {}}, None


def _price_event(kind, stamp, *, track="", price=None, qty=None, reason=None, details=None):
    return {"kind": kind, "track": track, "event_ts_ms": stamp, "price": price, "qty": qty,
            "reason": reason, "details": details}


class BingXVSTAdapter:
    def __init__(self, client, repository, settings, status, *, signal_data_complete, observed_entry_touch=None):
        self.signal_data_complete = signal_data_complete
        self.observed_entry_touch = observed_entry_touch
        self.client = client
        self.repo = repository
        self.settings = settings
        self.status = status
        self._fill_floor_ms = None

    async def step(self, watermark_ms):
        if self._fill_floor_ms is None:
            self._fill_floor_ms = await self.repo.vst_fill_floor()
        active = await self.repo.active_vst_trades()
        oldest = min((int(json.loads(row["execution_json"]).get("submit_started_ms") or row["formed_at_ms"])
                      for row in active), default=None)
        view, fills_count = await self.client.reconcile(
            self.repo, fill_floor_ms=self._fill_floor_ms, oldest_intent_ms=oldest,
        )
        self.status.update(authenticated=True, last_reconcile_ms=view.observed_ms,
                           open_positions=len(view.positions), open_orders=len(view.open_orders),
                           last_sync_ms=view.observed_ms, open_positions_count=len(view.positions),
                           open_orders_count=len(view.open_orders),
                           last_fill_batch_count=fills_count, last_error=None)
        if self.status.get("open_positions_at_start") is None:
            self.status["open_positions_at_start"] = len(view.positions)
        issues = []
        try:
            contracts = await self.client.contracts()
        except (VSTRejected, VSTUnavailable) as exc:
            contracts = None
            issues.append({"symbol": None, "code": str(exc)})
        for row in active:
            try:
                issue = await self._reconcile_trade(row, view, contracts or {})
                if issue:
                    issues.append({"symbol": row["symbol"], "code": issue})
            except (VSTRejected, VSTUnavailable) as exc:
                issues.append({"symbol": row["symbol"], "code": str(exc)})
        self.status["trade_issues"] = issues
        self.status["submission_enabled"] = contracts is not None and not self.settings.bingx_vst_readonly_only
        if contracts is None or self.settings.bingx_vst_readonly_only:
            return
        busy = {row["exchange_symbol"] for row in active}
        busy.update(row.get("symbol") for row in view.open_orders + view.positions)
        for row in await self.repo.vst_candidates(watermark_ms):
            try:
                await self._submit_candidate(row, view, contracts, busy)
            except (VSTRejected, VSTUnavailable) as exc:
                issues.append({"symbol": row["symbol"], "code": str(exc)})

    async def _skip_candidate(self, row, stamp, reason, contract=None, *, mark=None):
        symbol = contract.symbol if contract else row["symbol"].removesuffix("USDT") + "-USDT"
        await self.repo.skip_vst_trade(
            row["signal_id"], stamp, reason, client_id=entry_client_id(row["signal_id"]),
            symbol=symbol, mark_price=float(mark) if mark is not None else None,
        )
        logger.info("BingX VST entry skipped: symbol=%s reason=%s", row["symbol"], reason)

    async def _submit_candidate(self, row, view, contracts, busy):
        stamp = now_ms()
        if not self.signal_data_complete(row["symbol"]):
            return
        allowlist = self.settings.bingx_vst_symbol_allowlist
        if allowlist and row["symbol"] not in allowlist:
            return
        setup = json.loads(row["setup_json"] or "{}")
        is_market = setup.get("entry_mode") == "next_open"
        activated = _activation_ms(row)
        if is_market and stamp < (activated + 59_999) // 60_000 * 60_000:
            return
        expiry, _ = _replay_limits(row)
        if stamp >= expiry:
            await self._skip_candidate(row, stamp, "VST_ENTRY_WINDOW_EXPIRED")
            return
        contract = resolve_contract(row["symbol"], contracts)
        if contract is None:
            await self._skip_candidate(row, stamp, "VST_CONTRACT_UNAVAILABLE")
            return
        if contract.symbol in busy:
            await self._skip_candidate(row, stamp, "VST_SYMBOL_BUSY", contract)
            return
        mark = await self.client.market_price(contract.symbol)
        execution, reason = make_entry(
            row, contract, view.dual_side, mark,
            self.settings.bingx_vst_order_margin_usdt, self.settings.bingx_vst_leverage,
            risk_usdt=getattr(self.settings, "bingx_vst_risk_usdt", 0.0),
        )
        if execution is None:
            await self._skip_candidate(row, stamp, reason, contract, mark=mark)
            return
        request = execution["request"]
        try:
            result = await self.client.request("POST", SWAP + "trade/leverage", {
                "symbol": contract.symbol, "side": request["positionSide"], "leverage": execution["leverage"],
            })
        except VSTRejected as exc:
            if exc.code in MUTATION_UNCERTAIN:
                raise
            await self._skip_candidate(row, stamp, str(exc), contract, mark=mark)
            return
        if not isinstance(result, dict) or decimal(result.get("leverage")) != execution["leverage"]:
            raise VSTUnavailable("leverage not confirmed")
        if now_ms() >= expiry or not self.signal_data_complete(row["symbol"]):
            return
        execution["submit_started_ms"] = now_ms()
        execution["entry_attempts"] = 0
        if not await self.repo.reserve_vst_trade(row["signal_id"], stamp, client_id=request["clientOrderId"],
                                                 symbol=contract.symbol, execution=execution):
            return
        busy.add(contract.symbol)
        await self._post_entry(row["signal_id"], row["symbol"], execution, view, mark=mark)

    async def _post_entry(self, signal_id, symbol, execution, view, *, mark):
        stamp = now_ms()
        if stamp >= execution["entry_expires_ms"] or not self.signal_data_complete(symbol):
            return
        execution["last_entry_attempt_ms"] = stamp
        execution["entry_attempts"] += 1
        await self.repo.save_vst_trade(signal_id, stamp, {"execution_json": execution})
        if not self.signal_data_complete(symbol):
            return
        request = execution["request"]
        attempt_ms = now_ms()
        touch_ms = self.observed_entry_touch(signal_id, symbol) if self.observed_entry_touch is not None else None
        entry_attempt = (attempt_ms, float(mark), touch_ms)
        try:
            order, reason = await self.client.place_entry(request)
        except (VSTUnavailable, VSTRejected, asyncio.CancelledError):
            await self.repo.save_vst_trade(signal_id, now_ms(), {}, entry_attempt=entry_attempt)
            raise
        response_ms = now_ms() if order is not None or reason else None
        if order is None:
            status = "REJECTED" if reason else "VERIFY"
            changes = {"entry_order_status": status, "state": status, "reason": reason}
            events = ()
            if reason:
                closed = changes["closed_at_ms"] = now_ms()
                events = tuple(_price_event(kind, closed, reason=reason)
                               for kind in ("ORDER_REJECTED", "NO_FILL_CLOSED"))
                logger.warning("BingX VST entry rejected: symbol=%s reason=%s", symbol, reason)
            await self.repo.save_vst_trade(signal_id, now_ms(), changes, events,
                                           entry_attempt=entry_attempt, response_ms=response_ms)
            return
        view.orders[order_id(order)] = order
        status = order_status(order) or "NEW"
        event = _price_event("ORDER_OPEN", timestamp(order, stamp), price=numeric(request.get("price")))
        await self.repo.save_vst_trade(signal_id, now_ms(), {
            "entry_order_id": order_id(order), "entry_order_status": status, "state": "ORDER_OPEN",
        }, (event,) if status in ORDER_ACTIVE else (), entry_attempt=entry_attempt, response_ms=response_ms)

    @staticmethod
    def _position_qty(position) -> Decimal:
        return abs(decimal(position.get("positionAmt")) or 0) if position else Decimal(0)

    def _match_leg(self, view, row, execution, entry_id, label):
        leg = execution["legs"].get(label, {})
        if leg.get("order_id"):
            return view.orders.get(leg["order_id"]), True
        client_id = leg.get("client_id") or leg_client_id(execution["request"].get("clientOrderId"), label)
        if client_id and (owned := view.match_entry(client_id)) is not None:
            if owned.get("symbol") == row["exchange_symbol"]:
                return owned, True
        kind = "STOP_MARKET" if label == "SL" else "TAKE_PROFIT_MARKET"
        price = Decimal(execution["targets"][label])
        request = execution["request"]
        wanted_side = "SELL" if request["side"] == "BUY" else "BUY"
        cutoff = leg.get("attempted_at_ms", execution["submit_started_ms"])
        compatible = []
        for candidate in view.orders.values():
            if (order_id(candidate) == entry_id or candidate.get("symbol") != row["exchange_symbol"]
                    or candidate.get("positionSide") != request["positionSide"]
                    or candidate.get("side") != wanted_side
                    or str(candidate.get("type") or "").upper() != kind
                    or decimal(candidate.get("stopPrice")) != price):
                continue
            parent = identifier(candidate, "parentOrderId", "parentOrderID", "sourceOrderId", "linkOrderId")
            if parent and parent != entry_id:
                continue
            if label == "SL" or (timestamp(candidate, 0) >= cutoff - 2_000
                    and ("qty" not in leg or decimal(candidate.get("origQty")) == Decimal(leg["qty"]))):
                compatible.append(candidate)
        active = [candidate for candidate in compatible if order_status(candidate) in ORDER_ACTIVE]
        return (active[0] if active else None), False

    async def _submit_leg(self, row, execution, label, quantity, position):
        stamp = now_ms()
        legs = execution["legs"]
        qty = decimal_str(quantity)
        previous = legs.get(label, {})
        client_id = leg_client_id(execution["request"]["clientOrderId"], label)
        legs[label] = {"attempted_at_ms": stamp, "qty": qty, "client_id": client_id,
                       "attempts": previous.get("attempts", 0) + 1,
                       "prior_ids": [*previous.get("prior_ids", ()), *([previous["order_id"]]
                                     if previous.get("order_id") else [])]}
        await self.repo.save_vst_trade(row["signal_id"], stamp, {"execution_json": execution})
        entry = execution["request"]
        request = {
            "symbol": row["exchange_symbol"], "side": "SELL" if entry["side"] == "BUY" else "BUY",
            "positionSide": entry["positionSide"], "quantity": qty,
            "type": "STOP_MARKET" if label == "SL" else "TAKE_PROFIT_MARKET",
            "workingType": "MARK_PRICE", "stopPrice": execution["targets"][label], "clientOrderId": client_id,
        }
        position_id = identifier(position, "positionId")
        if position_id and entry["positionSide"] != "BOTH":
            request["positionId"] = position_id
        if entry["positionSide"] == "BOTH":
            request["reduceOnly"] = "true"
        try:
            data = await self.client.request("POST", ORDER, request)
        except VSTRejected as exc:
            legs[label]["error"] = str(exc)
            legs[label]["rejected"] = exc.code not in MUTATION_UNCERTAIN | {101400}
        except VSTUnavailable as exc:
            legs[label]["error"] = str(exc)
        else:
            order = (data.get("order") or data) if isinstance(data, dict) else {}
            if oid := order_id(order):
                legs[label]["order_id"] = oid
        await self.repo.save_vst_trade(row["signal_id"], now_ms(), {"execution_json": execution})

    async def _cancel_owned(self, symbol, oid):
        try:
            await self.client.request("DELETE", ORDER, {"symbol": symbol, "orderId": oid})
        except (VSTUnavailable, VSTRejected):
            # Observe the order again on the next reconciliation.
            return

    async def _reconcile_trade(self, row, view, contracts):
        stamp = view.observed_ms
        signal_id, symbol = row["signal_id"], row["exchange_symbol"]
        execution = json.loads(row["execution_json"])
        original_execution = row["execution_json"]
        legs = execution["legs"]
        entry = view.orders.get(row["entry_order_id"]) or view.match_entry(row["client_order_id"])
        entry_response_ms = stamp if entry is not None else None
        if entry is None and row["entry_order_id"]:
            entry = await self.client.lookup(symbol, oid=row["entry_order_id"])
        if entry is None:
            entry = await self.client.lookup(symbol, client_id=row["client_order_id"])
        if entry is not None and entry_response_ms is None:
            entry_response_ms = now_ms()
        if entry is None:
            if row["entry_order_id"] and row["filled_qty"] and row["entry_order_status"] in ORDER_ACTIVE | ORDER_TERMINAL:
                entry = {"orderId": row["entry_order_id"], "status": row["entry_order_status"],
                         "executedQty": row["filled_qty"], "avgPrice": row["vst_fill_px"]}
            elif row["filled_qty"]:
                return "VST_ENTRY_UNCONFIRMED"
            else:
                return await self._reconcile_missing_entry(row, execution, view)
        eid = order_id(entry)
        status = order_status(entry)
        if status not in ORDER_ACTIVE | ORDER_TERMINAL:
            return "VST_ENTRY_STATUS_UNKNOWN"
        if status in ORDER_ACTIVE and row["entry_order_status"] == "FILLED":
            # The account orders snapshot can precede the fill snapshot for the same cycle.
            status = "FILLED"
        position = view.position(symbol, row["direction"])
        expected_position = execution.get("position_id")
        observed_position = identifier(position, "positionId") if position else None
        if expected_position and observed_position != expected_position:
            position = None
        position_qty = self._position_qty(position)
        matched, unverified = {}, {}
        for label in ("SL", "TP1", "TP2"):
            child, owned = self._match_leg(view, row, execution, eid, label)
            saved_id = legs.get(label, {}).get("order_id")
            if child is None and saved_id:
                child = await self.client.lookup(symbol, oid=saved_id)
            if child is not None and owned:
                legs.setdefault(label, {})["order_id"] = order_id(child)
                matched[label] = child
            elif child is not None:
                unverified[label] = child

        market_exit = legs.get("MARKET_EXIT")
        if market_exit:
            exit_order = (view.orders.get(market_exit.get("order_id"))
                          or view.match_entry(market_exit["client_id"])
                          or await self.client.lookup(symbol, client_id=market_exit["client_id"]))
            if exit_order is not None:
                market_exit["order_id"] = order_id(exit_order)
                matched["MARKET_EXIT"] = exit_order
        ids_by_leg = {label: (*leg.get("prior_ids", ()), *([leg["order_id"]] if leg.get("order_id") else []))
                      for label, leg in legs.items()}
        order_ids = tuple(dict.fromkeys((eid, *(oid for ids in ids_by_leg.values() for oid in ids))))
        fills_by_order = defaultdict(list)
        for fill in await self.repo.vst_fills_for_orders(order_ids):
            fills_by_order[fill["matched_order_id"]].append(fill)
        entry_fills = fills_by_order[eid]
        entry_fill_qty = sum(fill["quantity"] for fill in entry_fills)
        executed = max(numeric(entry.get("executedQty")) or 0, entry_fill_qty, row["filled_qty"] or 0)
        average = (numeric(entry.get("avgPrice")) or
                   (sum(fill["price"] * fill["quantity"] for fill in entry_fills) /
                    entry_fill_qty if entry_fill_qty else row["vst_fill_px"]))
        entered_ms = row["entered_at_ms"] or (
            entry_fills[0]["fill_ts_ms"] if entry_fills else int(entry.get("updateTime") or stamp))
        events = []
        if position and executed > 0 and observed_position and not expected_position:
            execution["position_id"] = observed_position
        updates = {"entry_order_id": eid, "entry_order_status": status, "filled_qty": executed}
        if row["state"] in {"SUBMITTING", "VERIFY"} and status in ORDER_ACTIVE:
            events.append(_price_event("ORDER_OPEN", timestamp(entry, stamp), price=numeric(entry.get("price"))))
        if average and average > 0 and executed > 0:
            reference = numeric(execution.get("reference_price") or execution["request"].get("price"))
            sign = 1 if row["direction"] == "LONG" else -1
            slippage = sign * (average / reference - 1) * 10_000 if reference else None
            updates.update(vst_fill_px=average, entered_at_ms=entered_ms, vst_slippage_bps=slippage)
            if status in ORDER_TERMINAL and row["entry_order_status"] != status:
                events.append(_price_event("ENTRY_FILLED", entry_fills[-1]["fill_ts_ms"] if entry_fills else entered_ms,
                                           price=average, qty=executed, details={"slippage_bps": slippage}))
            elif row["entered_at_ms"] is None:
                kind = "ENTRY_FILLED" if status in ORDER_TERMINAL else "ENTRY_PARTIAL"
                events.append(_price_event(kind, entered_ms, price=average, qty=executed))
        no_fill = status in ORDER_TERMINAL - {"FILLED"} and not executed and not position_qty
        expired = stamp >= execution["entry_expires_ms"] or row["signal_state"] in {"MISSED", "EXPIRED", "INVALIDATED"}
        if no_fill:
            reason = f"VST_ENTRY_{status}"
            closed = int(entry.get("updateTime") or stamp)
            updates.update(state="NO_FILL_CLOSED", closed_at_ms=closed, reason=reason)
            kind = "ORDER_REJECTED" if status in {"FAILED", "REJECTED"} else "ORDER_CANCELLED"
            events.append(_price_event(kind, closed, reason=reason))
            if kind == "ORDER_REJECTED":
                logger.warning("BingX VST entry rejected: symbol=%s reason=%s", symbol, reason)
                events.append(_price_event("NO_FILL_CLOSED", closed, reason=reason))
        elif position_qty:
            updates.update(state="OPEN", position_status="OPEN")
        else:
            updates["state"] = "ORDER_OPEN" if status in ORDER_ACTIVE else "VERIFY_EXIT"

        mark = None
        if position_qty and executed > 0:
            try:
                mark = await self.client.market_price(symbol)
            except (VSTUnavailable, VSTRejected):
                pass
        if mark is not None:
            sign = 1 if row["direction"] == "LONG" else -1
            for label in ("TP1", "TP2"):
                price = Decimal(execution["targets"][label])
                if sign * (mark - price) >= 0:
                    events.append(_price_event("TP_TOUCHED", stamp, track=label, price=float(price)))
        exit_fills = []
        exit_roles = {}
        for label, ids in ids_by_leg.items():
            leg_fills = [fill for oid in ids for fill in fills_by_order[oid]]
            exit_fills.extend(leg_fills)
            for fill in leg_fills:
                exit_roles.setdefault(fill["fill_id"], set()).add(label)
            child = matched.get(label)
            if not label.startswith("TP") or child is None or order_status(child) != "FILLED":
                continue
            if not leg_fills:
                price, qty = numeric(child.get("avgPrice")), numeric(child.get("executedQty"))
                if price and qty:
                    events.append(_price_event("TP_FILLED", int(child.get("updateTime") or stamp),
                                               track=label, price=price, qty=qty))
            else:
                aggregate_qty = sum(fill["quantity"] for fill in leg_fills)
                fill_px = sum(fill["price"] * fill["quantity"] for fill in leg_fills) / aggregate_qty
                events.append(_price_event("TP_FILLED", max(fill["fill_ts_ms"] for fill in leg_fills),
                                           track=label, price=fill_px, qty=aggregate_qty))

        exited_qty = sum(fill["quantity"] for fill in exit_fills)
        paid_fees = [fill["fee_usdt"] for fill in entry_fills + exit_fills if fill["fee_usdt"] is not None]
        if paid_fees:
            updates["vst_fee_usdt"] = sum(paid_fees)
        fully_matched = executed > 0 and abs(exited_qty - executed) <= max(1e-12, executed * 1e-8)
        missing_cycles = execution.get("position_missing_cycles", 0)
        execution["position_missing_cycles"] = (missing_cycles + 1 if not position_qty and
                                                 status in ORDER_TERMINAL and executed > 0 else 0)
        closed = (not position_qty and status in ORDER_TERMINAL and executed > 0
                  and (fully_matched or missing_cycles >= 1))
        waiting_for_fills = False
        if closed:
            last_fill = max(exit_fills, key=lambda item: item["fill_ts_ms"], default=None)
            reason = "VST_EXIT_EXECUTED" if fully_matched else "VST_POSITION_FLAT_UNATTRIBUTED"
            exit_role = None
            if fully_matched and last_fill:
                terminal_roles = {
                    role for fill in exit_fills if fill["fill_ts_ms"] == last_fill["fill_ts_ms"]
                    for role in exit_roles[fill["fill_id"]]
                }
                if len(terminal_roles) == 1:
                    exit_role = next(iter(terminal_roles))
                    if exit_role in {"SL", "TP1", "TP2"}:
                        reason = f"VST_EXIT_{exit_role}"
                    elif exit_role == "MARKET_EXIT" and last_fill["matched_order_id"] == (market_exit or {}).get("order_id"):
                        reason = {"TIME_STOP": "VST_EXIT_TIME_STOP",
                                  "VST_STOP_CROSSED": "VST_STOP_CROSSED",
                                  "VST_STOP_NOT_CONFIRMED": "VST_STOP_NOT_CONFIRMED"}.get(
                                      market_exit.get("reason"), reason,
                                  )
            stamp_closed = last_fill["fill_ts_ms"] if fully_matched and last_fill else row["closed_at_ms"] or stamp
            realized = None
            entry_fully_matched = abs(entry_fill_qty - executed) <= max(1e-12, executed * 1e-8)
            if fully_matched and entry_fully_matched and len(paid_fees) == len(entry_fills) + len(exit_fills):
                if all(fill["realized_pnl_usdt"] is not None for fill in exit_fills):
                    gross = sum(fill["realized_pnl_usdt"] for fill in exit_fills)
                else:
                    # Legacy VST fill rows report COIN volume, price and commission but omit profit.
                    sign = 1 if row["direction"] == "LONG" else -1
                    gross = sign * (sum(fill["price"] * fill["quantity"] for fill in exit_fills)
                                    - sum(fill["price"] * fill["quantity"] for fill in entry_fills))
                realized = gross + sum(paid_fees)
            updates.update(state="EXIT_CLEANUP", position_status="CLOSED", closed_at_ms=stamp_closed,
                           reason=reason, realized_pnl_usdt=realized)
            waiting_for_fills = realized is None and stamp < stamp_closed + 3_600_000
            if not waiting_for_fills:
                events.append(_price_event("POSITION_CLOSED", stamp_closed,
                                           price=last_fill["price"] if fully_matched and last_fill else None,
                                           qty=executed, reason=reason, details={
                                               "vst_pnl_usdt": realized,
                                               "exit_role": exit_role,
                                               "exit_order_id": last_fill["matched_order_id"] if fully_matched and last_fill else None,
                                               "exit_fill_id": last_fill["fill_id"] if fully_matched and last_fill else None,
                                               "vst_fee_usdt": updates.get("vst_fee_usdt"),
                                           }))
        elif row["position_status"] == "CLOSED" and not position_qty:
            updates.update(state="EXIT_CLEANUP", position_status="CLOSED", closed_at_ms=row["closed_at_ms"] or stamp)

        is_flat = updates.get("position_status") == "CLOSED"
        if is_flat or no_fill:
            remaining = [order_id(child) for child in matched.values() if order_status(child) in ORDER_ACTIVE]
            unresolved = bool(unverified) or any(
                leg.get("attempted_at_ms") and stamp - leg["attempted_at_ms"] < 3_600_000
                and not leg.get("order_id") and not leg.get("rejected")
                for leg in legs.values()
            )
            if remaining or unresolved or waiting_for_fills:
                updates["state"] = "EXIT_CLEANUP"
            elif is_flat:
                updates["state"] = "CLOSED"
        if json.dumps(execution) != original_execution:
            updates["execution_json"] = execution
        await self.repo.save_vst_trade(signal_id, stamp, updates, events, order_ids, response_ms=entry_response_ms)
        if self.settings.bingx_vst_readonly_only:
            return None
        if status in ORDER_ACTIVE:
            cancel_active = expired
            if not cancel_active and not executed and not position_qty:
                setup_mode = json.loads(row["setup_json"] or "{}").get("entry_mode", "limit")
                if setup_mode == "limit":
                    if mark is None:
                        try:
                            mark = await self.client.market_price(symbol)
                        except (VSTUnavailable, VSTRejected):
                            mark = None
                    if mark is not None:
                        sign_act = 1 if row["direction"] == "LONG" else -1
                        entry_px = Decimal(str(execution["request"].get("price") or row["entry_price"]))
                        tp1_px = Decimal(execution["targets"]["TP1"])
                        if sign_act * (mark - tp1_px) >= 0 or beyond_tp1_progress_limit(
                            mark, entry_px, tp1_px, sign_act, ratio=Decimal("0.65"),
                        ):
                            cancel_active = True
            if cancel_active:
                await self._cancel_owned(symbol, eid)
        if is_flat or no_fill:
            for oid in remaining:
                await self._cancel_owned(symbol, oid)
            return "VST_EXIT_ORDER_UNCONFIRMED" if unresolved else None
        if not position_qty or executed <= 0:
            return None
        if not observed_position:
            return "VST_POSITION_ID_MISSING"
        qty_remaining = max(Decimal(0), Decimal(str(executed)) - Decimal(str(exited_qty)))
        contract = contracts.get(symbol)
        tolerance = contract.qty_step / 100 if contract else Decimal("0.000000001")
        if qty_remaining <= 0 or position_qty - qty_remaining > tolerance:
            return "VST_POSITION_QTY_MISMATCH"

        sign = 1 if row["direction"] == "LONG" else -1
        active_stop = matched.get("SL")
        stop_qty = ((decimal(active_stop.get("origQty")) or Decimal(0))
                    if active_stop is not None and order_status(active_stop) in ORDER_ACTIVE else Decimal(0))
        stop_live = stop_qty >= max(Decimal(0), qty_remaining - tolerance)
        foreign_stop_detected = "SL" in unverified
        if foreign_stop_detected and not execution.get("foreign_stop_detected"):
            logger.warning("FOREIGN_STOP_DETECTED: symbol=%s", row["symbol"])
        if (execution.get("owned_stop_live") != stop_live
                or execution.get("foreign_stop_detected") != foreign_stop_detected):
            execution.update(owned_stop_live=stop_live, foreign_stop_detected=foreign_stop_detected)
            await self.repo.save_vst_trade(signal_id, stamp, {"execution_json": execution})
        stop_inadequate = Decimal(0) < stop_qty and not stop_live
        stop_passed = mark is not None and sign * (mark - Decimal(execution["targets"]["SL"])) <= 0
        time_expired = stamp >= entered_ms + execution["trade_ttl_ms"]
        stop_stalled = stamp >= entered_ms + 45_000
        if time_expired or stop_inadequate or not stop_live and (stop_passed or stop_stalled):
            if status in ORDER_ACTIVE:
                await self._cancel_owned(symbol, eid)
                return "VST_ENTRY_CANCELLING_FOR_EXIT"
            if self._can_retry_leg(market_exit, matched.get("MARKET_EXIT"), stamp):
                reason = ("TIME_STOP" if time_expired else
                          "VST_STOP_CROSSED" if stop_passed else "VST_STOP_NOT_CONFIRMED")
                await self._close_demo_position(row, execution, position, min(position_qty, qty_remaining), reason)
                return None
            return "VST_EXIT_UNCONFIRMED"
        if contract is None:
            return "VST_CONTRACT_OPEN_RESTRICTED"
        if market_exit is not None:
            return "VST_EXIT_UNCONFIRMED"

        required_legs = ("SL", "TP1", "TP2") if execution["targets"]["TP1"] != execution["targets"]["TP2"] else (
            "SL", "TP2",
        )
        for label in required_legs:
            if (label in unverified and label != "SL") or not self._can_retry_leg(legs.get(label), matched.get(label), stamp):
                continue
            price = Decimal(execution["targets"][label])
            # Attached children can take a moment to appear after a fill.
            if label != "SL" and stamp - entered_ms < 10_000:
                continue
            sign = 1 if row["direction"] == "LONG" else -1
            if mark is None or sign * (mark - price) * (1 if label == "SL" else -1) >= 0:
                amount = position_qty if label != "TP1" else position_qty / 2
                quantity = quantize(amount, contract.qty_step)
                if quantity >= max(contract.min_qty, contract.qty_step):
                    await self._submit_leg(row, execution, label, quantity, position)
        if not stop_live:
            return "VST_STOP_PENDING_CONFIRMATION"
        if any(not (label in matched and order_status(matched[label]) in ORDER_ACTIVE | {"FILLED"})
               and label not in unverified for label in required_legs if label != "SL"):
            return "VST_TP_PENDING_CONFIRMATION"
        return None


    @staticmethod
    def _can_retry_leg(leg, order, stamp):
        if not leg:
            return True
        definite_failure = ((order is not None and order_status(order) in {"CANCELLED", "FAILED", "EXPIRED", "REJECTED"})
                            or leg.get("rejected") or order is not None and order_status(order) == "FILLED"
                            and leg.get("client_id"))
        return bool(definite_failure and leg.get("attempts", 0) < 3
                    and stamp - leg.get("attempted_at_ms", 0) >= 30_000)

    async def _reconcile_missing_entry(self, row, execution, view):
        stamp = view.observed_ms
        sid, symbol = row["signal_id"], row["exchange_symbol"]
        conflict = any(item.get("symbol") == symbol for item in view.positions + view.open_orders)
        live = (sid.startswith(f"v{SIGNAL_LOGIC_VERSION}:") and row["signal_state"] in {"PENDING", "IN_TRADE"}
                and stamp < execution["entry_expires_ms"])
        if (live and not conflict and not self.settings.bingx_vst_readonly_only
                and execution["entry_attempts"] < 2 and stamp - execution.get("last_entry_attempt_ms", 0) >= 15_000):
            request = execution["request"]
            mark = await self.client.market_price(symbol)
            mode = "limit" if request["type"] == "LIMIT" else "next_open"
            entry = Decimal(request["price"]) if mode == "limit" else mark
            stop, tp1, tp2 = (Decimal(execution["targets"][label]) for label in ("SL", "TP1", "TP2"))
            cost = decimal(execution.get("cost_pct", 0))
            sign = 1 if row["direction"] == "LONG" else -1
            if reason := _entry_rejection(mark, entry, stop, tp1, tp2, cost, sign=sign, mode=mode):
                if (execution.get("retry_rejection") or {}).get("reason") != reason:
                    execution["retry_rejection"] = {
                        "mark_price": float(mark), "reason": reason, "observed_at_ms": now_ms(),
                    }
                    await self.repo.save_vst_trade(sid, stamp, {"execution_json": execution})
                return reason
            await self._post_entry(sid, row["symbol"], execution, view, mark=mark)
            return None
        if not live and not conflict and (
            execution["entry_attempts"] == 0 or stamp >= execution["entry_expires_ms"] + 300_000
        ):
            count = execution.get("entry_not_observed_count", 0) + 1
            execution["entry_not_observed_count"] = count
            if count >= 2:
                await self.repo.save_vst_trade(sid, stamp, {
                    "state": "NO_FILL_CLOSED", "entry_order_status": "EXPIRED", "closed_at_ms": stamp,
                    "reason": "VST_ENTRY_NOT_OBSERVED", "execution_json": execution,
                }, (_price_event("NO_FILL_CLOSED", stamp, reason="VST_ENTRY_NOT_OBSERVED"),))
            else:
                await self.repo.save_vst_trade(sid, stamp, {"execution_json": execution})
        return "VST_ENTRY_UNCONFIRMED" if execution["entry_attempts"] else None

    async def _close_demo_position(self, row, execution, position, quantity, reason):
        entry = execution["request"]
        previous = execution["legs"].get("MARKET_EXIT", {})
        attempts = previous.get("attempts", 0) + 1
        client_id = f"{row['client_order_id']}-x{attempts}"
        leg = {"attempted_at_ms": now_ms(), "attempts": attempts, "client_id": client_id, "reason": reason,
               "prior_ids": [*previous.get("prior_ids", ()), *([previous["order_id"]] if previous.get("order_id") else [])]}
        execution["legs"]["MARKET_EXIT"] = leg
        await self.repo.save_vst_trade(row["signal_id"], now_ms(), {"execution_json": execution})
        request = {"symbol": row["exchange_symbol"], "positionSide": entry["positionSide"],
                   "side": "SELL" if entry["side"] == "BUY" else "BUY", "type": "MARKET",
                   "quantity": decimal_str(quantity), "clientOrderId": client_id}
        if entry["positionSide"] == "BOTH":
            request["reduceOnly"] = "true"
        elif position_id := identifier(position, "positionId"):
            request["positionId"] = position_id
        order, error = await self.client.place_entry(request)
        if order:
            leg["order_id"] = order_id(order)
        elif error:
            leg.update(error=error, rejected=True)
        await self.repo.save_vst_trade(row["signal_id"], now_ms(), {"execution_json": execution})
