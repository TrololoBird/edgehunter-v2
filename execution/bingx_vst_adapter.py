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
from engine.course_structure import TF_RANK
from execution.signal_book import _activation_ms, _replay_limits
from core.instruments import canonical_asset_key, symbol_multiplier
from snapshot.store import TIMEFRAME_MS
from strategies.course import SIGNAL_LOGIC_VERSION, TARGET_NET_R, beyond_tp1_progress_limit, min_target_net_r

logger = logging.getLogger(__name__)
VST_HOST = "open-api-vst.bingx.com"
SWAP = "/openApi/swap/v2/"
ORDER = SWAP + "trade/order"
POSITIONS = SWAP + "user/positions"
ORDER_ACTIVE = {"NEW", "PENDING", "PARTIALLYFILLED"}
ORDER_TERMINAL = {"FILLED", "CANCELLED", "EXPIRED", "FAILED", "REJECTED"}
MUTATION_UNCERTAIN = {100410, 100500, 101481, 109500, 110500}
TRANSIENT_VST_CODES = MUTATION_UNCERTAIN | {106551}
TRANSIENT_RETRY_BACKOFFS_S = (0.5, 1.0)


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


def _legacy_fill_id(row, seen_hashes: dict[str, int] | None) -> str:
    digest = hashlib.sha256(json.dumps(row, sort_keys=True).encode()).hexdigest()
    if seen_hashes is None:
        return f"legacy-{digest}"
    count = seen_hashes.get(digest, 0) + 1
    seen_hashes[digest] = count
    return f"legacy-{digest}" if count == 1 else f"legacy-{digest}-{count}"


def trade_fill(row, orders, *, seen_hashes: dict[str, int] | None = None) -> dict | None:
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
        fill_id = _legacy_fill_id(row, seen_hashes)
    fee = numeric(row.get("fee", row.get("commission")))
    if fee is not None and fee > 0:
        logger.warning("BingX VST returned a positive fee; treating it as a debit")
        fee = -fee
    pnl = numeric(row.get("realizedPnl"))
    if not pnl:
        pnl = numeric(row.get("profit")) or pnl
    return {"fill_id": fill_id, "order_id": oid, "symbol": symbol, "ts_ms": stamp, "price": price,
            "qty": qty, "pnl": pnl,
            "fee": fee,
            "client_order_id": (identifier(row, "clientOrderId", "clientOrderID") or
                                identifier(parent, "clientOrderId", "clientOrderID")),
            "trigger_order_id": identifier(row, "triggerOrderId", "triggerOrderID"),
            "side": row.get("side") or parent.get("side"), "raw": row}


def closed_position_pnl(
    price_pnl: float, entry_fees: float, exit_fees: float, reported: float | None = None,
) -> tuple[float, str]:
    """Reconcile a reported gross, exit-net or fully net PnL against fill arithmetic."""
    if not reported:
        return price_pnl + entry_fees + exit_fees, "computed_net_with_fees"
    adjustment = min(
        (0.0, exit_fees, entry_fees, entry_fees + exit_fees),
        key=lambda amount: abs(reported - (price_pnl + amount)),
    )
    return reported + entry_fees + exit_fees - adjustment, "exchange_reported"


class VSTUnavailable(RuntimeError):
    """A transport failure or malformed response with no execution guarantee."""


class _EntryWindowExpired(RuntimeError):
    """This attempt did not reach the HTTP transport."""


class VSTRejected(RuntimeError):
    def __init__(self, code: int) -> None:
        super().__init__(f"BingX VST API code {code}")
        self.code = code


def _is_transient_vst_error(exc: BaseException) -> bool:
    return isinstance(exc, VSTUnavailable) or (
        isinstance(exc, VSTRejected) and exc.code in TRANSIENT_VST_CODES
    )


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

    async def request(self, method, path, params=None, *, signed=True, not_after_ms: int | None = None):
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
            if not_after_ms is not None and now_ms() >= not_after_ms:
                raise _EntryWindowExpired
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

    def cached_contract_available(self, symbol: str) -> bool | None:
        if not self._contracts or now_ms() - self._contracts_at >= 3_600_000:
            return None
        return resolve_contract(symbol, self._contracts) is not None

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
        data = None
        for attempt in range(len(TRANSIENT_RETRY_BACKOFFS_S) + 1):
            try:
                data = await self.request("GET", ORDER, params)
                break
            except VSTRejected as exc:
                if exc.code == 109421:
                    return None
                if exc.code in TRANSIENT_VST_CODES and attempt < len(TRANSIENT_RETRY_BACKOFFS_S):
                    await asyncio.sleep(TRANSIENT_RETRY_BACKOFFS_S[attempt])
                    continue
                raise
            except VSTUnavailable:
                if attempt < len(TRANSIENT_RETRY_BACKOFFS_S):
                    await asyncio.sleep(TRANSIENT_RETRY_BACKOFFS_S[attempt])
                    continue
                raise
        row = (data.get("order") or data) if isinstance(data, dict) else {}
        return row if order_id(row) else None

    @staticmethod
    def _entry_payload(request):
        payload = dict(request)
        cid = payload.get("clientOrderId")
        if not cid:
            raw_key = f"{payload.get('symbol')}:{payload.get('side')}:{payload.get('type')}:{payload.get('quantity')}:{payload.get('price', '')}"
            cid = "eh-det-" + hashlib.sha256(raw_key.encode()).hexdigest()[:26]
            payload["clientOrderId"] = cid
        return payload, cid

    async def place_entry(self, request, *, not_after_ms: int | None = None):
        # Any outcome that might have reached the exchange is resolved by deterministic client ID.
        payload, cid = self._entry_payload(request)
        for attempt in range(len(TRANSIENT_RETRY_BACKOFFS_S) + 1):
            error = None
            try:
                request_kwargs = {} if not_after_ms is None else {"not_after_ms": not_after_ms}
                data = await self.request("POST", ORDER, payload, **request_kwargs)
                row = (data.get("order") or data) if isinstance(data, dict) else {}
                if order_id(row):
                    return row, None
            except _EntryWindowExpired:
                # An earlier attempt may still exist. Leave the intent for reconciliation.
                return None, None
            except (VSTUnavailable, VSTRejected) as exc:
                error = exc
            # 101400 also covers duplicate IDs. Non-transient rejections fail immediately without retry.
            if isinstance(error, VSTRejected) and error.code not in TRANSIENT_VST_CODES | {101400}:
                return None, str(error)
            if attempt < len(TRANSIENT_RETRY_BACKOFFS_S):
                await asyncio.sleep(TRANSIENT_RETRY_BACKOFFS_S[attempt])
            row = await self.lookup(payload["symbol"], client_id=cid)
            if row is not None:
                return row, None
            if isinstance(error, VSTRejected) and error.code == 101400:
                break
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

    async def _fill_history(self, start_ms: int, end_ms: int, orders_by_id: dict[str, dict], fill_floor_ms: int) -> list[dict]:
        data = await self.request("GET", SWAP + "trade/allFillOrders", {
            "startTs": start_ms, "endTs": end_ms, "tradingUnit": "COIN",
        })
        if data is None:
            return []
        rows = records(data, "fills", "fill_orders", "fillOrders", "orders", "list")
        if len(rows) >= 100:
            if end_ms - start_ms >= 1_000:
                start_sec = start_ms // 1_000
                end_sec = end_ms // 1_000
                mid_end = ((start_sec + end_sec) // 2) * 1_000 + 999
                left = await self._fill_history(start_ms, mid_end, orders_by_id, fill_floor_ms)
                right = await self._fill_history(mid_end + 1, end_ms, orders_by_id, fill_floor_ms)
                return left + right
            raise VSTUnavailable(f"allFillOrders reached page limit (>=100) inside indivisible window {start_ms}..{end_ms}")
        seen_hashes: dict[str, int] = {}
        return [
            fill for row in rows
            if (fill := trade_fill(row, orders_by_id, seen_hashes=seen_hashes)) and fill["ts_ms"] >= fill_floor_ms
        ]

    async def reconcile(self, repo, *, fill_floor_ms=0, oldest_intent_ms=None, unmatched_fill_ms=None):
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
        fills_by_id: dict[str, dict] = {}
        # Resume from the last successfully persisted cursor with a 30m overlap (or older unmatched trade) for late fills.
        cursor_back = self._fills_through - 1_800_000
        if unmatched_fill_ms is not None:
            cursor_back = min(cursor_back, unmatched_fill_ms - 300_000)
        begin = max(fill_floor_ms, stamp - 7 * 86_400_000 + 60_000, cursor_back)
        begin = (begin // 1_000) * 1_000
        while begin < stamp:
            end = min(stamp, ((begin + 86_400_000) // 1_000) * 1_000 - 1)
            if end < begin:
                end = stamp
            for fill in await self._fill_history(begin, end, orders_by_id, fill_floor_ms):
                fills_by_id[fill["fill_id"]] = fill
            begin = end + 1
        fills = list(fills_by_id.values())
        positions = [row for row in records(await self.request("GET", POSITIONS), "positions")
                     if decimal(row.get("positionAmt"))]
        observed = now_ms()
        await repo.save_vst_snapshot(observed, positions, open_orders, len(orders), fills)
        self._fills_through = stamp
        return AccountView(positions, open_orders, orders_by_id, dual_side, observed), len(fills)

    async def light_view(self) -> AccountView:
        mode = await self.request("GET", "/openApi/swap/v1/positionSide/dual")
        if not isinstance(mode, dict) or str(mode.get("dualSidePosition")).lower() not in {"true", "false"}:
            raise VSTUnavailable("unknown position mode")
        dual_side = str(mode["dualSidePosition"]).lower() == "true"
        open_orders = records(await self.request("GET", SWAP + "trade/openOrders"), "orders")
        orders_by_id = {oid: row for row in open_orders if (oid := order_id(row)) is not None}
        positions = [row for row in records(await self.request("GET", POSITIONS), "positions")
                     if decimal(row.get("positionAmt"))]
        return AccountView(positions, open_orders, orders_by_id, dual_side, now_ms())

    async def market_price(self, contract):
        data = None
        for attempt in range(len(TRANSIENT_RETRY_BACKOFFS_S) + 1):
            try:
                data = await self.request("GET", SWAP + "quote/premiumIndex",
                                          {"symbol": contract}, signed=False)
                break
            except (VSTUnavailable, VSTRejected) as exc:
                if _is_transient_vst_error(exc) and attempt < len(TRANSIENT_RETRY_BACKOFFS_S):
                    await asyncio.sleep(TRANSIENT_RETRY_BACKOFFS_S[attempt])
                    continue
                raise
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


def leg_client_id(entry_id, label, attempts: int = 1):
    if not entry_id:
        return None
    suffix = f"_{label.lower()}" if attempts <= 1 else f"_{label.lower()}{attempts}"
    return entry_id[:40 - len(suffix)] + suffix


def entry_client_id(signal_id: str) -> str:
    namespace = signal_id.partition(":")[0]
    version = namespace.removeprefix("v")
    if not (namespace.startswith("v") and 1 <= len(version) <= 3 and version.isascii() and version.isdecimal()):
        version = "10"
    prefix = f"eh{version}-"
    return prefix + hashlib.sha256(signal_id.encode()).hexdigest()[:34 - len(prefix)]


def _entry_rejection(
    mark, entry, stop, tp1, tp2, cost, *, sign, mode, min_rr: float = TARGET_NET_R, counter_trend: bool = False,
):
    reference = mark if mode == "next_open" else entry
    risk = sign * (reference - stop)
    if not (min(entry, stop, tp1, tp2) > 0 and risk > 0 and cost is not None and cost >= 0
            and sign * (tp1 - reference) > 0 and sign * (mark - stop) > 0 and sign * (tp1 - mark) > 0):
        return "VST_GEOMETRY_REJECTED"
    if mode == "limit" and beyond_tp1_progress_limit(mark, entry, tp1, sign, ratio=Decimal("0.35")):
        return "VST_TOO_CLOSE_TO_TP1"
    net_risk = risk / reference + cost
    rr_target = tp1 if counter_trend else tp2
    net_reward = sign * (rr_target - reference) / reference - cost
    if net_reward < Decimal(str(min_rr)) * net_risk:
        return "VST_GEOMETRY_REJECTED"
    return None


def _entry_quantity(contract, reference, stop, tp1, tp2, margin, leverage, risk_usdt, *, counter_trend, structure_tf):
    cap_qty = Decimal(str(margin)) * Decimal(str(leverage)) / reference
    risk_budget = Decimal(str(risk_usdt or 0.0))
    if (counter_trend or structure_tf == "15m") and risk_budget > 0:
        risk_budget = risk_budget * Decimal("0.5")
    if risk_budget > 0:
        stop_dist = abs(reference - stop)
        if stop_dist <= 0:
            return None, risk_budget, "VST_GEOMETRY_REJECTED"
        raw_qty = min(risk_budget / stop_dist, cap_qty)
    else:
        raw_qty = cap_qty
    qty = quantize(raw_qty, contract.qty_step)
    min_lot = max(contract.min_qty, contract.qty_step)
    min_px = min(reference, tp1, tp2)
    if qty <= 0 or qty < min_lot or qty * min_px < contract.min_notional:
        return None, risk_budget, "VST_SIZE_BELOW_MINIMUM"
    if not counter_trend:
        half = quantize(qty / 2, contract.qty_step)
        if half <= 0 or half < min_lot or half * min_px < contract.min_notional:
            return None, risk_budget, "VST_SIZE_BELOW_MINIMUM"
    return qty, risk_budget, None


def make_entry(row, contract, dual_side, mark, margin, leverage, *, risk_usdt: float = 0.0):
    scale = symbol_multiplier(contract.symbol) / symbol_multiplier(row["symbol"])
    long = row["direction"] == "LONG"
    sign = 1 if long else -1
    setup = json.loads(row["setup_json"] or "{}")
    mode = setup.get("entry_mode", "limit")
    counter_trend = bool(setup.get("counter_trend"))
    required_rr = min_target_net_r(
        counter_trend=counter_trend,
        setup_kind=setup.get("setup_kind"),
    )
    rounding = ROUND_FLOOR if long else ROUND_CEILING
    entry, stop, tp1, tp2 = (quantize(Decimal(str(row[field])) * scale, contract.price_step, rounding)
                             for field in ("entry_price", "sl_price", "tp1_price", "tp2_price"))
    cost = decimal(row.get("cost_pct"))
    if cost is None:
        return None, "VST_GEOMETRY_REJECTED"
    if reason := _entry_rejection(
        mark, entry, stop, tp1, tp2, cost, sign=sign, mode=mode, min_rr=required_rr, counter_trend=counter_trend,
    ):
        return None, reason
    reference = mark if mode == "next_open" else entry
    qty, risk_budget, size_reason = _entry_quantity(
        contract, reference, stop, tp1, tp2, margin, leverage, risk_usdt,
        counter_trend=counter_trend, structure_tf=setup.get("structure_tf"),
    )
    if size_reason is not None:
        return None, size_reason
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
            "cost_pct": decimal_str(cost), "counter_trend": counter_trend,
            "min_target_r": required_rr, "initial_sl": decimal_str(stop), "legs": {}}, None


def _compatible_protection(candidate, row, request, side, kind, price, entry_id) -> bool:
    if (order_id(candidate) == entry_id or candidate.get("symbol") != row["exchange_symbol"]
            or candidate.get("positionSide") != request["positionSide"]
            or candidate.get("side") != side
            or str(candidate.get("type") or "").upper() != kind
            or decimal(candidate.get("stopPrice")) != price):
        return False
    parent = identifier(candidate, "parentOrderId", "parentOrderID", "sourceOrderId", "linkOrderId")
    return not parent or parent == entry_id


def _price_event(kind, stamp, *, track="", price=None, qty=None, reason=None, details=None):
    return {"kind": kind, "track": track, "event_ts_ms": stamp, "price": price, "qty": qty,
            "reason": reason, "details": details}


class BingXVSTAdapter:
    def __init__(
        self, client, repository, settings, status, *,
        signal_data_complete, observed_entry_touch=None, closed_candles=None,
    ):
        self.signal_data_complete = signal_data_complete
        self.observed_entry_touch = observed_entry_touch
        self.closed_candles = closed_candles
        self.client = client
        self.repo = repository
        self.settings = settings
        self.status = status
        self._fill_floor_ms = None
        self._last_view: AccountView | None = None

    async def step(self, watermark_ms):
        if self.settings.vst_mode != "active":
            self.status["submission_enabled"] = False
            return
        if self._fill_floor_ms is None:
            self._fill_floor_ms = await self.repo.vst_fill_floor()
        issues = []
        contracts = None
        if not self.settings.bingx_vst_readonly_only:
            candidates = await self.repo.vst_candidates(watermark_ms)
            if candidates:
                try:
                    contracts = await self.client.contracts()
                except (VSTRejected, VSTUnavailable) as exc:
                    issues.append({"symbol": None, "code": str(exc)})
                if contracts is not None:
                    submit_view = self._last_view
                    if submit_view is None or now_ms() - submit_view.observed_ms > 60_000:
                        submit_view = await self.client.light_view()
                        self._last_view = submit_view
                    active_before = await self.repo.active_vst_trades()
                    active_by_symbol: dict[str, list[dict]] = defaultdict(list)
                    for item in active_before:
                        active_by_symbol[item["exchange_symbol"]].append(item)
                    busy = {item["exchange_symbol"] for item in active_before}
                    busy.update(item.get("symbol") for item in submit_view.open_orders + submit_view.positions if item.get("symbol"))
                    for row in candidates:
                        try:
                            await self._submit_candidate(row, submit_view, contracts, busy, active_by_symbol)
                        except (VSTRejected, VSTUnavailable) as exc:
                            issues.append({"symbol": row["symbol"], "code": str(exc)})
        active = await self.repo.active_vst_trades()
        oldest = min((int(json.loads(row["execution_json"]).get("submit_started_ms") or row["formed_at_ms"])
                      for row in active), default=None)
        unmatched = min(
            (int(row["entered_at_ms"] or json.loads(row["execution_json"]).get("submit_started_ms") or row["formed_at_ms"])
             for row in active
             if row["state"] in {"EXIT_CLEANUP", "VERIFY_EXIT"} and row.get("realized_pnl_usdt") is None),
            default=None,
        )
        view, fills_count = await self.client.reconcile(
            self.repo, fill_floor_ms=self._fill_floor_ms, oldest_intent_ms=oldest, unmatched_fill_ms=unmatched,
        )
        self._last_view = view
        self.status.update(authenticated=True, last_reconcile_ms=view.observed_ms,
                           open_positions=len(view.positions), open_orders=len(view.open_orders),
                           last_sync_ms=view.observed_ms, open_positions_count=len(view.positions),
                           open_orders_count=len(view.open_orders),
                           last_fill_batch_count=fills_count, last_error=None)
        if self.status.get("open_positions_at_start") is None:
            self.status["open_positions_at_start"] = len(view.positions)
        if contracts is None:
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
        if not self.settings.bingx_vst_readonly_only:
            active_symbols = {row["exchange_symbol"] for row in active}
            for pos in view.positions:
                pos_sym = pos.get("symbol")
                qty = abs(decimal(pos.get("positionAmt")))
                if not pos_sym or qty <= 0 or pos_sym in active_symbols:
                    continue
                has_protection = any(
                    o.get("symbol") == pos_sym
                    and str(o.get("type") or "").upper() in {
                        "STOP_MARKET", "STOP", "TAKE_PROFIT_MARKET", "TAKE_PROFIT",
                    }
                    for o in view.open_orders
                )
                if has_protection:
                    continue
                code = "VST_ORPHAN_UNPROTECTED_POSITION"
                if not any(
                    issue.get("symbol") == pos_sym and issue.get("code") == code
                    for issue in self.status.get("trade_issues", ())
                ):
                    logger.warning("%s: symbol=%s; position not managed by EdgeHunter", code, pos_sym)
                issues.append({"symbol": pos_sym, "code": code})
        self.status["trade_issues"] = issues
        self.status["submission_enabled"] = contracts is not None and not self.settings.bingx_vst_readonly_only

    async def _skip_candidate(self, row, stamp, reason, contract=None, *, mark=None, details=None):
        symbol = contract.symbol if contract else row["symbol"].removesuffix("USDT") + "-USDT"
        await self.repo.skip_vst_trade(
            row["signal_id"], stamp, reason, client_id=entry_client_id(row["signal_id"]),
            symbol=symbol, mark_price=float(mark) if mark is not None else None, details=details,
        )
        logger.info("BingX VST entry skipped: symbol=%s reason=%s", row["symbol"], reason)

    async def _try_replace_junior_limit(self, candidate_row, candidate_tf_rank: int, contract, view, active_by_symbol) -> bool:
        if candidate_tf_rank < 0:
            return False
        if any(p.get("symbol") == contract.symbol and self._position_qty(p) > 0 for p in view.positions):
            return False
        jr_trades = active_by_symbol.get(contract.symbol)
        if not jr_trades:
            return False
        known_ids = {jr.get("entry_order_id") for jr in jr_trades if jr.get("entry_order_id")}
        known_cids = {jr.get("client_order_id") for jr in jr_trades if jr.get("client_order_id")}
        for oo in view.open_orders:
            if oo.get("symbol") != contract.symbol:
                continue
            if order_id(oo) not in known_ids and identifier(oo, "clientOrderId", "clientOrderID") not in known_cids:
                return False
        for jr in jr_trades:
            if (jr.get("filled_qty") or 0) > 0 or jr.get("position_status") == "OPEN" or jr.get("entered_at_ms") is not None:
                return False
            jr_setup = json.loads(jr.get("setup_json") or "{}")
            jr_exec = json.loads(jr.get("execution_json") or "{}")
            jr_rank = TF_RANK.get(jr_setup.get("structure_tf"), 999)
            if jr_rank >= candidate_tf_rank:
                return False
            if jr_exec.get("request", {}).get("type") != "LIMIT" or jr_setup.get("entry_mode", "limit") != "limit":
                return False
            if jr_exec.get("legs"):
                return False

        for jr in jr_trades:
            oid = jr.get("entry_order_id")
            cid = jr.get("client_order_id")
            jr_exec = json.loads(jr.get("execution_json") or "{}")
            existing = (view.orders.get(oid) if oid else None) or (view.match_entry(cid) if cid else None)
            if existing is None and (oid or cid):
                try:
                    existing = await self.client.lookup(contract.symbol, oid=oid, client_id=cid)
                except (VSTUnavailable, VSTRejected):
                    return False
            if existing is not None:
                if (numeric(existing.get("executedQty")) or 0) > 0 or order_status(existing) == "FILLED":
                    return False
                target_oid = order_id(existing) or oid
                if order_status(existing) in ORDER_ACTIVE:
                    confirmed, after = await self._cancel_order_confirmed(contract.symbol, target_oid, client_id=cid)
                    if not confirmed or after is None:
                        return False
                else:
                    after = existing
                    if order_status(after) not in {"CANCELLED", "EXPIRED", "FAILED", "REJECTED"}:
                        return False
                if (numeric(after.get("executedQty")) or 0) > 0:
                    return False
                aid = order_id(after) or target_oid
                if aid and await self.repo.vst_fills_for_orders((aid,)):
                    return False
                final_status = order_status(after) or "CANCELLED"
                closed_ts = int(after.get("updateTime") or now_ms())
                if aid:
                    view.orders[aid] = after
                    view.open_orders[:] = [o for o in view.open_orders if order_id(o) != aid]
            else:
                if jr_exec.get("entry_attempts", 0) > 0:
                    return False
                aid = oid
                final_status = "CANCELLED"
                closed_ts = now_ms()
            try:
                fresh_positions = [
                    r for r in records(await self.client.request("GET", POSITIONS), "positions")
                    if decimal(r.get("positionAmt"))
                ]
            except (VSTUnavailable, VSTRejected):
                return False
            if any(p.get("symbol") == contract.symbol and self._position_qty(p) > 0 for p in fresh_positions):
                return False
            events = (
                _price_event("ORDER_CANCELLED", closed_ts, reason="VST_REPLACED_BY_SENIOR_TF"),
                _price_event("NO_FILL_CLOSED", closed_ts, reason="VST_REPLACED_BY_SENIOR_TF"),
            )
            await self.repo.save_vst_trade(
                jr["signal_id"], now_ms(),
                {
                    "entry_order_id": aid,
                    "entry_order_status": final_status,
                    "state": "NO_FILL_CLOSED",
                    "closed_at_ms": closed_ts,
                    "reason": "VST_REPLACED_BY_SENIOR_TF",
                },
                events,
                (aid,) if aid else (),
            )
            logger.info(
                "BingX VST junior limit replaced by senior TF: symbol=%s junior=%s senior=%s",
                contract.symbol, jr["signal_id"], candidate_row["signal_id"],
            )
        active_by_symbol.pop(contract.symbol, None)
        return True

    async def _submit_candidate(self, row, view, contracts, busy, active_by_symbol=None):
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
        mark = await self.client.market_price(contract.symbol)
        execution, reason = make_entry(
            row, contract, view.dual_side, mark,
            self.settings.bingx_vst_order_margin_usdt, self.settings.bingx_vst_leverage,
            risk_usdt=getattr(self.settings, "bingx_vst_risk_usdt", 0.0),
        )
        if execution is None:
            await self._skip_candidate(row, stamp, reason, contract, mark=mark)
            return
        max_same_side = int(getattr(self.settings, "bingx_vst_max_same_side", 4) or 0)
        same_side_count = 0
        same_side_on_symbol = 0
        if max_same_side > 0 and active_by_symbol is not None:
            for sym_key, sym_trades in active_by_symbol.items():
                for item in sym_trades:
                    if item.get("direction") != row["direction"]:
                        continue
                    if item.get("state") in {"CLOSED", "NO_FILL_CLOSED", "REJECTED", "EXIT_CLEANUP"}:
                        continue
                    same_side_count += 1
                    if sym_key == contract.symbol:
                        same_side_on_symbol += 1
        if contract.symbol in busy:
            if max_same_side > 0 and same_side_on_symbol == 0 and same_side_count >= max_same_side:
                await self._skip_candidate(row, stamp, "VST_MAX_SAME_SIDE_LIMIT", contract, mark=mark)
                return
            cand_rank = TF_RANK.get(setup.get("structure_tf"), -1)
            replaced = (
                active_by_symbol is not None
                and await self._try_replace_junior_limit(row, cand_rank, contract, view, active_by_symbol)
            )
            if not replaced:
                position = next((p for p in view.positions if p.get("symbol") == contract.symbol), None)
                order = next((o for o in view.open_orders if o.get("symbol") == contract.symbol), None)
                local = next(iter((active_by_symbol or {}).get(contract.symbol, ())), {})
                if position is not None:
                    blocker = {"type": "position", "id": identifier(position, "positionId"),
                               "size": float(self._position_qty(position))}
                elif order is not None:
                    blocker = {"type": "order", "id": order_id(order), "size": numeric(order.get("origQty"))}
                else:
                    blocker = {"type": "order", "id": local.get("entry_order_id") or local.get("client_order_id"),
                               "size": local.get("filled_qty")}
                await self._skip_candidate(row, stamp, "VST_SYMBOL_BUSY", contract, mark=mark,
                                           details={"blocker": blocker})
                return
            busy.discard(contract.symbol)
        elif max_same_side > 0 and same_side_count >= max_same_side:
            await self._skip_candidate(row, stamp, "VST_MAX_SAME_SIDE_LIMIT", contract, mark=mark)
            return
        request = execution["request"]
        result = None
        for attempt in range(len(TRANSIENT_RETRY_BACKOFFS_S) + 1):
            try:
                result = await self.client.request("POST", SWAP + "trade/leverage", {
                    "symbol": contract.symbol, "side": request["positionSide"], "leverage": execution["leverage"],
                })
                break
            except (VSTUnavailable, VSTRejected) as exc:
                if _is_transient_vst_error(exc):
                    if attempt < len(TRANSIENT_RETRY_BACKOFFS_S):
                        await asyncio.sleep(TRANSIENT_RETRY_BACKOFFS_S[attempt])
                        continue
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
        if active_by_symbol is not None:
            active_by_symbol[contract.symbol] = [{
                "signal_id": row["signal_id"], "exchange_symbol": contract.symbol,
                "direction": row["direction"], "state": "SUBMITTING",
                "client_order_id": request["clientOrderId"], "entry_order_id": None,
                "filled_qty": 0.0, "position_status": "FLAT", "entered_at_ms": None,
                "setup_json": row["setup_json"], "execution_json": json.dumps(execution),
            }]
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
            order, reason = await self.client.place_entry(request, not_after_ms=execution["entry_expires_ms"])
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
            if not _compatible_protection(candidate, row, request, wanted_side, kind, price, entry_id):
                continue
            if label == "SL" or (timestamp(candidate, 0) >= cutoff - 2_000
                    and ("qty" not in leg or decimal(candidate.get("origQty")) == Decimal(leg["qty"]))):
                compatible.append(candidate)
        active = [candidate for candidate in compatible if order_status(candidate) in ORDER_ACTIVE]
        return (active[0] if active else None), False

    @staticmethod
    def _protective_order_request(row, execution, label, qty, position, client_id):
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
        return request

    async def _submit_leg(self, row, execution, label, quantity, position, *, resize: bool = False):
        stamp = now_ms()
        legs = execution["legs"]
        qty = decimal_str(quantity)
        previous = legs.get(label, {})
        seq = previous.get("seq", previous.get("attempts", 0)) + 1
        attempts = 1 if (resize or previous.get("needs_replace")) else previous.get("attempts", 0) + 1
        client_id = leg_client_id(execution["request"]["clientOrderId"], label, seq)
        prior_ids = list(dict.fromkeys([
            *previous.get("prior_ids", ()),
            *([previous["order_id"]] if previous.get("order_id") else []),
        ]))
        legs[label] = {"attempted_at_ms": stamp, "qty": qty, "client_id": client_id,
                       "attempts": attempts, "seq": seq,
                       "prior_ids": prior_ids,
                       **({"pending_cancel_ids": list(dict.fromkeys(previous["pending_cancel_ids"]))}
                          if previous.get("pending_cancel_ids") else {})}
        await self.repo.save_vst_trade(row["signal_id"], stamp, {"execution_json": execution})
        request = self._protective_order_request(row, execution, label, qty, position, client_id)
        placed = False
        try:
            data = await self.client.request("POST", ORDER, request)
        except VSTRejected as exc:
            legs[label]["error"] = str(exc)
            legs[label]["rejected"] = exc.code not in TRANSIENT_VST_CODES | {101400}
        except VSTUnavailable as exc:
            legs[label]["error"] = str(exc)
        else:
            order = (data.get("order") or data) if isinstance(data, dict) else {}
            if oid := order_id(order):
                legs[label]["order_id"] = oid
                placed = True
        await self.repo.save_vst_trade(row["signal_id"], now_ms(), {"execution_json": execution})
        return placed

    async def _cancel_owned(self, symbol, oid):
        try:
            await self.client.request("DELETE", ORDER, {"symbol": symbol, "orderId": oid})
        except (VSTUnavailable, VSTRejected):
            # Observe the order again on the next reconciliation.
            return

    async def _cancel_order_confirmed(self, symbol: str, oid: str | None, *, client_id: str | None = None) -> tuple[bool, dict | None]:
        params = {"symbol": symbol}
        if oid:
            params["orderId"] = oid
        elif client_id:
            params["clientOrderId"] = client_id
        else:
            return False, None
        try:
            await self.client.request("DELETE", ORDER, params)
        except (VSTUnavailable, VSTRejected):
            pass
        try:
            after = await self.client.lookup(symbol, oid=oid, client_id=client_id)
        except (VSTUnavailable, VSTRejected):
            return False, None
        if after is None:
            return (oid is None), None
        return (order_status(after) in {"CANCELLED", "EXPIRED", "FAILED", "REJECTED"}), after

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
            if (row["entry_order_id"] and row["filled_qty"]
                    and row["entry_order_status"] in ORDER_ACTIVE | ORDER_TERMINAL | {"PARTIALLY_FILLED"}):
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
        saved_entry_status = (
            "PARTIALLY_FILLED"
            if status in ORDER_TERMINAL - {"FILLED"} and (executed > 0 or position_qty > 0)
            else status
        )
        updates = {"entry_order_id": eid, "entry_order_status": saved_entry_status, "filled_qty": executed}
        if row["state"] in {"SUBMITTING", "VERIFY"} and status in ORDER_ACTIVE:
            events.append(_price_event("ORDER_OPEN", timestamp(entry, stamp), price=numeric(entry.get("price"))))
        if average and average > 0 and executed > 0:
            reference = numeric(execution.get("reference_price") or execution["request"].get("price"))
            sign = 1 if row["direction"] == "LONG" else -1
            slippage = sign * (average / reference - 1) * 10_000 if reference else None
            updates.update(vst_fill_px=average, entered_at_ms=entered_ms, vst_slippage_bps=slippage)
            if status in ORDER_TERMINAL and row["entry_order_status"] not in {status, "PARTIALLY_FILLED"}:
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
            cancellation = execution.get("entry_cancellation")
            if status in {"CANCELLED", "EXPIRED"}:
                cancellation = {
                    **(cancellation or {"cancel_reason": "exchange_cancelled" if status == "CANCELLED" else "expired",
                                        "mark_price": None, "threshold_price": None}),
                    "exchange_status": status,
                }
                execution["entry_cancellation"] = cancellation
            events.append(_price_event(kind, closed, reason=reason, details=cancellation))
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
            tp1_only = execution.get("counter_trend") or execution["targets"]["TP1"] == execution["targets"]["TP2"]
            tp_labels = ("TP1",) if tp1_only else ("TP1", "TP2")
            for label in tp_labels:
                price = Decimal(execution["targets"][label])
                if sign * (mark - price) >= 0:
                    events.append(_price_event("TP_TOUCHED", stamp, track=label, price=float(price)))
        exit_fills_by_id: dict[str, dict] = {}
        exit_roles = {}
        for label, ids in ids_by_leg.items():
            leg_fills_by_id: dict[str, dict] = {}
            for oid in dict.fromkeys(ids):
                for fill in fills_by_order[oid]:
                    leg_fills_by_id.setdefault(fill["fill_id"], fill)
            leg_fills = list(leg_fills_by_id.values())
            for fill in leg_fills:
                exit_fills_by_id.setdefault(fill["fill_id"], fill)
                exit_roles.setdefault(fill["fill_id"], set()).add(label)
            child = matched.get(label)
            if not label.startswith("TP") or child is None or order_status(child) != "FILLED":
                continue
            is_trap_be = bool(execution.get("trap_be_armed")) and label == "TP2"
            tp_track = "TRAP_BE" if is_trap_be else label
            tp_reason = "TRAP_BE_EXIT" if is_trap_be else None
            if not leg_fills:
                price, qty = numeric(child.get("avgPrice")), numeric(child.get("executedQty"))
                if price and qty:
                    events.append(_price_event("TP_FILLED", int(child.get("updateTime") or stamp),
                                               track=tp_track, price=price, qty=qty, reason=tp_reason))
            else:
                aggregate_qty = sum(fill["quantity"] for fill in leg_fills)
                fill_px = sum(fill["price"] * fill["quantity"] for fill in leg_fills) / aggregate_qty
                events.append(_price_event("TP_FILLED", max(fill["fill_ts_ms"] for fill in leg_fills),
                                           track=tp_track, price=fill_px, qty=aggregate_qty, reason=tp_reason))

        exit_fills = list(exit_fills_by_id.values())
        exited_qty = sum(fill["quantity"] for fill in exit_fills)
        fill_pnls: dict[str, float] = {}
        if average and average > 0 and exit_fills:
            sign_pnl = 1 if row["direction"] == "LONG" else -1
            avg_dec = Decimal(str(average))
            for fill in exit_fills:
                gross_estimate = json.loads(fill["raw_json"]).get("edgehunter_pnl_gross")
                if gross_estimate is not None:
                    fill["realized_pnl_usdt"] = gross_estimate
                elif not fill["realized_pnl_usdt"] and fill.get("price") and fill.get("quantity"):
                    calc_pnl = float(sign_pnl * (Decimal(str(fill["price"])) - avg_dec) * Decimal(str(fill["quantity"])))
                    fill["realized_pnl_usdt"] = calc_pnl
                    fill_pnls[fill["fill_id"]] = calc_pnl
        all_fills_by_id = {fill["fill_id"]: fill for fill in entry_fills + exit_fills}
        paid_fees = [fill["fee_usdt"] for fill in all_fills_by_id.values() if fill["fee_usdt"] is not None]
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
            reason = "VST_EXIT_EXECUTED" if fully_matched else (row.get("reason") or "VST_POSITION_FLAT_UNATTRIBUTED")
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
            realized = row.get("realized_pnl_usdt")
            entry_fully_matched = abs(entry_fill_qty - executed) <= max(1e-12, executed * 1e-8)
            sign_dir = 1 if row["direction"] == "LONG" else -1
            if fully_matched and entry_fully_matched and len(paid_fees) == len(entry_fills) + len(exit_fills):
                entry_average = sum(f["price"] * f["quantity"] for f in entry_fills) / entry_fill_qty
                gross = sign_dir * sum((f["price"] - entry_average) * f["quantity"] for f in exit_fills)
                reported = [numeric(json.loads(f["raw_json"]).get("realizedPnl")) for f in exit_fills]
                realized, execution["pnl_source"] = closed_position_pnl(
                    gross, sum(f["fee_usdt"] for f in entry_fills),
                    sum(f["fee_usdt"] for f in exit_fills),
                    sum(value for value in reported if value) if all(reported) else None,
                )
            elif not execution.get("pnl_source") and average and average > 0:
                # Fallback calculation from avgPrice / executedQty of entry and closing orders (+ available fills/fees)
                exit_qty_total = 0.0
                exit_notional_total = 0.0
                extra_fees = 0.0
                exit_fee_complete = True
                latest_ord_ts = 0
                latest_ord_role: str | None = None
                latest_ord_px: float | None = None
                latest_ord_id: str | None = None
                seen_exit_oids: set[str] = set()
                for leg_label, ids in ids_by_leg.items():
                    for oid in ids:
                        if not oid or oid in seen_exit_oids:
                            continue
                        seen_exit_oids.add(oid)
                        ord_obj = view.orders.get(oid)
                        if ord_obj is None:
                            try:
                                ord_obj = await self.client.lookup(symbol, oid=oid)
                            except (VSTUnavailable, VSTRejected):
                                ord_obj = None
                            if ord_obj is not None:
                                view.orders[oid] = ord_obj
                        oid_fills = fills_by_order[oid]
                        f_qty = sum(f["quantity"] for f in oid_fills)
                        f_notional = sum(f["price"] * f["quantity"] for f in oid_fills)
                        o_qty = (numeric(ord_obj.get("executedQty")) or 0.0) if ord_obj else 0.0
                        o_px = (numeric(ord_obj.get("avgPrice")) or 0.0) if ord_obj else 0.0
                        if f_qty > 0 and (o_qty <= 0 or abs(f_qty - o_qty) <= max(1e-9, o_qty * 1e-4)):
                            exit_qty_total += f_qty
                            exit_notional_total += f_notional
                        elif o_qty > 0 and o_px > 0:
                            exit_qty_total += o_qty
                            exit_notional_total += o_px * o_qty
                        if f_qty > 0 or o_qty > 0:
                            fill_fees_cover_order = (
                                f_qty > 0
                                and (o_qty <= 0 or abs(f_qty - o_qty) <= max(1e-9, o_qty * 1e-4))
                                and all(f["fee_usdt"] is not None for f in oid_fills)
                            )
                            if not fill_fees_cover_order:
                                o_fee = numeric((ord_obj or {}).get("commission", (ord_obj or {}).get("fee")))
                                if o_fee is None:
                                    exit_fee_complete = False
                                else:
                                    extra_fees += -abs(o_fee) - sum(f["fee_usdt"] or 0.0 for f in oid_fills)
                        if ord_obj and (o_qty > 0 or f_qty > 0):
                            ord_ts = int(ord_obj.get("updateTime") or stamp_closed)
                            if ord_ts >= latest_ord_ts:
                                latest_ord_ts = ord_ts
                                latest_ord_role = leg_label
                                latest_ord_px = o_px or (f_notional / f_qty if f_qty > 0 else None)
                                latest_ord_id = oid
                entry_px_eff = (
                    sum(f["price"] * f["quantity"] for f in entry_fills) / entry_fill_qty
                    if entry_fully_matched and entry_fill_qty > 0 else average
                )
                entry_fee = sum(f["fee_usdt"] or 0.0 for f in entry_fills)
                entry_fee_complete = entry_fully_matched and all(f["fee_usdt"] is not None for f in entry_fills)
                if not entry_fee_complete:
                    e_fee = numeric(entry.get("commission", entry.get("fee")))
                    if e_fee is not None:
                        entry_fee = -abs(e_fee)
                        entry_fee_complete = True
                exit_orders_matched = exit_qty_total > 0 and abs(exit_qty_total - executed) <= max(1e-9, executed * 1e-3)
                if exit_orders_matched and entry_fee_complete and exit_fee_complete:
                    exit_fee = sum(f["fee_usdt"] or 0.0 for f in exit_fills) + extra_fees
                    updates["vst_fee_usdt"] = entry_fee + exit_fee
                    realized, execution["pnl_source"] = closed_position_pnl(
                        sign_dir * (exit_notional_total - entry_px_eff * exit_qty_total), entry_fee, exit_fee,
                    )
                    if exit_role is None and latest_ord_role:
                        exit_role = latest_ord_role
                        if reason == "VST_POSITION_FLAT_UNATTRIBUTED":
                            if exit_role in {"SL", "TP1", "TP2"}:
                                reason = f"VST_EXIT_{exit_role}"
                            elif exit_role == "MARKET_EXIT":
                                reason = {"TIME_STOP": "VST_EXIT_TIME_STOP",
                                          "VST_STOP_CROSSED": "VST_STOP_CROSSED",
                                          "VST_STOP_NOT_CONFIRMED": "VST_STOP_NOT_CONFIRMED"}.get(
                                              (market_exit or {}).get("reason"), "VST_EXIT_EXECUTED",
                                          )
            updates.update(state="EXIT_CLEANUP", position_status="CLOSED", closed_at_ms=stamp_closed,
                           reason=reason, realized_pnl_usdt=realized)
            waiting_for_fills = realized is None and stamp < stamp_closed + 3_600_000
            if not waiting_for_fills:
                close_px = (last_fill["price"] if last_fill else None)
                close_oid = (last_fill["matched_order_id"] if last_fill else None)
                close_fid = (last_fill["fill_id"] if last_fill else None)
                if close_px is None and locals().get("latest_ord_px"):
                    close_px = locals()["latest_ord_px"]
                    close_oid = locals().get("latest_ord_id")
                events.append(_price_event("POSITION_CLOSED", stamp_closed,
                                           price=close_px,
                                           qty=executed, reason=reason, details={
                                               "vst_pnl_usdt": realized,
                                               "exit_role": exit_role,
                                               "exit_order_id": close_oid,
                                               "exit_fill_id": close_fid,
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
        await self.repo.save_vst_trade(
            signal_id, stamp, updates, events, order_ids,
            response_ms=entry_response_ms, fill_pnls=fill_pnls or None,
        )
        if updates.get("state") == "CLOSED":
            final_fill_px = (
                updates["vst_fill_px"] if updates.get("vst_fill_px") is not None else (average or row.get("vst_fill_px"))
            )
            final_pnl = updates["realized_pnl_usdt"] if "realized_pnl_usdt" in updates else row.get("realized_pnl_usdt")
            ref_entry = numeric(row.get("entry_price") or row.get("binance_ref_px"))
            sign_slip = 1 if row["direction"] == "LONG" else -1
            final_slip = (
                sign_slip * (final_fill_px / ref_entry - 1) * 10_000
                if final_fill_px and final_fill_px > 0 and ref_entry and ref_entry > 0
                else updates.get("vst_slippage_bps", row.get("vst_slippage_bps"))
            )
            await self.repo.record_vst_execution(
                signal_id,
                order_id=eid or row.get("entry_order_id"),
                fill_px=final_fill_px,
                slippage_bps=final_slip,
                pnl_usdt=final_pnl,
            )
        if self.settings.bingx_vst_readonly_only:
            return None
        if status in ORDER_ACTIVE:
            cancel_reason = "expired" if expired else None
            threshold = None
            if cancel_reason is None and not executed and not position_qty:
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
                            mark, entry_px, tp1_px, sign_act, ratio=Decimal("0.35"),
                        ):
                            cancel_reason = "tp1_35pct_away"
                            threshold = entry_px + (tp1_px - entry_px) * Decimal("0.35")
            if cancel_reason is not None and eid:
                try:
                    response = await self.client.request("DELETE", ORDER, {"symbol": symbol, "orderId": eid})
                except VSTRejected as exc:
                    exchange_status = f"rejected:{exc.code}"
                except VSTUnavailable:
                    exchange_status = "unavailable"
                else:
                    exchange_status = order_status(response) if isinstance(response, dict) else None
                    exchange_status = exchange_status or "accepted"
                execution["entry_cancellation"] = {
                    "cancel_reason": cancel_reason, "mark_price": float(mark) if mark is not None else None,
                    "threshold_price": float(threshold) if threshold is not None else None,
                    "exchange_status": exchange_status,
                }
                await self.repo.save_vst_trade(signal_id, stamp, {"execution_json": execution})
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
        was_stop_live = bool(execution.get("owned_stop_live"))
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
        sl_leg = legs.get("SL")
        if (execution.get("counter_trend") and not execution.get("be_moved")
                and not time_expired and not stop_passed and market_exit is None
                and contract is not None and mark is not None and average and average > 0):
            entry_px = Decimal(str(average))
            orig_sl = Decimal(str(execution.get("initial_sl") or execution["targets"]["SL"]))
            cost_val = decimal(execution.get("cost_pct")) or Decimal(0)
            risk_pct_val = abs(entry_px - orig_sl) / entry_px + cost_val
            one_r_px = entry_px + sign * risk_pct_val * entry_px
            if sign * (mark - one_r_px) >= 0:
                be_rounding = ROUND_CEILING if sign > 0 else ROUND_FLOOR
                be_px = quantize(entry_px + sign * cost_val * entry_px, contract.price_step, be_rounding)
                if be_px > 0 and sign * (mark - be_px) > 0:
                    target_sl_qty = quantize(position_qty, contract.qty_step)
                    if target_sl_qty >= max(contract.min_qty, contract.qty_step):
                        prev_sl_target = execution["targets"]["SL"]
                        old_oid = order_id(active_stop) if active_stop is not None else None
                        execution["targets"]["SL"] = decimal_str(be_px)
                        # Place new BE SL BEFORE cancelling the old SL to avoid any unprotected gap.
                        placed = await self._submit_leg(row, execution, "SL", target_sl_qty, position, resize=True)
                        if placed:
                            execution["be_moved"] = True
                            matched.pop("SL", None)
                            active_stop = None
                            stop_inadequate = False
                            stop_live = True
                            if old_oid:
                                cancelled, _ = await self._cancel_order_confirmed(symbol, old_oid)
                                if not cancelled:
                                    sl_dict = legs.setdefault("SL", {})
                                    sl_dict["pending_cancel_ids"] = list(dict.fromkeys([
                                        *sl_dict.get("pending_cancel_ids", ()), old_oid,
                                    ]))
                            await self.repo.save_vst_trade(signal_id, stamp, {"execution_json": execution})
                        else:
                            execution["targets"]["SL"] = prev_sl_target
                            if old_oid:
                                sl_dict = legs.setdefault("SL", {})
                                sl_dict["order_id"] = old_oid
                                sl_dict["prior_ids"] = [oid for oid in sl_dict.get("prior_ids", ()) if oid != old_oid]
                            await self.repo.save_vst_trade(signal_id, stamp, {"execution_json": execution})
        if isinstance(sl_leg, dict) and sl_leg.get("pending_cancel_ids"):
            remaining_cancels = []
            for stale_oid in dict.fromkeys(sl_leg["pending_cancel_ids"]):
                cancelled, _ = await self._cancel_order_confirmed(symbol, stale_oid)
                if not cancelled:
                    remaining_cancels.append(stale_oid)
            if remaining_cancels != list(sl_leg["pending_cancel_ids"]):
                if remaining_cancels:
                    sl_leg["pending_cancel_ids"] = remaining_cancels
                else:
                    sl_leg.pop("pending_cancel_ids", None)
                await self.repo.save_vst_trade(signal_id, stamp, {"execution_json": execution})
        if not time_expired and not stop_passed and market_exit is None and contract is not None:
            if stop_inadequate and active_stop is not None:
                target_sl_qty = quantize(position_qty, contract.qty_step)
                min_sl_qty = max(contract.min_qty, contract.qty_step)
                leg_qty = decimal((sl_leg or {}).get("qty")) or Decimal(0)
                cur_attempt_ms = (sl_leg or {}).get("attempted_at_ms")
                if target_sl_qty >= min_sl_qty:
                    if leg_qty < target_sl_qty - tolerance:
                        # First time seeing grown partial fill: reset attempted_at_ms so 45s emergency clock starts now
                        sl_dict = legs.setdefault("SL", {})
                        sl_dict["attempted_at_ms"] = stamp
                        sl_dict["qty"] = decimal_str(target_sl_qty)
                        cur_attempt_ms = stamp
                        await self.repo.save_vst_trade(signal_id, stamp, {"execution_json": execution})
                    can_resize_now = (
                        leg_qty < target_sl_qty - tolerance
                        or cur_attempt_ms == stamp
                        or (cur_attempt_ms is not None and 10_000 <= stamp - cur_attempt_ms < 45_000)
                    )
                    if can_resize_now:
                        sl_price = Decimal(execution["targets"]["SL"])
                        old_oid = order_id(active_stop)
                        if mark is None or sign * (mark - sl_price) >= 0:
                            # Place the resized SL BEFORE cancelling the old SL to avoid any unprotected gap.
                            placed = await self._submit_leg(row, execution, "SL", target_sl_qty, position, resize=True)
                            if placed and old_oid:
                                cancelled, _ = await self._cancel_order_confirmed(symbol, old_oid)
                                if not cancelled:
                                    sl_dict = legs.setdefault("SL", {})
                                    sl_dict["pending_cancel_ids"] = list(dict.fromkeys([
                                        *sl_dict.get("pending_cancel_ids", ()), old_oid,
                                    ]))
                                    await self.repo.save_vst_trade(signal_id, stamp, {"execution_json": execution})
                            elif not placed and old_oid:
                                # Keep old SL tracked as live without duplicating it in prior_ids.
                                sl_dict = legs.setdefault("SL", {})
                                sl_dict["order_id"] = old_oid
                                sl_dict["prior_ids"] = [oid for oid in sl_dict.get("prior_ids", ()) if oid != old_oid]
                                await self.repo.save_vst_trade(signal_id, stamp, {"execution_json": execution})
            elif not stop_live and was_stop_live and isinstance(sl_leg, dict):
                # Previously confirmed SL disappeared (e.g. after TP1 fill); attempt immediate replacement before stalling
                old_oid = sl_leg.pop("order_id", None)
                if old_oid:
                    sl_leg["prior_ids"] = [*sl_leg.get("prior_ids", ()), old_oid]
                sl_leg.pop("attempted_at_ms", None)
                sl_leg["needs_replace"] = True
                matched.pop("SL", None)
                await self.repo.save_vst_trade(signal_id, stamp, {"execution_json": execution})
        sl_leg = legs.get("SL")
        sl_attempted_ms = sl_leg.get("attempted_at_ms") if isinstance(sl_leg, dict) else None
        # Never emergency-close with sl=None before the first attempt to place a stop; measure 45s strictly from attempted_at_ms
        stop_stalled = bool(not stop_live and sl_leg is not None and sl_attempted_ms is not None
                            and stamp >= sl_attempted_ms + 45_000)
        if time_expired or (not stop_live and (stop_passed or stop_stalled)):
            if status in ORDER_ACTIVE:
                await self._cancel_owned(symbol, eid)
                return "VST_ENTRY_CANCELLING_FOR_EXIT"
            if self._can_retry_leg(market_exit, matched.get("MARKET_EXIT"), stamp):
                if time_expired:
                    reason = "TIME_STOP"
                else:
                    reason = "VST_STOP_CROSSED" if stop_passed else "VST_STOP_NOT_CONFIRMED"
                await self._close_demo_position(row, execution, position, min(position_qty, qty_remaining), reason)
                return None
            return "VST_EXIT_UNCONFIRMED"
        if contract is None:
            return "VST_CONTRACT_OPEN_RESTRICTED"
        if market_exit is not None:
            return "VST_EXIT_UNCONFIRMED"

        if (self.closed_candles is not None
                and not execution.get("trap_be_armed") and not execution.get("be_moved")
                and not time_expired and not stop_passed and market_exit is None
                and contract is not None and average and average > 0):
            setup_meta = json.loads(row.get("setup_json") or "{}")
            tf_name = setup_meta.get("structure_tf")
            setup_kind = setup_meta.get("setup_kind")
            if tf_name in TIMEFRAME_MS:
                tf_bars = self.closed_candles(row["symbol"], tf_name, stamp)
                if setup_kind == "RANGE":
                    raw_protected = (
                        setup_meta.get("invalidation_low") if sign > 0 else setup_meta.get("invalidation_high")
                    )
                    protected = float(raw_protected) if raw_protected is not None else float(average)
                else:
                    protected = float(average)
                consec_adverse = 0
                trap_triggered = False
                for bar in tf_bars:
                    if bar.ts_ms < entered_ms:
                        continue
                    if sign * (bar.close - protected) < 0:
                        consec_adverse += 1
                        if consec_adverse >= 2:
                            trap_triggered = True
                            break
                    else:
                        consec_adverse = 0
                if trap_triggered:
                    entry_px = Decimal(str(average))
                    be_cost = decimal(execution.get("cost_pct")) or Decimal("0.001")
                    be_rounding = ROUND_CEILING if sign > 0 else ROUND_FLOOR
                    trap_tp_px = quantize(
                        entry_px + sign * be_cost * entry_px, contract.price_step, be_rounding,
                    )
                    if trap_tp_px > 0:
                        all_cancelled = True
                        for tp_label in ("TP1", "TP2"):
                            tp_order = matched.get(tp_label)
                            if tp_order is not None and order_status(tp_order) in ORDER_ACTIVE:
                                cancelled, _ = await self._cancel_order_confirmed(symbol, order_id(tp_order))
                                if not cancelled:
                                    all_cancelled = False
                                    continue
                                matched.pop(tp_label, None)
                            tp_leg = legs.get(tp_label)
                            if isinstance(tp_leg, dict):
                                old_oid = tp_leg.pop("order_id", None)
                                if old_oid:
                                    tp_leg["prior_ids"] = [*tp_leg.get("prior_ids", ()), old_oid]
                                tp_leg.pop("attempted_at_ms", None)
                                tp_leg["needs_replace"] = True
                        if all_cancelled:
                            execution["targets"]["TP1"] = decimal_str(trap_tp_px)
                            execution["targets"]["TP2"] = decimal_str(trap_tp_px)
                            execution["trap_be_armed"] = True
                            trap_event = _price_event(
                                "TRAP_BE_ARMED", stamp, track="TP2", price=float(trap_tp_px), reason="TRAP_BE_ARMED",
                            )
                            await self.repo.save_vst_trade(
                                signal_id, stamp, {"execution_json": execution}, (trap_event,),
                            )
                            logger.info(
                                "BingX VST TRAP_BE_ARMED: symbol=%s signal_id=%s tp=%s sl=%s",
                                row["symbol"], signal_id, decimal_str(trap_tp_px), execution["targets"]["SL"],
                            )
                        else:
                            await self.repo.save_vst_trade(signal_id, stamp, {"execution_json": execution})
        counter_trend = bool(execution.get("counter_trend"))
        trap_be_armed = bool(execution.get("trap_be_armed"))
        if trap_be_armed:
            required_legs = ("SL", "TP2")
        elif counter_trend:
            required_legs = ("SL", "TP1")
        elif execution["targets"]["TP1"] != execution["targets"]["TP2"]:
            required_legs = ("SL", "TP1", "TP2")
        else:
            required_legs = ("SL", "TP2")
        for label in required_legs:
            if (label in unverified and label != "SL") or not self._can_retry_leg(legs.get(label), matched.get(label), stamp):
                continue
            price = Decimal(execution["targets"][label])
            # Attached children can take a moment to appear after a fill.
            if label != "SL" and stamp - entered_ms < 10_000:
                continue
            sign = 1 if row["direction"] == "LONG" else -1
            if mark is None or sign * (mark - price) * (1 if label == "SL" else -1) >= 0:
                amount = position_qty if (label != "TP1" or counter_trend) else position_qty / 2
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
        if not leg or leg.get("needs_replace") or not leg.get("attempted_at_ms"):
            return True
        definite_failure = ((order is not None and order_status(order) in {"CANCELLED", "FAILED", "EXPIRED", "REJECTED"})
                            or leg.get("rejected") or order is not None and order_status(order) == "FILLED"
                            and leg.get("client_id"))
        return bool(definite_failure and leg.get("attempts", 0) < 3
                    and stamp - leg.get("attempted_at_ms", 0) >= 30_000)

    async def _missing_entry_mark_check(self, row, execution, symbol, sid, stamp):
        request = execution["request"]
        mark = await self.client.market_price(symbol)
        mode = "limit" if request["type"] == "LIMIT" else "next_open"
        entry = Decimal(request["price"]) if mode == "limit" else mark
        stop, tp1, tp2 = (Decimal(execution["targets"][label]) for label in ("SL", "TP1", "TP2"))
        cost = decimal(execution.get("cost_pct", 0))
        sign = 1 if row["direction"] == "LONG" else -1
        required_rr = float(execution.get("min_target_r") or TARGET_NET_R)
        if reason := _entry_rejection(
            mark, entry, stop, tp1, tp2, cost, sign=sign, mode=mode,
            min_rr=required_rr, counter_trend=bool(execution.get("counter_trend")),
        ):
            if (execution.get("retry_rejection") or {}).get("reason") != reason:
                execution["retry_rejection"] = {
                    "mark_price": float(mark), "reason": reason, "observed_at_ms": now_ms(),
                }
                await self.repo.save_vst_trade(sid, stamp, {"execution_json": execution})
            return mark, reason
        return mark, None

    async def _reconcile_missing_entry(self, row, execution, view):
        stamp = view.observed_ms
        sid, symbol = row["signal_id"], row["exchange_symbol"]
        conflict = any(item.get("symbol") == symbol for item in view.positions + view.open_orders)
        live = (sid.startswith(f"v{SIGNAL_LOGIC_VERSION}:") and row["signal_state"] in {"PENDING", "IN_TRADE"}
                and stamp < execution["entry_expires_ms"])
        if (live and not conflict and not self.settings.bingx_vst_readonly_only
                and execution["entry_attempts"] < 2 and stamp - execution.get("last_entry_attempt_ms", 0) >= 15_000):
            mark, reason = await self._missing_entry_mark_check(row, execution, symbol, sid, stamp)
            if reason is not None:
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
