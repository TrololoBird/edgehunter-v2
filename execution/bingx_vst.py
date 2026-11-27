"""BingX VST-only demo executor. Network access is opt-in and host pinned."""

from __future__ import annotations

import hashlib
import hmac
import time
from dataclasses import dataclass
from decimal import Decimal, ROUND_DOWN
from typing import Any, Optional
from urllib.parse import urlencode, urlparse

import aiohttp

from core.types import SignalPlan
from execution.signal_book import DemoReceipt

VST_BASE_URL = "https://open-api-vst.bingx.com"
ORDER_PATH = "/openApi/swap/v2/trade/order"
TERMINAL_ORDER_STATES = {"CANCELLED", "FILLED", "FAILED", "EXPIRED"}


class VSTCancelError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class ContractSpec:
    symbol: str
    tick_size: Optional[float]
    quantity_step: Optional[float]
    min_quantity: Optional[float]
    min_notional: Optional[float]


class BingXVSTDemoExecutor:
    """No order can be sent to a production host; dry-run never creates a session."""

    def __init__(self, *, base_url: str = VST_BASE_URL, api_key: Optional[str] = None,
                 secret: Optional[str] = None, dry_run: bool = True, notional_usd: float = 100.0,
                 repository: Any = None, timeout_s: float = 10.0) -> None:
        parsed = urlparse(base_url)
        if parsed.scheme != "https" or parsed.netloc.lower() != "open-api-vst.bingx.com" or parsed.path not in ("", "/"):
            raise ValueError("Разрешён только BingX VST host https://open-api-vst.bingx.com")
        if not dry_run and (not api_key or not secret):
            raise ValueError("Для сетевого VST режима нужны API credentials")
        if notional_usd <= 0:
            raise ValueError("notional_usd должен быть положительным")
        self.base_url, self.api_key, self.secret = VST_BASE_URL, api_key, secret
        self.dry_run, self.notional_usd = dry_run, notional_usd
        self.repository, self.timeout_s = repository, timeout_s

    @staticmethod
    def map_symbol(symbol: str) -> str:
        value = symbol.upper().replace("/", "").replace(":USDT", "")
        if not value.endswith("USDT") or len(value) <= 4:
            raise ValueError("Ожидается USDT perpetual, например BTC/USDT:USDT")
        return f"{value[:-4]}-USDT"

    @staticmethod
    def client_order_id(signal_id: str) -> str:
        return "ehv2-" + hashlib.sha256(signal_id.encode("utf-8")).hexdigest()[:32]

    @staticmethod
    def _quantize(value: float, step: Optional[float]) -> str:
        if step is None or step <= 0:
            return format(value, ".12g")
        unit = Decimal(str(step))
        return format((Decimal(str(value)) / unit).to_integral_value(rounding=ROUND_DOWN) * unit, "f")

    @staticmethod
    def slippage_bps(entry_px: float, fill_px: Optional[float]) -> Optional[float]:
        if fill_px is None or entry_px <= 0:
            return None
        return (fill_px - entry_px) / entry_px * 10_000

    def _signed(self, params: dict[str, Any]) -> tuple[str, dict[str, str]]:
        assert self.secret is not None and self.api_key is not None
        fields = {**params, "timestamp": int(time.time() * 1000), "recvWindow": 5000}
        query = urlencode(sorted(fields.items()))
        signature = hmac.new(self.secret.encode(), query.encode(), hashlib.sha256).hexdigest()
        return f"{self.base_url}/openApi/swap/v2/trade/order?{query}&signature={signature}", {
            "X-BX-APIKEY": self.api_key, "X-SOURCE-KEY": "BX-AI-SKILL",
        }

    async def _request(self, method: str, path: str, params: Optional[dict[str, Any]] = None) -> Any:
        assert self.api_key and self.secret
        fields = params or {}
        signed_url, headers = self._signed(fields)
        url = signed_url.replace("/openApi/swap/v2/trade/order", path)
        timeout = aiohttp.ClientTimeout(total=self.timeout_s)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.request(method, url, headers=headers, allow_redirects=False) as response:
                if response.status >= 400:
                    raise RuntimeError(f"BingX VST {method} {path}: HTTP {response.status}")
                payload = await response.json()
        if not isinstance(payload, dict) or payload.get("code") not in (0, "0"):
            code = str(payload.get("code", "")) if isinstance(payload, dict) else ""
            msg = str(payload.get("msg", "")).strip()[:120] if isinstance(payload, dict) else ""
            detail = f" ({msg})" if msg else ""
            raise RuntimeError(f"BingX VST {method} {path}: код {code if code.isdigit() else 'unknown'}{detail}")
        return payload.get("data") or {}

    async def contract_spec(self, symbol: str) -> ContractSpec:
        data = await self._request("GET", "/openApi/swap/v2/quote/contracts", {"symbol": self.map_symbol(symbol)})
        rows = data if isinstance(data, list) else data.get("contracts", data.get("data", []))
        row = next((r for r in rows if r.get("symbol") == self.map_symbol(symbol)), None)
        if row is None:
            raise ValueError("BingX VST не вернул спецификацию контракта")
        pprec = row.get("pricePrecision")
        qprec = row.get("quantityPrecision")
        return ContractSpec(self.map_symbol(symbol), 10 ** -int(pprec) if pprec is not None else None,
                            10 ** -int(qprec) if qprec is not None else None,
                            _optional(row.get("tradeMinQuantity")), _optional(row.get("tradeMinUSDT")))

    async def _ensure_balance(self) -> None:
        payload = await self._request("GET", "/openApi/swap/v3/user/balance")
        balance = _balance(payload)
        if balance is None:
            raise RuntimeError("Не удалось подтвердить виртуальный баланс BingX VST")
        if balance is not None and balance < 20_000:
            amount = str(int(20_000 - balance + 0.999999))
            await self._request("POST", "/openApi/swap/v2/trade/getVst", {"amount": amount, "adjustType": 0})

    async def verify_account(self) -> bool:
        """Perform a signed read-only VST balance check; never places or funds an order."""
        if self.dry_run:
            return False
        payload = await self._request("GET", "/openApi/swap/v3/user/balance")
        return _balance(payload) is not None

    async def execute(self, plan: SignalPlan) -> DemoReceipt:
        if plan.state != "PENDING" or plan.entry is None:
            raise ValueError("VST executor принимает только PENDING с entry")
        symbol = self.map_symbol(plan.symbol)
        client_id = self.client_order_id(plan.signal_id)
        if self.dry_run:
            return DemoReceipt(client_id, True, True, "VST dry-run: сеть не использована")
        if self.repository is None:
            raise RuntimeError("Для сетевого VST требуется журнал заявок")
        spec = await self.contract_spec(plan.symbol)
        quantity = self._quantize(self.notional_usd / plan.entry, spec.quantity_step)
        qty = float(quantity)
        if spec.min_quantity is not None and qty < spec.min_quantity:
            raise ValueError("Размер позиции ниже минимального количества BingX")
        if spec.min_notional is not None and qty * plan.entry < spec.min_notional:
            raise ValueError("Размер позиции ниже минимального notional BingX")
        await self._ensure_balance()
        side = "BUY" if plan.direction.upper() in {"LONG", "BUY"} else "SELL"
        if not await self.repository.reserve_vst_order(plan.signal_id, client_id, symbol):
            return DemoReceipt(client_id, False, False, "Сигнал закрыт или заявка уже зарегистрирована")
        try:
            result = await self._request("POST", ORDER_PATH, {
                "symbol": symbol, "side": side, "positionSide": "LONG" if side == "BUY" else "SHORT",
                "type": "LIMIT", "price": self._quantize(plan.entry, spec.tick_size),
                "quantity": quantity, "timeInForce": "GTC", "clientOrderId": client_id,
            })
        except RuntimeError as exc:
            if "код 109400" in str(exc):
                await self.repository.record_vst_order_response(
                    plan.signal_id, order_id=None, state="FAILED",
                    response={"error": str(exc)}, submission=True,
                )
            raise
        order_id, state = await self.store_order_response(plan.signal_id, result, submission=True)
        order = _order(result)
        fill = _optional(order.get("avgPrice") or order.get("fillPrice"))
        slip = self.slippage_bps(plan.entry, fill)
        return DemoReceipt(client_id, state not in {"FAILED", "CANCELLED", "EXPIRED"}, False,
                           f"BingX VST order state: {state}", order_id, fill, slip, None, qty)

    async def store_order_response(
        self, signal_id: str, response: dict[str, Any], *, submission: bool = False,
    ) -> tuple[Optional[str], str]:
        order = _order(response)
        order_id = str(order.get("orderID") or order.get("orderId") or "") or None
        if submission and order_id is None:
            raise RuntimeError("BingX VST не вернул ID заявки; результат отправки требует сверки")
        status = _order_status(response)
        state = status if status in TERMINAL_ORDER_STATES else "OPEN"
        await self.repository.record_vst_order_response(
            signal_id, order_id=order_id, state=state, response=response, submission=submission,
        )
        return order_id, state

    async def reconcile_order(self, row: dict[str, Any]) -> None:
        if self.dry_run:
            return
        order_id = row["order_id"]
        key, value = ("orderId", order_id) if order_id else ("clientOrderId", row["client_order_id"])
        params = {"symbol": row["exchange_symbol"], key: value}
        try:
            reply = await self._request("GET", ORDER_PATH, params)
        except RuntimeError as exc:
            if "код 109421" in str(exc) and not order_id:
                await self.repository.record_vst_order_response(
                    row["signal_id"], order_id=None, state="FAILED",
                    response={"error": str(exc)}, submission=False,
                )
                return
            raise
        validate_order_identity(row, reply)
        needs_cancel = order_needs_cancel(reply)
        await self.store_order_response(row["signal_id"], reply)
        if not needs_cancel:
            return
        # Read the live lifecycle state again; it may have changed during the request.
        signal = await self.repository.get_signal(row["signal_id"])
        if signal is None or signal["state"] not in {"EXPIRED", "MISSED"}:
            return
        order = _order(reply)
        identified = order.get("orderID") or order.get("orderId")
        if identified:
            params = {"symbol": row["exchange_symbol"], "orderId": str(identified)}
        try:
            reply = await self._request("DELETE", ORDER_PATH, params)
            validate_order_identity({**row, "order_id": params.get("orderId")}, reply)
            _, state = await self.store_order_response(row["signal_id"], reply)
        except Exception as exc:
            raise VSTCancelError(str(exc)) from exc
        if state not in TERMINAL_ORDER_STATES:
            raise VSTCancelError("BingX VST ещё не подтвердил завершение заявки")


def _order(response: dict[str, Any]) -> dict[str, Any]:
    nested = response.get("order")
    return nested if isinstance(nested, dict) else response


def _order_status(response: dict[str, Any]) -> str:
    return str(_order(response).get("status", "")).upper().replace("CANCELED", "CANCELLED")


def validate_order_identity(row: dict[str, Any], response: dict[str, Any]) -> None:
    order = _order(response)
    checks = (
        (row["order_id"], order.get("orderID") or order.get("orderId")),
        (row["client_order_id"], order.get("clientOrderId") or order.get("clientOrderID")),
        (row["exchange_symbol"], order.get("symbol")),
    )
    if any(expected and actual and str(expected).casefold() != str(actual).casefold()
           for expected, actual in checks):
        raise RuntimeError("BingX VST вернул данные другой заявки")


def order_needs_cancel(response: dict[str, Any]) -> bool:
    status = _order_status(response)
    if status in TERMINAL_ORDER_STATES:
        return False
    if status in {"NEW", "PENDING", "PARTIALLYFILLED"}:
        return True
    raise RuntimeError("BingX VST вернул неизвестный статус заявки")


def _optional(value: Any) -> Optional[float]:
    try:
        result = float(value)
        return result if result > 0 else None
    except (TypeError, ValueError):
        return None


def _balance(payload: Any) -> Optional[float]:
    rows = payload if isinstance(payload, list) else payload.get("balance", payload.get("balances")) if isinstance(payload, dict) else None
    if isinstance(rows, dict):
        rows = [rows]
    if isinstance(rows, list):
        for row in rows:
            if row.get("asset") in ("VST", "USDT"):
                return _optional(row.get("balance") or row.get("equity"))
    return _optional(payload.get("balance")) if isinstance(payload, dict) else None
