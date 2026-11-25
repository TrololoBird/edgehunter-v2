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

from v2.core.types import SignalPlan
from v2.execution.signal_book import DemoReceipt

VST_BASE_URL = "https://open-api-vst.bingx.com"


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
                response.raise_for_status()
                payload = await response.json()
        if not isinstance(payload, dict) or payload.get("code", 0) not in (0, "0"):
            raise RuntimeError("BingX VST API отклонил запрос")
        return payload.get("data") or {}

    async def contract_spec(self, symbol: str) -> ContractSpec:
        data = await self._request("GET", "/openApi/swap/v2/quote/contracts", {"symbol": self.map_symbol(symbol)})
        rows = data if isinstance(data, list) else data.get("data", [])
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
        if self.dry_run:
            return DemoReceipt(f"vst-dry-{plan.signal_id[:24]}", True, True, "VST dry-run: сеть не использована")
        spec = await self.contract_spec(plan.symbol)
        quantity = self._quantize(self.notional_usd / plan.entry, spec.quantity_step)
        qty = float(quantity)
        if spec.min_quantity is not None and qty < spec.min_quantity:
            raise ValueError("Размер позиции ниже минимального количества BingX")
        if spec.min_notional is not None and qty * plan.entry < spec.min_notional:
            raise ValueError("Размер позиции ниже минимального notional BingX")
        await self._ensure_balance()
        side = "BUY" if plan.direction.upper() in {"LONG", "BUY"} else "SELL"
        result = await self._request("POST", "/openApi/swap/v2/trade/order", {
            "symbol": symbol, "side": side, "positionSide": "LONG" if side == "BUY" else "SHORT",
            "type": "LIMIT", "price": self._quantize(plan.entry, spec.tick_size),
            "quantity": quantity, "clientOrderID": f"ehv2-{plan.signal_id[:24]}",
        })
        order_id = str(result.get("orderId") or result.get("orderID") or "") or None
        fill = _optional(result.get("avgPrice") or result.get("fillPrice"))
        slip = self.slippage_bps(plan.entry, fill)
        receipt = DemoReceipt(order_id or f"vst-{plan.signal_id[:20]}", True, False, "BingX VST order accepted",
                              order_id, fill, slip, None, qty)
        return receipt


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
