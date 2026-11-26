"""Manual-bot phase change detection and cooldown-protected Telegram alerts."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Mapping, Optional, Sequence

from screener.symbols import canonical_asset_key

if TYPE_CHECKING:
    from screener.grid_dca import ScreenerMetrics

logger = logging.getLogger(__name__)
ALERT_COOLDOWN_MS = 4 * 60 * 60 * 1000
FUNDING_LIMIT = 0.0005


@dataclass(frozen=True, slots=True)
class WatchlistAlert:
    bot_id: int
    symbol: str
    alert_code: str
    ts_ms: int


def detect_phase_alerts(bot: Mapping[str, Any], metrics: ScreenerMetrics) -> tuple[str, ...]:
    """Return all active phase-change conditions for a bot and fresh snapshot."""
    alerts: list[str] = []
    if metrics.adx is not None and metrics.adx > 30.0:
        alerts.append("ADX_ABOVE_30")
    if metrics.er is not None and metrics.er > 0.50:
        alerts.append("ER_ABOVE_050")
    bot_type = str(bot.get("bot_type", "")).upper()
    if (bot_type == "GRID" and metrics.close is not None
            and bot.get("grid_lower") is not None and bot.get("grid_upper") is not None
            and (metrics.close < float(bot["grid_lower"]) or metrics.close > float(bot["grid_upper"]))):
        alerts.append("GRID_RANGE_EXIT")
    if (metrics.oi_status == "OK" and metrics.oi_change_24h_pct is not None
            and abs(metrics.oi_change_24h_pct) > 20.0):
        alerts.append("OI_CHANGE_ABOVE_20")

    funding_fresh = (
        metrics.bingx_funding_rate is not None and metrics.bingx_funding_as_of_ms is not None
        and 0 <= metrics.as_of_ms - metrics.bingx_funding_as_of_ms <= 8 * 60 * 60 * 1000
    )
    if funding_fresh:
        funding = metrics.bingx_funding_rate
        side = str(bot.get("side", "NEUTRAL")).upper()
        if ((side == "LONG" and funding > FUNDING_LIMIT)
                or (side == "SHORT" and funding < -FUNDING_LIMIT)
                or (side == "NEUTRAL" and abs(funding) > FUNDING_LIMIT)):
            alerts.append("FUNDING_AGAINST_POSITION")
    return tuple(alerts)


async def process_watchlist_cycle(
    repository: Any,
    metrics: Sequence[ScreenerMetrics],
    *,
    now_ms: int,
    telegram_bot: Optional[Any] = None,
    cooldown_ms: int = ALERT_COOLDOWN_MS,
) -> tuple[WatchlistAlert, ...]:
    """Evaluate active manual bots, persist per-code cooldowns, and notify safely."""
    by_asset = {metric.asset_key: metric for metric in metrics}
    try:
        bots = await repository.list_active_manual_bots()
    except Exception:
        logger.exception("Не удалось прочитать screener watchlist")
        return ()

    emitted: list[WatchlistAlert] = []
    for bot in bots:
        bot_id = int(bot["bot_id"])
        symbol = str(bot["symbol"])
        try:
            asset_key = canonical_asset_key(symbol)
            snapshot = by_asset.get(asset_key)
            if snapshot is None:
                continue
            for code in detect_phase_alerts(bot, snapshot):
                accepted = await repository.register_manual_bot_alert(
                    bot_id, code, now_ms=now_ms, cooldown_ms=cooldown_ms,
                )
                if not accepted:
                    continue
                alert = WatchlistAlert(bot_id, symbol, code, now_ms)
                emitted.append(alert)
                if telegram_bot is None:
                    continue
                try:
                    await telegram_bot.send(
                        _alert_text(bot, snapshot, code), topic="Демо / Сервис",
                    )
                except Exception:
                    logger.exception("Не удалось доставить screener watchlist alert %s", code)
                    try:
                        await repository.release_manual_bot_alert(bot_id, code, now_ms=now_ms)
                    except Exception:
                        logger.exception("Не удалось снять cooldown после ошибки Telegram")
        except Exception:
            logger.exception("Ошибка проверки screener watchlist bot_id=%s", bot_id)
    return tuple(emitted)


def _alert_text(bot: Mapping[str, Any], metrics: ScreenerMetrics, code: str) -> str:
    from delivery.tg_bot import TelegramBot

    symbol = TelegramBot.escape(str(bot["symbol"]))
    code_text = TelegramBot.escape(code)
    return (
        f"<b>Grid/DCA: смена фазы</b>\n"
        f"Пара: {symbol}\n"
        f"Тип/сторона: {bot['bot_type']} / {bot['side']}\n"
        f"Причина: <code>{code_text}</code>\n"
        f"ADX: {_display(metrics.adx)} · ER: {_display(metrics.er)} · "
        f"OI 24h: {_display(metrics.oi_change_24h_pct)}% · "
        f"Funding: {_display(metrics.bingx_funding_rate)}"
    )


def _display(value: Optional[float]) -> str:
    return "—" if value is None else f"{value:.4g}"


async def run_periodic(
    cycle: Any,
    stop_event: asyncio.Event,
    *,
    interval_seconds: float,
    lock: Optional[asyncio.Lock] = None,
) -> None:
    """Run a cycle serially until cancelled or the owning app requests stop."""
    if interval_seconds <= 0:
        raise ValueError("interval_seconds должен быть положительным")
    cycle_lock = lock or asyncio.Lock()
    while not stop_event.is_set():
        try:
            async with cycle_lock:
                await cycle()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Ошибка цикла grid_dca_screener")
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_seconds)
        except (TimeoutError, asyncio.TimeoutError):
            continue
