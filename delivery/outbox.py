"""Telegram market notifications crossing the process boundary."""

import asyncio
import json
import logging
import time

from delivery.tg_bot import MINUTE_ALERT_TOPIC, TelegramBot, TelegramPermanentError

logger = logging.getLogger(__name__)
CLAIM_TIMEOUT_S = 300


class TelegramOutbox(TelegramBot):
    """Expose topic configuration and persist sends on the engine side."""

    async def send(self, text, *, topic, reply_to=None, parse_mode="HTML",
                   phase_signal_id=None, rebound_signal_id=None, phase_signal_ids=(), minute_alert_id=None,
                   zone_alert_keys=(), chat_id=None, topic_id=None, urgent: bool = False):
        payload = {"text": text, "topic": topic, "reply_to": reply_to, "parse_mode": parse_mode}
        if urgent:
            payload["_urgent"] = 1
        if zone_alert_keys:
            payload["_zone_alert_keys"] = [list(key) for key in zone_alert_keys]
        if chat_id is not None:
            payload["chat_id"] = chat_id
        if topic_id is not None:
            payload["topic_id"] = topic_id
        outbox_id = await self.repository.enqueue_delivery(
            payload, phase_signal_id=phase_signal_id, rebound_signal_id=rebound_signal_id,
            phase_signal_ids=phase_signal_ids, minute_alert_id=minute_alert_id,
        )
        return {"queued": True, "outbox_id": outbox_id}


async def dispatch_outbox(bot, repo, settings):
    # Delivery owns this queue. A prior process may have sent a claimed message.
    await repo.recover_delivery_claims()
    if hasattr(bot, "verify_routes"):
        routes = await bot.verify_routes()
        logger.info("Telegram outbox routes verified: %s", routes)
    idle_sleep = 0.1
    while True:
        row = await repo.claim_delivery()
        if row is None:
            await asyncio.sleep(idle_sleep)
            idle_sleep = min(0.5, idle_sleep * 2.0)
            continue
        idle_sleep = 0.1
        ttl_ms = None
        try:
            payload = json.loads(row["payload_json"])
            zone_keys = payload.pop("_zone_alert_keys", ())
            if (
                zone_keys and not settings.tg_send_raw_zone_alerts
                or not settings.tg_send_grid_alerts and payload.get("topic") == "Демо / Сервис"
                and payload.get("text", "").startswith(("🛑 Стоп-сигнал Grid ·", "⚠️ Предупреждение Grid ·"))
            ):
                await repo.finish_delivery(row["id"], "telegram_muted")
                continue
            ttl_ms = payload.pop("_transport_ttl_ms", None)
            urgent = bool(payload.pop("_urgent", False))
            age_ms = time.time_ns() // 1_000_000 - row["created_at_ms"]
            if (payload.get("topic") == MINUTE_ALERT_TOPIC and hasattr(bot, "minute_alerts_enabled")
                    and not bot.minute_alerts_enabled() and not payload.get("chat_id")):
                await repo.finish_delivery(row["id"], "ROUTE_UNAVAILABLE")
                continue
            if ttl_ms is not None and age_ms >= ttl_ms:
                await repo.finish_delivery(row["id"], "DISPATCH_SLA_BREACH")
                continue
            if age_ms > 10 * 60_000:
                await repo.finish_delivery(row["id"], "TRANSPORT_EXPIRED")
                continue
            reply_required = payload.pop("_reply_required", False)
            if row["reply_message_id"] is not None:
                payload["reply_to"] = row["reply_message_id"]
            elif reply_required:
                await repo.finish_delivery(row["id"], "ROUTE_UNAVAILABLE")
                continue
            timeout_s = CLAIM_TIMEOUT_S if ttl_ms is None else max(0.05, (ttl_ms - age_ms) / 1000.0)
            deadline_m = time.monotonic() + timeout_s if ttl_ms is not None else None
            send_kwargs = dict(payload)
            if "urgent" not in send_kwargs and urgent:
                send_kwargs["urgent"] = True
            if deadline_m is not None:
                send_kwargs["deadline_monotonic"] = deadline_m
            result = await asyncio.wait_for(bot.send(**send_kwargs), timeout_s)
        except TelegramPermanentError as exc:
            await repo.finish_delivery(row["id"], "FAILED")
            logger.warning("Telegram outbox permanent failure for row %s: %s", row["id"], exc)
        except asyncio.TimeoutError:
            await repo.finish_delivery(row["id"], "AMBIGUOUS")
            logger.warning("Telegram outbox send timed out (result ambiguous) for row %s", row["id"])
        except (Exception, asyncio.CancelledError) as exc:
            await repo.finish_delivery(row["id"], "AMBIGUOUS")
            if isinstance(exc, asyncio.CancelledError):
                raise
            logger.warning("Telegram outbox result ambiguous for row %s: %s", row["id"], type(exc).__name__)
        else:
            message_id = result.get("message_id") if isinstance(result, dict) else None
            await repo.finish_delivery(row["id"], "SENT", ack_ms=time.time_ns() // 1_000_000,
                                       message_id=message_id)
