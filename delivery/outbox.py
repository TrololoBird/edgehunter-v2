"""Telegram market notifications crossing the process boundary."""

import asyncio
import base64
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


async def _send_operation(bot, repo, payload):
    operation = payload.pop("_operation", None)
    payload.pop("_delivery_key", None)
    if operation == "course_root":
        signal_id = payload.pop("signal_id")
        photo = payload.pop("photo")
        return await bot.publish_trade_event(
            signal_id, payload["text"], first=True,
            photo=base64.b64decode(photo) if photo else None,
        )
    if operation == "macro":
        event_id = payload.pop("event_id")
        message = await bot.send(**payload)
        await repo.mark_macro_notified(event_id, time.time_ns() // 1_000_000, message["message_id"])
        return message
    if operation == "photo":
        photo = base64.b64decode(payload.pop("photo"))
        return await bot.send_card(photo, payload.pop("text"), **payload)
    if operation == "followup":
        return await bot.send_trade_followup(**payload)
    return await bot.send(**payload)


async def dispatch_outbox(bot, repo, settings, *, recover_claims: bool = True):
    # Delivery owns this queue. A prior process may have sent a claimed message.
    if recover_claims:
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
        followup_ids = ()
        try:
            payload = json.loads(row["payload_json"])
            followup_ids = tuple(payload.pop("_followup_ids", ()))
            if payload.get("_operation") == "course_root":
                signal = await repo.get_signal(payload["signal_id"])
                if signal is None or signal["tg_root_msg_id"] or signal["state"] not in {"PENDING", "IN_TRADE"}:
                    await repo.finish_delivery(row["id"], "SKIPPED_INFO")
                    continue
            title = payload.get("text", "").split("\n", 1)[0]
            if "· пробой 1m" in title or ("Пробой " in title and " отменён" in title):
                await repo.finish_delivery(row["id"], "telegram_muted")
                continue
            zone_keys = payload.pop("_zone_alert_keys", ())
            if zone_keys and not settings.tg_send_raw_zone_alerts:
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
                if followup_ids:
                    await repo.finish_trade_followup(followup_ids, "SKIPPED_AMBIGUOUS")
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
            result = await asyncio.wait_for(_send_operation(bot, repo, send_kwargs), timeout_s)
        except TelegramPermanentError as exc:
            await repo.finish_delivery(row["id"], "FAILED")
            logger.warning("Telegram outbox permanent failure for row %s: %s", row["id"], exc)
        except asyncio.TimeoutError:
            if followup_ids:
                await repo.finish_trade_followup(followup_ids, "AMBIGUOUS_VERIFY")
            await repo.finish_delivery(row["id"], "AMBIGUOUS")
            logger.warning("Telegram outbox send timed out (result ambiguous) for row %s", row["id"])
        except (Exception, asyncio.CancelledError) as exc:
            if followup_ids:
                await repo.finish_trade_followup(followup_ids, "AMBIGUOUS_VERIFY")
            await repo.finish_delivery(row["id"], "AMBIGUOUS")
            if isinstance(exc, asyncio.CancelledError):
                raise
            logger.warning("Telegram outbox result ambiguous for row %s: %s", row["id"], type(exc).__name__)
        else:
            if followup_ids:
                retry_at = (time.time_ns() // 1_000_000 + result.retry_after_s * 1000
                            if result.retry_after_s is not None else None)
                await repo.finish_trade_followup(followup_ids, result.status,
                                                  message_id=result.message_id, retry_at_ms=retry_at)
                await repo.finish_delivery(row["id"], result.status, message_id=result.message_id)
                continue
            message_id = result.get("message_id") if isinstance(result, dict) else None
            await repo.finish_delivery(row["id"], "SENT", ack_ms=time.time_ns() // 1_000_000,
                                       message_id=message_id)
