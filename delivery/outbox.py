"""Telegram market notifications crossing the process boundary."""

import aiohttp
import asyncio
import base64
import json
from inspect import signature
import logging
import time

from delivery.tg_bot import MINUTE_ALERT_TOPIC, TelegramBot, TelegramPermanentError, TelegramRetryAfter

from storage.trade_journal import normalize_followup_ids

logger = logging.getLogger(__name__)
CLAIM_TIMEOUT_S = 12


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


def prepare_operation(bot, payload):
    operation = payload.pop("_operation", None)
    payload.pop("_delivery_key", None)
    event_id = None
    if operation == "course_root":
        sender = bot.publish_trade_event
        payload["first"] = True
        payload["outbox_root"] = True
        photo = payload.get("photo")
        payload["photo"] = base64.b64decode(photo, validate=True) if photo else None
        args = (payload.pop("signal_id"), payload.pop("text"))
    elif operation == "photo":
        sender = bot.send_card
        args = (base64.b64decode(payload.pop("photo"), validate=True), payload.pop("text"))
    else:
        sender = bot.send_trade_followup if operation == "followup" else bot.send
        args = ()
        if operation == "macro":
            event_id = payload.pop("event_id")
    signature(sender).bind(*args, **payload)
    return sender, args, event_id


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
        await _dispatch_claim(bot, repo, settings, row)


def _transport_rejection(bot, payload, ttl_ms, age_ms) -> str | None:
    if (payload.get("topic") == MINUTE_ALERT_TOPIC and hasattr(bot, "minute_alerts_enabled")
            and not bot.minute_alerts_enabled() and not payload.get("chat_id")):
        return "ROUTE_UNAVAILABLE"
    if ttl_ms is not None and age_ms >= ttl_ms:
        return "DISPATCH_SLA_BREACH"
    if age_ms > 10 * 60_000:
        return "TRANSPORT_EXPIRED"
    return None


async def _delivery_policy_allows_send(repo, settings, row, payload) -> bool:
    if payload.get("_operation") == "course_root":
        signal = await repo.get_signal(payload["signal_id"])
        if signal is None or signal["tg_root_msg_id"] or signal["state"] not in {"PENDING", "IN_TRADE"}:
            await repo.finish_delivery(row["id"], "SKIPPED_INFO")
            return False
    policy = payload.pop("_delivery_policy", "send")
    if policy not in {"send", "muted"}:
        raise ValueError("Invalid delivery policy")
    if policy == "muted":
        await repo.finish_delivery(row["id"], "telegram_muted")
        return False
    zone_keys = payload.pop("_zone_alert_keys", ())
    if zone_keys and not settings.tg_send_raw_zone_alerts:
        await repo.finish_delivery(row["id"], "telegram_muted")
        return False
    return True


async def _prepare_claim(bot, repo, settings, row):
    payload = json.loads(row["payload_json"])
    if not isinstance(payload, dict):
        raise ValueError("Outbox payload must be an object")
    if not isinstance(payload.get("text"), str):
        raise ValueError("Outbox text must be a string")
    followup_ids = normalize_followup_ids(payload.pop("_followup_ids", None))
    if payload.get("_operation") == "followup" and not followup_ids:
        raise ValueError("Missing follow-up IDs")
    if not await _delivery_policy_allows_send(repo, settings, row, payload):
        return None
    ttl_ms = payload.pop("_transport_ttl_ms", None)
    urgent = bool(payload.pop("_urgent", False))
    age_ms = time.time_ns() // 1_000_000 - row["created_at_ms"]
    if status := _transport_rejection(bot, payload, ttl_ms, age_ms):
        await repo.finish_delivery(row["id"], status)
        return None
    reply_required = payload.pop("_reply_required", False)
    if row["reply_message_id"] is not None:
        payload["reply_to"] = row["reply_message_id"]
    elif reply_required:
        await repo.finish_delivery(row["id"], "ROUTE_UNAVAILABLE")
        return None
    timeout_s = CLAIM_TIMEOUT_S if ttl_ms is None else min(CLAIM_TIMEOUT_S, max(0.05, (ttl_ms - age_ms) / 1000.0))
    deadline_m = time.monotonic() + timeout_s if ttl_ms is not None else None
    send_kwargs = dict(payload)
    if "urgent" not in send_kwargs and urgent:
        send_kwargs["urgent"] = True
    if deadline_m is not None:
        send_kwargs["deadline_monotonic"] = deadline_m
    sender, args, event_id = prepare_operation(bot, send_kwargs)
    return sender, args, event_id, send_kwargs, followup_ids, ttl_ms, timeout_s


async def _dispatch_claim(bot, repo, settings, row) -> None:
    try:
        prepared = await _prepare_claim(bot, repo, settings, row)
    except Exception as exc:
        await repo.finish_delivery(row["id"], "FAILED_PRE_SEND")
        logger.warning("Telegram outbox preparation failed for row %s: %s", row["id"], type(exc).__name__)
        return
    if prepared is None:
        return
    sender, args, event_id, send_kwargs, followup_ids, ttl_ms, timeout_s = prepared
    try:
        result = await asyncio.wait_for(sender(*args, **send_kwargs), timeout_s)
        if event_id is not None:
            await repo.mark_macro_notified(event_id, time.time_ns() // 1_000_000, result["message_id"])
    except TelegramPermanentError as exc:
        await repo.finish_delivery(row["id"], "FAILED")
        logger.warning("Telegram outbox permanent failure for row %s: %s", row["id"], type(exc).__name__)
    except TelegramRetryAfter as exc:
        await _reschedule_claim(repo, row, ttl_ms, exc.seconds)
    except (aiohttp.ClientError, TimeoutError, OSError) as exc:
        attempts = int(row.get("attempts") or 0)
        backoff_s = min(30.0, 2.0 * (2 ** min(attempts, 4)))
        logger.warning(
            "Telegram outbox transient error for row %s (attempt=%d, retry=%.1fs): %s",
            row["id"], attempts, backoff_s, type(exc).__name__,
        )
        await _reschedule_claim(repo, row, ttl_ms, backoff_s)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        await repo.finish_delivery(row["id"], "FAILED")
        logger.warning("Telegram outbox unexpected error for row %s: %s", row["id"], type(exc).__name__)
    else:
        if followup_ids:
            await _finish_followup(repo, row, result)
        else:
            await _finish_message(repo, row, result)


async def _reschedule_claim(repo, row, ttl_ms, retry_seconds) -> None:
    retry_at = time.time_ns() // 1_000_000 + round(retry_seconds * 1000)
    age_limit = min(ttl_ms, 10 * 60_000) if ttl_ms is not None else 10 * 60_000
    if retry_at >= row["created_at_ms"] + age_limit:
        await repo.finish_delivery(row["id"], "DISPATCH_SLA_BREACH" if ttl_ms is not None else "TRANSPORT_EXPIRED")
    else:
        await repo.defer_delivery(row["id"], retry_at)


async def _finish_followup(repo, row, result) -> None:
    retry_at = (time.time_ns() // 1_000_000 + result.retry_after_s * 1000
                if result.retry_after_s is not None else None)
    if result.status == "RETRY" and retry_at is not None:
        if retry_at < row["created_at_ms"] + 10 * 60_000:
            await repo.defer_delivery(row["id"], retry_at)
        else:
            await repo.finish_delivery(row["id"], "TRANSPORT_EXPIRED")
        return
    await repo.finish_delivery(row["id"], result.status, message_id=result.message_id, retry_at_ms=retry_at)


async def _finish_message(repo, row, result) -> None:
    message_id = result.get("message_id") if isinstance(result, dict) else None
    ack_ms = time.time_ns() // 1_000_000
    if isinstance(result, dict) and (route := result.get("_root_route")) is not None:
        await repo.finish_delivery(row["id"], "SENT", ack_ms=ack_ms, message_id=message_id,
                                   root_route=route)
        if details := result.get("_course_details"):
            try:
                await repo.enqueue_delivery(details)
            except Exception as exc:
                logger.error("Telegram root %s acknowledged; details enqueue failed: %s",
                             row["id"], type(exc).__name__)
    else:
        await repo.finish_delivery(row["id"], "SENT", ack_ms=ack_ms, message_id=message_id)
