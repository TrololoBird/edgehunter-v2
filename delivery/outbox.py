"""Telegram market notifications crossing the process boundary."""

import asyncio
import json
import logging
import time

from delivery.tg_bot import TelegramBot

logger = logging.getLogger(__name__)
CLAIM_TIMEOUT_S = 300
SIGNAL_SEND_BUDGET_MS = 10_000


class TelegramOutbox(TelegramBot):
    """Expose topic configuration and persist sends on the engine side."""

    async def send(self, text, *, topic, reply_to=None, parse_mode="HTML",
                   phase_signal_id=None, rebound_signal_id=None, phase_signal_ids=(), minute_alert_id=None,
                   chat_id=None, topic_id=None, expires_at_ms=None):
        payload = {"text": text, "topic": topic, "reply_to": reply_to, "parse_mode": parse_mode}
        if chat_id is not None:
            payload["chat_id"] = chat_id
        if topic_id is not None:
            payload["topic_id"] = topic_id
        outbox_id = await self.repository.enqueue_delivery(
            payload, phase_signal_id=phase_signal_id, rebound_signal_id=rebound_signal_id,
            phase_signal_ids=phase_signal_ids, minute_alert_id=minute_alert_id, expires_at_ms=expires_at_ms,
        )
        return {"queued": True, "outbox_id": outbox_id}


async def dispatch_outbox(bot, repo):
    # Delivery owns this queue. A prior process may have sent a claimed message.
    await repo.recover_delivery_claims()
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(_dispatch_lane(bot, repo, urgent=True))
        tasks.create_task(_dispatch_lane(bot, repo, urgent=False))


async def _dispatch_lane(bot, repo, *, urgent):
    while True:
        row = await repo.claim_delivery(urgent=urgent)
        if row is None:
            await asyncio.sleep(0.2 if urgent else 0.5)
            continue
        deadline = row["expires_at_ms"] if urgent else row["created_at_ms"] + 10 * 60_000
        remaining = (deadline - time.time_ns() // 1_000_000) / 1000
        if remaining <= 0:
            await repo.finish_delivery(row["id"], "EXPIRED")
            continue
        try:
            payload = json.loads(row["payload_json"])
            reply_required = payload.pop("_reply_required", False)
            if row["reply_message_id"] is not None:
                payload["reply_to"] = row["reply_message_id"]
            elif reply_required:
                await repo.finish_delivery(row["id"], "EXPIRED")
                continue
            result = await asyncio.wait_for(bot.send(**payload), min(CLAIM_TIMEOUT_S, remaining))
        except (Exception, asyncio.CancelledError) as exc:
            await repo.finish_delivery(row["id"], "AMBIGUOUS")
            if isinstance(exc, asyncio.CancelledError):
                raise
            logger.warning("Telegram outbox result ambiguous for row %s: %s", row["id"], type(exc).__name__)
        else:
            message_id = result.get("message_id") if isinstance(result, dict) else None
            await repo.finish_delivery(row["id"], "SENT", ack_ms=time.time_ns() // 1_000_000,
                                       message_id=message_id)
