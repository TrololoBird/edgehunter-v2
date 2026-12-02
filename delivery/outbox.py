"""Telegram market notifications crossing the process boundary."""

import asyncio
import json
import logging
import time

from delivery.tg_bot import TelegramBot

logger = logging.getLogger(__name__)


class TelegramOutbox(TelegramBot):
    """Expose topic configuration and persist sends on the engine side."""

    async def send(self, text, *, topic, reply_to=None, parse_mode="HTML"):
        await self.repository.enqueue_delivery({
            "text": text, "topic": topic, "reply_to": reply_to, "parse_mode": parse_mode,
        })
        return {"queued": True}


async def dispatch_outbox(bot, repo):
    while True:
        row = await repo.claim_delivery()
        if row is None:
            await asyncio.sleep(1)
            continue
        if time.time_ns() // 1_000_000 - row["created_at_ms"] > 10 * 60_000:
            await repo.finish_delivery(row["id"], "EXPIRED")
            continue
        try:
            await bot.send(**json.loads(row["payload_json"]))
        except (Exception, asyncio.CancelledError) as exc:
            await repo.finish_delivery(row["id"], "AMBIGUOUS")
            if isinstance(exc, asyncio.CancelledError):
                raise
            logger.warning("Telegram outbox result ambiguous for row %s: %s", row["id"], type(exc).__name__)
        else:
            await repo.finish_delivery(row["id"], "SENT")
