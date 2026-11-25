"""Telegram forum delivery with bounded rate, root replies, and request commands."""

from __future__ import annotations

import asyncio
import html
import io
import logging
import os
import time
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Optional

import aiohttp

TOPICS = ("Коллы дня", "Скальп", "BTC: план и уровни", "Паттерны", "Альты",
          "Новости и макро / Календарь", "Демо / Сервис")
COMMAND_TOPICS = {"coin4h": 2, "liq": 2}
logger = logging.getLogger(__name__)


class TelegramBot:
    def __init__(self, *, token: Optional[str] = None, chat_id: Optional[str] = None,
                 topic_ids: Optional[Mapping[str, int]] = None, repository: Any = None,
                 command_handlers: Optional[Mapping[str, Callable[[str], Awaitable[Any]]]] = None,
                 timeout_s: float = 20.0) -> None:
        self.token = token or os.getenv("EDGEHUNTER_V2_TG_TOKEN")
        self.chat_id = chat_id or os.getenv("EDGEHUNTER_V2_TG_CHAT_ID")
        self.topic_ids = {key: int((topic_ids or {}).get(key, os.getenv(f"EDGEHUNTER_TG_TOPIC_{i+1}", "0")))
                          for i, key in enumerate(TOPICS)}
        self.repository = repository
        self.command_handlers = dict(command_handlers or {})
        self.timeout_s = timeout_s
        self._last_global = 0.0
        self._chat_times: dict[str, list[float]] = {}
        self._rate_lock = asyncio.Lock()
        self._session: Optional[aiohttp.ClientSession] = None
        self._update_offset = 0
        self._stopping = asyncio.Event()
        self.poll_errors = 0
        self.last_success_ms: Optional[int] = None

    @staticmethod
    def escape(text: str) -> str:
        return html.escape(text, quote=False)

    @staticmethod
    def trim_caption(caption: str, limit: int = 1024) -> str:
        if limit < 1:
            return ""
        return caption if len(caption) <= limit else caption[:limit - 1] + "…"

    @staticmethod
    def reply_parameters(message_id: int) -> dict[str, Any]:
        return {"message_id": message_id, "allow_sending_without_reply": True}

    def topic_id(self, topic: str | int) -> Optional[int]:
        if isinstance(topic, int):
            if 0 <= topic < len(TOPICS):
                return self.topic_ids[TOPICS[topic]] or None
            raise ValueError("topic index должен быть 0..6")
        if topic not in self.topic_ids:
            raise ValueError(f"Неизвестный Telegram topic: {topic}")
        value = self.topic_ids[topic]
        return value or None

    async def _throttle(self) -> None:
        async with self._rate_lock:
            now = time.monotonic()
            chat = str(self.chat_id)
            recent = [stamp for stamp in self._chat_times.get(chat, []) if now - stamp < 60]
            delay = max(0.0, 1.0 - (now - self._last_global))
            if len(recent) >= 20:
                delay = max(delay, 60 - (now - recent[0]))
            if delay:
                await asyncio.sleep(delay)
                now = time.monotonic()
                recent = [stamp for stamp in recent if now - stamp < 60]
            self._last_global = now
            recent.append(now)
            self._chat_times[chat] = recent

    async def _post(self, method: str, payload: dict[str, Any], *, photo: Optional[bytes] = None) -> dict[str, Any]:
        if not self.token or not self.chat_id:
            raise RuntimeError("Не настроены Telegram token/chat id")
        if self._session is None:
            self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=self.timeout_s))
        url = f"https://api.telegram.org/bot{self.token}/{method}"
        for attempt in range(4):
            await self._throttle()
            if photo is None:
                async with self._session.post(url, json=payload) as response:
                    data = await response.json()
            else:
                form = aiohttp.FormData()
                for key, value in payload.items():
                    form.add_field(key, str(value))
                form.add_field("photo", io.BytesIO(photo), filename="card.png", content_type="image/png")
                async with self._session.post(url, data=form) as response:
                    data = await response.json()
            if data.get("ok"):
                return data["result"]
            if data.get("error_code") == 429 and attempt < 3:
                retry = data.get("parameters", {}).get("retry_after", 1)
                await asyncio.sleep(max(1, float(retry)))
                continue
            raise RuntimeError(f"Telegram API error {data.get('error_code')}")
        raise RuntimeError("Telegram retries exhausted")

    async def send(self, text: str, *, topic: str | int, reply_to: Optional[int] = None,
                   parse_mode: str = "HTML") -> dict[str, Any]:
        payload: dict[str, Any] = {"chat_id": self.chat_id, "text": self.trim_caption(text, 4096),
                                   "parse_mode": parse_mode}
        thread_id = self.topic_id(topic)
        if thread_id is not None:
            payload["message_thread_id"] = thread_id
        if reply_to is not None:
            payload["reply_parameters"] = self.reply_parameters(reply_to)
        return await self._post("sendMessage", payload)

    async def send_card(self, photo: bytes, caption: str, *, topic: str | int,
                        reply_to: Optional[int] = None) -> dict[str, Any]:
        payload: dict[str, Any] = {"chat_id": self.chat_id, "caption": self.trim_caption(caption), "parse_mode": "HTML"}
        thread_id = self.topic_id(topic)
        if thread_id is not None:
            payload["message_thread_id"] = thread_id
        if reply_to is not None:
            payload["reply_parameters"] = self.reply_parameters(reply_to)
        return await self._post("sendPhoto", payload, photo=photo)

    async def publish_trade_event(self, signal_id: str, text: str, *, topic: str = "Коллы дня",
                                  first: bool = False) -> dict[str, Any]:
        root = None
        if not first and self.repository is not None:
            signal = await self.repository.get_signal(signal_id)
            root = signal.get("tg_root_msg_id") if signal else None
        result = await self.send(text, topic=topic, reply_to=root)
        if first and self.repository is not None:
            message_id = result.get("message_id")
            await self.repository.set_signal_telegram_root(signal_id, self.topic_id(topic), message_id)
        return result

    async def publish_macro_event(self, event: Mapping[str, Any], text: str, *, first: bool = False) -> dict[str, Any]:
        """Publish warning/fact/reaction updates in the original calendar thread."""
        event_id = str(event["event_id"])
        root = None
        if not first and self.repository is not None:
            previous = await self.repository.get_macro_event(event_id)
            root = previous.get("tg_msg_id") if previous else None
        result = await self.send(text, topic="Новости и макро / Календарь", reply_to=root)
        if self.repository is not None:
            await self.repository.write_macro_event(
                event_id=event_id, ts_ms=int(event["ts_ms"]), currency=str(event["currency"]),
                event_name=str(event["event_name"]), impact=event.get("impact"),
                forecast=event.get("forecast"), previous=event.get("previous"),
                actual=event.get("actual"), tg_msg_id=(root or result.get("message_id")),
            )
        return result

    async def handle_command(self, text: str) -> Any:
        words = text.strip().split(maxsplit=1)
        if not words or not words[0].startswith("/"):
            return None
        command = words[0].split("@", 1)[0][1:].lower()
        if command not in COMMAND_TOPICS:
            return None
        symbol = words[1].strip() if len(words) == 2 else ""
        if not symbol:
            return {"error": f"Формат: /{command} SYMBOL"}
        handler = self.command_handlers.get(command)
        if handler is None:
            return {"error": "Команда временно недоступна"}
        return await handler(symbol)

    async def poll_once(self, *, timeout_s: int = 20) -> int:
        """Poll Telegram updates once and answer supported group commands in-thread."""
        if not self.token:
            raise RuntimeError("Не настроен Telegram token")
        if self._session is None:
            self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=timeout_s + 5))
        url = f"https://api.telegram.org/bot{self.token}/getUpdates"
        params = {"offset": self._update_offset, "timeout": max(0, min(timeout_s, 50)),
                  "allowed_updates": '["message"]'}
        async with self._session.get(url, params=params) as response:
            payload = await response.json()
        if not payload.get("ok"):
            raise RuntimeError(f"Telegram getUpdates error {payload.get('error_code')}")
        self.last_success_ms = time.time_ns() // 1_000_000
        updates = payload.get("result", [])
        for update in updates:
            self._update_offset = max(self._update_offset, int(update.get("update_id", 0)) + 1)
            message = update.get("message", {})
            text = message.get("text", "")
            if not text.startswith(("/coin4h", "/liq")):
                continue
            result = await self.handle_command(text)
            thread_id = message.get("message_thread_id")
            topic = next((name for name, configured in self.topic_ids.items()
                          if configured and configured == thread_id), "BTC: план и уровни")
            reply_to = message.get("message_id")
            if isinstance(result, tuple) and len(result) == 2 and isinstance(result[0], bytes):
                await self.send_card(result[0], str(result[1]), topic=topic, reply_to=reply_to)
            elif hasattr(result, "png") and hasattr(result, "template"):
                await self.send_card(result.png, f"{result.template}", topic=topic, reply_to=reply_to)
            else:
                await self.send(self.escape(str(result)), topic=topic, reply_to=reply_to)
        return len(updates)

    async def run(self) -> None:
        """Run a lightweight command poller until close() is requested."""
        self._stopping.clear()
        while not self._stopping.is_set():
            try:
                await self.poll_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.poll_errors += 1
                logger.warning("Telegram polling failed (%s)", type(exc).__name__)
                await asyncio.sleep(5.0)

    async def close(self) -> None:
        self._stopping.set()
        if self._session is not None:
            await self._session.close()
            self._session = None
