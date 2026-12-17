"""Telegram forum delivery with bounded rate, root replies, and request commands."""

from __future__ import annotations

import asyncio
import base64
import html
import io
import json
import logging
import math
import os
import re
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any, Optional

import aiohttp

TOPICS = ("Коллы дня", "Скальп", "BTC: план и уровни", "Паттерны", "Альты",
          "Новости и макро / Календарь", "Демо / Сервис")
COMMAND_TOPICS = {"coin4h": 2, "liq": 2}
MINUTE_ALERT_TOPIC = "Паттерны"
logger = logging.getLogger(__name__)
_HTML_TAG_RE = re.compile(r"<(/?)([A-Za-z][A-Za-z0-9]*)(?:\s[^>]*)?>")
_HTML_VOID_TAGS = {"br", "hr", "img", "meta", "input", "source", "area", "base", "embed", "link", "param", "track", "wbr"}
_CAPTION_PART = re.compile(rf"{_HTML_TAG_RE.pattern}|&(?:#[xX][0-9a-fA-F]+|#\d+|[A-Za-z]\w*);|.", re.DOTALL)


def caption_units(text: str) -> int:
    visible = html.unescape(_HTML_TAG_RE.sub("", text))
    return len(visible.encode("utf-16-le")) // 2


@dataclass(frozen=True, slots=True)
class FollowupResult:
    status: str
    message_id: int | None = None
    retry_after_s: int | None = None


class TelegramPermanentError(RuntimeError):
    """Non-retryable Telegram API error (e.g. 400 Bad Request, 403 Forbidden)."""

    def __init__(self, code: int | None, description: str) -> None:
        super().__init__(f"Telegram API error {code}: {description}")
        self.error_code = code
        self.description = description


class TelegramConflictError(RuntimeError):
    """HTTP/API 409 Conflict from getUpdates (duplicate polling instance)."""


class TelegramRetryAfter(RuntimeError):
    def __init__(self, seconds: float) -> None:
        self.seconds = max(0.1, seconds)
        super().__init__("Telegram attempt deferred before send")


def _telegram_post_fields(payload: dict[str, Any], photo: bytes | None) -> dict[str, Any]:
    if photo is None:
        return {"json": payload}
    form = aiohttp.FormData()
    for key, value in payload.items():
        form.add_field(key, json.dumps(value) if isinstance(value, dict) else str(value))
    form.add_field("photo", io.BytesIO(photo), filename="card.png", content_type="image/png")
    return {"data": form}


def _decode_post_response(data, status, retry_header, payload) -> dict[str, Any]:
    data = data if isinstance(data, dict) else {}
    params = data.get("parameters") if isinstance(data.get("parameters"), dict) else {}
    code = data.get("error_code", status)
    if status == 429 or code == 429:
        try:
            retry = float((params or {}).get("retry_after") or retry_header or 1.0)
        except (ValueError, TypeError):
            retry = 1.0
        raise TelegramRetryAfter(max(1.0, retry) if math.isfinite(retry) else 1.0)
    if data.get("ok") and isinstance(result := data.get("result"), dict) and "message_id" in result:
        return {**result, "_actual_chat_id": (result.get("chat") or {}).get("id", payload["chat_id"]),
                "_actual_thread_id": result.get("message_thread_id", payload.get("message_thread_id"))}
    if isinstance(code, int) and 400 <= code < 500:
        raise TelegramPermanentError(code, str(data.get("description") or ""))
    raise RuntimeError(f"Telegram returned an unconfirmed result (HTTP {status})")

def _decode_followup_response(data, status) -> FollowupResult:
    if data.get("ok"):
        result = data.get("result")
        message_id = result.get("message_id") if isinstance(result, dict) else None
        return FollowupResult("SENT", message_id) if isinstance(message_id, int) else FollowupResult("AMBIGUOUS_VERIFY")
    code = data.get("error_code", status)
    if code == 429:
        retry = (data.get("parameters") or {}).get("retry_after") or 1
        return FollowupResult("RETRY", retry_after_s=max(1, int(retry)))
    description = str(data.get("description") or "").lower()
    if code in (403, 404) or code == 400 and any(
        msg in description for msg in ("message to be replied", "reply message", "thread not found", "topic_closed",
                                       "topic closed", "chat not found", "message_id_invalid")
    ):
        return FollowupResult("ROOT_UNAVAILABLE")
    if isinstance(code, int) and 400 <= code < 500:
        return FollowupResult("FAILED")
    return FollowupResult("AMBIGUOUS_VERIFY")


def _is_photo_reply(result) -> bool:
    return isinstance(result, tuple) and len(result) == 2 and isinstance(result[0], bytes)


class TelegramBot:
    def __init__(self, *, token: Optional[str] = None, chat_id: Optional[str] = None,
                 topic_ids: Optional[Mapping[str, int]] = None, repository: Any = None,
                 command_handlers: Optional[Mapping[str, Callable[[str], Awaitable[Any]]]] = None,
                 send_minute_alerts_to_main: bool = False,
                 timeout_s: float = 20.0, queue_command_replies: bool = False) -> None:
        self.token = token or os.getenv("EDGEHUNTER_V2_TG_TOKEN")
        self.chat_id = chat_id or os.getenv("EDGEHUNTER_V2_TG_CHAT_ID")
        self.topic_ids = {key: int((topic_ids or {}).get(key, os.getenv(f"EDGEHUNTER_TG_TOPIC_{i+1}", "0")))
                          for i, key in enumerate(TOPICS)}
        self.stream_topics = {
            "COURSE_SIGNALS": int(os.getenv("EDGEHUNTER_TG_COURSE_TOPIC_ID", "0") or 0),
            "RADAR_CONTEXT": int(os.getenv("EDGEHUNTER_TG_RADAR_TOPIC_ID", "0") or 0),
            "WATCHDOG_TECH": int(os.getenv("EDGEHUNTER_TG_WATCHDOG_TOPIC_ID", "0") or 0),
        }
        self.repository = repository
        self.queue_command_replies = queue_command_replies
        self.send_minute_alerts_to_main = send_minute_alerts_to_main
        self.command_handlers = dict(command_handlers or {})
        self.timeout_s = timeout_s
        self._last_global = 0.0
        self._chat_times: dict[str, list[float]] = {}
        self._rate_lock = asyncio.Lock()
        self._session: Optional[aiohttp.ClientSession] = None
        self._update_offset: int | None = None
        self._stopping = asyncio.Event()
        self.poll_errors = 0
        self.polling_active = False
        self.last_success_ms: Optional[int] = None

    @staticmethod
    def escape(text: str) -> str:
        return html.escape(text, quote=False)

    @staticmethod
    def _open_html_tags(text: str) -> list[str]:
        stack: list[str] = []
        for match in _HTML_TAG_RE.finditer(text):
            name = match.group(2).lower()
            if match.group(1):
                if name in stack:
                    stack = stack[:len(stack) - 1 - stack[::-1].index(name)]
            elif name not in _HTML_VOID_TAGS and not match.group(0).rstrip().endswith("/>"):
                stack.append(name)
        return stack

    @classmethod
    def _close_html(cls, text: str) -> str:
        if text.rfind("<") > text.rfind(">"):
            text = text[:text.rfind("<")]
        return text + "".join(f"</{tag}>" for tag in reversed(cls._open_html_tags(text)))

    @classmethod
    def trim_caption(cls, caption: str, limit: int = 1024) -> str:
        if limit < 1:
            return ""
        caption = cls._close_html(caption)
        if caption_units(caption) <= limit:
            return caption
        width, end = 0, 0
        for match in _CAPTION_PART.finditer(caption):
            width += caption_units(match[0])
            if width >= limit:
                break
            end = match.end()
        return cls._close_html(caption[:end] + "…")

    @staticmethod
    def reply_parameters(message_id: int) -> dict[str, Any]:
        return {"message_id": message_id, "allow_sending_without_reply": True}

    def topic_id(self, topic: str | int | None) -> Optional[int]:
        if topic is None:
            return None
        if isinstance(topic, int):
            if 0 <= topic < len(TOPICS):
                return self.topic_ids[TOPICS[topic]] or None
            raise ValueError("topic index должен быть 0..6")
        if topic in self.stream_topics:
            if self.stream_topics[topic] > 0:
                return self.stream_topics[topic]
            fallback = {
                "COURSE_SIGNALS": "Скальп",
                "RADAR_CONTEXT": "Новости и макро / Календарь",
                "WATCHDOG_TECH": "Демо / Сервис",
            }[topic]
            return self.topic_ids.get(fallback) or None
        if topic not in self.topic_ids:
            raise ValueError(f"Неизвестный Telegram topic: {topic}")
        value = self.topic_ids[topic]
        return value or None

    def stream_topic(self, stream: str) -> str | None:
        return stream if self.topic_id(stream) is not None else None

    def minute_alerts_enabled(self) -> bool:
        return bool(
            self.topic_id(MINUTE_ALERT_TOPIC)
            or self.topic_id("RADAR_CONTEXT")
            or self.send_minute_alerts_to_main
        )

    def zone_alert_topic(self) -> str | None:
        if self.topic_id(MINUTE_ALERT_TOPIC):
            return MINUTE_ALERT_TOPIC
        return "RADAR_CONTEXT" if self.topic_id("RADAR_CONTEXT") else None

    async def _throttle(self, chat_id: str | None = None, *, urgent: bool = False, defer: bool = False) -> None:
        async with self._rate_lock:
            now = time.monotonic()
            chat = str(chat_id if chat_id is not None else self.chat_id)
            recent = [stamp for stamp in self._chat_times.get(chat, []) if now - stamp < 60]
            delay = max(0.0, (0.25 if urgent else 1.0) - (now - self._last_global))
            cap = 20 if urgent else 16
            if len(recent) >= cap:
                delay = max(delay, 60 - (now - recent[0]))
            if delay:
                if defer:
                    raise TelegramRetryAfter(delay)
                await asyncio.sleep(delay)
                now = time.monotonic()
                recent = [stamp for stamp in recent if now - stamp < 60]
            self._last_global = now
            recent.append(now)
            self._chat_times[chat] = recent

    async def verify_routes(self) -> dict[str, bool]:
        """Check configured chat and primary/fallback topic availability at startup."""
        primary = self.zone_alert_topic()
        fallback = "RADAR_CONTEXT" if primary != "RADAR_CONTEXT" and self.topic_id("RADAR_CONTEXT") else None
        status = {
            "chat_configured": bool(self.token and self.chat_id),
            "primary_topic": primary,
            "fallback_topic": fallback,
            "main_chat_fallback": bool(self.chat_id),
        }
        return status

    async def _post(self, method: str, payload: dict[str, Any], *, photo: Optional[bytes] = None,
                    urgent: bool = False, deadline_monotonic: float | None = None,
                    fallback_retry: bool = False) -> dict[str, Any]:
        if not self.token or not self.chat_id:
            raise RuntimeError("Не настроены Telegram token/chat id")
        if self._session is None:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=self.timeout_s, connect=5.0, sock_read=10.0),
            )
        url = f"https://api.telegram.org/bot{self.token}/{method}"
        remaining = (deadline_monotonic - time.monotonic()) if deadline_monotonic is not None else self.timeout_s
        if remaining <= 0:
            raise TelegramRetryAfter(0.1)
        if not fallback_retry:
            await self._throttle(str(payload.get("chat_id") or self.chat_id), urgent=urgent, defer=True)
        fields = _telegram_post_fields(payload, photo)
        limit = min(remaining, self.timeout_s, 10.0)
        try:
            async with self._session.post(
                url, **fields, allow_redirects=False,
                timeout=aiohttp.ClientTimeout(total=limit, connect=min(5.0, limit)),
            ) as response:
                status = response.status
                retry_header = response.headers.get("Retry-After")
                try:
                    data = await response.json(content_type=None)
                except (ValueError, aiohttp.ContentTypeError, TimeoutError, aiohttp.ClientPayloadError):
                    if status != 429:
                        raise
                    data = None
        except (aiohttp.ClientConnectorError, aiohttp.ConnectionTimeoutError) as exc:
            raise TelegramRetryAfter(2) from exc
        return _decode_post_response(data, status, retry_header, payload)

    async def _send_with_topic_fallback(self, method, payload, *, text_field, topic, limit, **kwargs):
        try:
            return await self._post(method, payload, **kwargs)
        except TelegramPermanentError as exc:
            thread = payload.get("message_thread_id")
            message = exc.description.lower()
            if exc.error_code != 400 or thread is None or ("thread" not in message and "topic" not in message):
                raise
            fallback = self.topic_id("RADAR_CONTEXT") if topic != "RADAR_CONTEXT" else None
            moved = dict(payload)
            if fallback and fallback != thread:
                moved["message_thread_id"] = fallback
                note = "\n<i>[Перенесено: резервный топик]</i>"
            else:
                moved.pop("message_thread_id", None)
                note = "\n<i>[Перенесено: общий чат]</i>"
            moved[text_field] = self.trim_caption(payload[text_field] + note, limit)
            return await self._post(method, moved, fallback_retry=True, **kwargs)

    async def send(self, text: str, *, topic: str | int | None, reply_to: Optional[int] = None,
                   parse_mode: str = "HTML", chat_id: Optional[str] = None,
                   topic_id: Optional[int] = None, urgent: bool = False,
                   deadline_monotonic: float | None = None) -> dict[str, Any]:
        payload: dict[str, Any] = {"chat_id": chat_id or self.chat_id, "text": self.trim_caption(text, 4096),
                                   "parse_mode": parse_mode}
        thread_id = topic_id if topic_id is not None else self.topic_id(topic)
        if thread_id is not None:
            payload["message_thread_id"] = thread_id
        if reply_to is not None:
            payload["reply_parameters"] = self.reply_parameters(reply_to)
        return await self._send_with_topic_fallback(
            "sendMessage", payload, text_field="text", topic=topic, limit=4096,
            urgent=urgent, deadline_monotonic=deadline_monotonic,
        )

    async def send_card(self, photo: bytes, caption: str, *, topic: str | int,
                        reply_to: Optional[int] = None, urgent: bool = False,
                        deadline_monotonic: float | None = None) -> dict[str, Any]:
        payload: dict[str, Any] = {"chat_id": self.chat_id, "caption": self.trim_caption(caption), "parse_mode": "HTML"}
        thread_id = self.topic_id(topic)
        if thread_id is not None:
            payload["message_thread_id"] = thread_id
        if reply_to is not None:
            payload["reply_parameters"] = self.reply_parameters(reply_to)
        return await self._send_with_topic_fallback(
            "sendPhoto", payload, text_field="caption", topic=topic, limit=1024,
            photo=photo, urgent=urgent, deadline_monotonic=deadline_monotonic,
        )

    async def send_trade_followup(
        self, *, chat_id: str, topic_id: int | None, reply_to: int, text: str,
    ) -> FollowupResult:
        if not self.token:
            return FollowupResult("RETRY", retry_after_s=60)
        if self._session is None:
            self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=self.timeout_s))
        if self.chat_id is None or str(chat_id) != str(self.chat_id):
            return FollowupResult("SKIPPED_FOREIGN_CHAT")
        payload = {
            "chat_id": chat_id, "text": self.trim_caption(text, 4096), "parse_mode": "HTML",
            "reply_parameters": {"message_id": reply_to, "allow_sending_without_reply": False},
        }
        if topic_id is not None:
            payload["message_thread_id"] = topic_id
        try:
            await self._throttle(chat_id, defer=True)
            async with self._session.post(
                f"https://api.telegram.org/bot{self.token}/sendMessage", json=payload, allow_redirects=False,
            ) as response:
                if response.status == 429:
                    try:
                        data = await response.json()
                        retry = int((data.get("parameters") or {}).get("retry_after") or 1)
                    except (aiohttp.ClientError, TimeoutError, ValueError, TypeError, AttributeError):
                        retry = 15
                    return FollowupResult("RETRY", retry_after_s=max(1, retry))
                data = await response.json()
                if not isinstance(data, dict):
                    return FollowupResult("AMBIGUOUS_VERIFY")
        except TelegramRetryAfter as exc:
            return FollowupResult("RETRY", retry_after_s=math.ceil(exc.seconds))
        except (aiohttp.ClientConnectorError, aiohttp.ConnectionTimeoutError):
            return FollowupResult("RETRY", retry_after_s=15)
        except (aiohttp.ClientError, TimeoutError, ValueError):
            return FollowupResult("AMBIGUOUS_VERIFY")
        return _decode_followup_response(data, response.status)

    def _split_course_caption(self, text: str, split: bool) -> tuple[str, str]:
        summary, marker, details = text.partition("<b>Факторы курса</b>")
        if not split:
            return text, text
        summary = summary.rstrip()
        if marker and caption_units(summary) <= 1024:
            return summary, marker + details
        return self.trim_caption(summary), text

    async def publish_trade_event(self, signal_id: str, text: str, *, topic: str = "Коллы дня",
                                  first: bool = False, photo: bytes | None = None,
                                  deadline_monotonic: float | None = None,
                                  outbox_root: bool = False) -> dict[str, Any]:
        root = None
        if not first and self.repository is not None:
            signal = await self.repository.get_signal(signal_id)
            root = signal.get("tg_root_msg_id") if signal else None
        text = self._close_html(text)
        split = photo is not None and caption_units(text) > 1024
        if photo is None:
            result = await self.send(text, topic=topic, reply_to=root, deadline_monotonic=deadline_monotonic)
        else:
            caption, text = self._split_course_caption(text, split)
            result = await self.send_card(photo, caption, topic=topic, reply_to=root,
                                          deadline_monotonic=deadline_monotonic)
        message_id = result["message_id"]
        chat = result.get("_actual_chat_id") or (result.get("chat") or {}).get("id", self.chat_id)
        thread = result.get("_actual_thread_id", result.get("message_thread_id", self.topic_id(topic)))
        if outbox_root:
            result["_root_route"] = (str(chat), thread)
            if split:
                result["_course_details"] = {
                    "_delivery_key": f"course-details:{signal_id}", "text": text, "topic": None,
                    "chat_id": str(chat), "topic_id": thread, "reply_to": message_id,
                }
            return result
        if first and self.repository is not None:
            await self.repository.set_signal_telegram_root(
                signal_id, thread, message_id, chat_id=str(chat),
                published_at_ms=time.time_ns() // 1_000_000,
            )
        if split:
            await self._send_course_details(signal_id, text, chat, thread, message_id, first=first)
        return result

    async def _send_course_details(self, signal_id, text, chat, thread, message_id, *, first) -> None:
        if first and self.repository is not None:
            await self.repository.enqueue_delivery({
                "_delivery_key": f"course-details:{signal_id}", "text": text, "topic": None,
                "chat_id": str(chat), "topic_id": thread, "reply_to": message_id,
            })
        else:
            await self.send(text, topic=None, chat_id=str(chat), topic_id=thread, reply_to=message_id)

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

    async def _handle_poll_update(self, update) -> None:
        message = update.get("message", {})
        text = message.get("text", "")
        head, *_ = text.strip().split(maxsplit=1) or ("",)
        command = head.partition("@")[0].lower()
        if not (self.chat_id is not None and str(message.get("chat", {}).get("id")) == str(self.chat_id)
                and command.startswith("/") and command[1:] in COMMAND_TOPICS):
            return
        try:
            result = await self.handle_command(text)
        except Exception as exc:
            # Persist a reply and confirm this update even if its market lookup failed.
            # Keep reply enqueue and offset persistence outside this handler guard.
            logger.warning("Telegram command %s failed (%s)", command, type(exc).__name__)
            result = "Не удалось обработать команду. Проверь тикер и попробуй снова."
        thread_id = message.get("message_thread_id")
        topic = next((name for name, configured in self.topic_ids.items()
                      if configured and configured == thread_id), "BTC: план и уровни")
        reply_to = message.get("message_id")
        await self._answer_poll_update(update, result, topic, reply_to)

    async def _answer_poll_update(self, update, result, topic, reply_to) -> None:
        if self.queue_command_replies and self.repository is not None:
            reply = {"topic": topic, "reply_to": reply_to,
                     "_delivery_key": f"command:{update['update_id']}"}
            if _is_photo_reply(result):
                reply.update(_operation="photo", photo=base64.b64encode(result[0]).decode("ascii"),
                             text=str(result[1]))
            elif hasattr(result, "png") and hasattr(result, "template"):
                reply.update(_operation="photo", photo=base64.b64encode(result.png).decode("ascii"),
                             text=str(result.template))
            else:
                reply["text"] = self.escape(str(result))
            await self.repository.enqueue_delivery(reply)
        elif _is_photo_reply(result):
            await self.send_card(result[0], str(result[1]), topic=topic, reply_to=reply_to)
        elif hasattr(result, "png") and hasattr(result, "template"):
            await self.send_card(result.png, f"{result.template}", topic=topic, reply_to=reply_to)
        else:
            await self.send(self.escape(str(result)), topic=topic, reply_to=reply_to)

    async def poll_once(self, *, timeout_s: int = 20) -> int:
        """Poll Telegram updates once and answer supported group commands in-thread."""
        if not self.token:
            raise RuntimeError("Не настроен Telegram token")
        if self._session is None:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=self.timeout_s, connect=5.0, sock_read=10.0),
            )
        url = f"https://api.telegram.org/bot{self.token}/getUpdates"
        if self._update_offset is None:
            self._update_offset = await self.repository.telegram_update_offset() if self.repository else 0
        poll_timeout = max(0, min(timeout_s, 50))
        params = {"offset": self._update_offset, "timeout": poll_timeout,
                  "allowed_updates": '["message"]'}
        req_timeout = aiohttp.ClientTimeout(total=poll_timeout + 10.0, connect=5.0, sock_read=poll_timeout + 5.0)
        async with self._session.get(url, params=params, timeout=req_timeout) as response:
            status = response.status
            payload = await response.json(content_type=None)
        if not payload.get("ok"):
            code = payload.get("error_code") or status
            if code == 409:
                raise TelegramConflictError("Telegram getUpdates 409 Conflict (duplicate poller)")
            if code == 429:
                retry = max(1.0, float((payload.get("parameters") or {}).get("retry_after", 5.0)))
                await asyncio.sleep(retry)
                return 0
            raise RuntimeError(f"Telegram getUpdates error {code}")
        updates = payload.get("result", [])
        for update in sorted(updates, key=lambda item: int(item["update_id"])):
            await self._handle_poll_update(update)
            next_offset = max(self._update_offset or 0, int(update["update_id"]) + 1)
            if self.repository:
                await self.repository.save_telegram_update_offset(next_offset)
            self._update_offset = next_offset
        self.last_success_ms = time.time_ns() // 1_000_000
        return len(updates)

    async def run(self) -> None:
        """Run a lightweight command poller until close() is requested."""
        self._stopping.clear()
        self.polling_active = True
        try:
            while not self._stopping.is_set():
                try:
                    await self.poll_once()
                except asyncio.CancelledError:
                    raise
                except TelegramConflictError as exc:
                    self.poll_errors += 1
                    logger.error("%s; backing off 30s", exc)
                    await asyncio.sleep(30.0)
                except Exception as exc:
                    self.poll_errors += 1
                    logger.warning("Telegram polling failed (%s)", type(exc).__name__)
                    await asyncio.sleep(5.0)
        finally:
            self.polling_active = False

    async def close(self) -> None:
        self._stopping.set()
        if self._session is not None:
            await self._session.close()
            self._session = None
