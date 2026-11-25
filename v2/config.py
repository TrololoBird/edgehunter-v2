"""Small, secret-safe configuration loader for the isolated v2 service."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Mapping, Optional

try:
    import tomllib
except ImportError:  # pragma: no cover - Python 3.10 system interpreter
    try:
        import tomli as tomllib  # type: ignore[no-redef]
    except ImportError:  # pragma: no cover
        tomllib = None  # type: ignore[assignment]


TOPICS = ("Коллы дня", "Скальп", "BTC: план и уровни", "Паттерны", "Альты",
          "Новости и макро / Календарь", "Демо / Сервис")
_TOPIC_CONFIG_KEYS = {
    "Коллы дня": "topic_briefing",
    "Скальп": "topic_signals",
    "Новости и макро / Календарь": "topic_alerts",
    "Демо / Сервис": "topic_demo",
}


@dataclass(frozen=True, slots=True)
class RuntimeConfig:
    telegram_token: Optional[str] = field(default=None, repr=False)
    telegram_chat_id: Optional[str] = None
    telegram_topic_ids: Mapping[str, int] = field(default_factory=dict)
    bingx_api_key: Optional[str] = field(default=None, repr=False)
    bingx_api_secret: Optional[str] = field(default=None, repr=False)
    bingx_dry_run: bool = True
    macro_endpoints: Mapping[str, str] = field(default_factory=dict)


def load_runtime_config(
    *, environ: Optional[Mapping[str, str]] = None,
    config_path: Optional[str | Path] = None,
) -> RuntimeConfig:
    """Load v2 integrations from environment and selected non-secret TOML keys.

    Only ``notify`` and ``v2.external_feeds`` are read from TOML. Legacy ML,
    executor and recorder settings are intentionally ignored.
    """
    env = os.environ if environ is None else environ
    configured_path = config_path or env.get("EDGEHUNTER_V2_CONFIG")
    legacy_path = Path(configured_path) if configured_path else Path("config.local.toml")
    config: dict[str, object] = {}
    if tomllib is not None and legacy_path.is_file():
        try:
            with legacy_path.open("rb") as handle:
                raw = tomllib.load(handle)
            config = raw if isinstance(raw, dict) else {}
        except (OSError, ValueError, TypeError):
            config = {}

    notify = config.get("notify")
    notify = notify if isinstance(notify, dict) else {}
    v2 = config.get("v2")
    v2 = v2 if isinstance(v2, dict) else {}
    external = v2.get("external_feeds")
    external = external if isinstance(external, dict) else {}

    token = _first(env, "EDGEHUNTER_V2_TG_TOKEN", "TG_BOT_TOKEN", "TELEGRAM_BOT_TOKEN")
    chat_id = _first(env, "EDGEHUNTER_V2_TG_CHAT_ID", "TG_CHAT_ID")
    if chat_id is None:
        chat_id = _string(notify.get("group_chat_id")) or _first(env, "TELEGRAM_CHANNEL_ID")

    topic_ids: dict[str, int] = {}
    for index, topic in enumerate(TOPICS, start=1):
        raw_id = _first(env, f"EDGEHUNTER_TG_TOPIC_{index}", f"TG_TOPIC_{index}")
        if raw_id is None and topic in _TOPIC_CONFIG_KEYS:
            raw_id = _string(notify.get(_TOPIC_CONFIG_KEYS[topic]))
        if raw_id is not None:
            try:
                value = int(raw_id)
            except ValueError:
                continue
            if value > 0:
                topic_ids[topic] = value

    endpoints: dict[str, str] = {}
    macro = external.get("macro_endpoints")
    if isinstance(macro, dict):
        for key, value in macro.items():
            if isinstance(key, str) and isinstance(value, str) and value.startswith("https://"):
                endpoints[key] = value

    key = _first(env, "BINGX_VST_API_KEY", "BINGX_API_KEY")
    secret = _first(env, "BINGX_VST_API_SECRET", "BINGX_API_SECRET")
    dry_setting = _first(env, "EDGEHUNTER_BINGX_VST_DRY_RUN")
    dry_run = (dry_setting.lower() not in {"0", "false", "no", "off"}) if dry_setting else not bool(key and secret)
    return RuntimeConfig(token, chat_id, topic_ids, key, secret, dry_run, endpoints)


def _first(env: Mapping[str, str], *names: str) -> Optional[str]:
    for name in names:
        value = env.get(name)
        if value is not None and value.strip():
            return value.strip()
    return None


def _string(value: object) -> Optional[str]:
    if value is None:
        return None
    result = str(value).strip()
    return result or None
