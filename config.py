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


VST_BASE_URL = "https://open-api-vst.bingx.com"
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
    telegram_system_chat_id: Optional[str] = None
    telegram_system_topic_id: Optional[int] = None
    telegram_trade_followup_enabled: bool = True
    tg_send_late_overextended_pump: bool = False
    reversal_short_oi_gate: bool = True
    course_stop_buffer_fraction: float = 0.15
    course_adverse_flush_oi_pct: float = 1.5
    send_minute_alerts_to_main: bool = True
    tg_send_raw_zone_alerts: bool = False
    tg_send_grid_alerts: bool = False
    tg_send_early_watch: bool = False
    tg_send_sol_major_moves: bool = False
    bingx_api_key: Optional[str] = field(default=None, repr=False)
    bingx_api_secret: Optional[str] = field(default=None, repr=False)
    bingx_vst_enabled: bool = True
    bingx_vst_readonly_only: bool = False
    bingx_vst_order_margin_usdt: float = 100.0
    bingx_vst_leverage: int = 5
    bingx_vst_risk_usdt: float = 0.0
    bingx_vst_max_same_side: int = 4
    bingx_vst_symbol_allowlist: tuple[str, ...] = ()
    macro_endpoints: Mapping[str, str] = field(default_factory=dict)
    grid_dca_enabled: bool = False
    grid_dca_interval_minutes: int = 20
    grid_dca_min_volume_usdt: float = 30_000_000.0
    grid_dca_max_spread_pct: float = 0.05
    grid_dca_history_hours: int = 72
    grid_dca_max_symbols_per_cycle: int = 100
    grid_dca_http_concurrency: int = 4
    grid_dca_base_order_usdt: float = 10.0


def load_runtime_config(
    *, environ: Optional[Mapping[str, str]] = None,
    config_path: Optional[str | Path] = None,
) -> RuntimeConfig:
    """Load supported v2 integration settings and legacy BingX credential aliases."""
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
    grid_dca = v2.get("grid_dca_screener")
    grid_dca = grid_dca if isinstance(grid_dca, dict) else {}
    bingx_vst = v2.get("bingx_vst")
    if not isinstance(bingx_vst, dict):
        raw_vst = config.get("bingx_vst")
        bingx_vst = raw_vst if isinstance(raw_vst, dict) else {}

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

    system_chat_id = _first(env, "EDGEHUNTER_TG_SYSTEM_CHAT_ID")
    system_topic_id: Optional[int] = None
    raw_sys_topic = _first(env, "EDGEHUNTER_TG_SYSTEM_TOPIC_ID")
    if raw_sys_topic is not None:
        try:
            val = int(raw_sys_topic)
            if val > 0:
                system_topic_id = val
        except ValueError:
            pass

    endpoints: dict[str, str] = {}
    macro = external.get("macro_endpoints")
    if isinstance(macro, dict):
        for key, value in macro.items():
            if isinstance(key, str) and isinstance(value, str) and value.startswith("https://"):
                endpoints[key] = value

    for name in ("US10Y", "DXY", "USDJPY", "Gold", "Oil", "Nasdaq", "SPY", "VIX", "ETF_flows", "macro_calendar"):
        if url := env.get(f"EDGEHUNTER_MACRO_{name.upper()}_URL"):
            endpoints[name] = url

    key = _bingx_credential(env, config, "key")
    secret = _bingx_credential(env, config, "secret")
    vst_allowlist = tuple(dict.fromkeys(
        item.strip().upper().replace("-", "") for item in
        (env.get("EDGEHUNTER_BINGX_VST_SYMBOL_ALLOWLIST") or "").split(",") if item.strip()
    ))
    enabled = _boolean(_env_or_toml(env, grid_dca, "EDGEHUNTER_GRID_DCA_ENABLED", "enabled"), False)
    interval = _integer(_env_or_toml(env, grid_dca, "EDGEHUNTER_GRID_DCA_INTERVAL_MINUTES", "interval_minutes"), 20)
    if not 15 <= interval <= 30:
        raise ValueError("EDGEHUNTER_GRID_DCA_INTERVAL_MINUTES должен быть от 15 до 30")
    min_volume = _positive_float(
        _env_or_toml(env, grid_dca, "EDGEHUNTER_GRID_DCA_MIN_VOLUME_USDT", "min_volume_24h_usdt"),
        30_000_000.0, allow_zero=False,
    )
    max_spread = _positive_float(
        _env_or_toml(env, grid_dca, "EDGEHUNTER_GRID_DCA_MAX_SPREAD_PCT", "max_spread_pct"),
        0.05, allow_zero=False,
    )
    history_hours = _positive_integer(
        _env_or_toml(env, grid_dca, "EDGEHUNTER_GRID_DCA_HISTORY_HOURS", "history_hours"), 72,
    )
    max_symbols = _positive_integer(
        _env_or_toml(env, grid_dca, "EDGEHUNTER_GRID_DCA_MAX_SYMBOLS_PER_CYCLE", "max_symbols_per_cycle"), 100,
    )
    http_concurrency = _positive_integer(
        _env_or_toml(env, grid_dca, "EDGEHUNTER_GRID_DCA_HTTP_CONCURRENCY", "http_concurrency"), 4,
    )
    base_order = _positive_float(
        _env_or_toml(env, grid_dca, "EDGEHUNTER_GRID_DCA_BASE_ORDER_USDT", "base_order_usdt"),
        10.0, allow_zero=False,
    )
    return RuntimeConfig(
        telegram_token=token, telegram_chat_id=chat_id, telegram_topic_ids=topic_ids,
        telegram_system_chat_id=system_chat_id, telegram_system_topic_id=system_topic_id,
        course_stop_buffer_fraction=max(0.10, min(0.20, _positive_float(
            env.get("EDGEHUNTER_COURSE_STOP_BUFFER_FRACTION"), 0.15, allow_zero=False,
        ))),
        course_adverse_flush_oi_pct=_positive_float(
            env.get("EDGEHUNTER_COURSE_ADVERSE_FLUSH_OI_PCT"), 1.5, allow_zero=False,
        ),
        reversal_short_oi_gate=_boolean(env.get("EDGEHUNTER_COURSE_REVERSAL_SHORT_OI_GATE"), True),
        telegram_trade_followup_enabled=_boolean(env.get("EDGEHUNTER_TG_TRADE_FOLLOWUP_ENABLED"), True),
        tg_send_late_overextended_pump=_boolean(env.get("EDGEHUNTER_TG_SEND_LATE_OVEREXTENDED_PUMP"), False),
        send_minute_alerts_to_main=_boolean(env.get("SEND_MINUTE_ALERTS_TO_MAIN"), True),
        tg_send_raw_zone_alerts=_boolean(
            _env_or_toml(env, notify, "EDGEHUNTER_TG_SEND_RAW_ZONE_ALERTS", "send_raw_zone_alerts"), False,
        ),
        tg_send_grid_alerts=_boolean(
            _env_or_toml(env, notify, "EDGEHUNTER_TG_SEND_GRID_ALERTS", "send_grid_alerts"), False,
        ),
        tg_send_early_watch=_boolean(env.get("EDGEHUNTER_TG_SEND_EARLY_WATCH"), False),
        tg_send_sol_major_moves=_boolean(env.get("EDGEHUNTER_TG_SEND_SOL_MAJOR_MOVES"), False),
        bingx_api_key=key, bingx_api_secret=secret,
        bingx_vst_enabled=_boolean(
            _env_or_toml(env, bingx_vst, "EDGEHUNTER_BINGX_VST_ENABLED", "enabled"), True,
        ),
        bingx_vst_readonly_only=_boolean(
            _env_or_toml(env, bingx_vst, "EDGEHUNTER_BINGX_VST_READONLY_ONLY", "readonly_only"), False,
        ),
        bingx_vst_order_margin_usdt=_positive_float(
            _env_or_toml(env, bingx_vst, "EDGEHUNTER_BINGX_VST_ORDER_MARGIN_USDT", "order_margin_usdt"),
            100.0, allow_zero=False,
        ),
        bingx_vst_leverage=_positive_integer(
            _env_or_toml(env, bingx_vst, "EDGEHUNTER_BINGX_VST_LEVERAGE", "leverage"), 5,
        ),
        bingx_vst_risk_usdt=_positive_float(
            _env_or_toml(env, bingx_vst, "EDGEHUNTER_BINGX_VST_RISK_USDT", "risk_usdt")
            if _env_or_toml(env, bingx_vst, "EDGEHUNTER_BINGX_VST_RISK_USDT", "risk_usdt") is not None
            else v2.get("bingx_vst_risk_usdt"),
            0.0, allow_zero=True,
        ),
        bingx_vst_max_same_side=_non_negative_integer(
            _env_or_toml(env, bingx_vst, "EDGEHUNTER_BINGX_VST_MAX_SAME_SIDE", "max_same_side"), 4,
        ),
        bingx_vst_symbol_allowlist=vst_allowlist,
        macro_endpoints=endpoints, grid_dca_enabled=enabled,
        grid_dca_interval_minutes=interval, grid_dca_min_volume_usdt=min_volume,
        grid_dca_max_spread_pct=max_spread, grid_dca_history_hours=history_hours,
        grid_dca_max_symbols_per_cycle=max_symbols, grid_dca_http_concurrency=http_concurrency,
        grid_dca_base_order_usdt=base_order,
    )


def _bingx_credential(env: Mapping[str, str], config: dict, field: str) -> Optional[str]:
    suffix = f"API_{field.upper()}"
    names = tuple(f"{prefix}_{suffix}" for prefix in ("BINGX_VST", "BINGX", "BINGX_DEMO"))
    value = _first(env, *names)
    if value:
        return value
    sections = []
    for name in ("v2", "executor"):
        section = config.get(name)
        if not isinstance(section, dict):
            continue
        sections.extend(section.get(sub) for sub in ("bingx_vst", "vst", "bingx", "bingx_demo"))
    sections.extend(config.get(name) for name in ("vst", "bingx", "v2", "executor"))
    fields = (*names, *(name.lower() for name in names), f"api_{field}", field)
    for section in sections:
        if not isinstance(section, dict):
            continue
        for key in fields:
            raw = section.get(key)
            if isinstance(raw, str) and raw.strip():
                return raw.strip()
    return None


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


def _env_or_toml(env: Mapping[str, str], config: Mapping[str, object], env_name: str, key: str) -> object:
    value = _first(env, env_name)
    return value if value is not None else config.get(key)


def _boolean(value: object, default: bool) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    normalized = str(value).strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"Ожидалось булево значение, получено {value!r}")


def _integer(value: object, default: int) -> int:
    if value is None:
        return default
    try:
        return int(value)
    except (ValueError, TypeError, OverflowError) as exc:
        raise ValueError(f"Ожидалось целое число, получено {value!r}") from exc


def _positive_integer(value: object, default: int) -> int:
    result = _integer(value, default)
    if result < 1:
        raise ValueError(f"Значение должно быть положительным, получено {result}")
    return result


def _non_negative_integer(value: object, default: int) -> int:
    result = _integer(value, default)
    if result < 0:
        raise ValueError(f"Значение должно быть неотрицательным, получено {result}")
    return result


def _positive_float(value: object, default: float, *, allow_zero: bool) -> float:
    if value is None:
        return default
    try:
        result = float(value)
    except (ValueError, TypeError, OverflowError) as exc:
        raise ValueError(f"Ожидалось число, получено {value!r}") from exc
    if not (result >= 0 if allow_zero else result > 0) or result == float("inf") or result != result:
        raise ValueError(f"Значение должно быть конечным и {'неотрицательным' if allow_zero else 'положительным'}")
    return result
