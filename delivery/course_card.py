"""Render structural plans and their saved passive context."""

import json
import os
import time
from datetime import datetime, timezone
from decimal import Decimal
from functools import partial
from html import escape
from math import isfinite
from urllib.parse import urlencode, urlsplit

from core.math_utils import round_to_tick
from delivery.tg_bot import TelegramBot, caption_units
from execution.signal_book import _replay_limits
from strategies.course import SIGNAL_LOGIC_VERSION
from strategies.fsm import REJECT_REASONS_RU


SETUPS = {"PP_EARLY": "Ранний пробой и ретест (S/R Flip)", "PP_TRUE": "Пробой и ретест уровня (S/R Flip)", "STOP_VOLUME": "Стоповый объём",
          "FLIP_POC": "Зеркальный POC", "RANGE": "Структурный отбой от границы диапазона", "POC": "POC"}
SOURCES = {"structure": "структура", "range_boundary": "граница диапазона", "pivot_wick": "тень ПП",
           "fixed_ohlcv_profile": "профиль", "atr_capped_parent": "база ATR", "local_break_swing": "свинг слома",
           "zone": "зона", "range": "диапазон", "swing": "свинг", "trend": "тренд"}
PHASES = {"COMPRESSION": "Сжатие", "IGNITION": "Импульс", "EXPANSION": "Разгон",
          "PREP": "Подготовка к дампу", "SHAKEOUT": "Откат", "CLIMAX": "Кульминация",
          "DUMP_START": "Старт дампа", "DUMP": "Слив", "POST_PUMP_BLEED": "Слив после пампа"}
SIDES = {"LONG": "Лонг", "SHORT": "Шорт"}
VST_REASONS = {
    "VST_CONTRACT_UNAVAILABLE": "Контракт отсутствует на демо-счёте",
    "VST_CONTRACT_OPEN_RESTRICTED": "Открытие по контракту ограничено",
    "VST_SYMBOL_BUSY": "По инструменту уже есть демо-позиция или ордер",
    "VST_GEOMETRY_OR_SIZE": "Цена или объём не соответствуют требованиям контракта",
    "VST_GEOMETRY_REJECTED": "Уровни сделки не соответствуют требованиям контракта",
    "VST_TOO_CLOSE_TO_TP1": "Цена BingX прошла больше 65% пути от входа до TP1",
    "VST_SIZE_BELOW_MINIMUM": "Объём ниже биржевого минимума",
    "VST_ENTRY_WINDOW_EXPIRED": "Срок выставления ордера истёк",
    "VST_ENTRY_STATUS_UNKNOWN": "Биржа вернула неизвестный статус входного ордера",
    "VST_ENTRY_NOT_OBSERVED": "Входной ордер не найден на бирже",
    "VST_ENTRY_UNCONFIRMED": "Выставление входного ордера не подтверждено",
    "VST_ENTRY_CANCELLED": "Лимитный ордер отменён",
    "VST_ENTRY_EXPIRED": "Срок лимитного ордера истёк",
    "VST_ENTRY_REJECTED": "Биржа отклонила входной ордер",
    "VST_ENTRY_FAILED": "Входной ордер не исполнен из-за ошибки",
    "VST_LEVERAGE_REJECTED": "Биржа отклонила настройку плеча",
    "VST_EXIT_EXECUTED": "Выход исполнен",
    "VST_EXIT_SL": "Исполнен стоп-лосс",
    "VST_EXIT_TP1": "Закрытие исполнением TP1",
    "VST_EXIT_TP2": "Закрытие исполнением TP2",
    "VST_EXIT_TIME_STOP": "Выход по тайм-ауту исполнен",
    "VST_EXIT_ORDER_UNCONFIRMED": "Биржа не подтвердила ордер на выход",
    "VST_EXIT_UNCONFIRMED": "Выход не подтверждён",
    "VST_POSITION_FLAT_UNATTRIBUTED": "Позиция закрыта, исполнения выхода не сверены",
    "VST_POSITION_ID_MISSING": "Биржа не вернула идентификатор позиции",
    "VST_POSITION_QTY_MISMATCH": "Объём позиции расходится с исполнениями",
    "VST_STOP_CROSSED": "Цена прошла уровень стопа",
    "VST_STOP_NOT_CONFIRMED": "Защитный стоп не подтверждён биржей",
    "VST_STOP_PENDING_CONFIRMATION": "Стоп ожидает подтверждения биржи",
    "VST_TP_PENDING_CONFIRMATION": "Цели ожидают подтверждения биржи",
    "VST_ENTRY_CANCELLING_FOR_EXIT": "Остаток входного ордера отменяется перед выходом",
    "VST_PROTECTION_UNCONFIRMED": "Защитные ордера ожидают подтверждения биржи",
    "VST_MAX_SAME_SIDE_LIMIT": "Достигнут лимит однонаправленных демо-позиций",
    "VST_REPLACED_BY_SENIOR_TF": "Лимит младшего ТФ заменён старшим планом",
}


def _percent(value, *, signed=False):
    if value is None or not isfinite(value):
        return "—"
    if abs(value) < .005:
        return "0.00%"
    prefix = "+\u2060" if signed else ""
    if value < 0:
        prefix = "-\u2060"
    magnitude = abs(value)
    if magnitude >= 1_000_000:
        return f"{prefix}{magnitude:.4g}%"
    return f"{prefix}{magnitude:.2f}%"


def _price(value):
    return f"{value:.8g}" if value is not None else "—"


def _pool_price(value, tick_size):
    if value is None or tick_size is None or not isfinite(tick_size) or tick_size <= 0:
        return _price(value)
    decimals = max(0, -Decimal(str(tick_size)).normalize().as_tuple().exponent)
    return f"{round_to_tick(value, tick_size):.{decimals}f}" if decimals <= 16 else _price(value)


def _money(value, *, signed=False):
    if value is None or not isfinite(value):
        return "—"
    sign = "+\u2060" if signed and value > 0 else ""
    if value < 0:
        sign = "-\u2060"
    amount = abs(value)
    for scale, unit, digits in ((1e9, "B", 2), (1e6, "M", 2), (1e3, "K", 1), (1, "", 2)):
        if amount >= scale or scale == 1:
            text = f"{amount / scale:.{digits}f}".rstrip("0").rstrip(".")
            return f"{sign}$\u2060{text}{unit}"


def _source(source):
    if not source:
        return "—"
    return escape(" ".join(str(SOURCES.get(source[key], source[key])) for key in ("kind", "tf") if source.get(key)))


def _spot_cvd_is_neutral(spot_cvd, perp_cvd) -> bool:
    return (
        spot_cvd is not None and perp_cvd is not None
        and isfinite(spot_cvd) and isfinite(perp_cvd)
        and abs(spot_cvd) < max(5_000, 0.10 * abs(perp_cvd))
    )


def _flow_interpretation(spot_cvd, perp_cvd) -> str | None:
    if spot_cvd is None or perp_cvd is None or not (isfinite(spot_cvd) and isfinite(perp_cvd)):
        return None
    if _spot_cvd_is_neutral(spot_cvd, perp_cvd):
        return "Фьючерсный поток без участия спота" if perp_cvd else "Нейтральный спот"
    if spot_cvd < 0 and perp_cvd > 0:
        return "Фьючерсный спрос без спота"
    if spot_cvd > 0 and perp_cvd > 0:
        return "Синхронные покупки спот+фьючерс"
    if spot_cvd > 0 and perp_cvd < 0:
        return "Спот выкупает продажи фьючерсов"
    if spot_cvd < 0 and perp_cvd < 0:
        return "Давление продаж спот+фьючерс"
    return None


def terminal_link(symbol: str, *, tf: str = "15m", direction: str | None = None,
                  signal_id: str | None = None, label: str = "Открыть терминал") -> str | None:
    origin = os.getenv("EDGEHUNTER_PUBLIC_WEB_URL", "").rstrip("/")
    try:
        parsed = urlsplit(origin)
    except ValueError:
        return None
    if not (parsed.scheme == "https" and parsed.netloc and not parsed.username and not parsed.query and not parsed.fragment):
        return None
    params = {"tab": "terminal", "symbol": symbol, "tf": tf}
    if direction in SIDES:
        params["direction"] = direction
    if signal_id:
        params["signal_id"] = signal_id
    query = urlencode(params)
    return f'<a href="{escape(origin + "/?" + query, quote=True)}">{escape(label)}</a>'


def _magnet_label(price, reference) -> str | None:
    if price is None or not isfinite(price) or price <= 0:
        return None
    if reference is None or not isfinite(reference) or reference <= 0:
        return _price(price)
    distance = (price - reference) / reference * 100.0
    if abs(distance) > 5.0:
        return None
    return f"{_price(price)} ({distance:+.1f}%)"


def _context_magnets(ctx, market_price) -> str | None:
    ref_price = market_price if (market_price is not None and isfinite(market_price) and market_price > 0) else ctx.get("price")
    magnet_levels = tuple(ctx.get(key) or {} for key in ("bottom_magnet", "top_magnet"))
    nearby_magnets = []
    has_hl = False
    for level in magnet_levels:
        if label := _magnet_label(level.get("price"), ref_price):
            nearby_magnets.append(label)
            if "hyperliquid_fact" in (level.get("layers") or ()):
                has_hl = True
    if nearby_magnets:
        magnet_source = "Hyperliquid" if has_hl else "оценка"
        return f"Магниты ({magnet_source}): {' / '.join(nearby_magnets)}"
    return None


def _context_event_names(ctx, key) -> str:
    names = {"RECLAIMED": "SFP", "DISPLACED": "Пробой", "BREAKOUT": "Пробой 1m",
             "FOLLOW_THROUGH": "Импульс", "CONTINUATION": "Продолжение",
             "CREEPING_PUMP": "Плавный рост", "CREEPING_DUMP": "Плавное снижение"}
    distinct = dict.fromkeys(names.get(item["kind"], item["kind"])
                             for item in ctx.get(key, ()) if item.get("kind") not in (None, "WATCH"))
    return ", ".join(escape(str(label)) for label in list(distinct)[:3] if label is not None)


def _anomaly_label(item, ref_ts) -> str | None:
    kind = item.get("kind")
    z = item.get("z_score")
    ts_ms = item.get("ts_ms")
    age_m = max(0, round((ref_ts - ts_ms) / 60_000)) if isinstance(ts_ms, (int, float)) else None
    age_txt = f" ({age_m}м назад)" if age_m is not None and age_m >= 1 else ""
    if not isinstance(z, (int, float)):
        return None
    if kind == "price_z":
        base_lbl = "После резкого пролива" if z < 0 else "Резкий импульс цены"
    elif kind == "oi_qty_5m_z":
        base_lbl = f"Всплеск OI {z:+.1f}σ" if z > 0 else f"Сброс OI {z:+.1f}σ"
    else:
        return None
    return f"{base_lbl}{age_txt}"


def _context_events(ctx, include_events, anomalies, as_of_ms) -> str:
    event_line = ""
    if include_events:
        impulses = _context_event_names(ctx, "minute_impulses")
        breakouts = _context_event_names(ctx, "breakout_watch")
        event_line = f"\nПробои: {breakouts or '—'} · Импульсы: {impulses or '—'}"
    if anomalies:
        ref_ts = as_of_ms if as_of_ms is not None else time.time_ns() // 1_000_000
        labels = [label for item in anomalies if (label := _anomaly_label(item, ref_ts)) is not None]
        if labels:
            event_line += f"\nФон 30м: {' · '.join(dict.fromkeys(labels))}"
    return event_line


def _context_regimes(ctx) -> list[str]:
    tags = ctx.get("context_tags") or {}
    regime_parts = []
    f24 = tags.get("funding_cum_24h")
    streak = tags.get("funding_extreme_streak")
    crowded = tags.get("funding_crowded_tag")
    if f24 is not None and isfinite(f24):
        f_txt = f"Funding 24h {_percent(100 * f24, signed=True)}"
        if crowded:
            f_txt += f" · серия {streak} ({crowded})"
        regime_parts.append(f_txt)
    elif crowded:
        regime_parts.append(f"{crowded} (серия {streak})")
    b_med = tags.get("basis_median_24h")
    b_dev = tags.get("basis_deviation_24h")
    b_tag = tags.get("basis_regime_tag")
    if b_med is not None and isfinite(b_med):
        b_txt = f"Basis 24h мед. {_percent(100 * b_med, signed=True)}"
        if b_dev is not None and isfinite(b_dev):
            b_txt += f" (Δ {_percent(100 * b_dev, signed=True)})"
        if b_tag:
            b_txt += f" · {b_tag}"
        regime_parts.append(b_txt)
    elif b_tag:
        regime_parts.append(b_tag)
    return regime_parts


def _split_terminal_links(body):
    body_lines = []
    link_lines = []
    for line in str(body).splitlines():
        if line.startswith('<a href="') and line.endswith(">Открыть терминал</a>"):
            link_lines.append(line)
        else:
            body_lines.append(line)
    return body_lines, link_lines


def with_market_context(body, ctx, *, include_events=False, anomalies=(), show_oi=True,
                        market_price=None, as_of_ms=None):
    oi = ctx.get("oi_chg_15m")
    parts = []
    phase = PHASES.get(ctx.get("phase"))
    if phase:
        parts.append(f"Фаза {phase}")
    if show_oi:
        parts.append(f"ΔOI 15m {_percent(oi, signed=True)}")
    if magnets := _context_magnets(ctx, market_price):
        parts.append(magnets)
    event_line = _context_events(ctx, include_events, anomalies, as_of_ms)
    spot_cvd = ctx.get("spot_cvd_15m")
    perp_cvd = ctx.get("futures_cvd_15m")
    has_cvd = (spot_cvd is not None and isfinite(spot_cvd)) or (perp_cvd is not None and isfinite(perp_cvd))
    regime_parts = _context_regimes(ctx)
    body_lines, link_lines = _split_terminal_links(body)
    lines = []
    if parts:
        lines.append(" · ".join(parts))
    if has_cvd:
        cvd_line = f"ΔCVD 15m: Spot\u00a0{_money(spot_cvd, signed=True)} · Perp\u00a0{_money(perp_cvd, signed=True)}"
        interp = _flow_interpretation(spot_cvd, perp_cvd)
        if interp:
            cvd_line += f" ({interp})"
        lines.append(cvd_line)
    if regime_parts:
        lines.append(escape(" · ".join(regime_parts)))
    if event_line:
        lines.append(event_line.lstrip("\n"))
    return "\n".join([*body_lines, *(["<b>Рыночный фон</b>", *lines] if lines else []), *link_lines])


def course_delivery_metadata(setup, *, cached_vst: bool | None = None):
    context = setup.get("context_snapshot") or {}
    geometry = context.get("geometry") or {}
    return {
        "vst_available": context.get("vst_available") if cached_vst is None else cached_vst,
        "course_score": context.get("course_score", geometry.get("course_score")),
        "score_breakdown": context.get("score_breakdown", geometry.get("score_breakdown")) or {},
    }


def hide_course_followup(event) -> bool:
    return event.get("kind") == "NO_FILL_CLOSED" and event.get("reason") == "VST_CONTRACT_UNAVAILABLE"


def render_course_score(score: int, breakdown: dict[str, int]) -> str:
    labels = {"base": "база", "htf": "HTF", "structure": "структура", "flow": "поток",
              "oi_context": "OI базы", "indicators": "индикаторы", "tp1": "цель",
              "context_penalties": "контекст", "clamp": "лимит"}
    factors = [(key, value) for key, value in breakdown.items() if value]
    if adjustment := score - sum(value for _, value in factors):
        factors.append(("clamp", adjustment))
    return " · ".join([f"Скор: {score}/100", *(f"{labels.get(key, key)} {value:+}" for key, value in factors)])


def _card_expiry_text(row, setup):
    expiry = row.get("expires_at_ms")
    if expiry is None and row.get("formed_at_ms") is not None:
        expiry, _ = _replay_limits({**row, "setup_json": json.dumps(setup)})
    until = datetime.fromtimestamp(expiry / 1000, timezone.utc).strftime("%d.%m %H:%M UTC") if expiry else "—"
    return until


def _card_entry_distance(in_trade, market_price, entry, atr):
    distance = ""
    if not in_trade and market_price is not None and entry and entry > 0:
        gap = abs(market_price - entry)
        distance = f" · до Entry {_percent(100 * gap / entry)}"
        if atr and atr > 0:
            atr_gap = gap / atr
            distance += f" / {atr_gap:.2f} ATR" if atr_gap < 1_000_000 else f" / {atr_gap:.4g} ATR"

    return distance


def _card_htf_text(tags, geometry):
    trend = tags.get("course_htf") or {}
    saved = {item["tf"]: {"LONG": "↑", "SHORT": "↓"}[item["direction"]]
             for item in (geometry.get("htf_contexts") or ())
             if item.get("tf") and item.get("direction") in SIDES}
    htf = " / ".join(f"{frame} {saved.get(frame) or {1: '↑', -1: '↓'}.get(trend.get(frame), '—')}"
                     for frame in ("1h", "4h", "1d") if frame in trend or frame in saved)
    return htf


def _card_alternatives(geometry, level):
    refined = geometry.get("mtf_refined_entry") or {}
    backup = geometry.get("base_on_base") or {}
    alternative = []
    if refined.get("entry") is not None and refined.get("sl") is not None:
        rr_alt = refined.get("rr_net")
        suffix = f" · RR {rr_alt:.2f}" if rr_alt is not None and isfinite(rr_alt) else ""
        alternative.append(f"MTF Entry {level(refined['entry'])} / SL {level(refined['sl'])}{suffix}")
    if backup.get("sl") is not None:
        alternative.append(f"BASE_ON_BASE SL {level(backup['sl'])}")
    return refined, backup, alternative


def _card_flow_label(context, tags):
    lead = tags.get("spot_perp_lead")
    spot_cvd = context.get("spot_cvd_15m")
    perp_cvd = context.get("futures_cvd_15m")
    aligned_label = "Спот и перп сонаправлены"
    if (
        spot_cvd is not None and perp_cvd is not None
        and isfinite(spot_cvd) and isfinite(perp_cvd)
    ):
        if spot_cvd > 0 and perp_cvd > 0:
            aligned_label += " (покупки)"
        elif spot_cvd < 0 and perp_cvd < 0:
            aligned_label += " (продажи)"
    flow_labels = {
        "NO_SPOT": "Нет спота на Binance · Basis к индексу",
        "SPOT_PERP_ALIGNED": aligned_label,
        "SPOT_PERP_DIVERGENT": "Спот и перп разнонаправлены",
    }
    if lead in {"SPOT_PERP_ALIGNED", "SPOT_PERP_DIVERGENT"} and _spot_cvd_is_neutral(spot_cvd, perp_cvd):
        return " · Нейтральный спот"
    return f" · {flow_labels[lead]}" if lead in flow_labels else ""


def _card_context_details(tags, geometry):
    details = ""
    cvd_pattern = tags.get("cvd_pattern")
    if cvd_pattern:
        details += f" · {cvd_pattern}"
    if tags.get("oi_round_trip_80"):
        details += " · OI_ROUND_TRIP_80"
    session_tag = geometry.get("session_tag") or tags.get("session_tag")
    if session_tag:
        details += f" · {session_tag}"
    absorption = tags.get("absorption_ratio")
    if absorption is not None and isfinite(absorption) and absorption >= 0.01:
        details += f" · Abs {absorption:.2f}"
    breadth = tags.get("core_breadth") or {}
    if breadth.get("covered"):
        details += (
            f" · CORE S/R {_percent(breadth.get('support_pct'))} / {_percent(breadth.get('resistance_pct'))}"
        )
    return details


def _card_context_line(context, tags, geometry, htf, direction):
    basis = tags.get("basis")
    funding = tags.get("funding_8h", context.get("funding_8h"))
    f24 = tags.get("funding_cum_24h")
    context_line = (
        f"Course HTF {htf or '—'} · OI15 {_percent(context.get('oi_chg_15m'), signed=True)}"
        f" · CVD S/P {_money(context.get('spot_cvd_15m'), signed=True)} / {_money(context.get('futures_cvd_15m'), signed=True)}"
        f" · Basis {_percent(100 * basis if basis is not None else None)}"
        f" · F8 {_percent(100 * funding if funding is not None else None)}"
    )
    if f24 is not None and isfinite(f24):
        context_line += f" · F24 {_percent(100 * f24, signed=True)}"
    if (tags.get("daily_keltner") or {}).get("touched") and direction == "LONG":
        context_line += " · 1D Keltner ↓"
    context_line += _card_flow_label(context, tags)
    context_line += _card_context_details(tags, geometry)
    return context_line


def _card_logic_version(row):
    logic_ver = row.get("logic_version")
    if logic_ver is None:
        sig_id = str(row.get("signal_id") or "")
        if sig_id.startswith("v") and ":" in sig_id:
            prefix = sig_id[1:].split(":", 1)[0]
            logic_ver = int(prefix) if prefix.isdigit() else SIGNAL_LOGIC_VERSION
        else:
            logic_ver = SIGNAL_LOGIC_VERSION
    return logic_ver


def _card_meta_lines(setup, geometry, refined, backup, logic_ver, vst_risk_usdt, vst_mode, course_metadata):
    metadata = course_metadata or course_delivery_metadata(setup)
    vst_available = metadata["vst_available"]
    meta_parts = [f"v{logic_ver}"]
    score = metadata["course_score"]
    score_line = render_course_score(score, metadata["score_breakdown"]) if score is not None else None
    if geometry.get("counter_trend"):
        meta_parts.append("COUNTER_TREND")
    if refined.get("applied"):
        meta_parts.append("MTF_REFINED")
    if backup.get("applied"):
        meta_parts.append("BASE_ON_BASE")
    if vst_mode == "paused":
        meta_parts.append("Модель · авто-VST на паузе")
    elif vst_available is False:
        meta_parts.append("Модель · нет на BingX VST")
    elif vst_risk_usdt is not None and isfinite(vst_risk_usdt) and vst_risk_usdt > 0:
        risk_num = (
            f"{vst_risk_usdt:.0f}"
            if vst_risk_usdt == int(vst_risk_usdt)
            else f"{vst_risk_usdt:.2f}".rstrip("0").rstrip(".")
        )
        meta_parts.append(f"Риск VST ${risk_num}")
    meta_line = " · ".join(meta_parts)
    return meta_line, score_line


def _card_risks(geometry, tags, logic_ver):
    risks = [label for label, active in (
        ("Контртренд", geometry.get("counter_trend")),
        ("1D Wick Trap", geometry.get("wick_trap_1d")),
        ("ADVERSE_FLUSH_WARN" if logic_ver >= 23 else "ADVERSE_FLUSH_CONTEXT", geometry.get("adverse_flush_context")),
        ("Wall", geometry.get("opposing_wall_warning")),
        ("Funding " + str(tags["funding_window"]) if tags.get("funding_window") in {"PRE_30M", "POST_15M"}
         else "Funding", tags.get("funding_window")),
        (str(tags.get("funding_crowded_tag")), tags.get("funding_crowded_tag")),
        ("CME", geometry.get("weekend_cme_warning") or tags.get("weekend_cme_closed")),
        ("Macro", tags.get("macro_window")),
        (str(tags.get("basis_regime_tag") or "Basis"), tags.get("basis_regime_tag") or tags.get("basis_warning")),
    ) if active]
    return risks


def _finish_course_caption(row, lines, context_line, stop_magnet, risks, tick_size, symbol, tf, direction):
    context_idx = len(lines) - 1
    if caption_units("\n".join(lines)) > 668:
        lines[context_idx] = escape(" · ".join(context_line.split(" · ")[:6]))
    if stop_magnet is not None:
        risks.insert(0, f"SL_BEFORE_LIQ_MAGNET {_pool_price(stop_magnet['price'], tick_size)}")
    if risks:
        lines.append("⚠️ " + " · ".join(escape(risk) for risk in risks))
    if link := terminal_link(symbol, tf=tf, direction=direction, signal_id=row["signal_id"]):
        lines.append(link)
    caption = "\n".join(lines)
    if caption_units(caption) > 750:
        lines.pop(context_idx)
        caption = "\n".join(lines)
    return TelegramBot.trim_caption(caption, limit=750)


def _card_level(value, *, tick_size):
    text = _pool_price(value, tick_size) if value is not None and isfinite(value) else "—"
    return f"<code>{escape(text if len(text) <= 22 else _price(value))}</code>"


def render_course_card(
    row,
    *,
    tick_size=None,
    market_price=None,
    stop_magnet=None,
    vst_risk_usdt: float | None = None,
    vst_mode: str | None = None,
    course_metadata=None,
):
    setup = row.get("setup") or {}
    context = setup.get("context_snapshot") or {}
    geometry = context.get("geometry") or {}
    tags = context.get("context_tags") or {}
    direction = row["direction"] if row["direction"] in SIDES else "—"
    symbol = str(row["symbol"])[:32]
    tf = setup.get("structure_tf")
    tf = tf if tf in {"15m", "1h", "4h", "5m"} else "15m"
    name = SETUPS.get(str(setup.get("setup_kind") or ""), "Сценарий")
    mode = "Вход по рынку / на открытии (next_open)" if setup.get("entry_mode") == "next_open" else "Лимит"
    in_trade = row.get("state") == "IN_TRADE"
    verdict = f"⚠️ УЖЕ В РАБОТЕ / НАБЛЮДЕНИЕ · {mode}" if in_trade else mode
    until = _card_expiry_text(row, setup)
    entry = row.get("entry_price")
    atr = setup.get("structure_atr") or geometry.get("structure_atr")
    distance = _card_entry_distance(in_trade, market_price, entry, atr)

    level = partial(_card_level, tick_size=tick_size)
    levels = " · ".join(f"{label} {level(row.get(key))}" for label, key in (
        ("Entry", "entry_price"), ("SL", "sl_price"), ("TP1", "tp1_price"), ("TP2", "tp2_price"),
    ))
    risk = geometry.get("risk_pct")
    rr = row.get("rr_net")
    rr_text = f"{rr:.2f}" if rr is not None and isfinite(rr) else "—"
    risk_line = f"Риск {_percent(risk)} · RR_net {rr_text}"
    htf = _card_htf_text(tags, geometry)
    freshness = {"WEAKENED": "WATCH", "FRESH": "FRESH", "DOUBLE_TRAP": "DOUBLE_TRAP"}.get(str(geometry.get("freshness") or ""))
    verdict = " · ".join(filter(None, (verdict, freshness, "SNIPER" if geometry.get("sniper_confluence") else None)))
    refined, backup, alternative = _card_alternatives(geometry, level)
    context_line = _card_context_line(context, tags, geometry, htf, direction)
    logic_ver = _card_logic_version(row)
    meta_line, score_line = _card_meta_lines(
        setup, geometry, refined, backup, logic_ver, vst_risk_usdt, vst_mode, course_metadata,
    )
    risks = _card_risks(geometry, tags, logic_ver)
    lines = [
        f"<b>{escape(symbol)} · {escape(tf)} · {escape(direction)} · {name}</b>",
        f"<b>{verdict}</b>" + ("" if in_trade else f" · до {until}{distance}"),
        levels, risk_line, escape(meta_line), *([escape(score_line)] if score_line else []), *alternative, escape(context_line),
    ]
    return _finish_course_caption(row, lines, context_line, stop_magnet, risks, tick_size, symbol, tf, direction)


def _cancel_reason_details(event) -> str | None:
    details = event.get("details_json") or {}
    if isinstance(details, str):
        try:
            details = json.loads(details)
        except ValueError:
            details = {}
    if isinstance(details, dict) and (code := details.get("cancel_reason")):
        reasons = {
            "tp1_35pct_away": "Цена прошла >35% пути к TP1 до входа",
            "expired": "Истёк срок действия плана", "plan_expired": "Истёк срок действия плана",
            "2t_cancel": "Отмена по правилу 2T Cancel", "double_trap_cancel": "Отмена по правилу 2T Cancel",
            "manual": "Ордер отменён вручную", "exchange_cancelled": "Ордер отменён биржей",
        }
        return reasons.get(code, str(code))
    return None


def _translate_trade_event_reason(event) -> str | None:
    if (reason := event.get("reason")) and not (event["kind"] == "ORDER_CANCELLED" and reason == "VST_ENTRY_CANCELLED"):
        translated = VST_REASONS.get(reason, REJECT_REASONS_RU.get(reason))
        if translated is None:
            api_prefix = "BingX VST API code "
            if reason.startswith(api_prefix):
                translated = f"Демо-биржа отклонила запрос (код {reason.removeprefix(api_prefix)})"
            else:
                translated = "Ошибка сверки с демо-биржей" if reason.startswith("VST_") else reason
        return translated
    return None


def render_trade_event_reply(event, *, sibling=None):
    source = "BingX VST · демо" if event["source"] == "bingx_vst" else "Модель · 1m Binance"
    labels = {
        "ENTRY_FILLED": "Вход исполнен", "ENTRY_PARTIAL": "Вход исполнен частично",
        "TP_TOUCHED": "Цена коснулась цели",
        "TP1_PARTIAL": "TP1 · частичная фиксация 50%", "TP_FILLED": "Цель исполнена",
        "TRACK_CLOSED": "Трек закрыт", "PAIR_CLOSED": "Оба трека закрыты", "POSITION_CLOSED": "Позиция закрыта",
        "ORDER_CANCELLED": "Ордер отменён", "MISSED": "Вход пропущен", "EXPIRED": "Срок входа истёк",
        "INVALIDATED": "План отменён", "NO_FILL_CLOSED": "План закрыт без входа",
        "ORDER_OPEN": "Ордер выставлен",
        "ORDER_REJECTED": "Ордер отклонён",
    }
    tracks = {
        "TRACK_A_BE": "A · TP1 + безубыток",
        "TRACK_B_HOLD": "B · удержание",
        "TRACK_C_BE_1R": "C · БУ 1R",
        "TRAP_BE": "TRAP_BE (безубыток)",
    }
    if isinstance(sibling, (list, tuple)):
        siblings = list(sibling)
    else:
        siblings = [sibling] if sibling is not None else []
    kind = "Треки закрыты" if siblings and event["kind"] == "TRACK_CLOSED" else labels.get(event["kind"], event["kind"])
    track = event["track"]
    direction = SIDES.get(event["direction"], "—")
    text = f"<b>{escape(event['symbol'])} · {direction} · {source}</b>\n{escape(kind)}"
    all_tracks = [item for item in (track, *(s.get("track") for s in siblings)) if item]
    if siblings and len(all_tracks) >= 2:
        order = {"TRACK_A_BE": 0, "TRACK_B_HOLD": 1, "TRACK_C_BE_1R": 2}
        ordered = sorted(dict.fromkeys(all_tracks), key=lambda item: (order.get(item, 99), item))
        pair_txt = " + ".join(tracks.get(item, item) for item in ordered)
        text += f" · {escape(pair_txt)}"
    elif track:
        text += f" · {escape(tracks.get(track, track))}"
    if event.get("price") is not None:
        text += f" · {_price(event['price'])}"
    if event["kind"] == "ORDER_CANCELLED":
        if cancellation := _cancel_reason_details(event):
            return text + "\n" + escape(cancellation)
    if (reason := _translate_trade_event_reason(event)) is not None:
        text += f"\n{escape(reason)}"
    return text
