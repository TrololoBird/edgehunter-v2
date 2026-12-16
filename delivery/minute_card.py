"""Telegram text for Binance minute detector events."""

from decimal import Decimal
from html import escape
from math import isfinite

from core.math_utils import round_to_tick
from delivery.course_card import terminal_link
from delivery.tg_bot import TelegramBot
from engine.microstructure import LABELS as ZONE_LABELS

LABELS = {
    "WATCH": "Всплеск оборота",
    "BREAKOUT": "Минутный пробой",
    "FOLLOW_THROUGH": "Продолжение минутного импульса",
    "CONTINUATION": "Повторный пробой после консолидации",
    "CREEPING_DUMP": "Плавное снижение",
    "CREEPING_PUMP": "Плавный импульсный рост",
}


def _tick_price(value, tick_size):
    if tick_size is None or not isfinite(tick_size) or tick_size <= 0:
        return f"{value:.8g}"
    decimals = max(0, -Decimal(str(tick_size)).normalize().as_tuple().exponent)
    return f"{round_to_tick(value, tick_size):.{decimals}f}"


def zone_breakout_batches(candidates, *, now, interval):
    groups = {}
    for candidate in sorted(candidates, key=lambda item: item[1]):
        event = candidate[2]
        groups.setdefault((event["kind"], event["side"]), []).append(candidate)
    for key, group in groups.items():
        cutoff = group[0][1] + interval
        if cutoff <= now:
            yield key, [item for item in group if item[1] <= cutoff]


def render_zone_breakout_batch(kind, side, symbols, btc_change):
    level = "поддержек" if side == "support" else "сопротивлений"
    tickers = escape(", ".join(symbols[:8]))
    return f"⚡ Синхронный {ZONE_LABELS[kind].lower()} {level} по рынку · {len(symbols)} пар ({tickers}) · BTC 15m {btc_change}"


def _zone_breakout_label(kind: str, level_tf: str, side: str) -> str:
    if kind == "DISPLACED":
        return f"Пробой {level_tf} уровня ({side})"
    if kind == "RECLAIMED":
        return f"Ложный пробой {level_tf} уровня (SFP {side})"
    return f"Наблюдение у {level_tf} уровня ({side})"


def _zone_extreme_note(kind, extreme, tick_size, close_px) -> str:
    if extreme is None:
        return ""
    formatted = _tick_price(extreme, tick_size)
    if kind == "DISPLACED" and formatted == close_px:
        return ""
    label = "Сквиз до" if kind == "RECLAIMED" else "Экстремум"
    return f" · {label} {formatted}"


def render_zone_breakout_card(symbol, item, tick_size):
    support = item["side"] == "support"
    side = "поддержки" if support else "сопротивления"
    kind = item["kind"]
    raw_tf = item["level_tf"]
    level_tf = escape(raw_tf)
    level_px = _tick_price(item["support"], tick_size)
    close_px = _tick_price(item["price"], tick_size)
    title = _zone_breakout_label(kind, level_tf, side)
    close_tf = level_tf if kind == "DISPLACED" else "1m"
    note = _zone_extreme_note(kind, item.get("sweep_extreme"), tick_size, close_px)
    body = (
        f"<b>{escape(symbol)} · {title}</b>\n"
        f"Уровень {level_tf}: {level_px} · Закрытие {close_tf}: {close_px}{note}"
    )
    long_side = support if kind != "DISPLACED" else not support
    link_tf = raw_tf if raw_tf in {"1m", "5m", "15m", "1h", "4h", "1d"} else "15m"
    direction = "LONG" if long_side else "SHORT"
    if link := terminal_link(symbol, tf=link_tf, direction=direction):
        body += f"\n{link}"
    return body


def oi_regime(dp5, doi5):
    if abs(doi5) <= 0.3:
        return "Нейтральный OI"
    if dp5 is None:
        return "Режим OI не определён без ΔP 5м"
    if dp5 == 0:
        return "Режим OI не определён при ΔP 5м = 0"
    if dp5 > 0:
        return "Новые лонги" if doi5 > 0 else "Шорт-сквиз"
    return "Новые шорты" if doi5 > 0 else "Лонг-сквиз"


def render_minute_card(row, *, tier1=False):
    changes = " · ".join(
        f"{window}м {row[field]:+.2f}%" if row[field] is not None else f"{window}м нет свечи"
        for window, field in ((1, "dp1"), (5, "dp5"), (15, "dp15"))
    )
    window = "15м" if row["kind"].startswith("CREEPING_") else "1м"
    trades = row["trades"] if row["trades"] is not None else "нет данных"
    level = row.get("level")
    level_line = ""
    if level is not None and row["kind"] == "BREAKOUT":
        side = "Поддержка" if row["direction"] == "SHORT" else "Сопротивление"
        level_line = f"{side} 1m {level:.12g}\n"
    kind_title = LABELS.get(row["kind"], row["kind"])
    if row["kind"] == "BREAKOUT":
        kind_title = "Резкий слив · пробой 1m" if row["direction"] == "SHORT" else "Резкий импульс · пробой 1m"
    body = (
        f"<b>{escape(row['symbol'])} · {kind_title} · {escape(row['direction'])}</b>\n"
        f"Цена: {row['price']:.12g} ({changes})\n"
        f"{level_line}"
        f"Оборот ({window}): {row['turnover']:,.0f} USDT ({row['rvol']:.1f}×)"
        f" · Дельта ({window}): {row['imbalance']:+.1%} · Сделок (1м): {trades}"
    )
    if tier1:
        link = terminal_link(row["symbol"], tf="15m" if row["kind"].startswith("CREEPING_") else "1m", direction=row["direction"])
        return body + "\nНаблюдение за движением" + (f"\n{link}" if link else "")
    oi = _minute_oi_summary(row)
    return (
        f"{body}\nΔOI: {oi}\n"
        "Наблюдение за движением · до постановки в очередь "
        f"{max(0, row.get('send_started_ms', 0) - row.get('received_ms', 0)) / 1000:.1f} с"
    )


def _minute_oi_summary(row) -> str:
    if row.get("oi_error"):
        return escape(row["oi_error"])
    values = [f"{label} {value:+.2f}%" for name, label in (("oi5", "5м"), ("oi15", "15м"), ("oi1h", "1ч"))
              if (value := row.get(name)) is not None]
    if row.get("oi5") is not None:
        values.append(oi_regime(row["dp5"], row["oi5"]))
    return " · ".join(values) or "нет свежих данных"


def _signed_usd(value):
    if value is None or not isfinite(value):
        return "—"
    abs_val = abs(value)
    sign = "+\u2060$\u2060" if value >= 0 else "-\u2060$\u2060"
    if abs_val >= 1_000_000:
        return f"{sign}{abs_val / 1_000_000:.2f}M"
    if abs_val >= 1_000:
        return f"{sign}{abs_val / 1_000:.0f}k"
    return f"{sign}{abs_val:.0f}"


def _signed_pct(value, decimals=2):
    if value is None or not isfinite(value):
        return "—"
    prefix = "+\u2060" if value >= 0 else "-\u2060"
    return f"{prefix}{abs(value):.{decimals}f}%"


def _signed_num(value, decimals=2):
    if value is None or not isfinite(value):
        return "—"
    prefix = "+\u2060" if value >= 0 else "-\u2060"
    return f"{prefix}{abs(value):.{decimals}f}"


def _macro_rebound_pair_line(pair_status, pair_symbol) -> str | None:
    if not isinstance(pair_status, dict) or not (pair_status.get("pair_symbol") or pair_symbol):
        return None
    p_sym = escape(str(pair_status.get("pair_symbol") or pair_symbol))
    p_rec = pair_status.get("reclaim_ratio")
    p_rec_txt = f"{p_rec * 100:.0f}%" if isinstance(p_rec, (int, float)) and isfinite(p_rec) else "—"
    p_spot = _signed_usd(pair_status.get("delta_cvd_spot"))
    if pair_status.get("synced"):
        return f"Пара {p_sym}: синхронно (Reclaim {p_rec_txt} · ΔCVD spot {p_spot})"
    p_phase = escape(str(pair_status.get("phase") or "IDLE"))
    return f"Пара {p_sym} ({p_phase}): Reclaim {p_rec_txt} · ΔCVD spot {p_spot}"


def _macro_impulse_line(get):
    imp_parts = []
    if get("dp_15m") is not None:
        imp_parts.append(f"15м {_signed_pct(get('dp_15m'))}")
    if get("dp_30m") is not None:
        imp_parts.append(f"30м {_signed_pct(get('dp_30m'))}")
    if get("price_z_30m") is not None:
        imp_parts.append(f"z30 {get('price_z_30m'):+.2f}")
    return "Пролив: " + (" · ".join(imp_parts) if imp_parts else "—")


def render_macro_rebound_card(event) -> str:
    """Render concise V-rebound Telegram HTML card capped at 750 caption units."""
    get = event.get if isinstance(event, dict) else lambda k, d=None: getattr(event, k, d)
    symbol = escape(str(get("symbol") or ""))
    pair_symbol = get("pair_symbol")
    subtype = str(get("subtype") or "SINGLE_V_REBOUND")
    if subtype == "SYNC_V_REBOUND" and pair_symbol:
        header = f"🟢 <b>SYNC V-REBOUND · {symbol} + {escape(str(pair_symbol))}</b>"
    elif subtype == "SINGLE_V_REBOUND":
        header = f"🔵 <b>V-REBOUND · {symbol} (одиночный)</b>"
    else:
        header = f"🟡 <b>{escape(subtype)} · {symbol}</b>"

    entry_px = get("entry_price")
    f_high = get("flush_high")
    f_low = get("flush_low")
    bounce = get("bounce_pct")
    reclaim = get("reclaim_ratio")
    line_price = (
        f"Цена: {entry_px:,.1f} · Flush {f_high:,.1f}→{f_low:,.1f} · "
        f"Отскок {_signed_pct(bounce)} · Reclaim {reclaim * 100:.0f}%"
    ).replace(",", "\u00a0")

    line_imp = _macro_impulse_line(get)

    line_flow = (
        f"ΔCVD spot/perp: {_signed_usd(get('delta_cvd_spot'))} / {_signed_usd(get('delta_cvd_perp'))} · "
        f"ΔOI flush/bounce: {_signed_pct(get('oi_flush_chg_pct'))} / {_signed_pct(get('oi_bounce_chg_pct'))}"
    )

    spread = f"{get('spread_bps'):.2f} bps" if get("spread_bps") is not None else "—"
    line_book = (
        f"OBI bin/bx: {_signed_num(get('obi_binance'))} / {_signed_num(get('obi_bingx'))} · "
        f"Spread {spread}"
    )

    lines = [header, line_price, line_imp, line_flow, line_book]
    if pair_line := _macro_rebound_pair_line(get("pair_status"), pair_symbol):
        lines.append(pair_line)

    tags = get("tags") or ()
    if tags:
        lines.append("Теги: " + escape(", ".join(str(t) for t in tags[:6])))
    lines.append("Наблюдение V_REBOUND · ручной контекст (без авто-торговли)")
    link = terminal_link(str(get("symbol") or ""), direction="LONG")
    if link:
        return TelegramBot.trim_caption("\n".join(lines), limit=750 - len(link) - 1) + "\n" + link
    return TelegramBot.trim_caption("\n".join(lines), limit=750)


_PUMP_DUMP_TAG_LABELS = {
    "EARLY_IGNITION": "ранний импульс",
    "LATE_OI_MEATGRINDER": "поздний разгон на ликвидациях",
    "SQUEEZE_FUEL_ACTIVE": "активное топливо сквиза",
    "FUEL_EXHAUSTED": "топливо сквиза исчерпано",
    "RE_IGNITION_WATCH": "наблюдение повторного импульса",
    "POST_PUMP_BLEED": "сползание после пампа",
    "UNSUPPORTED_PUMP": "без поддержки OI и спота",
    "STRUCTURAL_PUMP": "поддержка OI/спота",
    "CLIMAX_SHORT_WATCH": "перегрев у кульминации",
    "SHORT_TRIGGER": "подтверждение слома",
    "SHORT_BUILDUP_DUMP": "набор шортов",
    "LIQUIDATION_CASCADE": "каскад ликвидаций",
    "NEAR_OVERHEAD_RES": "сопротивление ≤5% выше",
}

_FUNDING_WINDOW_LABELS = {
    "PRE_30M": "до фандинга до 30 мин",
    "POST_15M": "после фандинга до 15 мин",
}


def render_pump_dump_card(pd_sig, state=None, *, tick_size=None) -> str:
    """Render human-readable Pump/Dump radar card with zero raw enums and single OI source."""
    symbol = escape(str(getattr(pd_sig, "symbol", "")))
    sig_type = str(getattr(pd_sig, "signal_type", ""))
    if sig_type in {"EARLY_IGNITION", "PUMP_EXHAUSTION"}:
        # These observations do not confirm a break in the separate BSE geometry.
        state = None
    rules = tuple(getattr(pd_sig, "rules_matched", ()) or ())
    state_tags = tuple(getattr(state, "tags", ()) or ()) if state is not None else ()
    all_tags = tuple(dict.fromkeys((*rules, *state_tags)))
    pump_pct = getattr(pd_sig, "pump_pct_from_base", 0.0) or 0.0
    oi_chg = getattr(pd_sig, "oi_chg_15m", None)
    perp_delta = getattr(pd_sig, "perp_norm_delta_15m", None)
    spot_delta = getattr(pd_sig, "spot_norm_delta_15m", None)
    has_oi_cvd_support = (oi_chg is not None and oi_chg > 0.0) and (
        (perp_delta is not None and perp_delta > 0.0) or (spot_delta is not None and spot_delta > 0.0)
    )
    unsupported = not has_oi_cvd_support and (
        "UNSUPPORTED_PUMP" in all_tags or (pump_pct >= 30.0 and (oi_chg is None or oi_chg <= 0.0))
    )

    if sig_type == "PRE_PUMP_COMPRESSION":
        lo = getattr(state, "range_low", 0.0) if state is not None else 0.0
        hi = getattr(state, "range_high", 0.0) if state is not None else 0.0
        lines = [
            f"<b>{symbol} · Сжатие перед импульсом · Наблюдение</b>",
            f"Диапазон: {lo:.6g}–{hi:.6g}",
        ]
        human_tags = [_PUMP_DUMP_TAG_LABELS[t] for t in all_tags if t in _PUMP_DUMP_TAG_LABELS]
        if human_tags:
            lines.append("Контекст: " + escape(", ".join(human_tags[:3])))
        return TelegramBot.trim_caption("\n".join(lines), limit=750)

    shadow_titles = {
        "PUMP_EXHAUSTION_SHORT": "Истощение пампа · SHORT",
        "PUMP_CONTINUATION_LONG": "Продолжение пампа · LONG",
        "DUMP_REBOUND_LONG": "Отскок дампа · LONG",
        "DUMP_CONTINUATION_SHORT": "Продолжение дампа · SHORT",
    }
    shadow = getattr(pd_sig, "pump_trade_plan", None)
    if sig_type in shadow_titles and shadow and shadow.get("shadow"):
        def level(key):
            return _tick_price(shadow[key], tick_size)
        funding = getattr(pd_sig, "funding_8h_norm", None)
        funding_text = f"{funding * 100:+.3f}%" if funding is not None else "н/д"
        oi_text = f"{oi_chg:+.2f}%" if oi_chg is not None else "н/д"
        lines = [
            f"<b>{symbol} · {shadow_titles[sig_type]}</b>",
            "<b>SHADOW · без авто-входа VST</b>",
            f"Entry {level('entry_price')} · SL {level('sl_price')}",
            f"TP1 {level('tp1_price')} · TP2 {level('tp2_price')}",
            f"Риск {shadow['risk_pct']:.2f}% · RR net {shadow['rr_net']:.2f}",
            f"VWAP {level('imp_vwap')} · POC {level('imp_poc')}",
            f"ΔOI 15m {oi_text} · Funding 8h {funding_text}",
        ]
        link = terminal_link(pd_sig.symbol, tf="15m", direction=pd_sig.direction, signal_id=pd_sig.signal_id)
        return "\n".join([*lines, link] if link else lines)

    action_line = None
    squeeze_active = "SQUEEZE_FUEL_ACTIVE" in all_tags
    if sig_type == "IGNITION":
        header = f"🚀 <b>{symbol} · Импульс 5m (IGNITION) · LONG-радар</b>"
        action_line = "Импульс 5m: прорыв с объёмом ≥5×, ростом OI и положительной дельтой"
    elif sig_type == "EARLY_IGNITION":
        header = f"🚀 <b>{symbol} · Старт разгона · LONG-радар</b>"
        action_line = "Старт разгона: подтверждён объёмом, ростом OI и положительным CVD"
    elif sig_type == "CONTINUATION_LONG":
        header = f"📈 <b>{symbol} · Откат на продолжение · LONG-план</b>"
        action_line = "Здоровый откат на падающем объёме с удержанием OI"
    elif sig_type == "SQUEEZE_WARNING":
        header = f"⚠️ <b>{symbol} · Активный шорт-сквиз · Защита</b>"
        action_line = "Активный шорт-сквиз: не шортить до расчёта фандинга и разворота OI/CVD"
    elif sig_type == "PUMP_EXHAUSTION":
        header = f"🔻 <b>{symbol} · Истощение пампа · SHORT-радар</b>"
        action_line = (
            "Признаки истощения смешанные, риск сквиза сохраняется."
            if squeeze_active else "Есть признаки истощения."
        ) + " Бот продолжает наблюдение и проверяет слом на закрытии 15m."
    elif sig_type == "DUMP_START":
        header = f"🔻 <b>{symbol} · Старт дампа (5m) · Контекст разворота</b>"
        action_line = "Слом локальной структуры 5m · контекст разворота (без авто-лимитника)"
    elif sig_type == "LOCAL_IMPULSE_INVALIDATION":
        header = f"⚠️ <b>{symbol} · Локальная отмена импульса · Раннее предупреждение</b>"
        action_line = "Закрытие 15m ниже локального свинга отмены при сохранённой старшей базе"
    elif sig_type == "DUMP_CONFIRMATION":
        if "MSS_BEAR" in all_tags or "SHORT_TRIGGER" in all_tags:
            header = f"🔻 <b>{symbol} · Подтверждённый слом пампа · SHORT</b>"
            action_line = "Подтверждённый слом структуры 15m (MSS + негативный поток)"
        else:
            header = f"🔻 <b>{symbol} · Самостоятельный слив 15m · Наблюдение</b>"
            action_line = "Самостоятельный 15m-слив без предшествующего пампа"
    elif sig_type == "BSE_SHORT":
        header = f"🔻 <b>{symbol} · BSE-SHORT · SHADOW · наблюдение</b>"
    elif sig_type == "MARKET_DUMP_BREAKDOWN":
        header = f"🔻 <b>{symbol} · Самостоятельный слив 15m · Наблюдение</b>"
        action_line = "Самостоятельный пробой вниз на закрытии 15m"
    elif sig_type in {"CLIMAX_WARNING", "CLIMAX_SHORT_WATCH"}:
        header = f"🔥 <b>{symbol} · Кульминация роста · Наблюдение в шорт</b>"
    elif unsupported:
        header = f"⚠️ <b>{symbol} · Перегретый памп (без поддержки OI/спота) · Наблюдение</b>"
    elif sig_type in {"ORGANIC_OR_RESTART_EXPANSION", "EARLY_EXPANSION"}:
        header = f"🚀 <b>{symbol} · Разгон импульса · Наблюдение</b>"
    elif sig_type == "LATE_OVEREXTENDED_PUMP":
        header = f"⚠️ <b>{symbol} · Перегретый памп · Наблюдение</b>"
    elif sig_type == "STRUCTURAL_PUMP":
        header = f"📈 <b>{symbol} · Структурный рост · Наблюдение</b>"
    elif sig_type == "SHAKEOUT_CONTINUATION":
        header = f"⚡ <b>{symbol} · Вытряхивание и продолжение · Наблюдение</b>"
    elif sig_type == "SHORT_TRIGGER":
        header = f"🔻 <b>{symbol} · Слом пампа · Наблюдение в шорт</b>"
    else:
        header = f"<b>{symbol} · Памп/Дамп радар · Наблюдение</b>"

    price_last = getattr(pd_sig, "price_last", 0.0) or 0.0
    rvol = getattr(pd_sig, "rvol_15m", 0.0) or 0.0
    f8_raw = getattr(pd_sig, "funding_8h_norm", None)
    f8 = _signed_pct(f8_raw * 100.0, decimals=3) if f8_raw is not None else "—"
    oi15 = _signed_pct(oi_chg, decimals=2)
    score = getattr(pd_sig, "soft_score", None)
    win_label = _FUNDING_WINDOW_LABELS.get(str(getattr(pd_sig, "funding_window_tag", "")))

    meta_parts = []
    if isinstance(score, int) and score > 0:
        meta_parts.append(f"Подтверждений: {score}")
    if win_label:
        meta_parts.append(win_label)
    human_tags = [_PUMP_DUMP_TAG_LABELS[t] for t in all_tags if t in _PUMP_DUMP_TAG_LABELS and not (unsupported and t == "UNSUPPORTED_PUMP")]
    if human_tags:
        meta_parts.append(", ".join(human_tags[:3]))

    def _px(val):
        return _tick_price(val, tick_size) if tick_size is not None else f"{val:.6g}"

    lines = [
        header,
        f"Цена: {_px(price_last)} · Движение от базы: {_signed_pct(pump_pct, decimals=1)} · RVOL: {rvol:.2f}×",
        f"Признаки детектора · ΔOI 15m (Binance): {oi15} · Фандинг 8h: {f8}",
    ]
    mss_lvl = getattr(pd_sig, "macro_invalidation", None) or getattr(pd_sig, "mss_level", None)
    local_lvl = getattr(pd_sig, "local_invalidation", None)
    hl_5m = getattr(pd_sig, "local_hl_5m", None) or (getattr(state, "local_hl_5m", None) if state is not None else None)
    def _valid_plan(candidate):
        return (
            candidate
            if isinstance(candidate, dict)
            and bool(candidate.get("valid", True))
            and not str(candidate.get("status") or "").startswith("INFO")
            else None
        )

    plan = None
    if sig_type != "DUMP_START":
        plan = (
            _valid_plan(getattr(pd_sig, "pump_trade_plan", None))
            or _valid_plan(getattr(pd_sig, "backside_short_plan", None))
            or _valid_plan(getattr(state, "pump_trade_plan", None))
            or _valid_plan(getattr(state, "backside_short_plan", None))
        )
    if sig_type == "BSE_SHORT" and plan and plan.get("shadow") is True:
        entry, stop, target = (plan.get(key) for key in ("entry_price", "sl_price", "tp1_price"))
        if all(isinstance(value, (int, float)) and isfinite(value) and value > 0
               for value in (entry, stop, target)):
            lines.append(f"Виртуальные уровни · Entry {_px(entry)} · SL {_px(stop)} · TP {_px(target)}")
    if sig_type == "IGNITION":
        base_lvl = getattr(state, "base_price", None) if state is not None else mss_lvl
        high_lvl = getattr(state, "impulse_high", None) if state is not None else None
        if base_lvl and high_lvl:
            lines.append(f"Тип плана: IGNITION 5m · База {_px(base_lvl)} · Пик {_px(high_lvl)}")
        if "NEAR_OVERHEAD_RES" in all_tags:
            lines.append("⚠️ Контекст: рядом сопротивление (≤5%) старшего ТФ")
    if sig_type in {"LOCAL_IMPULSE_INVALIDATION", "PUMP_EXHAUSTION", "CLIMAX_WARNING", "CLIMAX_SHORT_WATCH", "DUMP_CONFIRMATION", "DUMP_START", "CONTINUATION_LONG"}:
        mss_txt = _px(mss_lvl) if (mss_lvl is not None and isfinite(mss_lvl) and mss_lvl > 0) else None
        local_txt = _px(local_lvl) if (local_lvl is not None and isfinite(local_lvl) and local_lvl > 0) else None
        hl5_txt = _px(hl_5m) if (hl_5m is not None and isfinite(hl_5m) and hl_5m > 0) else None
        if sig_type in {"DUMP_START", "PUMP_EXHAUSTION"} and hl5_txt is not None:
            lines.append(f"Слом 5m HL: {hl5_txt}")
        elif sig_type != "CONTINUATION_LONG" and local_txt is not None and local_txt != mss_txt and price_last > 0:
            dist_local = (local_lvl - price_last) / price_last * 100.0
            lines.append(f"Локальная отмена импульса: {local_txt} ({_signed_pct(dist_local, decimals=1)})")
        if mss_txt is not None and price_last > 0 and sig_type not in {"DUMP_START", "CONTINUATION_LONG"}:
            dist_mss = (mss_lvl - price_last) / price_last * 100.0
            lines.append(f"Слом старшей структуры: {mss_txt} ({_signed_pct(dist_mss, decimals=1)})")
        if sig_type in {"DUMP_START", "PUMP_EXHAUSTION", "CONTINUATION_LONG"} and isinstance(plan, dict) and plan.get("sl_price"):
            ez_lo, ez_hi = plan.get("entry_zone_low"), plan.get("entry_zone_high")
            entry_txt = f"{_px(ez_lo)}–{_px(ez_hi)}" if ez_lo and ez_hi and ez_lo != ez_hi else _px(plan.get("entry_price") or ez_lo)
            rr2 = plan.get("rr_tp2")
            rr_txt = f"{rr2:.2f}" if isinstance(rr2, (int, float)) else "—"
            plan_kind = plan.get("plan_kind")
            if plan_kind == "CONTINUATION_LONG":
                model = "Micro Pullback" if plan.get("model_kind") == "MICRO_PULLBACK" else "TC Fibs OTE"
                plan_title = f"Тип плана: {model} (LONG)"
            else:
                plan_title = "Тип плана: Backside Short (откат/OTE)"
            lines.append(
                f"{plan_title} · Entry {entry_txt} · SL {_px(plan['sl_price'])} · "
                f"TP1 {_px(plan['tp1_price'])} · TP2 {_px(plan['tp2_price'])} · RR {rr_txt}"
            )
            dd_pct = plan.get("drawdown_from_high_pct")
            if plan.get("status") == "WAIT_PULLBACK_OTE" or (isinstance(dd_pct, (int, float)) and dd_pct >= 25.0):
                lines.append(f"Импульс ушёл (-{abs(float(dd_pct or 0.0)):.0f}% от пика) — в рынок не бить, ждать откат в OTE")
                action_line = None
            elif plan.get("status") == "INFO_LOW_RR":
                lines.append("Инфо-план: RR ниже порога, без триггера входа")
                action_line = None
    if sig_type in {"LOCAL_IMPULSE_INVALIDATION", "PUMP_EXHAUSTION", "CLIMAX_WARNING", "CLIMAX_SHORT_WATCH",
                    "DUMP_CONFIRMATION", "DUMP_START", "CONTINUATION_LONG", "MARKET_DUMP_BREAKDOWN"} and (
        (f8_raw is not None and f8_raw <= -0.003) or squeeze_active
    ):
        lines.append("Риск сквиза: высокий (отрицательный фандинг / топливо сквиза)")
    if action_line:
        lines.append(action_line)
    if meta_parts:
        lines.append(" · ".join(meta_parts))
    link = terminal_link(str(getattr(pd_sig, "symbol", "")), tf="15m",
                         direction=getattr(pd_sig, "direction", None),
                         signal_id=getattr(pd_sig, "signal_id", None))
    body = TelegramBot.trim_caption("\n".join(lines), limit=750 - len(link) - 1 if link else 750)
    return f"{body}\n{link}" if link else body


def render_market_dump_batch(signals, *, btc_dp15: float | None = None) -> str:
    """Render anti-spam summary card when >= 3 coins dump simultaneously."""
    ordered = sorted(
        signals,
        key=lambda s: (abs(getattr(s, "pump_pct_from_base", 0.0) or 0.0), getattr(s, "rvol_15m", 0.0) or 0.0),
        reverse=True,
    )
    btc_str = f" · BTC 15m: {_signed_pct(btc_dp15, decimals=2)}" if btc_dp15 is not None else ""
    lines = [f"🌊 <b>Синхронный слив рынка · {len(ordered)} пар</b>{btc_str}"]
    for sig in ordered[:5]:
        sym = escape(str(getattr(sig, "symbol", "")))
        move = _signed_pct(getattr(sig, "pump_pct_from_base", 0.0) or 0.0, decimals=1)
        rvol = getattr(sig, "rvol_15m", 0.0) or 0.0
        oi15 = _signed_pct(getattr(sig, "oi_chg_15m", None), decimals=1)
        rules = tuple(getattr(sig, "rules_matched", ()) or ())
        if "LIQUIDATION_CASCADE" in rules:
            mech = "ликвидации"
        else:
            mech = "набор шортов" if "SHORT_BUILDUP_DUMP" in rules else "слив"
        lines.append(f"• <b>{sym}</b>: {move} · RVOL {rvol:.1f}× · ΔOI {oi15} ({mech})")
    if len(ordered) > 5:
        lines.append(f"И ещё {len(ordered) - 5} пар в том же окне.")
    lines.append("Антиспам-сводка · наблюдение без авто-торговли")
    return TelegramBot.trim_caption("\n".join(lines), limit=750)
