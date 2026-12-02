"""Render structural plans and their saved passive context."""

from decimal import Decimal
from html import escape
from math import isfinite

from core.math_utils import round_to_tick
from engine.coin_state import merge_liquidity_pools, pool_role
from strategies.fsm import REJECT_REASONS_RU


SETUPS = {"PP_EARLY": "Ранний ПП", "PP_TRUE": "Истинный ПП", "STOP_VOLUME": "Стоповый объём",
          "FLIP_POC": "Зеркальный POC", "RANGE": "Диапазон", "POC": "POC"}
SOURCES = {"structure": "структура", "range_boundary": "граница диапазона", "pivot_wick": "тень ПП",
           "fixed_ohlcv_profile": "профиль", "atr_capped_parent": "база ATR", "local_break_swing": "свинг слома",
           "zone": "зона", "range": "диапазон", "swing": "свинг", "trend": "тренд"}
PHASES = {"COMPRESSION": "Сжатие", "IGNITION": "Импульс", "EXPANSION": "Разгон",
          "SHAKEOUT": "Откат", "CLIMAX": "Кульминация", "DUMP": "Слив"}
SIDES = {"LONG": "Лонг", "SHORT": "Шорт"}
VST_REASONS = {
    "VST_CONTRACT_UNAVAILABLE": "Контракт отсутствует на демо-счёте",
    "VST_CONTRACT_OPEN_RESTRICTED": "Открытие по контракту ограничено",
    "VST_SYMBOL_BUSY": "По инструменту уже есть демо-позиция или ордер",
    "VST_GEOMETRY_OR_SIZE": "Цена или объём не соответствуют требованиям контракта",
    "VST_GEOMETRY_REJECTED": "Уровни сделки не соответствуют требованиям контракта",
    "VST_TOO_CLOSE_TO_TP1": "Цена BingX прошла больше 45% пути от входа до TP1",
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
    "VST_EXIT_ORDER_UNCONFIRMED": "Биржа не подтвердила ордер на выход",
    "VST_EXIT_UNCONFIRMED": "Выход не подтверждён",
    "VST_POSITION_FLAT_UNATTRIBUTED": "Позиция закрыта, исполнения выхода не сверены",
    "VST_POSITION_ID_MISSING": "Биржа не вернула идентификатор позиции",
    "VST_POSITION_QTY_MISMATCH": "Объём позиции расходится с исполнениями",
    "VST_STOP_CROSSED": "Цена прошла уровень стопа",
    "VST_STOP_PENDING_CONFIRMATION": "Стоп ожидает подтверждения биржи",
    "VST_TP_PENDING_CONFIRMATION": "Цели ожидают подтверждения биржи",
    "VST_ENTRY_CANCELLING_FOR_EXIT": "Остаток входного ордера отменяется перед выходом",
    "VST_PROTECTION_UNCONFIRMED": "Защитные ордера ожидают подтверждения биржи",
}


def _percent(value, *, signed=False):
    if value is None or not isfinite(value):
        return "—"
    if abs(value) < .005:
        return "0.00%"
    return f"{value:+.2f}%" if signed else f"{value:.2f}%"


def _price(value):
    return f"{value:.8g}" if value is not None else "—"


def _pool_price(value, tick_size):
    if value is None or tick_size is None or not isfinite(tick_size) or tick_size <= 0:
        return _price(value)
    decimals = max(0, -Decimal(str(tick_size)).normalize().as_tuple().exponent)
    return f"{round_to_tick(value, tick_size):.{decimals}f}"


def _money(value, *, signed=False):
    if value is None or not isfinite(value):
        return "—"
    sign = "-" if value < 0 else "+" if signed and value > 0 else ""
    amount = abs(value)
    for scale, unit, digits in ((1e9, "B", 2), (1e6, "M", 2), (1e3, "K", 1), (1, "", 2)):
        if amount >= scale or scale == 1:
            text = f"{amount / scale:.{digits}f}".rstrip("0").rstrip(".")
            return f"{sign}${text}{unit}"


def _source(source):
    if not source:
        return "—"
    return escape(" ".join(str(SOURCES.get(source[key], source[key])) for key in ("kind", "tf") if source.get(key)))


def with_market_context(body, ctx, *, include_events=False, anomalies=()):
    oi = ctx.get("oi_chg_15m")
    parts = []
    phase = PHASES.get(ctx.get("phase"))
    if phase:
        parts.append(f"Фаза {phase}")
    parts.append(f"ΔOI 15m {_percent(oi, signed=True)}")
    magnet_levels = tuple(ctx.get(key) or {} for key in ("bottom_magnet", "top_magnet"))
    if any(level.get("price") is not None for level in magnet_levels):
        magnets = " / ".join(_price(level.get("price")) for level in magnet_levels)
        has_hl = any("hyperliquid_fact" in (level.get("layers") or ()) for level in magnet_levels)
        magnet_source = "HL" if has_hl else "оценка OI"
        parts.append(f"Магниты [{magnet_source}] {magnets}")
    event_line = ""
    if include_events:
        names = {"RECLAIMED": "SFP", "DISPLACED": "Пробой", "BREAKOUT": "Пробой 1m",
                 "FOLLOW_THROUGH": "Импульс", "CONTINUATION": "Продолжение",
                 "CREEPING_PUMP": "Плавный рост", "CREEPING_DUMP": "Плавное снижение"}

        def events(key):
            distinct = dict.fromkeys(names.get(item["kind"], item["kind"])
                                     for item in ctx.get(key, ()) if item.get("kind") not in (None, "WATCH"))
            return ", ".join(escape(label) for label in list(distinct)[:3])

        impulses = events("minute_impulses")
        breakouts = events("breakout_watch")
        event_line = f"\nПробои: {breakouts or '—'} · Импульсы: {impulses or '—'}"
    labels = {"price_z": "Цена", "oi_qty_5m_z": "OI 5m"}
    if anomalies:
        summary = " · ".join(f"{labels[item['kind']]} z={item['z_score']:+.2f}" for item in anomalies)
        event_line += f"\nАномалии 30 мин: {summary}"
    return (
        f"{body}\n<b>Рыночный фон</b>\n"
        f"{' · '.join(parts)}\n"
        f"ΔCVD 15m spot/perp: {_money(ctx.get('spot_cvd_15m'), signed=True)} / "
        f"{_money(ctx.get('futures_cvd_15m'), signed=True)}{event_line}"
    )


def render_course_card(row, *, anomalies=(), tick_size=None):
    setup = row.get("setup") or {}
    ctx = setup.get("context_snapshot") or {}
    geometry = ctx.get("geometry") or {}
    kind = setup.get("setup_kind") or row["strategy_id"]
    name = escape(SETUPS.get(kind, "Торговый сценарий"))
    tf = escape(setup.get("structure_tf") or "—")
    badge = " [HOT · без WS-стакана/деривативов]" if ctx.get("universe") == "hot_degraded" else ""
    if tf == "5m":
        badge += " [SCALP 5m]"
    fill = row.get("entry_fill_px")
    status = ("🔵 МОДЕЛЬНЫЙ ВХОД УЖЕ ЗАФИКСИРОВАН" if row.get("state") == "IN_TRADE" else
              "⚡ ВХОД НА ОТКРЫТИИ" if setup.get("entry_mode") == "next_open" else "⏳ ЛИМИТНЫЙ ПЛАН")
    fill_line = f" · модельный вход {_price(fill)}" if fill is not None else ""
    rr = geometry.get("rr", row.get("rr_net"))
    target_rr = f"{rr:.2f}" if rr is not None else "—"
    rr_label = "Net R:R" if row.get("cost_pct", 0) else "R:R"
    tp1_rr = geometry.get("tp1_rr")
    tp1_source = geometry.get("tp1_source") or {}
    if tp1_source.get("kind") == "1.5R":
        tp1_label = f"базовый {tp1_rr:.2f}R" if tp1_rr is not None else "базовый 1.5R"
    else:
        tp1_label = _source(tp1_source) + (f", {tp1_rr:.2f}R" if tp1_rr is not None else "")
    extended = ""
    if geometry.get("swing_extended"):
        distance = geometry.get("tp2_dist_atr")
        extended = f" · дальняя цель ({distance:.1f} ATR)" if distance is not None else " · дальняя цель"
    factors = []
    for key, label in (("rsi_divergence", "RSI"), ("macd_line_divergence", "MACD линия"),
                       ("macd_hist_divergence", "MACD гистограмма")):
        value = ctx.get(key)
        if value:
            name_ru = "конвергенция" if value.endswith("bullish") else "дивергенция"
            factors.append(f"{label}: {'скрытая ' if value.startswith('hidden_') else ''}{name_ru}")
    if ctx.get("bb_squeeze"):
        rank = ctx.get("bb_width_percentile")
        factors.append(f"Сжатие BB (p{rank})" if rank is not None else "Сжатие BB")
    for key in ctx.get("ma200_confluence", ()):
        average = "EMA200" if key.startswith("ema") else "SMA200"
        if "_entry_" in key:
            factors.append(f"Опора {average} (вход, {ctx[key]:.2f} ATR)")
        else:
            anchor = "TP1" if "_tp1_" in key else "TP2"
            side = "Сопротивление" if row["direction"] == "LONG" else "Поддержка"
            factors.append(f"{side} / Цель {average} ({anchor}, {ctx[key]:.2f} ATR)")
    if geometry.get("wick_trap_1d"):
        factors.append("Контекст 1d: внутри дневной свечи (риск ловушки ТФ)")
    contexts = geometry.get("htf_contexts") or ([geometry["htf_context"]] if geometry.get("htf_context") else [])
    htf = " / ".join(f"{item['tf']} {SIDES.get(item['direction'], '—')}" for item in contexts)
    bounds = setup.get("zone_bounds")
    low, high = bounds if isinstance(bounds, (list, tuple)) and len(bounds) == 2 else (
        geometry.get("value_low"), geometry.get("value_high"),
    )
    protection = escape(SOURCES.get(geometry.get("protection_source"), "—"))
    boundary = geometry.get("protective_boundary")
    liquidity = ctx.get("liquidity") or {}
    signals = []
    sign = 1 if row["direction"] == "LONG" else -1
    atr = (geometry.get("stop_buffer") or 0) / (geometry.get("stop_buffer_atr") or .25)
    tick_size = liquidity.get("tick_size") or tick_size
    low_text, high_text = _pool_price(low, tick_size), _pool_price(high, tick_size)
    zone = low_text if low_text == high_text else f"{low_text}–{high_text}"
    cancellation = f" · Отмена: 2 тела за {_pool_price(boundary, tick_size)}" if boundary is not None else ""
    risk_pct, risk_atr = geometry.get("risk_pct"), geometry.get("risk_atr")
    risk = f" · Риск {_percent(risk_pct)} / {risk_atr:.2f} ATR" if risk_pct is not None and risk_atr is not None else ""
    pool_labels = {"squeeze_to_stop": "Риск сквиза к SL", "stop_sweep": "Риск прокола стопа",
                   "near_entry": "Пул у входа"}
    pool_priority = {"stop_sweep": 0, "squeeze_to_stop": 1, "near_entry": 2}
    pools = []
    for pool in merge_liquidity_pools(liquidity.get("pools", ()), .25 * atr):
        role = pool_role(pool, row["entry_price"], row["sl_price"], sign, atr)
        if role in pool_labels:
            pools.append((pool_priority[role], -pool["touches"], pool["price"], pool["kind"], role))
    for _, touches, price, kind, role in sorted(pools)[:2]:
        signals.append(f"{pool_labels[role]}: {kind} {_pool_price(price, tick_size)} ({-touches} свингов)")
    stop_side = "bid" if sign > 0 else "ask"
    for wall in liquidity.get("walls", ()):
        if len(signals) == 2:
            break
        distance = sign * (wall["price"] - row["entry_price"])
        if wall["side"] == stop_side and distance < 0:
            role = "Защита"
        elif wall["side"] != stop_side and distance > 0:
            role = "Препятствие у цели"
        else:
            continue
        signals.append(f"{role}: {wall['side'].upper()} {_money(wall['notional_usd'])} на {_price(wall['price'])}")
    liquidity_line = "\n" + "\n".join(signals) if signals else ""
    body = (
        f"<b>{escape(row['symbol'])} · {name} · {tf} · {escape(SIDES.get(row['direction'], '—'))}{badge}</b>\n"
        f"<b>{status}</b>{risk}\n"
        f"Вход: {_price(row['entry_price'])}{fill_line} · Зона: {zone}\n"
        f"SL: {_price(row['sl_price'])}{cancellation} · Защита {protection}\n"
        f"TP1: {_price(row['tp1_price'])} ({tp1_label}) · "
        f"TP2: {_price(row['tp2_price'])} ({_source(geometry.get('tp2_source'))}, {rr_label} {target_rr}){extended}\n"
        f"HTF: {escape(htf or '—')}"
    )
    summary = with_market_context(body, ctx, include_events=True, anomalies=anomalies)
    return summary + f"\n<b>Факторы курса</b>\n{' · '.join(factors) or '—'}" + liquidity_line


def render_trade_event_reply(event):
    source = "BingX VST · демо" if event["source"] == "bingx_vst" else "Модель · 1m Binance"
    labels = {
        "ENTRY_FILLED": "Вход исполнен", "ENTRY_PARTIAL": "Вход исполнен частично",
        "TP_TOUCHED": "Цена коснулась цели",
        "TP1_PARTIAL": "TP1 · частичная фиксация 50%", "TP_FILLED": "Цель исполнена",
        "TRACK_CLOSED": "Трек закрыт", "PAIR_CLOSED": "Оба трека закрыты", "POSITION_CLOSED": "Позиция закрыта",
        "ORDER_CANCELLED": "Ордер отменён", "MISSED": "Вход пропущен", "EXPIRED": "Срок входа истёк",
        "INVALIDATED": "План отменён", "NO_FILL_CLOSED": "План закрыт без входа",
        "ORDER_OPEN": "Лимитный ордер выставлен",
        "ORDER_REJECTED": "Ордер отклонён",
    }
    tracks = {"TRACK_A_BE": "A · TP1 + безубыток", "TRACK_B_HOLD": "B · удержание"}
    kind = labels.get(event["kind"], event["kind"])
    track = event["track"]
    direction = SIDES.get(event["direction"], "—")
    text = f"<b>{escape(event['symbol'])} · {direction} · {source}</b>\n{escape(kind)}"
    if track:
        text += f" · {escape(tracks.get(track, track))}"
    if event.get("price") is not None:
        text += f" · {_price(event['price'])}"
    if reason := event.get("reason"):
        translated = VST_REASONS.get(reason, REJECT_REASONS_RU.get(reason))
        if translated is None:
            api_prefix = "BingX VST API code "
            if reason.startswith(api_prefix):
                translated = f"Демо-биржа отклонила запрос (код {reason.removeprefix(api_prefix)})"
            else:
                translated = "Ошибка сверки с демо-биржей" if reason.startswith("VST_") else reason
        text += f"\n{escape(translated)}"
    return text
