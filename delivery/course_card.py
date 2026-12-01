"""Render structural plans and their saved passive context."""

from html import escape
from math import isfinite


def _price(value):
    return f"{value:.8g}" if value is not None else "—"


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
    return escape(" ".join(str(source[key]) for key in ("kind", "tf") if source.get(key)))


def with_market_context(body, ctx, *, include_events=False, anomalies=()):
    oi = ctx.get("oi_chg_15m")
    oi_text = f"{oi:+.2f}%" if oi is not None else "—"
    magnets = " / ".join(_price((ctx.get(key) or {}).get("price")) for key in ("bottom_magnet", "top_magnet"))
    event_line = ""
    if include_events:
        impulses = ", ".join(escape(item["kind"]) for item in ctx.get("minute_impulses", ())[:3])
        breakouts = ", ".join(escape(item["kind"]) for item in ctx.get("breakout_watch", ())[:3])
        event_line = f"\nПробои: {breakouts or '—'} · Импульсы: {impulses or '—'}"
    labels = {"price_z": "Цена", "oi_qty_5m_z": "OI 5m"}
    if anomalies:
        summary = " · ".join(f"{labels[item['kind']]} z={item['z_score']:+.2f}" for item in anomalies)
        event_line += f"\nАномалии 30 мин: {summary}"
    return (
        f"{body}\n<b>Рыночный фон</b>\n"
        f"Фаза {escape(str(ctx.get('phase') or '—'))} · ΔOI 15m {oi_text} · Магниты {magnets}\n"
        f"CVD spot/perp: {_money(ctx.get('spot_cvd'), signed=True)} / "
        f"{_money(ctx.get('futures_cvd'), signed=True)}{event_line}"
    )


def render_course_card(row, *, anomalies=()):
    setup = row.get("setup") or {}
    ctx = setup.get("context_snapshot") or {}
    geometry = ctx.get("geometry") or {}
    name = escape(setup.get("setup_kind") or row["strategy_id"])
    tf = escape(setup.get("structure_tf") or "—")
    badge = " [HOT · без WS-стакана/деривативов]" if ctx.get("universe") == "hot_degraded" else ""
    if tf == "5m":
        badge += " [SCALP 5m]"
    mode = "Next Open" if setup.get("entry_mode") == "next_open" else "Limit"
    fill = row.get("entry_fill_px")
    fill_line = f" · модельный вход {_price(fill)}" if fill is not None else ""
    rr = geometry.get("rr", row.get("rr_net"))
    target_rr = f"{rr:.2f}" if rr is not None else "—"
    tp1_rr = geometry.get("tp1_rr")
    rr1 = f", {tp1_rr:.2f}R" if tp1_rr is not None else ""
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
    htf = geometry.get("htf_context")
    if htf:
        factors.append(escape(f"Старший контекст {htf['tf']} {htf['direction']} ({htf['source']})"
                              + (" · встречный" if htf["direction"] != row["direction"] else "")))
    zone = f"{_price(geometry.get('value_low'))}–{_price(geometry.get('value_high'))}"
    protection = escape(str(geometry.get("protection_source") or "—"))
    liquidity = ctx.get("liquidity") or {}
    signals = []
    sign = 1 if row["direction"] == "LONG" else -1
    stop_side = "bid" if sign > 0 else "ask"
    for wall in liquidity.get("walls", ()):
        distance = sign * (wall["price"] - row["entry_price"])
        if wall["side"] == stop_side and distance < 0:
            role = "Защита"
        elif wall["side"] != stop_side and distance > 0:
            role = "Препятствие у цели"
        else:
            continue
        signals.append(f"{role}: {wall['side'].upper()} {_money(wall['notional_usd'])} на {_price(wall['price'])}")
        if len(signals) == 3:
            break
    for pool in liquidity.get("pools", ())[:3]:
        role = "Риск прокола стопа" if pool["role"] == "near_stop" else "Пул у входа"
        signals.append(f"{role}: {pool['kind']} {_price(pool['price'])} ({pool['touches']} свингов)")
    liquidity_line = "\n" + "\n".join(signals) if signals else ""
    body = (
        f"<b>{escape(row['symbol'])} · {name} · {tf} · {escape(row['direction'])}{badge}</b>\n"
        f"Вход ({mode}): {_price(row['entry_price'])}{fill_line} · Зона: {zone}\n"
        f"Защита: {_price(geometry.get('protective_boundary'))} ({protection}) · "
        f"SL: {_price(row['sl_price'])} (буфер 0.25 ATR)\n"
        f"TP1: {_price(row['tp1_price'])} ({_source(geometry.get('tp1_source'))}{rr1}) · "
        f"TP2: {_price(row['tp2_price'])} ({_source(geometry.get('tp2_source'))}, R:R {target_rr}){extended}\n"
        f"<b>Факторы курса</b>\n{' · '.join(factors) or '—'}"
    )
    return with_market_context(body, ctx, include_events=True, anomalies=anomalies) + liquidity_line
