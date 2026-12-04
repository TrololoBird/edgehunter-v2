"""Telegram text for Binance minute detector events."""

from decimal import Decimal
from html import escape
from math import isfinite

from core.math_utils import round_to_tick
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


def render_zone_breakout_card(symbol, item, tick_size):
    side = "поддержки" if item["side"] == "support" else "сопротивления"
    kind = item["kind"]
    level_tf = escape(item["level_tf"])
    level_px = _tick_price(item["support"], tick_size)
    close_px = _tick_price(item["price"], tick_size)
    extreme = item.get("sweep_extreme")
    if kind == "DISPLACED":
        body = (
            f"<b>{escape(symbol)} · ПРОБОЙ ({level_tf}) · Истинный пробой {side}</b>\n"
            f"Уровень {level_px} · Закрытие {close_px}"
        )
        if extreme is not None and _tick_price(extreme, tick_size) != close_px:
            body += f" · Экстремум {_tick_price(extreme, tick_size)}"
        return body
    if kind == "RECLAIMED":
        body = (
            f"<b>{escape(symbol)} · RECLAIMED ({level_tf}) · Ложный пробой {side} (SFP)</b>\n"
            f"Уровень {level_px} · Закрытие {close_px}"
        )
        if extreme is not None:
            body += f" · Сквиз до {_tick_price(extreme, tick_size)}"
        return body
    body = (
        f"<b>{escape(symbol)} · SWEEP_WATCH ({level_tf}) · Наблюдение {side}</b>\n"
        f"Уровень {level_px} · Закрытие {close_px}"
    )
    if extreme is not None:
        body += f" · Экстремум {_tick_price(extreme, tick_size)}"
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


def render_minute_card(row):
    changes = " · ".join(
        f"{window}м {row[field]:+.2f}%" if row[field] is not None else f"{window}м нет свечи"
        for window, field in ((1, "dp1"), (5, "dp5"), (15, "dp15"))
    )
    window = "15м" if row["kind"].startswith("CREEPING_") else "1м"
    if row.get("oi_error"):
        oi = escape(row["oi_error"])
    else:
        values = [f"{label} {value:+.2f}%" for name, label in (("oi5", "5м"), ("oi15", "15м"), ("oi1h", "1ч"))
                  if (value := row.get(name)) is not None]
        if row.get("oi5") is not None:
            values.append(oi_regime(row["dp5"], row["oi5"]))
        oi = " · ".join(values) or "нет свежих данных"
    trades = row["trades"] if row["trades"] is not None else "нет данных"
    level = row.get("level")
    level_line = ""
    if level is not None and row["kind"] == "BREAKOUT":
        side = "Поддержка" if row["direction"] == "SHORT" else "Сопротивление"
        level_line = f"{side} 1m {level:.12g}\n"
    return (
        f"<b>{escape(row['symbol'])} · {LABELS[row['kind']]} · {escape(row['direction'])}</b>\n"
        f"Цена: {row['price']:.12g} ({changes})\n"
        f"{level_line}"
        f"Оборот ({window}): {row['turnover']:,.0f} USDT ({row['rvol']:.1f}×)"
        f" · Дельта ({window}): {row['imbalance']:+.1%} · Сделок (1м): {trades}\n"
        f"ΔOI: {oi}\n"
        "Наблюдение за движением · до запроса Telegram "
        f"{max(0, row.get('send_started_ms', 0) - row.get('received_ms', 0)) / 1000:.1f} с"
    )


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

    imp_parts = []
    if get("dp_15m") is not None:
        imp_parts.append(f"15м {_signed_pct(get('dp_15m'))}")
    if get("dp_30m") is not None:
        imp_parts.append(f"30м {_signed_pct(get('dp_30m'))}")
    if get("price_z_30m") is not None:
        imp_parts.append(f"z30 {get('price_z_30m'):+.2f}")
    line_imp = "Пролив: " + (" · ".join(imp_parts) if imp_parts else "—")

    line_flow = (
        f"ΔCVD spot/perp: {_signed_usd(get('delta_cvd_spot'))} / {_signed_usd(get('delta_cvd_perp'))} · "
        f"ΔOI flush/bounce: {_signed_pct(get('oi_flush_chg_pct'))} / {_signed_pct(get('oi_bounce_chg_pct'))}"
    )

    spread = f"{get('spread_bps'):.1f} bps" if get("spread_bps") is not None else "—"
    line_book = (
        f"OBI bin/bx: {_signed_num(get('obi_binance'))} / {_signed_num(get('obi_bingx'))} · "
        f"Spread {spread}"
    )

    lines = [header, line_price, line_imp, line_flow, line_book]
    pair_status = get("pair_status")
    if isinstance(pair_status, dict) and (pair_status.get("pair_symbol") or pair_symbol):
        p_sym = escape(str(pair_status.get("pair_symbol") or pair_symbol))
        p_rec = pair_status.get("reclaim_ratio")
        p_rec_txt = f"{p_rec * 100:.0f}%" if isinstance(p_rec, (int, float)) and isfinite(p_rec) else "—"
        p_spot = _signed_usd(pair_status.get("delta_cvd_spot"))
        if pair_status.get("synced"):
            lines.append(f"Пара {p_sym}: синхронно (Reclaim {p_rec_txt} · ΔCVD spot {p_spot})")
        else:
            p_phase = escape(str(pair_status.get("phase") or "IDLE"))
            lines.append(f"Пара {p_sym} ({p_phase}): Reclaim {p_rec_txt} · ΔCVD spot {p_spot}")

    tags = get("tags") or ()
    if tags:
        lines.append("Теги: " + escape(", ".join(str(t) for t in tags[:6])))
    lines.append("Наблюдение V_REBOUND · ручной контекст (без авто-торговли)")
    return TelegramBot.trim_caption("\n".join(lines), limit=750)
