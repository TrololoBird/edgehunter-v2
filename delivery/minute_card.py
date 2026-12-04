"""Telegram text for Binance minute detector events."""

from decimal import Decimal
from html import escape
from math import isfinite

from core.math_utils import round_to_tick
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
    title = f"{ZONE_LABELS[item['kind']]} {side}"
    if item["kind"] == "RECLAIMED":
        title += " (SFP)"
    body = (f"<b>{escape(symbol)} · WATCH · {title}</b> {escape(item['level_tf'])}"
            f" {_tick_price(item['support'], tick_size)} · закрытие {_tick_price(item['price'], tick_size)}")
    if item["sweep_extreme"] is not None:
        body += f" · Сквиз до {_tick_price(item['sweep_extreme'], tick_size)}"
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
