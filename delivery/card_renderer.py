"""Bounded-memory PNG cards using Matplotlib's object API, Pillow, and explicit canvas cleanup."""

from __future__ import annotations

import asyncio
import ctypes
import gc
import io
import math
import threading
from bisect import bisect_left
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Mapping, Optional

from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
from matplotlib.patches import Rectangle
from PIL import Image

from engine.course_structure import (
    SENIOR_CHART_TFS, TF_RANK, closed_series, course_levels, on_active_side, senior_display_levels,
)

PALETTE = {"background": "#0B111B", "card": "#131B29", "border": "#1E293B",
           "text": "#E6EDF7", "muted": "#8A99B2", "green": "#10B981",
           "red": "#EF4444", "amber": "#F59E0B", "blue": "#3B82F6"}
TEMPLATES = ("coin4h", "course_plan")
_RENDER_LOCK = threading.Lock()


def _render_bounds(bounds):
    if not isinstance(bounds, (list, tuple)) or len(bounds) != 2:
        return None
    try:
        low, high = map(float, bounds)
    except (TypeError, ValueError, OverflowError):
        return None
    return (low, high) if math.isfinite(low) and math.isfinite(high) and low <= high else None


@dataclass(frozen=True, slots=True)
class RenderedCard:
    template: str
    png: bytes
    width: int
    height: int


class CardRenderer:
    def __init__(self, *, workers: int = 2, max_bytes: int = 180_000) -> None:
        self._slots = asyncio.Semaphore(min(workers, 4))
        self._pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="v2-card")
        self.max_bytes = max_bytes
        self._render_count = 0
        self._figure: Optional[Figure] = None
        self._canvas: Optional[FigureCanvasAgg] = None

    async def render(self, template: str, data: Mapping[str, Any]) -> RenderedCard:
        if template not in TEMPLATES:
            raise ValueError(f"Неизвестный шаблон карточки: {template}")
        await self._slots.acquire()
        loop = asyncio.get_running_loop()
        try:
            job = loop.run_in_executor(self._pool, self._render_sync, template, dict(data))
        except BaseException:
            self._slots.release()
            raise

        def release(future):
            self._slots.release()
            if not future.cancelled():
                future.exception()

        job.add_done_callback(release)
        return await asyncio.shield(job)

    def close(self) -> None:
        self._pool.shutdown(wait=False, cancel_futures=True)

    @staticmethod
    def _course_chart_source(data: Mapping[str, Any]):
        snapshot = data["snapshot"]
        plan = data["plan"]
        tf = plan["setup"]["structure_tf"]
        candles = closed_series(snapshot, tf, lookback=90)
        if not candles:
            raise ValueError(f"Нет закрытых свечей {snapshot.symbol} {tf}")
        structures = data.get("structures")
        derived = structures is None
        if derived:
            structures, _ = course_levels(snapshot)
        zones = [zone for zone in structures if zone.structure is not None and TF_RANK[zone.structure.timeframe] >= TF_RANK[tf]
                 and on_active_side(zone, snapshot.price)]
        present = {(zone.structure.timeframe, zone.side) for zone in zones if zone.structure is not None}
        for senior in SENIOR_CHART_TFS if derived else ():
            if TF_RANK[senior] < TF_RANK[tf]:
                continue
            for side in ("support", "resistance"):
                if (senior, side) not in present:
                    zones.extend(senior_display_levels(snapshot, senior, side))
        return snapshot, plan, tf, candles, zones

    def _render_sync(self, template: str, data: Mapping[str, Any]) -> RenderedCard:
        if template == "course_plan":
            snapshot, plan, tf, candles, zones = self._course_chart_source(data)
        else:
            candles = data.get("candles", ())[-100:]
            if not candles:
                raise ValueError("Нет закрытых свечей 4h")
            zones = [zone for zone in data.get("zones", ()) if zone.structure is not None
                     and TF_RANK.get(zone.structure.timeframe, -1) >= TF_RANK["4h"] and zone.is_active]
        # Matplotlib's global font/cache state requires serialized rendering.
        with _RENDER_LOCK:
            width, height = (1200, 900) if template == "coin4h" else (1200, 675)
            # Export dimensions are 2x the 600x337.5 logical card (or 600x450).
            # Drawing directly at final pixels avoids an unnecessary 4x intermediate.
            if self._figure is None:
                self._figure = Figure(figsize=(width / 100, height / 100), dpi=100,
                                      facecolor=PALETTE["background"])
                self._canvas = FigureCanvasAgg(self._figure)
            fig = self._figure
            canvas = self._canvas
            if canvas is None:
                raise RuntimeError('Chart canvas is not initialized')
            fig.set_size_inches(width / 100, height / 100, forward=False)
            fig.clear()
            output = io.BytesIO()
            image = None
            try:
                if template == "course_plan":
                    self._draw_course(fig, snapshot.symbol, tf, candles, zones, plan, data.get("zone_bounds"))
                else:
                    self._draw_course(fig, data["symbol"], "4h", candles, zones, {"direction": "Обзор"})
                canvas.draw()
                pixels = canvas.buffer_rgba()
                image = Image.frombytes("RGBA", canvas.get_width_height(), pixels).convert("RGB")
                del pixels
                # Rendering is already high resolution; moderate zlib compression keeps
                # the 100-card soak bounded while remaining compact for Telegram.
                image.save(output, format="PNG", optimize=False, compress_level=4)
                payload = output.getvalue()
                if len(payload) > self.max_bytes:
                    raise ValueError("Telegram card exceeds the configured PNG size")
                return RenderedCard(template, payload, width, height)
            finally:
                fig.clear()
                if image is not None:
                    image.close()
                output.close()
                self._render_count += 1
                if self._render_count % 5 == 0:
                    gc.collect()
                    try:
                        ctypes.CDLL("libc.so.6").malloc_trim(0)
                    except (OSError, AttributeError):
                        pass

    @staticmethod
    def _draw_course(fig, symbol, tf, candles, zones, plan, zone_bounds=None):
        c = PALETTE
        ax = fig.add_axes((.07, .25, .73, .60), facecolor=c["card"])
        fig.text(.07, .91, f"{symbol} · {tf} · {plan['direction']}", color=c["text"], fontsize=20, weight="bold")
        fig.text(.07, .045, "Закрытые свечи (UTC)     •     SUP — поддержка     •     RES — сопротивление",
                 color=c["muted"], fontsize=10)
        lines = [(label, plan[key], c[color]) for label, key, color in (
            ("Entry", "entry_price", "blue"), ("SL", "sl_price", "red"),
            ("TP1", "tp1_price", "green"), ("TP2", "tp2_price", "green"),
        ) if plan.get(key) is not None]
        saved_zone = _render_bounds(zone_bounds)
        context = (plan.get("setup") or {}).get("context_snapshot") or {}
        geometry = context.get("geometry") or {}
        for label, value, color in (
            ("MTF Entry", (geometry.get("mtf_refined_entry") or {}).get("entry"), c["blue"]),
            ("Защ. SL", (geometry.get("base_on_base") or {}).get("sl"), c["red"]),
        ):
            if value is not None:
                lines.append((label, value, color))
        boundary = _number(geometry.get("protective_boundary")) if (plan.get("setup") or {}).get("setup_kind") == "RANGE" else None
        rr, risk = _number(plan.get("rr_net")), _number(geometry.get("risk_pct"))
        if rr is not None and risk is not None:
            fig.text(.79, .915, f"R:R {rr:.2f}  |  Risk {risk:.2f}%", color=c["amber"],
                     fontsize=11, ha="right")
        targets = []
        long = plan["direction"] == "LONG"
        target_side = "resistance" if long else "support"
        for key in ("tp1", "tp2"):
            source = geometry.get(f"{key}_source") or {}
            target_tf, price = source.get("tf"), plan.get(f"{key}_price")
            if source.get("kind") != "zone" or target_tf not in TF_RANK or price is None:
                continue
            bounds = _render_bounds((context.get("target_zones") or {}).get(key))
            if bounds is None:
                if any(zone.side == target_side and zone.structure.timeframe == target_tf
                       and zone.low <= price <= zone.high for zone in zones):
                    continue
                bounds = (price, price)
            elif any(zone.side == target_side and zone.structure.timeframe == target_tf
                     and (zone.low, zone.high) == bounds for zone in zones):
                continue
            targets.append((*bounds, f"{'RES' if long else 'SUP'} {target_tf} {key.upper()} (план)"))
        plan_prices = [price for _, price, _ in lines]
        if boundary is not None:
            plan_prices.append(boundary)
        low = min(min(bar.low for bar in candles), min(plan_prices, default=math.inf))
        high = max(max(bar.high for bar in candles), max(plan_prices, default=-math.inf))
        span = high - low or max(abs(high) * .001, 1e-12)
        bottom, top = low - .08 * span, high + .08 * span
        ax.set(xlim=(-1, len(candles)), ylim=(bottom, top))
        ax.set_axisbelow(True)
        ax.grid(color=c["border"], linewidth=.6)
        zone_labels = []

        def visible(bounds):
            lower, upper = bounds
            return (max(lower, bottom), min(upper, top)) if lower <= top and upper >= bottom else None

        saved_zone = visible(saved_zone) if saved_zone is not None else None
        if saved_zone is not None:
            support = plan.get("direction") == "LONG"
            color = c["green"] if support else c["red"]
            zone_low, zone_high = saved_zone
            if zone_low == zone_high:
                ax.axhline(zone_low, color=color, linewidth=1.5, alpha=.85, zorder=2.5)
            else:
                ax.axhspan(zone_low, zone_high, color=color, alpha=.13)
            zone_labels.append(((zone_low + zone_high) / 2, 0, f"ПЛАН {tf}", color, 0))
        times = [bar.ts_ms for bar in candles]
        for zone in zones:
            first = bisect_left(times, zone.structure.started_at_ms)
            if first >= len(times):
                continue
            bounds = visible((zone.low, zone.high))
            if bounds is None:
                continue
            lower, upper = bounds
            support = zone.side == "support"
            tag = zone.structure.freshness
            if tag == "WEAKENED":
                color = c["amber"]
            elif tag == "USED":
                color = c["muted"]
            else:
                color = c["green"] if support else c["red"]
            if lower == upper:
                ax.hlines(lower, first, len(candles), color=color, linewidth=.8, alpha=.65)
            else:
                ax.add_patch(Rectangle((first, lower), len(candles) - first, upper - lower,
                                       facecolor=color, edgecolor="none", alpha=.13))
            poc = zone.structure.poc
            if bottom <= poc <= top:
                ax.hlines(poc, first, len(candles), color=color, linewidth=.8, alpha=.7)
            for wick in (zone.structure.wick_low, zone.structure.wick_high):
                if wick is not None and bottom <= wick <= top:
                    ax.hlines(wick, first, len(candles), color=color, linewidth=.65, linestyle=":", alpha=.7)
            zone_labels.append(((lower + upper) / 2, 2, f"{'SUP' if support else 'RES'} {zone.structure.timeframe}", color, first))
        for low, high, label in targets:
            bounds = visible((low, high))
            if bounds is None:
                continue
            low, high = bounds
            color = c["green"] if target_side == "support" else c["red"]
            if low == high:
                ax.axhline(low, color=color, linewidth=1.2, linestyle=":", alpha=.8)
            else:
                ax.axhspan(low, high, color=color, alpha=.12, hatch="//")
            zone_labels.append(((low + high) / 2, 1, label, color, 0))
        for i, bar in enumerate(candles):
            color = c["green"] if bar.close >= bar.open else c["red"]
            ax.vlines(i, bar.low, bar.high, color=color, linewidth=.8)
            ax.add_patch(Rectangle((i - .31, min(bar.open, bar.close)), .62,
                                   max(abs(bar.open - bar.close), .001 * span), color=color, linewidth=0))
        font_size = 9
        axes_height_pt = fig.get_figheight() * .60 * 72
        min_sep = 2 * font_size / axes_height_pt * (top - bottom)
        badges: list[tuple[float, int, str, str, int]] = []
        last_price_by_label: dict[str, float] = {}
        if boundary is not None:
            zone_labels.append((boundary, 0, f"2T Cancel  {boundary:.9g}", c["muted"], 0))
        for price, priority, label, color, first in sorted(zone_labels):
            previous_price = last_price_by_label.get(label)
            if previous_price is not None and price - previous_price < min_sep:
                continue
            badges.append((price, priority, label, color, first))
            last_price_by_label[label] = price

        y_min, y_max = bottom + min_sep / 2, top - min_sep / 2
        slots = int((y_max - y_min) / min_sep) + 1
        if len(badges) > slots:
            badges = sorted(sorted(badges, key=lambda badge: badge[1])[:slots])

        # Reserve room above each badge so a cluster near the top also fits.
        y = y_min - min_sep
        for index, (price, _, label, color, first) in enumerate(badges):
            ceiling = y_max - (len(badges) - index - 1) * min_sep
            y = min(max(price, y + min_sep), ceiling)
            near_right_edge = first > 0.86 * len(candles)
            ax.text(first, y, label, ha="right" if near_right_edge else "left", clip_on=True,
                    color=color, fontsize=font_size, va="center",
                    bbox={"facecolor": c["card"], "edgecolor": "none", "alpha": .85, "pad": 1.8})
        last = 0.0
        for index, (label, price, color) in enumerate(sorted(lines, key=lambda item: item[1])):
            fraction = (price - bottom) / (top - bottom)
            position = min(max(fraction, last + .065), .98 - .065 * (len(lines) - index - 1))
            last = position
            ax.axhline(price, color=color, linewidth=1.25, linestyle="--" if label.startswith(("TP", "MTF")) else "-")
            ax.annotate(f"{label}  {price:.9g}", xy=(1, fraction), xytext=(1.027, position),
                        xycoords="axes fraction", textcoords="axes fraction", color=color,
                        fontsize=11, va="center", arrowprops={"arrowstyle": "-", "color": color})
        if boundary is not None:
            ax.axhline(boundary, color=c["muted"], linewidth=.65, linestyle=(0, (2, 4)))
        ticks = list(range(0, len(candles), max(1, len(candles) // 5)))
        volume = fig.add_axes((.07, .10, .73, .14), facecolor=c["card"], sharex=ax)
        volume.bar(range(len(candles)), [bar.quote_volume if bar.quote_volume is not None else bar.volume for bar in candles],
                   width=.62, color=[c["green"] if bar.close >= bar.open else c["red"] for bar in candles], alpha=.65)
        volume.set_xticks(ticks, [datetime.fromtimestamp(candles[i].ts_ms / 1000, timezone.utc).strftime("%d.%m %H:%M")
                                 for i in ticks])
        volume.set_yticks([])
        volume.tick_params(colors=c["muted"], labelsize=9)
        ax.tick_params(labelbottom=False)
        ax.tick_params(colors=c["muted"], labelsize=10.5)
        for spine in ax.spines.values():
            spine.set_color(c["border"])


def _number(value: Any) -> Optional[float]:
    try:
        return float(value) if value is not None else None
    except (TypeError, ValueError):
        return None
