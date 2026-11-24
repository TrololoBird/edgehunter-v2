"""Bounded-memory PNG cards using Matplotlib's object API, Pillow, and explicit canvas cleanup."""

from __future__ import annotations

import asyncio
import ctypes
import gc
import io
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Mapping, Optional

from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
from PIL import Image

PALETTE = {"background": "#0B111B", "card": "#131B29", "border": "#1E293B",
           "text": "#E6EDF7", "muted": "#8A99B2", "green": "#10B981",
           "red": "#EF4444", "amber": "#F59E0B", "blue": "#3B82F6"}
TEMPLATES = ("call_day", "scalp_3in1", "coin4h", "liq", "btc_3levels", "macro_radar")
_RENDER_LOCK = threading.Lock()


@dataclass(frozen=True, slots=True)
class RenderedCard:
    template: str
    png: bytes
    width: int
    height: int


class CardRenderer:
    def __init__(self, *, workers: int = 2, max_bytes: int = 180_000) -> None:
        self._pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="v2-card")
        self.max_bytes = max_bytes
        self._render_count = 0
        self._figure: Optional[Figure] = None
        self._canvas: Optional[FigureCanvasAgg] = None

    async def render(self, template: str, data: Mapping[str, Any]) -> RenderedCard:
        if template not in TEMPLATES:
            raise ValueError(f"Неизвестный шаблон карточки: {template}")
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._pool, self._render_sync, template, dict(data))

    async def close(self) -> None:
        await asyncio.to_thread(self._pool.shutdown, True, cancel_futures=True)
        with _RENDER_LOCK:
            if self._figure is not None:
                self._figure.clear()
                self._figure.set_canvas(None)
            if self._canvas is not None:
                self._canvas.figure = None
            self._figure = None
            self._canvas = None
            gc.collect()
            try:
                ctypes.CDLL("libc.so.6").malloc_trim(0)
            except (OSError, AttributeError):
                pass

    def _render_sync(self, template: str, data: Mapping[str, Any]) -> RenderedCard:
        # Matplotlib global font/cache state is not thread-safe; pool stays bounded at 2.
        with _RENDER_LOCK:
            width, height = (1200, 900) if template in {"coin4h", "btc_3levels", "macro_radar"} else (1200, 675)
            # Export dimensions are 2x the 600x337.5 logical card (or 600x450).
            # Drawing directly at final pixels avoids an unnecessary 4x intermediate.
            if self._figure is None:
                self._figure = Figure(figsize=(width / 100, height / 100), dpi=100,
                                      facecolor=PALETTE["background"])
                self._canvas = FigureCanvasAgg(self._figure)
            fig = self._figure
            canvas = self._canvas
            assert canvas is not None
            fig.set_size_inches(width / 100, height / 100, forward=False)
            fig.clear()
            output = io.BytesIO()
            image = None
            try:
                ax = fig.add_axes((0.045, 0.07, 0.91, 0.86))
                ax.set_facecolor(PALETTE["card"])
                ax.set_xlim(0, 100); ax.set_ylim(0, 100); ax.axis("off")
                self._draw(ax, template, data)
                canvas.draw()
                pixels = canvas.buffer_rgba()
                image = Image.frombytes("RGBA", canvas.get_width_height(), pixels).convert("RGB")
                del pixels
                # Rendering is already high resolution; moderate zlib compression keeps
                # the 100-card soak bounded while remaining compact for Telegram.
                image.save(output, format="PNG", optimize=False, compress_level=4)
                payload = output.getvalue()
                return RenderedCard(template, payload, width, height)
            finally:
                fig.clear()
                if image is not None:
                    image.close()
                output.close()
                self._render_count += 1
                if self._render_count % 10 == 0:
                    gc.collect()
                    try:
                        ctypes.CDLL("libc.so.6").malloc_trim(0)
                    except (OSError, AttributeError):
                        pass

    def _draw(self, ax: Any, template: str, data: Mapping[str, Any]) -> None:
        c = PALETTE
        titles = {"call_day": "КОЛЛ ДНЯ", "scalp_3in1": "СКАЛЬП-КАРТА 3 В 1",
                  "coin4h": "РАЗБОР 4H", "liq": "КАРТА ЛИКВИДАЦИЙ",
                  "btc_3levels": "BTC · 3 УРОВНЯ", "macro_radar": "МАКРО-РАДАР"}
        ax.text(3, 94, titles[template], color=c["muted"], fontsize=12, weight="bold")
        ax.text(3, 84, str(data.get("symbol", "—")), color=c["text"], fontsize=24, weight="bold")
        ax.plot((3, 97), (79, 79), color=c["border"], linewidth=1)
        if template == "macro_radar":
            labels = ("US10Y", "DXY", "USDJPY", "Gold", "Oil", "Nasdaq", "VIX", "ETF Flows")
            values = data.get("metrics", {})
            for i, label in enumerate(labels):
                x, y = 5 + (i % 4) * 24, 63 - (i // 4) * 27
                self._box(ax, x, y - 14, 21, 20)
                ax.text(x + 1, y, label, color=c["muted"], fontsize=8)
                ax.text(x + 1, y - 9, _display(values.get(label)), color=c["text"], fontsize=13, weight="bold")
            ax.text(5, 13, f"Календарь · {_display(data.get('calendar'))}", color=c["amber"], fontsize=10)
            return
        if template == "liq":
            rows = data.get("bins", ()) or ()
            maxv = max((float(row.get("notional_usd") or 0) for row in rows), default=1) or 1
            for i, row in enumerate(rows[:8]):
                y = 68 - i * 7
                ax.text(5, y, _display(row.get("price")), color=c["text"], fontsize=8)
                width = min(58, 58 * float(row.get("notional_usd") or 0) / maxv)
                color = c["blue"] if "hyperliquid_fact" in row.get("layers", ()) else c["muted"]
                ax.barh(y, width, left=21, height=3, color=color,
                        edgecolor=c["blue"] if color == c["muted"] else color,
                        fill=color != c["muted"], linewidth=1.3)
            ax.text(5, 10, f"↑ {_display(data.get('top_magnet'))}     ↓ {_display(data.get('bottom_magnet'))}     Cascade {_display(data.get('cascade_threshold'))}", color=c["amber"], fontsize=10)
            return
        if template == "scalp_3in1":
            for i, title in enumerate(("5m PRICE", "OPEN INTEREST", "SPOT / FUTURES CVD")):
                x = 4 + i * 31
                self._box(ax, x, 25, 28, 48)
                ax.text(x + 2, 68, title, color=c["muted"], fontsize=8)
                series = _series(data.get(("price", "oi", "cvd")[i]))
                if series:
                    ax.plot([x + 2 + j * 24 / max(1, len(series) - 1) for j in range(len(series))],
                            [32 + ((v - min(series)) / (max(series) - min(series) or 1)) * 28 for v in series],
                            color=(c["green"], c["blue"], c["amber"])[i], linewidth=1.6)
            ax.text(5, 13, f"Проверки: {_display(data.get('checklist'))}", color=c["text"], fontsize=9)
            return
        levels = data.get("zones", ()) or ()
        values = data.get("levels", {}) or {}
        prices = _series(data.get("sparkline", data.get("price_1h")))
        if template == "coin4h":
            prices = _series(data.get("close_4h", data.get("price")))
            if prices:
                xs = [5 + j * 41 / max(1, len(prices) - 1) for j in range(len(prices))]
                ys = [31 + ((v - min(prices)) / (max(prices) - min(prices) or 1)) * 38 for v in prices]
                ax.plot(xs, ys, color=c["blue"], linewidth=1.4)
            for i, zone in enumerate(levels[:5]):
                y = 69 - i * 8
                ax.text(55, y, f"Зона {_display(zone.get('low'))}–{_display(zone.get('high'))} · score {_display(zone.get('score'))}", color=c["text"], fontsize=8)
            hist = data.get("liq_bins", ()) or ()
            peak = max((float(item.get("notional_usd") or 0) for item in hist), default=1) or 1
            for i, item in enumerate(hist[:6]):
                y = 38 - i * 5
                width = min(30, 30 * float(item.get("notional_usd") or 0) / peak)
                ax.barh(y, width, left=62, height=2.5, color=c["blue"])
                ax.text(94, y, _display(item.get("price")), color=c["muted"], fontsize=6, ha="right")
            ax.text(5, 12, f"Издержки {_display(data.get('cost_pct'))} · Что дальше? {_display(data.get('next'))}", color=c["amber"], fontsize=9)
            return
        if template in {"call_day", "btc_3levels"}:
            pairs = (("Entry", "entry"), ("SL", "sl"), ("TP1", "tp1"), ("TP2", "tp2"))
            for i, (label, key) in enumerate(pairs):
                x = 5 + (i % 2) * 24; y = 65 - (i // 2) * 17
                self._box(ax, x, y - 8, 20, 13)
                ax.text(x + 1, y, label, color=c["muted"], fontsize=8)
                ax.text(x + 1, y - 5, _display(values.get(key, data.get(key))), color=c["text"], fontsize=11)
            ax.text(5, 25, f"Net R:R {_display(data.get('rr_net'))}    Cost {_display(data.get('cost_pct'))}    { _display(data.get('funding'))}", color=c["amber"], fontsize=10)
            if prices:
                xs = [56 + j * 39 / max(1, len(prices) - 1) for j in range(len(prices))]
                ys = [34 + ((v - min(prices)) / (max(prices) - min(prices) or 1)) * 34 for v in prices]
                ax.plot(xs, ys, color=c["blue"], linewidth=1.5)
                for zone in levels[:3]:
                    low, high = _number(zone.get("low")), _number(zone.get("high"))
                    if low is not None and high is not None and max(prices) > min(prices):
                        ymin = 34 + (low - min(prices)) / (max(prices) - min(prices)) * 34
                        ymax = 34 + (high - min(prices)) / (max(prices) - min(prices)) * 34
                        ax.axhspan(ymin, ymax, xmin=0.56, xmax=0.95, color=c["blue"], alpha=0.12)
        else:
            series = _series(data.get("price"))
            if series:
                ax.plot(range(len(series)), series, color=c["blue"], linewidth=1.5)
            ax.text(5, 25, f"Издержки {_display(data.get('cost_pct'))} · Что дальше? {_display(data.get('next'))}", color=c["amber"], fontsize=10)
        for i, zone in enumerate(levels[:5]):
            y = 71 - i * 7
            ax.text(55, y, f"{_display(zone.get('low'))}–{_display(zone.get('high'))}  ·  {_display(zone.get('score'))}  ·  {','.join(zone.get('tags', ())) or '—'}", color=c["text"], fontsize=8)
        if template == "btc_3levels":
            ax.text(55, 27, f"План A {_display(data.get('plan_a'))}     План B {_display(data.get('plan_b'))}", color=c["blue"], fontsize=9)

    @staticmethod
    def _box(ax: Any, x: float, y: float, w: float, h: float) -> None:
        from matplotlib.patches import FancyBboxPatch
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.2,rounding_size=1.4",
                                    facecolor=PALETTE["card"], edgecolor=PALETTE["border"], linewidth=1))


def _display(value: Any) -> str:
    if value is None:
        return "—"
    return str(value)


def _series(value: Any) -> list[float]:
    if not isinstance(value, (list, tuple)):
        return []
    return [float(item) for item in value if isinstance(item, (int, float))]


def _number(value: Any) -> Optional[float]:
    try:
        return float(value) if value is not None else None
    except (TypeError, ValueError):
        return None
