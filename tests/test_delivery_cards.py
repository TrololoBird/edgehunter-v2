import asyncio
from html.parser import HTMLParser

from delivery.card_renderer import CardRenderer
from delivery.course_card import render_course_card


class CaptionParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.visible = []
        self.links = []

    def handle_data(self, data):
        self.visible.append(data)

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            self.links.append(dict(attrs)["href"])


def test_caption_is_bounded_and_links_to_selected_plan(monkeypatch):
    monkeypatch.setenv("EDGEHUNTER_PUBLIC_WEB_URL", "https://terminal.example")
    row = {
        "signal_id": "synthetic-course-plan", "symbol": "BTCUSDT", "direction": "LONG", "state": "PENDING",
        "formed_at_ms": 60_000, "triggered_at_ms": 60_000, "entry_price": 100, "sl_price": 99,
        "tp1_price": 102, "tp2_price": 106, "rr_net": 5,
        "setup": {"setup_kind": "RANGE", "structure_tf": "1h", "entry_mode": "limit", "structure_atr": 2,
                  "context_snapshot": {"geometry": {"wick_trap_1d": True}, "context_tags": {"basis": 0.002}}},
    }
    parser = CaptionParser()
    parser.feed(render_course_card(row, tick_size=0.01, market_price=101))
    visible = "".join(parser.visible)
    assert len(visible) <= 750
    assert "1.00% / 0.50 ATR" in visible
    assert "⚠️ 1D Wick Trap" in visible
    assert parser.links == [
        "https://terminal.example/?tab=terminal&symbol=BTCUSDT&tf=1h&direction=LONG&signal_id=synthetic-course-plan",
    ]


def test_coin4h_renders_candles(candle):
    async def exercise():
        renderer = CardRenderer()
        try:
            result = await renderer.render("coin4h", {"symbol": "BTCUSDT", "candles": (candle,), "zones": []})
        finally:
            await renderer.close()
        assert result.png.startswith(b"\x89PNG\r\n\x1a\n")
        assert len(result.png) <= renderer.max_bytes

    asyncio.run(exercise())


def test_prizrak_card_contains_conservative_and_refined_levels(monkeypatch):
    monkeypatch.setenv("EDGEHUNTER_PUBLIC_WEB_URL", "https://terminal.example")
    row = {
        "signal_id": "synthetic-short-4h", "symbol": "SOLUSDT", "direction": "SHORT", "state": "PENDING",
        "formed_at_ms": 60_000, "triggered_at_ms": 60_000, "entry_price": 100, "sl_price": 103,
        "tp1_price": 95, "tp2_price": 87, "rr_net": 4,
        "setup": {"setup_kind": "POC", "structure_tf": "4h", "entry_mode": "limit",
                  "context_snapshot": {
                      "geometry": {"freshness": "DOUBLE_TRAP", "sniper_confluence": {"tf": "15m"},
                                   "base_on_base": {"sl": 104}, "mtf_refined_entry": {"entry": 101, "sl": 103, "rr_net": 6}},
                      "context_tags": {"weekend_cme_closed": True, "funding_window": "PRE_30M",
                                       "macro_window": True, "course_htf": {"4h": -1}},
                  }},
    }
    parser = CaptionParser()
    parser.feed(render_course_card(row, tick_size=.01, market_price=99, stop_magnet={"price": 103.1}))
    visible = "".join(parser.visible)
    assert len(visible.encode("utf-16-le")) // 2 <= 750
    assert all(term in visible for term in ("DOUBLE_TRAP", "SNIPER", "MTF Entry", "BASE_ON_BASE SL", "CME"))
    assert "⚠️ SL_BEFORE_LIQ_MAGNET 103.10" in visible
    assert "CALL" not in visible
    assert parser.links and "direction=SHORT" in parser.links[0]
