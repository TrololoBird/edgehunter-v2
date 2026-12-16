"""Chromium smoke against repository UI and recorded public OHLCV, with no live sockets."""

from __future__ import annotations

import faulthandler
import json
import mimetypes
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.parse import parse_qs, urlsplit

from playwright.sync_api import Error, expect, sync_playwright

ROOT = Path(__file__).resolve().parents[1]
STATIC = ROOT / "delivery" / "static"
ARTIFACTS = ROOT / "artifacts" / "chart"
FIXTURES = ROOT / "tests" / "fixtures" / "chart_public_bars.json"
JSON_CONTENT_TYPE = "application/json"
CHART_SUMMARY = "#chart-structure-summary"
STATIC_FILES = {
    "/": "index.html",
    "/static/style.css": "style.css",
    "/static/app.js": "app.js",
    "/static/vendor/lightweight-charts.standalone.production.js":
        "vendor/lightweight-charts.standalone.production.js",
}


def run() -> None:
    fixture = json.loads(FIXTURES.read_text(encoding="utf-8"))
    cases = fixture["cases"]
    for payload in cases.values():
        payload["candles"] = [dict(zip(fixture["columns"], row, strict=True)) for row in payload.pop("bars")]
    ARTIFACTS.mkdir(parents=True, exist_ok=True)
    errors: list[str] = []
    requests: list[str] = []

    class ReplayHandler(BaseHTTPRequestHandler):
        def send_body(self, status: int, body: bytes, content_type: str) -> None:
            self.send_response(status)
            self.send_header("Content-type", content_type)
            self.send_header("Content-length", str(len(body)))
            self.send_header("Cache-control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            url = urlsplit(self.path)
            if url.path in STATIC_FILES:
                path = STATIC / STATIC_FILES[url.path]
                content_type = mimetypes.guess_type(path)[0] or "application/octet-stream"
                self.send_body(200, path.read_bytes(), content_type)
                return
            if url.path == "/api/coin":
                query = parse_qs(url.query)
                key = f"{query.get('symbol', [''])[0]}.{query.get('tf', [''])[0]}"
                if key in cases:
                    requests.append(key)
                    self.send_body(200, json.dumps(cases[key]).encode(), JSON_CONTENT_TYPE)
                    return
            if url.path == "/api/funnel":
                funnel = {"stages": {"PENDING": [], "FORMING": []},
                          "stage_counts": {"PENDING": 24, "FORMING": "26"}}
                self.send_body(200, json.dumps(funnel).encode(), JSON_CONTENT_TYPE)
                return
            # Auxiliary API and WebSocket connections are deliberately not live.
            self.send_body(404, b'{"detail":"Not covered by offline chart smoke"}', JSON_CONTENT_TYPE)

    with ThreadingHTTPServer(("127.0.0.1", 0), ReplayHandler) as server:
        server_thread = Thread(target=server.serve_forever, daemon=True)
        server_thread.start()
        origin = f"http://127.0.0.1:{server.server_port}"
        try:
            browser_checks(origin, cases, requests, errors)
        finally:
            server.shutdown()
            server_thread.join(timeout=2)


def browser_checks(origin, cases, requests, errors) -> None:
    remote_url = re.compile(r"^(?!" + re.escape(origin) + r"/)(?:https?|wss?)://")

    def prepare(page):
        page.set_default_timeout(6000)
        page.set_default_navigation_timeout(10_000)
        page.route(remote_url, lambda route: route.abort())
        page.on("pageerror", lambda error: errors.append(str(error)))
        return page

    print("Starting Chromium on loopback fixture server")
    with sync_playwright() as browser_api:
        browser = browser_api.chromium.launch()
        desktop = prepare(browser.new_page(viewport={"width": 1280, "height": 900}, locale="ru-RU"))
        mobile = prepare(browser.new_page(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True))
        try:
            print("Render recorded desktop view")
            desktop.goto(f"{origin}/?symbol=SOLUSDT&tf=1h", wait_until="domcontentloaded")
            summary = desktop.locator(CHART_SUMMARY)
            expect(summary).to_contain_text("Структура · 1H")
            expect(summary).to_contain_text("Вниз")
            expect(desktop.locator("#price-chart canvas").first).to_be_visible()
            desktop.locator(".terminal-chart").screenshot(path=ARTIFACTS / "sol-desktop.png")

            print("Switch SOL 1H to 4H")
            desktop.locator("#timeframe").select_option("4h")
            expect(summary).to_contain_text("Структура · 4H")
            expect(summary).to_contain_text("Вниз")
            desktop.goto(f"{origin}/?symbol=BTCUSDT&tf=1d", wait_until="domcontentloaded")
            expect(summary).to_contain_text("Смешанная структура")
            expect(summary).to_contain_text("тел: 0")
            print("Render recorded mobile view")
            mobile.goto(f"{origin}/?symbol=ETHUSDT&tf=1d", wait_until="domcontentloaded")
            expect(mobile.locator(CHART_SUMMARY)).to_contain_text("Вниз")
            expect(mobile.locator("#price-chart canvas").first).to_be_visible()
            if not mobile.locator(CHART_SUMMARY).evaluate("el => el.scrollWidth <= el.clientWidth + 1"):
                raise AssertionError("chart structure text overflows at 390px")
            mobile.screenshot(path=ARTIFACTS / "eth-mobile.png")

            print("Check numeric-only scanner funnel footer")
            desktop.goto(f"{origin}/?tab=scanner", wait_until="domcontentloaded")
            desktop.get_by_text("Воронка", exact=True).click()
            stages = desktop.locator("#funnel-content")
            expect(stages.get_by_text("Показано 0 из 24", exact=True)).to_be_visible()
            # A protocol-invalid string count must not be inserted into the footer.
            expect(stages.get_by_text("Показано 0 из 26", exact=True)).to_have_count(0)
            if set(requests) != set(cases) or errors:
                raise AssertionError(f"Expected four recorded views; requests={requests}; browser errors={errors}")
            print("BROWSER_CHART_OK: SOL 1h/4h, BTC/ETH 1d; candles, label, mobile, scanner footer, no JS exceptions")
        except Exception:
            try:
                desktop.screenshot(path=ARTIFACTS / "failure-desktop.png", timeout=3000)
            except Error as screenshot_error:
                print(f"Failure screenshot unavailable: {screenshot_error}")
            raise
        finally:
            browser.close()


if __name__ == "__main__":
    faulthandler.dump_traceback_later(75, exit=True)
    try:
        run()
    finally:
        faulthandler.cancel_dump_traceback_later()
