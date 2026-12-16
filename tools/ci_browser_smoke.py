"""Chromium smoke against repository UI and recorded public OHLCV, with no live sockets."""

from __future__ import annotations

import json
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from playwright.sync_api import Route, expect, sync_playwright

ROOT = Path(__file__).resolve().parents[1]
STATIC = ROOT / "delivery" / "static"
ORIGIN = "https://edgehunter.test"
ARTIFACTS = ROOT / "artifacts" / "chart"
FIXTURES = ROOT / "tests" / "fixtures" / "chart_public_bars.json"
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

    def serve(route: Route) -> None:
        url = urlsplit(route.request.url)
        if url.scheme != "https" or url.netloc != "edgehunter.test" or route.request.method != "GET":
            route.abort()
        elif url.path in STATIC_FILES:
            route.fulfill(path=str(STATIC / STATIC_FILES[url.path]))
        elif url.path == "/api/coin":
            query = parse_qs(url.query)
            key = f"{query.get('symbol', [''])[0]}.{query.get('tf', [''])[0]}"
            if key in cases:
                requests.append(key)
                route.fulfill(json=cases[key])
            else:
                route.fulfill(status=404, json={"detail": f"No recorded fixture for {key}"})
        elif url.path.startswith("/api/"):
            # Auxiliary panes are outside this candle-to-chart smoke.
            route.fulfill(status=404, json={"detail": "Not covered by this offline chart smoke"})
        else:
            route.fulfill(status=404, body="Not found")

    def prepare(page):
        page.route("**/*", serve)
        page.route_web_socket("**/*", lambda socket: socket.close())
        page.on("pageerror", lambda error: errors.append(str(error)))
        return page

    with sync_playwright() as browser_api:
        browser = browser_api.chromium.launch()
        desktop = prepare(browser.new_page(viewport={"width": 1280, "height": 900}, locale="ru-RU"))
        mobile = prepare(browser.new_page(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True))
        try:
            desktop.goto(f"{ORIGIN}/?symbol=SOLUSDT&tf=1h", wait_until="domcontentloaded")
            summary = desktop.locator("#chart-structure-summary")
            expect(summary).to_contain_text("Структура · 1H")
            expect(summary).to_contain_text("Вниз")
            expect(desktop.locator("#price-chart canvas").first).to_be_visible()
            desktop.locator(".terminal-chart").screenshot(path=ARTIFACTS / "sol-desktop.png")

            desktop.locator("#timeframe").select_option("4h")
            expect(summary).to_contain_text("Структура · 4H")
            expect(summary).to_contain_text("Вниз")
            desktop.goto(f"{ORIGIN}/?symbol=BTCUSDT&tf=1d", wait_until="domcontentloaded")
            expect(summary).to_contain_text("Смешанная структура")
            expect(summary).to_contain_text("тел: 0")
            mobile.goto(f"{ORIGIN}/?symbol=ETHUSDT&tf=1d", wait_until="domcontentloaded")
            expect(mobile.locator("#chart-structure-summary")).to_contain_text("Вниз")
            expect(mobile.locator("#price-chart canvas").first).to_be_visible()
            if not mobile.locator("#chart-structure-summary").evaluate("el => el.scrollWidth <= el.clientWidth + 1"):
                raise AssertionError("chart structure text overflows at 390px")
            mobile.screenshot(path=ARTIFACTS / "eth-mobile.png")
            if set(requests) != set(cases) or errors:
                raise AssertionError(f"Expected four recorded views; requests={requests}; browser errors={errors}")
            print("BROWSER_CHART_OK: SOL 1h/4h, BTC/ETH 1d; candles, label, mobile, no JS exceptions")
        except Exception:
            desktop.screenshot(path=ARTIFACTS / "failure-desktop.png", timeout=3000)
            raise
        finally:
            browser.close()


if __name__ == "__main__":
    run()
