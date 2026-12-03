---
description: Delivery server, Web API, frontend JS, and Telegram card rules
---

1. **Read-Only Delivery Boundary**: `edgehunter-delivery.service` runs `--mode delivery` (`projections_only=True`) on `127.0.0.1:8765`, fronted by Caddy TLS + `basic_auth`. Never invoke direct Binance/BingX market REST loops or blocking sync I/O (`urllib.request`, un-offloaded Polars/SQLite scans) on the FastAPI event loop. Use shared `aiohttp.ClientSession` with bounded concurrency (`Semaphore`) and singleflight coalescing for on-demand requests.
2. **SQLite Read Performance**: Keep `ReadOnlySQLitePool` pragmas (`busy_timeout=10000`, `cache_size=-16000`, `temp_store=MEMORY`) and covering indexes intact. Validate new queries against live schema with `EXPLAIN QUERY PLAN`.
3. **UI Verification**: Any edit to `delivery/static/app.js` or `delivery/static/index.html` must pass `node --check delivery/static/app.js` and render without console/page errors or unexpected HTTP 5xx responses across Dashboard tabs (`Terminal`, `Screener/Bots`, `Diagnostics`, `System`).
4. **Telegram Formatting**: Keep `render_course_card` captions within `<= 750` UTF-16 units (`TelegramBot.trim_caption`). Route system Watchdog and Grid Kill-Switch notifications through `bot.send(..., topic="Демо / Сервис")`.
