---
description: Delivery server, Web API, frontend JS, and Telegram card rules
---

1. **Public read boundary.** The split Delivery service serves GET and `/ws/live` on `127.0.0.1:8765` through Caddy TLS. `projections_only=True` uses Engine projections and archives. Non-CORE charts can use on-demand Binance REST with a shared `aiohttp.ClientSession`, bounded concurrency and singleflight. Keep blocking SQLite and Polars work off the HTTP event loop.
2. **Health.** Market freshness comes from the Engine projection. Delivery reports worker degradation independently. Keep worker retries separate from HTTP/WS lifecycle and preserve `null` for unavailable polling metrics.
3. **SQLite and UI verification.** Keep the read pool query-only. Use `EXPLAIN QUERY PLAN` for new live queries. After UI edits run `node --check delivery/static/app.js` and inspect the visible terminal, statistics and system views for console, page and HTTP errors.
4. **Telegram formatting.** Keep Course captions within 750 UTF-16 units. Use configured watchdog destinations and preserve outbox follow-up idempotency. The retired Screener and Grid/DCA have no Delivery routes or workers.
