---
name: eh-ui-audit
description: Verify Delivery HTTP endpoints, UI rendering across tabs, and Caddy basic_auth protection.
---

# EdgeHunter UI & Delivery Audit

1. Verify `delivery/static/app.js` syntax: `node --check delivery/static/app.js`.
2. Measure local FastAPI endpoint latencies against `http://127.0.0.1:8765`:
   - `/api/health`
   - `/api/stats`
   - `/api/screener/grid-dca`
   - `/api/pump-dump`
   - `/api/coin?symbol=BTCUSDT`
   - `/api/liquidations?symbol=BTCUSDT`
3. Verify Caddy reverse proxy rejects unauthenticated requests (`401`) on HTTPS without leaking credentials.
4. When Playwright or headless Chromium is available, load `http://127.0.0.1:8765/`, navigate all visible tabs (`Терминал`, `Сканеры и боты`, `Диагностика`, `Система`), and confirm zero uncaught console errors or failed API requests.
