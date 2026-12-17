# Delivery & UI Contract

- `delivery` runs strictly in projection-only mode reading SQLite (`--mode delivery`).
- Never call Binance REST or `asyncio.sleep(...)` for Parquet synchronization from `delivery`.
- Initialize SQLite schema before serving and send `sd_notify("READY=1")` only after readiness.
- `delivery_outbox` retries transient Telegram errors with backoff and TTL instead of burying messages in `AMBIGUOUS`.
