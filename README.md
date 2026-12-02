# EdgeHunter

EdgeHunter is a signal analytics bot for manual trade selection. In production it runs as two systemd services from `/opt/edgehunter-v2-live`:

- `edgehunter-engine.service` (`python -m app --mode engine`): ingests market data, records Parquet history, evaluates Course signals and detectors, tracks model outcomes, reconciles BingX VST demo state, and queues Telegram notifications.
- `edgehunter-delivery.service` (`python -m app --mode delivery`): serves the web terminal (`127.0.0.1:8765`) and delivers Telegram cards/alerts from SQLite projections and Parquet.
- The Grid/DCA screener runs as a child process when enabled (`grid_dca_enabled`) and publishes classifications and presets.

## Python and verification

The VPS `.venv` uses Python 3.14 (CI tests Python 3.13 and 3.14). Install runtime dependencies and verify a checkout before restarting services:

```bash
python -m pip install -r requirements.txt -c constraints.txt
python -m compileall -q .
ruff check .
pytest -q
EDGEHUNTER_PYTHON=.venv/bin/python ./deploy/precheck.sh
```

Keep credentials in environment variables (`/etc/edgehunter.env`) and local settings in the ignored `config.local.toml`. The live journal is `data/edgehunter_v2_clean.db` and market history is stored under `data/parquet/`.

See [deployment instructions](deploy/README.md) and [overhaul rollout](deploy/OVERHAUL_ROLLOUT.md) for the systemd workflow and post-deploy checks.
