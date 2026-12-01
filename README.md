# EdgeHunter

EdgeHunter is a signal analytics bot for manual trade selection. The
`edgehunter-v2.service` unit starts `python -m app`. The app ingests market
data, evaluates Course signals, tracks model outcomes and serves the web
dashboard and Telegram alerts. The Grid/DCA screener runs as a child process
and publishes classifications and presets. The runtime has no order submission.

## Python and verification

The service uses Python 3.14. Install runtime dependencies and verify a checkout
before restarting the service.

```bash
python -m pip install -r requirements.txt -c constraints.txt
python -m compileall -q .
EDGEHUNTER_PYTHON=python ./deploy/precheck.sh
```

Keep credentials in environment variables and local settings in the ignored
`config.local.toml`. The live journal is `data/edgehunter_v2_clean.db` and
market history is stored under `data/parquet/`.

See [deployment instructions](deploy/README.md) for the systemd workflow and
read-only `tools/live_smoke.py` check.
