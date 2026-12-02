# Ручной выкат EdgeHunter v2

Команды рассчитаны на VPS, где текущий сервис работает из `/opt/edgehunter-v2-live`. Ветка модернизации проверяется в отдельном worktree. Перед выкатом нужен локальный доступ к backup и консоли VPS.

## 1. Проверить ревизию и сохранить журналы

```bash
live=/opt/edgehunter-v2-live
ref=refactor/edgehunter-v2-overhaul
git -C "$live" status --short --untracked-files=no
git -C "$live" merge-base --is-ancestor HEAD "$ref"
git -C "$live" log -1 --oneline "$ref"
sudo systemctl start edgehunter-backup.service
sudo systemctl show edgehunter-backup.service -p Result -p ExecMainStatus
```

Продолжайте после чистого статуса отслеживаемых файлов, успешной проверки ancestry и результата backup `success`. Сохраните отдельную копию Parquet или снимок файловой системы, если нужен полный откат архива.

## 2. Настроить аутентификацию Caddy

```bash
sudo caddy hash-password
sudoedit /etc/caddy/Caddyfile
sudo caddy validate --config /etc/caddy/Caddyfile --adapter caddyfile
sudo systemctl reload caddy
```

В блок существующего сайта перед `reverse_proxy` добавьте указанное ниже. Замените `BCRYPT_HASH` выводом команды `caddy hash-password`. Пароль вводится по запросу. Не помещайте значения в репозиторий.

```caddyfile
basic_auth {
    edgehunter BCRYPT_HASH
}
```

Для Telegram deep link через `sudoedit /etc/edgehunter.env` добавьте `EDGEHUNTER_PUBLIC_WEB_URL` с HTTPS origin этого сайта. Endpoint Caddy остаётся на прежнем локальном порту доставки.

## 3. Остановить монолит и запустить новую пару

```bash
sudo systemctl stop edgehunter-v2.service edgehunter-v2-parquet-compact.timer
sudo systemctl stop edgehunter-v2-parquet-compact.service
git -C "$live" merge --ff-only "$ref"
sudo install -m 0644 "$live/deploy/edgehunter-engine.service" /etc/systemd/system/edgehunter-engine.service
sudo install -m 0644 "$live/deploy/edgehunter-delivery.service" /etc/systemd/system/edgehunter-delivery.service
sudo systemctl daemon-reload
sudo systemctl disable edgehunter-v2.service
sudo systemctl enable --now edgehunter-engine.service edgehunter-delivery.service
sudo systemctl start edgehunter-v2-parquet-compact.timer
```

Farside сохранён. Его таймер и deploy precheck остаются активными. SQLite выполняет миграции в движке. Delivery использует ту же БД и читает рыночные снимки через read-only соединения. Миграция Parquet идёт при естественной записи новых файлов, reader поддерживает старый формат.

## 4. Проверить read-only

```bash
sudo systemctl show edgehunter-engine.service edgehunter-delivery.service -p ActiveState -p MainPID -p MemoryCurrent
sudo journalctl -u edgehunter-engine.service -u edgehunter-delivery.service -b --since '15 minutes ago' --no-pager -g 'Parquet hydrate skipped|Binance|v2-.*failed'
curl -fsS http://localhost:8765/api/health | "$live/.venv/bin/python3" -m json.tool
for route in coin scalp-map liquidations macro stats health; do
  curl -fsS -o /dev/null -w "$route %{http_code} %{time_total}s\n" "http://localhost:8765/api/$route"
done
"$live/.venv/bin/python3" - "$live/data/edgehunter_v2_clean.db" <<'PY'
import sqlite3
import sys
from pathlib import Path

with sqlite3.connect(Path(sys.argv[1]).resolve().as_uri() + "?mode=ro", uri=True) as db:
    db.execute("PRAGMA query_only=ON")
    print(db.execute("""
        WITH recent AS (
          SELECT observed_at_ms,positions_json,open_orders_json
          FROM vst_reconcile_snapshots ORDER BY id DESC LIMIT 2000
        ), ordered AS (
          SELECT *, lag(observed_at_ms) OVER w AS previous_ms,
                 lag(positions_json) OVER w AS previous_positions,
                 lag(open_orders_json) OVER w AS previous_orders
          FROM recent WINDOW w AS (ORDER BY observed_at_ms)
        )
        SELECT count(*) FROM ordered WHERE observed_at_ms - previous_ms < 300000
          AND positions_json=previous_positions AND open_orders_json=previous_orders
    """).fetchone()[0])
PY
```

После прогрева в health должны быть два PID, свежий flush и живой WS движка. Смотрите журнал нового запуска на отсутствие `Parquet hydrate skipped`. Для проверки дедупликации замените окно запроса на время нового запуска, если в последних строках остаются докатные снимки. Одинаковый payload спустя 300 секунд является штатным heartbeat.
