# Ручной выкат EdgeHunter v2

Рабочий каталог VPS — `/opt/edgehunter-v2-live`. Развёртывание использует существующие SQLite и Parquet. На сервере с уже установленной парой engine/delivery достаточно сверить ревизию, обновить отличающиеся юниты и перезапустить процессы вручную.

## 1. Проверить ревизию

```bash
live=/opt/edgehunter-v2-live
cd "$live"
git status --short --untracked-files=no
git log -1 --oneline
.venv/bin/python3 -m compileall -q .
.venv/bin/ruff check .
.venv/bin/pytest -q
bash deploy/precheck.sh
```

Если checkout отстаёт от проверенной ветки, выполните `git merge --ff-only refactor/edgehunter-v2-overhaul`. Проверьте, что отслеживаемые файлы чисты и HEAD указывает на согласованный коммит. Существующие планы прежней версии сохраняют цены и продолжают replay. Диагностика по умолчанию выбирает новую версию. Параметр `logic_version=all` включает предыдущие.

## 2. Настроить Caddy

Если у сайта ещё нет `basic_auth`, сгенерируйте хеш по запросу пароля и добавьте его в существующий блок сайта перед `reverse_proxy`.

```bash
sudo caddy hash-password
sudoedit /etc/caddy/Caddyfile
sudo caddy validate --config /etc/caddy/Caddyfile --adapter caddyfile
sudo systemctl reload caddy
```

```caddyfile
basic_auth {
    edgehunter BCRYPT_HASH
}
```

Замените `BCRYPT_HASH` результатом команды. Оставьте upstream `localhost:8765`. Для кнопки перехода из Telegram укажите HTTPS origin сайта в `EDGEHUNTER_PUBLIC_WEB_URL` через `sudoedit /etc/edgehunter.env`. Файл окружения и хеш хранятся на VPS.

## 3. Переключить или обновить процессы

При первом переходе с монолита остановите и отключите его фактический юнит. На VPS с уже установленной парой старый юнит должен быть неактивен.

```bash
sudo systemctl stop edgehunter-v2.service
sudo systemctl disable edgehunter-v2.service
```

Затем установите пару и последовательно запустите новую версию.

```bash
sudo systemctl stop edgehunter-delivery.service
sudo systemctl stop edgehunter-engine.service
sudo install -m 0644 "$live/deploy/edgehunter-engine.service" /etc/systemd/system/edgehunter-engine.service
sudo install -m 0644 "$live/deploy/edgehunter-delivery.service" /etc/systemd/system/edgehunter-delivery.service
sudo systemctl daemon-reload
sudo systemctl enable edgehunter-engine.service edgehunter-delivery.service
sudo systemctl start edgehunter-engine.service
sudo systemctl start edgehunter-delivery.service
systemctl is-active edgehunter-engine.service edgehunter-delivery.service
```

На первой установке пропустите две команды остановки split-юнитов. Существующие таймеры Farside и компакции остаются на своих местах. Текущий статус бэкапов сохраняется. При необходимости перед выкладкой задайте `EDGEHUNTER_COURSE_STOP_BUFFER_FRACTION` в диапазоне `0.10–0.20`. По умолчанию используется `0.15`.

## 4. Пять проверок после прогрева

**1. Состояние двух процессов и RSS.**

```bash
systemctl show edgehunter-engine.service edgehunter-delivery.service \
  -p Id -p ActiveState -p SubState -p MainPID -p NRestarts
ps -o pid,rss,comm -p "$(systemctl show -p MainPID --value edgehunter-engine.service),$(systemctl show -p MainPID --value edgehunter-delivery.service)"
```

**2. Ошибки гидратации и состояние WS с запуска движка.**

```bash
stamp=$(systemctl show edgehunter-engine.service -p ActiveEnterTimestamp --value)
sudo journalctl -u edgehunter-engine.service --since "$stamp" --no-pager -o cat |
  awk '/Parquet hydrate skipped/{p++} /Traceback/{t++} END{print "hydrate_skipped",p+0,"traceback",t+0}'
```

**3. Ответы шести маршрутов и время запросов.**

```bash
for route in coin scalp-map liquidations macro stats health; do
  curl -fsS --max-time 10 -o /dev/null -w "$route %{http_code} %{time_total}s\n" "http://localhost:8765/api/$route"
done
```

**4. CORE, WebSocket движка и watchdog.**

```bash
curl -fsS http://localhost:8765/api/health | "$live/.venv/bin/python3" -c '
import json, sys
p = json.load(sys.stdin)
for key in ("status", "ready_core_count", "course_core_count", "ws_connections", "ws_messages", "queue_drops_total", "watchdog"):
    print(key, p.get(key))
'
```

После прогрева ожидаются `ok`, живой поток WS, свежий flush и нулевые пропуски якорей за час. Сравните `ws_messages` в двух запросах с интервалом больше 30 секунд.

**5. Дедупликация снимков VST в SQLite.**

```bash
since_ms=$(($(date -d "$stamp" +%s) * 1000))
"$live/.venv/bin/python3" - "$live/data/edgehunter_v2_clean.db" "$since_ms" <<'PY'
import sqlite3
import sys
from pathlib import Path

with sqlite3.connect(Path(sys.argv[1]).resolve().as_uri() + "?mode=ro", uri=True) as db:
    db.execute("PRAGMA query_only=ON")
    samples, duplicates = db.execute("""
        WITH ordered AS (
          SELECT *, lag(observed_at_ms) OVER w AS previous_ms,
                   lag(positions_json) OVER w AS previous_positions,
                   lag(open_orders_json) OVER w AS previous_orders
          FROM vst_reconcile_snapshots
          WHERE observed_at_ms >= ?
          WINDOW w AS (ORDER BY id)
        )
        SELECT count(*), COALESCE(SUM(observed_at_ms - previous_ms < 300000
              AND positions_json=previous_positions AND open_orders_json=previous_orders), 0)
        FROM ordered
    """, (int(sys.argv[2]),)).fetchone()
    print("samples", samples, "premature_duplicates", duplicates)
PY
```

Проверке дедупликации нужны минимум два снимка. Одинаковый payload спустя 300 секунд является штатным heartbeat.
