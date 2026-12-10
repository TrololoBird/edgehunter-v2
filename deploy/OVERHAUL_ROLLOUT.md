# Ручной выкат EdgeHunter v2

Рабочий каталог VPS — `/opt/edgehunter-v2-live`. Развёртывание использует существующие SQLite и Parquet. На сервере с уже установленной парой engine/delivery достаточно сверить ревизию, обновить отличающиеся юниты и перезапустить процессы вручную.

## 1. Проверить ревизию

```bash
live=/opt/edgehunter-v2-live
cd "$live"
git status --short --branch
git log -1 --oneline
```

Убедитесь, что HEAD совпадает с согласованной ревизией и рабочее дерево чистое. Перед отправкой ветки и рестартом запустите полный гейт и проверьте git bundle. [Порядок работы](../docs/BRANCH_WORKFLOW.md)

## 2. Проверить Caddy

Публичный Caddy обслуживает интерфейс и API без `basic_auth`, с upstream `127.0.0.1:8765`. Публичный API ограничен GET и WebSocket `/ws/live`. Браузер использует HTTPS; адрес для ссылок Telegram задаётся через `EDGEHUNTER_PUBLIC_WEB_URL`. При обычном обновлении приложения конфигурация прокси остаётся прежней.

## 3. Переключить или обновить процессы

При первом переходе с монолита остановите и отключите его фактический юнит. На VPS с уже установленной парой старый юнит должен быть неактивен.

```bash
sudo systemctl stop edgehunter-v2.service
sudo systemctl disable edgehunter-v2.service
```

Для уже установленной пары перед рестартом сравните оба юнита с версиями в `deploy/`. Если файл изменился, установите соответствующую версию и выполните `systemctl daemon-reload`. Для первой установки включите оба юнита через `systemctl enable`.

```bash
sudo systemctl restart edgehunter-engine.service edgehunter-delivery.service
systemctl is-active edgehunter-engine.service edgehunter-delivery.service
```

Дождитесь `READY`, затем возьмите второй замер после прогрева. Таймеры Farside, компакции и штатного резервирования продолжают работу.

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
