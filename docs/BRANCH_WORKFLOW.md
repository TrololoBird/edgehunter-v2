# Работа с репозиторием EdgeHunter v2

Начинайте с `/opt/edgehunter-v2-live`. Проверьте ветку и рабочее дерево через `git status --short --branch`, проверьте чужие незакоммиченные правки и соберите пригодные изменения в отдельные коммиты перед собственными. Перед публикацией убедитесь, что дерево чистое. Ветки и рабочие копии выбирайте по задаче. Исторические ветки и планы сами по себе не определяют рабочую линию. Каталог `/opt/edgehunter` принадлежит v1 и находится за пределами работы над v2. [Правила проекта](../AGENTS.md) · [Ограничения checkout](../.agents/rules/01-core-guardrails.md)

## Гейт

Перед коммитом применяйте гейт из `AGENTS.md`. Новые тесты ограничены инвариантами конфигурации, API, хранилища и VST.

```bash
.venv/bin/ruff check . &&
.venv/bin/pyright &&
.venv/bin/python -m compileall -q -x '/\.venv(/|$)' . &&
EDGEHUNTER_PYTHON=.venv/bin/python bash deploy/precheck.sh &&
node --check delivery/static/app.js &&
.venv/bin/pytest -q &&
git diff --check
```

## Боевые данные, бэкапы и выкладка

- Для диагностики открывайте `data/edgehunter_v2_clean.db` через `?mode=ro` и `PRAGMA query_only=ON`. Изменение боевой БД, checkpoint WAL и удаление истории Parquet требуют явного запроса владельца. Не выводите секреты конфигурации.
- Штатный `edgehunter-backup.timer` запускает резервное копирование в `/var/backups/edgehunter/YYYYMMDD/`. Подготовленный для выкладки git bundle храните в `/var/backups/edgehunter/` и проверьте через `git bundle verify`. Временные копии не помещайте в репозиторий. [Скрипт резервирования](../deploy/edgehunter-backup.sh)
- При согласованной выкладке проверьте владельца checkout и `.git` (`edgehunter:edgehunter`), сохраните и проверьте git bundle, отправьте текущую ветку, затем выполните rollout. После `READY` повторно проверьте оба сервиса, `tools/live_smoke.py`, журнал и все пять групп метрик движка из `AGENTS.md`. Для правок интерфейса проверяйте вкладки, консоль и сетевые ответы в Chromium, включая мобильный размер. Документационные изменения сами по себе не требуют перезапуска. [Rollout](../deploy/OVERHAUL_ROLLOUT.md)
