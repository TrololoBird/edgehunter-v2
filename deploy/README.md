# Деплой бота на VPS

Бот держит постоянные соединения с 6 биржами, пишет журнал SQLite и данные рекордера (~270 МБ в сутки), ему нужно
~1–1.5 ГБ RAM. Поэтому — свой VPS с systemd, а не бесплатные PaaS:

- **Railway / Render не подходят**: их сервера в основном в США, а Binance отвечает американским IP ошибкой 451
  (бот не получит данных); диск там временный (журнал и состояние пропадут при каждом переразвёртывании); бесплатного
  тарифа хватает на ~0.5 ГБ RAM.
- **Где брать VPS**: любой провайдер с площадкой в Европе или Азии (Германия, Нидерланды, Финляндия, Сингапур,
  Токио): 2 vCPU, 4 ГБ RAM, 80 ГБ диска — этого хватает с запасом. Перед оплатой проверьте, что с сервера отвечает
  `curl -s https://fapi.binance.com/fapi/v1/ping` (вернёт `{}`), и что страна провайдера не запрещена правилами
  Binance / BingX.
- VPN на сервере не нужен — отсюда пропадут таймауты и «timestamp is invalid», которые даёт VPN на ноутбуке.

## Установка (Ubuntu 24.04, от root)

```bash
git clone <ваш репозиторий> /opt/edgehunter-v2-live        # или scp -r папку проекта (без .venv, data, history_cache)
bash /opt/edgehunter-v2-live/deploy/install.sh
```

Скрипт ставит пакеты, синхронизацию времени (chrony), swap 2 ГБ,
Python 3.14 через uv, venv с зависимостями, фаервол (открыт только SSH) и службу systemd.

Для чистого старта не переносите старые журналы, свечи, состояние старого сканера,
выгрузки рекордера или каталоги runtime-кэша. Установленные в репозитории
файлы `models/` содержат входные параметры аналитики и остаются частью кода.
При необходимости перенесите только локальные настройки без секретов:

```bash
scp config.local.toml root@SERVER:/opt/edgehunter-v2-live/  # локальные настройки
chown -R edgehunter:edgehunter /opt/edgehunter-v2-live
systemctl start edgehunter-engine.service edgehunter-delivery.service
```

Секреты интеграций задаются в `/etc/edgehunter.env`. Движок создаёт журнал
`data/edgehunter_v2_clean.db` и рыночный архив `data/parquet/`. Актуальный
чеклист выката и переключения с прежнего монолита `edgehunter-v2.service`
находится в `deploy/OVERHAUL_ROLLOUT.md`.

## Работа

| Что | Команда |
|---|---|
| статус | `systemctl status edgehunter-engine edgehunter-delivery` |
| лог в реальном времени | `journalctl -u edgehunter-engine -u edgehunter-delivery -f` |
| перезапуск (корректный, с сохранением) | `systemctl restart edgehunter-engine edgehunter-delivery` |
| обновление кода | `cd /opt/edgehunter-v2-live && sudo -u edgehunter git pull && systemctl restart edgehunter-engine edgehunter-delivery` |
| дашборд с ноутбука | `ssh -L 8765:127.0.0.1:8765 root@SERVER`, затем открыть http://127.0.0.1:8765 |
| проверка после выката | `cd /opt/edgehunter-v2-live && .venv/bin/python tools/live_smoke.py` и раздел 4 в `deploy/OVERHAUL_ROLLOUT.md` |

`deploy/setup_server.sh` обновляет код и зависимости, настраивает Caddy и
перезапускает сервис. Сам сервис слушает только `127.0.0.1:8765`.
Статистика доступна в `/api/stats`. Запрос `/api/coin` для тикера вне
основного списка может запросить дополнительные биржевые данные.

## Резервные копии

Резервное копирование выполняет `edgehunter-backup.timer` (03:30 UTC), зависимости проверяет `edgehunter-deps.timer` (понедельник 06:00 UTC), ETF-потоки и биржевой календарь обновляет `edgehunter-farside.timer` (07:30 и 13:30 UTC). Не добавляйте параллельный cron для тех же файлов.

## Компакция Parquet EdgeHunter v2

После обновления и перезапуска `edgehunter-engine.service` и `edgehunter-delivery.service` установите таймер:

```bash
sudo install -m 644 deploy/edgehunter-v2-parquet-compact.{service,timer} /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now edgehunter-v2-parquet-compact.timer
```

Таймер запускается ежедневно в 03:15 UTC и объединяет завершённые сегменты
до начала текущих суток UTC. Для однократного сжатия накопившихся сегментов
текущих суток используйте из корня проекта:

```bash
sudo -u edgehunter .venv/bin/python -m storage.parquet_compact --include-open-day
```

Запись и компакция используют общий lock каждой месячной партиции. До удаления
старых файлов новый файл проверяется повторным чтением и публикуется атомарно.
