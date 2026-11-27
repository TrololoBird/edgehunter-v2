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

Скрипт ставит пакеты, синхронизацию времени (chrony — подписанные запросы к BingX требуют точных часов), swap 2 ГБ,
Python 3.14 через uv, venv с зависимостями, фаервол (открыт только SSH) и службу systemd.

Для чистого старта не переносите старые журналы, свечи, состояние Scanner,
выгрузки рекордера или каталоги runtime-кэша. Установленные в репозитории
файлы `models/` содержат входные параметры аналитики и остаются частью кода.
При необходимости перенесите только локальные настройки без секретов:

```bash
scp config.local.toml root@SERVER:/opt/edgehunter-v2-live/  # локальные настройки; добавьте [web] open_browser = false
chown -R edgehunter:edgehunter /opt/edgehunter-v2-live
systemctl start edgehunter-bot
```

Ключи BingX задаются только в `/etc/edgehunter.env`, не в TOML.
Текущий runtime создаёт новые файлы `data/signals_v2.db`,
`data/demo_trades_v2.db` и `data/scanner_state_v2.json` по мере работы. Не
переименовывайте старые файлы в эти пути и не копируйте в новый запуск
исторические свечи или сигналы.

## Работа

| Что | Команда |
|---|---|
| статус | `systemctl status edgehunter-bot` |
| лог в реальном времени | `journalctl -u edgehunter-bot -f` (и `/opt/edgehunter-v2-live/scanner.log`) |
| перезапуск (корректный, с сохранением) | `systemctl restart edgehunter-bot` |
| обновление кода | `cd /opt/edgehunter-v2-live && sudo -u edgehunter git pull && systemctl restart edgehunter-bot` |
| дашборд с ноутбука | `ssh -L 8765:127.0.0.1:8765 root@SERVER`, затем открыть http://127.0.0.1:8765 |
| статистика | `cd /opt/edgehunter-v2-live && sudo -u edgehunter .venv/bin/python stats.py --days 7` |

Всё после install.sh одной командой: `bash /opt/edgehunter-v2-live/deploy/setup_server.sh` (свежий код, версии ключевых пакетов из constraints.txt — polars 2.0.0, ccxt 4.5.92 и др., конфиг,
публичный дашборд, запуск). Бот слушает только 127.0.0.1; Caddy открывает дашборд без логина по HTTPS на
`https://<ip>.sslip.io` (`deploy/web_access.sh`). Публичные `/api/history` и `/api/demo` показывают журнал сигналов,
цены и результаты демосделок, включая PnL в USD. Размещайте дашборд публично только если эта информация может быть
доступна любому посетителю. `/api/coin` может запрашивать дополнительные биржевые свечи для тикера вне текущего
списка; неограниченные повторные запросы способны расходовать общий REST-бюджет Scanner. Отправка в Telegram
(`/api/briefing?send=1`) и `/api/debug` отвечают только локальным запросам (`webui._local`).

## Резервные копии

Резервное копирование выполняет `edgehunter-backup.timer` (03:30 UTC), зависимости проверяет `edgehunter-deps.timer` (понедельник 06:00 UTC), ETF-потоки и биржевой календарь обновляет `edgehunter-farside.timer` (07:30 и 13:30 UTC). Не добавляйте параллельный cron для тех же файлов.

## Статус стратегий и демо

ML training/retraining and the legacy strategy research runners are not part of
the current runtime workflow. Keep the demo executor disabled until the open
execution safety has been separately reviewed, including reconciliation,
in-flight risk limits, order identity, failure handling, and restart behavior.

## Компакция Parquet EdgeHunter v2

После обновления и перезапуска `edgehunter-v2.service` установите таймер:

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
