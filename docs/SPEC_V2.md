# EdgeHunter v2 — действующая спецификация

[Course v21](COURSE_V21_SPEC.md) · [Порядок работы с репозиторием](BRANCH_WORKFLOW.md) · [Правила проекта](../AGENTS.md)

## Назначение и процессы

EdgeHunter v2 публикует рыночную аналитику, планы Course, режимы Pump/Dump и пресеты для ручных Grid/DCA. Исполнение и сверка ордеров ограничены демоконтуром BingX VST. Боевой checkout расположен в `/opt/edgehunter-v2-live`.

| Сервис | Ответственность |
|---|---|
| `edgehunter-engine.service`, `--mode engine` | WS/REST, восстановление пропусков и Parquet, Course v21 и SignalBook, Pump/Dump, MacroRebound, ZoneWatch, VST, дочерний `screener.worker`, Watchdog, Grid Kill-Switch и запись в outbox. |
| `edgehunter-delivery.service`, `--mode delivery` | Чтение проекций и HTTP/WS на `127.0.0.1:8765`, доставка Telegram-outbox. Режим `projections_only=True` исключает рыночный REST из текущего сервиса Delivery. |

Публичный терминал обслуживается через Caddy TLS с отключённым `basic_auth`. API предоставляет GET и `/ws/live`. Старый монолитный `edgehunter-v2.service` заменён парой сервисов. Проверки выкладки описаны в [инструкции rollout](../deploy/OVERHAUL_ROLLOUT.md). [Web API](../delivery/web_api.py) · [Клиент терминала](../delivery/static/app.js)

## Анализ и доставка

LevelEngine строит структурные уровни и зоны из рыночного снимка. Анализатор связывает структуру, потоки, аномалии, ликвидации и контекст с допуском Course v21. Карта ликвидаций разделяет наблюдаемые позиции Hyperliquid и оценочную компоненту CEX. Plan admission, сопровождение в симуляции и сверка VST — разные этапы. Терминал читает проекции планов, статистику, воронку, данные рынков и состояние сервисов. Telegram-карточки Course ограничены 750 единицами UTF-16, формат `CORE S/R` содержит пробелы вокруг `/`. [LevelEngine](../engine/levels.py) · [Карта ликвидаций](../engine/liq_map.py) · [Анализатор](../engine/analyzer.py) · [Карточка](../delivery/course_card.py) · [Telegram](../delivery/tg_bot.py)

CORE и минутный радар используют отдельные WebSocket-группы. Изменение списка радара обновляет его подписки. Ротация CORE зависит от состава CORE и соответствий спотовых рынков. Валидные инструменты планов `PENDING` и `IN_TRADE` получают приоритет при отборе. Для остальных действующих CORE-пар применяются запас десять мест по обороту и допуск одного неуспешного замера ликвидности. [Сборщик](../data/market_feed.py) · [Отбор вселенной](../data/universe_manager.py)

### Pump/Dump и MacroRebound

`BSE_SHORT` сохраняется как `SHADOW_BSE_SHORT`. Карточка наблюдения помечается `SHADOW · наблюдение` и показывает виртуальные уровни, если они рассчитаны. У такого наблюдения `is_trade_entry=0`, ордеров в VST нет. После квалификации пампа проверяются локальная структура, пробой уровня, anchored VWAP и подтверждения из OI, базиса и стакана. Для оценки результата используется `bse_market_v1` с расчётным входом. `MARKET_DUMP_BREAKDOWN` — отдельный детектор режима. Активный контур не выставляет старые OTE-лимитки. MacroRebound ведёт отдельные события и исходы. [Pump/Dump](../engine/detectors/pump_dump.py) · [MacroRebound](../engine/detectors/macro_rebound.py) · [Хранение событий](../storage/repos/microstructure.py)

Код оценивает `15m`, `30m`, `1h`, `90m`, `4h`, `24h` по полным минутным окнам. Сигнал остаётся в выборке до записи всех поддерживаемых горизонтов в пределах окна поиска истории. Уже записанные горизонты пропускаются. [Выборка исходов](../storage/repos/microstructure.py#L437) · [Оценка горизонтов](../app.py#L2441)

### Telegram и режимы терминала

- Маршрутизация сохраняет карточки и сопровождение Course, доступные уведомления Pump/Dump, минутный Tier 1, крупные движения (для BTC порог 15m равен ±1%), календарь USD High/Medium и критические инциденты Watchdog. Отправка использует настроенные темы и разрешённые резервы. Pump/Dump формирует `BSE_SHORT`, `MARKET_DUMP_BREAKDOWN` и 15m-наблюдения `EARLY_IGNITION` и `PUMP_EXHAUSTION`. Последние два записываются без торгового плана и не меняют состояние BSE-SHORT. [Пайплайн](../app.py) · [Отправка](../delivery/service.py)
- По умолчанию публикация сырых сигналов радара уровней и предупреждений Grid/DCA отключена. Сырые события радара сохраняются для терминала. Последнее предупреждение или стоп-сигнал Grid на пару инструмент и уровень сохраняется в `runtime_snapshots` с двухчасовой дедупликацией. Сканер показывает эти записи за 24 часа. Отдельные флаги конфигурации управляют этими маршрутами и проверяются при обработке outbox. [Настройки](../config.py) · [Outbox](../delivery/outbox.py)
- В режиме «Структура» график отдаёт приоритет значимым уровням старших ТФ и свежим зонам. Линии закрытой сделки появляются при явном выборе записи в журнале. Магниты ликвидаций по умолчанию видны в режиме «Ликвидации». Нижняя панель показывает таймфрейм потока OI/CVD. [Клиент терминала](../delivery/static/app.js)


### BingX VST

Активная конфигурация использует `bingx_vst_enabled=True` и VST-хост `https://open-api-vst.bingx.com`. Этот адрес проверяет `deploy/precheck.sh`. Адаптер блокирует конкурирующий вход по занятому символу и сверяет заявки, исполнения, позиции и защиту. Дополнительно действует портфельный лимит демопозиций и ожидающих входов одного направления (по умолчанию 4, значение 0 снимает лимит). Старший ТФ может заменить младший неисполненный лимит по правилам адаптера. При неоднозначном ответе используется сверка по детерминированному `clientOrderId` и повтор запроса для временных сбоев.

`TRAP_BE` — трек исполнения выхода по безубытку с сохранением исходного SL. В режиме, допускающем заявки, адаптер пытается рыночным ордером закрыть осиротевшую демопозицию, если символ отсутствует среди активных сопровождаемых сделок и на нём нет открытого SL или TP поддерживаемого типа. Наличие любой такой заявки по символу пропускает автозакрытие. [Адаптер VST](../execution/bingx_vst_adapter.py) · [Предпроверка хоста](../deploy/precheck.sh)

## SQLite

Рабочая БД — `data/edgehunter_v2_clean.db`, WAL, миграции устанавливают `user_version=14`. Для диагностики используется URI с `mode=ro` и `PRAGMA query_only=ON`.

| Назначение | Таблицы |
|---|---|
| Планы, зональные допуски и симуляция | `signals`, `signal_zone_uses`, `zones`, `working_trades`, `trade_events`, `trades_outcomes` |
| Демо-сверка | `vst_fills`, `vst_reconcile_snapshots`, `vst_demo_orders` |
| Детекторы и календарь | `microstructure_events`, `pump_dump_state`, `pump_dump_outcomes`, `macro_events`, `macro_rebound_events`, `macro_rebound_outcomes` |
| Доставка и состояние | `delivery_outbox`, `runtime_snapshots`, `service_state`, `assets_meta` |
| Радар и наблюдение зон | `minute_alert_candidates`, `minute_impulse_waves`, `breakout_zone_watch`, `breakout_zone_latches` |
| Карта и исполнения ликвидаций BTC/ETH | `liquidation_frames`, `liquidation_executions` |
| Скринер и ручные боты | `screener_grid_dca_latest`, `screener_grid_dca_history`, `active_manual_bots`, `active_manual_bot_alerts` |

`outcomes_ab` — SQL-представление для сравнения исходов. `anomalies` и `pump_dump_signals` — представления над `microstructure_events`. `/api/stats` использует текущую версию Course по умолчанию. [Миграции и представления](../storage/sqlite_repo.py) · [Репозитории](../storage/repos/) · [Статистика API](../delivery/web_api.py#L1371)

Фреймы ликвидаций пишутся раз в пятиминутный бакет, если карта построена в этом бакете. Для исполнений SQLiteWriter сохраняет дельту с перекрытием в две секунды, валидирует и округляет составной ключ. Очистка обеих таблиц работает по независимому пятиминутному таймеру на символ, срок хранения составляет 48 часов. Публичная история возвращает последние 24 часа для BTCUSDT и ETHUSDT. Проекции карты доступны и для других отслеживаемых контрактов. [Хранилище исполнений и фреймов](../storage/repos/liquidation_history.py) · [Роуты API](../delivery/web_api.py)

## Parquet

Корень — `data/parquet/`. Запись идёт в `candles/<tf>/YYYY-MM-DD/` для `1m`, `5m`, `15m`, `1h`, `4h`, `1d`, `1w` и в `flow/YYYY-MM-DD/`. Writer публикует stage-файлы. Чтение учитывает stage и компактные разделы, компакция объединяет их по ключам.

| Набор | Ключ и данные |
|---|---|
| Candles | `symbol`, `timeframe`, `ts_ms`, `open`, `high`, `low`, `close`, `volume`, `quote_volume`, `taker_buy_quote`, `ingested_ns` |
| Flow | `symbol`, `ts_ms`, `spot_cvd`, `perp_cvd`, `oi_usd`, `oi_agg_usd`, `oi_venues_mask`, `funding_rate`, `funding_interval_h`, `basis_pct`, `spot_quote_volume`, `obi_top5`, `mark_price`, `ingested_ns` |

Временные поля целочисленные, `ts_ms` — Unix ms, `ingested_ns` — Unix ns. В flow маска бирж имеет тип UInt16, интервал funding — Int16, числовые рыночные поля — Float64. Дополнительные поля flow nullable. Исторические записи или данные вне окна свежести могут содержать `null`. При объединении сохраняются последние пригодные значения flow по полям, а `oi_agg_usd` и маска выбираются совместно. [Физическая схема](../storage/parquet_schema.py) · [Запись и чтение](../storage/parquet_recorder.py)
