# mainproject — крипто-мониторинг и Telegram-алерты

Набор асинхронных ботов на Python: следят за биржами и Telegram-аккаунтами, шлют алерты в Telegram.
Настройки ботов живут в MongoDB, секреты — только в `.env`. Прод — Docker-контейнер в Azure Container Instances.
Владелец проекта общается на русском: отвечай и пиши комментарии к изменениям по-русски.

## Структура

```
mainproject-main/
├── .env                      # секреты (в .gitignore) — читать можно только имена переменных, значения не выводить
├── README.md                 # описание модулей и схемы MongoDB-конфигов
└── funding_checker/
    ├── src/
    │   ├── main.py           # точка входа: asyncio.gather() запускает включённые боты
    │   ├── volume_tracker.py # аномальные объёмы + по выбору: серии зелёных свечей, затишье (движок проверок)
    │   ├── volume_bot.py     # команды volume-бота: пары и проверки кнопками → volume_tracker_tokens; /price, /prices
    │   ├── price_alerts.py   # 🎯 ценовые алерты: пара + рынок + биржа + цена, касание, один раз (проверка в volume-боте)
    │   ├── telegram_tracker.py # Telethon user-аккаунты слушают сообщения от target-аккаунтов → алерт ботом
    │   ├── tracker_bot.py    # команды бота трекера: вход в аккаунт (номер → код → 2FA), аккаунты и цели кнопками
    │   ├── support_bot.py    # бот-помощник: наблюдения (WATCHERS), /tasks, /add; «✅ Участвую» → /my, /active, Notion, напоминания; крупные промо OKX/Bybit — только уведомление
    │   ├── birthdays.py      # дни рождения: таблица Notion → строки в Plans → Tasks (шаг цикла support_bot)
    │   ├── launchx_okx_trader.py # OKX X Launch: круги «купить → продать» через OKX DEX API (X Layer), стопы, журнал
    │   ├── launchx_okx_bot.py    # бот LaunchX: карточка кампании кнопками, проверка, 🚀 реальные круги с подтверждением
    │   ├── earn_tracker.py   # сводки Earn (по чистой доходности) + «✅ Участвую» → вилки Earn/шорт: алерты роста цены, ликвидации, выгодности, фандинга
    │   ├── setup_accounts.py # CLI: добавить Telethon-аккаунт (логин, session_string → MongoDB)
    │   ├── test_notification.py # ручная проверка отправки алерта
    │   ├── funding_monitor.py  # фандинг пробил порог (±) перед расчётом; токены и настройки — командами бота
    │   └── utils/
    │       ├── exchanges.py  # ExchangeAPI + адаптеры: Bybit, Binance, OKX, Bitget, BingX,
    │       │                 #   Gate, Hyperliquid, Asterdex; фабрика get_exchange_api()
    │       ├── http.py       # общий aiohttp SessionManager + fetch_json
    │       ├── telegram.py   # TelegramManager, escape_markdown
    │       ├── tg_bot.py     # BotApi: команды, inline-кнопки, getUpdates (earn_tracker, funding_monitor)
    │       ├── funding.py    # Funding/fetch_funding: ставка, расчёт, интервал → годовые; PERP_EXCHANGES
    │       ├── perp_market.py # свечи 5м и история фандинга перпов Binance/Bybit/OKX (риск цены, средний фандинг)
    │       ├── notion.py     # NotionApi + NotionPlans: строки акций на странице Plans по дате
    │       ├── stables.py    # долларовые стейблы: общий список проекта (+ добавленные кнопкой в MongoDB)
    │       ├── pairs.py      # пара → монета + котировка по справочнику Binance/Bybit/OKX; курс котировки в $
    │       └── logger.py
    ├── requirements.txt
    ├── Dockerfile            # python:3.12-slim, CMD python src/main.py
    ├── setup_venv.sh         # пересобрать локальный .venv на Python 3.12
    ├── redeploy.sh           # сборка в ACR + пересоздание ACI
    ├── generate_aci_yaml.py  # .env → final_deployment.yaml (переменные окружения контейнера)
    └── aci_template.yaml
```

Включение/выключение ботов — комментарии в `asyncio.gather()` в `main.py`. Сейчас работают все шесть: `volume_tracker`, `telegram_tracker`, `earn_tracker`, `funding_monitor`, `support_bot`, `launchx_okx`.

## Конфигурация

- **MongoDB** — у каждого бота своя база и коллекция (имена в env `MONGO_DB_NAME_*` / `MONGO_COLLECTION_NAME_*`), у каждого документа флаг `global_tracking`. Схемы описаны в `README.md`. Конфиги перечитываются на лету — менять поведение бота часто можно без деплоя.
- `volume_tracker`: настройки — документ `_id: "settings"` в `MONGO_COLLECTION_NAME_VOLUME_TRACKER` (`global_tracking`, `anomaly_cooldown_min`, `max_symbols_per_exchange`), пары — `volume_tracker_tokens`, `_id` = `ПАРА:spot` / `ПАРА:futures` (пишет `volume_bot.py`; только полные пары BTCUSDT/BTCUSDC; фьючерсы — только бессрочные). Мониторы — по паре «биржа + рынок»; адаптеры получают `category` (`spot` / `linear`) и сами приводят фьючерсные свечи к формату спота с объёмом в монетах. `build_exchange_configs()` пересобирает их в прежний формат «биржа → токены», который читают проверки. Свой тикер биржи (`symbols`) не переформатируется. В боте на выбор только Binance/Bybit/OKX (`PICK_EXCHANGES`), новая пара — без отмеченных бирж (решение владельца). Котировка — любая: разрез пары по справочнику бирж (`utils/pairs.py`), объём не к доллару пересчитывается в $ по курсу. Ценовые алерты (`/price`, решение владельца 2026-12-23): Binance/Bybit/OKX, касание тенью 1м-свечи, цена последней сделки, один раз + «🔁», в те же чаты, без заметок; коллекция `volume_tracker_price_alerts`; цикл проверки запускается в `run_volume_bot()` (без `VOLUME_TRACKER_TOKEN` не работает). Управление — только `VOLUME_TRACKER_ADMIN_IDS`.
- `earn_tracker`: база `earn_tracker`, настройки — документ `_id: "settings"` в `earn_tracker_collection` (env `MONGO_DB_NAME_EARN_TRACKER` / `MONGO_COLLECTION_NAME_EARN_TRACKER`) с группами `digest` и `positions` (схема — в README; нет поля — `DEFAULT_SETTINGS` + тихое предупреждение). Позиции — `earn_tracker_positions`, состояние — `earn_tracker_state`. Свой бот `EARN_TRACKER_BOT_TOKEN` → `EARN_TRACKER_CHAT_IDS`, команды (/add, /edit, /delete, /list, /top) и inline-кнопки выбора бирж (callback_data `e|h|c|s|d|D|x`) — через getUpdates, поэтому не запускать его локально параллельно с продом (409). Ставки Binance — из недокументированного публичного API сайта (`bapi`). Интервал фандинга — `fetch_funding_interval_hours` в адаптерах `utils/exchanges.py`. Позиции (вилки) — кнопка «✅ Участвую» под сводкой или `/add`: биржа Earn → шорт → количество → маржа USDT (владелец на кросс-марже); алерты роста цены (3/5/10% от базы, резкий рост, путь до ликвидации; с 70% — будильник: повторы в Telegram до «✅ Вижу»; Pushover владелец отложил), выгодности (средний фандинг 8 ч, 🟡 <20% · 🔴 <0, подтверждение 60 мин, антиспам 6 ч) — настройки в `positions.*`.
- `funding_monitor`: настройки — документ `_id: "settings"` в `funding_monitor_collection` (`global_tracking`, `defaults`, `antispam`), токены — `funding_monitor_tokens` (пишет бот), инциденты — `funding_monitor_state`. Бот `FUNDING_BOT_TOKEN`, алерты во все `TELEGRAM_CHAT_ID`, команды принимаются только от пользователей, чьи личные чаты (id > 0) есть в `TELEGRAM_CHAT_ID`. Порог со знаком: минус — сигнал ниже, плюс — выше. Вилки Earn-трекера (решение владельца 2026-12-23): вошёл в вилку — токен шорта сам добавляется сюда (только биржа шорта, порог/окно по умолчанию), вышел — убирается; ручной токен не удаляется, а возвращается как был (поле `earn_link`, `FundingStore.link_hedge/unlink_hedge`; `save_token` — `$set`, чтобы правка в боте не стирала связь).
- `support_bot`: база `support_bot` (`tasks`, `promos`, `requests`, `settings`), бот `SUPPORT_BOT_TOKEN` → `SUPPORT_BOT_CHAT_IDS`. Новый тип наблюдения — подкласс `Watcher` (fetch → Item с уникальным key, render_new, render_short) + запись в `WATCHERS`. Источники Bybit Token Splash и OKX Flash Earn — недокументированные внутренние API сайтов (`api2.bybit.com`, `okx.com/priapi`); OKX X Launch — данные страницы `web3.okx.com/boost/x-launch` (`__INIT_STATE__`). Крупные промо OKX/Bybit (решение владельца 2026-12-23, `BigPromoWatcher`, `notify_only`): только уведомление с кнопкой-ссылкой, без «Участвую»/Notion, только новые после запуска, только фонд от $50 000 (`BIG_PRIZE_USD`), только для СНГ — без партнёрских, новичков, обучения, карт; остальное владельцу не нужно. OKX — центр кампаний + скрытые кампании из `landingpage001.xml` (турнир на $3 млн был только в баннерах), Bybit — официальный API объявлений, без Puzzle Hunt. Новый тип в `DEFAULT_TASKS` создаётся сам один раз (флаг `seeded_<тип>`). Кнопка «✅ Участвую» (коллекция `promos`, даты — `Watcher.promo()`) пишет строки на страницу Notion Plans в формате владельца (`utils/notion.py`, `plan_entries`) через свою интеграцию `NOTION_TOKEN` (коннектор Notion из Claude Code проду недоступен); у X Launch свой формат (`kind: xlaunch` в `plan_entries`). Перед записью — галочки аккаунтов биржи (списки в `settings` → `{_id: "accounts"}`, правятся `/accounts`; имена людей не класть в код/git), в Notion — `+ аккаунты …` после названия. `ANTHROPIC_API_KEY` (когда появится) — для разбора свободных запросов. Дни рождения (`birthdays.py`): источник — таблица Notion «Дни рождения» на странице `NOTION_BIRTHDAYS_PAGE_ID` (Google Календарь владелец не хочет), состояние — коллекция `birthdays`, id таблицы — `settings` → `birthdays`; строки «через 2 недели ДР …» / «ДР …» в Tasks; имена — только в Notion/MongoDB.
- `telegram_tracker`: база `tg_message_tracker`: `tracker_accounts` (`_id` = Telegram ID; `api_id`, `api_hash`, `session_string` — полный доступ к аккаунтам владельца, никогда не выводить), `tracker_targets` (`_id` = ник в нижнем регистре), `tracker_alerts` (алерт → аккаунт/отправитель для «↩️ Ответить», 7 дней), `message_tracker` → `{_id: "settings"}`. Алерты — HTML через Bot API (не Markdown: он съедал `_` в никах). Старый документ с `ObjectId` и массивами `accounts`/`targets` удалён 2026-12-04 после переноса. Аккаунты подхватываются на ходу (раз в минуту). Не подключаться к сессиям аккаунтов с локальной машины, пока работает прод — Telegram может сбросить сессию (`AUTH_KEY_DUPLICATED`).
- `launchx_okx`: база `launchx_trader` — `campaigns` (`_id` = символ токена; параметры кампании, служебное `_state`: `running`, `stuck_raw`), `rounds` (журнал кругов/пропусков/ошибок, `mode` dry-run|live — по нему считается набранный объём), `settings`. Бот `LAUNCHX_BOT_TOKEN` → `LAUNCHX_CHAT_IDS`. Ключи `OKX_DEX_*` (котировки/сборка транзакций, деньги переводить не могут), `LAUNCHX_WALLET_PRIVATE_KEY` — отдельный кошелёк, в ACI уходит как `secureValue`. API v6: пути и подпись сверены с официальным SDK `okx/okx-dex-sdk`. Параметры кампании перечитываются каждый круг. После перезапуска контейнера прогон не продолжается сам.
- **`.env`** в корне репозитория (модули грузят его как `../../.env` от `src/`). Ключевые переменные: `MONGO_URI`, токены ботов `*_TOKEN`, чаты `*_CHAT_IDS` / `TELEGRAM_CHAT_ID`, `TELEGRAM_TRACKER_BOT_TOKEN`, `TELEGRAM_TRACKER_CHAT_IDS`, `EARN_TRACKER_BOT_TOKEN`, `EARN_TRACKER_CHAT_IDS`, `VOLUME_TRACKER_ADMIN_IDS`, `LAUNCHX_BOT_TOKEN`, `LAUNCHX_CHAT_IDS`, `NOTION_TOKEN`, `NOTION_PLANS_PAGE_ID`, `NOTION_BIRTHDAYS_PAGE_ID`, `OKX_DEX_API_KEY` / `OKX_DEX_SECRET_KEY` / `OKX_DEX_PASSPHRASE` / `OKX_DEX_PROJECT_ID`, `LAUNCHX_WALLET_PRIVATE_KEY`.
- Новая переменная окружения должна попасть в три места: код (`os.getenv`), `.env` и список `env_vars` в `generate_aci_yaml.py` — иначе в Azure её не будет.

## Локальный запуск

```bash
cd funding_checker
bash setup_venv.sh                 # один раз: .venv на Python 3.12 + зависимости + azure-cli
.venv/bin/python src/main.py       # запуск всех включённых ботов
.venv/bin/python src/test_notification.py
```

Модули импортируют друг друга без пакета (`from utils.exchanges import ...`), поэтому запускать из `funding_checker/` как `python src/<file>.py`.

## Деплой

`cd funding_checker && bash redeploy.sh` — собирает образ `fundingchecker:latest` в ACR `checkers`, генерирует `final_deployment.yaml` с секретами, удаляет и создаёт заново контейнер `checkers` в resource group `checkers`, потом удаляет yaml.
- Деплой = прод, в нём реальные токены. Запускай только по прямой просьбе владельца.
- `redeploy.sh` находит `.venv` относительно себя; после переноса папки проекта `.venv` нужно пересобрать (`bash setup_venv.sh`).
- Образ собирается из `src/` и `requirements.txt` — всё, что импортирует `main.py`, должно быть закоммичено/лежать там.

## Правила безопасности

- Никогда не выводить, не логировать и не коммитить значения из `.env`, `session_string`, `api_hash`, токены ботов и API-ключи бирж. Проверять ключи — только «задан/не задан».
- `*.session` (сессии Telethon) — в `.gitignore`, не трогать и не коммитить.
- Перед коммитом проверять diff на вшитые токены, ID чатов и строки сессий.
- Проект в основном мониторит рынок: выводов в коде нет, приватных API-ключей бирж проект не использует. Исключение — `launchx_okx` (решение владельца 2026-12-09): реальные обмены на одном отдельном кошельке, запускаются **только владельцем из бота** с подтверждением; самому не запускать live/approve/swap и не подписывать транзакции. Мультикошельки и обход антифрода кампаний не делать. Любая другая торговля или перевод средств — сначала обсудить с владельцем, по умолчанию dry-run.
- Сеть к биржам — только публичные/read-only эндпоинты; учитывать rate limit (429/418) и не долбить API в цикле без задержек.

## Решения владельца

Перенесено из локальной памяти Claude Code (2026-12-11), чтобы действовало в любой сессии, в том числе в Claude Code на вебе.

- **Рабочий процесс.** После правок — проверка локально (симуляция без реальных Telegram/Notion, чтение живых публичных данных). На «комить» / «да» в ответ на вопрос «закоммитить, задеплоить и запушить?» — commit → `redeploy.sh` → push. Без такого ответа не деплоить.
- **Дампы MongoDB — только по белому списку.** Сначала вывести имена ключей, потом значения только заведомо безопасных полей, остальное — «задан/не задан». Чёрный список однажды пропустил `bot_token` в старом документе трекера, токен пришлось отозвать.
- **telegram_tracker.** Один номер владелец намеренно не подключает, не считать его «пропавшим». Аккаунт с сессией `unauthorized` не удалять: владелец переподключит его сам.
- **Отложено владельцем** (не начинать без запроса): разбор свободного текста support_bot через Claude API (ждёт `ANTHROPIC_API_KEY`), голосовое управление ботами, отслеживание торговых турниров OKX.
- **launchx_okx.** Live-круги, approve и swap запускает только владелец из бота, один кошелёк. Мультикошельковую «ферму» не делаем (отказано 2026-12-09). Для работы не хватает `OKX_DEX_*` и `LAUNCHX_WALLET_PRIVATE_KEY`.
- **Множители.** Владельцу важен только самый высокий: и по дням (`🚀`), и за дни подряд (`🔥`). Промежуточные не показывать.
- **Notion, страница Plans (support_bot «✅ Участвую»).** Формат задаёт владелец, примеры брать с его страницы. Реализация — `utils/notion.py` (`plan_entries`, `hash_entries`, `rewards_entry`), подробности — в README, раздел Support Bot.
  - **Tasks.** В самый верх: оставшиеся дни максимального множителя; у X Launch — период и аккаунты. По дате:
    - «ДД.ММ.ГГ 09 00 утро последний день множителя вторговать …» — Bybit и торговые OKX Flash Earn, всегда 09 00 в день финиша;
    - финиш «+ хедж если еще не сделал», результаты «+ продать все»;
    - у X Launch вместо этого «утро последний день … + последняя торговля до ЧЧ ММ» и «… награды …».
  - **Everyday.** Период акции, плюс множитель за дни подряд, если он есть. У X Launch строки нет.
  - **Hash.** «ТОКЕН Биржа Hash 0/0 не финал»: кроме USDT и USDC, пишется один раз и больше не переписывается — цифры правит владелец.
  - **Rewards waiting.** Сразу после финиша: «bybit NXPC + Andryy и Lera».
  - Во всех строках «+ аккаунты …» идёт сразу после названия. Уже прошедшее не пишется. Слова владельца (например, «вторговать») не исправлять.
- **Стейблы** (2026-12-17). Один список на весь проект — `utils/stables.py` (USDT, USDC, USD1, U, FDUSD, RLUSD, USDE, USDG, USDS, XUSD, GUSD, USD) + добавленные кнопкой в volume-боте (MongoDB `volume_tracker.stablecoins`). Не заводить свои списки стейблов в модулях — брать `is_stable()`. Учитывают: volume (объём 1:1 в $), Earn (без хеджа, вместе со всеми в сводке), Notion Hash (без строки). Не трогали: funding_monitor и хедж Earn (только USDT-перпы), launchx_okx (свои стейблы с адресами контрактов X Layer).
- **Списки аккаунтов** (Bybit, OKX, X Launch) хранятся только в MongoDB (`support_bot.settings` → `accounts`). Имена людей не класть в код и в git.

## Стиль кода

- Python 3.12, asyncio. Новые бирже-адаптеры — подкласс `ExchangeAPI` в `utils/exchanges.py` + регистрация в `get_exchange_api()`.
- HTTP — через `utils/http.py`, а не новые сессии в каждом модуле.
- Тексты алертов — на русском, как в существующих ботах.
- `debug_log.txt` в `src/` растёт бесконечно (в .gitignore) — не читать его целиком.

## Git

- Ветка `main`, remote `origin` = github.com/finitosssss/mainproject.
- Коммиты — небольшие, сообщение по-английски в повелительном наклонении. Пушить в `main` только после согласия владельца.
