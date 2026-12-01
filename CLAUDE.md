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
    │   ├── volume_tracker.py # аномальные объёмы, серии зелёных свечей, волатильность, пачки мелких сделок
    │   ├── telegram_tracker.py # Telethon user-аккаунты слушают сообщения от target-аккаунтов → алерт ботом
    │   ├── setup_accounts.py # CLI: добавить Telethon-аккаунт (логин, session_string → MongoDB)
    │   ├── test_notification.py # ручная проверка отправки алерта
    │   ├── funding_monitor.py  # ставки фандинга ниже порога перед расчётом (сейчас выключен)
    │   ├── hedge_strategy.py   # риск ликвидации и доходность хеджа long/short (выключен)
    │   ├── trading_tools.py    # Flash Crush: волатильность + объём + RSI/MACD (выключен)
    │   ├── unique_strategy.py  # 1h-манипуляция, spot/futures pump (выключен)
    │   └── utils/
    │       ├── exchanges.py  # ExchangeAPI + адаптеры: Bybit, Binance, OKX, Bitmart, Bitget, BingX,
    │       │                 #   MEXC, KuCoin, Gate, HTX, Hyperliquid, Asterdex; фабрика get_exchange_api()
    │       ├── calculations.py # волатильность, RSI, MACD
    │       ├── http.py       # общий aiohttp SessionManager + fetch_json
    │       ├── telegram.py   # TelegramManager, escape_markdown
    │       └── logger.py
    ├── requirements.txt
    ├── Dockerfile            # python:3.12-slim, CMD python src/main.py
    ├── setup_venv.sh         # пересобрать локальный .venv на Python 3.12
    ├── redeploy.sh           # сборка в ACR + пересоздание ACI
    ├── generate_aci_yaml.py  # .env → final_deployment.yaml (переменные окружения контейнера)
    └── aci_template.yaml
```

Включение/выключение ботов — комментарии в `asyncio.gather()` в `main.py`. Сейчас работают `volume_tracker` и `telegram_tracker`.

## Конфигурация

- **MongoDB** — у каждого бота своя база и коллекция (имена в env `MONGO_DB_NAME_*` / `MONGO_COLLECTION_NAME_*`), у каждого документа флаг `global_tracking`. Схемы описаны в `README.md`. Конфиги перечитываются на лету — менять поведение бота часто можно без деплоя.
- `telegram_tracker`: база `tg_message_tracker`, коллекция `message_tracker`, один документ с фиксированным `_id` (`DOC_ID` в коде) с полями `accounts` и `targets`. В `accounts` лежат `api_id`, `api_hash` и `session_string` Telethon — это полный доступ к Telegram-аккаунтам владельца.
- **`.env`** в корне репозитория (модули грузят его как `../../.env` от `src/`). Ключевые переменные: `MONGO_URI`, токены ботов `*_TOKEN`, чаты `*_CHAT_IDS` / `TELEGRAM_CHAT_ID`, `TELEGRAM_TRACKER_BOT_TOKEN`, `TELEGRAM_TRACKER_CHAT_IDS`, `BYBIT_API_KEY`, `BYBIT_API_SECRET`.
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
- Проект только мониторит рынок: ордеров и выводов в коде нет (ключи Bybit читает `unique_strategy.py`). Если задача требует торговли или перевода средств — сначала обсудить с владельцем, по умолчанию dry-run.
- Сеть к биржам — только публичные/read-only эндпоинты; учитывать rate limit (429/418) и не долбить API в цикле без задержек.

## Стиль кода

- Python 3.12, asyncio. Новые бирже-адаптеры — подкласс `ExchangeAPI` в `utils/exchanges.py` + регистрация в `get_exchange_api()`.
- HTTP — через `utils/http.py`, а не новые сессии в каждом модуле.
- Тексты алертов — на русском, как в существующих ботах.
- `debug_log.txt` в `src/` растёт бесконечно (в .gitignore) — не читать его целиком.

## Git

- Ветка `main`, remote `origin` = github.com/finitosssss/mainproject.
- Коммиты — небольшие, сообщение по-английски в повелительном наклонении. Пушить в `main` только после согласия владельца.
