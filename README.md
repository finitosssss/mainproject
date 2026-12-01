# mainproject — крипто-мониторинг и Telegram-алерты

Набор асинхронных ботов на Python 3.12: следят за биржами и Telegram-аккаунтами и шлют алерты в Telegram.
Настройки ботов хранятся в MongoDB и перечитываются на лету, секреты — только в `.env`.
Прод работает в Docker-контейнере в Azure Container Instances.

> Проект только **мониторит**: ордеров, выводов и переводов средств в коде нет.

---

## Содержание

- [Боты](#-боты)
- [Быстрый старт](#-быстрый-старт)
- [Переменные окружения](#-переменные-окружения-env)
- [Конфиги в MongoDB](#-конфиги-в-mongodb)
- [Деплой в Azure](#-деплой-в-azure)
- [Структура репозитория](#-структура-репозитория)
- [Безопасность](#-безопасность)

---

## 🤖 Боты

Все боты запускаются из `src/main.py` в одном процессе через `asyncio.gather()`.
Включить/выключить бота — закомментировать или раскомментировать его строку там.

| Модуль | Что делает | Статус |
|---|---|---|
| `volume_tracker.py` | Аномальные минутные объёмы, серии зелёных свечей, волатильность, пачки мелких сделок | ✅ работает |
| `telegram_tracker.py` | User-аккаунты Telegram (Telethon) слушают сообщения от заданных отправителей и пересылают алерт ботом | ✅ работает |
| `funding_monitor.py` | Ставка фандинга ниже порога в окне перед расчётом | ⏸ выключен |
| `hedge_strategy.py` | Риск ликвидации и невыгодность хеджа long/short | ⏸ выключен |
| `trading_tools.py` | «Flash Crush»: волатильность + объём + RSI/MACD | ⏸ выключен |
| `unique_strategy.py` | «1-часовая манипуляция» и «Spot/Futures Pump» | ⏸ выключен |

Вспомогательные скрипты:

- `setup_accounts.py` — интерактивный CLI: добавить Telegram-аккаунт для `telegram_tracker`, войти в него (телефон → код → 2FA) и сохранить `session_string` в MongoDB.
- `test_notification.py` — ручная проверка отправки алерта.

**Поддерживаемые биржи** (`utils/exchanges.py`, фабрика `get_exchange_api()`):
Bybit, Binance, OKX, Bitget, Bitmart, BingX, MEXC, KuCoin, Gate, HTX, Hyperliquid, Asterdex.
Используются только публичные read-only эндпоинты.

---

## 🚀 Быстрый старт

Нужны: macOS/Linux, Python 3.12 (`brew install python@3.12`), доступ к MongoDB и файл `.env` в корне репозитория.

```bash
cd funding_checker
bash setup_venv.sh                       # один раз: .venv на Python 3.12 + зависимости + azure-cli

.venv/bin/python src/main.py             # запустить все включённые боты
.venv/bin/python src/test_notification.py  # проверить отправку алерта
.venv/bin/python src/setup_accounts.py   # добавить/авторизовать Telegram-аккаунт
```

Модули импортируют друг друга без пакета (`from utils.exchanges import ...`),
поэтому запускать нужно из папки `funding_checker/` командой вида `python src/<файл>.py`.

Если папку проекта перенесли — пересоберите окружение: `bash setup_venv.sh`
(старый `.venv` будет переименован, а не удалён).

---

## ⚙️ Переменные окружения (`.env`)

Файл `.env` лежит в корне репозитория (модули грузят его как `../../.env` относительно `src/`) и в git не попадает.

```bash
# MongoDB
MONGO_URI=mongodb://...

# Имена баз и коллекций (у каждого бота свои)
MONGO_DB_NAME_VOLUME_TRACKER=...      MONGO_COLLECTION_NAME_VOLUME_TRACKER=...
MONGO_DB_NAME_FUNDING_MONITOR=...     MONGO_COLLECTION_NAME_FUNDING_MONITOR=...
MONGO_DB_NAME_HEDGE_STRATEGY=...      MONGO_COLLECTION_NAME_HEDGE_STRATEGY=...
MONGO_DB_NAME_TRADING_TOOLS=...       MONGO_COLLECTION_NAME_TRADING_TOOLS=...
MONGO_DB_NAME_UNIQUE_STRATEGY=...     MONGO_COLLECTION_NAME_UNIQUE_STRATEGY=...

# Токены ботов и чаты для алертов
VOLUME_TRACKER_TOKEN=...              VOLUME_TRACKER_CHAT_IDS=-100...,-100...
TELEGRAM_TRACKER_BOT_TOKEN=...        TELEGRAM_TRACKER_CHAT_IDS=123...,456...
TRADING_TOOLS_TOKEN=...               TRADING_TOOLS_CHAT_IDS=-100...
UNIQUE_STRATEGY_TOKEN=...             UNIQUE_STRATEGY_CHAT_IDS=-100...
FUNDING_BOT_TOKEN=...
HEDGE_BOT_TOKEN=...
TELEGRAM_CHAT_ID=-100...              # общий чат для фандинга и хеджа

# Bybit (читает только unique_strategy.py)
BYBIT_API_KEY=...
BYBIT_API_SECRET=...
```

`*_CHAT_IDS` — список ID через запятую.

> **Новая переменная** должна попасть в три места: код (`os.getenv`), `.env`
> и список `env_vars` в `funding_checker/generate_aci_yaml.py` — иначе в Azure её не будет.

---

## 📊 Конфиги в MongoDB

У каждого бота своя база и коллекция (имена — из переменных выше).
Изменения подхватываются без перезапуска, поэтому поведение ботов обычно меняется прямо в MongoDB, без деплоя.
У документов биржевых ботов есть общий выключатель `global_tracking`.

### 📈 Volume Tracker

Один документ может описывать одну или несколько бирж.

```json
{
  "global_tracking": true,
  "exchange": ["bybit", "okx"],        // строка "bybit" или список бирж
  "tokens": [
    {
      "symbol": "BTCUSDT",             // стандартный тикер
      "bybit_symbol": "BTCUSDT",       // опционально: свой тикер для конкретной биржи
      "enabled": true,
      "minute_volume": 1000,           // порог объёма в $ за 1 минуту
      "volatility": 0.01,              // порог волатильности (0.01 = 1%)
      "volty_handels": 0.003,          // порог низкой волатильности (на 3-х свечах)
      "tokens_transactions": "100-500",// искать сделки с таким кол-вом токенов
      "green_candles": {
        "count": 5,
        "volatility_thresholds": [0.001, 0.001, 0.001, 0.001, 0.001]
      }
    }
  ]
}
```

> [!NOTE]
> **Bybit Alpha (DEX Pro):** для токенов из Alpha, которые уже залистились на основной Spot (например, BSB, BASED),
> используйте `symbol` вида `BSBUSDT` и тип данных `exchange` — так данные приходят стабильнее.

### 💬 Telegram Tracker

База `tg_message_tracker`, коллекция `message_tracker`, **один** документ с фиксированным `_id` (константа `DOC_ID` в `telegram_tracker.py`).
Список целей перечитывается каждые 60 секунд.

```json
{
  "accounts": [                         // Telegram-аккаунты, которые «слушают» входящие
    {
      "name": "Основной",               // подпись в алерте («Куда пришло»)
      "api_id": 123456,                 // с my.telegram.org
      "api_hash": "…",
      "session_string": "…",            // заполняет setup_accounts.py
      "is_active": true
    }
  ],
  "targets": [                          // от кого ловить сообщения
    {
      "username": "someone",            // без @
      "telegram_id": 111222333,         // опционально: подставится сам при первом сообщении
      "name_label": "Партнёр",          // подпись отправителя в алерте
      "is_active": true
    }
  ]
}
```

Аккаунты добавляются только через `setup_accounts.py` — вручную `session_string` не вписывать.
Помимо подписки на новые сообщения бот раз в минуту опрашивает диалоги с целями как запасной канал.

### 🟢 Funding Monitor

```json
{
  "global_tracking": true,
  "tokens": {
    "TOKEN_NAME": {                     // например "BTC", "ERA"
      "active": true,
      "threshold": -0.1,                // порог фандинга в %; ниже — алерт
      "time-funding_left": 10,          // окно проверки (мин) до расчёта фандинга
      "exchanges": ["Binance", "Bybit"]
    }
  }
}
```

### 🔵 Hedge Strategy

```json
{
  "global_tracking": true,
  "tokens": {
    "TOKEN_NAME": {
      "active": true,
      "exchanges": {
        "Binance": {
          "deals": {
            "1": {                      // ID сделки — связывает long и short
              "active": true,
              "position": "short",      // long | short
              "liquidation_price": 0.06,
              "tokens": 100000
            }
          }
        }
      }
    }
  }
}
```

### 🔴 Unique Strategy

```json
{
  "global_tracking": true,
  "1hour_manipulation": [
    {
      "symbol": "BTCUSDT",
      "enabled": true,
      "min_volatility": 0.008,          // мин. волатильность последней свечи
      "red_candles": 5                  // красных свечей подряд перед алертом
    }
  ],
  "spot_futures_manipulation": [
    {
      "symbol": "all",                  // "all" или конкретный символ
      "vol_multiplier": 2.5,            // во сколько раз объём выше среднего
      "green_candles": 5                // зелёных свечей подряд (памп)
    }
  ]
}
```

### ⚡ Trading Tools (Flash Crush)

```json
{
  "global_tracking": true,
  "flash_crush_strategy": [
    {
      "symbol": "BTCUSDT",
      "enabled": true,
      "timeframe": 1,                   // таймфрейм в минутах
      "min_volatility": 0.002,
      "volume": 30000,                  // мин. объём (в токенах)
      "rsi": "on",  "rsi_low": 30, "rsi_high": 70,
      "macd": "on", "macd_signal_type": "crossover"  // crossover | divergence | zero_cross
    }
  ]
}
```

---

## ☁️ Деплой в Azure

```bash
cd funding_checker
bash redeploy.sh
```

Скрипт (аргументов не принимает, `.venv` ищет рядом с собой):

1. собирает образ `fundingchecker:latest` в Azure Container Registry `checkers`;
2. генерирует `final_deployment.yaml` из `aci_template.yaml` и `.env` (`generate_aci_yaml.py`);
3. удаляет контейнер `checkers` в resource group `checkers`;
4. создаёт его заново из yaml и удаляет yaml с секретами.

Перед деплоем нужен вход в Azure (`.venv/bin/az login`).
Образ собирается из `src/` и `requirements.txt` — всё, что импортирует `main.py`, должно лежать там.

> ⚠️ Деплой сразу уходит в прод с реальными токенами.

---

## 🗂 Структура репозитория

```
mainproject/
├── .env                     # секреты (не в git)
├── README.md
├── CLAUDE.md                # заметки для AI-ассистента
└── funding_checker/
    ├── src/
    │   ├── main.py          # точка входа
    │   ├── volume_tracker.py, telegram_tracker.py, funding_monitor.py,
    │   ├── hedge_strategy.py, trading_tools.py, unique_strategy.py
    │   ├── setup_accounts.py, test_notification.py
    │   └── utils/
    │       ├── exchanges.py     # ExchangeAPI + адаптеры бирж
    │       ├── calculations.py  # волатильность, RSI, MACD
    │       ├── http.py          # общая aiohttp-сессия, fetch_json
    │       ├── telegram.py      # TelegramManager, escape_markdown
    │       └── logger.py
    ├── requirements.txt
    ├── Dockerfile           # python:3.12-slim
    ├── setup_venv.sh        # локальное окружение
    ├── redeploy.sh          # деплой в Azure
    ├── generate_aci_yaml.py
    └── aci_template.yaml
```

**Новая биржа:** подкласс `ExchangeAPI` в `utils/exchanges.py` + строка в `get_exchange_api()`.
HTTP-запросы — через `utils/http.py`, без новых сессий в модулях.

---

## 🔒 Безопасность

- Значения из `.env`, токены ботов, ключи бирж, `api_hash` и `session_string` не выводить в логи и не коммитить.
  `session_string` даёт **полный доступ** к Telegram-аккаунту.
- Файлы `*.session` (Telethon) — в `.gitignore`.
- Перед коммитом проверять diff на вшитые токены, ID чатов и строки сессий.
- При работе с API бирж учитывать rate limit (429/418) и не опрашивать их в цикле без задержек.
