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
| `earn_tracker.py` | Большая разница ставок Simple Earn (гибкие продукты) по токену между Binance, Bybit и OKX — алерт в чат Telegram Tracker | ✅ работает |
| `funding_monitor.py` | Ставка фандинга ниже порога в окне перед расчётом | ⏸ выключен |
| `hedge_strategy.py` | Риск ликвидации и невыгодность хеджа long/short | ⏸ выключен |

Вспомогательные скрипты:

- `setup_accounts.py` — интерактивный CLI: добавить Telegram-аккаунт для `telegram_tracker`, войти в него (телефон → код → 2FA) и сохранить `session_string` в MongoDB.
- `test_notification.py` — ручная проверка отправки алерта.

**Поддерживаемые биржи** (`utils/exchanges.py`, фабрика `get_exchange_api()`):
Bybit, Binance, OKX, Bitget, BingX, Gate, Hyperliquid, Asterdex.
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
MONGO_DB_NAME_EARN_TRACKER=...        MONGO_COLLECTION_NAME_EARN_TRACKER=...

# Токены ботов и чаты для алертов
VOLUME_TRACKER_TOKEN=...              VOLUME_TRACKER_CHAT_IDS=-100...,-100...
TELEGRAM_TRACKER_BOT_TOKEN=...        TELEGRAM_TRACKER_CHAT_IDS=123...,456...   # + алерты earn_tracker
FUNDING_BOT_TOKEN=...
HEDGE_BOT_TOKEN=...
TELEGRAM_CHAT_ID=-100...              # общий чат для фандинга и хеджа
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

### 💰 Earn Tracker

База `earn_tracker` (`MONGO_DB_NAME_EARN_TRACKER`), коллекция настроек `earn_tracker_collection`
(`MONGO_COLLECTION_NAME_EARN_TRACKER`), один документ `_id: "settings"`. Токены вручную не добавляются:
бот берёт **все** гибкие продукты Simple Earn с Binance, Bybit и OKX и сравнивает токены, которые есть хотя бы на двух биржах.
Сравнивается максимальная ставка продукта, включая ступенчатую (повышенную на первые N токенов — это видно в алерте).

```json
{
  "_id": "settings",
  "global_tracking": true,                     // общий выключатель бота
  "exchanges": ["Binance", "Bybit", "OKX"],    // какие биржи сравнивать
  "check_interval_sec": 300,                   // как часто проверять (мин. 60)
  "exclude_tokens": [],                        // тикеры, которые не сравниваем, например ["MEME"]
  "signal": {                                  // большая разница = все три условия
    "min_diff_pp": 30,                         // лучшая − худшая ставка, п.п.
    "min_ratio": 3,                            // лучшая выше худшей во столько раз (если худшая > 0)
    "min_best_apr": 20                         // лучшая ставка не ниже, % годовых
  },
  "antispam": {
    "confirm_checks": 2,                       // проверок подряд для сигнала и закрытия
    "rearm_ratio": 0.2,                        // закрыть, когда ниже любого порога на 20%
    "escalation_ratio": 0.3,                   // повтор со звуком при росте разницы на 30%
    "outage_alert_checks": 6                   // биржа молчит столько проверок — тихое предупреждение
  }
}
```

Настройки перечитываются каждую проверку — деплой не нужен. Если документа или поля нет либо значение некорректно,
бот берёт значение по умолчанию из кода и один раз тихо пишет в чат, какие поля не так.
Токен, добавленный в `exclude_tokens`, перестаёт сравниваться, а его открытый сигнал закрывается молча.

По токену — одно сообщение; повтор только при росте разницы на `escalation_ratio`; «✅ разница закрылась» — без звука.
Все сигналы одной проверки приходят одним сообщением. Открытые сигналы хранятся в коллекции `earn_tracker_state`
(служебная, руками не править) и фиксируются только после доставки — рестарт не даёт повторов.

> Ставки Binance берутся из публичного API сайта (официальное требует API-ключ). Если Binance его поменяет,
> бот напишет в чат, что биржа не отдаёт ставки, и продолжит сравнивать Bybit и OKX.

### 🟢 Funding Monitor

```json
{
  "global_tracking": true,
  "tokens": {
    "TOKEN_NAME": {                     // например "BTC", "ERA"
      "active": true,
      "threshold": -0.1,                // порог фандинга в % за один расчёт; ниже — алерт
      "time-funding_left": 10,          // окно (мин) до расчёта, когда алерт звучит; null — всегда
      "exchanges": ["Binance", "Bybit"],
      "levels": [-0.1, -0.3, -1.0]      // опционально: свои границы уровней 1/2/3
    }
  },
  "antispam": {                         // опционально: переопределить настройки антиспама
    "confirm_checks": 2,                // проходов подряд для подтверждения пробоя/отбоя (проход = 30 с)
    "rearm_ratio": 0.2,                 // отбой, когда все ставки выше порога на 20% от |порога|
    "escalation_ratio": 0.3,            // повтор со звуком, если ставка ухудшилась на 30%
    "level_multipliers": [1, 3, 10],    // уровни = порог × 1 / × 3 / × 10
    "edit_interval_sec": 60,            // как часто обновлять живое сообщение
    "max_messages_per_minute": 20       // общий лимит отправок и правок
  }
}
```

**Как работают уведомления (модель инцидентов):**
- Пробой порога засчитывается после `confirm_checks` проходов подряд — одиночный кривой ответ API алерт не вызывает.
- Инцидент открывается сообщением со звуком, только когда пробой есть у биржи, чей расчёт уже в окне `time-funding_left` (окно считается по каждой бирже отдельно).
- Пока инцидент открыт, бот без звука обновляет это сообщение: ставки по биржам и отсчёт до расчёта.
- Новое сообщение со звуком приходит только при: новом расчёте, попавшем в окно (не чаще раза на расчёт), росте уровня или ухудшении ставки на `escalation_ratio`.
- Инцидент закрывается, когда все ставки выше порога с запасом `rearm_ratio`: приходит тихое «✅ снова выше порога».
- Если в одном проходе сработало несколько токенов — один звук (сводка), подробности приходят без звука.
- Открытые инциденты хранятся в коллекции `funding_monitor_state` той же базы и фиксируются только после реальной доставки в Telegram — перезапуск и сбои отправки не дают ни повторного спама, ни пропуска.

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
    │   ├── volume_tracker.py, telegram_tracker.py, earn_tracker.py, funding_monitor.py,
    │   ├── hedge_strategy.py
    │   ├── setup_accounts.py, test_notification.py
    │   └── utils/
    │       ├── exchanges.py     # ExchangeAPI + адаптеры бирж
    │       ├── http.py          # общая aiohttp-сессия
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
