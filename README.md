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
| `volume_tracker.py` + `volume_bot.py` | Аномальные минутные объёмы; по выбору для каждой пары — серии зелёных свечей и затишье. Пары и проверки — командами бота (`/add`, `/list`, `/settings`) | ✅ работает |
| `telegram_tracker.py` | User-аккаунты Telegram (Telethon) слушают сообщения от заданных отправителей и пересылают алерт ботом | ✅ работает |
| `earn_tracker.py` | Сводки утром и вечером: топ разниц ставок Simple Earn между Binance, Bybit и OKX. Позиции Earn + шорт-хедж (`/add`, биржи кнопками): алерты по чистой доходности и фандингу | ✅ работает |
| `funding_monitor.py` | Фандинг пробил порог (ниже минусового или выше плюсового) перед расчётом. Токены и настройки — командами бота (`/add`, `/list`, `/settings`) | ✅ работает |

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
MONGO_DB_NAME_EARN_TRACKER=...        MONGO_COLLECTION_NAME_EARN_TRACKER=...

# Токены ботов и чаты для алертов
VOLUME_TRACKER_TOKEN=...              VOLUME_TRACKER_CHAT_IDS=-100...,-100...
VOLUME_TRACKER_ADMIN_IDS=123...       # кто может управлять volume-ботом (Telegram ID)
TELEGRAM_TRACKER_BOT_TOKEN=...        TELEGRAM_TRACKER_CHAT_IDS=123...,456...
EARN_TRACKER_BOT_TOKEN=...            EARN_TRACKER_CHAT_IDS=123...
FUNDING_BOT_TOKEN=...
TELEGRAM_CHAT_ID=123...,-100...       # чаты для алертов фандинга; личные (id > 0) = кто может управлять ботом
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

Свой бот `VOLUME_TRACKER_TOKEN`: алерты — в `VOLUME_TRACKER_CHAT_IDS`, управлять может только `VOLUME_TRACKER_ADMIN_IDS`
(ваш Telegram ID; удобнее в личке с ботом). Пары — **только полные**: `BTCUSDT`, `BTCUSDC`.

```
/add ПАРА     — карточка: [🏦 Биржи], у каждой проверки [вкл/выкл] одним нажатием и [⚙️] параметры → [✅ Сохранить]
/edit         — изменить пару (выбор кнопкой)
/delete       — перестать следить (с подтверждением)
/list         — пары и их проверки, кнопки ✏️ / ⏸ пауза / 🗑
/check ПАРА   — объём и волатильность последней закрытой минуты на биржах
/settings     — вкл/выкл бота, пауза между алертами 🚨 объёма, сколько пар на биржу проверять
```

Основное — пара, биржи, объём и волатильность; 🟢 и 📉 — отдельные проверки свечей. Любую из трёх (и основную) можно
выключить у отдельной пары; если выключены все — бот предупредит, что алертов по паре не будет.
Проверки (раз в минуту, по каждой бирже пары):
- 🚨 **Объём** — объём минутной свечи больше $X и её волатильность (high−low)/low не выше Y%. Повтор по паре на бирже — не чаще
  раза в `anomaly_cooldown_min` минут (1 — каждую минуту, как раньше).
- 🟢 **Свечи** — N закрытых минуток подряд зелёные, у каждой волатильность не выше Z% (одна граница на все свечи).
- 📉 **Затишье** — 3 закрытые минутки подряд с волатильностью не выше Z% (и не нулевой).

🏦 **Биржи**: при `/add` бот сам проверяет, где есть спот-пара (биржа отдаёт свечи). Если биржа называет пару иначе
(Bybit Alpha, `UBTC` на Hyperliquid) — «✏️ Свой тикер»: он запрашивается как есть, без переформатирования.

**MongoDB** (база `MONGO_DB_NAME_VOLUME_TRACKER`):
- `MONGO_COLLECTION_NAME_VOLUME_TRACKER` (сейчас `exchange_configs`) — документ `_id: "settings"`:
  `{"global_tracking": true, "anomaly_cooldown_min": 5, "max_symbols_per_exchange": 30}`;
- `volume_tracker_tokens` — по документу на пару (пишет бот):
  ```json
  {"_id": "BTCUSDT", "exchanges": ["Binance", "Bybit"], "symbols": {"Hyperliquid": "UBTC"}, "paused": false,
   "volume": {"enabled": true, "min_usd": 50000, "max_volatility": 0.04},
   "green":  {"enabled": false, "count": 5, "max_volatility": 0.001},
   "quiet":  {"enabled": false, "max_volatility": 0.003}}
  ```
  Волатильность хранится долей (0.04 = 4%).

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

Фарм процентов Simple Earn (гибкие продукты Binance, Bybit, OKX) с хеджем шортом на перпе. Свой бот: `EARN_TRACKER_BOT_TOKEN` → `EARN_TRACKER_CHAT_IDS`.

**Сводки.** Утром и вечером (по умолчанию 08:00 и 18:00 по Киеву) — топ-N токенов с наибольшей разницей ставок Earn между биржами,
фандинг перпа на бирже с лучшей ставкой и блок «Ваши позиции». Если контейнер лежал в момент сводки, она придёт в течение 2 часов, дублей нет.

**Позиции и команды боту** (принимаются только из чатов `EARN_TRACKER_CHAT_IDS`):

```
/add ТОКЕН    — добавить позицию; без тикера бот спросит его, биржи — кнопками
/edit         — поменять биржи позиции (позицию выберете кнопкой)
/delete       — убрать позицию (выбор кнопкой, с подтверждением)
/list         — позиции и чистая доходность, кнопки «✏️ изменить / 🗑 удалить»
/top          — сводка прямо сейчас
```

Добавление — три шага кнопками в одном сообщении: 💰 биржа Earn (только где есть гибкий продукт, со ставкой на кнопке) →
🩳 биржа шорт-хеджа (только где есть USDT-перп, с фандингом в годовых; сверху — где шорт дешевле) или «Без хеджа» →
карточка позиции и «✅ Сохранить». Перепутать биржи Earn и хеджа нельзя; выбор хранится в самих кнопках, поэтому диалог переживает перезапуск.
Без хеджа чистая доходность = ставка Earn.

Алерты только по позициям:
- **Чистая доходность** = ставка Earn + фандинг шорта в годовых (фандинг × 24 / интервал расчёта × 365; отрицательный — шорт платит).
  Ниже `min_net_apr` две проверки подряд — алерт со звуком; хуже ещё на `net_escalation_pp` — повтор; выше порога на `net_rearm_pp` — тихое «✅».
- **Фандинг на бирже хеджа** ниже `funding_threshold` (уровни — порог × `funding_level_multipliers`) — только в последние
  `funding_window_min` минут перед расчётом, не чаще раза на расчёт, повтор при росте уровня, тихое «✅» при восстановлении.

**MongoDB:** база `earn_tracker` (`MONGO_DB_NAME_EARN_TRACKER`), настройки — документ `_id: "settings"` в `earn_tracker_collection`
(`MONGO_COLLECTION_NAME_EARN_TRACKER`), позиции — `earn_tracker_positions` (по документу на токен, можно править вручную),
служебное состояние — `earn_tracker_state` (руками не трогать).

```json
{
  "_id": "settings",
  "global_tracking": true,
  "exchanges": ["Binance", "Bybit", "OKX"],    // биржи Earn
  "exclude_tokens": [],                        // не показывать в сводках
  "outage_alert_checks": 6,                    // биржа Earn молчит столько обновлений (по 5 мин) — предупредить
  "digest": {
    "morning": {"enabled": true, "time": "08:00"},
    "evening": {"enabled": true, "time": "18:00"},
    "timezone": "Europe/Kyiv",
    "top_n": 10,                               // сколько токенов в сводке (до 50)
    "min_best_apr": 20                         // лучшая ставка не ниже, % годовых
  },
  "positions": {
    "check_interval_sec": 60,
    "confirm_checks": 2,
    "min_net_apr": 0,                          // чистая доходность ниже — алерт
    "net_rearm_pp": 10,
    "net_escalation_pp": 30,
    "funding_threshold": -0.1,                 // % за один расчёт
    "funding_level_multipliers": [1, 3, 10],
    "funding_window_min": 10,
    "funding_rearm_ratio": 0.2
  }
}
```

Нет поля или кривое значение — бот берёт значение по умолчанию и один раз тихо пишет в чат, что не так.

> Ставки Binance берутся из публичного API сайта (официальное требует API-ключ). Если Binance его поменяет,
> бот предупредит в чате и будет показывать последние известные ставки.
> Команды бот получает через `getUpdates`: локальный запуск с тем же токеном, пока работает прод, даст ошибку 409.

### 🟢 Funding Monitor

Свой бот `FUNDING_BOT_TOKEN`, алерты — во все чаты `TELEGRAM_CHAT_ID`. Управлять может только владелец
(личные чаты из `TELEGRAM_CHAT_ID` = ID пользователя), в том числе из группы.

**Команды:**

```
/add ТОКЕН    — карточка с настройками по умолчанию: [🏦 Биржи] [📉 Порог] [⏱ Окно] → [✅ Сохранить]
/edit         — изменить токен (выбор кнопкой)
/delete       — перестать следить (с подтверждением)
/list         — токены, текущий фандинг, кнопки ✏️ / ⏸ пауза / 🗑
/now ТОКЕН    — фандинг сейчас на всех 8 биржах (за расчёт, в годовых, до расчёта)
/settings     — вкл/выкл бота, порог и окно по умолчанию, подтверждение пробоя
```

**Порог со знаком:** `-0.1%` — сигнал, когда фандинг **ниже** порога; `+0.1%` — когда **выше**. Уровни 🟡🟠🔴 — порог × 1 / 3 / 10.
**Окно:** сигнал приходит, только когда до расчёта биржи осталось не больше N минут (или «в любой момент»).

Антиспам (инциденты): подтверждение N проверками (раз в 30 с), звук в окне не чаще раза на расчёт, эскалация при росте
уровня или ухудшении на 30%, живое сообщение обновляется без звука, отбой с запасом 20% — тихое «✅ снова в норме»,
несколько токенов за проход — один звук (сводка), не больше 20 сообщений в минуту.

**MongoDB** (база `MONGO_DB_NAME_FUNDING_MONITOR`):
- `funding_monitor_collection` — документ `_id: "settings"`:
  ```json
  {"global_tracking": true,
   "defaults": {"threshold": -0.1, "window_min": 10},
   "antispam": {"confirm_checks": 2, "rearm_ratio": 0.2, "escalation_ratio": 0.3,
                "level_multipliers": [1, 3, 10], "edit_interval_sec": 60, "max_messages_per_minute": 20}}
  ```
- `funding_monitor_tokens` — по документу на токен: `{"_id": "BTC", "exchanges": [...], "threshold": -0.1, "window_min": 10, "paused": false}`. Пишет бот.
- `funding_monitor_state` — открытые инциденты (служебная).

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
    │   ├── volume_tracker.py, volume_bot.py, telegram_tracker.py, earn_tracker.py, funding_monitor.py
    │   ├── setup_accounts.py, test_notification.py
    │   └── utils/
    │       ├── exchanges.py     # ExchangeAPI + адаптеры бирж
    │       ├── http.py          # общая aiohttp-сессия
    │       ├── telegram.py      # TelegramManager, escape_markdown
    │       ├── tg_bot.py        # Bot API для ботов с командами и кнопками
    │       ├── funding.py       # фандинг перпов: ставка, расчёт, интервал → годовые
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
