"""Funding monitor: алерты, когда ставка фандинга пробивает порог перед расчётом. Управляется командами бота.

Порог задаётся со знаком: минус — сигнал, когда фандинг НИЖЕ порога (например −0.1%), плюс — когда ВЫШЕ
(например +0.1%). Внутри положительный порог «зеркалится» (ставка × −1), поэтому логика инцидентов одна:
подтверждение N проходами, звук только в окне перед расчётом и не чаще раза на расчёт, эскалация при росте
уровня или ухудшении, живое сообщение, гистерезис и тихий отбой, сводка при нескольких токенах, лимит
сообщений в минуту; состояние инцидентов фиксируется в MongoDB только после доставки в Telegram.

Команды бота (только от владельца — личные чаты из TELEGRAM_CHAT_ID): /add, /edit, /delete, /list, /now,
/settings, /help. Токен добавляется карточкой с настройками по умолчанию; биржи, порог и окно меняются кнопками.

MongoDB (база MONGO_DB_NAME_FUNDING_MONITOR):
  funding_monitor_collection — документ {_id: "settings"}: выключатель, значения по умолчанию, антиспам;
  funding_monitor_tokens     — по документу на токен (_id = тикер): биржи, порог, окно, пауза;
  funding_monitor_state      — открытые инциденты (служебная).
"""
import os
import re
import html
import time
import asyncio
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Awaitable, Callable, Dict, List, Optional, Set, Tuple

from pymongo import MongoClient
from dotenv import load_dotenv

from utils.logger import setup_logger
from utils.telegram import TelegramManager, _mask
from utils.funding import PERP_EXCHANGES, Funding, fetch_funding, canon_exchange
from utils.tg_bot import BotApi, kb, rows, force_reply

load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '../../.env'))

logger = setup_logger("funding_monitor")

FUNDING_BOT_TOKEN = os.getenv("FUNDING_BOT_TOKEN", "")
# Может быть несколько чатов через запятую; алерты уходят во все
CHAT_IDS = [c.strip() for c in (os.getenv("TELEGRAM_CHAT_ID") or "").split(",") if c.strip()]
# Управлять ботом может только владелец: ID личного чата = ID пользователя Telegram
ALLOWED_USERS = {c for c in CHAT_IDS if not c.startswith("-")}

MONGO_URI = os.getenv("MONGO_URI")
DB_NAME = os.getenv("MONGO_DB_NAME_FUNDING_MONITOR", "funding_monitor")
COLLECTION_NAME = os.getenv("MONGO_COLLECTION_NAME_FUNDING_MONITOR", "funding_monitor_collection")
TOKENS_COLLECTION = "funding_monitor_tokens"
STATE_COLLECTION_NAME = "funding_monitor_state"   # открытые инциденты (переживают перезапуск)
SETTINGS_ID = "settings"

CHECK_INTERVAL_SEC = 30

# Настройки антиспама. Любую можно переопределить в документе settings в поле "antispam".
DEFAULT_ANTISPAM = {
    "confirm_checks": 2,             # F: сколько проходов подряд порог должен быть пробит / восстановлен
    "rearm_ratio": 0.2,              # C: отбой, когда все ставки вернулись за порог на 20% от |порога|
    "escalation_ratio": 0.3,         # D: повтор, если худшая ставка ухудшилась на 30% с прошлого звука
    "level_multipliers": [1, 3, 10], # уровни 1/2/3 = порог × 1 / × 3 / × 10
    "edit_interval_sec": 60,         # G: как часто обновлять живое сообщение
    "max_messages_per_minute": 20,   # K: отправки + правки в минуту на весь бот
}
DEFAULT_SETTINGS = {"global_tracking": True, "defaults": {"threshold": -0.1, "window_min": 10},
                    "antispam": dict(DEFAULT_ANTISPAM)}

LEVEL_EMOJI = {1: "🟡", 2: "🟠", 3: "🔴"}
SOUND_KINDS = ("open", "escalate", "reminder")
MAX_ALERTED_SETTLEMENTS = 50


def side_word(direction: float) -> str:
    """direction = 1 — сигнал «ниже порога», −1 — «выше порога»."""
    return "ниже" if direction > 0 else "выше"


def kind_title(kind: str, direction: float) -> str:
    return {"open": f"Funding {side_word(direction)} порога",
            "escalate": "Funding ухудшился",
            "reminder": f"Новый расчёт — funding всё ещё {side_word(direction)} порога"}[kind]


# ---------------------------------------------------------------- MongoDB

_mongo_client: Optional[MongoClient] = None


def _mongo() -> MongoClient:
    global _mongo_client
    if _mongo_client is None:
        _mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000, socketTimeoutMS=5000)
    return _mongo_client


def _num(value, default: float) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def parse_settings(doc: Optional[dict]) -> dict:
    """Документ settings → настройки с подставленными значениями по умолчанию."""
    doc = doc or {}
    defaults = doc.get("defaults") if isinstance(doc.get("defaults"), dict) else {}
    antispam = doc.get("antispam") if isinstance(doc.get("antispam"), dict) else {}
    thr = _num(defaults.get("threshold"), -0.1) or -0.1
    win = defaults.get("window_min", 10)
    return {
        "global_tracking": doc.get("global_tracking", True) is not False,
        "defaults": {"threshold": thr, "window_min": None if win is None else int(_num(win, 10))},
        "antispam": {**DEFAULT_ANTISPAM, **{k: v for k, v in antispam.items() if k in DEFAULT_ANTISPAM}},
    }


def engine_config(settings: dict, tokens: Dict[str, dict]) -> dict:
    """Конфиг для FundingMonitor.run_pass из настроек и документов токенов."""
    out = {}
    for token, doc in tokens.items():
        out[token] = {"active": not doc.get("paused", False), "threshold": doc.get("threshold"),
                      "time-funding_left": doc.get("window_min"), "exchanges": doc.get("exchanges") or []}
    return {"global_tracking": settings["global_tracking"], "tokens": out, "antispam": settings["antispam"]}


class FundingStore:
    """Настройки и токены funding monitor в MongoDB."""

    def _db(self):
        return _mongo()[DB_NAME]

    async def load_settings(self) -> dict:
        doc = await asyncio.to_thread(lambda: self._db()[COLLECTION_NAME].find_one({"_id": SETTINGS_ID}))
        if doc is None:
            logger.warning("Funding monitor: документ settings не найден — работаю на значениях по умолчанию")
        return parse_settings(doc)

    async def update_settings(self, changes: dict):
        await asyncio.to_thread(lambda: self._db()[COLLECTION_NAME].update_one(
            {"_id": SETTINGS_ID}, {"$set": changes}, upsert=True))

    async def load_tokens(self) -> Dict[str, dict]:
        docs = await asyncio.to_thread(lambda: list(self._db()[TOKENS_COLLECTION].find({})))
        return {str(d.pop("_id")).upper(): d for d in docs}

    async def get_token(self, token: str) -> Optional[dict]:
        return await asyncio.to_thread(lambda: self._db()[TOKENS_COLLECTION].find_one({"_id": token}))

    async def save_token(self, token: str, exchanges: List[str], threshold: float, window_min: Optional[int],
                         paused: bool = False):
        doc = {"exchanges": exchanges, "threshold": threshold, "window_min": window_min, "paused": paused,
               "updated_at": datetime.now(timezone.utc)}
        # $set, а не replace: служебное earn_link (связь с вилкой Earn) должно пережить правку токена в боте
        await asyncio.to_thread(lambda: self._db()[TOKENS_COLLECTION].update_one({"_id": token}, {"$set": doc},
                                                                                  upsert=True))

    async def set_paused(self, token: str, paused: bool) -> bool:
        res = await asyncio.to_thread(lambda: self._db()[TOKENS_COLLECTION].update_one(
            {"_id": token}, {"$set": {"paused": paused}}))
        return res.matched_count > 0

    async def delete_token(self, token: str) -> bool:
        res = await asyncio.to_thread(lambda: self._db()[TOKENS_COLLECTION].delete_one({"_id": token}))
        return res.deleted_count > 0

    # --- связь с вилками Earn-трекера (решение владельца 2026-12-23) ---
    # Вошёл в вилку → токен шорта сам появляется здесь (только биржа шорта, порог и окно по умолчанию);
    # вышел → убирается. Если токен уже был добавлен вручную — к нему добавляется биржа шорта и снимается пауза,
    # а при выходе возвращается как было. Что именно сделано, лежит в earn_link: {exchange, created,
    # added_exchange, was_paused}.

    async def _set_fields(self, token: str, fields: dict, unset: Optional[List[str]] = None):
        change = {"$set": {**fields, "updated_at": datetime.now(timezone.utc)}}
        if unset:
            change["$unset"] = {k: "" for k in unset}
        await asyncio.to_thread(lambda: self._db()[TOKENS_COLLECTION].update_one({"_id": token}, change))

    async def link_hedge(self, token: str, exchange: str) -> str:
        """Добавить шорт вилки в мониторинг. → строка для владельца (пусто — ничего не менялось)."""
        token, exchange = token.upper(), canon_exchange(exchange) or exchange
        doc = await self.get_token(token)
        link = (doc or {}).get("earn_link")
        if link and link.get("exchange") == exchange:
            return ""
        prefix = ""
        if link:                                         # шорт переехал на другую биржу — сначала откатываем старое
            prefix = (await self.unlink_hedge(token)).replace("📡 ", "") + "; "
            doc = await self.get_token(token)
        t, ex = html.escape(token), html.escape(exchange)
        if doc is None:
            d = (await self.load_settings())["defaults"]
            await self.save_token(token, [exchange], d["threshold"], d["window_min"])
            await self._set_fields(token, {"earn_link": {"exchange": exchange, "created": True}})
            window = f", окно {d['window_min']} мин" if d["window_min"] else ""
            return f"📡 {prefix}{t} ({ex}) добавлен в фандинг-монитор: порог {d['threshold']:+g}%{window}"
        exchanges = list(doc.get("exchanges") or [])
        added = exchange not in exchanges
        was_paused = bool(doc.get("paused"))
        await self._set_fields(token, {"exchanges": exchanges + ([exchange] if added else []), "paused": False,
                                       "earn_link": {"exchange": exchange, "created": False,
                                                     "added_exchange": added, "was_paused": was_paused}})
        what = f"добавлена биржа {ex}" if added else f"{ex} уже отслеживается"
        return f"📡 {prefix}{t} в фандинг-мониторе: {what}" + (", снят с паузы" if was_paused else "")

    async def unlink_hedge(self, token: str) -> str:
        """Убрать то, что добавила вилка. Ручные настройки токена не трогаем. → строка для владельца."""
        token = token.upper()
        doc = await self.get_token(token)
        link = (doc or {}).get("earn_link")
        if not link:
            return ""                                    # владелец уже убрал токен сам — ничего не делаем
        t, ex = html.escape(token), html.escape(str(link.get("exchange") or ""))
        if link.get("created"):
            await self.delete_token(token)
            return f"📡 {t} убран из фандинг-монитора"
        fields, notes = {}, []
        if link.get("added_exchange"):
            rest = [e for e in (doc.get("exchanges") or []) if e != link.get("exchange")]
            if rest:
                fields["exchanges"] = rest
                notes.append(f"убрана биржа {ex}")
        if link.get("was_paused"):
            fields["paused"] = True
            notes.append("снова на паузе")
        await self._set_fields(token, fields, unset=["earn_link"])
        return f"📡 {t} в фандинг-мониторе: " + (", ".join(notes) if notes else "оставлен как был")


class MongoStateStore:
    """Открытые инциденты: один документ на токен, _id = токен."""

    def _col(self):
        return _mongo()[DB_NAME][STATE_COLLECTION_NAME]

    async def load_all(self) -> Dict[str, dict]:
        def _load():
            return {d["_id"]: d for d in self._col().find({})}
        try:
            return await asyncio.to_thread(_load)
        except Exception as e:
            logger.error(f"Не удалось загрузить состояние инцидентов: {e}")
            return {}

    async def save(self, incident: dict) -> None:
        try:
            await asyncio.to_thread(self._col().replace_one, {"_id": incident["_id"]}, incident, upsert=True)
        except Exception as e:
            logger.error(f"Не удалось сохранить инцидент {incident.get('_id')}: {e}")

    async def delete(self, token: str) -> None:
        try:
            await asyncio.to_thread(self._col().delete_one, {"_id": token})
        except Exception as e:
            logger.error(f"Не удалось удалить инцидент {token}: {e}")


# ---------------------------------------------------------------- биржи и Telegram

async def _safe_funding(exchange: str, token: str) -> Optional[Funding]:
    try:
        return await fetch_funding(exchange, token)
    except asyncio.CancelledError:
        raise
    except Exception as e:
        logger.error(f"Error fetching funding rate from {exchange} for {token}: {e}")
        return None


async def fetch_rates(token: str, exchanges: List[str]) -> Dict[str, tuple]:
    """Ставки по всем биржам токена параллельно: {биржа: (ставка_%, время_расчёта_ms, интервал_ч)}."""
    exchanges = list(dict.fromkeys(exchanges))
    results = await asyncio.gather(*(_safe_funding(ex, token) for ex in exchanges))
    return {ex: (f.rate, f.next_time, f.interval_h) if f else (None, None) for ex, f in zip(exchanges, results)}


class TelegramNotifier:
    def __init__(self, token: Optional[str], chat_ids: List[str]):
        self.token = token
        self.chat_ids = chat_ids

    async def send(self, text: str, silent: bool) -> Dict[str, int]:
        return await TelegramManager.send_html(self.token, self.chat_ids, text, silent=silent)

    async def edit(self, chat_id: str, message_id: int, text: str) -> str:
        return await TelegramManager.edit_html(self.token, chat_id, message_id, text)


# ---------------------------------------------------------------- логика инцидентов

@dataclass
class Reading:
    exchange: str
    rate: float                     # % за один расчёт
    next_ms: Optional[int]          # время ближайшего расчёта
    minutes_left: Optional[float]
    interval_h: Optional[float]     # период фандинга биржи, если известен


@dataclass
class Event:
    token: str
    kind: str                       # open | escalate | reminder | recover | update | disabled
    rows: List[Reading]
    threshold: float
    level: int = 0
    worst: Optional[Reading] = None
    trigger: Optional[Reading] = None   # биржа, чей расчёт в окне вызвал звук
    rearm: Optional[float] = None       # граница отбоя (в исходных единицах)
    direction: float = 1.0              # 1 — сигнал «ниже порога», −1 — «выше порога»

    def sev(self, r: Reading) -> float:
        """Ставка в «зеркальных» единицах: чем меньше, тем хуже (для обоих направлений)."""
        return r.rate * self.direction


def level_bounds(mirrored_threshold: float, settings: dict) -> List[float]:
    """Границы уровней 1..3 в зеркальных единицах (порог отрицательный)."""
    return [mirrored_threshold * m for m in settings["level_multipliers"]][:3]


def level_of(mirrored_rate: float, bounds: List[float]) -> int:
    return sum(1 for b in bounds if mirrored_rate < b)


def rearm_level(mirrored_threshold: float, settings: dict) -> float:
    return mirrored_threshold + max(abs(mirrored_threshold) * settings["rearm_ratio"], 0.001)


def settlement_key(r: Reading) -> str:
    return f"{r.exchange}:{r.next_ms}"


def fmt_left(minutes: Optional[float]) -> str:
    if minutes is None:
        return "время расчёта неизвестно"
    if minutes < 0:
        return "расчёт прошёл"
    h, m = divmod(int(minutes), 60)
    return f"{h} ч {m} мин" if h else f"{m} мин"


class FundingMonitor:
    def __init__(self, fetch: Callable[[str, List[str]], Awaitable[Dict[str, tuple]]],
                 notifier, store, clock: Callable[[], float] = time.time):
        self.fetch = fetch
        self.notifier = notifier
        self.store = store
        self.clock = clock
        self.incidents: Dict[str, dict] = {}
        self.breach_streak: Dict[Tuple[str, str], int] = {}
        self.recover_streak: Dict[str, int] = {}
        self.last_next: Dict[Tuple[str, str], int] = {}
        self.intervals: Dict[Tuple[str, str], float] = {}
        self._sent_ts: deque = deque()

    async def load_state(self):
        self.incidents = await self.store.load_all()
        if self.incidents:
            logger.info(f"Восстановлены открытые инциденты: {', '.join(self.incidents)}")

    # ---- K: общий лимит сообщений
    def _budget_ok(self, settings: dict, need: int = 1) -> bool:
        now = self.clock()
        while self._sent_ts and now - self._sent_ts[0] >= 60:
            self._sent_ts.popleft()
        return len(self._sent_ts) + need <= settings["max_messages_per_minute"]

    def _spend(self):
        self._sent_ts.append(self.clock())

    # ---- один проход по всем токенам
    async def run_pass(self, config: dict):
        settings = {**DEFAULT_ANTISPAM, **(config.get("antispam") or {})}
        tokens = config.get("tokens") or {}
        active = {t: c for t, c in tokens.items()
                  if isinstance(t, str) and isinstance(c, dict) and c.get("active", True)}

        events: List[Event] = []
        # Токен выключили/удалили при открытом инциденте — закрываем тихо
        for token in [t for t in self.incidents if t not in active]:
            events.append(Event(token=token, kind="disabled", rows=[], threshold=0.0))

        for token, cfg in active.items():
            try:   # ошибка одного токена не останавливает проверку остальных
                ev = await self._evaluate(token, cfg, settings)
                if ev:
                    events.append(ev)
            except Exception as e:
                logger.error(f"Ошибка проверки {token}: {e}", exc_info=True)

        await self._deliver(events, settings)

    async def _evaluate(self, token: str, cfg: dict, settings: dict) -> Optional[Event]:
        threshold = float(cfg.get("threshold", -0.1))
        if threshold == 0:
            raise ValueError("порог не может быть 0")
        direction = 1.0 if threshold < 0 else -1.0
        mthr = threshold * direction                 # зеркальный порог — всегда отрицательный
        window = cfg.get("time-funding_left")      # минут до расчёта; None — без окна
        now = self.clock()

        exchanges = cfg.get("exchanges", [])
        if not isinstance(exchanges, list):
            logger.warning(f"{token}: поле exchanges должно быть списком — токен пропущен")
            return None
        rows: List[Reading] = []
        for ex, vals in (await self.fetch(token, exchanges)).items():
            rate, next_ms = vals[0], vals[1]
            if rate is None:
                continue
            key = (token, ex)
            interval = vals[2] if len(vals) > 2 and vals[2] else None
            if interval is None and next_ms:
                # интервал не пришёл с биржи — вычисляем по смене времени расчёта
                prev = self.last_next.get(key)
                if prev and next_ms > prev:
                    hours = (next_ms - prev) / 3_600_000
                    if 0.5 <= hours <= 24:
                        self.intervals[key] = round(hours)
                self.last_next[key] = next_ms
                interval = self.intervals.get(key) or (1.0 if ex.lower() == "hyperliquid" else None)
            minutes_left = (next_ms / 1000 - now) / 60 if next_ms else None
            rows.append(Reading(ex, float(rate), next_ms, minutes_left, interval))
        if not rows:
            return None     # нет данных ни с одной биржи — состояние не трогаем

        def sev(r: Reading) -> float:
            return r.rate * direction

        def in_window(r: Reading) -> bool:
            if window is None:
                return True
            # окно считается по каждой бирже отдельно; прошедшее время расчёта (устаревший ответ) — вне окна
            return r.minutes_left is not None and 0 <= r.minutes_left <= float(window)

        # F: подтверждение пробоя
        confirmed = []
        for r in rows:
            k = (token, r.exchange)
            self.breach_streak[k] = self.breach_streak.get(k, 0) + 1 if sev(r) < mthr else 0
            if self.breach_streak[k] >= settings["confirm_checks"]:
                confirmed.append(r)

        bounds = level_bounds(mthr, settings)
        worst = min(confirmed, key=sev) if confirmed else None
        level = level_of(sev(worst), bounds) if worst else 0
        in_win = [r for r in confirmed if in_window(r)]
        trigger = min(in_win, key=sev) if in_win else None
        mrearm = rearm_level(mthr, settings)
        base = dict(token=token, rows=rows, threshold=threshold, level=level, worst=worst, trigger=trigger,
                    rearm=mrearm * direction, direction=direction)

        inc = self.incidents.get(token)
        if inc is None:
            self.recover_streak[token] = 0
            # Новый инцидент — только если пробой есть у биржи, чей расчёт уже в окне.
            # Худшая ставка и уровень — по всем биржам, иначе следом пришла бы ложная «эскалация».
            return Event(kind="open", **base) if trigger else None

        # C: закрытие с гистерезисом
        if all(sev(r) >= mrearm for r in rows):
            self.recover_streak[token] = self.recover_streak.get(token, 0) + 1
        else:
            self.recover_streak[token] = 0
        if self.recover_streak[token] >= settings["confirm_checks"]:
            return Event(kind="recover", **base)

        if worst:
            # D: эскалация — в любой момент, не только в окне
            last = float(inc.get("last_sound_worst", 0.0)) * direction
            worse_by = max(abs(last) * settings["escalation_ratio"], 0.01)
            if level > int(inc.get("level", 0)) or sev(worst) <= last - worse_by:
                return Event(kind="escalate", **base)
            # B: напоминание — один раз на каждый новый расчёт биржи, попавший в окно
            if trigger and settlement_key(trigger) not in inc.get("alerted_settlements", []):
                return Event(kind="reminder", **base)
        return Event(kind="update", **base)

    # ---- тексты
    @staticmethod
    def _fmt_left(minutes: Optional[float]) -> str:
        return fmt_left(minutes)

    def _rows_block(self, ev: Event) -> str:
        lines = ["Ставки (за расчёт · до расчёта):"]
        for r in sorted(ev.rows, key=ev.sev):
            mark = "🔻" if ev.sev(r) < ev.threshold * ev.direction else "🔹"
            line = f"{mark} {html.escape(r.exchange)}: <code>{r.rate:+.4f}%</code> · {self._fmt_left(r.minutes_left)}"
            if r.interval_h and r.interval_h != 8:
                line += f" · ≈<code>{r.rate * 8 / r.interval_h:+.4f}%</code>/8ч (расчёт раз в {r.interval_h:g} ч)"
            lines.append(line)
        return "\n".join(lines)

    def _stamp(self) -> str:
        return datetime.fromtimestamp(self.clock(), timezone.utc).strftime("%H:%M:%S UTC")

    def render_live(self, ev: Event, title_kind: str) -> str:
        level = max(ev.level, 1)
        worst = ev.worst or (min(ev.rows, key=ev.sev) if ev.rows else None)
        parts = [f"{LEVEL_EMOJI[level]} <b>{kind_title(title_kind, ev.direction)}: {html.escape(ev.token)}</b>"]
        if ev.level:
            parts.append(f"Порог: <code>{ev.threshold:+.4f}%</code> · уровень {level}/3")
        else:
            parts.append(f"Порог: <code>{ev.threshold:+.4f}%</code> · ставки у порога, "
                         f"отбой при всех {'выше' if ev.direction > 0 else 'ниже'} <code>{ev.rearm:+.4f}%</code>")
        if worst:
            parts.append(f"Худшая: <b>{html.escape(worst.exchange)}</b> <code>{worst.rate:+.4f}%</code>")
        parts += ["", self._rows_block(ev), "", f"<i>Обновлено {self._stamp()} · сообщение обновляется</i>"]
        return "\n".join(parts)

    def render_closed(self, ev: Event, reason: str) -> str:
        parts = [f"✅ <b>Закрыто: {html.escape(ev.token)}</b> — {reason}"]
        if ev.rows:
            parts += ["", self._rows_block(ev)]
        parts += ["", f"<i>{self._stamp()}</i>"]
        return "\n".join(parts)

    # ---- доставка
    async def _edit_live(self, inc: dict, text: str, settings: dict) -> bool:
        """Правит живое сообщение во всех чатах. False — если сообщение пропало или нет бюджета."""
        ok = True
        for chat_id, msg_id in list((inc.get("live") or {}).items()):
            if not self._budget_ok(settings):
                return False
            self._spend()
            res = await self.notifier.edit(chat_id, msg_id, text)
            if res == "gone":
                inc["live"].pop(chat_id, None)
                ok = False
            elif res != "ok":
                ok = False
        return ok and bool(inc.get("live"))

    async def _deliver(self, events: List[Event], settings: dict):
        sound = [e for e in events if e.kind in SOUND_KINDS]
        digest = len(sound) >= 2          # I: несколько срабатываний — один звук на всех
        delivered_sound: List[Event] = []

        for ev in sound:
            inc = self.incidents.get(ev.token)
            # нужно: правки старого живого сообщения + новое сообщение
            need = (len(inc.get("live") or {}) if inc else 0) + 1
            if not self._budget_ok(settings, need):
                logger.warning(f"Лимит сообщений: {ev.token} ({ev.kind}) отложен до следующего прохода")
                continue
            if inc and inc.get("live"):
                # Старое живое сообщение замораживаем: актуальное будет ниже
                await self._edit_live(inc, inc.get("last_text", "") + "\n\n<i>⬇️ Есть более свежее сообщение ниже</i>", settings)
            text = self.render_live(ev, ev.kind)
            self._spend()
            ids = await self.notifier.send(text, silent=digest)
            if not ids:
                # A: не доставлено — ничего не запоминаем, повторим на следующем проходе
                logger.error(f"{ev.token}: сообщение ({ev.kind}) не доставлено, повтор на следующем проходе")
                continue
            now = self.clock()
            inc = inc or {"_id": ev.token, "opened_at": now, "alerted_settlements": []}
            inc.update(level=max(ev.level, 1), last_sound_worst=(ev.worst or ev.trigger).rate,
                       last_sound_at=now, live=ids, last_text=text, last_edit_ts=now)
            if ev.trigger:
                keys = inc.setdefault("alerted_settlements", [])
                if settlement_key(ev.trigger) not in keys:
                    keys.append(settlement_key(ev.trigger))
                del keys[:-MAX_ALERTED_SETTLEMENTS]
            self.incidents[ev.token] = inc
            self.recover_streak[ev.token] = 0
            await self.store.save(inc)
            delivered_sound.append(ev)
            logger.info(f"{ev.token}: {ev.kind}, худшая {(ev.worst or ev.trigger).rate:+.4f}%, уровень {inc['level']}")

        if digest and delivered_sound and self._budget_ok(settings):
            lines = [f"🚨 <b>Funding: сработало токенов — {len(delivered_sound)}</b>"]
            for ev in sorted(delivered_sound, key=lambda e: e.sev(e.worst or e.trigger)):
                w = ev.worst or ev.trigger
                lines.append(f"{LEVEL_EMOJI[max(ev.level, 1)]} {html.escape(ev.token)}: <code>{w.rate:+.4f}%</code> "
                             f"на {html.escape(w.exchange)} — {kind_title(ev.kind, ev.direction).lower()}")
            lines.append("\nПодробности — в сообщениях выше.")
            self._spend()
            await self.notifier.send("\n".join(lines), silent=False)

        for ev in events:
            if ev.kind in ("recover", "disabled"):
                await self._close(ev, settings)

        for ev in events:
            if ev.kind == "update":
                await self._update_live(ev, settings)

    async def _close(self, ev: Event, settings: dict):
        inc = self.incidents.get(ev.token)
        if not inc:
            return
        if ev.kind == "recover":
            side = "выше" if ev.direction > 0 else "ниже"
            reason = f"все ставки {side} <code>{ev.rearm:+.4f}%</code>"
            if not self._budget_ok(settings):
                return
            duration_min = int((self.clock() - float(inc.get("opened_at", self.clock()))) / 60)
            self._spend()
            ids = await self.notifier.send(
                f"✅ <b>{html.escape(ev.token)}: funding снова в норме</b>\n"
                f"Все ставки {side} <code>{ev.rearm:+.4f}%</code>. Инцидент длился {self._fmt_left(duration_min)}.",
                silent=True)
            if not ids:
                return      # A: отбой не доставлен — инцидент остаётся открытым, повторим
        else:
            reason = "мониторинг токена выключен"
        await self._edit_live(inc, self.render_closed(ev, reason), settings)
        self.incidents.pop(ev.token, None)
        self.recover_streak.pop(ev.token, None)
        await self.store.delete(ev.token)
        logger.info(f"{ev.token}: инцидент закрыт ({ev.kind})")

    async def _update_live(self, ev: Event, settings: dict):
        inc = self.incidents.get(ev.token)
        if not inc or self.clock() - float(inc.get("last_edit_ts", 0)) < settings["edit_interval_sec"]:
            return
        text = self.render_live(ev, "open")
        if text == inc.get("last_text"):
            return
        if await self._edit_live(inc, text, settings):
            inc.update(last_text=text, last_edit_ts=self.clock())
            await self.store.save(inc)
        elif not inc.get("live") and self._budget_ok(settings):
            # Живое сообщение удалили в чате — присылаем новое без звука
            self._spend()
            ids = await self.notifier.send(text, silent=True)
            if ids:
                inc.update(live=ids, last_text=text, last_edit_ts=self.clock())
                await self.store.save(inc)


# ---------------------------------------------------------------- бот: команды и кнопки

def fmt_thr(thr: float) -> str:
    return f"{thr:+g}%"


def fmt_window(win: Optional[int]) -> str:
    if win is None:
        return "в любой момент"
    return f"за {win // 60} ч до расчёта" if win >= 60 and win % 60 == 0 else f"за {win} мин до расчёта"


THRESHOLD_CHOICES = [-1, -0.5, -0.3, -0.1, -0.05, -0.03, 0.03, 0.05, 0.1, 0.3, 0.5, 1]
WINDOW_CHOICES = [5, 10, 15, 30, 60, None]
CONFIRM_CHOICES = [1, 2, 3, 5]
TOKEN_RE = re.compile(r"[A-Z0-9]{1,20}")
AWAIT_SEC = 600
FUNDING_CACHE_SEC = 60
CANCEL = ("✖ Отмена", "x")
STALE = "Кнопка устарела — начните заново: /add ТОКЕН"

CMD_ALIASES = {
    "add": "add", "добавить": "add", "добавь": "add",
    "edit": "edit", "изменить": "edit", "измени": "edit",
    "delete": "delete", "del": "delete", "remove": "delete", "rm": "delete", "удалить": "delete", "удали": "delete",
    "list": "list", "список": "list",
    "now": "now", "сейчас": "now",
    "settings": "settings", "настройки": "settings",
    "help": "help", "start": "help", "помощь": "help",
}
BOT_COMMANDS = [
    {"command": "add", "description": "Следить за токеном: /add ТОКЕН"},
    {"command": "edit", "description": "Изменить биржи, порог или окно"},
    {"command": "delete", "description": "Перестать следить за токеном"},
    {"command": "list", "description": "Токены, текущий фандинг, пауза"},
    {"command": "now", "description": "Фандинг сейчас на всех биржах: /now ТОКЕН"},
    {"command": "settings", "description": "Общие настройки бота"},
    {"command": "help", "description": "Справка"},
]
USAGE = (
    "<b>Команды</b>\n"
    "/add ТОКЕН — следить за фандингом: карточка с настройками по умолчанию, меняются кнопками\n"
    "/edit — изменить биржи, порог или окно\n"
    "/delete — перестать следить\n"
    "/list — токены, текущий фандинг, ⏸ пауза\n"
    "/now ТОКЕН — фандинг прямо сейчас на всех биржах\n"
    "/settings — общие настройки\n\n"
    "Порог со знаком: <code>-0.1%</code> — сигнал, когда фандинг ниже; <code>+0.1%</code> — когда выше."
)

Screen = Tuple[str, Optional[dict]]


def mask_of(exchanges: List[str]) -> int:
    return sum(1 << i for i, ex in enumerate(PERP_EXCHANGES) if ex in exchanges)


def exchanges_of(mask: int) -> List[str]:
    return [ex for i, ex in enumerate(PERP_EXCHANGES) if mask >> i & 1]


@dataclass
class Draft:
    """Черновик настроек токена — целиком лежит в callback_data кнопок, поэтому переживает перезапуск."""
    token: str
    mask: int
    threshold: float
    window: Optional[int]

    def pack(self) -> str:
        return f"{self.token}|{self.mask:02x}|{self.threshold:g}|{'n' if self.window is None else self.window}"

    @classmethod
    def unpack(cls, parts: List[str]) -> Optional["Draft"]:
        try:
            token, mask, thr, win = parts[:4]
            if not TOKEN_RE.fullmatch(token):
                return None
            thr_f = float(thr)
            if thr_f == 0 or abs(thr_f) > 10:
                return None
            return cls(token, int(mask, 16), thr_f, None if win == "n" else int(win))
        except (ValueError, IndexError):
            return None


def parse_threshold(text: str) -> Optional[float]:
    try:
        value = float(text.strip().replace(",", ".").rstrip("%").replace("−", "-"))
    except ValueError:
        return None
    return value if value != 0 and abs(value) <= 10 else None


class FundingBot:
    def __init__(self, api, store: FundingStore, funding_fetch: Callable[[str, str], Awaitable[Optional[Funding]]],
                 allowed_users: Set[str], clock: Callable[[], float] = time.time):
        self.api = api
        self.store = store
        self.funding_fetch = funding_fetch
        self.allowed_users = {str(u) for u in allowed_users}
        self.clock = clock
        self.awaiting: Dict[str, tuple] = {}       # чат → (("token",) | ("threshold", Draft), время)
        self._fcache: Dict[str, Tuple[float, Dict[str, Optional[Funding]]]] = {}

    # --- данные
    async def fundings(self, token: str) -> Dict[str, Optional[Funding]]:
        cached = self._fcache.get(token)
        if cached and self.clock() - cached[0] < FUNDING_CACHE_SEC:
            return cached[1]

        async def one(ex):
            try:
                return await self.funding_fetch(ex, token)
            except asyncio.CancelledError:
                raise
            except Exception:
                return None
        res = dict(zip(PERP_EXCHANGES, await asyncio.gather(*(one(ex) for ex in PERP_EXCHANGES))))
        self._fcache[token] = (self.clock(), res)
        return res

    def _left(self, f: Funding) -> str:
        """«через 23 мин» / «расчёт прошёл» / «время расчёта неизвестно»."""
        minutes = (f.next_time / 1000 - self.clock()) / 60 if f.next_time else None
        return f"через {fmt_left(minutes)}" if minutes is not None and minutes >= 0 else fmt_left(minutes)

    # --- экраны
    async def card(self, d: Draft, title: Optional[str] = None) -> Screen:
        fs = await self.fundings(d.token)
        available = mask_of([ex for ex, f in fs.items() if f])
        t = html.escape(d.token)
        if not available:
            return f"USDT-перпа {t} нет ни на одной бирже ({', '.join(PERP_EXCHANGES)})", None
        selected = exchanges_of(d.mask & available)
        lines = [title or f"➕ <b>{t}</b> — проверьте и сохраните", ""]
        lines.append(f"🏦 Биржи ({len(selected)} из {bin(available).count('1')}): "
                     + (", ".join(selected) if selected else "<b>не выбраны</b>"))
        lines.append(f"📉 Порог: <b>{fmt_thr(d.threshold)}</b> за расчёт → сигнал, когда фандинг "
                     f"<b>{'ниже' if d.threshold < 0 else 'выше'}</b>")
        lines.append(f"⏱ Когда: {fmt_window(d.window)}")
        if selected:
            lines += ["", "Сейчас:"]
            for ex in selected:
                f = fs[ex]
                lines.append(f"   {ex}: <code>{f.rate:+.4f}%</code> / {f.interval_h:g}ч · {self._left(f)}")
        p = d.pack()
        buttons = [[("🏦 Биржи", f"be|{p}"), ("📉 Порог", f"th|{p}"), ("⏱ Окно", f"wn|{p}")]]
        buttons.append([("✅ Сохранить", f"sv|{p}"), CANCEL] if selected else [CANCEL])
        return "\n".join(lines), kb(buttons)

    async def screen_exchanges(self, d: Draft) -> Screen:
        fs = await self.fundings(d.token)
        avail = [ex for ex in PERP_EXCHANGES if fs.get(ex)]
        buttons = []
        for ex in avail:
            i = PERP_EXCHANGES.index(ex)
            on = d.mask >> i & 1
            toggled = Draft(d.token, d.mask ^ (1 << i), d.threshold, d.window)
            buttons.append((f"{'✅' if on else '▫️'} {ex} {fs[ex].rate:+.4f}%", f"be|{toggled.pack()}"))
        all_d = Draft(d.token, mask_of(avail), d.threshold, d.window)
        text = (f"🏦 <b>{html.escape(d.token)}</b> — на каких биржах следить?\n"
                f"<i>Нажмите на биржу, чтобы включить или выключить. Рядом — фандинг за расчёт сейчас.</i>")
        return text, kb(rows(buttons, 2) + [[("Все", f"be|{all_d.pack()}"), ("Готово ✓", f"k|{d.pack()}")]])

    def screen_threshold(self, d: Draft) -> Screen:
        buttons = [(fmt_thr(v), f"k|{Draft(d.token, d.mask, v, d.window).pack()}") for v in THRESHOLD_CHOICES]
        text = (f"📉 <b>{html.escape(d.token)}</b> — порог за один расчёт (сейчас {fmt_thr(d.threshold)})\n"
                f"<i>Минус — сигнал, когда фандинг ниже порога; плюс — когда выше.</i>")
        return text, kb(rows(buttons, 3) + [[("✏️ Своё значение", f"tc|{d.pack()}")], [("← Назад", f"k|{d.pack()}")]])

    def screen_window(self, d: Draft) -> Screen:
        buttons = [(fmt_window(w).replace(" до расчёта", ""), f"k|{Draft(d.token, d.mask, d.threshold, w).pack()}")
                   for w in WINDOW_CHOICES]
        text = (f"⏱ <b>{html.escape(d.token)}</b> — когда присылать сигнал? (сейчас: {fmt_window(d.window)})\n"
                f"<i>Пробой порога сообщается только в это время перед расчётом биржи.</i>")
        return text, kb(rows(buttons, 3) + [[("← Назад", f"k|{d.pack()}")]])

    async def new_draft(self, token: str) -> Screen:
        existing = await self.store.get_token(token)
        if existing:
            return await self.edit_draft(token, existing)
        settings = await self.store.load_settings()
        fs = await self.fundings(token)
        d = Draft(token, mask_of([ex for ex, f in fs.items() if f]),
                  settings["defaults"]["threshold"], settings["defaults"]["window_min"])
        return await self.card(d)

    async def edit_draft(self, token: str, doc: Optional[dict] = None) -> Screen:
        doc = doc or await self.store.get_token(token)
        if not doc:
            return f"{html.escape(token)} нет в списке. Добавьте: <code>/add {html.escape(token)}</code>", None
        d = Draft(token, mask_of([canon_exchange(e) for e in doc.get("exchanges", [])]),
                  float(doc.get("threshold") or -0.1), doc.get("window_min"))
        return await self.card(d, f"✏️ <b>{html.escape(token)}</b> — изменение настроек")

    async def save(self, d: Draft) -> Screen:
        fs = await self.fundings(d.token)
        exchanges = [ex for ex in exchanges_of(d.mask) if fs.get(ex)]
        if not exchanges:
            return await self.card(d)
        existing = await self.store.get_token(d.token)
        paused = bool(existing and existing.get("paused"))
        await self.store.save_token(d.token, exchanges, d.threshold, d.window, paused=paused)
        note = "\n⏸ Токен на паузе — включите в /list" if paused else ""
        return (f"✅ <b>{html.escape(d.token)}</b> сохранён: {', '.join(exchanges)} · порог {fmt_thr(d.threshold)} · "
                f"{fmt_window(d.window)}{note}"), None

    async def pick(self, kind: str, title: str) -> Screen:
        tokens = sorted(await self.store.load_tokens())
        if not tokens:
            return "Токенов нет. Добавьте: <code>/add ТОКЕН</code>", None
        return title, kb(rows([(t, f"{kind}|{t}") for t in tokens], 3) + [[CANCEL]])

    async def screen_list(self) -> Screen:
        tokens = await self.store.load_tokens()
        settings = await self.store.load_settings()
        if not tokens:
            return "Токенов нет. Добавьте: <code>/add ТОКЕН</code>", None
        blocks, buttons = [], []
        names = sorted(tokens)
        all_fs = await asyncio.gather(*(self.fundings(t) for t in names))
        for t, fs in zip(names, all_fs):
            doc = tokens[t]
            thr = float(doc.get("threshold") or -0.1)
            head = f"<b>{html.escape(t)}</b>" + (" ⏸ на паузе" if doc.get("paused") else "")
            params = f"   {fmt_thr(thr)} ({'ниже' if thr < 0 else 'выше'}) · {fmt_window(doc.get('window_min'))}"
            rates = " · ".join(f"{ex} {fs[ex].rate:+.4f}%" if fs.get(ex) else f"{ex} —" for ex in doc.get("exchanges", []))
            blocks.append(f"{head}\n{params}\n   {rates}")
            buttons.append((t, f"tm|{t}"))
        head = "📋 <b>Токены</b>" + ("" if settings["global_tracking"] else "\n⛔️ Бот выключен в /settings")
        return (head + "\n\n" + "\n\n".join(blocks) + "\n\n<i>Нажмите на токен, чтобы изменить, поставить на паузу или удалить.</i>",
                kb(rows(buttons, 3)))

    async def screen_token_menu(self, token: str) -> Screen:
        doc = await self.store.get_token(token)
        back = [("← К списку", "L")]
        if not doc:
            return f"{html.escape(token)} нет в списке", kb([back])
        paused = bool(doc.get("paused"))
        thr = float(doc.get("threshold") or -0.1)
        fs = await self.fundings(token)
        rates = " · ".join(f"{ex} {fs[ex].rate:+.4f}%" if fs.get(ex) else f"{ex} —" for ex in doc.get("exchanges", []))
        text = (f"<b>{html.escape(token)}</b>" + (" ⏸ на паузе" if paused else "")
                + f"\n{fmt_thr(thr)} ({'ниже' if thr < 0 else 'выше'}) · {fmt_window(doc.get('window_min'))}\n{rates}")
        return text, kb([[("✏️ Изменить", f"ed|{token}"), ("▶️ Включить" if paused else "⏸ Пауза", f"ps|{token}"),
                          ("🗑 Удалить", f"dl|{token}")], back])

    async def screen_now(self, token: str) -> Screen:
        fs = await self.fundings(token)
        found = sorted((f for f in fs.values() if f), key=lambda f: f.rate)
        t = html.escape(token)
        if not found:
            return f"USDT-перпа {t} нет ни на одной бирже", None
        lines = [f"📊 <b>{t}</b> — фандинг сейчас (за расчёт · в годовых · до расчёта)", ""]
        for f in found:
            lines.append(f"{f.exchange}: <code>{f.rate:+.4f}%</code> / {f.interval_h:g}ч ({f.apr:+.1f}% год.) · "
                         f"{self._left(f)}")
        missing = [ex for ex in PERP_EXCHANGES if not fs.get(ex)]
        if missing:
            lines += ["", f"<i>Нет перпа: {', '.join(missing)}</i>"]
        return "\n".join(lines), kb([[(f"➕ Следить за {token}", f"ad|{token}")]])

    async def screen_settings(self) -> Screen:
        s = await self.store.load_settings()
        a = s["antispam"]
        text = (f"⚙️ <b>Настройки funding monitor</b>\n\n"
                f"Бот: {'✅ включён' if s['global_tracking'] else '⛔️ выключен'}\n"
                f"Порог по умолчанию: {fmt_thr(s['defaults']['threshold'])}\n"
                f"Окно по умолчанию: {fmt_window(s['defaults']['window_min'])}\n"
                f"Подтверждение пробоя: {a['confirm_checks']} проверки подряд (проверка раз в {CHECK_INTERVAL_SEC} с)\n\n"
                f"<i>Значения по умолчанию подставляются в карточку /add.</i>")
        buttons = [[("⛔️ Выключить бота" if s["global_tracking"] else "✅ Включить бота", "Sg")],
                   [("📉 Порог по умолчанию", "Sth"), ("⏱ Окно по умолчанию", "Swn")],
                   [("🔁 Подтверждение", "Scc")]]
        return text, kb(buttons)

    async def screen_delete(self, token: str) -> Screen:
        t = html.escape(token)
        if not await self.store.get_token(token):
            return f"{t} нет в списке", None
        return f"🗑 Перестать следить за <b>{t}</b>?", kb([[("🗑 Да, удалить", f"DL|{token}"), ("← Назад", f"tm|{token}")]])

    # --- команды
    async def handle_command(self, text: str, chat_id: str) -> List[Screen]:
        parts = text.strip().split()
        if not parts:
            return []
        cmd = CMD_ALIASES.get(parts[0].lstrip("/").split("@")[0].lower())
        args = parts[1:]
        waiting = self.awaiting.pop(chat_id, None)
        if cmd is None and waiting and self.clock() - waiting[1] < AWAIT_SEC:
            what = waiting[0]
            if what[0] == "token" and len(parts) == 1 and TOKEN_RE.fullmatch(parts[0].upper().lstrip("$")):
                return [await self.new_draft(parts[0].upper().lstrip("$"))]
            if what[0] == "threshold":
                value = parse_threshold(text)
                d = what[1]
                if value is None:
                    self.awaiting[chat_id] = (what, self.clock())
                    return [("Не понял число. Пример: <code>-0.2</code> или <code>0.15</code> (не 0, до ±10)",
                             force_reply("-0.2"))]
                return [await self.card(Draft(d.token, d.mask, value, d.window))]
        token = args[0].upper().lstrip("$") if args else ""
        if token and not TOKEN_RE.fullmatch(token):
            return [("Некорректный тикер — только латиница и цифры, например <code>BTC</code>", None)]
        if cmd == "add":
            if token:
                return [await self.new_draft(token)]
            self.awaiting[chat_id] = (("token",), self.clock())
            return [("➕ За каким токеном следить? Напишите тикер, например <code>BTC</code>",
                     force_reply("Тикер, например BTC"))]
        if cmd == "edit":
            return [await self.edit_draft(token) if token else await self.pick("ed", "✏️ Какой токен изменить?")]
        if cmd == "delete":
            return [await self.screen_delete(token) if token else await self.pick("dl", "🗑 Какой токен убрать?")]
        if cmd == "list":
            return [await self.screen_list()]
        if cmd == "now":
            if not token:
                return [("Укажите тикер: <code>/now ТОКЕН</code>", None)]
            return [await self.screen_now(token)]
        if cmd == "settings":
            return [await self.screen_settings()]
        return [(USAGE, None)]

    # --- кнопки
    async def handle_callback(self, data: str, chat_id: str) -> Optional[Screen]:
        """None — ответ уже отправлен отдельным сообщением (запрос своего значения порога)."""
        parts = data.split("|")
        kind, args = parts[0], parts[1:]
        if kind == "x":
            return "Отменено", None
        if kind in ("k", "be", "th", "wn", "sv", "tc"):
            d = Draft.unpack(args)
            if not d:
                return STALE, None
            if kind == "k":
                existing = await self.store.get_token(d.token)
                return await self.card(d, f"✏️ <b>{html.escape(d.token)}</b> — изменение настроек" if existing else None)
            if kind == "be":
                return await self.screen_exchanges(d)
            if kind == "th":
                return self.screen_threshold(d)
            if kind == "wn":
                return self.screen_window(d)
            if kind == "sv":
                return await self.save(d)
            self.awaiting[chat_id] = (("threshold", d), self.clock())
            await self.api.reply(chat_id, f"✏️ Порог для <b>{html.escape(d.token)}</b> в % за расчёт.\n"
                                          f"Минус — сигнал ниже порога, плюс — выше. Пример: <code>-0.2</code>",
                                 force_reply("-0.2"))
            return None
        token = args[0] if args else ""
        if kind == "L":
            return await self.screen_list()
        if kind in ("ed", "dl", "DL", "ps", "ad", "tm"):
            if not TOKEN_RE.fullmatch(token):
                return STALE, None
            if kind == "tm":
                return await self.screen_token_menu(token)
            if kind == "ed":
                return await self.edit_draft(token)
            if kind == "dl":
                return await self.screen_delete(token)
            if kind == "ad":
                return await self.new_draft(token)
            if kind == "DL":
                deleted = await self.store.delete_token(token)
                return (f"🗑 {html.escape(token)} больше не отслеживается" if deleted
                        else f"{html.escape(token)} нет в списке"), None
            doc = await self.store.get_token(token)
            if doc:
                await self.store.set_paused(token, not doc.get("paused"))
            return await self.screen_token_menu(token)
        if kind == "S":
            return await self.screen_settings()
        if kind == "Sg":
            s = await self.store.load_settings()
            await self.store.update_settings({"global_tracking": not s["global_tracking"]})
            return await self.screen_settings()
        if kind == "Sth":
            buttons = [(fmt_thr(v), f"Sv|thr|{v:g}") for v in THRESHOLD_CHOICES]
            return "📉 Порог по умолчанию для новых токенов:", kb(rows(buttons, 3) + [[("← Назад", "S")]])
        if kind == "Swn":
            buttons = [(fmt_window(w).replace(" до расчёта", ""), f"Sv|win|{'n' if w is None else w}")
                       for w in WINDOW_CHOICES]
            return "⏱ Окно по умолчанию для новых токенов:", kb(rows(buttons, 3) + [[("← Назад", "S")]])
        if kind == "Scc":
            buttons = [(str(n), f"Sv|cc|{n}") for n in CONFIRM_CHOICES]
            return (f"🔁 Сколько проверок подряд (раз в {CHECK_INTERVAL_SEC} с) порог должен быть пробит, "
                    f"чтобы прислать сигнал:"), kb([buttons, [("← Назад", "S")]])
        if kind == "Sv" and len(args) == 2:
            what, value = args
            try:
                if what == "thr" and float(value) in THRESHOLD_CHOICES:
                    await self.store.update_settings({"defaults.threshold": float(value)})
                elif what == "win" and (value == "n" or int(value) in WINDOW_CHOICES):
                    await self.store.update_settings({"defaults.window_min": None if value == "n" else int(value)})
                elif what == "cc" and int(value) in CONFIRM_CHOICES:
                    await self.store.update_settings({"antispam.confirm_checks": int(value)})
                else:
                    return STALE, None
            except ValueError:
                return STALE, None
            return await self.screen_settings()
        return STALE, None

    async def process_update(self, update: dict, started_at: float):
        cb = update.get("callback_query")
        msg = (cb or {}).get("message") or update.get("message") or {}
        sender = str(((cb or update.get("message") or {}).get("from") or {}).get("id", ""))
        chat_id = str((msg.get("chat") or {}).get("id", ""))
        if sender not in self.allowed_users:
            logger.warning(f"Funding monitor: запрос от чужого пользователя {_mask(sender)} — игнорирую")
            if cb:
                await self.api.answer(cb["id"], "Нет доступа")
            return
        if cb:
            await self.api.answer(cb["id"])
            try:
                screen = await self.handle_callback(cb.get("data") or "", chat_id)
            except Exception as e:
                logger.exception(f"Funding monitor: ошибка кнопки: {e}")
                screen = ("⚠️ Ошибка, попробуйте ещё раз", None)
            if screen:
                await self.api.edit(chat_id, msg.get("message_id"), *screen)
            return
        text = msg.get("text") or ""
        if not text or msg.get("date", 0) < started_at - 60:
            return                                  # команды, отправленные до перезапуска, не выполняем
        try:
            replies = await self.handle_command(text, chat_id)
        except Exception as e:
            logger.exception(f"Funding monitor: ошибка команды: {e}")
            replies = [("⚠️ Ошибка при выполнении команды, попробуйте ещё раз", None)]
        for reply_text, markup in replies:
            await self.api.reply(chat_id, reply_text, markup)


# ---------------------------------------------------------------- запуск

async def monitor_loop(monitor: FundingMonitor, store: FundingStore):
    while True:
        try:
            settings = await store.load_settings()
            tokens = await store.load_tokens()
            if settings["global_tracking"]:
                await monitor.run_pass(engine_config(settings, tokens))
        except Exception as e:
            logger.error(f"Funding monitor: ошибка прохода: {e}", exc_info=True)
        await asyncio.sleep(CHECK_INTERVAL_SEC)


async def run_funding_monitor():
    logger.info("=== ЗАПУСК FUNDING MONITOR ===")
    if not FUNDING_BOT_TOKEN or not CHAT_IDS:
        logger.error("Funding monitor: FUNDING_BOT_TOKEN или TELEGRAM_CHAT_ID не заданы — не запускаюсь")
        return
    if not ALLOWED_USERS:
        logger.warning("Funding monitor: в TELEGRAM_CHAT_ID нет личного чата — команды бота никто не сможет отправлять")
    store = FundingStore()
    monitor = FundingMonitor(fetch_rates, TelegramNotifier(FUNDING_BOT_TOKEN, CHAT_IDS), MongoStateStore())
    await monitor.load_state()
    api = BotApi(FUNDING_BOT_TOKEN, "Funding monitor")
    bot = FundingBot(api, store, fetch_funding, ALLOWED_USERS)
    await api.set_commands(BOT_COMMANDS)
    started_at = time.time()
    await asyncio.gather(monitor_loop(monitor, store), api.poll(lambda u: bot.process_update(u, started_at)))
