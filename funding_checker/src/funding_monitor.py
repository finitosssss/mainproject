"""Funding monitor: алерты, когда ставка фандинга ниже порога перед расчётом.

Антиспам построен на «инцидентах» (один инцидент = токен, у которого ставка ниже порога):
  F  подтверждение — порог должен быть пробит N проходов подряд (защита от кривого ответа API);
  B  открытие и напоминания — со звуком только в окне перед расчётом, не чаще раза на расчёт биржи;
  D  эскалация — новое сообщение раньше срока, если вырос уровень или ставка ухудшилась на X%;
  G  живое сообщение — пока инцидент открыт, бот без звука редактирует последнее сообщение
     (ставки, отсчёт до расчёта), новое сообщение со звуком — только при событиях выше;
  C  гистерезис — инцидент закрывается, только когда все ставки выше порога с запасом;
  E  отбой — при закрытии отдельное тихое сообщение «✅ снова выше порога»;
  I  сводка — если в одном проходе сработало несколько токенов, звук один (сводка),
     а подробные сообщения по токенам приходят без звука;
  K  предохранитель — не больше N сообщений/правок в минуту на весь бот;
  A  состояние инцидентов в MongoDB и фиксируется только после реальной доставки в Telegram,
     поэтому ни перезапуск, ни сбой отправки не дают ни спама, ни «тишины».
"""
import os
import html
import time
import asyncio
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple

from pymongo import MongoClient
from bson import ObjectId
from dotenv import load_dotenv

from utils.logger import setup_logger
from utils.http import SessionManager
from utils.exchanges import get_exchange_api
from utils.telegram import TelegramManager

load_dotenv()

logger = setup_logger("funding_monitor")

FUNDING_BOT_TOKEN = os.getenv("FUNDING_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")
# Может быть несколько чатов через запятую (раньше вся строка уходила как один ID → «Chat not found»)
CHAT_IDS = [c.strip() for c in (TELEGRAM_CHAT_ID or "").split(",") if c.strip()]

MONGO_URI = os.getenv("MONGO_URI")
DB_NAME = os.getenv("MONGO_DB_NAME_FUNDING_MONITOR", "funding_monitor")
COLLECTION_NAME = os.getenv("MONGO_COLLECTION_NAME_FUNDING_MONITOR", "funding_monitor_collection")
STATE_COLLECTION_NAME = "funding_monitor_state"   # открытые инциденты (переживают перезапуск)
CONFIG_ID = ObjectId("69bd53983b00a572d2935eb5")

CHECK_INTERVAL_SEC = 30

# Настройки антиспама. Любую можно переопределить в конфиге MongoDB в поле "antispam".
DEFAULT_ANTISPAM = {
    "confirm_checks": 2,             # F: сколько проходов подряд порог должен быть пробит / восстановлен
    "rearm_ratio": 0.2,              # C: отбой, когда все ставки выше порога на 20% от |порога|
    "escalation_ratio": 0.3,         # D: повтор, если худшая ставка ухудшилась на 30% с прошлого звука
    "level_multipliers": [1, 3, 10], # уровни 1/2/3 = порог × 1 / × 3 / × 10 (для отрицательного порога)
    "edit_interval_sec": 60,         # G: как часто обновлять живое сообщение
    "max_messages_per_minute": 20,   # K: отправки + правки в минуту на весь бот
}

LEVEL_EMOJI = {1: "🟡", 2: "🟠", 3: "🔴"}
KIND_TITLE = {
    "open": "Funding ниже порога",
    "escalate": "Funding ухудшился",
    "reminder": "Новый расчёт — funding всё ещё ниже порога",
}
SOUND_KINDS = ("open", "escalate", "reminder")
MAX_ALERTED_SETTLEMENTS = 50


# ---------------------------------------------------------------- MongoDB

_mongo_client: Optional[MongoClient] = None

def _mongo() -> MongoClient:
    # Один клиент на процесс (раньше новый MongoClient создавался каждые 30 с и не закрывался)
    global _mongo_client
    if _mongo_client is None:
        _mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000, socketTimeoutMS=5000)
    return _mongo_client

def _load_config_sync() -> Optional[dict]:
    try:
        doc = _mongo()[DB_NAME][COLLECTION_NAME].find_one({"_id": CONFIG_ID})
        if not doc:
            logger.error("Configuration not found in MongoDB")
        return doc
    except Exception as e:
        logger.error(f"Error loading config: {e}")
        return None

async def load_config() -> Optional[dict]:
    return await asyncio.to_thread(_load_config_sync)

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

async def get_funding_rate(exchange_name, symbol):
    try:
        api = get_exchange_api(exchange_name)
        session = await SessionManager.get_session()
        return await api.fetch_funding_rate(session, symbol)
    except Exception as e:
        logger.error(f"Error fetching funding rate from {exchange_name} for {symbol}: {e}")
    return None, None

async def fetch_rates(token: str, exchanges: List[str]) -> Dict[str, Tuple[Optional[float], Optional[int]]]:
    """Ставки по всем биржам токена параллельно: {биржа: (ставка_%, время_расчёта_ms)}."""
    exchanges = list(dict.fromkeys(exchanges))
    results = await asyncio.gather(*(get_funding_rate(ex, token) for ex in exchanges))
    return dict(zip(exchanges, results))

class TelegramNotifier:
    def __init__(self, token: Optional[str], chat_ids: List[str]):
        self.token = token
        self.chat_ids = chat_ids

    async def send(self, text: str, silent: bool) -> Dict[str, int]:
        return await TelegramManager.send_html(self.token, self.chat_ids, text, silent=silent)

    async def edit(self, chat_id: str, message_id: int, text: str) -> str:
        return await TelegramManager.edit_html(self.token, chat_id, message_id, text)


# ---------------------------------------------------------------- логика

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
    rearm: Optional[float] = None


def level_bounds(threshold: float, token_cfg: dict, settings: dict) -> List[float]:
    """Границы уровней 1..3 (ставка ниже границы — уровень достигнут). Можно задать в конфиге токена: "levels"."""
    custom = token_cfg.get("levels")
    if isinstance(custom, list) and custom and all(isinstance(x, (int, float)) for x in custom):
        return sorted((float(x) for x in custom), reverse=True)[:3]
    if threshold < 0:
        return [threshold * m for m in settings["level_multipliers"]][:3]
    # Неотрицательный порог: множители не работают, ступени фиксированные
    return [threshold, threshold - 0.2, threshold - 1.0]

def level_of(rate: float, bounds: List[float]) -> int:
    return sum(1 for b in bounds if rate < b)

def rearm_level(threshold: float, settings: dict) -> float:
    return threshold + max(abs(threshold) * settings["rearm_ratio"], 0.001)

def settlement_key(r: Reading) -> str:
    return f"{r.exchange}:{r.next_ms}"


class FundingMonitor:
    def __init__(self,
                 fetch: Callable[[str, List[str]], Awaitable[Dict[str, Tuple[Optional[float], Optional[int]]]]],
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
        threshold = float(cfg.get("threshold", -0.0001))
        window = cfg.get("time-funding_left")      # минут до расчёта; None — без окна
        now = self.clock()

        exchanges = cfg.get("exchanges", [])
        if not isinstance(exchanges, list):
            logger.warning(f"{token}: поле exchanges должно быть списком — токен пропущен")
            return None
        rows: List[Reading] = []
        for ex, (rate, next_ms) in (await self.fetch(token, exchanges)).items():
            if rate is None:
                continue
            key = (token, ex)
            if next_ms:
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

        def in_window(r: Reading) -> bool:
            if window is None:
                return True
            # окно считается по каждой бирже отдельно; прошедшее время расчёта (устаревший ответ) — вне окна
            return r.minutes_left is not None and 0 <= r.minutes_left <= float(window)

        # F: подтверждение пробоя
        confirmed = []
        for r in rows:
            k = (token, r.exchange)
            self.breach_streak[k] = self.breach_streak.get(k, 0) + 1 if r.rate < threshold else 0
            if self.breach_streak[k] >= settings["confirm_checks"]:
                confirmed.append(r)

        bounds = level_bounds(threshold, cfg, settings)
        worst = min(confirmed, key=lambda r: r.rate) if confirmed else None
        level = level_of(worst.rate, bounds) if worst else 0
        in_win = [r for r in confirmed if in_window(r)]
        trigger = min(in_win, key=lambda r: r.rate) if in_win else None
        base = dict(token=token, rows=rows, threshold=threshold, level=level, worst=worst, trigger=trigger,
                    rearm=rearm_level(threshold, settings))

        inc = self.incidents.get(token)
        if inc is None:
            self.recover_streak[token] = 0
            # Новый инцидент — только если пробой есть у биржи, чей расчёт уже в окне.
            # Худшая ставка и уровень — по всем биржам, иначе следом пришла бы ложная «эскалация».
            return Event(kind="open", **base) if trigger else None

        # C: закрытие с гистерезисом
        if all(r.rate >= base["rearm"] for r in rows):
            self.recover_streak[token] = self.recover_streak.get(token, 0) + 1
        else:
            self.recover_streak[token] = 0
        if self.recover_streak[token] >= settings["confirm_checks"]:
            return Event(kind="recover", **base)

        if worst:
            # D: эскалация — в любой момент, не только в окне
            last = float(inc.get("last_sound_worst", 0.0))
            worse_by = max(abs(last) * settings["escalation_ratio"], 0.01)
            if level > int(inc.get("level", 0)) or worst.rate <= last - worse_by:
                return Event(kind="escalate", **base)
            # B: напоминание — один раз на каждый новый расчёт биржи, попавший в окно
            if trigger and settlement_key(trigger) not in inc.get("alerted_settlements", []):
                return Event(kind="reminder", **base)
        return Event(kind="update", **base)

    # ---- тексты
    @staticmethod
    def _fmt_left(minutes: Optional[float]) -> str:
        if minutes is None:
            return "время расчёта неизвестно"
        if minutes < 0:
            return "расчёт прошёл"
        h, m = divmod(int(minutes), 60)
        return f"{h} ч {m} мин" if h else f"{m} мин"

    def _rows_block(self, ev: Event) -> str:
        lines = ["Ставки (за расчёт · до расчёта):"]
        for r in sorted(ev.rows, key=lambda r: r.rate):
            mark = "🔻" if r.rate < ev.threshold else "🔹"
            line = f"{mark} {html.escape(r.exchange)}: <code>{r.rate:+.4f}%</code> · {self._fmt_left(r.minutes_left)}"
            if r.interval_h and r.interval_h != 8:
                line += f" · ≈<code>{r.rate * 8 / r.interval_h:+.4f}%</code>/8ч (расчёт раз в {r.interval_h:g} ч)"
            lines.append(line)
        return "\n".join(lines)

    def _stamp(self) -> str:
        return datetime.fromtimestamp(self.clock(), timezone.utc).strftime("%H:%M:%S UTC")

    def render_live(self, ev: Event, title_kind: str) -> str:
        level = max(ev.level, 1)
        worst = ev.worst or (min(ev.rows, key=lambda r: r.rate) if ev.rows else None)
        parts = [f"{LEVEL_EMOJI[level]} <b>{KIND_TITLE[title_kind]}: {html.escape(ev.token)}</b>"]
        if ev.level:
            parts.append(f"Порог: <code>{ev.threshold:+.4f}%</code> · уровень {level}/3")
        else:
            parts.append(f"Порог: <code>{ev.threshold:+.4f}%</code> · ставки у порога, "
                         f"отбой при всех выше <code>{ev.rearm:+.4f}%</code>")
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
            for ev in sorted(delivered_sound, key=lambda e: (e.worst or e.trigger).rate):
                w = ev.worst or ev.trigger
                lines.append(f"{LEVEL_EMOJI[max(ev.level, 1)]} {html.escape(ev.token)}: <code>{w.rate:+.4f}%</code> "
                             f"на {html.escape(w.exchange)} — {KIND_TITLE[ev.kind].lower()}")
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
            reason = f"все ставки выше <code>{ev.rearm:+.4f}%</code>"
            if not self._budget_ok(settings):
                return
            duration_min = int((self.clock() - float(inc.get("opened_at", self.clock()))) / 60)
            self._spend()
            ids = await self.notifier.send(
                f"✅ <b>{html.escape(ev.token)}: funding снова выше порога</b>\n"
                f"Все ставки выше <code>{ev.rearm:+.4f}%</code>. Инцидент длился {self._fmt_left(duration_min)}.",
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


async def check_funding_rates():
    logger.info("Starting funding rates monitoring")
    monitor = FundingMonitor(fetch_rates, TelegramNotifier(FUNDING_BOT_TOKEN, CHAT_IDS), MongoStateStore())
    await monitor.load_state()
    while True:
        try:
            config = await load_config()
            if not config:
                logger.error("Не удалось загрузить конфиг для funding rates")
            elif not config.get("global_tracking", True):
                logger.info("Глобальный мониторинг фандинга отключен в БД (global_tracking=false)")
            else:
                await monitor.run_pass(config)
        except Exception as e:
            logger.error(f"Error in check_funding_rates: {e}", exc_info=True)
        await asyncio.sleep(CHECK_INTERVAL_SEC)

async def run_funding_monitor():
    logger.info("=== ЗАПУСК FUNDING MONITOR ===")
    try:
        await check_funding_rates()
    except Exception as e:
        logger.critical(f"КРИТИЧЕСКАЯ ОШИБКА В FUNDING MONITOR: {e}", exc_info=True)
