"""Telegram tracker: user-аккаунты Telegram (Telethon) слушают входящие сообщения от целей → алерт ботом.

Данные — MongoDB, база tg_message_tracker:
  tracker_accounts — по документу на аккаунт (_id = Telegram ID): name, api_id, api_hash, session_string,
                     paused, status (ok / new / unauthorized / revoked / deactivated / duplicated / error: …),
                     phone_tail (последние 4 цифры), checked_at;
  tracker_targets  — по документу на цель (_id = username в нижнем регистре): username, name_label,
                     telegram_id, paused;
  tracker_alerts   — связка «алерт в боте → аккаунт и отправитель» для ответа прямо из бота (7 дней);
  message_tracker  — документ {_id: "settings"}: global_tracking.
Аккаунты и цели правятся командами бота (tracker_bot.py). Раз в минуту трекер перечитывает их и сам
подключает новые аккаунты, отключает удалённые/поставленные на паузу, перезапускает перелогиненные.

На каждый аккаунт: мгновенный обработчик новых сообщений + запасной опрос раз в минуту (проверка связи
и последние 5 сообщений в личке с каждой целью). Если сессия умерла (вышли из устройства, аккаунт удалён,
вход из двух мест) — статус в базу и одно уведомление владельцу «перелогиньте».
"""
import io
import os
import html
import asyncio
import logging
import secrets
from datetime import datetime, timedelta, timezone
from typing import Callable, Dict, List, Optional

from pymongo import MongoClient
from dotenv import load_dotenv
from telethon import TelegramClient, events, errors
from telethon.sessions import StringSession
from utils.telegram import TelegramManager

logger = logging.getLogger("telegram_tracker")
logging.basicConfig(level=logging.INFO)

load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '../../.env'))

MONGO_URI = os.getenv("MONGO_URI")
DB_NAME = "tg_message_tracker"
ACCOUNTS_COLLECTION = "tracker_accounts"
TARGETS_COLLECTION = "tracker_targets"
ALERTS_COLLECTION = "tracker_alerts"      # алерт → аккаунт и отправитель (для «↩️ Ответить»), хранится 7 дней
ALERT_TTL = timedelta(days=7)
MAX_ALERT_TEXT = 3500                     # лимит Telegram 4096 символов на всё сообщение
SETTINGS_COLLECTION = "message_tracker"
SETTINGS_ID = "settings"

# Secrets come exclusively from .env
BOT_TOKEN = os.getenv("TELEGRAM_TRACKER_BOT_TOKEN", "")
ADMIN_CHAT_IDS = [int(cid.strip()) for cid in os.getenv("TELEGRAM_TRACKER_CHAT_IDS", "").split(",") if cid.strip().isdigit()]

SYNC_INTERVAL_SEC = 60
POLL_INTERVAL_SEC = 60

DEAD_STATUSES = {"unauthorized", "revoked", "deactivated", "duplicated"}
STATUS_TEXT = {
    "ok": "✅ работает",
    "new": "⏳ подключается",
    "unauthorized": "⛔ сессия недействительна",
    "revoked": "⛔ сессия завершена (вышли из устройства)",
    "deactivated": "⛔ аккаунт удалён или заблокирован",
    "duplicated": "⛔ сессия сброшена: вход одновременно из двух мест",
}


def status_text(status: Optional[str]) -> str:
    if not status:
        return "⏳ ещё не проверялся"
    return STATUS_TEXT.get(status, f"⚠️ {status}")


def dead_status(e: Exception) -> Optional[str]:
    """Ошибка Telethon, после которой сессию можно восстановить только новым входом."""
    for cls_name, status in (("AuthKeyUnregisteredError", "unauthorized"), ("SessionRevokedError", "revoked"),
                             ("SessionExpiredError", "revoked"), ("UserDeactivatedError", "deactivated"),
                             ("UserDeactivatedBanError", "deactivated"), ("AuthKeyDuplicatedError", "duplicated")):
        cls = getattr(errors, cls_name, None)
        if cls is not None and isinstance(e, cls):
            return status
    return None


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


# ---------------------------------------------------------------- MongoDB

_mongo_client: Optional[MongoClient] = None


def _db():
    global _mongo_client
    if not MONGO_URI:
        raise ValueError("MONGO_URI is missing from .env file!")
    if _mongo_client is None:
        _mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000, socketTimeoutMS=10000)
    return _mongo_client[DB_NAME]


class TrackerStore:
    async def load_settings(self) -> dict:
        doc = await asyncio.to_thread(lambda: _db()[SETTINGS_COLLECTION].find_one({"_id": SETTINGS_ID})) or {}
        return {"global_tracking": doc.get("global_tracking", True) is not False}

    async def update_settings(self, changes: dict):
        await asyncio.to_thread(lambda: _db()[SETTINGS_COLLECTION].update_one({"_id": SETTINGS_ID}, {"$set": changes}, upsert=True))

    async def load_accounts(self) -> List[dict]:
        return await asyncio.to_thread(lambda: list(_db()[ACCOUNTS_COLLECTION].find({})))

    async def get_account(self, acc_id: int) -> Optional[dict]:
        return await asyncio.to_thread(lambda: _db()[ACCOUNTS_COLLECTION].find_one({"_id": acc_id}))

    async def update_account(self, acc_id: int, fields: dict):
        await asyncio.to_thread(lambda: _db()[ACCOUNTS_COLLECTION].update_one({"_id": acc_id}, {"$set": fields}))

    async def upsert_account(self, acc_id: int, fields: dict):
        await asyncio.to_thread(lambda: _db()[ACCOUNTS_COLLECTION].update_one(
            {"_id": acc_id}, {"$set": fields, "$setOnInsert": {"added_at": now_utc()}}, upsert=True))

    async def delete_account(self, acc_id: int) -> bool:
        res = await asyncio.to_thread(lambda: _db()[ACCOUNTS_COLLECTION].delete_one({"_id": acc_id}))
        return res.deleted_count > 0

    async def load_targets(self) -> List[dict]:
        return await asyncio.to_thread(lambda: list(_db()[TARGETS_COLLECTION].find({})))

    async def get_target(self, key: str) -> Optional[dict]:
        return await asyncio.to_thread(lambda: _db()[TARGETS_COLLECTION].find_one({"_id": key}))

    async def upsert_target(self, key: str, fields: dict):
        await asyncio.to_thread(lambda: _db()[TARGETS_COLLECTION].update_one({"_id": key}, {"$set": fields}, upsert=True))

    async def update_target(self, key: str, fields: dict):
        await asyncio.to_thread(lambda: _db()[TARGETS_COLLECTION].update_one({"_id": key}, {"$set": fields}))

    async def delete_target(self, key: str) -> bool:
        res = await asyncio.to_thread(lambda: _db()[TARGETS_COLLECTION].delete_one({"_id": key}))
        return res.deleted_count > 0

    async def save_alert(self, alert_id: str, doc: dict):
        await asyncio.to_thread(lambda: _db()[ALERTS_COLLECTION].replace_one({"_id": alert_id}, doc, upsert=True))

    async def get_alert(self, alert_id: str) -> Optional[dict]:
        return await asyncio.to_thread(lambda: _db()[ALERTS_COLLECTION].find_one({"_id": alert_id}))

    async def find_alert_by_message(self, chat_id: str, message_id: int) -> Optional[dict]:
        return await asyncio.to_thread(lambda: _db()[ALERTS_COLLECTION].find_one({f"bot_messages.{chat_id}": message_id}))

    async def cleanup_alerts(self, older_than: datetime):
        await asyncio.to_thread(lambda: _db()[ALERTS_COLLECTION].delete_many({"created_at": {"$lt": older_than}}))


# ---------------------------------------------------------------- алерты

def build_alert(account_name: str, label: str, sender_username: Optional[str], text: str) -> str:
    """HTML: ники с подчёркиваниями и любой текст показываются как есть (раньше Markdown их съедал или ронял алерт)."""
    if len(text) > MAX_ALERT_TEXT:
        text = text[:MAX_ALERT_TEXT] + "… (обрезано)"
    return (f"🔔 <b>Telegram Alert</b>\n\n"
            f"📥 <b>Куда пришло:</b> {html.escape(account_name)}\n"
            f"👤 <b>Отправитель:</b> {html.escape(label)}" + (f" (@{html.escape(sender_username)})" if sender_username else "") + "\n"
            f"💬 <b>Сообщение:</b>\n{html.escape(text)}")


async def bot_send(chat_id: str, text: str, markup: Optional[dict] = None) -> Optional[int]:
    """Отправка сообщения ботом трекера (HTML, с кнопками). message_id или None."""
    from utils.tg_bot import BotApi
    params = {"chat_id": chat_id, "text": text, "parse_mode": "HTML", "disable_web_page_preview": True}
    if markup:
        params["reply_markup"] = markup
    api = BotApi(BOT_TOKEN, "Tracker alert")
    try:
        return (await api.call("sendMessage", **params))["message_id"]
    except Exception as e:
        logger.error(f"Failed to send alert: {api.clean(e)}")
        return None


async def send_notice(text: str):
    await TelegramManager.send_html(BOT_TOKEN, [str(c) for c in ADMIN_CHAT_IDS], text)


def _norm_username(value) -> str:
    return str(value or "").strip().lower().lstrip("@")


# ---------------------------------------------------------------- аккаунт

class AccountRunner:
    """Один user-аккаунт: подключение, обработчик новых сообщений, запасной опрос, проверка связи."""

    def __init__(self, doc: dict, tracker: "Tracker"):
        self.id = doc["_id"]
        self.session = doc["session_string"]
        self.api_id = doc.get("api_id")
        self.api_hash = doc.get("api_hash")
        self.name = doc.get("name") or str(self.id)
        self.tracker = tracker
        self.client = None
        self.task: Optional[asyncio.Task] = None
        self.last_msg_ids: Dict[object, int] = {}
        self.finished = False
        self.dead = False
        self.ready = False

    def start(self):
        self.task = asyncio.create_task(self._main())

    async def stop(self):
        if self.task and not self.task.done():
            self.task.cancel()
            try:
                await self.task
            except (asyncio.CancelledError, Exception):
                pass
        if self.client:
            try:
                await self.client.disconnect()
            except Exception:
                pass

    async def _fail(self, status: str):
        self.dead = status in DEAD_STATUSES
        await self.tracker.mark_failed(self, status)

    async def _main(self):
        poll = None
        try:
            self.client = self.tracker.client_factory(self.session, self.api_id, self.api_hash)
            await asyncio.wait_for(self.client.connect(), timeout=30)
            if not await asyncio.wait_for(self.client.is_user_authorized(), timeout=15):
                await self._fail("unauthorized")
                return
            me = await asyncio.wait_for(self.client.get_me(), timeout=15)
            self.name = f"{me.first_name} (@{me.username})" if me.username else f"{me.first_name} ({me.id})"
            await self.tracker.mark_ok(self, me)
            self.ready = True
            self.client.add_event_handler(self._on_message, events.NewMessage(incoming=True))
            poll = asyncio.create_task(self._poll_loop())
            while not self.dead:
                await self.client.run_until_disconnected()
                if self.dead:
                    return
                logger.warning(f"Client '{self.name}' disconnected — reconnecting in 10 s")
                await asyncio.sleep(10)
                await asyncio.wait_for(self.client.connect(), timeout=30)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            st = dead_status(e)
            logger.error(f"Account '{self.name}' stopped: {type(e).__name__}: {e}")
            await self._fail(st or f"error: {type(e).__name__}")
        finally:
            self.finished = True
            self.ready = False
            if poll:
                poll.cancel()

    def _meta(self, peer_id, peer_username, label) -> dict:
        return {"account_id": self.id, "account_name": self.name, "peer_id": peer_id,
                "peer_username": peer_username, "label": label}

    # --- совпадение с целью
    def match_target(self, sender_id, sender_username) -> Optional[dict]:
        for target in self.tracker.targets:
            if target.get("telegram_id") and target.get("telegram_id") == sender_id:
                return target
            if target.get("username") and sender_username and _norm_username(sender_username) == _norm_username(target["username"]):
                return target
        return None

    async def _on_message(self, event):
        try:
            sender = await event.get_sender()
            if not sender:
                return
            sender_id = event.sender_id
            sender_username = getattr(sender, "username", None)
            target = self.match_target(sender_id, sender_username)
            if not target:
                return      # посторонние сообщения (личные переписки аккаунта) в лог не пишем
            if not target.get("telegram_id"):
                target["telegram_id"] = sender_id
                await self.tracker.save_target_id(target, sender_id)
            chat_key = target.get("telegram_id") or _norm_username(target.get("username"))
            if chat_key in self.last_msg_ids and event.message.id <= self.last_msg_ids[chat_key]:
                return
            self.last_msg_ids[chat_key] = event.message.id
            label = target.get("name_label") or (f"@{sender_username}" if sender_username else f"User {sender_id}")
            logger.info(f"MATCHED: message on '{self.name}' from '{label}'")
            await self.tracker.send_alert(build_alert(self.name, label, sender_username, event.text or "[Media/No text]"),
                                          self._meta(sender_id, sender_username, label))
        except Exception as e:
            logger.error(f"Error handling new message on '{self.name}': {e}", exc_info=True)

    async def _poll_loop(self):
        await asyncio.sleep(10)
        while not self.dead:
            try:
                await self._poll_once()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"Error in polling loop for '{self.name}': {e}", exc_info=True)
            await asyncio.sleep(POLL_INTERVAL_SEC)

    async def _poll_once(self):
        if not self.client.is_connected():
            return
        # 1. Проверка связи: «тихий» обрыв TCP или умершая сессия
        try:
            await self.client.get_me()
        except Exception as e:
            st = dead_status(e)
            if st:
                await self._fail(st)
                await self.client.disconnect()      # run_until_disconnected вернётся, раннер завершится
                return
            logger.error(f"Ping failed for '{self.name}': {e}. Reconnecting...")
            try:
                await self.client.disconnect()
                await asyncio.sleep(5)
                await self.client.connect()
            except Exception as reconnect_err:
                logger.error(f"Failed to reconnect '{self.name}': {reconnect_err}")
            return
        # 2. Запасной опрос: последние сообщения в личке с каждой целью
        for target in list(self.tracker.targets):
            target_id = target.get("telegram_id")
            username = target.get("username")
            chat_key = target_id or _norm_username(username)
            if not chat_key:
                continue
            try:
                messages = await self.client.get_messages(chat_key, limit=5)
                if not messages:
                    continue
                if chat_key not in self.last_msg_ids:
                    # отправная точка — старые сообщения после старта не присылаем
                    self.last_msg_ids[chat_key] = messages[0].id
                    continue
                last_id = self.last_msg_ids[chat_key]
                for msg in reversed(messages):
                    if msg.id <= last_id or msg.out:
                        continue
                    sender = await msg.get_sender()
                    sender_username = getattr(sender, "username", None) if sender else None
                    is_match = (target_id and msg.sender_id == target_id) or (
                        username and sender_username and _norm_username(sender_username) == _norm_username(username))
                    if not is_match:
                        continue
                    label = target.get("name_label") or (f"@{sender_username}" if sender_username else f"User {msg.sender_id}")
                    logger.info(f"Fallback poll: new message from '{label}' (ID {msg.id}) on '{self.name}'")
                    await self.tracker.send_alert(build_alert(self.name, label, sender_username, msg.text or "[Media/No text]"),
                                                  self._meta(msg.sender_id, sender_username, label))
                    self.last_msg_ids[chat_key] = msg.id
            except Exception as e:
                st = dead_status(e)
                if st:
                    await self._fail(st)
                    await self.client.disconnect()
                    return
                logger.debug(f"Could not poll '{target.get('name_label')}' on '{self.name}': {e}")


# ---------------------------------------------------------------- все аккаунты

def default_client_factory(session: str, api_id, api_hash):
    return TelegramClient(StringSession(session), int(api_id), api_hash)


class Tracker:
    def __init__(self, store, bot_send: Callable = bot_send, notify: Callable = send_notice,
                 client_factory: Callable = default_client_factory, admin_chats: Optional[List] = None):
        self.store = store
        self.bot_send = bot_send
        self.admin_chats = [str(c) for c in (admin_chats if admin_chats is not None else ADMIN_CHAT_IDS)]
        self._last_cleanup = None
        self.notify = notify
        self.client_factory = client_factory
        self.runners: Dict[int, AccountRunner] = {}
        self.targets: List[dict] = []
        self.statuses: Dict[int, Optional[str]] = {}
        self._lock = asyncio.Lock()

    async def reload_targets(self):
        docs = await self.store.load_targets()
        self.targets = [t for t in docs if not t.get("paused")]
        for target in self.targets:
            if not target.get("telegram_id") and target.get("username"):
                found = await self.resolve(target["username"])
                if found:
                    target["telegram_id"] = found[0]
                    await self.save_target_id(target, found[0])

    async def save_target_id(self, target: dict, telegram_id: int):
        try:
            await self.store.update_target(target["_id"], {"telegram_id": telegram_id})
            logger.info(f"Saved telegram_id {telegram_id} for target @{target.get('username')}")
        except Exception as e:
            logger.error(f"Failed to save target telegram_id: {e}")

    async def resolve(self, username: str):
        """(ID, имя) пользователя по @username через любой работающий аккаунт; None — не нашёлся."""
        for runner in list(self.runners.values()):
            if not runner.ready:
                continue
            try:
                entity = await runner.client.get_entity(_norm_username(username))
                entity_id = getattr(entity, "id", None)
                if entity_id:
                    name = " ".join(x for x in (getattr(entity, "first_name", None), getattr(entity, "last_name", None)) if x)
                    return entity_id, name or getattr(entity, "title", None) or username
            except Exception as e:
                logger.warning(f"Could not resolve @{username} on '{runner.name}': {e}")
        return None

    async def sync(self):
        """Привести работающие аккаунты в соответствие с базой."""
        async with self._lock:
            settings = await self.store.load_settings()
            accounts = await self.store.load_accounts()
            self.statuses = {a["_id"]: a.get("status") for a in accounts}
            want = {}
            if settings["global_tracking"]:
                want = {a["_id"]: a for a in accounts if not a.get("paused") and a.get("session_string")
                        and a.get("api_id") and a.get("api_hash") and a.get("status") not in DEAD_STATUSES}
            for acc_id, runner in list(self.runners.items()):
                doc = want.get(acc_id)
                if doc is None or doc["session_string"] != runner.session or runner.finished:
                    await runner.stop()
                    del self.runners[acc_id]
            for acc_id, doc in want.items():
                if acc_id not in self.runners:
                    runner = AccountRunner(doc, self)
                    self.runners[acc_id] = runner
                    runner.start()

    async def mark_ok(self, runner: AccountRunner, me):
        prev = self.statuses.get(runner.id)
        self.statuses[runner.id] = "ok"
        try:
            await self.store.update_account(runner.id, {"status": "ok", "checked_at": now_utc(),
                                                        "phone_tail": (getattr(me, "phone", None) or "")[-4:],
                                                        "name": f"{me.first_name} ({me.id})"})
        except Exception as e:
            logger.error(f"Failed to save account status: {e}")
        if prev in DEAD_STATUSES:
            await self.notify(f"✅ <b>{html.escape(runner.name)}</b> снова подключён и слушает сообщения")

    async def mark_failed(self, runner: AccountRunner, status: str):
        prev = self.statuses.get(runner.id)
        self.statuses[runner.id] = status
        try:
            await self.store.update_account(runner.id, {"status": status, "checked_at": now_utc()})
        except Exception as e:
            logger.error(f"Failed to save account status: {e}")
        if status in DEAD_STATUSES and prev not in DEAD_STATUSES:
            # одно уведомление на каждое отключение
            await self.notify(f"⚠️ <b>{html.escape(runner.name)}</b> отключился: {status_text(status)}.\n"
                              f"Сообщения на этот аккаунт не отслеживаются.\n"
                              f"Перелогиньте: /accounts → {html.escape(runner.name)} → 🔄 Перелогинить")

    async def send_alert(self, text: str, meta: dict):
        """Алерт во все чаты владельца с кнопкой «↩️ Ответить»; связку алерт → аккаунт/отправитель — в базу."""
        alert_id = secrets.token_hex(5)
        markup = {"inline_keyboard": [[{"text": "↩️ Ответить", "callback_data": f"rp|{alert_id}"}]]}
        sent = {}
        for chat in self.admin_chats:
            mid = await self.bot_send(chat, text, markup)
            if mid:
                sent[chat] = mid
        if sent:
            try:
                await self.store.save_alert(alert_id, {**meta, "bot_messages": sent, "created_at": now_utc()})
            except Exception as e:
                logger.error(f"Failed to save alert link: {e}")

    def _peer_candidates(self, alert: dict):
        yield alert.get("peer_id")
        if alert.get("peer_username"):
            yield alert["peer_username"]

    async def send_reply(self, alert: dict, text: Optional[str] = None, file: Optional[bytes] = None,
                         file_name: Optional[str] = None, as_document: bool = False):
        """Ответ с аккаунта, куда пришло сообщение, его отправителю. (id сообщения, None) или (None, причина)."""
        runner = self.runners.get(alert.get("account_id"))
        if not runner or not runner.ready:
            return None, "аккаунт сейчас не подключён"
        last_error = None
        for peer in self._peer_candidates(alert):
            if not peer:
                continue
            try:
                if file is not None:
                    buf = io.BytesIO(file)
                    buf.name = file_name or ("photo.jpg" if not as_document else "file")
                    msg = await runner.client.send_file(peer, buf, caption=text or None, force_document=as_document)
                else:
                    msg = await runner.client.send_message(peer, text)
                return msg.id, None
            except ValueError as e:          # собеседник не найден в кэше сессии — пробуем по @нику
                last_error = e
                continue
            except Exception as e:
                logger.error(f"Reply failed on '{runner.name}': {type(e).__name__}: {e}")
                return None, f"Telegram отклонил отправку: {type(e).__name__}"
        return None, f"не удалось найти собеседника ({type(last_error).__name__ if last_error else 'нет ID'})"

    async def delete_reply(self, alert: dict, message_id: int):
        runner = self.runners.get(alert.get("account_id"))
        if not runner or not runner.ready:
            return "аккаунт сейчас не подключён"
        for peer in self._peer_candidates(alert):
            if not peer:
                continue
            try:
                await runner.client.delete_messages(peer, [message_id], revoke=True)
                return None
            except ValueError:
                continue
            except Exception as e:
                return f"Telegram отклонил удаление: {type(e).__name__}"
        return "не удалось найти собеседника"

    async def cleanup_alerts(self):
        if self._last_cleanup and now_utc() - self._last_cleanup < timedelta(hours=1):
            return
        self._last_cleanup = now_utc()
        try:
            await self.store.cleanup_alerts(now_utc() - ALERT_TTL)
        except Exception as e:
            logger.error(f"Failed to clean old alerts: {e}")

    def running_count(self) -> int:
        return sum(1 for r in self.runners.values() if r.ready)


# ---------------------------------------------------------------- запуск

async def tracker_loop(tracker: Tracker):
    while True:
        try:
            await tracker.reload_targets()
            await tracker.sync()
            await tracker.cleanup_alerts()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"Telegram tracker sync failed: {e}", exc_info=True)
        await asyncio.sleep(SYNC_INTERVAL_SEC)


async def run_telegram_tracker():
    logger.info("Starting Telegram Message Tracker...")
    store = TrackerStore()
    tracker = Tracker(store)
    from tracker_bot import run_tracker_bot      # здесь: tracker_bot импортирует этот модуль
    await asyncio.gather(tracker_loop(tracker), run_tracker_bot(tracker, store))


if __name__ == "__main__":
    asyncio.run(run_telegram_tracker())
