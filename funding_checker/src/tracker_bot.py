"""Команды бота telegram_tracker: аккаунты (вход по номеру → код → 2FA прямо в боте) и цели — кнопками.

Ответ на алерт: «↩️ Ответить» под алертом или «Ответить» (свайп) на сам алерт → текст, фото или файл уходит
обычным новым сообщением с аккаунта, куда пришло сообщение, его отправителю; под подтверждением — «🗑 Удалить».
Управлять может только владелец (TELEGRAM_TRACKER_CHAT_IDS). Код входа нужно вводить с пробелами
(«1 2 3 4 5»): Telegram блокирует вход, если код отправлен в Telegram-чат как есть. Сообщение с паролем 2FA
бот сразу удаляет. Новые/перелогиненные аккаунты начинают слушаться без деплоя.
"""
import re
import html
import time
import logging
from collections import Counter
from typing import Callable, Dict, Optional, Set, Tuple

from telethon import TelegramClient, errors, functions
from telethon.sessions import StringSession

from utils.telegram import _mask
from utils.tg_bot import BotApi, kb, rows, force_reply
from telegram_tracker import BOT_TOKEN, ADMIN_CHAT_IDS, DEAD_STATUSES, status_text

logger = logging.getLogger("tracker_bot")

LOGIN_TTL_SEC = 600
AWAIT_SEC = 600
USERNAME_RE = re.compile(r"[A-Za-z0-9_]{4,32}")
CANCEL = ("✖ Отмена", "x")
STALE = "Кнопка устарела — откройте список заново: /accounts или /targets"
MAX_FILE_BYTES = 20 * 1024 * 1024          # лимит скачивания файлов через Bot API

CMD_ALIASES = {
    "accounts": "accounts", "аккаунты": "accounts",
    "add_account": "add_account", "addaccount": "add_account",
    "targets": "targets", "цели": "targets",
    "add_target": "add_target", "addtarget": "add_target",
    "status": "status", "статус": "status",
    "cancel": "cancel", "отмена": "cancel",
    "help": "help", "start": "help", "помощь": "help",
}
BOT_COMMANDS = [
    {"command": "accounts", "description": "Аккаунты: статус, перелогин, пауза, удаление"},
    {"command": "add_account", "description": "Подключить аккаунт по номеру телефона"},
    {"command": "targets", "description": "От кого ловим сообщения"},
    {"command": "add_target", "description": "Добавить отправителя по @нику"},
    {"command": "status", "description": "Сводка: сколько аккаунтов работает"},
    {"command": "cancel", "description": "Отменить текущий ввод"},
    {"command": "help", "description": "Справка"},
]
USAGE = (
    "<b>Команды</b>\n"
    "/accounts — аккаунты, где слушаем: статус, 🔄 перелогин, ⏸ пауза, 🗑 удаление\n"
    "/add_account — подключить аккаунт: номер → код из Telegram → пароль 2FA\n"
    "/targets — от кого ловим сообщения\n"
    "/add_target — добавить отправителя по @нику\n"
    "/status — сводка\n"
    "/cancel — отменить ввод\n\n"
    "Если аккаунт отключится, бот сам напишет «перелогиньте»."
)

Screen = Tuple[str, Optional[dict]]


def default_login_factory(api_id, api_hash):
    return TelegramClient(StringSession(), int(api_id), api_hash)


def short_name(name: str) -> str:
    return (name or "").split(" (")[0][:24] or "?"


class TrackerBot:
    def __init__(self, api, store, tracker, admins: Set[str], login_factory: Callable = default_login_factory,
                 clock: Callable[[], float] = time.time):
        self.api = api
        self.store = store
        self.tracker = tracker
        self.admins = {str(a) for a in admins}
        self.login_factory = login_factory
        self.clock = clock
        self.logins: Dict[str, dict] = {}        # чат → состояние входа
        self.awaiting: Dict[str, tuple] = {}     # чат → (что ждём, параметры, время)

    # ---------- вход в аккаунт
    async def shared_api(self) -> Optional[tuple]:
        """Приложение (api_id, api_hash), которым уже пользуется больше всего аккаунтов."""
        pairs = [(a.get("api_id"), a.get("api_hash")) for a in await self.store.load_accounts()
                 if a.get("api_id") and a.get("api_hash")]
        return Counter(pairs).most_common(1)[0][0] if pairs else None

    async def drop_login(self, chat_id: str):
        state = self.logins.pop(chat_id, None)
        if state and state.get("client"):
            try:
                await state["client"].disconnect()
            except Exception:
                pass

    async def start_login(self, chat_id: str, relogin: Optional[dict] = None) -> Screen:
        await self.drop_login(chat_id)
        self.awaiting.pop(chat_id, None)
        self.logins[chat_id] = {"step": "phone", "relogin": relogin["_id"] if relogin else None, "ts": self.clock()}
        if relogin:
            tail = f" (номер …{relogin['phone_tail']})" if relogin.get("phone_tail") else ""
            return (f"🔄 Перелогин <b>{html.escape(relogin.get('name', ''))}</b>{tail}.\nПришлите номер телефона этого аккаунта:",
                    force_reply("+380…"))
        return "➕ Номер телефона аккаунта (например <code>+380631234567</code>):", force_reply("+380…")

    async def login_phone(self, chat_id: str, text: str) -> Screen:
        digits = re.sub(r"\D", "", text)
        if not 9 <= len(digits) <= 15:
            return "Не похоже на номер. Пример: <code>+380631234567</code>", force_reply("+380…")
        api = await self.shared_api()
        if not api:
            await self.drop_login(chat_id)
            return "В базе нет ни одного приложения (api_id/api_hash) — подключите первый аккаунт через setup_accounts.py", None
        phone = "+" + digits
        client = self.login_factory(*api)
        try:
            await client.connect()
            sent = await client.send_code_request(phone)
        except Exception as e:
            try:
                await client.disconnect()
            except Exception:
                pass
            await self.drop_login(chat_id)
            if isinstance(e, getattr(errors, "PhoneNumberInvalidError", ())):
                return "Telegram не принимает этот номер. Проверьте и начните заново: /add_account", None
            if isinstance(e, getattr(errors, "FloodWaitError", ())):
                return f"Telegram просит подождать {getattr(e, 'seconds', '?')} с перед новым запросом кода.", None
            return f"Не удалось запросить код: {html.escape(type(e).__name__)}. Попробуйте ещё раз: /add_account", None
        state = self.logins[chat_id]
        state.update(step="code", client=client, phone=phone, hash=sent.phone_code_hash, api=api, ts=self.clock())
        return ("📨 Код отправлен в Telegram на этот номер (сообщением от Telegram, не по SMS).\n"
                "Введите его <b>с пробелами между цифрами</b>, например <code>1 2 3 4 5</code> — иначе Telegram "
                "заблокирует вход.", force_reply("1 2 3 4 5"))

    async def login_code(self, chat_id: str, text: str, message_id: Optional[int]) -> Screen:
        state = self.logins[chat_id]
        code = re.sub(r"\D", "", text)
        if not 4 <= len(code) <= 8:
            return "Код — это 5 цифр. Введите с пробелами: <code>1 2 3 4 5</code>", force_reply("1 2 3 4 5")
        await self.delete_message(chat_id, message_id)
        try:
            await state["client"].sign_in(state["phone"], code, phone_code_hash=state["hash"])
        except errors.SessionPasswordNeededError:
            state.update(step="password", ts=self.clock())
            return ("🔐 На аккаунте включён облачный пароль (2FA). Пришлите его — сообщение с паролем я сразу удалю из чата.",
                    force_reply("пароль"))
        except errors.PhoneCodeInvalidError:
            return "Неверный код. Проверьте и введите ещё раз (с пробелами):", force_reply("1 2 3 4 5")
        except errors.PhoneCodeExpiredError:
            await self.drop_login(chat_id)
            return "Код истёк. Начните заново: /add_account", None
        return await self.finish_login(chat_id)

    async def login_password(self, chat_id: str, text: str, message_id: Optional[int]) -> Screen:
        state = self.logins[chat_id]
        deleted = await self.delete_message(chat_id, message_id)
        note = "" if deleted else "\n⚠️ Не удалось удалить сообщение с паролем — удалите его вручную."
        try:
            await state["client"].sign_in(password=text.strip())
        except errors.PasswordHashInvalidError:
            hint = ""
            try:
                pwd = await state["client"](functions.account.GetPasswordRequest())
                if pwd.hint:
                    hint = f"\nПодсказка к паролю: «{html.escape(pwd.hint)}»"
            except Exception:
                pass
            return (f"Неверный пароль.{hint}\nПопробуйте ещё раз или /cancel{note}", force_reply("пароль"))
        screen = await self.finish_login(chat_id)
        return screen[0] + note, screen[1]

    async def finish_login(self, chat_id: str) -> Screen:
        state = self.logins[chat_id]
        client = state["client"]
        try:
            me = await client.get_me()
            session = client.session.save()
        finally:
            await self.drop_login(chat_id)
        existing = await self.store.get_account(me.id)
        name = f"{me.first_name} ({me.id})"
        await self.store.upsert_account(me.id, {
            "name": name, "api_id": state["api"][0], "api_hash": state["api"][1], "session_string": session,
            "telegram_id": me.id, "status": "new", "paused": bool(existing and existing.get("paused")),
            "phone_tail": (me.phone or "")[-4:]})
        await self.tracker.sync()
        lines = [f"✅ <b>{html.escape(name)}</b> подключён" + (" — сессия обновлена" if existing else "")]
        if state.get("relogin") and state["relogin"] != me.id:
            lines.append("⚠️ Это другой аккаунт, не тот, который вы перелогинивали — он сохранён отдельно.")
        if existing and existing.get("paused"):
            lines.append("⏸ Аккаунт на паузе — включите в /accounts")
        else:
            lines.append("Начнёт слушать сообщения в течение минуты.")
        return "\n".join(lines), None

    async def delete_message(self, chat_id: str, message_id: Optional[int]) -> bool:
        if not message_id:
            return False
        try:
            await self.api.call("deleteMessage", chat_id=chat_id, message_id=message_id)
            return True
        except Exception as e:
            logger.warning(f"Tracker bot: не удалось удалить сообщение: {self.api.clean(e) if hasattr(self.api, 'clean') else e}")
            return False

    # ---------- ответ на алерт
    async def do_reply(self, alert: dict, msg: dict) -> Screen:
        who = f"<b>{html.escape(alert.get('account_name', '?'))}</b> → <b>{html.escape(alert.get('label', '?'))}</b>"
        photo, doc = msg.get("photo"), msg.get("document")
        if photo or doc:
            f = doc or photo[-1]
            if (f.get("file_size") or 0) > MAX_FILE_BYTES:
                return "⚠️ Файл больше 20 МБ — бот не может его переслать. Отправьте из самого аккаунта.", None
            try:
                data = await self.api.download(f["file_id"])
            except Exception as e:
                return f"⚠️ Не удалось получить файл: {html.escape(str(e))}", None
            mid, err = await self.tracker.send_reply(alert, text=msg.get("caption"), file=data,
                                                     file_name=(doc or {}).get("file_name") or "photo.jpg",
                                                     as_document=bool(doc))
        elif msg.get("text"):
            mid, err = await self.tracker.send_reply(alert, text=msg["text"])
        else:
            return "Ответить можно текстом, фото или файлом.", None
        if err:
            return f"⚠️ Не отправлено ({who}): {html.escape(err)}", None
        return f"✅ Отправлено от {who}", kb([[("🗑 Удалить отправленное", f"rx|{alert['_id']}|{mid}")]])

    # ---------- экраны аккаунтов
    async def screen_accounts(self) -> Screen:
        accounts = sorted(await self.store.load_accounts(), key=lambda a: a.get("name", "").lower())
        if not accounts:
            return "Аккаунтов нет. Подключите: /add_account", None
        settings = await self.store.load_settings()
        lines, buttons = [], []
        for a in accounts:
            icon = "⏸" if a.get("paused") else ("✅" if a.get("status") == "ok" else "⛔" if a.get("status") in DEAD_STATUSES else "⏳")
            tail = f" · …{a['phone_tail']}" if a.get("phone_tail") else ""
            lines.append(f"{icon} {html.escape(a.get('name', '?'))}{tail}")
            buttons.append((f"{icon} {short_name(a.get('name'))}", f"am|{a['_id']}"))
        ok = sum(a.get("status") == "ok" and not a.get("paused") for a in accounts)
        dead = sum(a.get("status") in DEAD_STATUSES for a in accounts)
        head = f"👥 <b>Аккаунты</b>: {len(accounts)} · ✅ {ok} · ⛔ {dead}"
        if not settings["global_tracking"]:
            head += "\n⛔️ Отслеживание выключено"
        return (head + "\n\n" + "\n".join(lines) + "\n\n<i>Нажмите на аккаунт: перелогин, пауза, удаление.</i>",
                kb(rows(buttons, 2) + [[("➕ Подключить аккаунт", "AA")]]))

    async def screen_account(self, acc_id: int) -> Screen:
        a = await self.store.get_account(acc_id)
        back = [("← К списку", "AL")]
        if not a:
            return "Аккаунта нет в списке", kb([back])
        checked = a["checked_at"].strftime("%d.%m %H:%M UTC") if a.get("checked_at") else "—"
        text = (f"<b>{html.escape(a.get('name', '?'))}</b>\n"
                f"Статус: {'⏸ на паузе' if a.get('paused') else status_text(a.get('status'))}\n"
                f"Номер: …{a.get('phone_tail') or '?'} · проверен: {checked}")
        return text, kb([[("🔄 Перелогинить", f"rl|{acc_id}"), ("▶️ Включить" if a.get("paused") else "⏸ Пауза", f"ap|{acc_id}"),
                          ("🗑 Удалить", f"ad|{acc_id}")], back])

    # ---------- экраны целей
    async def screen_targets(self) -> Screen:
        targets = sorted(await self.store.load_targets(), key=lambda t: t.get("name_label", "").lower())
        if not targets:
            return "Целей нет. Добавьте: /add_target", kb([[("➕ Добавить отправителя", "TA")]])
        lines = [f"{'⏸' if t.get('paused') else '✅'} {html.escape(t.get('name_label') or '')} — @{html.escape(t.get('username') or '')}"
                 for t in targets]
        buttons = [(f"{'⏸ ' if t.get('paused') else ''}{t.get('name_label') or t['_id']}", f"tm|{t['_id']}") for t in targets]
        return ("🎯 <b>От кого ловим сообщения</b>\n\n" + "\n".join(lines) + "\n\n<i>Нажмите на отправителя: подпись, пауза, удаление.</i>",
                kb(rows(buttons, 2) + [[("➕ Добавить отправителя", "TA")]]))

    async def screen_target(self, key: str) -> Screen:
        t = await self.store.get_target(key)
        back = [("← К списку", "TL")]
        if not t:
            return "Такого отправителя нет", kb([back])
        text = (f"<b>{html.escape(t.get('name_label') or '')}</b> — @{html.escape(t.get('username') or '')}\n"
                f"ID: {t.get('telegram_id') or 'ещё не найден'} · {'⏸ на паузе' if t.get('paused') else '✅ отслеживается'}")
        return text, kb([[("✏️ Подпись", f"tl|{key}"), ("▶️ Включить" if t.get("paused") else "⏸ Пауза", f"tp|{key}"),
                          ("🗑 Удалить", f"td|{key}")], back])

    async def screen_status(self) -> Screen:
        accounts = await self.store.load_accounts()
        targets = await self.store.load_targets()
        settings = await self.store.load_settings()
        ok = [a for a in accounts if a.get("status") == "ok" and not a.get("paused")]
        dead = [a for a in accounts if a.get("status") in DEAD_STATUSES]
        paused = [a for a in accounts if a.get("paused")]
        other = [a for a in accounts if a not in ok and a not in dead and a not in paused]
        lines = [f"📊 <b>Telegram tracker</b>{'' if settings['global_tracking'] else ' — ⛔️ выключен'}",
                 f"✅ Работают: {len(ok)} из {len(accounts)}",
                 f"🎯 Отправителей: {sum(not t.get('paused') for t in targets)} активных из {len(targets)}"]
        if dead:
            lines.append("⛔ Отключены (нужен перелогин): " + ", ".join(html.escape(short_name(a.get('name'))) for a in dead))
        if paused:
            lines.append("⏸ На паузе: " + ", ".join(html.escape(short_name(a.get('name'))) for a in paused))
        if other:
            lines.append("⏳ Подключаются / с ошибкой: " + ", ".join(
                f"{html.escape(short_name(a.get('name')))} ({html.escape(str(a.get('status') or '—'))})" for a in other))
        return "\n".join(lines), None

    # ---------- команды и ввод
    async def handle_text(self, text: str, chat_id: str, message_id: Optional[int]) -> list:
        parts = text.strip().split()
        if not parts:
            return []
        word = parts[0].lstrip("/").split("@")[0].lower() if parts[0].startswith("/") else ""
        cmd = CMD_ALIASES.get(word) if word else None

        login = self.logins.get(chat_id)
        if login and self.clock() - login["ts"] > LOGIN_TTL_SEC:
            await self.drop_login(chat_id)
            login = None
        if login and cmd is None and not text.startswith("/"):
            step = login["step"]
            if step == "phone":
                return [await self.login_phone(chat_id, text)]
            if step == "code":
                return [await self.login_code(chat_id, text, message_id)]
            return [await self.login_password(chat_id, text, message_id)]

        waiting = self.awaiting.pop(chat_id, None)
        if waiting and cmd is None and not text.startswith("/") and self.clock() - waiting[-1] < AWAIT_SEC:
            return [await self.handle_input(waiting, text, chat_id)]

        if cmd and cmd != "cancel" and login:
            await self.drop_login(chat_id)
        if cmd == "cancel":
            had = bool(login or waiting)
            await self.drop_login(chat_id)
            return [("Отменено" if had else "Нечего отменять", None)]
        if cmd == "accounts":
            return [await self.screen_accounts()]
        if cmd == "add_account":
            return [await self.start_login(chat_id)]
        if cmd == "targets":
            return [await self.screen_targets()]
        if cmd == "add_target":
            return [self.ask_target(chat_id)]
        if cmd == "status":
            return [await self.screen_status()]
        return [(USAGE, None)]

    def ask_target(self, chat_id: str) -> Screen:
        self.awaiting[chat_id] = ("target_user", self.clock())
        return "🎯 @ник отправителя, от которого ловить сообщения (например <code>@Mark_Bybit</code>):", force_reply("@username")

    async def handle_input(self, waiting: tuple, text: str, chat_id: str) -> Screen:
        kind = waiting[0]
        if kind == "target_user":
            username = text.strip().lstrip("@").split("/")[-1]
            if not USERNAME_RE.fullmatch(username):
                self.awaiting[chat_id] = waiting[:-1] + (self.clock(),)
                return "Не похоже на @ник (латиница, цифры, _ ; 4–32 символа). Пришлите ещё раз:", force_reply("@username")
            key = username.lower()
            if await self.store.get_target(key):
                return f"@{html.escape(username)} уже в списке — /targets", None
            found = await self.tracker.resolve(username)
            self.awaiting[chat_id] = ("target_label", username, found[0] if found else None, self.clock())
            who = f"Нашёл: <b>{html.escape(found[1])}</b> (ID {found[0]})." if found else \
                "⚠️ Пока не нашёл этот ник через аккаунты — ID подставится сам, когда он напишет."
            return f"{who}\nКак подписывать его в алертах? (например <code>Mark Bybit</code>)", force_reply(found[1] if found else username)
        if kind == "target_label":
            username, tid = waiting[1], waiting[2]
            label = text.strip()[:64] or username
            await self.store.upsert_target(username.lower(), {"username": username, "name_label": label,
                                                              "telegram_id": tid, "paused": False})
            await self.tracker.reload_targets()
            return f"✅ Добавлен <b>{html.escape(label)}</b> (@{html.escape(username)}) — алерты от него пойдут сразу.", None
        if kind == "label_edit":
            key = waiting[1]
            label = text.strip()[:64]
            if not label:
                return "Подпись не может быть пустой", None
            await self.store.update_target(key, {"name_label": label})
            await self.tracker.reload_targets()
            return await self.screen_target(key)
        return STALE, None

    # ---------- кнопки
    async def handle_callback(self, data: str, chat_id: str) -> Optional[Screen]:
        parts = data.split("|")
        kind, arg = parts[0], (parts[1] if len(parts) > 1 else "")
        if kind == "x":
            await self.drop_login(chat_id)
            return "Отменено", None
        if kind == "rp":
            alert = await self.store.get_alert(arg)
            if not alert:
                await self.api.reply(chat_id, "Этот алерт старше 7 дней — ответить из бота уже нельзя, только из самого аккаунта.")
                return None
            self.awaiting[chat_id] = ("reply", arg, self.clock())
            await self.api.reply(chat_id, f"↩️ Ответ <b>{html.escape(alert.get('label', '?'))}</b> от аккаунта "
                                          f"<b>{html.escape(alert.get('account_name', '?'))}</b> — напишите текст или пришлите фото/файл:",
                                 force_reply("Ваш ответ"))
            return None
        if kind == "rx" and len(parts) == 3 and parts[2].isdigit():
            alert = await self.store.get_alert(arg)
            if not alert:
                return "Алерт устарел — удалить можно только из самого аккаунта", None
            err = await self.tracker.delete_reply(alert, int(parts[2]))
            if err:
                return f"⚠️ Не удалось удалить: {html.escape(err)}", kb([[("🗑 Удалить отправленное", data)]])
            return f"🗑 Ответ удалён у <b>{html.escape(alert.get('label', '?'))}</b>", None
        if kind == "AL":
            return await self.screen_accounts()
        if kind == "TL":
            return await self.screen_targets()
        if kind == "AA":
            await self.api.reply(chat_id, *(await self.start_login(chat_id)))
            return None
        if kind == "TA":
            await self.api.reply(chat_id, *self.ask_target(chat_id))
            return None
        if kind in ("am", "rl", "ap", "ad", "aD"):
            if not arg.lstrip("-").isdigit():
                return STALE, None
            acc_id = int(arg)
            acc = await self.store.get_account(acc_id)
            if not acc:
                return "Аккаунта нет в списке", kb([[("← К списку", "AL")]])
            if kind == "am":
                return await self.screen_account(acc_id)
            if kind == "rl":
                await self.api.reply(chat_id, *(await self.start_login(chat_id, relogin=acc)))
                return None
            if kind == "ap":
                await self.store.update_account(acc_id, {"paused": not acc.get("paused")})
                await self.tracker.sync()
                return await self.screen_account(acc_id)
            if kind == "ad":
                return (f"🗑 Удалить аккаунт <b>{html.escape(acc.get('name', ''))}</b>? Сообщения на него перестанут отслеживаться.",
                        kb([[("🗑 Да, удалить", f"aD|{acc_id}"), ("← Назад", f"am|{acc_id}")]]))
            await self.store.delete_account(acc_id)
            await self.tracker.sync()
            return f"🗑 {html.escape(acc.get('name', ''))} удалён", kb([[("← К списку", "AL")]])
        if kind in ("tm", "tl", "tp", "td", "tD"):
            target = await self.store.get_target(arg)
            if not target:
                return "Такого отправителя нет", kb([[("← К списку", "TL")]])
            if kind == "tm":
                return await self.screen_target(arg)
            if kind == "tl":
                self.awaiting[chat_id] = ("label_edit", arg, self.clock())
                await self.api.reply(chat_id, f"✏️ Новая подпись для @{html.escape(target.get('username') or '')}:",
                                     force_reply(target.get("name_label") or ""))
                return None
            if kind == "tp":
                await self.store.update_target(arg, {"paused": not target.get("paused")})
                await self.tracker.reload_targets()
                return await self.screen_target(arg)
            if kind == "td":
                return (f"🗑 Перестать ловить сообщения от <b>{html.escape(target.get('name_label') or '')}</b>?",
                        kb([[("🗑 Да, удалить", f"tD|{arg}"), ("← Назад", f"tm|{arg}")]]))
            await self.store.delete_target(arg)
            await self.tracker.reload_targets()
            return f"🗑 {html.escape(target.get('name_label') or '')} удалён", kb([[("← К списку", "TL")]])
        return STALE, None

    async def process_update(self, update: dict, started_at: float):
        cb = update.get("callback_query")
        msg = (cb or {}).get("message") or update.get("message") or {}
        sender = str(((cb or update.get("message") or {}).get("from") or {}).get("id", ""))
        chat_id = str((msg.get("chat") or {}).get("id", ""))
        if sender not in self.admins:
            if cb:
                await self.api.answer(cb["id"], "Нет доступа")
            elif (msg.get("text") or "").startswith("/"):
                logger.warning(f"Tracker bot: команда от чужого пользователя {_mask(sender)} — игнорирую")
            return
        if cb:
            await self.api.answer(cb["id"])
            try:
                screen = await self.handle_callback(cb.get("data") or "", chat_id)
            except Exception as e:
                logger.exception(f"Tracker bot: ошибка кнопки: {e}")
                screen = ("⚠️ Ошибка, попробуйте ещё раз", None)
            if screen:
                await self.api.edit(chat_id, msg.get("message_id"), *screen)
            return
        text = msg.get("text") or ""
        if msg.get("date", 0) < started_at - 60:
            return
        try:
            # ответ на алерт: свайп «Ответить» на сам алерт или после кнопки «↩️ Ответить»
            alert = None
            reply_to = (msg.get("reply_to_message") or {}).get("message_id")
            if reply_to:
                alert = await self.store.find_alert_by_message(chat_id, reply_to)
            waiting = self.awaiting.get(chat_id)
            if not alert and waiting and waiting[0] == "reply" and not text.startswith("/") \
                    and self.clock() - waiting[-1] < AWAIT_SEC:
                self.awaiting.pop(chat_id, None)
                alert = await self.store.get_alert(waiting[1])
            if alert:
                self.awaiting.pop(chat_id, None)
                replies = [await self.do_reply(alert, msg)]
            elif not text:
                return
            else:
                replies = await self.handle_text(text, chat_id, msg.get("message_id"))
        except Exception as e:
            logger.exception(f"Tracker bot: ошибка: {e}")
            await self.drop_login(chat_id)
            replies = [("⚠️ Ошибка, попробуйте ещё раз", None)]
        for reply_text, markup in replies:
            await self.api.reply(chat_id, reply_text, markup)


async def run_tracker_bot(tracker, store):
    if not BOT_TOKEN or not ADMIN_CHAT_IDS:
        logger.error("Tracker bot: TELEGRAM_TRACKER_BOT_TOKEN или TELEGRAM_TRACKER_CHAT_IDS не заданы — команды выключены")
        return
    api = BotApi(BOT_TOKEN, "Tracker bot")
    bot = TrackerBot(api, store, tracker, {str(c) for c in ADMIN_CHAT_IDS})
    await api.set_commands(BOT_COMMANDS)
    started_at = time.time()
    logger.info("Tracker bot: команды запущены")
    await api.poll(lambda u: bot.process_update(u, started_at))
