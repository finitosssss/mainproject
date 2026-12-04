"""Bot API для ботов с командами и inline-кнопками (earn_tracker, funding_monitor).

Команды принимаются через getUpdates (long polling), поэтому один токен нельзя опрашивать из двух мест
одновременно — Telegram ответит 409. Отправка алертов без кнопок — через utils.telegram.TelegramManager.
"""
import asyncio
import logging
from typing import Awaitable, Callable, List, Optional, Tuple

from utils.http import SessionManager
from utils.telegram import _mask

logger = logging.getLogger(__name__)

Button = Tuple[str, str]          # (текст, callback_data)


def kb(rows: List[List[Button]]) -> dict:
    return {"inline_keyboard": [[{"text": t, "callback_data": d} for t, d in row] for row in rows]}


def rows(buttons: List[Button], per_row: int) -> List[List[Button]]:
    return [buttons[i:i + per_row] for i in range(0, len(buttons), per_row)]


def force_reply(placeholder: str) -> dict:
    return {"force_reply": True, "input_field_placeholder": placeholder}


class BotApi:
    def __init__(self, token: str, name: str):
        self.token = token
        self.name = name

    def clean(self, e) -> str:
        """Текст ошибки без токена бота (aiohttp кладёт URL с токеном в сообщения об ошибках)."""
        return str(e).replace(self.token, "***") if self.token else str(e)

    async def call(self, method: str, **params):
        session = await SessionManager.get_session()
        async with session.post(f"https://api.telegram.org/bot{self.token}/{method}", json=params) as resp:
            data = await resp.json(content_type=None)
        if not data.get("ok"):
            raise RuntimeError(f"{method}: {data.get('error_code')} {data.get('description')}")
        return data["result"]

    async def reply(self, chat_id: str, text: str, markup: Optional[dict] = None) -> bool:
        params = {"chat_id": chat_id, "text": text, "parse_mode": "HTML", "disable_web_page_preview": True}
        if markup:
            params["reply_markup"] = markup
        try:
            await self.call("sendMessage", **params)
            return True
        except Exception as e:
            logger.error(f"{self.name}: не удалось ответить в {_mask(chat_id)}: {self.clean(e)}")
            return False

    async def edit(self, chat_id: str, message_id: int, text: str, markup: Optional[dict] = None) -> bool:
        params = {"chat_id": chat_id, "message_id": message_id, "text": text, "parse_mode": "HTML",
                  "disable_web_page_preview": True}
        if markup:
            params["reply_markup"] = markup
        try:
            await self.call("editMessageText", **params)
            return True
        except Exception as e:
            if "not modified" in str(e):
                return True
            logger.error(f"{self.name}: не удалось обновить сообщение в {_mask(chat_id)}: {self.clean(e)}")
            return False

    async def answer(self, callback_id: str, text: Optional[str] = None):
        try:
            await self.call("answerCallbackQuery", callback_query_id=callback_id, **({"text": text} if text else {}))
        except Exception as e:
            logger.warning(f"{self.name}: answerCallbackQuery: {self.clean(e)}")

    async def download(self, file_id: str) -> bytes:
        """Скачать файл, присланный боту (лимит Bot API — 20 МБ)."""
        info = await self.call("getFile", file_id=file_id)
        session = await SessionManager.get_session()
        try:
            async with session.get(f"https://api.telegram.org/file/bot{self.token}/{info['file_path']}") as resp:
                if resp.status != 200:
                    raise RuntimeError(f"download HTTP {resp.status}")
                return await resp.read()
        except Exception as e:
            raise RuntimeError(self.clean(e)) from None

    async def set_commands(self, commands: List[dict]):
        try:
            await self.call("setMyCommands", commands=commands)
        except Exception as e:
            logger.warning(f"{self.name}: не удалось задать меню команд: {self.clean(e)}")

    async def get_updates(self, offset: Optional[int]) -> list:
        params = {"timeout": 25, "allowed_updates": ["message", "callback_query"]}   # < 30 с — таймаут aiohttp-сессии
        if offset is not None:
            params["offset"] = offset
        return await self.call("getUpdates", **params)

    async def poll(self, on_update: Callable[[dict], Awaitable[None]],
                   pause: Callable[[float], Awaitable] = asyncio.sleep):
        offset = None
        while True:
            try:
                updates = await self.get_updates(offset)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.warning(f"{self.name}: getUpdates: {self.clean(e)}")
                await pause(10)
                continue
            for update in updates:
                offset = update["update_id"] + 1
                try:
                    await on_update(update)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.exception(f"{self.name}: ошибка обработки обновления: {e}")
