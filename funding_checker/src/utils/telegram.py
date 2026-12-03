import os
import asyncio
import logging
from telegram import Bot
from telegram.error import BadRequest
from typing import Dict
import re

logger = logging.getLogger(__name__)

def escape_markdown(text):
    escape_chars = r'_*[]()~`>#+-=|{}.!'
    return re.sub(r'([{}])'.format(re.escape(escape_chars)), r'\\\1', text)

def _mask(chat_id) -> str:
    """ID чата в логах — только последние 3 цифры (значения из .env не логируем)."""
    s = str(chat_id)
    return f"…{s[-3:]}" if len(s) > 3 else "…"

class TelegramManager:
    """Manages Telegram bots and sending alerts."""
    _bots = {}

    @classmethod
    def get_bot(cls, token: str) -> Bot:
        if token not in cls._bots:
            cls._bots[token] = Bot(token=token)
        return cls._bots[token]

    @classmethod
    async def send_message(cls, token: str, chat_ids: list, message: str, use_markdown=True, parse_mode=None):
        if not token:
            logger.warning("Telegram token is missing. Alert not sent.")
            return

        bot = cls.get_bot(token)
        if use_markdown and not parse_mode:
            message = escape_markdown(message)

        for chat_id in chat_ids:
            if not chat_id: continue
            try:
                await bot.send_message(chat_id=chat_id.strip(), text=message, parse_mode=parse_mode)
                logger.info(f"Telegram alert sent to {chat_id}")
            except Exception as e:
                logger.error(f"Failed to send Telegram alert to {chat_id}: {e}")

    @classmethod
    async def send_html(cls, token: str, chat_ids: list, text: str, silent: bool = False) -> Dict[str, int]:
        """Отправляет HTML-сообщение. Возвращает {chat_id: message_id} только для чатов,
        куда сообщение реально доставлено — по пустому результату видно, что не дошло."""
        delivered: Dict[str, int] = {}
        if not token:
            logger.warning("Telegram token is missing. Alert not sent.")
            return delivered
        bot = cls.get_bot(token)
        for chat_id in chat_ids:
            chat_id = str(chat_id).strip() if chat_id else ""
            if not chat_id:
                continue
            try:
                msg = await bot.send_message(chat_id=chat_id, text=text, parse_mode="HTML",
                                             disable_notification=silent)
                delivered[chat_id] = msg.message_id
            except Exception as e:
                logger.error(f"Failed to send Telegram message to {_mask(chat_id)}: {e}")
        return delivered

    @classmethod
    async def edit_html(cls, token: str, chat_id: str, message_id: int, text: str) -> str:
        """Редактирует сообщение. Возвращает "ok", "gone" (сообщение удалено/недоступно) или "fail"."""
        if not token:
            return "fail"
        try:
            await cls.get_bot(token).edit_message_text(chat_id=chat_id, message_id=message_id,
                                                       text=text, parse_mode="HTML")
            return "ok"
        except BadRequest as e:
            err = str(e).lower()
            if "not modified" in err:
                return "ok"
            if "not found" in err or "can't be edited" in err:
                return "gone"
            logger.error(f"Failed to edit Telegram message {message_id} in {_mask(chat_id)}: {e}")
            return "fail"
        except Exception as e:
            logger.error(f"Failed to edit Telegram message {message_id} in {_mask(chat_id)}: {e}")
            return "fail"
