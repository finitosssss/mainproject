"""
Test script: Simulates a notification as if Mark_Bybit sent a message.
Tests the bot notification delivery chain only.
"""
import os
import asyncio
from dotenv import load_dotenv

load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '../../.env'))

import sys
sys.path.insert(0, os.path.dirname(__file__))
from utils.telegram import TelegramManager

BOT_TOKEN = os.getenv("TELEGRAM_TRACKER_BOT_TOKEN", "")
CHAT_IDS = [
    cid.strip()
    for cid in os.getenv("TELEGRAM_TRACKER_CHAT_IDS", "").split(",")
    if cid.strip().isdigit()
]

async def main():
    if not BOT_TOKEN or not CHAT_IDS:
        print("ERROR: TELEGRAM_TRACKER_BOT_TOKEN or TELEGRAM_TRACKER_CHAT_IDS not set in .env!")
        return

    # Fake alert as if Mark_Bybit sent a message to Vlad
    test_msg = (
        "🔔 *Telegram Alert* \\[TEST\\]\n\n"
        "📥 *Куда пришло:* Vlad (@vlad\\_username)\n"
        "👤 *Отправитель:* Mark Bybit (@Mark\\_Bybit)\n"
        "💬 *Сообщение:*\nПривет, это тестовое сообщение! Система работает ✅"
    )

    print(f"Sending test notification to chat IDs: {CHAT_IDS}")
    await TelegramManager.send_message(
        token=BOT_TOKEN,
        chat_ids=CHAT_IDS,
        message=test_msg,
        use_markdown=True,
        parse_mode="Markdown"
    )
    print("Test notification sent! Check your Telegram.")

if __name__ == "__main__":
    asyncio.run(main())
