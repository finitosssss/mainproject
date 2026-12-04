"""CLI (запасной способ): добавить или переавторизовать Telegram-аккаунт для telegram_tracker.
Основной способ — команды бота трекера: /add_account, /accounts → 🔄 Перелогинить.

Запуск из funding_checker/:  .venv/bin/python src/setup_accounts.py

Новый аккаунт добавляется по номеру телефона: телефон → код из Telegram → пароль 2FA (если включена).
api_id/api_hash берутся из приложения, которое уже используют другие аккаунты (самое частое в базе) —
Telegram разрешает одному приложению много аккаунтов. Телефон в базу не сохраняется, пароль 2FA не отображается.
Аккаунты — коллекция tracker_accounts (_id = Telegram ID), цели — tracker_targets.
Трекер подхватывает новый аккаунт сам в течение минуты, деплой не нужен.
"""
import os
import re
import asyncio
from collections import Counter
from getpass import getpass

from pymongo import MongoClient
from dotenv import load_dotenv
from telethon import TelegramClient  # type: ignore
from telethon.sessions import StringSession  # type: ignore

load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '../../.env'))

MONGO_URI = os.getenv("MONGO_URI")
DB_NAME = "tg_message_tracker"
ACCOUNTS_COLLECTION = "tracker_accounts"
TARGETS_COLLECTION = "tracker_targets"


def get_db():
    if not MONGO_URI:
        raise ValueError("MONGO_URI not found in .env file!")
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000, socketTimeoutMS=10000)
    return client, client[DB_NAME]


def load_config() -> dict:
    client, db = get_db()
    try:
        return {"accounts": sorted(db[ACCOUNTS_COLLECTION].find({}), key=lambda a: str(a.get("name", "")).lower()),
                "targets": list(db[TARGETS_COLLECTION].find({}))}
    finally:
        client.close()


def save_account(index: int, account: dict, is_new: bool):
    """Сохранить один аккаунт по его Telegram ID (_id). Остальные аккаунты и цели не трогаем."""
    fields = {k: v for k, v in account.items() if k != "_id"}
    fields["status"] = "new"            # трекер сам проверит и переведёт в ok
    client, db = get_db()
    try:
        db[ACCOUNTS_COLLECTION].update_one({"_id": int(account["telegram_id"])}, {"$set": fields}, upsert=True)
    finally:
        client.close()


def account_user_id(acc: dict):
    """ID пользователя Telegram: _id, поле telegram_id или число в скобках в имени «Имя (123)»."""
    if isinstance(acc.get("_id"), int):
        return acc["_id"]
    if acc.get("telegram_id"):
        return int(acc["telegram_id"])
    m = re.search(r"\((\d+)\)\s*$", acc.get("name", ""))
    return int(m.group(1)) if m else None


def show_config(config: dict):
    print("\nБот и чаты для алертов: из .env (TELEGRAM_TRACKER_BOT_TOKEN, TELEGRAM_TRACKER_CHAT_IDS)")
    print("\nЦели (от кого ловим сообщения):")
    for i, t in enumerate(config.get("targets", []), 1):
        status = "✗" if t.get("paused") else "✓"
        print(f"  [{status}] {i}. @{t.get('username')} — {t.get('name_label')}")
    print("\nАккаунты (где слушаем):")
    seen = {}
    for i, acc in enumerate(config.get("accounts", []), 1):
        auth = "✓ авторизован" if acc.get("session_string") else "✗ НЕ авторизован"
        active = "на паузе" if acc.get("paused") else "активен"
        uid = account_user_id(acc)
        dup = f"  ⚠️ дубль позиции {seen[uid]}" if uid and uid in seen else ""
        if uid and uid not in seen:
            seen[uid] = i
        tail = f" | номер …{acc['phone_tail']}" if acc.get("phone_tail") else ""
        status = f" | проверка при старте: {acc['status']}" if acc.get("status") else ""
        print(f"  {i}. {acc.get('name')} | {active} | {auth}{tail}{status}{dup}")


def shared_api(config: dict):
    """Самая частая пара (api_id, api_hash) среди аккаунтов — ею авторизуются новые аккаунты."""
    pairs = [(a.get("api_id"), a.get("api_hash")) for a in config.get("accounts", []) if a.get("api_id") and a.get("api_hash")]
    return Counter(pairs).most_common(1)[0][0] if pairs else None


def ask_api_credentials(acc: dict):
    """Только если в базе ещё нет ни одного приложения: api_id / api_hash с https://my.telegram.org."""
    print("В базе нет ни одного аккаунта с api_id/api_hash — нужно один раз создать приложение на "
          "https://my.telegram.org → API development tools.")
    while True:
        raw = input("api_id: ").strip()
        if raw.isdigit():
            acc["api_id"] = int(raw)
            break
        print("api_id — это число. Попробуйте ещё раз.")
    while True:
        raw = getpass("api_hash (32 символа, ввод не отображается): ").strip()
        if re.fullmatch(r"[0-9a-fA-F]{32}", raw):
            acc["api_hash"] = raw.lower()
            break
        print("api_hash — 32 символа 0-9/a-f. Попробуйте ещё раз.")


async def login(acc: dict) -> bool:
    """Логин в Telegram. True — session_string получен и записан в acc."""
    phone = input("Телефон (например +79991234567, в базу не сохраняется): ").strip()
    if not phone:
        print("Телефон не может быть пустым.")
        return False
    client = TelegramClient(StringSession(), int(acc["api_id"]), acc["api_hash"])
    await client.connect()
    try:
        if not await client.is_user_authorized():
            await client.send_code_request(phone)
            code = input("Код подтверждения из Telegram: ").strip()
            try:
                await client.sign_in(phone, code)
            except Exception as e:
                if "password" in str(e).lower() or "two-step" in str(e).lower():
                    await client.sign_in(password=getpass("Включена 2FA. Облачный пароль Telegram (не отображается): "))
                else:
                    raise
        me = await client.get_me()
        acc["session_string"] = client.session.save()
        acc["telegram_id"] = me.id
        acc["name"] = f"{me.first_name} ({me.id})"
        print(f"Вход выполнен: {acc['name']}")
        return True
    except Exception as e:
        print(f"Не удалось войти: {e}")
        return False
    finally:
        await client.disconnect()


async def authorize(config: dict, index: int):
    """index — позиция существующего аккаунта или len(accounts) для нового."""
    accounts = config.get("accounts", [])
    is_new = index == len(accounts)
    if is_new:
        acc = {"name": "", "api_id": None, "api_hash": "", "session_string": "", "paused": False}
        print("\n--- Новый аккаунт ---")
    else:
        acc = dict(accounts[index])
        print(f"\n--- Переавторизация: {acc.get('name')} ---")
        if acc.get("session_string") and input("Аккаунт уже авторизован. Перезаписать сессию? (y/N): ").strip().lower() != "y":
            print("Пропущено.")
            return

    if not (acc.get("api_id") and acc.get("api_hash")):
        shared = shared_api(config)
        if shared:
            acc["api_id"], acc["api_hash"] = shared
        else:
            ask_api_credentials(acc)
    if not await login(acc):
        return

    # Защита от дублей: тот же пользователь уже есть в другой позиции
    uid = acc["telegram_id"]
    dup = next((i for i, a in enumerate(accounts) if account_user_id(a) == uid and i != index), None)
    if dup is not None:
        print(f"\n⚠️ Этот аккаунт уже есть в позиции {dup + 1}: {accounts[dup].get('name')}")
        choice = input("1 — обновить сессию там (рекомендуется), 2 — всё равно добавить ещё одну запись, 3 — отмена: ").strip()
        if choice == "1":
            acc["paused"] = accounts[dup].get("paused", False)
            index, is_new = dup, False
        elif choice != "2":
            print("Отменено, ничего не сохранено.")
            return

    save_account(index, acc, is_new)
    print(f"Сохранено в MongoDB: {acc['name']}. Трекер начнёт слушать аккаунт в течение минуты.")


async def main():
    print("Загружаю настройки из MongoDB...")
    try:
        config = load_config()
    except Exception as e:
        print(f"Ошибка: {e}")
        return

    while True:
        print("\n=== Telegram Tracker: аккаунты ===")
        print("1. Показать цели и аккаунты")
        print("2. Добавить новый аккаунт")
        print("3. Переавторизовать существующий аккаунт")
        print("4. Выход")
        choice = input("Выберите (1-4): ").strip()
        config = load_config()
        accounts = config.get("accounts", [])

        if choice == "1":
            show_config(config)
        elif choice == "2":
            await authorize(config, len(accounts))
        elif choice == "3":
            for i, acc in enumerate(accounts, 1):
                print(f"  {i}. [{'✓' if acc.get('session_string') else '✗'}] {acc.get('name')}")
            raw = input("Номер аккаунта: ").strip()
            if raw.isdigit() and 1 <= int(raw) <= len(accounts):
                await authorize(config, int(raw) - 1)
            else:
                print("Неверный номер.")
        elif choice == "4":
            print("Выход.")
            break
        else:
            print("Неверный выбор.")


if __name__ == "__main__":
    asyncio.run(main())
