import os
import asyncio
from pymongo import MongoClient
from bson import ObjectId
from dotenv import load_dotenv
from telethon import TelegramClient  # type: ignore
from telethon.sessions import StringSession  # type: ignore

# Load environment variables - secrets only, nothing else
load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '../../.env'))

MONGO_URI = os.getenv("MONGO_URI")
DB_NAME = "tg_message_tracker"
COLLECTION_NAME = "message_tracker"
DOC_ID = ObjectId("6a4a811be926b4579e638081")

# --- Minimal account skeleton used only when adding a NEW account via CLI ---
def new_account_skeleton(name=""):
    return {
        "name": name or "New Account",
        "api_id": None,
        "api_hash": "",
        "session_string": "",
        "is_active": True
    }

def get_db():
    if not MONGO_URI:
        raise ValueError("MONGO_URI not found in .env file!")
    client = MongoClient(MONGO_URI)
    return client, client[DB_NAME][COLLECTION_NAME]

def load_config():
    """Reads the tracker config document from MongoDB."""
    client, col = get_db()
    try:
        config = col.find_one({"_id": DOC_ID})
        if not config:
            raise RuntimeError(
                f"No config document found with _id {DOC_ID} in MongoDB!\n"
                "Please make sure the document exists in the 'message_tracker' collection."
            )
        return config
    finally:
        client.close()

def save_config(config):
    """Saves the entire config document back to MongoDB."""
    client, col = get_db()
    try:
        col.replace_one({"_id": DOC_ID}, config)
    finally:
        client.close()

async def login_account(account_index, config):
    acc = config["accounts"][account_index]
    print(f"\n--- Authorizing account: {acc['name']} ---")

    if acc.get("session_string"):
        overwrite = input(f"Account '{acc['name']}' is already authorized. Overwrite? (y/N): ").strip().lower()
        if overwrite != 'y':
            print("Skipping.")
            return

    api_id = acc.get("api_id")
    api_hash = acc.get("api_hash")
    # phone is used locally for auth only — NOT saved to DB
    phone = input("Enter Phone number (e.g. +79991234567): ").strip()
    if not phone:
        print("Phone cannot be empty.")
        return

    acc["api_id"] = api_id
    acc["api_hash"] = api_hash

    print(f"Connecting to Telegram for: {phone}...")
    client = TelegramClient(StringSession(), api_id, api_hash)
    await client.connect()

    if not await client.is_user_authorized():
        try:
            await client.send_code_request(phone)
            code = input("Enter the confirmation code from Telegram: ").strip()
            try:
                await client.sign_in(phone, code)
            except Exception as e:
                if "password" in str(e).lower() or "two-step" in str(e).lower():
                    password = input("2FA active. Enter your Telegram cloud password: ").strip()
                    await client.sign_in(password=password)
                else:
                    raise e
        except Exception as e:
            print(f"Authentication failed: {e}")
            await client.disconnect()
            return

    me = await client.get_me()
    print(f"Logged in as: {me.first_name} (ID: {me.id})")

    acc["session_string"] = client.session.save()
    acc["name"] = f"{me.first_name} ({me.id})"

    await client.disconnect()
    save_config(config)
    print(f"Session saved to MongoDB for '{acc['name']}'!")

async def main():
    print("Loading config from MongoDB...")
    try:
        config = load_config()
    except Exception as e:
        print(f"Error: {e}")
        return

    while True:
        print("\n=== Telegram Tracker Setup Menu ===")
        print("1. View current configuration")
        print("2. Authorize an account")
        print("3. Exit")
        choice = input("Enter choice (1-3): ").strip()

        if choice == '1':
            config = load_config()
            print(f"\nBot Token: from .env (TELEGRAM_TRACKER_BOT_TOKEN)")
            print(f"Admin Chat IDs: from .env (TELEGRAM_TRACKER_CHAT_IDS)")
            print("\nTargets:")
            for idx, tgt in enumerate(config.get('targets', [])):
                status = "✓" if tgt.get("is_active") else "✗"
                print(f"  [{status}] {idx + 1}. @{tgt['username']} — {tgt['name_label']}")
            print("\nAccounts:")
            for idx, acc in enumerate(config.get('accounts', [])):
                auth = "✓ Authorized" if acc.get("session_string") else "✗ NOT Authorized"
                active = "Active" if acc.get("is_active") else "Disabled"
                print(f"  {idx + 1}. {acc['name']} | ID: {acc['telegram_id']} | {active} | {auth}")

        elif choice == '2':
            config = load_config()
            print("\nSelect account to authorize:")
            for idx, acc in enumerate(config.get('accounts', [])):
                auth = "✓" if acc.get("session_string") else "✗"
                print(f"  {idx + 1}. [{auth}] {acc['name']}")
            print(f"  {len(config['accounts']) + 1}. Add a new account")

            try:
                acc_choice = int(input("Select: ").strip()) - 1
                if acc_choice == len(config['accounts']):
                    new_name = input("Name label for this account: ").strip()
                    config['accounts'].append(new_account_skeleton(new_name))
                    acc_choice = len(config['accounts']) - 1

                if 0 <= acc_choice < len(config['accounts']):
                    await login_account(acc_choice, config)
                else:
                    print("Invalid selection.")
            except ValueError:
                print("Invalid input.")

        elif choice == '3':
            print("Exiting.")
            break
        else:
            print("Invalid choice.")

if __name__ == "__main__":
    asyncio.run(main())
