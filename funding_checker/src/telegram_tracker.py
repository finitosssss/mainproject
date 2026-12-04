import os
import asyncio
import logging
from datetime import datetime, timezone
from pymongo import MongoClient
from bson import ObjectId
from dotenv import load_dotenv
from telethon import TelegramClient, events
from telethon.sessions import StringSession
from utils.telegram import TelegramManager

# Set up logger
logger = logging.getLogger("telegram_tracker")
logging.basicConfig(level=logging.INFO)

# Load environment variables
load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), '../../.env'))

MONGO_URI = os.getenv("MONGO_URI")
DB_NAME = "tg_message_tracker"
COLLECTION_NAME = "message_tracker"
DOC_ID = ObjectId("6a4a811be926b4579e638081")

# Secrets come exclusively from .env
BOT_TOKEN = os.getenv("TELEGRAM_TRACKER_BOT_TOKEN", "")
ADMIN_CHAT_IDS = [
    int(cid.strip())
    for cid in os.getenv("TELEGRAM_TRACKER_CHAT_IDS", "").split(",")
    if cid.strip().isdigit()
]

# In-memory targets list — refreshed periodically from MongoDB
global_targets = []

def get_db_collection():
    if not MONGO_URI:
        raise ValueError("MONGO_URI is missing from .env file!")
    # Set 5s timeout to prevent database connection hangs from freezing the bot
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000, socketTimeoutMS=5000)
    return client, client[DB_NAME][COLLECTION_NAME]

def load_config_from_db():
    """Reads accounts and targets from MongoDB. Secrets (token, chat_ids) come from .env only."""
    global global_targets
    client, col = get_db_collection()
    try:
        config = col.find_one({"_id": DOC_ID})
        if not config:
            logger.error(f"No config document found with _id {DOC_ID} in MongoDB!")
            return None

        global_targets = config.get("targets", [])

        logger.info(
            f"Loaded from DB: {len(config.get('accounts', []))} accounts, "
            f"{len(global_targets)} targets."
        )
        return config
    except Exception as e:
        logger.error(f"Error loading config from MongoDB: {e}")
        return None
    finally:
        client.close()

def update_target_id_in_db(username, telegram_id):
    """Saves resolved numeric Telegram ID for a target back to MongoDB (self-healing)."""
    client, col = get_db_collection()
    try:
        col.update_one(
            {"_id": DOC_ID, "targets.username": username},
            {"$set": {"targets.$.telegram_id": telegram_id}}
        )
        logger.info(f"Saved telegram_id {telegram_id} for target @{username} in MongoDB.")
    except Exception as e:
        logger.error(f"Failed to save target telegram_id in DB: {e}")
    finally:
        client.close()

def update_account_status(session_string, fields):
    """Отметка о проверке аккаунта при старте: статус, последние 4 цифры номера, Telegram ID.
    Аккаунт ищется по session_string (уникален), полный номер не сохраняется."""
    client, col = get_db_collection()
    try:
        col.update_one({"_id": DOC_ID, "accounts.session_string": session_string},
                       {"$set": {f"accounts.$.{k}": v for k, v in fields.items()}})
    except Exception as e:
        logger.error(f"Failed to save account status in DB: {e}")
    finally:
        client.close()

async def handle_new_message(event, account_name, client):
    """Handles incoming messages on user accounts and filters them."""
    try:
        sender = await event.get_sender()
        if not sender:
            return
            
        sender_id = event.sender_id
        sender_username = sender.username if hasattr(sender, 'username') else None
        
        logger.info(f"DEBUG: Incoming message on '{account_name}' from sender_id={sender_id}, username={sender_username}, text={event.text[:50] if event.text else '[No text]'}")
        
        # Check if the sender matches any target
        matched_target = None
        for target in global_targets:
            if not target.get("is_active", True):
                continue
            
            # Match by ID
            if target.get("telegram_id") and target.get("telegram_id") == sender_id:
                matched_target = target
                break
                
            # Match by Username
            if target.get("username") and sender_username:
                target_username = target.get("username").strip().lower().lstrip('@')
                if sender_username.strip().lower() == target_username:
                    matched_target = target
                    # Self-heal target ID in background database
                    if not target.get("telegram_id"):
                        target["telegram_id"] = sender_id
                        await asyncio.to_thread(update_target_id_in_db, target["username"], sender_id)
                    break
        
        if matched_target:
            chat_key = matched_target.get("telegram_id") or matched_target.get("username")
            if isinstance(chat_key, str):
                chat_key = chat_key.strip().lower().lstrip('@')

            # De-duplicate: ignore if already processed (or is older/equal)
            if hasattr(client, "last_msg_ids") and chat_key in client.last_msg_ids:
                if event.message.id <= client.last_msg_ids[chat_key]:
                    logger.debug(f"Message ID {event.message.id} is already processed or older. Skipping.")
                    return
            
            # Update last processed message ID
            if hasattr(client, "last_msg_ids"):
                client.last_msg_ids[chat_key] = event.message.id

            label = matched_target.get("name_label") or (f"@{sender_username}" if sender_username else f"User {sender_id}")
            message_text = event.text or "[Media/No text]"

            logger.info(f"MATCHED: message on '{account_name}' from '{label}'")

            alert_msg = (
                f"🔔 *Telegram Alert*\n\n"
                f"📥 *Куда пришло:* {account_name}\n"
                f"👤 *Отправитель:* {label}" + (f" (@{sender_username})" if sender_username else "") + "\n"
                f"💬 *Сообщение:*\n{message_text}"
            )

            # BOT_TOKEN and ADMIN_CHAT_IDS come exclusively from .env
            await TelegramManager.send_message(
                token=BOT_TOKEN,
                chat_ids=[str(cid) for cid in ADMIN_CHAT_IDS],
                message=alert_msg,
                use_markdown=True,
                parse_mode="Markdown"
            )
            
    except Exception as e:
        logger.error(f"Error handling new message event: {e}", exc_info=True)

async def poll_client_messages(client, display_name):
    """Background loop per client to ping connection and poll target messages as a robust fallback."""
    # Give the client a moment to connect and initialize on startup
    await asyncio.sleep(10)
    
    if not hasattr(client, "last_msg_ids"):
        client.last_msg_ids = {}

    while True:
        try:
            if not client.is_connected():
                logger.warning(f"Polling loop: Client '{display_name}' is not connected. Skipping poll.")
                await asyncio.sleep(30)
                continue
            
            # 1. Ping connection to detect silent TCP drops / keep session active
            try:
                await client.get_me()
            except Exception as e:
                logger.error(f"Ping failed for client '{display_name}': {e}. Triggering reconnect...")
                try:
                    await client.disconnect()
                    await asyncio.sleep(5)
                    await client.connect()
                except Exception as reconnect_err:
                    logger.error(f"Failed to reconnect client '{display_name}' in poll loop: {reconnect_err}")
                await asyncio.sleep(30)
                continue

            # 2. Fallback polling: check last messages for each active target
            for target in global_targets:
                if not target.get("is_active", True):
                    continue
                
                target_id = target.get("telegram_id")
                username = target.get("username")
                
                chat_key = target_id or username
                if not chat_key:
                    continue

                if isinstance(chat_key, str):
                    chat_key = chat_key.strip().lower().lstrip('@')

                try:
                    # Fetch last 5 messages from this chat
                    messages = await client.get_messages(chat_key, limit=5)
                    if not messages:
                        continue

                    # Initialize last ID if it doesn't exist to prevent old message alerts on startup/reload
                    if chat_key not in client.last_msg_ids:
                        client.last_msg_ids[chat_key] = messages[0].id
                        logger.info(f"Initialized fallback baseline for target '{target.get('name_label')}' on '{display_name}' to msg_id={messages[0].id}")
                        continue

                    # Filter new messages (Telethon returns messages from newest to oldest)
                    new_messages = []
                    last_processed_id = client.last_msg_ids[chat_key]
                    for msg in reversed(messages):
                        if msg.id > last_processed_id:
                            new_messages.append(msg)

                    for msg in new_messages:
                        # Exclude outgoing messages (sent by the client itself)
                        if msg.out:
                            continue

                        # Verify sender matches target to prevent group chat bleed-through
                        is_match = False
                        if target_id and msg.sender_id == target_id:
                            is_match = True
                        elif username:
                            sender = await msg.get_sender()
                            sender_username = sender.username if sender and hasattr(sender, 'username') else None
                            if sender_username and sender_username.strip().lower() == username.strip().lower().lstrip('@'):
                                is_match = True
                        
                        if not is_match:
                            continue

                        logger.info(f"Fallback poll detected new message from target '{target.get('name_label')}' (ID: {msg.id}) on '{display_name}'")
                        
                        sender = await msg.get_sender()
                        sender_username = sender.username if sender and hasattr(sender, 'username') else None
                        label = target.get("name_label") or (f"@{sender_username}" if sender_username else f"User {msg.sender_id}")
                        message_text = msg.text or "[Media/No text]"
                        
                        alert_msg = (
                            f"🔔 *Telegram Alert*\n\n"
                            f"📥 *Куда пришло:* {display_name}\n"
                            f"👤 *Отправитель:* {label}" + (f" (@{sender_username})" if sender_username else "") + "\n"
                            f"💬 *Сообщение:*\n{message_text}"
                        )

                        await TelegramManager.send_message(
                            token=BOT_TOKEN,
                            chat_ids=[str(cid) for cid in ADMIN_CHAT_IDS],
                            message=alert_msg,
                            use_markdown=True,
                            parse_mode="Markdown"
                        )
                        
                        # Update last processed ID
                        client.last_msg_ids[chat_key] = msg.id
                        
                except Exception as e:
                    logger.debug(f"Could not poll target '{target.get('name_label')}' on '{display_name}': {e}")
                    
        except Exception as e:
            logger.error(f"Error in polling loop for client '{display_name}': {e}", exc_info=True)
            
        await asyncio.sleep(60)

async def run_client_supervised(client, display_name):
    """Supervisor loop that runs client.run_until_disconnected() and handles restarts."""
    if not hasattr(client, "last_msg_ids"):
        client.last_msg_ids = {}

    # Start the fallback polling/pinging task in the background
    asyncio.create_task(poll_client_messages(client, display_name))

    while True:
        try:
            if not client.is_connected():
                logger.info(f"Connecting client '{display_name}'...")
                await client.connect()
            
            logger.info(f"Running client '{display_name}' under supervisor...")
            await client.run_until_disconnected()
            logger.warning(f"Client '{display_name}' disconnected.")
        except Exception as e:
            logger.error(f"Error in client supervisor for '{display_name}': {e}", exc_info=True)
            
        logger.info(f"Waiting 10 seconds before attempting to reconnect '{display_name}'...")
        await asyncio.sleep(10)

async def config_reloader_loop():
    """Background task to periodically reload tracking targets from DB."""
    while True:
        await asyncio.sleep(60) # Reload targets and admin list every 60 seconds
        await asyncio.to_thread(load_config_from_db)

async def run_telegram_tracker():
    logger.info("Starting Telegram Message Tracker...")
    
    config = await asyncio.to_thread(load_config_from_db)
    if not config:
        logger.error("Failed to initialize config. Tracker will not start.")
        return
        
    active_accounts = [acc for acc in config.get("accounts", []) if acc.get("is_active", True) and acc.get("session_string")]
    if not active_accounts:
        logger.warning("No active authorized accounts configured in DB. Tracker is going to wait.")
        # Start the reloader loop anyway to watch for configuration updates
        await config_reloader_loop()
        return

    clients = []
    
    # Initialize and connect each client
    for acc in active_accounts:
        name = acc.get("name")
        api_id = acc.get("api_id")
        api_hash = acc.get("api_hash")
        session_str = acc.get("session_string")
        
        if not api_id or not api_hash or not session_str:
            logger.error(f"Account {name} is missing api_id, api_hash or session_string. Skipping.")
            continue
            
        logger.info(f"Initializing Telegram Client for: {name}...")
        try:
            client = TelegramClient(StringSession(session_str), api_id, api_hash)
            clients.append((client, name, session_str))
        except Exception as e:
            logger.error(f"Account '{name}' has an invalid session string — skipping. Re-authorize via setup_accounts.py. Error: {e}")
            await asyncio.to_thread(update_account_status, session_str,
                                    {"status": "invalid_session", "checked_at": datetime.now(timezone.utc)})
        
    if not clients:
        logger.error("No valid Telegram clients could be initialized.")
        return

    # Connect all clients, get real username and register message handlers
    connected_clients = []
    for client, fallback_name, session_str in clients:
        try:
            await asyncio.wait_for(client.connect(), timeout=30)
            if not await asyncio.wait_for(client.is_user_authorized(), timeout=15):
                logger.error(f"Client '{fallback_name}' session is unauthorized. Login might have expired.")
                await asyncio.to_thread(update_account_status, session_str,
                                        {"status": "unauthorized", "checked_at": datetime.now(timezone.utc)})
                continue

            me = await client.get_me()
            await asyncio.to_thread(update_account_status, session_str, {
                "status": "ok", "checked_at": datetime.now(timezone.utc),
                "telegram_id": me.id, "phone_tail": (me.phone or "")[-4:]})
            # Use @username if available, otherwise fall back to ID
            if me.username:
                display_name = f"{me.first_name} (@{me.username})"
            else:
                display_name = f"{me.first_name} ({me.id})"

            logger.info(f"Client connected: {display_name}")

            # Register handler with the real display name
            client.add_event_handler(
                lambda e, acc_name=display_name, cl=client: handle_new_message(e, acc_name, cl),
                events.NewMessage()
            )
            connected_clients.append((client, display_name))
        except Exception as e:
            logger.error(f"Failed to connect client '{fallback_name}': {e}")
            await asyncio.to_thread(update_account_status, session_str, {
                "status": f"error: {type(e).__name__}", "checked_at": datetime.now(timezone.utc)})

    if not connected_clients:
        logger.error("No clients connected successfully.")
        return
            
    # Resolve target IDs on startup if missing
    for target in global_targets:
        if not target.get("telegram_id") and target.get("username"):
            username = target.get("username").strip().lower().lstrip('@')
            logger.info(f"Attempting to resolve Telegram ID for target @{username}...")
            # Try to resolve using the first connected client
            for client, display_name in connected_clients:
                if await client.is_user_authorized():
                    try:
                        entity = await client.get_entity(username)
                        # Robustly extract ID from any entity type Telethon may return
                        entity_id = (
                            getattr(entity, 'id', None)
                            or getattr(entity, 'user_id', None)
                            or getattr(entity, 'channel_id', None)
                        )
                        if not entity_id:
                            raise ValueError(f"Cannot extract ID from {type(entity).__name__}")
                        target["telegram_id"] = entity_id
                        await asyncio.to_thread(update_target_id_in_db, target["username"], entity_id)
                        logger.info(f"Resolved @{username} → ID {entity_id}")
                        break
                    except Exception as e:
                        logger.warning(f"Could not resolve @{username} on this client: {e}")

    # Launch config reloader loop task
    asyncio.create_task(config_reloader_loop())
    
    # Wait for all clients to run indefinitely under supervision
    logger.info("All userbot clients started under supervisor. Tracker is listening for messages...")
    await asyncio.gather(*(run_client_supervised(client, display_name) for client, display_name in connected_clients))

if __name__ == "__main__":
    asyncio.run(run_telegram_tracker())
