"""
Agri Mastermind AI Engine v4.7 – Proxy Fallback + Flood Handling
"""

import os
import asyncio
import logging
import random
import socks
from datetime import datetime, timedelta
import pytz
from fastapi import FastAPI
from motor.motor_asyncio import AsyncIOMotorClient
from telethon import TelegramClient, events, errors
from telethon.sessions import StringSession
from telethon.tl.types import User, ChannelParticipantsAdmins, InputPeerUser
from telethon.tl.functions.channels import InviteToChannelRequest, JoinChannelRequest

# ==========================================
# LOGGING
# ==========================================
logging.basicConfig(
    format='%(asctime)s - [%(levelname)s] - %(name)s - %(message)s',
    level=logging.INFO
)
logger = logging.getLogger(__name__)

# ==========================================
# ENVIRONMENT VARIABLES
# ==========================================
BOT_TOKEN = os.getenv("BOT_TOKEN", "***REMOVED***")
API_ID = int(os.getenv("API_ID", 33239973))
API_HASH = os.getenv("API_HASH", "***REMOVED***")
MONGO_URI = os.getenv("MONGO_URI", "***REMOVED***")

TARGET_GROUP = os.getenv("TARGET_GROUP", "agriquizworld")
ADMIN_USERNAME = os.getenv("ADMIN_USERNAME", "agrikrishna")
MAX_ADDS_PER_DAY = int(os.getenv("MAX_ADDS_PER_DAY", 20))
COOLDOWN_HOURS = int(os.getenv("COOLDOWN_HOURS", 24))
IST = pytz.timezone('Asia/Kolkata')

# ==========================================
# DATABASE
# ==========================================
mongo_client = AsyncIOMotorClient(MONGO_URI)
db = mongo_client['telegram_scraper_safe']

accounts_pool = db['accounts_pool']
scraped_queue = db['scraped_queue']
master_blacklist = db['global_added']
system_config = db['system_config']

admin_bot = TelegramClient('admin_bot', API_ID, API_HASH)
is_engine_running = False

# ==========================================
# HARDCODED PROXY MAPPING (8 Accounts)
# ==========================================
PROXY_MAP = {
    "8787291649": "31.59.20.176:6754:fvxvljhz:dlmhyual43rju",
    "7238051659": "45.38.107.97:6014:fvxvljhz:dlmhyual43rju",
    "7985169157": "198.105.121.200:6462:fvxvljhz:dlmhyual43rju",
    "9303815860": "64.137.96.74:6641:fvxvljhz:dlmhyual43rju",
    "9569579629": "198.23.243.226:6361:fvxvljhz:dlmhyual43rju",
    "6392166529": "38.154.185.97:6370:fvxvljhz:dlmhyual43rju",
    "9455647843": "84.247.60.125:6095:fvxvljhz:dlmhyual43rju",
    "8009180726": "142.111.67.146:5611:fvxvljhz:dlmhyual43rju",
}

# ==========================================
# ACCOUNT SESSIONS (for seeding)
# ==========================================
ACCOUNTS_DATA = [
    {
        "account_id": "8787291649",
        "session_string": "***REMOVED***",
    },
    {
        "account_id": "7238051659",
        "session_string": "***REMOVED***",
    },
    {
        "account_id": "7985169157",
        "session_string": "***REMOVED***",
    },
    {
        "account_id": "9303815860",
        "session_string": "***REMOVED***",
    },
    {
        "account_id": "9569579629",
        "session_string": "***REMOVED***",
    },
    {
        "account_id": "6392166529",
        "session_string": "***REMOVED***",
    },
    {
        "account_id": "9455647843",
        "session_string": "***REMOVED***",
    },
    {
        "account_id": "8009180726",
        "session_string": "***REMOVED***",
    },
]

# ==========================================
# SEED ACCOUNTS
# ==========================================
async def seed_accounts():
    try:
        count = await accounts_pool.count_documents({})
        if count > 0:
            logger.info(f"✅ Accounts pool already has {count} accounts")
            return
        accounts_to_insert = []
        for acc in ACCOUNTS_DATA:
            accounts_to_insert.append({
                "account_id": acc["account_id"],
                "session_string": acc["session_string"],
                "proxy": None,
                "status": "ready",
                "cooldown_until": 0
            })
        await accounts_pool.insert_many(accounts_to_insert)
        logger.info(f"✅ Seeded {len(accounts_to_insert)} accounts")
    except Exception as e:
        logger.error(f"Seed error: {e}")

# ==========================================
# UTILITY FUNCTIONS
# ==========================================

async def get_config():
    try:
        config = await system_config.find_one({"_id": "core_limits"})
        if not config:
            config = {
                "_id": "core_limits",
                "max_adds": MAX_ADDS_PER_DAY,
                "min_delay": 60,
                "max_delay": 120,
                "is_paused": False,
                "source_channels": ["Dream_Agri", "AGLAERT", "afo2023interview", "Gen_Agriculture", "IBPSSO25"],
                "last_updated": datetime.now(pytz.utc)
            }
            await system_config.insert_one(config)
        return config
    except Exception:
        return {"max_adds": MAX_ADDS_PER_DAY, "min_delay": 60, "max_delay": 120, "is_paused": False}

def is_working_hour():
    return 9 <= datetime.now(IST).hour < 22

def parse_proxy(account_id):
    """Return proxy tuple or None."""
    if account_id not in PROXY_MAP:
        return None
    try:
        ip, port, user, pwd = PROXY_MAP[account_id].split(':')
        return (socks.SOCKS5, ip, int(port), True, user, pwd)
    except Exception:
        return None

async def is_blacklisted(user_id):
    try:
        return await master_blacklist.find_one({"user_id": user_id}) is not None
    except:
        return False

async def connect_with_fallback(account, purpose="engine"):
    """Try proxy first, then fallback to direct if proxy fails."""
    proxy = parse_proxy(account['account_id'])
    if proxy:
        logger.info(f"📌 Trying proxy for {account['account_id']}: {proxy[1]}:{proxy[2]}")
    else:
        logger.info(f"📌 Direct connection for {account['account_id']}")
    
    client = TelegramClient(
        StringSession(account['session_string']),
        API_ID,
        API_HASH,
        proxy=proxy
    )
    
    try:
        await client.connect()
        logger.info(f"✅ {purpose} connected: {account['account_id']} via {'proxy' if proxy else 'direct'}")
        return client, True
    except Exception as e:
        error_str = str(e)
        # If proxy error, try without proxy
        if proxy and ("SOCKS5" in error_str or "GeneralProxyError" in error_str):
            logger.warning(f"⚠️ Proxy failed for {account['account_id']}, falling back to direct connection...")
            # Retry without proxy
            fallback_client = TelegramClient(
                StringSession(account['session_string']),
                API_ID,
                API_HASH,
                proxy=None
            )
            try:
                await fallback_client.connect()
                logger.info(f"✅ {purpose} connected (direct) for {account['account_id']} after proxy failure")
                return fallback_client, True
            except Exception as e2:
                logger.error(f"❌ Direct connection also failed for {account['account_id']}: {e2}")
                # Mark account as proxy_error
                await accounts_pool.update_one(
                    {"_id": account['_id']},
                    {"$set": {"status": "proxy_error", "last_error": str(e2)[:200]}}
                )
                await client.disconnect()
                return None, False
        else:
            # Other error (non‑proxy)
            logger.error(f"❌ Connection error for {account['account_id']}: {e}")
            await accounts_pool.update_one(
                {"_id": account['_id']},
                {"$set": {"status": "error", "last_error": str(e)[:200]}}
            )
            await client.disconnect()
            return None, False

# ==========================================
# HARVESTER ENGINE
# ==========================================
async def harvester_engine():
    logger.info("🌾 Harvester Engine Started!")
    global is_engine_running
    while is_engine_running:
        try:
            config = await get_config()
            if config.get("is_paused"):
                await asyncio.sleep(60)
                continue
            account = await accounts_pool.find_one({"status": "ready"})
            if not account:
                logger.info("⏳ No ready accounts")
                await asyncio.sleep(120)
                continue
            
            client, ok = await connect_with_fallback(account, "Harvester")
            if not ok:
                continue
            
            try:
                source_channels = config.get("source_channels", ["Dream_Agri"])
                for channel in source_channels:
                    if not is_engine_running:
                        break
                    logger.info(f"🎯 Scanning: {channel}")
                    try:
                        admins = await client.get_participants(channel, filter=ChannelParticipantsAdmins)
                        admin_ids = [a.id for a in admins]
                    except:
                        admin_ids = []
                    count = 0
                    try:
                        async for user in client.iter_participants(channel, limit=500):
                            if not isinstance(user, User) or user.bot or user.deleted:
                                continue
                            if user.id in admin_ids:
                                continue
                            if await is_blacklisted(user.id):
                                continue
                            existing = await scraped_queue.find_one({"user_id": user.id})
                            if existing:
                                continue
                            name = f"{user.first_name or ''} {user.last_name or ''}".strip() or "User"
                            await scraped_queue.insert_one({
                                "user_id": user.id,
                                "access_hash": user.access_hash,
                                "username": user.username,
                                "name": name,
                                "source_channel": channel,
                                "scraped_at": datetime.now(pytz.utc),
                                "status": "pending"
                            })
                            count += 1
                            if count % 100 == 0:
                                logger.info(f"📊 Scraped {count} from {channel}")
                    except Exception as e:
                        logger.error(f"Scrape error {channel}: {e}")
                    logger.info(f"✅ Scraped {count} users from {channel}")
                    await asyncio.sleep(30)
                logger.info("🌾 Harvester cycle complete")
            except Exception as e:
                logger.error(f"Harvester error on {account['account_id']}: {e}")
                if "SOCKS5" not in str(e) and "GeneralProxyError" not in str(e):
                    await accounts_pool.update_one(
                        {"_id": account['_id']},
                        {"$set": {"status": "error", "last_error": str(e)[:200]}}
                    )
            finally:
                await client.disconnect()
        except Exception as e:
            logger.error(f"Harvester loop error: {e}")
        await asyncio.sleep(900)

# ==========================================
# INJECTOR ENGINE
# ==========================================
async def injector_engine():
    logger.info("💉 Injector Engine Started (Direct Add Only)!")
    global is_engine_running
    stats = {"attempted": 0, "successful": 0, "skipped": 0, "failed": 0}
    while is_engine_running:
        try:
            if not is_working_hour():
                logger.info("🌙 Outside working hours")
                await asyncio.sleep(3600)
                continue
            config = await get_config()
            if config.get("is_paused"):
                await asyncio.sleep(60)
                continue
            now_ts = datetime.now(pytz.utc).timestamp()
            await accounts_pool.update_many(
                {"status": "cooling", "cooldown_until": {"$lt": now_ts}},
                {"$set": {"status": "ready", "cooldown_until": 0}}
            )
            account = await accounts_pool.find_one({"status": "ready"})
            if not account:
                logger.info("⏳ No ready accounts")
                await asyncio.sleep(120)
                continue
            
            client, ok = await connect_with_fallback(account, "Injector")
            if not ok:
                continue
            
            try:
                try:
                    await client(JoinChannelRequest(TARGET_GROUP))
                except:
                    pass
                target_entity = await client.get_entity(TARGET_GROUP)
                max_adds = config.get("max_adds", MAX_ADDS_PER_DAY)
                if stats["successful"] >= max_adds:
                    stats = {"attempted": 0, "successful": 0, "skipped": 0, "failed": 0}
                while stats["successful"] < max_adds:
                    user_doc = await scraped_queue.find_one({"status": "pending"})
                    if not user_doc:
                        logger.info("📭 No pending users")
                        break
                    if await is_blacklisted(user_doc['user_id']):
                        await scraped_queue.delete_one({"_id": user_doc['_id']})
                        continue
                    stats["attempted"] += 1
                    try:
                        user_id = user_doc['user_id']
                        access_hash = user_doc.get('access_hash')
                        username = user_doc.get('username')
                        if username:
                            user_entity = await client.get_entity(username)
                        elif access_hash:
                            user_entity = await client.get_entity(InputPeerUser(user_id, access_hash))
                        else:
                            user_entity = await client.get_entity(user_id)
                        # Privacy check
                        try:
                            await client.send_message(user_entity, "test")
                            valid = True
                        except errors.UserPrivacyRestrictedError:
                            stats["skipped"] += 1
                            logger.info(f"⏭️ Skipped (privacy): {user_doc['name']}")
                            await scraped_queue.delete_one({"_id": user_doc['_id']})
                            continue
                        except errors.UserNotMutualContactError:
                            stats["skipped"] += 1
                            logger.info(f"⏭️ Skipped (not mutual): {user_doc['name']}")
                            await scraped_queue.delete_one({"_id": user_doc['_id']})
                            continue
                        except:
                            valid = True
                    except Exception as e:
                        logger.warning(f"Entity resolution error: {e}")
                        await scraped_queue.delete_one({"_id": user_doc['_id']})
                        continue
                    # Direct add
                    try:
                        await client(InviteToChannelRequest(target_entity, [user_entity]))
                        stats["successful"] += 1
                        logger.info(f"✅ Added: {user_doc['name']} ({stats['successful']}/{max_adds})")
                        await master_blacklist.insert_one({
                            "user_id": user_doc['user_id'],
                            "name": user_doc['name'],
                            "add_method": "direct",
                            "added_at": datetime.now(pytz.utc)
                        })
                        await scraped_queue.delete_one({"_id": user_doc['_id']})
                        delay = random.randint(60, 120)
                        logger.info(f"⏳ Waiting {delay}s...")
                        await asyncio.sleep(delay)
                    except errors.PeerFloodError:
                        logger.warning(f"🚫 FLOOD! Cooldown {COOLDOWN_HOURS}h")
                        cooldown_time = (datetime.now(pytz.utc) + timedelta(hours=COOLDOWN_HOURS)).timestamp()
                        await accounts_pool.update_one(
                            {"_id": account['_id']},
                            {"$set": {"status": "cooling", "cooldown_until": cooldown_time}}
                        )
                        stats["failed"] += 1
                        break
                    except errors.FloodWaitError as e:
                        wait = e.seconds + 10
                        logger.info(f"⏳ FloodWait: {wait}s")
                        await asyncio.sleep(wait)
                        try:
                            await client(InviteToChannelRequest(target_entity, [user_entity]))
                            stats["successful"] += 1
                            await master_blacklist.insert_one({
                                "user_id": user_doc['user_id'],
                                "name": user_doc['name'],
                                "add_method": "direct",
                                "added_at": datetime.now(pytz.utc)
                            })
                        except:
                            stats["failed"] += 1
                        await scraped_queue.delete_one({"_id": user_doc['_id']})
                    except Exception as e:
                        stats["failed"] += 1
                        logger.error(f"Add error: {e}")
                        await scraped_queue.delete_one({"_id": user_doc['_id']})
                        await asyncio.sleep(5)
                    if stats["successful"] % 5 == 0:
                        logger.info(f"""
📊 PROGRESS:
✅ Success: {stats['successful']}
⏭️ Skipped: {stats['skipped']}
❌ Failed: {stats['failed']}
🎯 Target: {max_adds}
""")
                if stats["successful"] >= max_adds:
                    logger.info(f"✅ Reached {max_adds} adds!")
                    cooldown_time = (datetime.now(pytz.utc) + timedelta(hours=COOLDOWN_HOURS)).timestamp()
                    await accounts_pool.update_one(
                        {"_id": account['_id']},
                        {"$set": {"status": "cooling", "cooldown_until": cooldown_time}}
                    )
            except Exception as e:
                logger.error(f"Injector error on {account['account_id']}: {e}")
                if "banned" in str(e).lower():
                    await accounts_pool.update_one(
                        {"_id": account['_id']},
                        {"$set": {"status": "banned"}}
                    )
            finally:
                await client.disconnect()
        except Exception as e:
            logger.error(f"Injector loop error: {e}")
        await asyncio.sleep(30)

# ==========================================
# ADMIN BOT COMMANDS
# ==========================================
@admin_bot.on(events.NewMessage(incoming=True))
async def admin_handler(event):
    try:
        sender = await event.get_sender()
        if not sender or not sender.username:
            return
        if sender.username.lower() != ADMIN_USERNAME.lower():
            return
        text = event.raw_text.lower().strip()
        if "status" in text:
            ready = await accounts_pool.count_documents({"status": "ready"})
            cooling = await accounts_pool.count_documents({"status": "cooling"})
            pending = await scraped_queue.count_documents({"status": "pending"})
            total = await master_blacklist.count_documents({})
            await event.reply(f"""
📊 **System Status**
🟢 Ready: {ready}
🟡 Cooling: {cooling}
📥 Pending: {pending}
✅ Added: {total}
🎯 Target/day: {MAX_ADDS_PER_DAY}
📍 Group: @{TARGET_GROUP}
""")
        elif "pause" in text:
            await system_config.update_one({"_id": "core_limits"}, {"$set": {"is_paused": True}})
            await event.reply("🛑 Paused")
        elif "resume" in text:
            await system_config.update_one({"_id": "core_limits"}, {"$set": {"is_paused": False}})
            await event.reply("▶️ Resumed")
        else:
            await event.reply("Commands: status, pause, resume")
    except Exception as e:
        logger.error(f"Admin error: {e}")

# ==========================================
# FASTAPI APP
# ==========================================
app = FastAPI(title="Agri Mastermind AI Engine", version="4.7.0")

@app.on_event("startup")
async def startup():
    global is_engine_running
    is_engine_running = True
    try:
        await mongo_client.admin.command('ping')
        logger.info("✅ MongoDB Connected!")
    except Exception as e:
        logger.error(f"❌ MongoDB error: {e}")
    await seed_accounts()
    try:
        await admin_bot.start(bot_token=BOT_TOKEN)
        logger.info("✅ Admin Bot Started!")
        try:
            await admin_bot.send_message(ADMIN_USERNAME, "🚀 Agri Mastermind AI Engine v4.7 started with proxy fallback!")
        except:
            pass
    except Exception as e:
        logger.error(f"❌ Bot error: {e}")
    asyncio.create_task(harvester_engine())
    asyncio.create_task(injector_engine())
    logger.info("🚀 All Engines Started (Production Mode)!")

@app.get("/")
async def root():
    return {"status": "Agri Mastermind AI Engine v4.7", "running": is_engine_running}

@app.get("/health")
async def health():
    ready = await accounts_pool.count_documents({"status": "ready"})
    cooling = await accounts_pool.count_documents({"status": "cooling"})
    pending = await scraped_queue.count_documents({"status": "pending"})
    total = await master_blacklist.count_documents({})
    return {
        "status": "healthy",
        "ready": ready,
        "cooling": cooling,
        "pending": pending,
        "added": total,
        "running": is_engine_running
    }

if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run(app, host="0.0.0.0", port=port)
