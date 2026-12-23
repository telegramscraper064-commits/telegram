"""
Telegram Automation Engine — v5.15 "Two-Section"
================================================
v5.16: `agri` (existing, locked) + `general` (-1005681917446, isolated collections).
v5.19: Control panel (bot buttons):
  - mode manual: only ON section runs (`on/off agri|general`, `pause/resume` aliases).
  - mode schedule: alternate-day auto (anchor = agri, then alternate), pause flags auto-synced.
  - `panel` command sends inline buttons: Agri ON/OFF, General ON/OFF, Alternate ON/OFF, Status.
  - `schedule auto on|off` · `auto on|off` toggle alternate-day mode.
Default: manual mode, agri ON, general PAUSED until turned ON via bot.
Add-day schedule Telegram admin bot se set hota hai (`schedule` command): default 18-19 Dec 2026 = general,
20 Dec = agri, 21 Dec = general, phir alternate. DB source: system_config._id="section_schedule".
v5.20: Harvest-only role (`roles: ["harvest"]`): account injector/add flow se hamesha excluded, harvester me sabse pehle use hota hai.

Har account ek CHHOTA STATE MACHINE hai jo SpamBot se apna asli haal padhta hai
aur us hisaab se khud ko dheema/tez/idle karta hai. Koi "dead" label nahi —
sirf tab jab session sach me revoke ho.

ACCOUNT STATES  (accounts_pool.state)
  active       : add kar sakta hai. tier (1..4) = kitna aggressive
  resting      : self-chosen aaram (batch ke baad, group throttle, warm-up gap)
  limited      : Telegram ne report-based limit lagayi; limited_until tak sirf harvest
  flagged      : SpamBot "harsh response" (number-level). Add nahi, harvest haan.
                 har 24h re-check; clear hote hi active tier-1 se wapas
  probation    : limit/flag hatne ke baad pehle 3 din: tier-1 (2 adds/din)
  session_dead : AuthKeyDuplicated / revoked / unauthorized — sirf ye "sach me dead"

TIERS (per account, per day)          adds/day   batch   gap-in-batch
  1  probation / naya                    2         1-2     150-200s
  2  normal                              4         2       150-200s
  3  proven (7 din clean)                6         2       150-200s
  4  veteran (14 din clean, 0 strikes)   8         2       150-200s
  Strike aane pe tier -1 (min 1). 7 din clean pe tier +1 (max 4).

HUMAN PACING (aapki spec)
  - Ek account ek session me sirf 2 adds, beech me 150-200s
  - Uske baad account disconnect, 3-4 min gap, tab DUSRA account
  - Ek hi account 45 min se pehle dobara nahi (round-robin depth)
  - Kabhi-kabhi (15%) ek "idle" turn — kuch nahi karta, sirf wait (human irregularity)
  - Sirf ACTIVE_HOURS_IST me; raat me kuch nahi
  - Global cap: poore system se GLOBAL_MAX_ADDS_PER_DAY (default 20)

IDENTITY DEDUPE
  Startup pe har session ka tg_user_id nikalta hai; ek hi Telegram user do entries me ho to
  doosri auto-disable (duplicate=true) — ek account do sessions se kabhi nahi chalega.

ENV: API_ID API_HASH MONGO_URI TARGET_GROUP BOT_TOKEN ADMIN_USERNAME
     INSTANCE_ROLE=both|harvester|injector  INSTANCE_ID  ENABLE_ADMIN_BOT
     STARTUP_DELAY=30  TEST_MODE=false  ACTIVE_HOURS_IST=8-23  GLOBAL_MAX_ADDS_PER_DAY=20
     HARVEST_INTERVAL_SECONDS QUEUE_TARGET_PENDING HARVEST_MAX_NEW_PER_RUN  SELF_PING_URL
     FORCE_ADD_SECTION=agri|general  FORCE_SECTION_UNTIL=<epoch seconds>   # temporary manual shift over the date lock
"""
from __future__ import annotations

import os
import re
import time
import uuid
import socket
import random
import asyncio
import logging
import urllib.request
from datetime import datetime, timedelta, date
from contextlib import asynccontextmanager

import pytz
from fastapi import FastAPI
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo import ReturnDocument, ASCENDING, DESCENDING
from pymongo.errors import BulkWriteError

from telethon import TelegramClient, events, Button
from telethon.sessions import StringSession
from telethon.utils import get_peer_id as _telethon_peer_id
from telethon.tl.types import (InputPeerUser, InputUser, User, UserStatusOnline, UserStatusRecently, UserStatusLastWeek,
                               UserStatusLastMonth, UserStatusOffline, UserStatusEmpty, UserProfilePhotoEmpty)
from telethon.tl.functions.users import GetUsersRequest, GetFullUserRequest
from telethon.tl.functions.channels import InviteToChannelRequest, JoinChannelRequest, GetParticipantRequest
from telethon.tl.functions.messages import ImportChatInviteRequest, CheckChatInviteRequest, ExportChatInviteRequest
from telethon.tl.functions.contacts import UnblockRequest, ImportContactsRequest
from telethon.tl.types import InputPhoneContact
import warmup_talk
from telethon.errors import (
    FloodWaitError, PeerFloodError, UserPrivacyRestrictedError, UserNotMutualContactError,
    UserAlreadyParticipantError, UserChannelsTooMuchError, UserKickedError, UserBannedInChannelError,
    ChatWriteForbiddenError, ChatAdminRequiredError, InviteHashExpiredError,
    AuthKeyDuplicatedError, AuthKeyUnregisteredError, SessionRevokedError,
    UserDeactivatedError, UserDeactivatedBanError, PhoneNumberBannedError,
    UserNotParticipantError,
    YouBlockedUserError, UserIsBlockedError, InputUserDeactivatedError, PeerIdInvalidError,
)

# ==========================================================
# CONFIG
# ==========================================================
logging.basicConfig(level=getattr(logging, os.getenv("LOG_LEVEL", "INFO").upper(), logging.INFO),
                    format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("engine")
VERSION = "5.20.0"


# ==========================================================
# TWO-SECTION SETUP (v5.15)
#   agri       : @agriquizworld      -> existing collections/config, UNCHANGED behaviour/cap
#   general    : -1005681917446 -> isolated general_* collections/config
#   Add-day is bot-settable via system_config._id="section_schedule" (admin command `schedule`).
#   Default: 18-19 Dec 2026 = general, 20 Dec = agri, 21 Dec = general, then alternate.
#   Both harvesters can keep queues warm; add/inject only runs for the active calendar day.
# ==========================================================
SECTION_ANCHOR = date(2026, 12, 20)   # agri day; any earlier date defaults to general
# mode = "manual": only manual_active section runs (ON/OFF via bot/buttons, no auto day switch).
# mode = "schedule": alternate-day auto schedule (anchor day = agri, then alternate), pauses auto-synced.
SECTION_SCHEDULE = {"anchor": SECTION_ANCHOR, "pre_anchor": "general", "overrides": {},
                    "mode": "manual", "manual_active": "agri"}
BOT_FORCE = {"section": "", "until": 0.0}   # admin `schedule force` overrides env/date until cleared/expired
GENERAL_SOURCES = [
    "UnderStandUPSC", "UnderStandUPSC2026", "upsc_prelims_mcq_pyq_quiz", "Test_Series_For_UPSC",
    "upsc_IAS_PCS_MCQs", "Target_UPSC_PCS", "MemoUPSCDiscussion", "MemoUPSC", "upscsupersimplified",
    "ojaankiasacademy", "iasdreams212", "mission_impossible_with_A_shukla", "akhil_buddhi",
    "studyforcivilservices", "scsdailyquiz", "onlyuppsc", "uppcs1", "PCSSaarthi", "tcsjaiho",
    "upsc_bpsc_mpsc_ncert_gk_gs_Quiz", "gkgsquiz4", "bihargk",
    "upssscpetbystudyforcivilservices", "up_police_group", "upsi_constable_exam",
    "sscquizparmar", "parmar_ssc", "SSC_CGL_CPO_CHSL_MTS_SI_JE", "ROKOStudyZoneSSC_Discussion",
    "sscadda_official", "quizbymathsmania", "mathsmaniaSSC", "mathsbyabhinavrajput",
    "RRB_Railway_NTPC_ALP_Science_Gk", "railway_rrb_rpf_alp_ntpc_group_d", "adda247railway",
    "railway_kgs", "time4bank_exams", "pwbankingwallah", "gadiscussionchannel", "pib_bits",
    "PIBBits_Discussion", "UPTETCTET_EXAM", "Defencewallahcds", "NationalDefenceInstitute",
    "onlycurrentaffair", "samanyagyanedu", "indolgus", "adda247live", "RajaGuptaCurrentAffair",
]

SECTIONS = {
    "agri": {
        "label": "Agri",
        "target": "",                     # abhi Config.TARGET_GROUP se aata hai (locked)
        "config_id": "config",
        "queue": "scraped_queue",
        "blacklist": "master_blacklist",
        "harvest_state": "harvest_state",
        "source_stats": "source_stats",
        "blocked": "blocked_users",
        "daily_cap": None,                # None = current Config/cap_override logic (locked)
        "tier_daily": None,               # None = current Config.PACE_PROFILES (locked)
        "mix": None,                      # None = current Config.ACTIVE_MIX (locked)
        "active_quota": None,
    },
    "general": {
        "label": "General Exam",
        "target": "-1005639528588",
        "config_id": "general_config",
        "queue": "general_scraped_queue",
        "blacklist": "general_blacklist",
        "harvest_state": "general_harvest_state",
        "source_stats": "general_source_stats",
        "blocked": "general_blocked_users",
        "daily_cap": 200,
        "tier_daily": {1: 3, 2: 4, 3: 8, 4: 10},
        "mix": (0, 0, 100),               # 100% inactive bucket (month/offline/empty/unknown)
        "active_quota": 0,                # unlimited active but mix weight 0
    },
}

# current execution context: harvester/injector/agent loops decide which section's collections db.* points to.
# ContextVar = har ek async task ka apna section (DM/warmup agri me ho to injector general na badal de).
import contextvars
ACTIVE_SECTION_VAR = contextvars.ContextVar("active_section", default="agri")
ACTIVE_SECTION = {"key": "agri"}   # backward-compatible mirror for quick reads


def _as_date(value) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return datetime.strptime(str(value)[:10], "%Y-%m-%d").date()
    except Exception:
        return SECTION_ANCHOR


def scheduled_add_section(d: date) -> str:
    """Bot-settable schedule: explicit date override → anchor/pairing → pre-anchor default."""
    overrides = SECTION_SCHEDULE.get("overrides") or {}
    for key in (d, d.isoformat()):
        value = overrides.get(key)
        if value in SECTIONS:
            return value
    anchor = _as_date(SECTION_SCHEDULE.get("anchor"))
    if d < anchor:
        pre = SECTION_SCHEDULE.get("pre_anchor") or "general"
        return pre if pre in SECTIONS else "general"
    return "agri" if ((d - anchor).days % 2 == 0) else "general"


def current_add_section(now: datetime | None = None) -> str:
    """Active add section. Priority: env force > Telegram-bot force > date schedule.

    FORCE_ADD_SECTION / FORCE_SECTION_UNTIL are Render env overrides (temporary shift).
    Admin bot `schedule force ...` writes BOT_FORCE + system_config._id="section_schedule".
    Default schedule: 18-19 Dec 2026 general, 20 Dec agri, 21 Dec general, alternate.
    """
    at = now or datetime.now(Config.IST)
    ts = at.timestamp()
    force = (os.getenv("FORCE_ADD_SECTION") or "").strip().lower()
    if force in SECTIONS:
        until = (os.getenv("FORCE_SECTION_UNTIL") or "").strip()
        if until:
            try:
                if ts > float(until):
                    force = ""
            except (TypeError, ValueError):
                pass  # malformed until → ignore expiry, keep explicit force until env is cleared
    if force not in SECTIONS:
        bf = (BOT_FORCE.get("section") or "").strip().lower()
        if bf in SECTIONS:
            try:
                until = float(BOT_FORCE.get("until") or 0)
            except (TypeError, ValueError):
                until = 0
            force = bf if (not until or ts <= until) else ""
    if force in SECTIONS:
        return force
    if (SECTION_SCHEDULE.get("mode") or "manual") == "manual":
        manual = (SECTION_SCHEDULE.get("manual_active") or "").strip().lower()
        return manual if manual in SECTIONS else "agri"
    return scheduled_add_section(at.date())


async def load_section_schedule():
    """Load bot-settable schedule from Mongo at startup; invalid docs fall back to defaults."""
    global SECTION_SCHEDULE
    try:
        doc = await db.system_config.find_one({"_id": "section_schedule"}) or {}
    except Exception as e:
        logger.warning(f"section_schedule load failed: {type(e).__name__}: {e}")
        return
    overrides = {}
    for k, value in (doc.get("overrides") or {}).items():
        try:
            d = datetime.strptime(str(k)[:10], "%Y-%m-%d").date()
        except Exception:
            continue
        if value in SECTIONS:
            overrides[d] = value
    SECTION_SCHEDULE = {
        "anchor": _as_date(doc.get("anchor") or SECTION_ANCHOR),
        "pre_anchor": (doc.get("pre_anchor") or "general").lower(),
        "overrides": overrides,
        "mode": (doc.get("mode") or "manual").lower() if (doc.get("mode") or "manual").lower() in ("manual", "schedule") else "manual",
        "manual_active": (doc.get("manual_active") or "agri").lower() if (doc.get("manual_active") or "agri").lower() in SECTIONS else "agri",
    }
    BOT_FORCE["section"] = (doc.get("forced_section") or "").lower()
    try:
        BOT_FORCE["until"] = float(doc.get("forced_until") or 0)
    except (TypeError, ValueError):
        BOT_FORCE["until"] = 0
    logger.info(f"📆 section schedule loaded: anchor={SECTION_SCHEDULE['anchor']} "
                f"pre={SECTION_SCHEDULE['pre_anchor']} overrides={len(overrides)} "
                f"mode={SECTION_SCHEDULE['mode']} manual_active={SECTION_SCHEDULE['manual_active'] or '-'} "
                f"bot_force={BOT_FORCE['section'] or 'off'}")


def _today_ist() -> str:
    return datetime.now(Config.IST).date().isoformat()


async def sync_section_pauses_for_today(reason: str = ""):
    """Schedule activation: today's add-section unpaused, off-day section paused.
    Runs on startup, IST-day rollover, force expiry/change, and bot schedule changes that
    switch today's active section. Manual pause/resume on the same day is preserved.
    Skipped in manual mode: ON/OFF is controlled only by bot/buttons until auto is enabled."""
    if (SECTION_SCHEDULE.get("mode") or "manual") != "schedule":
        logger.info(f"📆 schedule pause sync skipped ({reason}): manual mode active={SECTION_SCHEDULE.get('manual_active') or '-'}")
        return
    key = current_add_section()
    off = "general" if key == "agri" else "agri"
    await db.system_config.update_one({"_id": SECTIONS[key]["config_id"]}, {"$set": {"is_paused": False}}, upsert=True)
    await db.system_config.update_one({"_id": SECTIONS[off]["config_id"]}, {"$set": {"is_paused": True}}, upsert=True)
    today = _today_ist()
    await db.system_config.update_one(
        {"_id": "section_schedule"},
        {"$set": {"auto_pause_day": today, "auto_pause_active": key, "auto_pause_at": now_ts()}},
        upsert=True,
    )
    logger.info(f"📆 schedule pause sync ({reason}): active={key} unpaused, {off} paused [{today}]")
    await log_event("schedule_sync", "system", data={"day": today, "active": key, "paused": off, "reason": reason})


async def schedule_pause_watch():
    """Checks once a minute: new IST day or bot force expiry/change → re-sync section pause flags."""
    while is_engine_running:
        try:
            if (SECTION_SCHEDULE.get("mode") or "manual") != "schedule":
                await asyncio.sleep(60)
                continue
            key = current_add_section()
            doc = await db.system_config.find_one(
                {"_id": "section_schedule"}, {"auto_pause_day": 1, "auto_pause_active": 1}) or {}
            if doc.get("auto_pause_day") != _today_ist() or doc.get("auto_pause_active") != key:
                await sync_section_pauses_for_today("tick")
        except Exception as e:
            logger.warning(f"schedule pause watch: {type(e).__name__}: {e}")
        await asyncio.sleep(60)


def set_active_section(key: str):
    key = key if key in SECTIONS else "agri"
    ACTIVE_SECTION_VAR.set(key)
    ACTIVE_SECTION["key"] = key


def active_key() -> str:
    k = ACTIVE_SECTION_VAR.get()
    return k if k in SECTIONS else "agri"


def active_section() -> dict:
    return SECTIONS[active_key()]


def sec_col(kind: str):
    """Collection for the currently active section: sec_col("queue") -> sec_col('queue')."""
    return db.col(kind)


def apply_section_runtime(key: str):
    """Set per-section runtime caps/mix/tiers. Agri passes None => code's existing locked behaviour."""
    s = SECTIONS.get(key) or SECTIONS["agri"]
    if s["daily_cap"] is not None:
        Config.GLOBAL_MAX_ADDS_PER_DAY = int(s["daily_cap"])
    if s["tier_daily"] is not None:
        Config.TIER_DAILY = dict(s["tier_daily"])
    if s["mix"] is not None:
        Config.ACTIVE_MIX = tuple(s["mix"])
    if s["active_quota"] is not None:
        Config.ACTIVE_DAILY_QUOTA = int(s["active_quota"])


class Config:
    IST = pytz.timezone("Asia/Kolkata")
    API_ID = int(os.getenv("API_ID", "0") or 0)
    API_HASH = os.getenv("API_HASH", "")
    BOT_TOKEN = os.getenv("BOT_TOKEN", "")
    MONGO_URI = os.getenv("MONGO_URI", "")
    TARGET_GROUP = os.getenv("TARGET_GROUP", "")
    ADMIN_USERNAME = os.getenv("ADMIN_USERNAME", "").strip()

    INSTANCE_ROLE = os.getenv("INSTANCE_ROLE", "both").lower().strip()
    ENABLE_ADMIN_BOT = os.getenv("ENABLE_ADMIN_BOT", "true").lower() in ("1", "true", "yes")
    INSTANCE_NAME = os.getenv("INSTANCE_ID") or os.getenv("RENDER_SERVICE_NAME") or socket.gethostname()
    INSTANCE_ID = f"{INSTANCE_NAME}-{uuid.uuid4().hex[:6]}"
    STARTUP_DELAY = int(os.getenv("STARTUP_DELAY", "30") or 0)
    TEST_MODE = os.getenv("TEST_MODE", "false").lower() in ("1", "true", "yes")
    SELF_PING_URL = os.getenv("SELF_PING_URL", "").strip()
    ACTIVE_HOURS_IST = os.getenv("ACTIVE_HOURS_IST", "8-23").strip()

    # ---- pacing profiles (bot: `pace safe|fast`, DB system_config.pace) ----
    # safe : 2 adds/session, 150-200s gap, 45 min same-account gap, T1-4 = 2/4/6/8 per day
    # fast : 3 adds/session, 3 sessions/day (=9/ID), 120-180s gap, 3h same-account gap, T1-4 = 3/6/9/9
    # v5.7 — GROUP-LIMIT REALITY: 14-21 Sep ke 60+ floods me se ~90% kisi account ke 6th add-of-the-day pe aaye
    # (SpamBot clean = group ki per-inviter limit ≈ 5/din). T3/T4 cap 9 = roz deewar se takrana → breaker 3×/din,
    # aur 20 Sep Shi REAL limited. Ab har tier max 5/din, session 2 adds, din me 3 sessions (2+2+1) spread.
    PACE_PROFILES = {
        # v5.11 (user, 27 Nov): per account 10/din try karo; group ka ~5th-add throttle clean-flood handler sambhalega
        #   (early flood → 3h rest → retry; 2nd flood → done for today). Kuch din baad review.
        # v5.12 (30 Nov review): 10/din pe 3 din → T4 8 tak aaram se, 9-10 pe agle din flood+limit (Mahaveer/Netaji),
        #   T3 ka 2nd attempt sirf extra flood; FloodWait 1h+ dikhne laga. Beech ka raasta: T4 8, T3 6, T2 4, T1 3.
        "safe": dict(ADDS_PER_SESSION=2, IN_SESSION_GAP=(150, 200), SAME_ACCOUNT_MIN_GAP=90 * 60,
                     TIER_DAILY={1: 3, 2: 4, 3: 6, 4: 8}, TIER_BATCH={1: 1, 2: 2, 3: 2, 4: 2}, GLOBAL_CAP=90),
        "fast": dict(ADDS_PER_SESSION=2, IN_SESSION_GAP=(120, 180), SAME_ACCOUNT_MIN_GAP=150 * 60,
                     TIER_DAILY={1: 3, 2: 4, 3: 6, 4: 8}, TIER_BATCH={1: 1, 2: 2, 3: 2, 4: 2}, GLOBAL_CAP=100),
    }
    GROUP_PER_INVITER_DAILY = int(os.getenv("PER_INVITER_DAILY", "8"))   # hard ceiling per account per IST day (v5.11: 5→10, v5.12: 8)
    PACE = os.getenv("PACE", "safe").strip().lower()
    ADDS_PER_SESSION = 2                    # ek baar connect me max N adds (profile se overwrite)
    IN_SESSION_GAP = (150, 200)             # do adds ke beech
    BETWEEN_ACCOUNTS_GAP = (240, 420)       # account switch gap 4-7 min (v5.7: rounds din bhar spread hon)
    SAME_ACCOUNT_MIN_GAP = 45 * 60          # ek account itne time se pehle dobara nahi
    IDLE_TURN_PROB = 0.15                   # 15% turns "kuch nahi" (irregularity)
    IDLE_TURN_SLEEP = (300, 600)
    GLOBAL_MAX_ADDS_PER_DAY = int(os.getenv("GLOBAL_MAX_ADDS_PER_DAY", "40"))

    # ---- tiers ----
    TIER_DAILY = {1: 3, 2: 4, 3: 6, 4: 8}
    TIER_BATCH = {1: 1, 2: 2, 3: 2, 4: 2}

    @classmethod
    def apply_pace(cls, name: str, cap_override: int | None = None):
        prof = cls.PACE_PROFILES.get(name) or cls.PACE_PROFILES["safe"]
        cls.PACE = name if name in cls.PACE_PROFILES else "safe"
        cls.ADDS_PER_SESSION = prof["ADDS_PER_SESSION"]
        cls.IN_SESSION_GAP = prof["IN_SESSION_GAP"]
        cls.SAME_ACCOUNT_MIN_GAP = prof["SAME_ACCOUNT_MIN_GAP"]
        cls.TIER_DAILY = {t: min(d, cls.GROUP_PER_INVITER_DAILY) for t, d in prof["TIER_DAILY"].items()}
        cls.TIER_BATCH = dict(prof["TIER_BATCH"])
        cls.GLOBAL_MAX_ADDS_PER_DAY = cap_override if cap_override else prof["GLOBAL_CAP"]
    TIER_UP_DAYS = 7
    PROBATION_DAYS = int(os.getenv("PROBATION_DAYS", "2"))     # v5.10: 3 → 2
    # v5.14.4: target mix per pick — Active (online/recently) 50% : Week (last week) 25% : Month (last month/offline) 25%.
    #   Active+Week = 75%, Month = 25%. Sirf inhi 3 buckets ke users add honge (empty/unknown skip).
    ACTIVE_MIX = tuple(int(x) for x in os.getenv("ACTIVE_MIX", "50,25,25").split(","))
    # v5.14.4: 0 = unlimited (koi daily active cap nahi, sirf % mix follow ho). Positive number = daily cap.
    ACTIVE_DAILY_QUOTA = int(os.getenv("ACTIVE_DAILY_QUOTA", "0"))

    # ---------- v5.13 DM / invite-link track (role "dm" accounts only) ----------
    # Privacy-restricted users (add impossible) ko ek personal bilingual DM me group ka invite link.
    # Alag accounts, alag quota (DM = stranger-message limit), add-track se zero overlap.
    DM_ACTIVE_HOURS_IST = os.getenv("DM_ACTIVE_HOURS_IST", "9-21").strip()
    DM_TIER_DAILY = {1: 8, 2: 12, 3: 16, 4: 25}        # per account per IST day
    DM_PER_SESSION = {1: 1, 2: 2, 3: 2, 4: 3}            # ek connect me max DMs
    DM_IN_SESSION_GAP = (360, 720)                        # 6-12 min between DMs (same account)
    DM_SAME_ACCOUNT_MIN_GAP = 40 * 60
    DM_BETWEEN_ACCOUNTS_GAP = (300, 600)
    DM_TIER_UP_DAYS = 3                                   # 3 clean days -> dm_tier+1
    DM_MIN_SCORE = int(os.getenv("DM_MIN_SCORE", "50"))
    DM_RECENT_ONLINE_DAYS = 7
    DM_BREAKER_FLOODS = 2                                 # 2 DM floods / day -> DM track 24h pause
    DM_DEFAULT_LINK = os.getenv("DM_DEFAULT_LINK", "t.me/agriquizworld")
    DM_OPTOUT_WORDS = ("stop", "nahi", "nhi", "no", "block", "mat", "unsubscribe", "spam", "report", "\u0928\u0939\u0940\u0902", "\u092e\u0924")
    # LOCKED by user 01 Dec 2026 — text change sirf user ki approval se. {name} = first name, {link} = per-account invite link.
    # v5.13.1: 4 templates x 3 greetings → rotation (user approved 01 Dec). Wording change sirf user approval se.
    DM_GREETINGS = [("{name} जी नमस्ते,", "Hello {name},"),
                    ("नमस्ते {name} जी,", "Hi {name},"),
                    ("{name} जी, नमस्कार 🙏", "Dear {name},")]
    DM_TEMPLATES = [
        # T1 (original locked)
        "{g_hi}\nअगर आप Agri Supervisor / AFO / ICAR / other agriculture exam की तैयारी में हैं तो यह free quiz group देख लीजिए – रोज़ PYQ‑based quiz, answer key और trick.\n\n"
        "{g_en} if you're preparing for Agri Supervisor / other agriculture exam / AFO / ICAR, check this free quiz group – daily PYQ‑based quiz, answer key & tricks.\n\n"
        "👉 {link}",
        # T2 exam-focused
        "{g_hi}\nAgri Supervisor / AFO / ICAR की तैयारी चल रही है? रोज़ के PYQ‑based quiz, answer key और short tricks के लिए हमारा free Telegram group join कीजिए।\n\n"
        "{g_en} preparing for Agri Supervisor / AFO / ICAR? Join our free Telegram group for daily PYQ‑based quizzes, answer keys and short tricks.\n\n"
        "👉 {link}",
        # T3 result-based
        "{g_hi}\nAgri Quiz World से इस साल के पेपर में बहुत सारे सवाल सीधे मिले – Cane Supervisor 53/65, Rajasthan Agri Supervisor 60/62। अगर आप भी agriculture exam दे रहे हैं तो free quiz group ज़रूर देखें।\n\n"
        "{g_en} many questions from this year's papers came straight from Agri Quiz World – Cane Supervisor 53/65, Rajasthan Agri Supervisor 60/62. If you're preparing for any agriculture exam, do check the free quiz group.\n\n"
        "👉 {link}",
        # T4 friendly
        "{g_hi}\nमैं भी agriculture exams की तैयारी कर रहा हूँ। एक free Telegram group है जहाँ रोज़ quiz, PYQ और answer key मिलती है – आपको भी useful लगेगा।\n\n"
        "{g_en} I'm also preparing for agriculture exams. There's a free Telegram group with daily quizzes, PYQs and answer keys – thought it might help you too.\n\n"
        "👉 {link}",
    ]
    DM_TEMPLATE = DM_TEMPLATES[0]
    # v5.13.1: DM ke 1-3 min baad chat sirf apni side se delete (revoke=False) — chat list saaf rahe. Reply aa gaya ho to delete NAHI.
    DM_DELETE_AFTER = (60, 180)
    # ---- v5.14 WARM-UP (naye accounts: 7 din educational chat partner ke saath + 1 channel/din join, phir add-track) ----
    WARMUP_DAYS = int(os.getenv("WARMUP_DAYS", "7"))
    WARMUP_ACTIVE_HOURS_IST = os.getenv("WARMUP_ACTIVE_HOURS_IST", "9-21")
    WARMUP_SESSIONS_PER_DAY = 3                 # ~subah / dopahar / shaam
    WARMUP_SESSION_GAP = (2 * 3600, 4 * 3600)   # sessions ke beech
    WARMUP_LINE_GAP = (20, 110)                 # ek message se agle tak (padhna + type karna)
    # v5.10 recovery: limit clear hone pe tier wahi (limit pe pehle hi -1 ho chuka) — T1 reset sirf flagged/repeat-offender
    #   (2+ limits in REPEAT_WINDOW_DAYS). Pehle: har clear → T1 + 3 din probation → T4 wapas 3 hafte = ~10 adds/din loss.
    REPEAT_WINDOW_DAYS = 30

    # ---- flood / limit handling ----
    GROUP_THROTTLE_REST_HOURS = 3
    # v5.9 target quality scoring: score < QUALITY_MIN → 'low_quality' (peeche; queue khali ho tabhi uthte hain)
    QUALITY_MIN = int(os.getenv("QUALITY_MIN", "30"))
    # v5.9.3 source quarantine thresholds (Agriversex: 18% success, 25 floods/38 tried → PeerFlood magnet)
    SOURCE_MIN_RATE = float(os.getenv("SOURCE_MIN_RATE", "0.35"))
    SOURCE_FLOOD_MIN = int(os.getenv("SOURCE_FLOOD_MIN", "5"))
    SOURCE_MAX_FLOOD_RATE = float(os.getenv("SOURCE_MAX_FLOOD_RATE", "0.20"))
    SCORER_PER_ROUND = int(os.getenv("SCORER_PER_ROUND", "1500"))        # harvester round me kitne purane docs score karein
    UNKNOWN_FLOOD_REST_HOURS = 24
    FLAGGED_RECHECK_HOURS = 24
    # ---- ADVOCATE agent (auto SpamBot complaint, human-like) ----
    ADVOCATE_ENABLED = os.getenv("ADVOCATE_ENABLED", "true").lower() == "true"
    ADVOCATE_MIN_DELAY_H = (3, 20)          # flag/limit ke baad itne ghante ruk ke complaint (insaan turant nahi karta)
    ADVOCATE_RETRY_DAYS = 5                 # pehli complaint ke 5 din baad bhi flagged → doosri (alag wording)
    ADVOCATE_MAX_ATTEMPTS = 3               # ek account pe max 3 complaints (usse zyada spam lagta hai)
    ADVOCATE_HOURS_IST = (9, 22)            # sirf din me (raat 4 baje complaint = bot)
    LIMITED_BUFFER_HOURS = 2
    BREAKER_WINDOW_SECONDS = 3600
    BREAKER_FLOOD_COUNT = 2
    BREAKER_CLEAN_COUNT = 5                 # v5.9.3: clean-verdict floods needed to trip (1h pause)
    CLEAN_FLOOD_RETRY_HOURS = float(os.getenv("CLEAN_FLOOD_RETRY_HOURS", "3"))   # v5.9.4: pehla early clean flood → itne ghante rest, phir retry
    BREAKER_PAUSE_HOURS = 12
    HEALTH_CHECK_HOURS = 12

    # ---- harvester (bandwidth-aware) ----
    HARVEST_INITIAL_LIMIT = int(os.getenv("HARVEST_INITIAL_LIMIT", "1000"))
    HARVEST_MAX_NEW_PER_RUN = int(os.getenv("HARVEST_MAX_NEW_PER_RUN", "2000"))
    HARVEST_DEEP_PER_RUN = int(os.getenv("HARVEST_DEEP_PER_RUN", "3000"))      # v5.8: purane messages per round (active posters)
    HARVEST_INTERVAL_SECONDS = int(os.getenv("HARVEST_INTERVAL_SECONDS", "10800"))
    QUEUE_TARGET_PENDING = int(os.getenv("QUEUE_TARGET_PENDING", "1500"))
    CHANNEL_FAIL_LIMIT = 3

    # ---- locking ----
    LOCK_TTL_SECONDS = 3 * 60
    LOCK_HEARTBEAT_SECONDS = 60
    PROCESSING_STALE_SECONDS = 30 * 60

    # ---- v5.18 service-message cleanup (join / invite / leave / revoke clutter) ----
    # Admin/owner account from accounts_pool deletes target groups' service messages on a short poll.
    # Default account = owner (8787291649, creator/admin with delete_messages on general group).
    SERVICE_CLEANUP_ENABLED = os.getenv("SERVICE_CLEANUP_ENABLED", "true").lower() in ("1", "true", "yes")
    SERVICE_CLEANUP_ACCOUNTS = tuple(x.strip() for x in os.getenv("SERVICE_CLEANUP_ACCOUNT", "8787291649").split(",") if x.strip())
    SERVICE_CLEANUP_INTERVAL = max(20, int(os.getenv("SERVICE_CLEANUP_INTERVAL", "45")))
    SERVICE_CLEANUP_LOOKBACK = max(10, min(500, int(os.getenv("SERVICE_CLEANUP_LOOKBACK", "80"))))

    @classmethod
    def validate(cls):
        missing = [k for k in ("API_ID", "API_HASH", "MONGO_URI", "TARGET_GROUP") if not getattr(cls, k)]
        if missing:
            logger.error(f"❌ Missing ENV: {', '.join(missing)}")
        if cls.INSTANCE_ROLE not in ("both", "harvester", "injector"):
            cls.INSTANCE_ROLE = "both"
        logger.info(f"🏷️ VERSION={VERSION}")
        logger.info(f"🆔 INSTANCE={cls.INSTANCE_ID} | ROLE={cls.INSTANCE_ROLE} | ADMIN_BOT={cls.ENABLE_ADMIN_BOT} | CAP={cls.GLOBAL_MAX_ADDS_PER_DAY}/day")
        if cls.TEST_MODE:
            logger.warning("🧪 TEST_MODE=true -> DRY RUN, koi add nahi hoga")


Config.validate()

DEAD_SESSION_ERRORS = (AuthKeyDuplicatedError, AuthKeyUnregisteredError, SessionRevokedError,
                       UserDeactivatedError, UserDeactivatedBanError, PhoneNumberBannedError)
SKIP_USER_ERRORS = (UserPrivacyRestrictedError, UserNotMutualContactError, UserChannelsTooMuchError,
                    UserKickedError, UserBannedInChannelError)

is_engine_running = False
background_tasks: list = []


def now_ts() -> float:
    return time.time()


def ist(ts) -> str:
    return datetime.fromtimestamp(ts, Config.IST).strftime("%d %b %H:%M") if ts else "-"


def rnd(rng) -> int:
    return random.randint(*rng)


_DEVICES = [
    ("Samsung SM-A515F", "Android 13", "10.14.5"), ("Xiaomi Redmi Note 11", "Android 12", "10.12.0"),
    ("Google Pixel 6a", "Android 14", "10.15.1"), ("OnePlus Nord CE 2", "Android 13", "10.13.2"),
    ("Realme RMX3521", "Android 12", "10.11.1"), ("Vivo V2109", "Android 13", "10.14.5"),
    ("OPPO CPH2239", "Android 12", "10.12.0"), ("Motorola moto g52", "Android 13", "10.13.2"),
    ("Samsung SM-M336B", "Android 14", "10.15.1"), ("Xiaomi POCO X4 Pro", "Android 13", "10.14.5"),
]


def make_client(session_string: str, account_id: str = "") -> TelegramClient:
    dev, sysv, appv = _DEVICES[sum(map(ord, account_id)) % len(_DEVICES)] if account_id else _DEVICES[0]
    return TelegramClient(StringSession(session_string), Config.API_ID, Config.API_HASH,
                          connection_retries=3, retry_delay=5, auto_reconnect=False,
                          device_model=dev, system_version=sysv, app_version=appv,
                          lang_code="en", system_lang_code="en-IN")


# ==========================================================
# DATABASE
# ==========================================================
class Database:
    def __init__(self, uri: str, db_name: str = "telegram_automation"):
        self.uri, self.db_name, self.client = uri, db_name, None

    async def connect(self):
        self.client = AsyncIOMotorClient(self.uri, serverSelectionTimeoutMS=8000)
        self.db = self.client[self.db_name]
        self.accounts_pool = self.db["accounts_pool"]
        self.system_config = self.db["system_config"]
        self.events = self.db["events"]              # audit log (adds, floods, state changes)
        self.errors = self.db["errors"]
        self.agent_state = self.db["agent_state"]
        for k, s in SECTIONS.items():
            if k == "agri":
                self.scraped_queue = self.db[s["queue"]]
                self.master_blacklist = self.db[s["blacklist"]]
                self.harvest_state = self.db[s["harvest_state"]]
                self.source_stats = self.db[s["source_stats"]]
                self.blocked_users = self.db[s["blocked"]]
            else:
                self.general_scraped_queue = self.db[s["queue"]]
                self.general_blacklist = self.db[s["blacklist"]]
                self.general_harvest_state = self.db[s["harvest_state"]]
                self.general_source_stats = self.db[s["source_stats"]]
                self.general_blocked_users = self.db[s["blocked"]]
        set_active_section("agri")
        await self.client.admin.command("ping")
        logger.info("✅ Connected to MongoDB")
        _h = MongoErrorHandler(); _h.setLevel(logging.WARNING); _h.setFormatter(logging.Formatter("%(message)s")); logging.getLogger().addHandler(_h)
        await self._ensure_indexes()
        await self.system_config.update_one({"_id": "config"},
                                            {"$setOnInsert": {"source_channels": [], "is_paused": False}}, upsert=True)
        await self.system_config.update_one(
            {"_id": "general_config"},
            {"$setOnInsert": {
                "section": "general", "target": SECTIONS["general"]["target"],
                "source_channels": GENERAL_SOURCES, "is_paused": False,
                "daily_cap": SECTIONS["general"]["daily_cap"],
                # Mongo field names must be strings; runtime Config.TIER_DAILY keeps int tier keys.
                "tier_daily": {str(k): int(v) for k, v in SECTIONS["general"]["tier_daily"].items()},
                "active_mix": list(SECTIONS["general"]["mix"]),
                "active_quota": SECTIONS["general"]["active_quota"],
                "mix_preset_ver": "5.15-general", "pace": "safe",
            }},
            upsert=True,
        )

    async def _ensure_indexes(self):
        async def idx(col, keys, **kw):
            try:
                await col.create_index(keys, **kw)
            except Exception as e:
                if getattr(e, "code", None) == 86:
                    name = "_".join(f"{k}_{v}" for k, v in keys)
                    try:
                        await col.drop_index(name)
                        await col.create_index(keys, **kw)
                        return
                    except Exception as e2:
                        e = e2
                logger.warning(f"Index {col.name} {keys}: {str(e)[:100]}")
        await idx(self.accounts_pool, [("account_id", ASCENDING)], unique=True)
        await idx(self.accounts_pool, [("state", ASCENDING), ("locked_by", ASCENDING)])
        await idx(self.scraped_queue, [("user_id", ASCENDING)], unique=True)
        await idx(self.scraped_queue, [("status", ASCENDING), ("_id", ASCENDING)])
        await idx(self.master_blacklist, [("user_id", ASCENDING)], unique=True)
        await idx(self.master_blacklist, [("added_at", ASCENDING)])
        await idx(self.blocked_users, [("user_id", ASCENDING)], unique=True)
        await idx(self.source_stats, [("channel", ASCENDING)], unique=True)
        await idx(self.scraped_queue, [("status", ASCENDING), ("score", DESCENDING), ("_id", ASCENDING)], name="quality_pick")   # v5.9
        await idx(self.harvest_state, [("channel", ASCENDING)], unique=True)
        await idx(self.general_scraped_queue, [("user_id", ASCENDING)], unique=True)
        await idx(self.general_scraped_queue, [("status", ASCENDING), ("_id", ASCENDING)])
        await idx(self.general_blacklist, [("user_id", ASCENDING)], unique=True)
        await idx(self.general_blocked_users, [("user_id", ASCENDING)], unique=True)
        await idx(self.general_source_stats, [("channel", ASCENDING)], unique=True)
        await idx(self.general_harvest_state, [("channel", ASCENDING)], unique=True)
        await idx(self.events, [("t", ASCENDING)], expireAfterSeconds=30 * 86400)
        await idx(self.errors, [("t", ASCENDING)], expireAfterSeconds=7 * 86400)

    def col(self, kind: str):
        return getattr(self, active_section()[kind])

    async def disconnect(self):
        if self.client:
            self.client.close()


db = Database(Config.MONGO_URI)


async def log_event(kind: str, account_id: str = "", **data):
    try:
        await db.events.insert_one({"t": now_ts(), "kind": kind, "acc": account_id, "inst": Config.INSTANCE_ID, "section": active_key(), **data})
    except Exception:
        pass


class MongoErrorHandler(logging.Handler):
    """WARNING+ logs → db.errors (TTL 7d) taaki agents Render ke bahar se errors padh sakein."""
    def emit(self, record):
        try:
            if not db.client:
                return
            msg = self.format(record)
            if "engine" not in record.name and record.levelno < logging.ERROR:
                return
            asyncio.get_event_loop().create_task(db.errors.insert_one({
                "t": now_ts(), "level": record.levelname, "logger": record.name, "msg": msg[:1500],
                "inst": Config.INSTANCE_ID, "version": VERSION,
                "exc": (record.exc_text or "")[:3000] if record.exc_info else ""}))
        except Exception:
            pass


async def heartbeat(loop_name: str, **extra):
    try:
        await db.system_config.update_one({"_id": "heartbeat"}, {"$set": {
            f"{loop_name}_at": now_ts(), f"{loop_name}_inst": Config.INSTANCE_ID, "version": VERSION, **extra}}, upsert=True)
    except Exception:
        pass


# ==========================================================
# ACCOUNT STATE MACHINE
# ==========================================================
STATE_ACTIVE, STATE_RESTING, STATE_LIMITED, STATE_FLAGGED, STATE_PROBATION, STATE_DEAD = \
    "active", "resting", "limited", "flagged", "probation", "session_dead"
STATE_WARMING = "warming"      # v5.14: warm-up me — na add, na harvest, na DM
ADD_CAPABLE = (STATE_ACTIVE, STATE_PROBATION, STATE_RESTING)     # resting -> rest_until pass hone pe
HARVEST_CAPABLE = (STATE_ACTIVE, STATE_PROBATION, STATE_RESTING, STATE_LIMITED, STATE_FLAGGED)


def _lock_free() -> dict:
    return {"$or": [{"locked_by": None}, {"locked_by": {"$exists": False}},
                    {"locked_at": {"$lt": now_ts() - Config.LOCK_TTL_SECONDS}}]}


async def claim_account(extra: dict, sort_field: str):
    return await db.accounts_pool.find_one_and_update(
        {"$and": [extra, _lock_free(), {"duplicate": {"$ne": True}}]},
        {"$set": {"locked_by": Config.INSTANCE_ID, "locked_at": now_ts()}},
        sort=[(sort_field, ASCENDING)], return_document=ReturnDocument.AFTER)


async def release_account(account_id: str):
    await db.accounts_pool.update_one({"account_id": account_id, "locked_by": Config.INSTANCE_ID},
                                      {"$set": {"locked_by": None, "locked_at": 0}})


async def release_all_my_locks():
    await db.accounts_pool.update_many({"locked_by": Config.INSTANCE_ID}, {"$set": {"locked_by": None, "locked_at": 0}})


async def lock_heartbeat(account_id: str):
    try:
        while True:
            await asyncio.sleep(Config.LOCK_HEARTBEAT_SECONDS)
            await db.accounts_pool.update_one({"account_id": account_id, "locked_by": Config.INSTANCE_ID},
                                              {"$set": {"locked_at": now_ts()}})
    except asyncio.CancelledError:
        pass


async def set_state(account_id: str, state: str, reason: str = "", **extra):
    upd = {"state": state, "state_reason": reason[:200], "state_since": now_ts(), **extra}
    prev = await db.accounts_pool.find_one_and_update({"account_id": account_id}, {"$set": upd}, projection={"state": 1})
    frm = (prev or {}).get("state", "?")
    if frm == state:
        return  # no-op (recheck confirmed same state) — no event, state_since already refreshed
    logger.info(f"🔁 {account_id} {frm} → {state.upper()} {('(' + reason[:80] + ')') if reason else ''}")
    await log_event("state", account_id, frm=frm, to=state, state=state, reason=reason[:200])


async def mark_session_dead(account_id: str, reason: str):
    await set_state(account_id, STATE_DEAD, reason, locked_by=None, locked_at=0, dead_at=now_ts())
    await notify_admin(f"💀 SESSION DEAD `{account_id}`\n{reason[:200]}\n\nYe sach me revoke hui hai — nayi string chahiye, phir `revive {account_id}`.")


async def migrate_legacy_statuses():
    """v4 'status' field -> v5 'state'. Ek baar chalta hai, idempotent."""
    cur = db.accounts_pool.find({"state": {"$exists": False}})
    async for a in cur:
        old = a.get("status", "ready")
        extra_set = {}
        err = str(a.get("last_error", ""))
        if old == "dead" and "SpamBot" in err:
            st, why = STATE_FLAGGED, "migrated: number flagged by SpamBot"
            extra_set["flagged_recheck_at"] = now_ts() + random.randint(1800, 7200)
        elif old == "dead":
            st, why = STATE_DEAD, "migrated: " + err
        elif a.get("limited_until") and a["limited_until"] > now_ts():
            st, why = STATE_LIMITED, "migrated: " + err
        elif old == "cooling":
            st, why = STATE_RESTING, "migrated: " + err
        else:
            st, why = STATE_ACTIVE, "migrated"
        await db.accounts_pool.update_one({"account_id": a["account_id"]}, {"$set": {**extra_set, 
            "state": st, "state_reason": why, "state_since": now_ts(),
            "tier": a.get("tier", 2), "rest_until": a.get("cooldown_until", 0) if st == STATE_RESTING else 0,
            "strikes": a.get("limit_strikes", 0), "clean_since": now_ts(), "last_used": a.get("last_add_time") or 0,
        }})
        logger.info(f"🧬 migrated {a['account_id']}: {old} → {st}")


async def dedupe_identities():
    """Har session ka asli tg_user_id nikaalo; ek user ki 2 entries ho to doosri disable."""
    seen: dict[int, str] = {}
    async for a in db.accounts_pool.find({"state": {"$ne": STATE_DEAD}}).sort("account_id", 1):
        acc = a["account_id"]
        uid = a.get("tg_user_id")
        if not uid:
            c = make_client(a["session_string"], acc)
            try:
                await c.connect()
                if not await c.is_user_authorized():
                    await mark_session_dead(acc, "not authorized at identity check")
                    continue
                me = await c.get_me()
                uid = me.id
                await db.accounts_pool.update_one({"account_id": acc}, {"$set": {
                    "tg_user_id": me.id, "phone": me.phone, "first_name": me.first_name, "tg_username": me.username}})
            except DEAD_SESSION_ERRORS as e:
                await mark_session_dead(acc, f"{type(e).__name__}")
                continue
            except Exception as e:
                logger.warning(f"identity check {acc}: {type(e).__name__}: {e}")
                continue
            finally:
                try:
                    await c.disconnect()
                except Exception:
                    pass
            await asyncio.sleep(2)
        if uid in seen:
            await db.accounts_pool.update_one({"account_id": acc}, {"$set": {"duplicate": True, "duplicate_of": seen[uid]}})
            logger.error(f"👥 DUPLICATE: `{acc}` is the same Telegram user as `{seen[uid]}` → disabled")
            await notify_admin(f"👥 `{acc}` aur `{seen[uid]}` EK HI Telegram account hain (id {uid}). `{acc}` disable kar diya — ek account 2 sessions se kabhi mat chalao. Isko pool se delete kar do.")
        else:
            seen[uid] = acc
            if a.get("duplicate"):
                await db.accounts_pool.update_one({"account_id": acc}, {"$unset": {"duplicate": "", "duplicate_of": ""}})


# ==========================================================
# SPAMBOT — account ka asli haal padho
# ==========================================================
_LIMITED_RE = re.compile(r"limited until (\d{1,2} \w+ \d{4}), (\d{1,2}:\d{2}) UTC", re.I)


async def ask_spambot(client: TelegramClient) -> dict:
    """{"verdict": ok|limited|flagged|unknown, "until": ts|None, "text": str}"""
    try:
        try:
            await client.send_message("SpamBot", "/start")
        except YouBlockedUserError:
            # v5.7.4: Paddy 03-23 Sep — account ne SpamBot block kar rakha tha → 20 din tak verdict/recheck/complaint sab atka.
            await client(UnblockRequest(await client.get_entity("SpamBot")))
            await asyncio.sleep(random.uniform(2, 4))
            await client.send_message("SpamBot", "/start")
        await asyncio.sleep(random.uniform(4, 7))
        msgs = await client.get_messages("SpamBot", limit=3)
        text = " ".join((m.message or "") for m in msgs if m and not m.out)
        low = text.lower()
        if "no limits" in low or "free as a bird" in low:
            return {"verdict": "ok", "until": None, "text": text[:400]}
        m = _LIMITED_RE.search(text)
        if m:
            dt = datetime.strptime(f"{m.group(1)} {m.group(2)}", "%d %b %Y %H:%M").replace(tzinfo=pytz.utc)
            return {"verdict": "limited", "until": dt.timestamp(), "text": text[:400]}
        if "harsh response" in low or "some phone numbers" in low:
            return {"verdict": "flagged", "until": None, "text": text[:400]}
        if "limited" in low:
            return {"verdict": "limited", "until": None, "text": text[:400]}
        return {"verdict": "unknown", "until": None, "text": text[:400]}
    except Exception as e:
        return {"verdict": "unknown", "until": None, "text": f"spambot failed: {type(e).__name__}: {e}"}


# ============================================================================
# ADVOCATE AGENT — SpamBot complaint, human-like
# Flow (observed live): /start → [Submit a complaint] → [No, I'll never do any of this!] → free text → "successfully submitted"
# Human traits: waits hours (not instant), only daytime IST, typing indicator + reading pauses,
#               personal wording per account (name, profile), never same text twice, max 3 attempts, 5-day gaps.
# ============================================================================
_ADV_OPENERS = [
    "Hi, I think my account got limited by mistake.",
    "Hello, my account has been restricted and I don't understand why.",
    "Namaste, I'm writing because my account is showing limits.",
    "Hi team, I noticed my account is limited since a few days.",
    "Hello. I'm a regular user and my account suddenly got restricted.",
]
_ADV_CONTEXT = [
    "I'm from an agriculture background and I mostly use Telegram for our farming and agri quiz study group with friends and classmates.",
    "I use Telegram mainly to stay in touch with my agriculture college friends and share quiz questions in our study group.",
    "I'm a student of agriculture, I use this account for our small quiz group where we share farming MCQs and notes.",
    "I mostly talk to family and my agri study group here. We share daily quiz and exam preparation material.",
    "This is my personal number. I use it for our farming community group and for chatting with friends.",
]
_ADV_ADMIT = [
    "I did add a few friends and classmates to our group recently, maybe that looked suspicious. I didn't intend to spam anyone.",
    "Recently I added some people I know to our study group, maybe that triggered it. I'm sorry if it bothered anyone.",
    "I added a few known people to the group who are interested in agri exams. If that was too many at once, I apologise.",
    "I invited some friends to our quiz group in the last few days. I didn't know that could cause a problem.",
    "Maybe adding a few members to our agri group caused this. It was not advertising or promotion, just study material.",
]
_ADV_CLOSE = [
    "Please review my account, I'll be careful from now on. Thank you.",
    "Kindly check and remove the limit if possible. I will not repeat this. Thanks a lot.",
    "Please have a look. I really need this account for my studies. Thank you for your time.",
    "Request you to please lift the restriction. I'll follow the rules. Thanks.",
    "Please help me with this, I'm not a spammer. Thank you.",
]


def _advocate_text(account: dict, attempt: int) -> str:
    rnd_ = random.Random(f"{account.get('account_id')}-{attempt}-{int(now_ts() // 86400)}")
    name = (account.get("first_name") or "").strip()
    parts = [rnd_.choice(_ADV_OPENERS)]
    if name and rnd_.random() < 0.6:
        parts[0] = parts[0].rstrip(".") + f". My name is {name}."
    parts.append(rnd_.choice(_ADV_CONTEXT))
    parts.append(rnd_.choice(_ADV_ADMIT))
    if attempt >= 2:
        parts.append(rnd_.choice([
            "I had submitted a complaint a few days ago but the limit is still there, so writing again.",
            "This is my second request, the restriction is still active. Please check once more.",
        ]))
    parts.append(rnd_.choice(_ADV_CLOSE))
    text = " ".join(parts)
    # light human imperfections: occasional lowercase start of a sentence / double space
    if rnd_.random() < 0.3:
        text = text.replace(". I ", ".  I ", 1)
    if rnd_.random() < 0.25:
        text = text.replace("Thank you", "Thankyou", 1)
    return text


async def _adv_type(client: TelegramClient, text: str):
    """typing indicator proportional to length, like a person on a phone (~25-40 chars/sec burst, with pauses)."""
    try:
        async with client.action("SpamBot", "typing"):
            await asyncio.sleep(min(45, max(6, len(text) / random.uniform(4.5, 7.0))))
    except Exception:
        await asyncio.sleep(random.uniform(6, 12))


async def _adv_click(client: TelegramClient, msg, label_part: str) -> bool:
    if not msg or not msg.buttons:
        return False
    for row in msg.buttons:
        for b in row:
            if label_part.lower() in (b.text or "").lower():
                await asyncio.sleep(random.uniform(2.5, 6.0))   # reading the options
                await b.click()
                return True
    return False


async def advocate_complain(client: TelegramClient, account: dict, attempt: int) -> tuple[bool, str]:
    """Run the SpamBot complaint conversation. Returns (submitted, note)."""
    acc = account["account_id"]
    try:
        await client.send_message("SpamBot", "/start")
        await asyncio.sleep(random.uniform(5, 9))
        m = (await client.get_messages("SpamBot", limit=1))[0]
        low = (m.message or "").lower()
        if "no limits" in low or "free as a bird" in low:
            return False, "already clean"
        if not await _adv_click(client, m, "complaint"):
            # limited-until variants: "This is a mistake" (older) / "I was wrong, please release me now" (Sep 2026, moderator-confirmed)
            clicked = await _adv_click(client, m, "mistake") or await _adv_click(client, m, "release me") or await _adv_click(client, m, "i was wrong")
            if not clicked:
                return False, f"no complaint button: {[[b.text for b in r] for r in (m.buttons or [])]}"
            await asyncio.sleep(random.uniform(4, 7))
            m = (await client.get_messages("SpamBot", limit=1))[0]
            low2 = (m.message or "").lower()
            if "submitted" in low2 or "thank" in low2 or "reviewed" in low2:
                return True, (m.message or "")[:120]   # some flows accept immediately
            if "isn't possible" in low2 or "isn’t possible" in low2 or "will be lifted" in low2:
                # moderator-confirmed limit: Telegram koi complaint accept nahi karta → auto-release ka wait; dobara try = bot jaisa
                return False, "NOT_APPEALABLE: " + (m.message or "")[:100]
            if not (await _adv_click(client, m, "yes") or await _adv_click(client, m, "never") or await _adv_click(client, m, "no,")):
                return False, f"no follow-up button: {[[b.text for b in r] for r in (m.buttons or [])]} | {(m.message or '')[:60]}"
        await asyncio.sleep(random.uniform(4, 8))
        m = (await client.get_messages("SpamBot", limit=1))[0]
        low3 = (m.message or "").lower()
        if "details" not in low3 and "write" not in low3:
            if not (await _adv_click(client, m, "never") or await _adv_click(client, m, "no,")):
                return False, f"no 'never' button: {[[b.text for b in r] for r in (m.buttons or [])]} | {(m.message or '')[:60]}"
        await asyncio.sleep(random.uniform(5, 10))   # reading "write me some details"
        m = (await client.get_messages("SpamBot", limit=1))[0]
        if "details" not in (m.message or "").lower() and "write" not in (m.message or "").lower():
            return False, f"unexpected prompt: {(m.message or '')[:80]} | buttons {[[b.text for b in r] for r in (m.buttons or [])]}"
        text = _advocate_text(account, attempt)
        await _adv_type(client, text)
        await client.send_message("SpamBot", text)
        await asyncio.sleep(random.uniform(5, 9))
        m = (await client.get_messages("SpamBot", limit=1))[0]
        ok = "submitted" in (m.message or "").lower() or "thank" in (m.message or "").lower()
        return ok, (m.message or "")[:120]
    except Exception as e:
        return False, f"{type(e).__name__}: {str(e)[:100]}"


async def advocate_tick(client: TelegramClient, account: dict, verdict: str) -> None:
    """Called from health sweep when an account is still flagged/limited. Decides if a complaint is due, then files it."""
    if not Config.ADVOCATE_ENABLED or verdict not in ("flagged", "limited"):
        return
    acc = account["account_id"]
    h = datetime.now(Config.IST).hour
    if not (Config.ADVOCATE_HOURS_IST[0] <= h < Config.ADVOCATE_HOURS_IST[1]):
        return
    adv = account.get("advocate") or {}
    attempts = int(adv.get("attempts", 0))
    if attempts >= Config.ADVOCATE_MAX_ATTEMPTS:
        return
    if float(adv.get("not_appealable_until") or 0) > now_ts():
        return   # moderator-confirmed limit: complaint possible hi nahi, wait for auto-release
    last = float(adv.get("last_at") or 0)
    # v5.6.1: anchor = jab account PEHLI baar flagged/limited hua (advocate.flagged_at), state_since nahi —
    # state_since har health re-check pe refresh hota tha → first_due aage khiskta rehta tha, complaint kabhi due nahi hoti thi (Satyam 16-17 Sep).
    anchor = float(adv.get("flagged_at") or 0)
    if not anchor:
        anchor = float(account.get("state_since") or now_ts())
        await db.accounts_pool.update_one({"account_id": acc}, {"$set": {"advocate.flagged_at": anchor}})
    if last and now_ts() - last < 6 * 3600 and not adv.get("last_ok"):
        return   # pichhla try fail hua → 6h backoff (har 30 min /start bhejna bot jaisa hai)
    if attempts == 0:
        # first complaint: random 3-20h after the flag, but ADVOCATE_HOURS ke andar; persisted so it's stable across sweeps
        due = adv.get("first_due")
        if not due:
            due = anchor + random.uniform(*Config.ADVOCATE_MIN_DELAY_H) * 3600
            await db.accounts_pool.update_one({"account_id": acc}, {"$set": {"advocate.first_due": due}})
        if now_ts() < float(due):
            return
    else:
        if now_ts() - last < Config.ADVOCATE_RETRY_DAYS * 86400:
            return
    # also skip if user manually complained recently (a "submitted" reply in last 3 days from any client)
    try:
        for m in await client.get_messages("SpamBot", limit=15):
            if (not m.out) and "successfully submitted" in (m.message or "").lower() and m.date.timestamp() > now_ts() - 3 * 86400:
                await db.accounts_pool.update_one({"account_id": acc}, {"$set": {"advocate.last_at": m.date.timestamp(), "advocate.attempts": max(1, attempts)}})
                logger.info(f"🧑‍⚖️ {acc}: complaint already submitted {ist(m.date.timestamp())} (manual) — skip")
                return
    except Exception:
        pass
    ok, note = await advocate_complain(client, account, attempts + 1)
    upd = {"advocate.last_at": now_ts(), "advocate.attempts": attempts + (1 if ok else 0),
           "advocate.last_result": note[:120], "advocate.last_ok": ok}
    if note.startswith("NOT_APPEALABLE"):
        # is limit-episode me dobara try mat karo (clear hone pe apply_verdict advocate.* reset karta hai)
        upd["advocate.not_appealable_until"] = float(account.get("limited_until") or 0) or now_ts() + 3 * 86400
    await db.accounts_pool.update_one({"account_id": acc}, {"$set": upd})
    await log_event("advocate", acc, ok=ok, attempt=attempts + 1, note=note[:120])
    if note.startswith("NOT_APPEALABLE") and not (account.get("advocate") or {}).get("not_appealable_until"):
        await notify_admin(f"🧑‍⚖️ ADVOCATE: `{acc}` ({account.get('first_name', '')}) ki limit moderator-confirmed hai — SpamBot complaint accept nahi karta. Auto-release {ist(float(account.get('limited_until') or 0))} IST. Dobara try nahi karunga.")
    if ok:
        logger.info(f"🧑‍⚖️ {acc}: complaint #{attempts + 1} submitted")
        await notify_admin(f"🧑‍⚖️ ADVOCATE: `{acc}` ({account.get('first_name', '')}) ke liye SpamBot complaint #{attempts + 1} submit ki.\n_{note[:100]}_")
    else:
        logger.warning(f"🧑‍⚖️ {acc}: complaint failed: {note}")


async def apply_verdict(account_id: str, info: dict, context: str) -> str:
    """SpamBot verdict -> state transition. Returns new state."""
    a = await db.accounts_pool.find_one({"account_id": account_id}) or {}
    v = info["verdict"]
    base = {"spambot_text": info["text"], "spambot_checked_at": now_ts()}

    if v == "limited":
        until = info["until"] or (now_ts() + 48 * 3600)
        already = a.get("state") == STATE_LIMITED
        strikes = a.get("strikes", 0) + (0 if already else 1)
        # v5.8.2: tier sirf NAYI limit pe girao; health_sweep ke re-check pe (same episode) dobara mat girao
        tier = a.get("tier", 2) if already else max(1, a.get("tier", 2) - 1)
        await set_state(account_id, STATE_LIMITED, f"{context}; till {ist(until)}", limited_until=until,
                        strikes=strikes, tier=tier, clean_since=0, **base)
        if not already:
            # v5.10: repeat-offender window ke liye timestamps
            await db.accounts_pool.update_one({"account_id": account_id}, {"$push": {"limit_times": {"$each": [now_ts()], "$slice": -10}},
                                                                            "$set": {"tier_before_limit": a.get("tier", 2)}})
            await attribute_limit_to_sources(account_id)   # v5.9
            await notify_admin(f"⛔ `{account_id}` LIMITED till *{ist(until)} IST* (strike #{strikes}, tier→{tier})\n{context}")
        return STATE_LIMITED

    if v == "flagged":
        await set_state(account_id, STATE_FLAGGED, f"{context}; number flagged", tier=1, clean_since=0,
                        flagged_recheck_at=now_ts() + Config.FLAGGED_RECHECK_HOURS * 3600, **base)
        if a.get("state") != STATE_FLAGGED:
            await notify_admin(f"🚩 `{account_id}` FLAGGED (SpamBot: harsh response). Add band, harvest chalu. Har 24h re-check; clear hote hi khud wapas.\nTip: is account se SpamBot me 'submit a complaint' karo.")
        return STATE_FLAGGED

    if v == "ok":
        prev = a.get("state")
        if prev in (STATE_LIMITED, STATE_FLAGGED):
            # v5.10 fast recovery: limited → tier wahi rakho (limit pe -1 ho chuka: T4→T3), short probation;
            #   flagged ya 30 din me 2+ limits (repeat offender) → T1.
            recent = [t for t in (a.get("limit_times") or []) if t > now_ts() - Config.REPEAT_WINDOW_DAYS * 86400]
            repeat = len(recent) >= 2
            tier = 1 if (prev == STATE_FLAGGED or repeat) else max(1, int(a.get("tier") or 1))
            why = "flagged" if prev == STATE_FLAGGED else f"{len(recent)} limits/{Config.REPEAT_WINDOW_DAYS}d" if repeat else "fast recovery"
            await set_state(account_id, STATE_PROBATION, f"cleared after {prev} ({why})", tier=tier, limited_until=0,
                            probation_until=now_ts() + Config.PROBATION_DAYS * 86400, clean_since=now_ts(),
                            rest_until=0, daily_adds=0, **base)
            await db.accounts_pool.update_one({"account_id": account_id}, {"$unset": {"advocate.flagged_at": "", "advocate.first_due": "", "advocate.not_appealable_until": ""}})
            await notify_admin(f"✅ `{account_id}` clear ho gaya ({prev} → probation T{tier}, {why}, {Config.PROBATION_DAYS} din)")
            return STATE_PROBATION
        if context.startswith("flood"):
            # clean account pe flood = group per-inviter throttle YA kharab target. v5.8.3: agle window tak rest.
            # v5.9.4 (user: "resting itna zyada na lage, 50+/din chahiye"): agar throttle JALDI aayi (account ke aaj ke adds
            #   tier-limit se 2+ kam) aur aaj ka PEHLA clean flood hai → sirf CLEAN_FLOOD_RETRY_HOURS rest, phir wapas kaam pe.
            #   Dusra clean flood usi din, ya 4th/5th add pe throttle (= asli group limit) → done for today (24 Oct Niki 2 wala sabak).
            day = ist_day_start_ts()
            n_today = int(a.get("clean_floods_today") or 0) if float(a.get("clean_flood_day") or 0) >= day else 0
            n_today += 1
            daily_lim = Config.TIER_DAILY.get(int(a.get("tier") or 2), 2)
            early = int(a.get("daily_adds") or 0) <= daily_lim - 2
            if n_today == 1 and early:
                until = now_ts() + Config.CLEAN_FLOOD_RETRY_HOURS * 3600
                if not in_active_hours_at(until):
                    until = next_window_start_ts()
                await set_state(account_id, STATE_RESTING, f"clean flood #{n_today} (early, {a.get('daily_adds', 0)}/{daily_lim}) — retry in {Config.CLEAN_FLOOD_RETRY_HOURS}h",
                                rest_until=until, clean_flood_day=day, clean_floods_today=n_today, **base)
                return STATE_RESTING
            until = next_window_start_ts()
            await set_state(account_id, STATE_RESTING, f"group throttle (SpamBot: clean) — done for today (clean flood #{n_today})",
                            rest_until=until, clean_flood_day=day, clean_floods_today=n_today, **base)
            return STATE_RESTING
        await db.accounts_pool.update_one({"account_id": account_id}, {"$set": base})
        return prev or STATE_ACTIVE

    # unknown
    if context.startswith("flood"):
        await set_state(account_id, STATE_RESTING, f"{context}; SpamBot unknown",
                        rest_until=now_ts() + Config.UNKNOWN_FLOOD_REST_HOURS * 3600, **base)
        return STATE_RESTING
    await db.accounts_pool.update_one({"account_id": account_id}, {"$set": base})
    return a.get("state", STATE_ACTIVE)


async def block_user(uid: int, doc: dict, account_id: str, code: str):
    """Target ko permanent DO-NOT-TOUCH list me daalo (blocked_users) + queue se hatao. Koi bhi account isse dobara touch nahi karega."""
    try:
        await sec_col("blocked").update_one(
            {"user_id": uid},
            {"$setOnInsert": {"user_id": uid, "username": doc.get("username"), "name": doc.get("name"),
                              "source_channel": doc.get("source_channel"), "blocked_at": now_ts(), "blocked_by": account_id, "reason": code[:80]},
             "$inc": {"hits": 1}}, upsert=True)
    except Exception:
        pass
    await sec_col("queue").update_one({"_id": doc["_id"]}, {"$set": {"status": "blocked", "reason": code[:80], "blocked_at": now_ts()},
                                                            "$unset": {"processing_at": "", "processing_by": ""}})
    await log_event("block_user", account_id, user_id=uid, code=code)
    logger.warning(f"🚫 {uid} (@{doc.get('username')}) BLOCKED — {code} on {account_id}; no account will touch it again")


async def handle_flood(client: TelegramClient, account_id: str, code: str, repeat_target: bool = False):
    """Returns (new_state, spambot_verdict)."""
    info = await ask_spambot(client)
    if repeat_target and info["verdict"] == "ok":
        # target khud flood-magnet hai (pehle bhi isi pe flood aaya), account clean → chhota rest, breaker me nahi ginte
        await set_state(account_id, STATE_RESTING, "flood on known magnet (SpamBot: clean)", rest_until=now_ts() + 45 * 60)
        await log_event("flood", account_id, code=code, verdict=info["verdict"], new_state=STATE_RESTING, magnet=True)
        return STATE_RESTING, info["verdict"]
    st = await apply_verdict(account_id, info, f"flood:{code}")
    await log_event("flood", account_id, code=code, verdict=info["verdict"], new_state=st)
    await record_flood_for_breaker(account_id, info["verdict"])
    return st, info["verdict"]


async def record_flood_for_breaker(account_id: str, verdict: str):
    cid = active_section()["config_id"]
    await db.system_config.update_one({"_id": cid}, {"$push": {"flood_events": {"t": now_ts(), "acc": account_id, "v": verdict}}})
    cfg = await db.system_config.find_one({"_id": cid}) or {}
    recent = [e for e in cfg.get("flood_events", []) if e["t"] > now_ts() - Config.BREAKER_WINDOW_SECONDS]
    await db.system_config.update_one({"_id": cid}, {"$set": {"flood_events": recent[-50:]}})
    # breaker sirf REAL account trouble pe (SpamBot != ok). Clean-verdict flood = group throttle → account 6h rest, baaki chalte rahen.
    real = [e for e in recent if e.get("v") != "ok"]
    # v5.9.3: clean (SpamBot ok) floods = group throttle ya kharab target — account ko koi khatra nahi, isliye breaker
    #         tabhi jab 5+ clean floods/1h (pehle 3 → 2h pause; 11 Nov ko 4×2h = 8h bekaar gaye jab asli wajah Agriversex targets the).
    if len(real) < Config.BREAKER_FLOOD_COUNT and len(recent) >= Config.BREAKER_CLEAN_COUNT:
        real = recent
    if len(real) >= Config.BREAKER_FLOOD_COUNT and float(cfg.get("breaker_until") or 0) < now_ts():
        all_clean = all(e.get("v") == "ok" for e in real)
        hours = 1 if all_clean else Config.BREAKER_PAUSE_HOURS   # group throttle → 1h (v5.9.3); account trouble → 12h
        until = now_ts() + hours * 3600
        await db.system_config.update_one({"_id": cid}, {"$set": {"breaker_until": until}})
        logger.error(f"🔌 BREAKER: {len(real)} floods/{Config.BREAKER_WINDOW_SECONDS // 60}min ({'group throttle' if all_clean else 'account trouble'}) → injector paused till {ist(until)}")
        await notify_admin(f"🔌 *CIRCUIT BREAKER* — {len(real)} accounts pe flood 1h me. Injector *{ist(until)} IST* tak paused.\n`breaker reset` se force-on.")


async def breaker_active() -> bool:
    cfg = await db.system_config.find_one({"_id": active_section()["config_id"]}, {"breaker_until": 1}) or {}
    return float(cfg.get("breaker_until") or 0) > now_ts()


# ==========================================================
# LIFECYCLE TICK — har loop me states ko aage badhao
# ==========================================================
async def lifecycle_tick():
    now = now_ts()
    # resting -> active/probation jab rest khatam
    async for a in db.accounts_pool.find({"state": STATE_RESTING, "rest_until": {"$lte": now}}):
        back = STATE_PROBATION if a.get("probation_until", 0) > now else STATE_ACTIVE
        await set_state(a["account_id"], back, "rest over", rest_until=0)
    # probation -> active
    async for a in db.accounts_pool.find({"state": STATE_PROBATION, "probation_until": {"$lte": now}}):
        await set_state(a["account_id"], STATE_ACTIVE, "probation done", tier=max(1, a.get("tier", 1)))
    # limited: time nikal gaya -> SpamBot verify sweep karega (yahan sirf flag)
    # tier up: 7 din clean
    async for a in db.accounts_pool.find({"state": STATE_ACTIVE, "tier": {"$lt": 4}, "clean_since": {"$gt": 0, "$lte": now - Config.TIER_UP_DAYS * 86400}}):
        await db.accounts_pool.update_one({"account_id": a["account_id"]}, {"$set": {"tier": a.get("tier", 1) + 1, "clean_since": now}})
        logger.info(f"⬆️ {a['account_id']} tier {a.get('tier', 1)} → {a.get('tier', 1) + 1}")
    # daily counter reset (IST midnight se)
    today = datetime.now(Config.IST).strftime("%Y-%m-%d")
    await db.accounts_pool.update_many({"day_key": {"$ne": today}}, {"$set": {"daily_adds": 0, "day_key": today}})
    await db.accounts_pool.update_many({"roles": "dm", "dm_day_key": {"$ne": today}}, {"$set": {"dm_daily": 0, "dm_day_key": today}})
    # v5.13: dm tier up — 3 clean days
    async for a in db.accounts_pool.find({"roles": "dm", "state": STATE_ACTIVE, "dm_tier": {"$lt": 4},
                                          "dm_clean_since": {"$gt": 0, "$lte": now - Config.DM_TIER_UP_DAYS * 86400}}):
        await db.accounts_pool.update_many({"account_id": a["account_id"]}, {"$set": {"dm_tier": a.get("dm_tier", 1) + 1, "dm_clean_since": now}})
        logger.info(f"⬆️ [dm] {a['account_id']} dm_tier {a.get('dm_tier', 1)} → {a.get('dm_tier', 1) + 1}")
    # stale processing (both section queues)
    for k in SECTIONS:
        await getattr(db, SECTIONS[k]["queue"]).update_many(
            {"status": "processing", "processing_at": {"$lt": now - Config.PROCESSING_STALE_SECONDS}},
            {"$set": {"status": "pending"}, "$unset": {"processing_at": "", "processing_by": ""}})


async def health_sweep():
    """SpamBot re-check: limited jinka time nikal gaya, flagged jinka recheck due, aur 12h purane sab."""
    cfg = await db.system_config.find_one({"_id": "config"}) or {}
    want = cfg.get("pace") or Config.PACE
    want_cap = cfg.get("cap_override")
    if want != Config.PACE or (want_cap and want_cap != Config.GLOBAL_MAX_ADDS_PER_DAY):
        Config.apply_pace(want, want_cap)
        logger.info(f"⚙️ pace={Config.PACE} | {Config.ADDS_PER_SESSION}/session | daily {Config.TIER_DAILY} | cap {Config.GLOBAL_MAX_ADDS_PER_DAY}")
    now = now_ts()
    q = {"state": {"$nin": [STATE_DEAD, STATE_WARMING]}, "duplicate": {"$ne": True}, "$or": [   # warming: SpamBot sirf graduation pe
        {"state": STATE_LIMITED, "limited_until": {"$lte": now}},
        {"state": STATE_FLAGGED, "flagged_recheck_at": {"$lte": now}},
        {"spambot_checked_at": {"$exists": False}},
        {"spambot_checked_at": {"$lt": now - Config.HEALTH_CHECK_HOURS * 3600}},
        # v5.6.1: ADVOCATE due → visit now (warna 12h wait); sirf jab complaint window khuli ho aur last visit 1h+ purana
        {"state": {"$in": [STATE_LIMITED, STATE_FLAGGED]}, "advocate.first_due": {"$lte": now}, "advocate.attempts": {"$in": [None, 0]},
         "advocate.not_appealable_until": {"$not": {"$gt": now}}, "advocate.last_at": {"$not": {"$gt": now - 6 * 3600}},
         "spambot_checked_at": {"$lt": now - 3600}},
        {"state": {"$in": [STATE_LIMITED, STATE_FLAGGED]}, "advocate.attempts": {"$gte": 1, "$lt": Config.ADVOCATE_MAX_ATTEMPTS},
         "advocate.last_at": {"$lte": now - Config.ADVOCATE_RETRY_DAYS * 86400}, "spambot_checked_at": {"$lt": now - 3600}},
    ]}
    async for a in db.accounts_pool.find(q):
        acc = a["account_id"]
        if not await claim_account({"account_id": acc}, "last_used"):
            continue
        client = make_client(a["session_string"], acc)
        try:
            await client.connect()
            if not await client.is_user_authorized():
                await mark_session_dead(acc, "unauthorized at health check")
                continue
            info = await ask_spambot(client)
            await apply_verdict(acc, info, "health")
            if a["state"] == STATE_FLAGGED and info["verdict"] == "flagged":
                await db.accounts_pool.update_one({"account_id": acc}, {"$set": {"flagged_recheck_at": now_ts() + Config.FLAGGED_RECHECK_HOURS * 3600}})
            if info["verdict"] in ("flagged", "limited"):
                try:
                    fresh = await db.accounts_pool.find_one({"account_id": acc}) or a
                    await advocate_tick(client, fresh, info["verdict"])
                except Exception as e:
                    logger.warning(f"advocate {acc}: {type(e).__name__}: {e}")
            if a["state"] == STATE_LIMITED and info["verdict"] == "limited" and not info["until"]:
                await db.accounts_pool.update_one({"account_id": acc}, {"$set": {"limited_until": now_ts() + 12 * 3600}})
            logger.info(f"🩺 {acc}: {info['verdict']}")
        except DEAD_SESSION_ERRORS as e:
            await mark_session_dead(acc, type(e).__name__)
        except Exception as e:
            logger.warning(f"health {acc}: {type(e).__name__}: {e}")
        finally:
            try:
                await client.disconnect()
            except Exception:
                pass
            await release_account(acc)
        await asyncio.sleep(random.randint(20, 45))


async def health_loop():
    await asyncio.sleep(60)
    while is_engine_running:
        try:
            set_active_section("agri")   # health/advocate account-level process; agri config pace lock rahe
            await heartbeat("health")
            await lifecycle_tick()   # state flips (resting→active etc.) injector ke cap-sleep pe depend na karein
            await health_sweep()
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.warning(f"health loop: {type(e).__name__}: {e}")
        await asyncio.sleep(1800)


# ==========================================================
# TELEGRAM HELPERS
# ==========================================================
def in_active_hours() -> bool:
    try:
        s, e = (int(x) for x in Config.ACTIVE_HOURS_IST.split("-"))
    except Exception:
        return True
    if (s, e) == (0, 24):
        return True
    h = datetime.now(Config.IST).hour
    return s <= h < e if s < e else (h >= s or h < e)


def in_active_hours_at(ts: float) -> bool:
    """v5.9.4: kya epoch `ts` active window (ACTIVE_HOURS_IST) ke andar hai (end se 30 min pehle tak)."""
    try:
        s, e = (int(x) for x in Config.ACTIVE_HOURS_IST.split("-"))
    except Exception:
        s, e = 8, 23
    h = datetime.fromtimestamp(ts, Config.IST)
    return s <= h.hour < e and not (h.hour == e - 1 and h.minute >= 30)


def next_window_start_ts(jitter_max: int = 3600) -> float:
    """Agle active-window (ACTIVE_HOURS_IST start) ka epoch + random jitter. Group-throttle ke baad account 'aaj ke liye done'."""
    try:
        s, _ = (int(x) for x in Config.ACTIVE_HOURS_IST.split("-"))
    except Exception:
        s = 8
    now_ist = datetime.now(Config.IST)
    start = now_ist.replace(hour=s, minute=0, second=0, microsecond=0)
    if start <= now_ist:
        start += timedelta(days=1)
    return start.timestamp() + random.uniform(0, jitter_max)


async def is_paused() -> bool:
    cfg = await db.system_config.find_one({"_id": active_section()["config_id"]}, {"is_paused": 1})
    return bool(cfg and cfg.get("is_paused"))


def ist_day_start_ts() -> float:
    d = datetime.now(Config.IST).replace(hour=0, minute=0, second=0, microsecond=0)
    return d.timestamp()


async def global_adds_today() -> int:
    """Adds since IST midnight (calendar day), NOT rolling 24h — rolling window blocked every morning."""
    return await sec_col("blacklist").count_documents({"added_at": {"$gt": ist_day_start_ts()}})


def _invite_hash(link: str) -> str:
    """Extract invite hash from t.me/+hash, t.me/joinchat/hash, +hash or bare hash."""
    s = (link or "").strip()
    if not s:
        return ""
    if "joinchat/" in s:
        return s.split("joinchat/")[-1].strip("/")
    if "/+" in s:
        return s.split("/+")[-1].strip("/")
    if s.startswith("+"):
        return s[1:].strip("/")
    return ""


async def _section_invite_link() -> str:
    """Optional invite link fallback for a private target group (active section config doc)."""
    try:
        cid = active_section()["config_id"]
        doc = await db.system_config.find_one({"_id": cid}, {"invite_link": 1, "target_invite": 1}) or {}
        return str(doc.get("invite_link") or doc.get("target_invite") or "").strip()
    except Exception:
        return ""


async def _join_by_invite(client: TelegramClient, inv: str):
    try:
        res = await client(ImportChatInviteRequest(inv))
        # Telethon 1.44 (Layer 176+): ImportChatInvite returns messages.ChatInviteJoinResultOk(updates=Updates).
        # Older versions returned Updates directly. Normalize both.
        obj = getattr(res, "updates", None) or res
        chats = getattr(obj, "chats", None) or getattr(res, "chats", None) or []
        if chats:
            return chats[0]
        info = await client(CheckChatInviteRequest(inv))
        chat = getattr(info, "chat", None)
        if chat is not None:
            return await client.get_entity(chat)
        raise RuntimeError("invite join returned no chat")
    except UserAlreadyParticipantError:
        info = await client(CheckChatInviteRequest(inv))
        return await client.get_entity(getattr(info, "chat", None) or info)
    except InviteHashExpiredError:
        raise RuntimeError("TARGET_GROUP invite expired")


async def _resolve_numeric_channel(client: TelegramClient, tid: int):
    """Resolve a numeric supergroup id even without a cached access_hash.
    Telethon get_entity(str) treats '-100...' as a phone number, so numeric targets need int.
    Order: session cache -> refresh dialog cache (account already in group) -> retry."""
    try:
        return await client.get_entity(tid)
    except Exception:
        pass
    try:
        async for d in client.iter_dialogs(limit=300):
            ent = getattr(d, "entity", None)
            if ent is None:
                continue
            try:
                pid = _telethon_peer_id(ent)
            except Exception:
                pid = getattr(d, "id", None)
            if pid == tid or getattr(d, "id", None) == tid:
                return ent
    except Exception as e:
        logger.info(f"dialog refresh for {tid}: {type(e).__name__}: {e}")
    try:
        return await client.get_entity(tid)
    except Exception:
        return None


async def join_target(client: TelegramClient):
    target = (active_section().get("target") or Config.TARGET_GROUP).strip()
    inv = _invite_hash(target)
    if inv:
        return await _join_by_invite(client, inv)
    if re.fullmatch(r"-?\d+", target):
        tid = int(target)
        ent = None
        try:
            ent = await client.get_entity(tid)   # cached access_hash (same connection)
        except Exception:
            ent = None
        if ent is None:
            fallback = _invite_hash(await _section_invite_link())
            if fallback:
                try:
                    return await _join_by_invite(client, fallback)
                except Exception as e:
                    logger.info(f"invite fallback for {target} failed: {type(e).__name__}: {e}")
        if ent is None:
            ent = await _resolve_numeric_channel(client, tid)
        if ent is None:
            raise RuntimeError(
                f"target {target} not resolvable for this account (not in dialogs); "
                f"join the group once or set invite_link in active section config")
    else:
        ent = await client.get_entity(target)
    # v5.11 human-like: har session "join" mat bhejo — pehle dekho member hoon ya nahi (phone app bhi yahi karta hai)
    try:
        await client(GetParticipantRequest(ent, "me"))
        return ent
    except UserNotParticipantError:
        pass
    except Exception:
        pass
    try:
        await client(JoinChannelRequest(ent))
    except UserAlreadyParticipantError:
        pass
    return ent


# ==========================================================
# v5.18 SERVICE-MESSAGE CLEANUP
#   Group chat me "X invited Y" / "joined" / "left" / "revoked invite link" service
#   messages clutter karte hain. Admin/owner session se recent history scan karke
#   sirf service messages delete hote hain (normal chat messages untouched).
# ==========================================================
_SERVICE_ACTION_HINTS = ("chatadduser", "chatjoined", "chatdeleteuser", "invite", "revoke", "participant")
_SERVICE_TEXT_HINTS = ("joined", "invited", "left the group", "revoked", "added to the group",
                       "was removed", "via invite link")


def _message_action_name(msg) -> str:
    action = getattr(msg, "action", None)
    if action is not None:
        return type(action).__name__
    return "MessageService" if type(msg).__name__ == "MessageService" else ""


def _is_cleanup_service_message(msg) -> bool:
    name = _message_action_name(msg)
    if not name:
        return False
    low = name.lower()
    if any(k in low for k in _SERVICE_ACTION_HINTS):
        return True
    # Future Telegram layer fallback: rendered service text still indicates join/invite clutter.
    text = " ".join(str(x or "") for x in (
        getattr(msg, "message", None), getattr(msg, "raw_text", None), getattr(msg, "action", None)
    )).lower()
    return any(k in text for k in _SERVICE_TEXT_HINTS)


async def _resolve_cleanup_entity(client: TelegramClient, target: str):
    target = (target or "").strip()
    if not target:
        return None
    inv = _invite_hash(target)
    if inv:
        info = await client(CheckChatInviteRequest(inv))
        chat = getattr(info, "chat", None)
        return await client.get_entity(chat if chat is not None else info)
    if re.fullmatch(r"-?\d+", target):
        try:
            return await client.get_entity(int(target))
        except Exception:
            return await _resolve_numeric_channel(client, int(target))
    return await client.get_entity(target)


async def _cleanup_can_manage(client: TelegramClient, ent) -> bool:
    if getattr(ent, "creator", False):
        return True
    try:
        part = await client(GetParticipantRequest(ent, "me"))
        p = getattr(part, "participant", None)
        if p is None:
            return False
        if type(p).__name__ == "ChannelParticipantCreator":
            return True
        rights = getattr(p, "admin_rights", None)
        if rights is not None:
            return bool(getattr(rights, "delete_messages", False)) or type(p).__name__ == "ChannelParticipantCreator"
        return False
    except Exception:
        return bool(getattr(ent, "admin_rights", None))


def _cleanup_targets() -> list[tuple[str, str]]:
    out, seen = [], set()
    for key in ("general", "agri"):
        target = (SECTIONS[key].get("target") or Config.TARGET_GROUP or "").strip()
        if target and target not in seen:
            seen.add(target)
            out.append((key, target))
    return out


async def service_cleanup_tick(dry_run: bool = False) -> dict:
    """One cleanup pass: claim configured admin account, scan recent messages for both sections'
    target groups, delete join/invite/leave/revoke service messages. Safe with manual loop control."""
    cfg = await db.system_config.find_one({"_id": "service_cleanup"}) or {}
    enabled = cfg.get("enabled")
    if enabled is None:
        enabled = Config.SERVICE_CLEANUP_ENABLED
    if not enabled and not dry_run:
        return {"enabled": False, "deleted": 0}
    if float(cfg.get("skip_until") or 0) > now_ts() and not dry_run:
        return {"enabled": True, "deleted": 0, "skipped": "cooldown"}
    accounts = cfg.get("accounts") or list(Config.SERVICE_CLEANUP_ACCOUNTS) or ["8787291649"]
    if isinstance(accounts, str):
        accounts = [accounts]
    accounts = [str(x).strip() for x in accounts if str(x).strip()]
    doc = None
    for aid in accounts:
        doc = await db.accounts_pool.find_one_and_update(
            {"account_id": aid, "session_string": {"$nin": [None, ""]},
             "state": {"$ne": STATE_DEAD}, **_lock_free()},
            {"$set": {"locked_by": Config.INSTANCE_ID, "locked_at": now_ts()}},
            return_document=ReturnDocument.AFTER)
        if doc:
            break
    if not doc:
        return {"enabled": True, "deleted": 0, "skipped": "no_account_available"}
    aid = doc["account_id"]
    lookback = max(10, min(500, int(cfg.get("lookback") or Config.SERVICE_CLEANUP_LOOKBACK)))
    targets = cfg.get("targets") or _cleanup_targets()
    if isinstance(targets, dict):
        targets = list(targets.items())
    client = make_client(doc["session_string"], aid)
    results, total = {}, 0
    try:
        await client.connect()
        if not await client.is_user_authorized():
            await mark_session_dead(aid, "unauthorized at service cleanup")
            return {"enabled": True, "account": aid, "deleted": 0, "error": "unauthorized"}
        for item in targets:
            section_key, target, entry = "?", "", {}
            try:
                if isinstance(item, dict):
                    section_key, target = str(item.get("section", "?")), str(item.get("target", ""))
                elif isinstance(item, (list, tuple)) and len(item) >= 2:
                    section_key, target = str(item[0]), str(item[1])
                else:
                    target = str(item)
                ent = await _resolve_cleanup_entity(client, target)
                if ent is None:
                    results[section_key] = {"target": target, "error": "unresolved", "deleted": 0, "found": 0}
                    continue
                if not await _cleanup_can_manage(client, ent):
                    results[section_key] = {"target": target, "skipped": "no_admin_rights", "deleted": 0, "found": 0}
                    continue
                msgs = await client.get_messages(ent, limit=lookback)
                hits = [m for m in msgs if _is_cleanup_service_message(m)]
                ids = [m.id for m in hits if getattr(m, "id", None)]
                entry = {"target": target, "found": len(ids), "deleted": 0,
                         "actions": sorted({_message_action_name(m) for m in hits})}
                if ids and not dry_run:
                    deleted = 0
                    for i in range(0, len(ids), 50):
                        chunk = ids[i:i + 50]
                        try:
                            await client.delete_messages(ent, chunk)
                            deleted += len(chunk)
                        except Exception as e:
                            entry["delete_error"] = f"{type(e).__name__}: {str(e)[:120]}"
                            break
                        if i + 50 < len(ids):
                            await asyncio.sleep(1.0)
                    entry["deleted"] = deleted
                    total += deleted
                entry["dry_run"] = dry_run
                results[section_key] = entry
            except FloodWaitError as e:
                results[section_key] = {"target": target, "error": f"flood_wait_{e.seconds}", "deleted": 0, "found": 0}
                await db.system_config.update_one(
                    {"_id": "service_cleanup"},
                    {"$set": {"skip_until": now_ts() + max(60, min(e.seconds, 3600))}}, upsert=True)
                break
            except Exception as e:
                results[section_key] = {"target": target, "error": f"{type(e).__name__}: {str(e)[:120]}",
                                        "deleted": 0, "found": 0}
                logger.info(f"🧹 cleanup {section_key} ({target}): {type(e).__name__}: {str(e)[:120]}")
        await db.system_config.update_one(
            {"_id": "service_cleanup"},
            {"$set": {"last_run_at": now_ts(), "last_deleted": total, "last_result": results,
                      "last_account": aid, "updated_at": now_ts()},
             "$inc": {"deleted_total": total}},
            upsert=True)
        await heartbeat("cleanup", deleted=total, account=aid)
        if total:
            await log_event("service_cleanup", aid, deleted=total,
                            detail={k: {"found": v.get("found"), "deleted": v.get("deleted")} for k, v in results.items()})
            deleted_map = ", ".join("{}:{}".format(k, v.get("deleted", 0)) for k, v in results.items())
            logger.info(f"🧹 service cleanup: deleted {total} service message(s) via {aid} ({deleted_map})")
        return {"enabled": True, "account": aid, "deleted": total, "results": results}
    except DEAD_SESSION_ERRORS as e:
        await mark_session_dead(aid, type(e).__name__)
        return {"enabled": True, "account": aid, "deleted": 0, "error": type(e).__name__}
    except Exception as e:
        logger.info(f"🧹 cleanup tick: {type(e).__name__}: {str(e)[:140]}")
        await db.system_config.update_one(
            {"_id": "service_cleanup"},
            {"$set": {"last_error": f"{type(e).__name__}: {str(e)[:140]}", "last_error_at": now_ts()}}, upsert=True)
        return {"enabled": True, "account": aid, "deleted": 0, "error": type(e).__name__}
    finally:
        try:
            await client.disconnect()
        except Exception:
            pass
        await release_account(aid)


async def service_cleanup_loop():
    logger.info(f"🧹 service-message cleanup loop started (every ~{Config.SERVICE_CLEANUP_INTERVAL}s)")
    await asyncio.sleep(45)
    while is_engine_running:
        try:
            await service_cleanup_tick()
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.info(f"🧹 cleanup loop: {type(e).__name__}: {str(e)[:140]}")
        try:
            await asyncio.sleep(max(20, Config.SERVICE_CLEANUP_INTERVAL) + random.randint(0, 10))
        except asyncio.CancelledError:
            break


# ==========================================================
# v5.9 TARGET QUALITY SCORING
#   "ye banda add karne layak hai?" — 0..100. Signals: last seen, source-group activity, profile, account age,
#   naam/username, source ka track record (success% + kitni limits us source ke targets ne karwayi).
#   Queue pick: score desc (>= QUALITY_MIN) → unscored (purane pehle) → low (sirf jab aur kuch na ho).
# ==========================================================
_AGRI_RE = re.compile(r"(agri|agro|afo|bsc|b\.sc|msc|kisan|krishi|farm|ibps|nabard|horti|veter|vet\b|soil|crop|jrf|icar|"
                      r"uppsc|upsssc|sarkari|exam|student|officer|rajput|yadav|kumar|singh|patel|sharma|verma|patil|reddy|"
                      r"gupta|mishra|pandey|tiwari|chaudhary|jat\b|maurya|nishad|dubey)", re.I)
_EMOJI_RE = re.compile("[\U0001F300-\U0001FAFF\u2600-\u27BF\U0001F900-\U0001F9FF]")
_FOREIGN_RE = re.compile("[\u0400-\u04FF\u0600-\u06FF\u4E00-\u9FFF\u3040-\u30FF\uAC00-\uD7AF\u0E00-\u0E7F]")
_SOURCE_STATS: dict = {"at": 0.0, "data": {}, "sections": {"agri": {"at": 0.0, "data": {}}, "general": {"at": 0.0, "data": {}}}}


def status_label(u) -> tuple[str, float | None]:
    st = getattr(u, "status", None)
    if isinstance(st, UserStatusOnline): return "online", now_ts()
    if isinstance(st, UserStatusRecently): return "recently", None
    if isinstance(st, UserStatusLastWeek): return "week", None
    if isinstance(st, UserStatusLastMonth): return "month", None
    if isinstance(st, UserStatusOffline):
        try:
            return "offline", st.was_online.timestamp()
        except Exception:
            return "offline", None
    if isinstance(st, UserStatusEmpty): return "empty", None
    return "unknown", None


def quality_score(uid: int, username: str | None, name: str | None, *, status: str = "unknown", last_online: float | None = None,
                  has_photo: bool | None = None, premium: bool = False, bad: bool = False,
                  last_msg_at: float | None = None, msg_count: int = 0, source: str | None = None,
                  throttle_hits: int = 0) -> tuple[int, dict]:
    """Pure function — returns (score 0..100, parts)."""
    if bad:
        return 0, {"bad": -100}
    parts: dict[str, int] = {"base": 40}
    # last seen
    # v5.10: active-bonus ulta — jo abhi online/recently hai wo add dekhte hi report/left karta hai; week/month wale
    #        zinda bhi hain aur chup bhi. (pehle recently 30 / week 15 / month 0)
    if status in ("online", "recently"): parts["seen"] = 15
    elif status == "week": parts["seen"] = 25
    elif status == "month": parts["seen"] = 20
    elif status == "offline":
        days = (now_ts() - last_online) / 86400 if last_online else 999
        parts["seen"] = 15 if days < 3 else 25 if days < 7 else 18 if days < 30 else -20
    elif status == "empty": parts["seen"] = -15
    else: parts["seen"] = -5      # unknown/hidden
    # activity in source group
    if last_msg_at:
        days = (now_ts() - last_msg_at) / 86400
        parts["active"] = 25 if days < 30 else 15 if days < 90 else 5 if days < 180 else 0
    parts["msgs"] = min(15, 5 * int(msg_count or 0))
    # profile
    if has_photo is not None: parts["photo"] = 10 if has_photo else -5
    if premium: parts["premium"] = 5
    # account age (id ≈ creation order)
    parts["age"] = 10 if uid < 1_000_000_000 else 5 if uid < 3_000_000_000 else 0 if uid < 7_500_000_000 else -10
    # name / username
    text = f"{name or ''} {username or ''}"
    if _AGRI_RE.search(text): parts["kw"] = 10
    if len(_EMOJI_RE.findall(name or "")) >= 2: parts["emoji"] = -10
    if _FOREIGN_RE.search(name or ""): parts["foreign"] = -15
    if username and re.search(r"\d{4,}$", username): parts["digits"] = -5
    # v5.9.3: target pe pehle flood aa chuka (group throttle / kharab target) → neeche; 2 din baad score 90 ke saath top pe
    #         wapas aana = wahi target dusre account pe phir flood (13 Nov: 4 "magnets" sab purane throttle-requeues the)
    if throttle_hits:
        parts["throttled"] = -30 * int(throttle_hits)
    # source track record
    st = _SOURCE_STATS["data"].get(_channel_key(source)) if source else None
    if st:
        if st.get("tried", 0) >= 30:
            parts["src"] = max(-10, min(10, int((st["rate"] - 0.5) * 40)))
        if st.get("limits"):
            parts["src_lim"] = -min(20, 10 * int(st["limits"]))
        if st.get("bad"):
            # v5.9.3: source hi kharab (success <35% ya flood-rate ≥20%, e.g. Agriversex = Indonesian users → PeerFlood) → quality se bahar
            parts["src_bad"] = -60
    return max(0, min(100, sum(parts.values()))), parts


def user_signals(u: User) -> dict:
    """Telegram User object → score inputs (free, no extra calls)."""
    lab, lo = status_label(u)
    photo = getattr(u, "photo", None)
    return {"status": lab, "last_online": lo, "has_photo": bool(photo) and not isinstance(photo, UserProfilePhotoEmpty),
            "premium": bool(getattr(u, "premium", False)),
            "bad": bool(getattr(u, "bot", False) or getattr(u, "deleted", False) or getattr(u, "scam", False) or getattr(u, "fake", False))}


def score_doc_fields(u: User | None, uid: int, username, name, source, last_msg_at=None, msg_count=0, throttle_hits=0) -> dict:
    sig = user_signals(u) if u is not None else {}
    sc, parts = quality_score(uid, username, name, last_msg_at=last_msg_at, msg_count=msg_count, source=source,
                              throttle_hits=int(throttle_hits or 0), **sig)
    out = {"score": sc, "score_parts": parts, "scored_at": now_ts()}
    if u is not None:
        out.update({"tg_status": sig["status"], "last_online": sig["last_online"], "has_photo": sig["has_photo"], "premium": sig["premium"]})
    if last_msg_at:
        out["last_msg_at"] = last_msg_at
    if msg_count:
        out["msg_count"] = msg_count
    return out


async def refresh_source_stats(force: bool = False):
    """Per source: tried/added/rate (+ limits attributed). 30 min cache PER SECTION (agri/general alag)."""
    cache = _SOURCE_STATS["sections"][active_key()]
    if not force and now_ts() - cache["at"] < 1800:
        return cache["data"]
    data: dict = {}
    try:
        pipe = [{"$match": {"status": {"$in": ["added", "invalid", "blocked"]}}},
                {"$group": {"_id": {"s": "$source_channel", "st": "$status"}, "n": {"$sum": 1}}}]
        async for r in sec_col("queue").aggregate(pipe):
            k = _channel_key(r["_id"]["s"] or "?")
            d = data.setdefault(k, {"tried": 0, "added": 0, "limits": 0})
            d["tried"] += r["n"]
            if r["_id"]["st"] == "added":
                d["added"] += r["n"]
        # v5.9.3: floods per source (requeued ya blocked targets jin pe flood aaya) — PeerFlood-magnet sources pakadne ke liye
        async for r in sec_col("queue").aggregate([{"$match": {"last_flood_at": {"$exists": True}}},
                                                   {"$group": {"_id": "$source_channel", "n": {"$sum": 1}}}]):
            data.setdefault(_channel_key(r["_id"] or "?"), {"tried": 0, "added": 0, "limits": 0})["floods"] = r["n"]
        async for r in sec_col("source_stats").find({}):
            d = data.setdefault(r["channel"], {"tried": 0, "added": 0, "limits": 0})
            d["limits"] = int(r.get("limits") or 0)
            d["manual_ok"] = bool(r.get("manual_ok"))
            d["quarantined_at"] = r.get("quarantined_at")
        newly_bad = []
        for k, d in data.items():
            d["rate"] = d["added"] / d["tried"] if d["tried"] else 0.5
            fl = int(d.get("floods") or 0)
            d["flood_rate"] = fl / (d["tried"] + fl) if (d["tried"] + fl) else 0.0
            d["bad"] = (not d.get("manual_ok")) and ((d["tried"] >= 20 and d["rate"] < Config.SOURCE_MIN_RATE) or
                                                     (fl >= Config.SOURCE_FLOOD_MIN and d["flood_rate"] >= Config.SOURCE_MAX_FLOOD_RATE))
            await sec_col("source_stats").update_one({"channel": k}, {"$set": {"tried": d["tried"], "added": d["added"], "rate": round(d["rate"], 3),
                                                                      "floods": fl, "flood_rate": round(d["flood_rate"], 3), "bad": d["bad"], "updated": now_ts()}}, upsert=True)
            if d["bad"] and not d.get("quarantined_at"):
                newly_bad.append(k)
        if newly_bad:
            await quarantine_sources(newly_bad, data)
    except Exception as e:
        logger.warning(f"source_stats: {type(e).__name__}: {e}")
    cache.update({"at": now_ts(), "data": data})
    return data


async def quarantine_sources(keys: list[str], data: dict):
    """v5.9.3: kharab source → uske pending targets 'unusable' (reason bad_source_auto), harvest disabled, admin ko ek baar message.
    Idempotent + multi-instance safe (quarantined_at guard; update_many). Wapas lane ke liye: `channel ok <name>`."""
    raw = [s for s in await sec_col("queue").distinct("source_channel", {"status": "pending"}) if s and _channel_key(s) in keys]
    n = 0
    if raw:
        r = await sec_col("queue").update_many({"status": "pending", "source_channel": {"$in": raw}},
                                               {"$set": {"status": "unusable", "reason": "bad_source_auto", "quarantined_at": now_ts()}})
        n = r.modified_count
    for k in keys:
        await sec_col("source_stats").update_one({"channel": k}, {"$set": {"quarantined_at": now_ts()}}, upsert=True)
        await sec_col("harvest_state").update_one({"channel": k}, {"$set": {"disabled": True, "last_error": "auto: bad source (rate/flood)"}})
    lines = [f"• `{k}` success {int(data[k]['rate'] * 100)}% ({data[k]['added']}/{data[k]['tried']}), floods {data[k].get('floods', 0)} ({int(data[k]['flood_rate'] * 100)}%)" for k in keys]
    logger.warning(f"🧪 source quarantine: {keys} → {n} targets unusable")
    await log_event("source_quarantine", "system", note=f"{keys} → {n} unusable")
    await notify_admin("🧪 *Source quarantine* (v5.9.3)\n" + "\n".join(lines) + f"\n→ {n} pending targets hataye, harvest band.\nGalat laga to: `channel ok <name>`")


async def attribute_limit_to_sources(account_id: str):
    """Account limited hua → uske pichhle 48h ke adds ke sources ko 'limits' penalty (report wahin se aayi hogi)."""
    try:
        since = now_ts() - 48 * 3600
        ids = [d["user_id"] async for d in sec_col("blacklist").find({"added_by": account_id, "added_at": {"$gt": since}}, {"user_id": 1})]
        if not ids:
            return
        srcs: dict[str, int] = {}
        async for d in sec_col("queue").find({"user_id": {"$in": ids}}, {"source_channel": 1}):
            k = _channel_key(d.get("source_channel") or "?")
            srcs[k] = srcs.get(k, 0) + 1
        for k in srcs:
            await sec_col("source_stats").update_one({"channel": k}, {"$inc": {"limits": 1}, "$push": {"limit_log": {"t": now_ts(), "acc": account_id, "n": srcs[k]}}}, upsert=True)
        _SOURCE_STATS["sections"][active_key()]["at"] = 0
        logger.info(f"📉 limit on {account_id} attributed to sources {srcs}")
    except Exception as e:
        logger.warning(f"attribute_limit: {type(e).__name__}: {e}")


_MIX_BUCKETS = (("active", ("online", "recently")), ("week", ("week",)), ("month", ("month", "offline")))


def pick_mix_bucket() -> tuple[str, tuple]:
    """v5.10: ACTIVE_MIX (e.g. 20,50,30) ke hisaab se random bucket — har add ke liye alag draw, isliye koi account
    lagataar sirf active walon ko nahi uthata."""
    w = list(Config.ACTIVE_MIX) + [0, 0, 0]
    r = random.uniform(0, max(1, sum(w[:3])))
    acc = 0
    for (name, statuses), wt in zip(_MIX_BUCKETS, w):
        acc += wt
        if r <= acc and wt > 0:
            return name, statuses
    return _MIX_BUCKETS[0]


ACTIVE_STATUSES = ("online", "recently")
ALLOWED_ADD_STATUSES = ("online", "recently", "week", "month", "offline")


async def active_quota_used() -> int:
    """Aaj (IST) kitne active (online/recently) adds hue."""
    cfg = await db.system_config.find_one({"_id": active_section()["config_id"]}, {"active_day": 1, "active_used": 1}) or {}
    day = ist_day_start_ts()
    return int(cfg.get("active_used") or 0) if float(cfg.get("active_day") or 0) == day else 0


async def active_quota_left() -> int | None:
    """v5.14.4: ACTIVE_DAILY_QUOTA <= 0 → None (unlimited, sirf % mix follow ho)."""
    if Config.ACTIVE_DAILY_QUOTA <= 0:
        return None
    return max(0, Config.ACTIVE_DAILY_QUOTA - await active_quota_used())


async def active_quota_exceeded() -> bool:
    left = await active_quota_left()
    return left is not None and left <= 0


async def active_quota_use():
    day = ist_day_start_ts()
    cid = active_section()["config_id"]
    r = await db.system_config.update_one({"_id": cid, "active_day": day}, {"$inc": {"active_used": 1}})
    if not r.matched_count:
        await db.system_config.update_one({"_id": cid}, {"$set": {"active_day": day, "active_used": 1}}, upsert=True)


async def pick_target(acc: str):
    """Queue pick with quality: mix-bucket (active/week/month) scored → any allowed scored → unscored (JIT filter) → allowed low.
    v5.14.4: sirf ALLOWED_ADD_STATUSES (online/recently/week/month/offline) add hote hain; active cap <= 0 = unlimited."""
    base = {"status": "pending", "username": {"$nin": [None, ""]}, "not_before": {"$not": {"$gt": now_ts()}}}
    upd = {"$set": {"status": "processing", "processing_at": now_ts(), "processing_by": acc}}
    no_active = await active_quota_exceeded()
    allowed = [s for s in ALLOWED_ADD_STATUSES if not (no_active and s in ACTIVE_STATUSES)]
    bucket, statuses = pick_mix_bucket()
    if no_active and bucket == "active":
        bucket, statuses = _MIX_BUCKETS[1]
    doc = await sec_col("queue").find_one_and_update({**base, "score": {"$gte": Config.QUALITY_MIN}, "tg_status": {"$in": list(statuses)}}, upd,
                                                     sort=[("score", DESCENDING), ("_id", ASCENDING)])
    if doc:
        return doc, f"mix:{bucket}"
    doc = await sec_col("queue").find_one_and_update({**base, "score": {"$gte": Config.QUALITY_MIN}, "tg_status": {"$in": allowed}}, upd,
                                                     sort=[("score", DESCENDING), ("_id", ASCENDING)])
    if doc:
        return doc, "scored"
    doc = await sec_col("queue").find_one_and_update({**base, "score": {"$exists": False}}, upd, sort=[("_id", ASCENDING)])
    if doc:
        return doc, "unscored"
    doc = await sec_col("queue").find_one_and_update({**base, "score": {"$lt": Config.QUALITY_MIN}, "tg_status": {"$in": allowed}}, upd,
                                                     sort=[("score", DESCENDING), ("_id", ASCENDING)])
    return doc, "low"


async def scorer_pass(client: TelegramClient, account_id: str, budget: int) -> int:
    """Backfill: purane unscored pending docs ko score karo. Jo docs isi account ne scrape kiye → GetUsersRequest 100/batch
    (1 call per 100). Baaki → username resolve, 2-4 s gap, limited. Read-only."""
    await refresh_source_stats()
    scored = 0
    # (a) own-scraped docs: access_hash isi session ka hai → bulk
    own = [d async for d in sec_col("queue").find({"status": "pending", "username": {"$nin": [None, ""]}, "score": {"$exists": False},
                                                     "scraped_by": account_id, "access_hash": {"$ne": None}}).sort("_id", ASCENDING).limit(budget)]
    for i in range(0, len(own), 100):
        chunk = own[i:i + 100]
        try:
            users = await client(GetUsersRequest([InputUser(d["user_id"], d["access_hash"]) for d in chunk]))
        except FloodWaitError as e:
            await asyncio.sleep(min(e.seconds, 120)); break
        except Exception as e:
            logger.info(f"scorer bulk: {type(e).__name__}"); break
        by_id = {u.id: u for u in users if isinstance(u, User)}
        for d in chunk:
            u = by_id.get(d["user_id"])
            fields = score_doc_fields(u, d["user_id"], d.get("username"), d.get("name"), d.get("source_channel"),
                                      d.get("last_msg_at"), d.get("msg_count") or 0)
            fields["score_src"] = "bulk" if u else "bulk_miss"
            await sec_col("queue").update_one({"_id": d["_id"]}, {"$set": fields})
            scored += 1
        await asyncio.sleep(random.uniform(2, 4))
    # (b) others: resolve by username (queue head first), small budget
    rest_budget = max(0, min(150, budget - scored))
    if rest_budget:
        others = [d async for d in sec_col("queue").find({"status": "pending", "username": {"$nin": [None, ""]}, "score": {"$exists": False}})
                  .sort("_id", ASCENDING).limit(rest_budget)]
        for d in others:
            try:
                e = await client.get_entity(d["username"])
                u = e if isinstance(e, User) and e.id == d["user_id"] else None
            except FloodWaitError as e:
                await asyncio.sleep(min(e.seconds, 120)); break
            except Exception:
                u = None
            fields = score_doc_fields(u, d["user_id"], d.get("username"), d.get("name"), d.get("source_channel"),
                                      d.get("last_msg_at"), d.get("msg_count") or 0)
            fields["score_src"] = "resolve" if u else "resolve_miss"
            if u is None:
                fields["status"] = "invalid"; fields["reason"] = "unresolvable@score"
            await sec_col("queue").update_one({"_id": d["_id"]}, {"$set": fields})
            scored += 1
            await asyncio.sleep(random.uniform(2, 4))
    if scored:
        logger.info(f"🎯 scorer ({account_id}): {scored} docs scored")
    return scored


async def bulk_scorer_tick():
    """v5.9.1 backfill accelerator: jis account ne sabse zyada unscored docs scrape kiye (Niki: 17.5k), use idle hote hi
    (daily cap full / gap me / resting / raat) claim karke 100-per-call bulk scoring. Har 20 min max ek pass. Read-only."""
    cfg = await db.system_config.find_one({"_id": active_section()["config_id"]}, {"scorer_last": 1}) or {}
    if now_ts() - float(cfg.get("scorer_last") or 0) < 1200:
        return
    top = None
    async for r in sec_col("queue").aggregate([{"$match": {"status": "pending", "username": {"$nin": [None, ""]}, "score": {"$exists": False}, "access_hash": {"$ne": None}}},
                                               {"$group": {"_id": "$scraped_by", "n": {"$sum": 1}}}, {"$sort": {"n": -1}}, {"$limit": 1}]):
        top = r
    if not top or top["n"] < 50:
        return
    owner = top["_id"]
    now = now_ts()
    idle = {"$or": [{"state": {"$in": [STATE_FLAGGED, STATE_LIMITED]}}, {"rest_until": {"$gt": now}},
                    {"last_used": {"$gt": now - Config.SAME_ACCOUNT_MIN_GAP}},
                    {"$expr": {"$gte": ["$daily_adds", {"$switch": {"branches": [{"case": {"$eq": ["$tier", t]}, "then": d} for t, d in Config.TIER_DAILY.items()], "default": 2}}]}}]}
    if in_active_hours():
        account = await claim_account({"account_id": owner, "state": {"$ne": STATE_DEAD}, **idle}, "last_harvest_time")
    else:
        account = await claim_account({"account_id": owner, "state": {"$ne": STATE_DEAD}}, "last_harvest_time")
    if not account:
        return
    await db.system_config.update_one({"_id": active_section()["config_id"]}, {"$set": {"scorer_last": now_ts()}})
    client = make_client(account["session_string"], owner)
    hb = asyncio.create_task(lock_heartbeat(owner))
    try:
        await client.connect()
        if not await client.is_user_authorized():
            await mark_session_dead(owner, "unauthorized")
            return
        n = await scorer_pass(client, owner, Config.SCORER_PER_ROUND)
        logger.info(f"🎯 bulk scorer via {owner}: {n} (remaining unscored by this acc: {max(0, top['n'] - n)})")
    except DEAD_SESSION_ERRORS as e:
        await mark_session_dead(owner, type(e).__name__)
    except Exception as e:
        logger.warning(f"bulk scorer ({owner}): {type(e).__name__}: {e}")
    finally:
        hb.cancel()
        try:
            await client.disconnect()
        except Exception:
            pass
        await release_account(owner)


async def resolve_entity(client: TelegramClient, doc: dict):
    uid = doc.get("user_id")
    if doc.get("username"):
        try:
            e = await client.get_entity(doc["username"])
            if isinstance(e, User) and e.id == uid:
                return e
        except Exception:
            pass
    if doc.get("access_hash"):
        try:
            e = await client.get_entity(InputPeerUser(uid, doc["access_hash"]))
            if isinstance(e, User):
                return e
        except Exception:
            pass
    try:
        return await client.get_entity(uid)
    except Exception:
        pass
    src, name = doc.get("source_channel"), (doc.get("name") or "").strip().split(" ")[0]
    if src and name:
        try:
            async for p in client.iter_participants(src, search=name, limit=200):
                if p.id == uid:
                    return p
        except Exception:
            pass
    return None


def _invite_result(res, user) -> tuple[bool, str]:
    """Telegram (Layer 176+) InviteToChannel par exception NAHI deta jab user privacy ki wajah se add na ho —
    `messages.InvitedUsers.missing_invitees` me batata hai. Purana code isko success gin raha tha (16 Sep: 42 me se 12 fake).
    Sirf tab success jab user missing_invitees me NAHI hai."""
    missing = getattr(res, "missing_invitees", None) or []
    for m in missing:
        if getattr(m, "user_id", None) == getattr(user, "id", None):
            why = "premium_required" if getattr(m, "premium_would_allow_invite", False) or getattr(m, "premium_required_for_pm", False) else "privacy"
            return False, f"skip_user:NotInvited_{why}"
    return True, "ok"


async def attempt_add(client: TelegramClient, target, user):
    if Config.TEST_MODE:
        logger.info(f"🧪 [DRY] would add {getattr(user, 'id', '?')}")
        await asyncio.sleep(2)
        return True, "ok"
    try:
        res = await client(InviteToChannelRequest(target, [user]))
        return _invite_result(res, user)
    except FloodWaitError as e:
        if e.seconds > 1800:
            return False, f"flood_wait_{e.seconds}"
        logger.info(f"⏳ FloodWait {e.seconds}s, waiting")
        await asyncio.sleep(e.seconds + random.randint(10, 30))
        try:
            res = await client(InviteToChannelRequest(target, [user]))
            return _invite_result(res, user)
        except SKIP_USER_ERRORS as ex:
            return False, f"skip_user:{type(ex).__name__}"
        except Exception:
            return False, "flood_retry_failed"
    except PeerFloodError:
        return False, "flood_peer"
    except SKIP_USER_ERRORS as e:
        return False, f"skip_user:{type(e).__name__}"
    except (ChatAdminRequiredError, ChatWriteForbiddenError) as e:
        return False, f"admin_required:{type(e).__name__}"
    except DEAD_SESSION_ERRORS:
        raise
    except Exception as e:
        return False, f"error:{type(e).__name__}: {e}"


# ==========================================================
# HARVESTER (checkpointed, bandwidth-aware) — v4.2 logic
# ==========================================================
def _channel_key(ch: str) -> str:
    return str(ch).strip().lstrip("@").lower()


async def get_channel_state(channel: str) -> dict:
    key = _channel_key(channel)
    st = await sec_col("harvest_state").find_one({"channel": key})
    if not st:
        st = {"channel": key, "last_msg_id": 0, "last_msg_date": None, "last_run": 0, "runs": 0,
              "total_users": 0, "fail_count": 0, "disabled": False, "last_error": ""}
        await sec_col("harvest_state").update_one({"channel": key}, {"$setOnInsert": st}, upsert=True)
    return st


async def harvest_channel(client: TelegramClient, account_id: str, channel: str) -> int:
    st = await get_channel_state(channel)
    key = st["channel"]
    if st.get("disabled"):
        return 0
    last_id = int(st.get("last_msg_id") or 0)
    limit = Config.HARVEST_INITIAL_LIMIT if last_id == 0 else Config.HARVEST_MAX_NEW_PER_RUN
    senders: dict[int, User] = {}
    activity: dict[int, dict] = {}      # v5.9: sid → {last: epoch, n: msgs}
    newest_id, newest_date, n = last_id, st.get("last_msg_date"), 0

    def _take(m):
        sid = m.sender_id
        if sid and sid > 0:
            if sid not in senders:
                u = m.sender
                if isinstance(u, User) and not u.bot and not u.deleted:
                    senders[sid] = u
            if sid in senders:
                a = activity.setdefault(sid, {"last": 0.0, "n": 0})
                a["n"] += 1
                try:
                    a["last"] = max(a["last"], m.date.timestamp())
                except Exception:
                    pass

    # (a) naye messages (incremental)
    async for m in client.iter_messages(channel, limit=limit, min_id=last_id):
        n += 1
        if m.id > newest_id:
            newest_id, newest_date = m.id, m.date
        _take(m)
        if n % 200 == 0:
            await asyncio.sleep(1)
    # (b) v5.8 deep-history: har round purane messages ka ek slice bhi (active posters = best add candidates)
    deep_from = int(st.get("deep_offset_id") or 0) or last_id
    oldest_seen = None
    if deep_from:
        async for m in client.iter_messages(channel, limit=Config.HARVEST_DEEP_PER_RUN, offset_id=deep_from):
            oldest_seen = m.id
            _take(m)
            n += 1
            if n % 200 == 0:
                await asyncio.sleep(1)
        if oldest_seen:
            await sec_col("harvest_state").update_one({"channel": key}, {"$set": {"deep_offset_id": oldest_seen}}, upsert=True)
    inserted = 0
    if senders:
        ids = list(senders)
        known = set()
        async for d in sec_col("blacklist").find({"user_id": {"$in": ids}}, {"user_id": 1}):
            known.add(d["user_id"])
        async for d in sec_col("queue").find({"user_id": {"$in": ids}}, {"user_id": 1}):
            known.add(d["user_id"])
        async for d in sec_col("blocked").find({"user_id": {"$in": ids}}, {"user_id": 1}):
            known.add(d["user_id"])   # DO-NOT-TOUCH list
        await refresh_source_stats()
        docs = []
        for uid, u in senders.items():
            if uid in known:
                continue
            nm = f"{u.first_name or ''} {u.last_name or ''}".strip()
            act = activity.get(uid, {})
            d = {"user_id": uid, "access_hash": getattr(u, "access_hash", None), "username": getattr(u, "username", None),
                 "name": nm, "source_channel": channel, "scraped_by": account_id, "scraped_at": datetime.now(pytz.utc),
                 "status": "pending" if getattr(u, "username", None) else "unusable"}   # v5.8: usable list = username wale
            d.update(score_doc_fields(u, uid, d["username"], nm, channel, act.get("last") or None, act.get("n") or 0))   # v5.9
            d["score_src"] = "harvest"
            docs.append(d)
        if docs:
            try:
                inserted = len((await sec_col("queue").insert_many(docs, ordered=False)).inserted_ids)
            except BulkWriteError as e:
                inserted = int(e.details.get("nInserted", 0)) if getattr(e, "details", None) else 0
    await sec_col("harvest_state").update_one({"channel": key}, {"$set": {
        "last_msg_id": newest_id, "last_msg_date": newest_date, "last_run": now_ts(), "fail_count": 0, "last_error": ""},
        "$inc": {"runs": 1, "total_users": inserted}})
    logger.info(f"🕷️ {key}: {n} new msgs, +{inserted} users (ckpt {last_id}→{newest_id})")
    return inserted


async def harvest_members(client: TelegramClient, account_id: str, channel: str, cap: int = 1500) -> int:
    """v5.7.3 fallback: message-history harvest sookh gaya (source groups me naye msgs kam) → member list se USERNAME wale users lo.
    Sirf megagroups jinki member list visible hai. Har run max `cap` naye docs."""
    key = _channel_key(channel)
    try:
        ent = await client.get_entity(channel)
        if not getattr(ent, "megagroup", False):
            return 0
    except Exception:
        return 0
    seen: dict[int, User] = {}
    try:
        async for u in client.iter_participants(ent, aggressive=True):
            if u.bot or u.deleted or not u.username or u.id in seen:
                continue
            seen[u.id] = u
            if len(seen) >= cap * 3:
                break
    except Exception as e:
        logger.info(f"🕷️ members {key}: {type(e).__name__} (hidden list?)")
        return 0
    if not seen:
        return 0
    ids = list(seen)
    known = set()
    for col in (sec_col("blacklist"), sec_col("queue"), sec_col("blocked")):
        async for d in col.find({"user_id": {"$in": ids}}, {"user_id": 1}):
            known.add(d["user_id"])
    await refresh_source_stats()
    docs = []
    for uid, u in seen.items():
        if uid in known:
            continue
        nm = f"{u.first_name or ''} {u.last_name or ''}".strip()
        d = {"user_id": uid, "access_hash": u.access_hash, "username": u.username, "name": nm, "source_channel": channel, "via": "members",
             "scraped_by": account_id, "scraped_at": datetime.now(pytz.utc), "status": "pending"}
        d.update(score_doc_fields(u, uid, u.username, nm, channel))   # v5.9 (silent members: activity 0 → seen/profile decide)
        d["score_src"] = "members"
        docs.append(d)
        if len(docs) >= cap:
            break
    inserted = 0
    if docs:
        try:
            inserted = len((await sec_col("queue").insert_many(docs, ordered=False)).inserted_ids)
        except BulkWriteError as e:
            inserted = int(e.details.get("nInserted", 0)) if getattr(e, "details", None) else 0
    await sec_col("harvest_state").update_one({"channel": key}, {"$set": {"last_members_run": now_ts()}, "$inc": {"total_users": inserted}}, upsert=True)
    logger.info(f"🕷️ members {key}: +{inserted} username users")
    return inserted


async def mark_channel_failed(channel: str, err: str):
    key = _channel_key(channel)
    st = await sec_col("harvest_state").find_one_and_update({"channel": key},
        {"$inc": {"fail_count": 1}, "$set": {"last_error": err[:200], "last_run": now_ts()}},
        upsert=True, return_document=ReturnDocument.AFTER)
    if st and st.get("fail_count", 0) >= Config.CHANNEL_FAIL_LIMIT and not st.get("disabled"):
        await sec_col("harvest_state").update_one({"channel": key}, {"$set": {"disabled": True}})
        await notify_admin(f"🚫 Channel `{key}` disabled ({Config.CHANNEL_FAIL_LIMIT}x fail): {err[:120]}\n`channel enable {key}`")


async def harvester_engine():
    logger.info("🕷️ Harvester started")
    while is_engine_running:
        try:
            await heartbeat("harvester")
            # v5.15: harvester bhi usi section ke liye chalao jo aaj ka add-day hai (agri/general alternate)
            hkey = current_add_section()
            set_active_section(hkey)
            apply_section_runtime(hkey)
            if await is_paused():
                await asyncio.sleep(60)
                continue
            hsec = active_section()
            cfg = await db.system_config.find_one({"_id": hsec["config_id"]}) or {}
            channels = cfg.get("source_channels", [])
            if not channels:
                await asyncio.sleep(300)
                continue
            # v5.8: HARVESTER ALWAYS-ON. usable (username-wale pending) < target → har 1h round; warna normal interval.
            pending = await sec_col("queue").count_documents({"status": "pending", "username": {"$nin": [None, ""]}})
            interval = 3600 if pending < Config.QUEUE_TARGET_PENDING else Config.HARVEST_INTERVAL_SECONDS
            wait = interval - (now_ts() - float(cfg.get("harvest_last_round") or 0))
            if wait > 0:
                try:
                    await bulk_scorer_tick()      # v5.9.1: harvest ke beech ke waqt me backfill scoring
                except Exception as e:
                    logger.warning(f"bulk scorer tick: {type(e).__name__}: {e}")
                await asyncio.sleep(min(wait, 300))
                continue
            # v5.8: harvest SIRF un accounts se jo abhi add nahi kar rahe — flagged/limited/resting (rest me), ya jinka daily cap
            # bhar gaya / same-account gap chal raha hai. Add-ready accounts ka time harvest me nahi jaata.
            now = now_ts()
            capped = {"$or": [{"rest_until": {"$gt": now}}, {"last_used": {"$gt": now - Config.SAME_ACCOUNT_MIN_GAP}},
                              {"$expr": {"$gte": ["$daily_adds", {"$switch": {"branches": [{"case": {"$eq": ["$tier", t]}, "then": d} for t, d in Config.TIER_DAILY.items()], "default": 2}}]}}]}
            nd = {"roles": {"$ne": "dm"}}   # v5.13: DM accounts harvest bhi nahi karte (poora alag footprint)
            account = await claim_account({"roles": "harvest", "state": {"$ne": STATE_DEAD}}, "last_harvest_time") \
                or await claim_account({"state": {"$in": [STATE_FLAGGED, STATE_LIMITED]}, **nd}, "last_harvest_time") \
                or await claim_account({"state": STATE_RESTING, "rest_until": {"$gt": now}, **nd}, "last_harvest_time") \
                or await claim_account({"state": {"$in": [STATE_ACTIVE, STATE_PROBATION]}, **capped, **nd}, "last_harvest_time")
            if not account:
                logger.info("🕷️ koi idle account nahi (sab add-ready) — 10 min baad")
                await asyncio.sleep(600)
                continue
            acc = account["account_id"]
            logger.info(f"🕷️ Harvest round via {acc} ({account.get('state')}) | pending={pending}")
            client = make_client(account["session_string"], acc)
            hb = asyncio.create_task(lock_heartbeat(acc))
            try:
                await client.connect()
                if not await client.is_user_authorized():
                    await mark_session_dead(acc, "unauthorized")
                    continue
                total = 0
                for ch in channels:
                    try:
                        total += await harvest_channel(client, acc, ch)
                        await asyncio.sleep(random.randint(3, 8))
                        usable = await sec_col("queue").count_documents({"status": "pending", "username": {"$nin": [None, ""]}})
                        if usable < Config.QUEUE_TARGET_PENDING // 2 and not (await sec_col("harvest_state").find_one({"channel": _channel_key(ch)}) or {}).get("last_members_run"):
                            total += await harvest_members(client, acc, ch)   # members import sirf ek baar per channel (privacy-heavy)
                            await asyncio.sleep(random.randint(5, 12))
                    except FloodWaitError as e:
                        await asyncio.sleep(min(e.seconds, 300))
                        break
                    except DEAD_SESSION_ERRORS:
                        raise
                    except Exception as e:
                        await mark_channel_failed(ch, f"{type(e).__name__}: {e}")
                # v5.9: isi idle account se queue-head ke purane docs score karo (read-only)
                try:
                    await scorer_pass(client, acc, Config.SCORER_PER_ROUND)
                except DEAD_SESSION_ERRORS:
                    raise
                except Exception as e:
                    logger.warning(f"scorer ({acc}): {type(e).__name__}: {e}")
                await db.accounts_pool.update_one({"account_id": acc}, {"$set": {"last_harvest_time": now_ts()}, "$inc": {"total_harvested": total}})
                await db.system_config.update_one({"_id": hsec["config_id"]}, {"$set": {"harvest_last_round": now_ts()}})
                logger.info(f"🕷️ Round done +{total}. Next in {Config.HARVEST_INTERVAL_SECONDS // 60} min")
            except DEAD_SESSION_ERRORS as e:
                await mark_session_dead(acc, type(e).__name__)
            except Exception as e:
                logger.error(f"Harvester ({acc}): {type(e).__name__}: {e}")
                await asyncio.sleep(120)
            finally:
                hb.cancel()
                try:
                    await client.disconnect()
                except Exception:
                    pass
                await release_account(acc)
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error(f"Harvester loop: {type(e).__name__}: {e}")
            await asyncio.sleep(60)


# ==========================================================
# INJECTOR — human-paced, tier-aware
# ==========================================================
async def pick_injector_account():
    """Add-capable, apni daily tier limit ke andar, 45 min se use nahi hua. Sabse purana pehle."""
    now = now_ts()
    q = {"state": {"$in": [STATE_ACTIVE, STATE_PROBATION]},
         "roles": {"$nin": ["dm", "harvest"]},              # v5.20: harvest-only accounts kabhi add nahi karte
         "last_used": {"$not": {"$gt": now - Config.SAME_ACCOUNT_MIN_GAP}},
         "$expr": {"$lt": [{"$ifNull": ["$daily_adds", 0]},
                           {"$switch": {"branches": [{"case": {"$eq": ["$tier", t]}, "then": d} for t, d in Config.TIER_DAILY.items()],
                                        "default": Config.TIER_DAILY[1]}}]}}
    return await claim_account(q, "last_used")


async def inject_session(client: TelegramClient, acc: str, account: dict) -> tuple[int, str]:
    """Ek connect = max ADDS_PER_SESSION adds (tier-1 = 1). Returns (adds, outcome)."""
    target = await join_target(client)
    # v5.11 human-like: group kholna = messages padhna (read receipt), phir members add karna
    if random.random() < 0.6:
        try:
            await client.send_read_acknowledge(target)
            await asyncio.sleep(random.uniform(2, 6))
        except Exception:
            pass
    tier = account.get("tier", 2)
    per_session = min(Config.ADDS_PER_SESSION, Config.TIER_BATCH.get(tier, 2))
    daily_left = Config.TIER_DAILY.get(tier, 2) - account.get("daily_adds", 0)
    global_left = Config.GLOBAL_MAX_ADDS_PER_DAY - await global_adds_today()
    todo = max(0, min(per_session, daily_left, global_left))
    done = 0
    attempts = 0
    max_attempts = todo * 3 + 2          # skips/unresolvable session ko nahi todte; sirf successful adds ginte hain
    low_skips = 0
    active_skips = 0
    status_skips = 0
    while done < todo and attempts < max_attempts:
        attempts += 1
        # v5.9: quality-first pick (score desc) → unscored → low
        doc, lane = await pick_target(acc)
        if not doc:
            return done, "queue_low"   # v5.8: sirf usable (username) list se add; bina-username docs 'unusable' me rehte hain
        uid = doc["user_id"]
        if await sec_col("blacklist").find_one({"user_id": uid}):
            await sec_col("queue").update_one({"_id": doc["_id"]}, {"$set": {"status": "added"}})
            continue
        if await sec_col("blocked").find_one({"user_id": uid}, {"_id": 1}):
            await sec_col("queue").update_one({"_id": doc["_id"]}, {"$set": {"status": "blocked", "reason": "in_block_list"}})
            continue
        # human: thoda "dekhna" pehle
        await asyncio.sleep(random.uniform(3, 9))
        user = await resolve_entity(client, doc)
        if not user:
            await sec_col("queue").update_one({"_id": doc["_id"]}, {"$set": {"status": "invalid", "reason": "unresolvable"}})
            continue
        # v5.9 JIT re-score: abhi-abhi resolve hua user = taaza last-seen. Low → skip (low_quality), slot kisi behtar ko.
        fresh = score_doc_fields(user, uid, doc.get("username"), doc.get("name"), doc.get("source_channel"), doc.get("last_msg_at"), doc.get("msg_count") or 0,
                                 doc.get("throttle_hits") or 0)
        fresh["score_src"] = "jit"
        if fresh["score"] < Config.QUALITY_MIN and lane != "low" and low_skips < 6:
            low_skips += 1
            attempts -= 1   # low skip session ka attempt nahi khata
            await sec_col("queue").update_one({"_id": doc["_id"]}, {"$set": {**fresh, "status": "pending"}, "$unset": {"processing_at": "", "processing_by": ""}})
            logger.info(f"🎯 [{acc}] skip {uid} (@{doc.get('username')}) score {fresh['score']} < {Config.QUALITY_MIN}")
            await asyncio.sleep(random.uniform(2, 5))
            continue
        # v5.14.4: sirf Active (online/recently), Week (last week), Month (last month/offline) add honge; empty/unknown skip
        if fresh.get("tg_status") not in ALLOWED_ADD_STATUSES and status_skips < 8:
            status_skips += 1
            attempts -= 1
            await sec_col("queue").update_one({"_id": doc["_id"]}, {"$set": {**fresh, "status": "pending", "not_before": now_ts() + 7 * 86400}, "$unset": {"processing_at": "", "processing_by": ""}})
            logger.info(f"🎛 [{acc}] skip {uid} (@{doc.get('username')}) — tg_status={fresh.get('tg_status')} not in allowed buckets")
            await asyncio.sleep(random.uniform(2, 5))
            continue
        # v5.11 / v5.14.4: active quota (agar > 0 set ho) khatam → wapas queue, skip
        if fresh.get("tg_status") in ACTIVE_STATUSES and active_skips < 8 and await active_quota_exceeded():
            active_skips += 1
            attempts -= 1
            await sec_col("queue").update_one({"_id": doc["_id"]}, {"$set": {**fresh, "status": "pending", "not_before": now_ts() + 86400}, "$unset": {"processing_at": "", "processing_by": ""}})
            logger.info(f"🎛 [{acc}] skip {uid} (@{doc.get('username')}) — active quota full today")
            await asyncio.sleep(random.uniform(2, 5))
            continue
        await sec_col("queue").update_one({"_id": doc["_id"]}, {"$set": fresh})
        # v5.11 human-like: kabhi-kabhi profile khol ke dekhna, phir add
        if random.random() < 0.5:
            try:
                await client(GetFullUserRequest(user))
                await asyncio.sleep(random.uniform(2, 6))
            except Exception:
                pass
        # v5.7.1: ALREADY-MEMBER CHECK. 22 Sep: 13 me se 12 "adds" aise users the jo pehle se group me the —
        # Telegram InviteToChannel unpe silently "ok" deta hai (na error, na missing_invitees) → fake count, slot waste.
        try:
            await client(GetParticipantRequest(target, user))
            await sec_col("queue").update_one({"_id": doc["_id"]}, {"$set": {"status": "already_member", "checked_at": now_ts()}})
            try:
                await sec_col("blacklist").insert_one({"user_id": uid, "added_by": "already_member", "added_at": 0, "seen_at": now_ts()})
            except Exception:
                pass
            logger.info(f"↩️ {uid} already in group — skip (not counted)")
            await asyncio.sleep(random.uniform(2, 5))
            continue
        except UserNotParticipantError:
            pass
        except Exception as e:
            logger.debug(f"participant check {uid}: {type(e).__name__}")
        ok, code = await attempt_add(client, target, user)
        if ok:
            done += 1
            try:
                await sec_col("blacklist").insert_one({"user_id": uid, "added_by": acc, "added_at": now_ts()})
            except Exception:
                pass
            await sec_col("queue").update_one({"_id": doc["_id"]}, {"$set": {"status": "added", "added_by": acc, "added_at": now_ts()}})
            await db.accounts_pool.update_one({"account_id": acc}, {"$inc": {"daily_adds": 1, "total_added": 1}, "$set": {"last_used": now_ts()}})
            await log_event("add", acc, user_id=uid, st=fresh.get("tg_status"))
            if fresh.get("tg_status") in ACTIVE_STATUSES:
                await active_quota_use()
            logger.info(f"✅ [{acc} T{tier}] added {uid} [{fresh.get('tg_status')}] ({done}/{todo})")
            if done < todo:
                gap = rnd(Config.IN_SESSION_GAP)
                logger.info(f"   ⏸ in-session gap {gap}s")
                await asyncio.sleep(gap)
            continue
        if code.startswith("skip_user"):
            await sec_col("queue").update_one({"_id": doc["_id"]}, {"$set": {"status": "invalid", "reason": code}})
            await asyncio.sleep(random.uniform(5, 15))
            continue
        logger.warning(f"❌ [{acc}] {uid}: {code}")
        if code.startswith("flood"):
            # v5.6 (user rule): jis target ki wajah se ASLI flood/spam aaya, use BLOCK list me daalo — koi account dobara touch nahi karega.
            # v5.8.3: pehle SpamBot se poocho. Account clean (= group per-inviter throttle) aur target pehli baar → target nirdosh,
            #         block nahi; 2 din baad ke liye wapas queue me (not_before, taaki re-pend hokar phir pehla na uthe — 17 Sep wala case).
            #         Wahi target doosri baar flood karaye (magnet) ya SpamBot limited/flagged/unknown bole → block.
            prior = bool(await sec_col("blocked").find_one({"user_id": uid}, {"_id": 1})) or int(doc.get("throttle_hits") or 0) >= 1
            st, verdict = await handle_flood(client, acc, code, repeat_target=prior)
            if verdict == "ok" and not prior:
                await sec_col("queue").update_one({"_id": doc["_id"]}, {
                    "$set": {"status": "pending", "last_flood_at": now_ts(), "not_before": now_ts() + 2 * 86400},
                    "$inc": {"throttle_hits": 1, "score": -30}, "$unset": {"processing_at": "", "processing_by": ""}})   # v5.9.3: score −30 → top pe wapas nahi
                await log_event("requeue", acc, user_id=uid, code=code, note="group throttle (SpamBot clean) — target not blocked")
                logger.info(f"↩️ {uid} (@{doc.get('username')}) requeued (not_before +2d) — group throttle, account clean")
            else:
                await block_user(uid, doc, acc, code if verdict != "ok" else f"{code} (repeat target)")
            return done, "flood"
        if code.startswith("admin_required"):
            await sec_col("queue").update_one({"_id": doc["_id"]}, {"$set": {"status": "pending"}, "$unset": {"processing_at": "", "processing_by": ""}})
            await set_state(acc, STATE_RESTING, code, rest_until=now_ts() + 6 * 3600)
            return done, "admin_required"
        # generic error (bad hash, deleted user, etc.) → user invalid, session CONTINUES
        await sec_col("queue").update_one({"_id": doc["_id"]}, {"$set": {"status": "invalid", "reason": code[:80]}})
        await asyncio.sleep(random.uniform(5, 15))
    return done, "ok" if done else "no_adds"


async def injector_engine():
    logger.info("💉 Injector started (human-paced)")
    while is_engine_running:
        try:
            # v5.15: calendar-date lock. 18 Dec 2026 agri, 19 Dec general, alternate.
            ikey = current_add_section()
            set_active_section(ikey)
            apply_section_runtime(ikey)
            await heartbeat("injector", pace=Config.PACE, cap=Config.GLOBAL_MAX_ADDS_PER_DAY, section=ikey, target=(active_section().get("target") or Config.TARGET_GROUP))
            await lifecycle_tick()
            if await is_paused() or not in_active_hours():
                await asyncio.sleep(600)
                continue
            if await breaker_active():
                logger.info("🔌 breaker active, sleeping 30 min")
                await asyncio.sleep(1800)
                continue
            today = await global_adds_today()
            if today >= Config.GLOBAL_MAX_ADDS_PER_DAY:
                logger.info(f"🧯 global cap {today}/{Config.GLOBAL_MAX_ADDS_PER_DAY}; sleeping 1h")
                await asyncio.sleep(3600)
                continue
            if await sec_col("queue").count_documents({"status": "pending"}) == 0:
                await asyncio.sleep(600)
                continue
            if random.random() < Config.IDLE_TURN_PROB:
                z = rnd(Config.IDLE_TURN_SLEEP)
                logger.info(f"🧘 idle turn {z}s (human irregularity)")
                await asyncio.sleep(z)
                continue
            account = await pick_injector_account()
            if not account:
                logger.info("😴 no eligible account right now (tier caps / 45-min gap / states). Sleeping 15 min")
                await asyncio.sleep(900)
                continue
            acc = account["account_id"]
            logger.info(f"🔄 {acc} [T{account.get('tier', 2)} {account.get('state')}] daily {account.get('daily_adds', 0)}/{Config.TIER_DAILY.get(account.get('tier', 2), 2)} | global {today}/{Config.GLOBAL_MAX_ADDS_PER_DAY}")
            client = make_client(account["session_string"], acc)
            hb = asyncio.create_task(lock_heartbeat(acc))
            try:
                await client.connect()
                if not await client.is_user_authorized():
                    await mark_session_dead(acc, "unauthorized")
                    continue
                adds, outcome = await inject_session(client, acc, account)
                await db.accounts_pool.update_one({"account_id": acc}, {"$set": {"last_used": now_ts(), "last_outcome": outcome}})
                if outcome in ("ok", "queue_empty", "error") and adds > 0 and account.get("state") == STATE_ACTIVE and not account.get("clean_since"):
                    await db.accounts_pool.update_one({"account_id": acc}, {"$set": {"clean_since": now_ts()}})
                logger.info(f"   session done: {adds} adds, outcome={outcome}")
            except DEAD_SESSION_ERRORS as e:
                await mark_session_dead(acc, type(e).__name__)
            except Exception as e:
                logger.error(f"⚠️ injector {acc}: {type(e).__name__}: {e}")
            finally:
                hb.cancel()
                try:
                    await client.disconnect()
                except Exception:
                    pass
                await release_account(acc)
            gap = rnd(Config.BETWEEN_ACCOUNTS_GAP)
            logger.info(f"⏭ next account in {gap}s")
            await asyncio.sleep(gap)
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error(f"Injector loop: {type(e).__name__}: {e}")
            await asyncio.sleep(60)


# ==========================================================
# v5.13 MESSENGER / DM TRACK  (role "dm" accounts)
# ==========================================================
def dm_in_hours() -> bool:
    try:
        a, b = (int(x) for x in Config.DM_ACTIVE_HOURS_IST.split("-"))
    except Exception:
        a, b = 9, 21
    return a <= datetime.now(Config.IST).hour < b


async def dm_paused_until() -> float:
    cfg = await db.system_config.find_one({"_id": "config"}, {"dm_paused_until": 1, "dm_paused": 1}) or {}
    if cfg.get("dm_paused"):
        return float("inf")
    return float(cfg.get("dm_paused_until") or 0)


def dm_cap(account: dict) -> int:
    return Config.DM_TIER_DAILY.get(int(account.get("dm_tier", 1) or 1), 8)


async def dm_sent_today() -> int:
    return await db.events.count_documents({"kind": "dm_sent", "t": {"$gt": ist_day_start_ts()}})


async def pick_dm_account():
    now = now_ts()
    q = {"roles": "dm", "state": {"$in": [STATE_ACTIVE, STATE_PROBATION]},
         "dm_last_used": {"$not": {"$gt": now - Config.DM_SAME_ACCOUNT_MIN_GAP}},
         "$expr": {"$lt": [{"$ifNull": ["$dm_daily", 0]},
                           {"$switch": {"branches": [{"case": {"$eq": [{"$ifNull": ["$dm_tier", 1]}, t]}, "then": d} for t, d in Config.DM_TIER_DAILY.items()],
                                        "default": Config.DM_TIER_DAILY[1]}}]}}
    return await claim_account(q, "dm_last_used")


async def pick_dm_target(acc: str):
    """Privacy-restricted (add impossible) + username + recent online + good score + kabhi DM nahi hua. Atomic claim."""
    now = now_ts()
    base = {"username": {"$nin": [None, ""]}, "dm_status": {"$exists": False},
            "$or": [{"status": "invalid", "reason": {"$regex": "privacy|UserPrivacyRestricted", "$options": "i"}},
                    {"status": "dm_pending"}]}
    for lane, extra in (("hot", {"score": {"$gte": Config.DM_MIN_SCORE}, "tg_status": {"$in": list(ACTIVE_STATUSES)}}),
                        ("warm", {"score": {"$gte": Config.DM_MIN_SCORE}, "last_online": {"$gte": now - Config.DM_RECENT_ONLINE_DAYS * 86400}}),
                        ("any", {"score": {"$gte": Config.DM_MIN_SCORE}})):
        doc = await sec_col("queue").find_one_and_update({**base, **extra}, {"$set": {"dm_status": "processing", "dm_by": acc, "dm_at": now}},
                                                         sort=[("score", DESCENDING)], return_document=ReturnDocument.AFTER)
        if doc:
            return doc, lane
    return None, None


async def dm_release(doc, status: str, reason: str = "", **extra):
    await sec_col("queue").update_one({"_id": doc["_id"]}, {"$set": {"dm_status": status, "dm_reason": reason[:80], "dm_at": now_ts(), **extra}})


async def dm_invite_link(client: TelegramClient, acc: str, account: dict, target) -> str:
    """Per-account named invite link (join attribution). Admin rights ho to khud banao, warna bot `dm link` se set ya default."""
    if account.get("dm_invite_link"):
        return account["dm_invite_link"]
    try:
        r = await client(ExportChatInviteRequest(target, title=f"dm-{acc}"[:32]))
        link = r.link.replace("https://", "")
        await db.accounts_pool.update_one({"account_id": acc}, {"$set": {"dm_invite_link": link}})
        logger.info(f"🔗 [dm] {acc} invite link created {link}")
        return link
    except Exception as e:
        logger.info(f"[dm] {acc} cannot create named link ({type(e).__name__}) → default link")
        return Config.DM_DEFAULT_LINK


def dm_render(name: str, link: str, ti: int | None = None, gi: int | None = None) -> str:
    """Template x greeting rotation (random) — har DM thoda alag dikhe."""
    name = (name or "").strip().split(" ")[0][:24] or "Student"
    tpl = Config.DM_TEMPLATES[ti if ti is not None else random.randrange(len(Config.DM_TEMPLATES))]
    g_hi, g_en = Config.DM_GREETINGS[gi if gi is not None else random.randrange(len(Config.DM_GREETINGS))]
    return tpl.format(g_hi=g_hi.format(name=name), g_en=g_en.format(name=name), link=link)


async def dm_cleanup_chat(client: TelegramClient, user, acc: str, uid: int):
    """Send ke 1-3 min baad: agar user ne reply nahi kiya to chat SIRF apni side se delete (revoke=False → dusri taraf message rahta hai)."""
    try:
        await asyncio.sleep(rnd(Config.DM_DELETE_AFTER))
        msgs = await client.get_messages(user, limit=5)
        if any(not m.out for m in msgs):
            logger.info(f"[dm {acc}] {uid} replied already → chat rakha")
            return
        await client.delete_dialog(user, revoke=False)
        logger.info(f"🧹 [dm {acc}] chat {uid} apni side se delete")
    except Exception as e:
        logger.info(f"[dm] cleanup {acc}/{uid}: {type(e).__name__}: {e}")


async def dm_handle_flood(client: TelegramClient, acc: str, code: str) -> str:
    info = await ask_spambot(client)
    st = await apply_verdict(acc, info, f"dm_flood:{code}")
    a = await db.accounts_pool.find_one({"account_id": acc}, {"dm_tier": 1}) or {}
    await db.accounts_pool.update_one({"account_id": acc}, {"$set": {"dm_tier": max(1, int(a.get("dm_tier", 1) or 1) - 1), "dm_clean_since": 0}})
    await log_event("dm_flood", acc, code=code, verdict=info["verdict"], new_state=st)
    floods = await db.events.count_documents({"kind": "dm_flood", "t": {"$gt": ist_day_start_ts()}})
    if floods >= Config.DM_BREAKER_FLOODS:
        until = now_ts() + 24 * 3600
        await db.system_config.update_one({"_id": "config"}, {"$set": {"dm_paused_until": until}}, upsert=True)
        await notify_admin(f"🔌 *DM BREAKER* — {floods} DM floods aaj. DM track {ist(until)} IST tak paused. `dm resume` se force-on.")
    return st


async def dm_check_replies(client: TelegramClient, acc: str):
    """Session start pe: jin users ko DM bheja tha unke unread replies padho → admin ko forward, opt-out → blacklist. Auto-reply kabhi nahi."""
    try:
        async for d in client.iter_dialogs(limit=25):
            if not d.is_user or not d.unread_count or not d.message or d.message.out:
                continue
            uid = d.entity.id
            doc = await sec_col("queue").find_one({"user_id": uid, "dm_status": {"$in": ["sent", "replied", "joined"]}}, {"_id": 1, "username": 1, "name": 1, "dm_status": 1})
            if not doc:
                continue
            text = (d.message.message or "").strip()
            low = text.lower()
            await client.send_read_acknowledge(d.entity)
            if any(w in low for w in Config.DM_OPTOUT_WORDS) and len(low) < 40:
                await dm_release(doc, "optout", text[:60])
                await block_user(uid, doc, acc, "dm_optout")
                await log_event("dm_optout", acc, user_id=uid, note=text[:100])
            elif doc.get("dm_status") != "joined":
                await dm_release(doc, "replied", text[:60])
                await log_event("dm_reply", acc, user_id=uid, note=text[:200])
            await notify_admin(f"💬 *DM reply* → `{acc}` se @{doc.get('username')} ({(doc.get('name') or '')[:20]}):\n{text[:300]}")
    except Exception as e:
        logger.info(f"[dm] replies {acc}: {type(e).__name__}: {e}")


async def dm_verify_joins(client: TelegramClient, acc: str, target, budget: int = 12):
    """24h+ purane 'sent' DMs ke liye GetParticipant → joined? (per session max `budget` checks)."""
    cutoff = now_ts() - 24 * 3600
    cur = sec_col("queue").find({"dm_by": acc, "dm_status": {"$in": ["sent", "replied"]}, "dm_at": {"$lt": cutoff},
                                 "$or": [{"dm_verified_at": {"$exists": False}}, {"dm_verified_at": {"$lt": now_ts() - 3 * 86400}}]}).limit(budget)
    async for doc in cur:
        try:
            ent = await resolve_entity(client, doc)
            if not ent:
                await sec_col("queue").update_one({"_id": doc["_id"]}, {"$set": {"dm_verified_at": now_ts()}})
                continue
            await client(GetParticipantRequest(target, ent))
            await dm_release(doc, "joined", "verified", dm_joined_at=now_ts(), dm_verified_at=now_ts())
            await db.accounts_pool.update_one({"account_id": acc}, {"$inc": {"dm_joined": 1}})
            await log_event("dm_joined", acc, user_id=doc["user_id"])
            logger.info(f"🎉 [dm] {doc['user_id']} joined via {acc}")
        except UserNotParticipantError:
            await sec_col("queue").update_one({"_id": doc["_id"]}, {"$set": {"dm_verified_at": now_ts()}})
        except FloodWaitError:
            break
        except Exception:
            await sec_col("queue").update_one({"_id": doc["_id"]}, {"$set": {"dm_verified_at": now_ts()}})
        await asyncio.sleep(random.uniform(3, 8))


async def dm_session(client: TelegramClient, acc: str, account: dict) -> tuple[int, str]:
    target = await join_target(client)
    try:
        await client.send_read_acknowledge(target)
    except Exception:
        pass
    await dm_check_replies(client, acc)
    if random.random() < 0.5:
        await dm_verify_joins(client, acc, target)
    link = await dm_invite_link(client, acc, account, target)
    tier = int(account.get("dm_tier", 1) or 1)
    todo = max(0, min(Config.DM_PER_SESSION.get(tier, 1), dm_cap(account) - int(account.get("dm_daily", 0) or 0)))
    done, attempts = 0, 0
    while done < todo and attempts < todo * 3 + 2:
        attempts += 1
        doc, lane = await pick_dm_target(acc)
        if not doc:
            return done, "queue_empty"
        uid = doc["user_id"]
        if await sec_col("blocked").find_one({"user_id": uid}, {"_id": 1}) or await sec_col("blacklist").find_one({"user_id": uid}, {"_id": 1}):
            await dm_release(doc, "skipped", "blocked_or_added")
            continue
        user = await resolve_entity(client, doc)
        if not user or getattr(user, "bot", False) or getattr(user, "deleted", False):
            await dm_release(doc, "invalid", "unresolvable_or_bot")
            continue
        try:   # already member? (DM ki zaroorat nahi)
            await client(GetParticipantRequest(target, user))
            await dm_release(doc, "already_member")
            continue
        except UserNotParticipantError:
            pass
        except Exception:
            pass
        if Config.TEST_MODE:
            logger.info(f"🧪 [DRY dm] {acc} → {uid}")
            await dm_release(doc, "sent", "dry")
            done += 1
            continue
        try:
            await asyncio.sleep(random.uniform(3, 9))           # profile dekhna → type karna
            try:
                await client.action(user, "typing")
                await asyncio.sleep(random.uniform(4, 9))
            except Exception:
                pass
            msg = await client.send_message(user, dm_render(getattr(user, "first_name", None) or doc.get("name"), link), link_preview=True)
        except PeerFloodError:
            await sec_col("queue").update_one({"_id": doc["_id"]}, {"$unset": {"dm_status": "", "dm_by": "", "dm_reason": ""}})
            st = await dm_handle_flood(client, acc, "flood_peer")
            return done, "flood"
        except FloodWaitError as e:
            await sec_col("queue").update_one({"_id": doc["_id"]}, {"$unset": {"dm_status": "", "dm_by": "", "dm_reason": ""}})
            if e.seconds > 1800:
                st = await dm_handle_flood(client, acc, f"flood_wait_{e.seconds}")
                return done, "flood"
            await asyncio.sleep(e.seconds + 15)
            continue
        except (UserIsBlockedError, YouBlockedUserError, UserPrivacyRestrictedError, InputUserDeactivatedError, PeerIdInvalidError, ChatWriteForbiddenError) as e:
            await dm_release(doc, "failed", type(e).__name__)
            await asyncio.sleep(random.uniform(5, 15))
            continue
        except DEAD_SESSION_ERRORS:
            raise
        except Exception as e:
            await dm_release(doc, "failed", f"{type(e).__name__}: {e}")
            await asyncio.sleep(random.uniform(5, 15))
            continue
        done += 1
        await dm_release(doc, "sent", lane, dm_msg_id=getattr(msg, "id", None))
        await db.accounts_pool.update_one({"account_id": acc}, {"$inc": {"dm_daily": 1, "dm_total": 1}, "$set": {"dm_last_used": now_ts()}})
        await log_event("dm_sent", acc, user_id=uid, lane=lane)
        logger.info(f"✉️ [dm {acc} T{tier}] sent → {uid} @{doc.get('username')} [{lane}] ({done}/{todo})")
        t0 = now_ts()
        await dm_cleanup_chat(client, user, acc, uid)       # 1-3 min baad apni side se chat delete
        if done < todo:
            await asyncio.sleep(max(30, rnd(Config.DM_IN_SESSION_GAP) - (now_ts() - t0)))
    return done, "ok" if done else "no_dm"


async def messenger_engine():
    logger.info("✉️ Messenger (DM track) started")
    while is_engine_running:
        try:
            set_active_section("agri")   # DM track account-level process; agri collections/override lock
            await heartbeat("messenger")
            if await is_paused() or not dm_in_hours():
                await asyncio.sleep(600)
                continue
            if await dm_paused_until() > now_ts():
                await asyncio.sleep(1800)
                continue
            if not await db.accounts_pool.count_documents({"roles": "dm"}):
                await asyncio.sleep(3600)
                continue
            account = await pick_dm_account()
            if not account:
                await asyncio.sleep(900)
                continue
            acc = account["account_id"]
            logger.info(f"✉️ [dm] {acc} [T{account.get('dm_tier', 1)} {account.get('state')}] today {account.get('dm_daily', 0)}/{dm_cap(account)}")
            client = make_client(account["session_string"], acc)
            hb = asyncio.create_task(lock_heartbeat(acc))
            try:
                await client.connect()
                if not await client.is_user_authorized():
                    await mark_session_dead(acc, "unauthorized")
                    continue
                n, outcome = await dm_session(client, acc, account)
                upd = {"dm_last_used": now_ts(), "last_outcome": f"dm:{outcome}"}
                if n > 0 and account.get("state") == STATE_ACTIVE and not account.get("dm_clean_since"):
                    upd["dm_clean_since"] = now_ts()
                await db.accounts_pool.update_one({"account_id": acc}, {"$set": upd})
                logger.info(f"   [dm] session done: {n} sent, outcome={outcome}")
                if outcome == "queue_empty":
                    await asyncio.sleep(3600)
            except DEAD_SESSION_ERRORS as e:
                await mark_session_dead(acc, type(e).__name__)
            except Exception as e:
                logger.error(f"⚠️ messenger {acc}: {type(e).__name__}: {e}")
            finally:
                hb.cancel()
                try:
                    await client.disconnect()
                except Exception:
                    pass
                await release_account(acc)
            await asyncio.sleep(rnd(Config.DM_BETWEEN_ACCOUNTS_GAP))
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error(f"Messenger loop: {type(e).__name__}: {e}")
            await asyncio.sleep(60)


async def build_dm_status() -> str:
    d0 = ist_day_start_ts()
    sent = await db.events.count_documents({"kind": "dm_sent", "t": {"$gt": d0}})
    joined = await db.events.count_documents({"kind": "dm_joined", "t": {"$gt": d0}})
    replied = await db.events.count_documents({"kind": "dm_reply", "t": {"$gt": d0}})
    floods = await db.events.count_documents({"kind": "dm_flood", "t": {"$gt": d0}})
    tot_sent = await sec_col("queue").count_documents({"dm_status": {"$in": ["sent", "replied", "joined"]}})
    tot_join = await sec_col("queue").count_documents({"dm_status": "joined"})
    pool = await sec_col("queue").count_documents({"dm_status": {"$exists": False}, "username": {"$nin": [None, ""]}, "score": {"$gte": Config.DM_MIN_SCORE},
                                                   "status": "invalid", "reason": {"$regex": "privacy|UserPrivacyRestricted", "$options": "i"}})
    pu = await dm_paused_until()
    lines = [f"✉️ *DM track* {VERSION} | {'PAUSED' if pu == float('inf') else ('breaker till ' + ist(pu)) if pu > now_ts() else 'running'} | {'hrs' if dm_in_hours() else 'off-hours'} ({Config.DM_ACTIVE_HOURS_IST} IST)",
             f"today: sent {sent} · replied {replied} · joined {joined} · floods {floods}",
             f"total: sent {tot_sent} · joined {tot_join} ({(tot_join * 100 // tot_sent) if tot_sent else 0}%) · pool left {pool}", ""]
    async for a in db.accounts_pool.find({"roles": "dm"}, {"session_string": 0}).sort("account_id", 1):
        lines.append(f"{STATE_ICON.get(a.get('state'), '•')} `{a['account_id']}` {a.get('state')} | dmT{a.get('dm_tier', 1)} {a.get('dm_daily', 0)}/{dm_cap(a)} | total {a.get('dm_total', 0)} → joined {a.get('dm_joined', 0)} | link {'✓' if a.get('dm_invite_link') else 'default'}")
    return "\n".join(lines)


# ==========================================================
# ADMIN BOT
# =====================================================================================
# WARM-UP TRACK (v5.14) — naya account 7 din "insaan" jaisa: partner se padhai ki baat, roz 1 channel join, group padhna
# =====================================================================================
def warmup_in_hours() -> bool:
    try:
        a, b = (int(x) for x in Config.WARMUP_ACTIVE_HOURS_IST.split("-"))
    except Exception:
        a, b = 9, 21
    return a <= datetime.now(Config.IST).hour < b


async def warmup_ensure_contacts(ca: TelegramClient, cb: TelegramClient, a: dict, b: dict):
    """Dono ek-dusre ke contacts me (limited account bhi contact ko message kar sakta hai)."""
    for cli, other in ((ca, b), (cb, a)):
        ph = (other.get("phone") or "").lstrip("+")
        if not ph:
            continue
        try:
            await cli(ImportContactsRequest([InputPhoneContact(client_id=random.randint(1, 1 << 30), phone="+" + ph,
                                                               first_name=other.get("first_name") or other.get("name") or "Friend", last_name="")]))
        except Exception as e:
            logger.info(f"[warmup] import contact: {type(e).__name__}")


async def warmup_join_one(client: TelegramClient, acc: str, joined: list):
    """Roz ek naya channel (source list se) — sabse pehle target group."""
    cfg = await db.system_config.find_one({"_id": "config"}) or {}
    cands = [Config.TARGET_GROUP.strip().lstrip("@")] + [c.lstrip("@") for c in cfg.get("source_channels", [])]
    for ch in cands:
        if ch in joined or not ch:
            continue
        try:
            if ch == Config.TARGET_GROUP.strip().lstrip("@"):
                ent = await join_target(client)
            else:
                ent = await client.get_entity(ch)
                await client(JoinChannelRequest(ent))
            await asyncio.sleep(random.uniform(5, 15))
            try:
                await client.send_read_acknowledge(ent)
            except Exception:
                pass
            await db.accounts_pool.update_one({"account_id": acc}, {"$addToSet": {"warmup_joined": ch}})
            logger.info(f"[warmup {acc}] joined {ch}")
            return ch
        except FloodWaitError as e:
            logger.info(f"[warmup {acc}] join floodwait {e.seconds}")
            return None
        except Exception as e:
            logger.info(f"[warmup {acc}] join {ch}: {type(e).__name__}")
            await db.accounts_pool.update_one({"account_id": acc}, {"$addToSet": {"warmup_joined": ch}})   # skip permanently
    return None


async def warmup_read_target(client: TelegramClient):
    """Group kholke padhna (read ack) — passive activity."""
    try:
        ent = await client.get_entity(Config.TARGET_GROUP.strip())
        await client.get_messages(ent, limit=20)
        await asyncio.sleep(random.uniform(10, 40))
        await client.send_read_acknowledge(ent)
    except Exception:
        pass


async def warmup_graduate(client: TelegramClient, a: dict):
    """Warm-up khatam → SpamBot clean? → add-track (probation T1). Nahi to +3 din."""
    acc = a["account_id"]
    info = await ask_spambot(client)
    if info["verdict"] == "ok":
        await db.accounts_pool.update_one({"account_id": acc}, {
            "$set": {"roles": ["add"], "tier": 1, "strikes": 0, "clean_since": now_ts(), "daily_adds": 0,
                     "probation_until": now_ts() + Config.PROBATION_DAYS * 86400, "last_used": now_ts(),
                     "spambot_text": info["text"], "spambot_checked_at": now_ts()},
            "$unset": {"warmup_next_at": "", "warmup_partner": ""}})
        await set_state(acc, STATE_PROBATION, "warm-up done, spambot clean")
        await log_event("warmup_done", acc, verdict="ok")
        await notify_admin(f"🎓 `{acc}` ({a.get('name')}) warm-up poora — SpamBot clean → *add track* (T1, probation {Config.PROBATION_DAYS}d)")
        return True
    await db.accounts_pool.update_one({"account_id": acc}, {"$set": {"warmup_until": now_ts() + 3 * 86400, "spambot_text": info["text"], "spambot_checked_at": now_ts()}})
    await log_event("warmup_extend", acc, verdict=info["verdict"])
    await notify_admin(f"⏳ `{acc}` ({a.get('name')}) warm-up ke baad bhi SpamBot: *{info['verdict']}* → 3 din aur warm-up.\n{info['text'][:200]}")
    return False


async def warmup_session(ca: TelegramClient, cb: TelegramClient, a: dict, b: dict):
    acc = a["account_id"]
    if not a.get("warmup_contacts_ok"):
        await warmup_ensure_contacts(ca, cb, a, b)
        await db.accounts_pool.update_one({"account_id": acc}, {"$set": {"warmup_contacts_ok": True}})
        await asyncio.sleep(random.uniform(20, 60))
    async def _resolve(cli, other):
        for key in ("+" + (other.get("phone") or "").lstrip("+") if other.get("phone") else None, other.get("tg_username"), other.get("tg_user_id")):
            if not key:
                continue
            try:
                return await cli.get_entity(key)
            except Exception as e:
                logger.info(f"[warmup] resolve {key}: {type(e).__name__}")
        raise RuntimeError(f"partner resolve failed: {other.get('account_id')}")
    ea = await _resolve(cb, a)
    eb = await _resolve(ca, b)
    lines = warmup_talk.build_session(int(a.get("warmup_thread_idx", 0) or 0))
    sent = 0
    for who, text in lines:
        cli, peer, reader, rpeer = (ca, eb, cb, ea) if who == "A" else (cb, ea, ca, eb)
        try:
            try:
                async with cli.action(peer, "typing"):
                    await asyncio.sleep(min(25, 2 + len(text) / 9))
            except Exception:
                await asyncio.sleep(3)
            await cli.send_message(peer, text)
            sent += 1
            await asyncio.sleep(random.uniform(4, 20))
            try:
                await reader.send_read_acknowledge(rpeer)
            except Exception:
                pass
            await asyncio.sleep(rnd(Config.WARMUP_LINE_GAP))
        except FloodWaitError as e:
            logger.warning(f"[warmup {acc}] floodwait {e.seconds} after {sent} msgs")
            break
        except Exception as e:
            logger.error(f"[warmup {acc}] line {sent} ({who}): {type(e).__name__}: {e}")
            break
    return sent


async def warmup_engine():
    logger.info("🌱 Warm-up engine started")
    while is_engine_running:
        try:
            set_active_section("agri")   # warm-up account-level process; agri collections/override lock
            await heartbeat("warmup")
            if not warmup_in_hours() or await is_paused():
                await asyncio.sleep(900)
                continue
            now = now_ts()
            a = await claim_account({"state": STATE_WARMING, "warmup_next_at": {"$not": {"$gt": now}}}, "warmup_next_at")
            if not a:
                await asyncio.sleep(600)
                continue
            acc = a["account_id"]
            hb = asyncio.create_task(lock_heartbeat(acc))
            b = None
            ca = make_client(a["session_string"], acc)
            cb = None
            try:
                await ca.connect()
                if not await ca.is_user_authorized():
                    await mark_session_dead(acc, "unauthorized")
                    continue
                # graduation?
                if a.get("warmup_until", 0) and now >= a["warmup_until"]:
                    if await warmup_graduate(ca, a):
                        continue
                day_key = datetime.now(Config.IST).strftime("%Y-%m-%d")
                if a.get("warmup_day_key") != day_key:
                    await db.accounts_pool.update_one({"account_id": acc}, {"$set": {"warmup_day_key": day_key, "warmup_today": 0, "warmup_joined_today": False}})
                    a["warmup_today"], a["warmup_joined_today"] = 0, False
                if int(a.get("warmup_today", 0) or 0) >= Config.WARMUP_SESSIONS_PER_DAY:
                    nxt = ist_day_start_ts() + 86400 + 9 * 3600 + random.randint(0, 3600)
                    await db.accounts_pool.update_one({"account_id": acc}, {"$set": {"warmup_next_at": nxt}})
                    continue
                # 1) passive: group padho ; 2) roz 1 join
                await warmup_read_target(ca)
                if not a.get("warmup_joined_today"):
                    if await warmup_join_one(ca, acc, a.get("warmup_joined", []) or []):
                        await db.accounts_pool.update_one({"account_id": acc}, {"$set": {"warmup_joined_today": True}})
                # 3) partner conversation
                sent = 0
                pid = a.get("warmup_partner")
                if pid:
                    b = await claim_account({"account_id": pid, "state": {"$ne": STATE_DEAD}}, "last_used")
                    if b:
                        cb = make_client(b["session_string"], pid)
                        await cb.connect()
                        if await cb.is_user_authorized():
                            sent = await warmup_session(ca, cb, a, b)
                        else:
                            logger.warning(f"[warmup] partner {pid} unauthorized")
                    else:
                        logger.info(f"[warmup] partner {pid} busy — baad me")
                nxt = now_ts() + rnd(Config.WARMUP_SESSION_GAP) if (sent or not pid) else now_ts() + 1800
                upd = {"warmup_next_at": nxt, "last_outcome": f"warmup:{sent}msgs"}
                inc = {"warmup_msgs": sent}
                if sent:
                    upd["warmup_thread_idx"] = int(a.get("warmup_thread_idx", 0) or 0) + 1
                    inc["warmup_today"] = 1
                await db.accounts_pool.update_one({"account_id": acc}, {"$set": upd, "$inc": inc})
                await log_event("warmup", acc, note=f"{sent} msgs")
                logger.info(f"🌱 [warmup {acc}] session: {sent} msgs, next {datetime.fromtimestamp(nxt, Config.IST).strftime('%H:%M')}")
            except DEAD_SESSION_ERRORS as e:
                await mark_session_dead(acc, type(e).__name__)
            except Exception as e:
                logger.error(f"⚠️ warmup {acc}: {type(e).__name__}: {e}")
                await db.accounts_pool.update_one({"account_id": acc}, {"$set": {"warmup_next_at": now_ts() + 3600}})
            finally:
                hb.cancel()
                for cli in (ca, cb):
                    try:
                        if cli:
                            await cli.disconnect()
                    except Exception:
                        pass
                await release_account(acc)
                if b:
                    await release_account(b["account_id"])
            await asyncio.sleep(random.uniform(60, 180))
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error(f"warmup loop: {type(e).__name__}: {e}")
            await asyncio.sleep(300)


async def build_warmup_status() -> str:
    rows = []
    async for a in db.accounts_pool.find({"state": STATE_WARMING}, {"_id": 0, "session_string": 0}):
        left = max(0, (a.get("warmup_until", 0) - now_ts()) / 86400)
        rows.append(f"🌱 `{a['account_id']}` {a.get('name', '')} | partner `{a.get('warmup_partner', '-')}` | aaj {a.get('warmup_today', 0)}/{Config.WARMUP_SESSIONS_PER_DAY} sessions, total {a.get('warmup_msgs', 0)} msgs | joined {len(a.get('warmup_joined', []) or [])} | {left:.1f} din baaki | next {datetime.fromtimestamp(a.get('warmup_next_at', 0) or 0, Config.IST).strftime('%d %b %H:%M')}")
    return "\n".join(rows) or "koi account warm-up me nahi"


# ==========================================================
admin_client = None
if Config.BOT_TOKEN and Config.ENABLE_ADMIN_BOT and Config.API_ID and Config.API_HASH:
    admin_client = TelegramClient(StringSession(), Config.API_ID, Config.API_HASH)


async def notify_admin(text: str):
    if not admin_client or not Config.ADMIN_USERNAME or not admin_client.is_connected():
        return
    try:
        await admin_client.send_message(Config.ADMIN_USERNAME, text)
    except Exception as e:
        logger.warning(f"notify_admin: {e}")


async def _is_admin(event) -> bool:
    if not Config.ADMIN_USERNAME:
        return False
    admin = Config.ADMIN_USERNAME.lstrip("@").lower()
    s = getattr(event, "sender", None)
    if s is None and hasattr(event, "get_sender"):
        try:
            s = await event.get_sender()
        except Exception:
            s = None
    if s is None:
        return False
    if admin.isdigit() and str(s.id) == admin:
        return True
    return bool(getattr(s, "username", None)) and s.username.lower() == admin


STATE_ICON = {STATE_ACTIVE: "🟢", STATE_PROBATION: "🟡", STATE_RESTING: "💤", STATE_LIMITED: "⛔",
              STATE_FLAGGED: "🚩", STATE_DEAD: "💀"}


def _status_display_name(a: dict) -> str:
    """Status command me phone/account IDs nahi — readable naam, username fallback."""
    full_name = " ".join(str(x).strip() for x in (a.get("first_name"), a.get("last_name")) if x)
    for value in (a.get("name"), full_name, a.get("tg_username")):
        text = str(value or "").strip().lstrip("@")
        if not text:
            continue
        # Agar kisi purane record ka name field phone hi ho, usko bhi status me mat dikhayein.
        text = re.sub(r"(?<!\w)\+?\d[\d\s().-]{7,}\d(?!\w)", "", text).strip(" -|")
        if text and not re.fullmatch(r"[+()\d\s.-]+", text):
            return text.replace("`", "ˋ")[:32]
    return "Unnamed account"


async def build_status() -> str:
    old = active_key()
    add_key = current_add_section()
    cfg = await db.system_config.find_one({"_id": SECTIONS[add_key]["config_id"]}) or {}
    br = float(cfg.get("breaker_until") or 0)
    set_active_section(add_key)
    apply_section_runtime(add_key)
    today = await global_adds_today()
    section_line = (f"📆 add-day *{SECTIONS[add_key]['label']}* → `{SECTIONS[add_key]['target'] or Config.TARGET_GROUP}` "
                    f"(schedule anchor {SECTION_SCHEDULE['anchor']}: agri then alternate; "
                    f"config `{SECTIONS[add_key]['config_id']}`)")
    # Read only fields needed for the report; never include session strings or phone fields.
    projection = {"account_id": 1, "name": 1, "first_name": 1, "last_name": 1, "tg_username": 1,
                  "state": 1, "duplicate": 1, "duplicate_of": 1, "tier": 1, "locked_by": 1,
                  "advocate": 1, "roles": 1, "dm_tier": 1, "dm_daily": 1, "dm_joined": 1,
                  "strikes": 1, "limited_until": 1, "rest_until": 1, "flagged_recheck_at": 1,
                  "probation_until": 1, "daily_adds": 1, "last_harvest_time": 1}
    accounts = [a async for a in db.accounts_pool.find({}, projection).sort("account_id", 1)]
    counts = {}
    name_by_id = {}
    for a in accounts:
        k = "dup" if a.get("duplicate") else a.get("state", "?")
        counts[k] = counts.get(k, 0) + 1
        name_by_id[a.get("account_id")] = _status_display_name(a)
    pending = await sec_col("queue").count_documents({"status": "pending"})
    lines = [f"📊 **Engine {VERSION}**",
             section_line,
             f"⏸ {'PAUSED' if await is_paused() else 'running'} | 🔌 breaker {ist(br) if br > now_ts() else 'off'} | 🕐 {'active hrs' if in_active_hours() else 'night'}",
             f"⚙️ pace {Config.PACE} | 📈 adds 24h: {today}/{Config.GLOBAL_MAX_ADDS_PER_DAY} | 📥 usable {await sec_col("queue").count_documents({'status': 'pending', 'username': {'$nin': [None, '']}})} (pending {pending}) | ✅ total {await sec_col("blacklist").count_documents({})} | 🚫 blocked {await sec_col("blocked").count_documents({})}",
             " ".join(f"{STATE_ICON.get(k, '•')}{k}:{v}" for k, v in sorted(counts.items())),
             f"🌱 warm-up: {await db.accounts_pool.count_documents({'state': STATE_WARMING})} account(s)  (`warmup` for detail)",
             f"✉️ DM today: sent {await dm_sent_today()} · joined {await db.events.count_documents({'kind': 'dm_joined', 't': {'$gt': ist_day_start_ts()}})}  (`dm` for detail)", ""]
    for a in accounts:
        st = a.get("state", "?")
        label = _status_display_name(a)
        if a.get("duplicate"):
            dup_name = name_by_id.get(a.get("duplicate_of"), "another account")
            lines.append(f"👥 `{label}` DUPLICATE of `{dup_name}` — review karo")
            continue
        extra = ""
        if st == STATE_LIMITED:
            extra = f" till {ist(a.get('limited_until'))}"
        elif st == STATE_RESTING:
            extra = f" till {ist(a.get('rest_until'))}"
        elif st == STATE_FLAGGED:
            extra = f" recheck {ist(a.get('flagged_recheck_at'))}"
        elif st == STATE_PROBATION:
            extra = f" till {ist(a.get('probation_until'))}"
        t = a.get("tier", 2)
        lock = f" 🔒" if a.get("locked_by") else ""
        adv = a.get("advocate") or {}
        advs = f" | 🧑‍⚖️{adv.get('attempts', 0)}" if adv.get("attempts") else ""
        if "harvest" in (a.get("roles") or []):
            lh = a.get("last_harvest_time") or 0
            lines.append(f"{STATE_ICON.get(st, '•')} `{label}` {st}{extra} | 🌾 harvest-only (no adds) | last harvest {ist(lh) if lh else '-'}{lock}")
            continue
        if "dm" in (a.get("roles") or []):
            lines.append(f"{STATE_ICON.get(st, '•')} `{label}` {st}{extra} | ✉️ dmT{a.get('dm_tier', 1)} {a.get('dm_daily', 0)}/{dm_cap(a)} → joined {a.get('dm_joined', 0)} | strikes {a.get('strikes', 0)}{lock}")
            continue
        lines.append(f"{STATE_ICON.get(st, '•')} `{label}` {st}{extra} | T{t} {a.get('daily_adds', 0)}/{Config.TIER_DAILY.get(t, 2)} | strikes {a.get('strikes', 0)}{advs}{lock}")
    set_active_section(old)
    apply_section_runtime(old)
    return "\n".join(lines)


def _parse_admin_command(raw_text: str) -> list[str]:
    """Plain text, /command, /command@botusername — sab normalize karke same handler me laaye."""
    tokens = (raw_text or "").strip().split()
    if not tokens:
        return []
    command = tokens[0].split("@", 1)[0].lstrip("/").lower()
    return [command] + [token.lower() for token in tokens[1:]]


def _admin_section_context(parts: list[str]) -> str:
    """Optional `agri|general` argument: `cap general 250`, `harvest general`, `mix agri 20,50,30`.
    Default = aaj ka add-section. Handler task ka ContextVar set hota hai, isliye dono sections control ho sakte hain."""
    key = current_add_section()
    if len(parts) > 1 and parts[1] in SECTIONS:
        key = parts.pop(1)
    set_active_section(key)
    apply_section_runtime(key)
    return key


async def _section_paused_map() -> dict[str, bool]:
    out = {}
    for k, s in SECTIONS.items():
        cfg = await db.system_config.find_one({"_id": s["config_id"]}, {"is_paused": 1}) or {}
        out[k] = bool(cfg.get("is_paused"))
    return out


async def _set_section_on(key: str, by: str = ""):
    """Manual ON: only <key> runs; other section paused; auto alternate-day switch stays OFF."""
    if key not in SECTIONS:
        return
    other = "general" if key == "agri" else "agri"
    SECTION_SCHEDULE["mode"] = "manual"
    SECTION_SCHEDULE["manual_active"] = key
    await db.system_config.update_one({"_id": SECTIONS[key]["config_id"]}, {"$set": {"is_paused": False}}, upsert=True)
    await db.system_config.update_one({"_id": SECTIONS[other]["config_id"]}, {"$set": {"is_paused": True}}, upsert=True)
    await _save_schedule(by=by)
    set_active_section(key)
    apply_section_runtime(key)
    await log_event("section_control", by or "system", data={"on": key, "off": other, "mode": "manual"})
    logger.info(f"🎛 manual ON: {key} (unpaused), {other} paused")


async def _set_section_off(key: str, by: str = ""):
    """Manual OFF: pause <key>; if it was the running manual section, pause both until one is turned ON."""
    if key not in SECTIONS:
        return
    other = "general" if key == "agri" else "agri"
    if (SECTION_SCHEDULE.get("mode") or "manual") != "manual":
        paused = await _section_paused_map()
        SECTION_SCHEDULE["mode"] = "manual"
        if not paused.get(other):
            SECTION_SCHEDULE["manual_active"] = other
        elif not paused.get(key):
            SECTION_SCHEDULE["manual_active"] = key
        else:
            SECTION_SCHEDULE["manual_active"] = ""
    await db.system_config.update_one({"_id": SECTIONS[key]["config_id"]}, {"$set": {"is_paused": True}}, upsert=True)
    if SECTION_SCHEDULE.get("manual_active") == key:
        SECTION_SCHEDULE["manual_active"] = ""
        await db.system_config.update_one({"_id": SECTIONS[other]["config_id"]}, {"$set": {"is_paused": True}}, upsert=True)
    await _save_schedule(by=by)
    await log_event("section_control", by or "system", data={"off": key, "mode": "manual", "manual_active": SECTION_SCHEDULE.get("manual_active") or ""})
    logger.info(f"🎛 manual OFF: {key} (manual_active={SECTION_SCHEDULE.get('manual_active') or 'none'})")


async def _set_auto(on: bool, by: str = ""):
    """Alternate-day auto switch ON/OFF. OFF freezes current running section as manual."""
    if on:
        SECTION_SCHEDULE["mode"] = "schedule"
        SECTION_SCHEDULE["manual_active"] = ""
        await _save_schedule(by=by)
        await sync_section_pauses_for_today(f"bot_auto_on:{by or 'admin'}")
        set_active_section(current_add_section())
        apply_section_runtime(active_key())
        await log_event("section_control", by or "system", data={"auto": True, "mode": "schedule"})
        logger.info("🎛 alternate-day auto schedule ON")
    else:
        paused = await _section_paused_map()
        sched_key = current_add_section()
        other = "general" if sched_key == "agri" else "agri"
        SECTION_SCHEDULE["mode"] = "manual"
        if not paused.get(sched_key):
            SECTION_SCHEDULE["manual_active"] = sched_key
        elif not paused.get(other):
            SECTION_SCHEDULE["manual_active"] = other
        else:
            SECTION_SCHEDULE["manual_active"] = ""
        await _save_schedule(by=by)
        await log_event("section_control", by or "system", data={"auto": False, "mode": "manual", "manual_active": SECTION_SCHEDULE["manual_active"]})
        logger.info(f"🎛 alternate-day auto schedule OFF (manual_active={SECTION_SCHEDULE['manual_active'] or 'none'})")


def _panel_buttons():
    return [
        [Button.inline("🟢 Agri ON", "panel:on:agri"), Button.inline("🔴 Agri OFF", "panel:off:agri")],
        [Button.inline("🟢 General ON", "panel:on:general"), Button.inline("🔴 General OFF", "panel:off:general")],
        [Button.inline("🔁 Alternate ON", "panel:auto:on"), Button.inline("⏸ Alternate OFF", "panel:auto:off")],
        [Button.inline("📊 Status", "panel:status"), Button.inline("🔄 Refresh", "panel:refresh")],
        [Button.inline("⏹ Stop Both", "panel:stopall"), Button.inline("🔌 Reset Breaker", "panel:breaker")],
    ]


async def _panel_text() -> str:
    paused = await _section_paused_map()
    mode = SECTION_SCHEDULE.get("mode") or "manual"
    mode_txt = "🔁 ALTERNATE-DAY AUTO" if mode == "schedule" else "🎛 MANUAL"
    today = datetime.now(Config.IST).date()
    sched_today = scheduled_add_section(today)
    lines = [
        f"🎛 **Section Control Panel** — {VERSION}",
        f"Mode: {mode_txt} | manual active: `{SECTION_SCHEDULE.get('manual_active') or '-'}`",
        f"Today schedule: `{sched_today}` | running add-section: `{current_add_section()}`",
    ]
    for key in ("agri", "general"):
        s = SECTIONS[key]
        cfg = await db.system_config.find_one({"_id": s["config_id"]}) or {}
        paused_k = bool(cfg.get("is_paused"))
        brk = float(cfg.get("breaker_until") or 0) > now_ts()
        pending = await db.col(s["queue"]).count_documents({"status": "pending"})
        adds = await db.col(s["blacklist"]).count_documents({"added_at": {"$gt": ist_day_start_ts()}})
        lines.append(f"{'⏸' if paused_k else '▶️'} *{s['label']}* (`{key}`): {'PAUSED' if paused_k else 'RUNNING'}"
                     f"{' | 🔌 breaker till ' + ist(cfg.get('breaker_until')) if brk else ''}"
                     f" | target `{s['target'] or Config.TARGET_GROUP}` | adds today {adds}/{s['daily_cap'] or Config.GLOBAL_MAX_ADDS_PER_DAY} | pending {pending}")
    lines += ["", "Buttons dabao — ON/OFF turant apply hoga. ON karte hi doosra section OFF (ek time ek hi active).",
              "`on agri|general` `off agri|general` `auto on|off` `panel`"]
    return "\n".join(lines)


def _schedule_text() -> str:
    today = datetime.now(Config.IST).date()
    ov = SECTION_SCHEDULE.get("overrides") or {}
    force = BOT_FORCE.get("section") or "off"
    force_line = f"bot force = `{force}`" + (f" till {ist(BOT_FORCE['until'])}" if BOT_FORCE.get("until") else "")
    mode = SECTION_SCHEDULE.get("mode") or "manual"
    mode_line = "🔁 alternate-day AUTO ON (pause flags auto-sync)" if mode == "schedule" else f"🎛 MANUAL (auto alternate OFF) | manual active = `{SECTION_SCHEDULE.get('manual_active') or '-'}`"
    return "\n".join([
        "📆 **Add schedule** (Telegram-bot settable)",
        f"mode: {mode_line}",
        f"anchor `{SECTION_SCHEDULE['anchor']}` = agri, phir alternate",
        f"pre-anchor (anchor se pehle) = `{SECTION_SCHEDULE['pre_anchor']}`",
        force_line,
        "overrides: " + (", ".join(f"{k}={v}" for k, v in sorted(ov.items())) or "none"),
        "",
        "`schedule` · `schedule auto on|off` · `schedule anchor YYYY-MM-DD` · `schedule date YYYY-MM-DD agri|general` · "
        "`schedule force agri|general|off [epoch]` · `schedule reset`",
        "`on agri|general` · `off agri|general` · `panel` (buttons)",
        "",
        "next: " + " · ".join(f"{d} {scheduled_add_section(d)}"
                             for d in (today, today + timedelta(days=1), today + timedelta(days=2), today + timedelta(days=3))),
    ])


async def _save_schedule(event=None, by: str = ""):
    who = by or str(getattr(event, "sender_id", "") or "system")
    doc = {
        "anchor": SECTION_SCHEDULE["anchor"].isoformat(),
        "pre_anchor": SECTION_SCHEDULE["pre_anchor"],
        "overrides": {d.isoformat(): v for d, v in (SECTION_SCHEDULE.get("overrides") or {}).items()},
        "forced_section": BOT_FORCE.get("section") or "",
        "forced_until": float(BOT_FORCE.get("until") or 0),
        "mode": SECTION_SCHEDULE.get("mode") or "manual",
        "manual_active": SECTION_SCHEDULE.get("manual_active") or "",
        "updated_at": now_ts(), "updated_by": who,
    }
    await db.system_config.update_one({"_id": "section_schedule"}, {"$set": doc}, upsert=True)
    await log_event("schedule", who, data=doc)


async def _handle_schedule(parts: list[str], event):
    """Admin-only: show/set the add-day schedule and bot force without any redeploy."""
    set_active_section(current_add_section())
    apply_section_runtime(active_key())
    before_active = current_add_section()
    usage = ("Usage: `schedule` | `schedule auto on|off` | `schedule anchor YYYY-MM-DD` | "
             "`schedule date YYYY-MM-DD agri|general` | `schedule force agri|general|off [epoch]` | `schedule reset`")
    sub = (parts[1] if len(parts) > 1 else "show").lower()
    try:
        if sub in ("show", "info"):
            pass
        elif sub == "auto" and len(parts) >= 3 and parts[2] in ("on", "off"):
            await _set_auto(parts[2] == "on", str(getattr(event, "sender_id", "") or ""))
            await event.reply(_schedule_text(), buttons=_panel_buttons())
            return
        elif sub == "mode" and len(parts) >= 3 and parts[2] in ("manual", "auto", "schedule"):
            await _set_auto(parts[2] != "manual", str(getattr(event, "sender_id", "") or ""))
            await event.reply(_schedule_text(), buttons=_panel_buttons())
            return
        elif sub == "anchor" and len(parts) >= 3:
            SECTION_SCHEDULE["anchor"] = datetime.strptime(parts[2], "%Y-%m-%d").date()
            SECTION_SCHEDULE["overrides"] = {}
            await _save_schedule(event)
        elif sub == "date" and len(parts) >= 4:
            key = datetime.strptime(parts[2], "%Y-%m-%d").date()
            value = parts[3].lower()
            if value not in SECTIONS:
                await event.reply(usage)
                return
            SECTION_SCHEDULE.setdefault("overrides", {})[key] = value
            await _save_schedule(event)
        elif sub == "force" and len(parts) >= 3:
            value = parts[2].lower()
            if value == "off":
                BOT_FORCE.update({"section": "", "until": 0.0})
            elif value in SECTIONS:
                until = 0.0
                if len(parts) >= 4:
                    try:
                        until = float(parts[3])
                    except ValueError:
                        await event.reply("❌ until must be epoch seconds")
                        return
                BOT_FORCE.update({"section": value, "until": until})
            else:
                await event.reply(usage)
                return
            await _save_schedule(event)
        elif sub in ("clear", "reset"):
            SECTION_SCHEDULE.update({"anchor": SECTION_ANCHOR, "pre_anchor": "general", "overrides": {}})
            BOT_FORCE.update({"section": "", "until": 0.0})
            await _save_schedule(event)
        else:
            await event.reply(usage)
            return
    except ValueError:
        await event.reply("❌ date format `YYYY-MM-DD` (example: `schedule date 2026-12-20 agri`)")
        return
    if current_add_section() != before_active:
        await sync_section_pauses_for_today(f"bot_schedule:{sub}")
        set_active_section(current_add_section())
        apply_section_runtime(active_key())
    await event.reply(_schedule_text())


if admin_client:
    @admin_client.on(events.NewMessage(incoming=True))
    async def admin_handler(event):
        if not await _is_admin(event):
            return
        parts = _parse_admin_command(event.raw_text or "")
        if not parts:
            return
        c = parts[0]
        if c in ("panel", "menu", "buttons"):
            await event.reply(await _panel_text(), buttons=_panel_buttons())
            return
        if c == "auto" and len(parts) >= 2 and parts[1] in ("on", "off"):
            await _set_auto(parts[1] == "on", str(getattr(event, "sender_id", "") or ""))
            await event.reply(await _panel_text(), buttons=_panel_buttons())
            return
        if c == "schedule":
            await _handle_schedule(parts, event)
            return
        # Section commands: optional 2nd token `agri|general`; default aaj ka add-day.
        # Account-only commands (dm/warmup/revive/role/...) section-independent hain.
        section_cmds = {"pause", "resume", "on", "off", "breaker", "cap", "pace", "harvest", "channel",
                        "blocked", "blocklist", "block", "unblock", "mix", "quality"}
        section_key = _admin_section_context(parts) if c in section_cmds else "agri"
        if c not in section_cmds:
            set_active_section("agri")
            apply_section_runtime("agri")
        cid = active_section()["config_id"]
        if c == "status":
            await event.reply(await build_status())
        elif c == "on":
            await _set_section_on(section_key, str(getattr(event, "sender_id", "") or ""))
            await event.reply(f"▶️ `{section_key}` ON (manual mode — doosra section paused)\n\n" + await _panel_text(), buttons=_panel_buttons())
        elif c == "off":
            await _set_section_off(section_key, str(getattr(event, "sender_id", "") or ""))
            await event.reply(f"⏸ `{section_key}` OFF\n\n" + await _panel_text(), buttons=_panel_buttons())
        elif c == "pause":
            await _set_section_off(section_key, str(getattr(event, "sender_id", "") or ""))
            await event.reply(f"⏸ `{section_key}` paused\n\n" + await _panel_text(), buttons=_panel_buttons())
        elif c == "resume":
            await _set_section_on(section_key, str(getattr(event, "sender_id", "") or ""))
            await event.reply(f"▶️ `{section_key}` resumed (ON, manual mode)\n\n" + await _panel_text(), buttons=_panel_buttons())
        elif c == "spamcheck":
            await event.reply("🩺 SpamBot sweep on all accounts (3-6 min)…")
            await db.accounts_pool.update_many({}, {"$unset": {"spambot_checked_at": ""}})
            await health_sweep()
            await event.reply(await build_status())
        elif c == "breaker" and len(parts) == 2 and parts[1] == "reset":
            await db.system_config.update_one({"_id": cid}, {"$set": {"breaker_until": 0, "flood_events": []}})
            await event.reply(f"🔌 `{section_key}` breaker reset")
        elif c == "revive" and len(parts) == 2:
            r = await db.accounts_pool.update_one({"account_id": parts[1]}, {"$set": {
                "state": STATE_PROBATION, "tier": 1, "probation_until": now_ts() + Config.PROBATION_DAYS * 86400,
                "rest_until": 0, "limited_until": 0, "daily_adds": 0, "state_reason": "manual revive"},
                "$unset": {"tg_user_id": "", "duplicate": "", "duplicate_of": ""}})
            await event.reply("✅ revived → probation (identity re-check next start)" if r.matched_count else "❌ not found")
        elif c == "tier" and len(parts) == 3 and parts[2].isdigit():
            r = await db.accounts_pool.update_one({"account_id": parts[1]}, {"$set": {"tier": max(1, min(4, int(parts[2])))}})
            await event.reply("✅ tier set" if r.matched_count else "❌ not found")
        elif c == "cap" and len(parts) == 2 and parts[1].isdigit():
            cap_val = int(parts[1])
            Config.GLOBAL_MAX_ADDS_PER_DAY = cap_val
            SECTIONS[section_key]["daily_cap"] = cap_val
            await db.system_config.update_one({"_id": cid}, {"$set": {"cap_override": cap_val, "daily_cap": cap_val}}, upsert=True)
            await event.reply(f"✅ `{section_key}` cap = {cap_val}/day (DB me saved)")
        elif c == "pace" and len(parts) == 2 and parts[1] in Config.PACE_PROFILES:
            await db.system_config.update_one({"_id": cid}, {"$set": {"pace": parts[1], "pace_set_by": "admin"}, "$unset": {"cap_override": ""}}, upsert=True)
            await db.agent_state.update_one({"_id": "pace_governor"}, {"$set": {"manual_safe": parts[1] == "safe", "downgraded_at": 0}}, upsert=True)
            Config.apply_pace(parts[1])
            apply_section_runtime(section_key)
            await event.reply(f"⚙️ `{section_key}` pace = *{Config.PACE}*\n{Config.ADDS_PER_SESSION} adds/session, gap {Config.IN_SESSION_GAP[0]}-{Config.IN_SESSION_GAP[1]}s, same account gap {Config.SAME_ACCOUNT_MIN_GAP//60} min\n"
                              f"tier daily: {Config.TIER_DAILY}\nglobal cap: {Config.GLOBAL_MAX_ADDS_PER_DAY}/day\n"
                              + ("⚠️ fast: limit aayi to wo account khud tier neeche + safe pace pe girega" if Config.PACE == "fast" else ""))
        elif c == "pace":
            await event.reply(f"⚙️ current pace = *{Config.PACE}* | `pace safe` ya `pace fast`")
        elif c == "complain" and len(parts) == 2:
            a = await db.accounts_pool.find_one({"account_id": parts[1]})
            if not a:
                await event.reply("❌ not found")
            else:
                await db.accounts_pool.update_one({"account_id": parts[1]}, {"$set": {"advocate.first_due": now_ts(), "advocate.last_at": 0}})
                await event.reply("🧑‍⚖️ ok — agle health sweep (≤30 min, 9-22 IST) me complaint file hogi")
        elif c == "delete" and len(parts) == 2:
            r = await db.accounts_pool.delete_one({"account_id": parts[1]})
            await event.reply("🗑 deleted" if r.deleted_count else "❌ not found")
        elif c == "unlock":
            r = await db.accounts_pool.update_many({}, {"$set": {"locked_by": None, "locked_at": 0}})
            await event.reply(f"🔓 {r.modified_count} unlocked")
        elif c == "events":
            n = int(parts[1]) if len(parts) == 2 and parts[1].isdigit() else 15
            lines = ["🧾 **Recent events**"]
            async for e in db.events.find().sort("t", -1).limit(n):
                lines.append(f"{ist(e['t'])} {e['kind']} `{e.get('acc', '')}` {e.get('state', '') or e.get('code', '') or e.get('user_id', '')} {e.get('verdict', '')}")
            await event.reply("\n".join(lines))
        elif c == "harvest":
            if len(parts) == 2 and parts[1] == "now":
                await db.system_config.update_one({"_id": cid}, {"$set": {"harvest_last_round": 0}})
                await event.reply(f"🕷️ `{section_key}` next round within 10 min")
                return
            cfg = await db.system_config.find_one({"_id": cid}) or {}
            last = float(cfg.get("harvest_last_round") or 0)
            pending = await sec_col("queue").count_documents({"status": "pending"})
            lines = [f"🕷️ last round {ist(last) if last else 'never'} | pending {pending}/{Config.QUEUE_TARGET_PENDING}", ""]
            async for st in sec_col("harvest_state").find().sort("channel", 1):
                lines.append(f"{'🚫' if st.get('disabled') else '•'} `{st['channel']}` ckpt={st.get('last_msg_id', 0)} users={st.get('total_users', 0)} runs={st.get('runs', 0)} fails={st.get('fail_count', 0)}")
            await event.reply("\n".join(lines))
        elif c == "channel" and len(parts) == 3:
            act, key = parts[1], _channel_key(parts[2])
            if act == "add":
                await db.system_config.update_one({"_id": cid}, {"$addToSet": {"source_channels": parts[2].lstrip("@")}})
            elif act == "remove":
                cfg = await db.system_config.find_one({"_id": cid}) or {}
                await db.system_config.update_one({"_id": cid}, {"$set": {"source_channels": [x for x in cfg.get("source_channels", []) if _channel_key(x) != key]}})
            elif act == "enable":
                await sec_col("harvest_state").update_one({"channel": key}, {"$set": {"disabled": False, "fail_count": 0}})
            elif act == "reset":
                await sec_col("harvest_state").update_one({"channel": key}, {"$set": {"last_msg_id": 0, "disabled": False, "fail_count": 0}})
            elif act == "ok":
                # v5.9.3: source quarantine galat laga → wapas (pending restore, bad flag off, harvest on, dobara auto-quarantine nahi)
                raw = [x for x in await sec_col("queue").distinct("source_channel", {"status": "unusable"}) if x and _channel_key(x) == key]
                r = await sec_col("queue").update_many({"status": "unusable", "source_channel": {"$in": raw}, "reason": {"$in": ["bad_source_auto", "foreign_source_quarantine_13nov"]}},
                                                       {"$set": {"status": "pending"}, "$unset": {"reason": "", "quarantined_at": ""}})
                await sec_col("source_stats").update_one({"channel": key}, {"$set": {"manual_ok": True, "bad": False}, "$unset": {"quarantined_at": ""}}, upsert=True)
                await sec_col("harvest_state").update_one({"channel": key}, {"$set": {"disabled": False, "fail_count": 0}})
                _SOURCE_STATS["sections"][active_key()]["at"] = 0
                await event.reply(f"✅ channel {key} restored: {r.modified_count} targets wapas pending")
                return
            elif act == "bad":
                # v5.9.3: manual quarantine
                stats = await refresh_source_stats(force=True)
                d = stats.setdefault(key, {"tried": 0, "added": 0, "limits": 0, "rate": 0.0, "flood_rate": 0.0})
                await sec_col("source_stats").update_one({"channel": key}, {"$set": {"bad": True, "manual_ok": False}, "$unset": {"quarantined_at": ""}}, upsert=True)
                await quarantine_sources([key], {key: d})
                return
            await event.reply(f"✅ channel {act} {key}")
        elif c in ("blocked", "blocklist"):
            n = await sec_col("blocked").count_documents({})
            rows = []
            async for b in sec_col("blocked").find().sort("blocked_at", -1).limit(15):
                rows.append(f"🚫 `{b['user_id']}` @{b.get('username') or '-'} | {b.get('reason', '')} | by {b.get('blocked_by', '')} | {ist(b.get('blocked_at', 0))}")
            await event.reply(f"🚫 *DO-NOT-TOUCH list: {n} users*\n" + ("\n".join(rows) if rows else "_khaali_"))
        elif c == "block":
            try:
                if len(parts) != 2:
                    raise ValueError("usage")
                uid = int(parts[1])
                await sec_col("blocked").update_one({"user_id": uid}, {"$setOnInsert": {"user_id": uid, "blocked_at": now_ts(), "blocked_by": "admin", "reason": "manual"}, "$inc": {"hits": 1}}, upsert=True)
                await sec_col("queue").update_one({"user_id": uid}, {"$set": {"status": "blocked", "reason": "manual"}})
                await event.reply(f"🚫 `{uid}` blocked — koi account touch nahi karega")
            except Exception:
                await event.reply("usage: `block <user_id>`")
        elif c == "unblock":
            try:
                if len(parts) != 2:
                    raise ValueError("usage")
                uid = int(parts[1])
                r = await sec_col("blocked").delete_one({"user_id": uid})
                await sec_col("queue").update_one({"user_id": uid, "status": "blocked"}, {"$set": {"status": "pending"}, "$unset": {"reason": ""}})
                await event.reply(f"✅ `{uid}` unblocked ({r.deleted_count})")
            except Exception:
                await event.reply("usage: `unblock <user_id>`")
        elif c.startswith("mix"):
            # v5.14.4: `mix` → current + pending supply per bucket; `mix 50,25,25` → set active:week:month; `mix quota 0|off` → unlimited
            if len(parts) == 3 and parts[1] == "quota" and (parts[2].isdigit() or parts[2] in ("off", "none", "unlimited")):
                Config.ACTIVE_DAILY_QUOTA = 0 if not parts[2].isdigit() else int(parts[2])
                SECTIONS[section_key]["active_quota"] = Config.ACTIVE_DAILY_QUOTA
                await db.system_config.update_one({"_id": cid}, {"$set": {"active_quota": Config.ACTIVE_DAILY_QUOTA}}, upsert=True)
                await event.reply("✅ active quota = unlimited (sirf % mix)" if Config.ACTIVE_DAILY_QUOTA <= 0 else f"✅ active quota = {Config.ACTIVE_DAILY_QUOTA}/din")
            elif len(parts) == 2 and re.fullmatch(r"\d{1,3},\d{1,3},\d{1,3}", parts[1]):
                Config.ACTIVE_MIX = tuple(int(x) for x in parts[1].split(","))
                SECTIONS[section_key]["mix"] = Config.ACTIVE_MIX
                await db.system_config.update_one({"_id": cid}, {"$set": {"active_mix": list(Config.ACTIVE_MIX)}}, upsert=True)
                await event.reply(f"✅ mix active:week:month = {Config.ACTIVE_MIX}")
            else:
                base = {"status": "pending", "username": {"$nin": [None, ""]}, "score": {"$gte": Config.QUALITY_MIN}}
                used_act = await active_quota_used()
                q_txt = f"{used_act}/unlimited" if Config.ACTIVE_DAILY_QUOTA <= 0 else f"{used_act}/{Config.ACTIVE_DAILY_QUOTA}"
                lines = [f"🎛 *Mix* active:week:month = {Config.ACTIVE_MIX} | active today {q_txt} (pending good per bucket)"]
                for name, sts in _MIX_BUCKETS:
                    lines.append(f"• {name}: {await sec_col("queue").count_documents({**base, 'tg_status': {'$in': list(sts)}})}")
                since = ist_day_start_ts() - 6 * 86400
                ids = [d["user_id"] async for d in sec_col("blacklist").find({"added_at": {"$gt": since}, "added_by": {"$ne": "already_member"}}, {"user_id": 1})]
                got: dict = {}
                async for r in sec_col("queue").aggregate([{"$match": {"user_id": {"$in": ids}}}, {"$group": {"_id": "$tg_status", "n": {"$sum": 1}}}]):
                    got[r["_id"]] = r["n"]
                lines.append("7 din ke adds: " + ", ".join(f"{k or '?'} {v}" for k, v in sorted(got.items(), key=lambda x: -x[1])))
                await event.reply("\n".join(lines))
        elif c.startswith("quality"):
            if len(parts) == 3 and parts[1] == "min" and parts[2].isdigit():
                Config.QUALITY_MIN = max(0, min(100, int(parts[2])))
                await db.system_config.update_one({"_id": cid}, {"$set": {"quality_min": Config.QUALITY_MIN}}, upsert=True)
                await event.reply(f"✅ quality min = {Config.QUALITY_MIN}")
            else:
                base = {"status": "pending", "username": {"$nin": [None, ""]}}
                tot = await sec_col("queue").count_documents(base)
                uns = await sec_col("queue").count_documents({**base, "score": {"$exists": False}})
                good = await sec_col("queue").count_documents({**base, "score": {"$gte": Config.QUALITY_MIN}})
                hist = {}
                async for r in sec_col("queue").aggregate([{"$match": {**base, "score": {"$exists": True}}},
                                                           {"$bucket": {"groupBy": "$score", "boundaries": [0, 20, 30, 45, 60, 75, 101], "default": "x", "output": {"n": {"$sum": 1}}}}]):
                    hist[r["_id"]] = r["n"]
                stats = await refresh_source_stats(force=True)
                top = sorted(stats.items(), key=lambda kv: -kv[1]["tried"])[:10]
                # added-today avg score
                d0 = datetime.now(Config.IST).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
                sc_today = [d.get("score") async for d in sec_col("queue").find({"status": "added", "added_at": {"$gt": d0}, "score": {"$exists": True}}, {"score": 1})]
                avg = round(sum(sc_today) / len(sc_today), 1) if sc_today else "-"
                lines = [f"🎯 *Quality* (min {Config.QUALITY_MIN})",
                         f"usable {tot} | ✅ good {good} | ❓ unscored {uns} | ⬇️ low {tot - good - uns}",
                         "hist: " + " ".join(f"{k}:{v}" for k, v in sorted(hist.items(), key=lambda kv: str(kv[0]))),
                         f"avg score of today's adds: {avg}", "", "*sources* (added/tried · limits):"]
                for k, d in top:
                    lines.append(f"  {'🧪' if d.get('bad') else '•'} {k[:22]} {d['added']}/{d['tried']} = {int(d['rate'] * 100)}% · fl {d.get('floods', 0)} · lim {d.get('limits', 0)}")
                await event.reply("\n".join(lines))
        elif c == "dm":
            sub = parts[1] if len(parts) > 1 else "status"
            if sub == "status":
                await event.reply(await build_dm_status())
            elif sub == "pause":
                await db.system_config.update_one({"_id": "config"}, {"$set": {"dm_paused": True}}, upsert=True)
                await event.reply("⏸ DM track paused")
            elif sub == "resume":
                await db.system_config.update_one({"_id": "config"}, {"$set": {"dm_paused": False, "dm_paused_until": 0}}, upsert=True)
                await event.reply("▶️ DM track resumed")
            elif sub == "preview":
                for i in range(len(Config.DM_TEMPLATES)):
                    await event.reply(f"T{i+1}:\n" + dm_render("Rahul", Config.DM_DEFAULT_LINK, ti=i, gi=i % len(Config.DM_GREETINGS)))
            elif sub == "tier" and len(parts) == 4 and parts[3].isdigit():
                r = await db.accounts_pool.update_one({"account_id": parts[2]}, {"$set": {"dm_tier": max(1, min(4, int(parts[3])))}})
                await event.reply("✅ dm tier set" if r.matched_count else "❌ account nahi mila")
            elif sub == "link" and len(parts) == 4:
                r = await db.accounts_pool.update_one({"account_id": parts[2]}, {"$set": {"dm_invite_link": parts[3].replace("https://", "")}})
                await event.reply("✅ link set" if r.matched_count else "❌ account nahi mila")
            elif sub == "events":
                lines = []
                async for e in db.events.find({"kind": {"$regex": "^dm_"}}).sort("t", -1).limit(20):
                    lines.append(f"{ist(e['t'])} {e['kind']} {e.get('acc', '')} {e.get('user_id', '')} {e.get('verdict', '')}{e.get('note', '')[:40] if e.get('note') else ''}")
                await event.reply("\n".join(lines) or "koi dm event nahi")
            else:
                await event.reply("`dm` `dm pause` `dm resume` `dm preview` `dm events` `dm tier <id> <1-4>` `dm link <id> <t.me/+...>`")
        elif c == "warmup":
            # warmup | warmup <id> <partner_id> [days] | warmup stop <id>
            if len(parts) == 1:
                await event.reply(await build_warmup_status())
            elif parts[1] == "stop" and len(parts) == 3:
                await db.accounts_pool.update_one({"account_id": parts[2]}, {"$set": {"roles": ["add"], "tier": 1, "probation_until": now_ts() + Config.PROBATION_DAYS * 86400}, "$unset": {"warmup_next_at": ""}})
                await set_state(parts[2], STATE_PROBATION, "warm-up stopped by admin")
                await event.reply(f"✅ `{parts[2]}` warm-up band → probation T1")
            elif len(parts) >= 3:
                acc_id, pid = parts[1], parts[2]
                days = int(parts[3]) if len(parts) > 3 else Config.WARMUP_DAYS
                if not await db.accounts_pool.find_one({"account_id": acc_id}) or not await db.accounts_pool.find_one({"account_id": pid}):
                    await event.reply("❌ account/partner pool me nahi")
                else:
                    await db.accounts_pool.update_one({"account_id": acc_id}, {"$set": {"roles": ["warmup"], "warmup_partner": pid, "warmup_until": now_ts() + days * 86400,
                                                                                        "warmup_next_at": now_ts(), "warmup_today": 0, "warmup_thread_idx": 0}})
                    await set_state(acc_id, STATE_WARMING, f"warm-up {days}d with {pid}")
                    await event.reply(f"🌱 `{acc_id}` warm-up {days} din, partner `{pid}`")
            else:
                await event.reply("`warmup` `warmup <id> <partner_id> [days]` `warmup stop <id>`")
        elif c == "role" and len(parts) == 3 and parts[2] in ("add", "dm", "harvest"):
            acc_id = parts[1]
            a = await db.accounts_pool.find_one({"account_id": acc_id}, {"roles": 1, "state": 1})
            if not a:
                await event.reply("❌ account nahi mila")
            else:
                upd = {"roles": [parts[2]], "last_used": now_ts(), "dm_last_used": now_ts()}   # 40 min cool-off dono track me
                if parts[2] == "dm":
                    upd.update({"dm_tier": 1, "dm_daily": 0, "dm_clean_since": 0})
                elif parts[2] == "harvest":
                    upd.update({"last_harvest_time": 0})
                await db.accounts_pool.update_one({"account_id": acc_id}, {"$set": upd})
                await log_event("role", acc_id, note=parts[2])
                await event.reply(f"✅ `{acc_id}` → role *{parts[2]}* ({a.get('state')})")
        elif c == "cleanup":
            sub = parts[1] if len(parts) > 1 else "status"
            if sub in ("on", "off"):
                await db.system_config.update_one({"_id": "service_cleanup"}, {"$set": {"enabled": sub == "on"}}, upsert=True)
                await event.reply(f"🧹 service cleanup {'ON' if sub == 'on' else 'OFF'}")
            elif sub in ("now", "run"):
                res = await service_cleanup_tick()
                lines = [f"🧹 cleanup: deleted {res.get('deleted', 0)} via `{res.get('account', '?')}`"]
                for k, v in (res.get("results") or {}).items():
                    extra = ""
                    if v.get("skipped"):
                        extra += f", skipped {v['skipped']}"
                    if v.get("error"):
                        extra += f", error {v['error']}"
                    lines.append(f"• `{k}`: found {v.get('found', 0)}, deleted {v.get('deleted', 0)}{extra}")
                if res.get("error"):
                    lines.append(f"❌ {res['error']}")
                if res.get("skipped"):
                    lines.append(f"⏭ {res['skipped']}")
                await event.reply("\n".join(lines))
            else:
                cfg = await db.system_config.find_one({"_id": "service_cleanup"}) or {}
                en = cfg.get("enabled")
                en = Config.SERVICE_CLEANUP_ENABLED if en is None else bool(en)
                accs = cfg.get("accounts") or list(Config.SERVICE_CLEANUP_ACCOUNTS) or ["8787291649"]
                out = [f"🧹 *Service cleanup*: {'ON' if en else 'OFF'} | every ~{Config.SERVICE_CLEANUP_INTERVAL}s | lookback {cfg.get('lookback') or Config.SERVICE_CLEANUP_LOOKBACK}",
                       f"accounts: {', '.join(map(str, accs))}",
                       f"last run: {ist(cfg.get('last_run_at')) if cfg.get('last_run_at') else 'never'} | last deleted: {cfg.get('last_deleted', 0)} | total: {cfg.get('deleted_total', 0)}"]
                if cfg.get("last_result"):
                    out.append("last: " + ", ".join(
                        f"{k}:{v.get('deleted', 0)}/{v.get('found', 0)}" +
                        (f" ({v.get('error') or v.get('skipped')})" if v.get("error") or v.get("skipped") else "")
                        for k, v in cfg["last_result"].items()))
                if cfg.get("last_error"):
                    out.append(f"last error: {cfg['last_error']}")
                out.append("`cleanup on|off|now`")
                await event.reply("\n".join(out))
        elif c in ("help", "start"):
            await event.reply(await _panel_text(), buttons=_panel_buttons())
            await event.reply("`panel` (buttons) · `on [agri|general]` `off [agri|general]` `auto on|off` `schedule auto on|off`\n"
                              "`status` or `/status` · `spamcheck` `events [n]` `pause [agri|general]` `resume [agri|general]` `breaker [agri|general] reset`\n"
                              "`cleanup [on|off|now]`  (join/invite/leave service messages auto-delete)"
                              "`revive <id>` `tier <id> <1-4>` `cap [agri|general] <n>` `pace [agri|general] safe|fast` `complain <id>` `delete <id>` `unlock`\n"
                              "`harvest [agri|general]` `harvest [agri|general] now` `channel [agri|general] add|remove|enable|reset|bad|ok <name>`\n"
                              "`blocked [agri|general]` `block [agri|general] <uid>` `unblock [agri|general] <uid>`  (DO-NOT-TOUCH list)\n"
                              "`quality [agri|general]` `quality [agri|general] min <0-100>`  (target scoring)\n"
                              "`mix [agri|general]` `mix [agri|general] 50,25,25` `mix [agri|general] quota <n|off>`  (target mix)\n"
                              "`dm` `dm pause|resume|preview|events` `dm tier <id> <n>` `dm link <id> <url>` `role <id> add|dm|harvest`  (harvest = sirf harvest, add nahi)\n"
                              "`warmup` `warmup <id> <partner> [days]` `warmup stop <id>`  (v5.14 naye account ka warm-up)")


    @admin_client.on(events.CallbackQuery())
    async def admin_callback(event):
        """Inline button handler for the section control panel (admin-only)."""
        try:
            if not await _is_admin(event):
                await event.answer("Not authorized", alert=True)
                return
            raw = getattr(event, "data", b"") or b""
            data = raw.decode("utf-8", "ignore") if isinstance(raw, (bytes, bytearray)) else str(raw)
            if not data.startswith("panel:"):
                await event.answer()
                return
            parts = data.split(":")
            by = str(getattr(event, "sender_id", "") or "")
            note = "Done"
            if len(parts) >= 3 and parts[1] in ("on", "off") and parts[2] in SECTIONS:
                if parts[1] == "on":
                    await _set_section_on(parts[2], by)
                    note = f"{parts[2]} ON"
                else:
                    await _set_section_off(parts[2], by)
                    note = f"{parts[2]} OFF"
            elif len(parts) >= 3 and parts[1] == "auto" and parts[2] in ("on", "off"):
                await _set_auto(parts[2] == "on", by)
                note = f"Alternate schedule {'ON' if parts[2] == 'on' else 'OFF'}"
            elif len(parts) >= 2 and parts[1] == "status":
                await event.answer("Status bheja")
                await admin_client.send_message(event.chat_id, await build_status())
                return
            elif len(parts) >= 2 and parts[1] == "stopall":
                for k, s in SECTIONS.items():
                    await db.system_config.update_one({"_id": s["config_id"]}, {"$set": {"is_paused": True}}, upsert=True)
                SECTION_SCHEDULE["mode"] = "manual"
                SECTION_SCHEDULE["manual_active"] = ""
                await _save_schedule(by=by)
                await log_event("section_control", by or "system", data={"off": "all", "mode": "manual"})
                note = "Both sections OFF"
            elif len(parts) >= 2 and parts[1] == "breaker":
                for k, s in SECTIONS.items():
                    await db.system_config.update_one({"_id": s["config_id"]}, {"$set": {"breaker_until": 0, "flood_events": []}}, upsert=True)
                await log_event("breaker_reset", by or "system", data={"sections": list(SECTIONS), "source": "panel"})
                note = "Breaker reset (both)"
            elif len(parts) >= 2 and parts[1] == "refresh":
                note = "Refreshed"
            await event.answer(note)
            await event.edit(await _panel_text(), buttons=_panel_buttons())
        except Exception as e:
            logger.warning(f"admin callback: {type(e).__name__}: {e}")
            try:
                await event.answer("Error", alert=True)
            except Exception:
                pass


# ==========================================================
# LIFESPAN
# ==========================================================
async def self_ping_loop():
    """Render free tier 15 min idle pe sota hai. GitHub cron (keep_alive) 5-15 min late chalta hai aur weekend pe
    ghante bhar gayab ho sakta hai (13 Sep: 6h gaps) → service soyi → engine band. Isliye engine khud ko har 4 min ping karta hai.
    URL: SELF_PING_URL env, warna Render ka RENDER_EXTERNAL_URL (Render khud set karta hai)."""
    url = Config.SELF_PING_URL or os.getenv("RENDER_EXTERNAL_URL", "").strip()
    if not url:
        logger.warning("self-ping: no URL (set SELF_PING_URL) — Render sleep risk")
        return
    url = url.rstrip("/") + "/"
    logger.info(f"🏓 self-ping every 4 min → {url}")
    fails = 0
    while is_engine_running:
        await asyncio.sleep(240 + random.randint(0, 30))
        try:
            await asyncio.to_thread(lambda: urllib.request.urlopen(url, timeout=25).read())
            fails = 0
        except Exception as e:
            fails += 1
            if fails in (3, 10):
                logger.warning(f"self-ping failing x{fails}: {type(e).__name__}")


async def delayed_engine_start():
    try:
        if Config.STARTUP_DELAY > 0:
            logger.info(f"⏳ Engines start in {Config.STARTUP_DELAY}s (old instance dying)")
            await asyncio.sleep(Config.STARTUP_DELAY)
        if not is_engine_running:
            return
        if admin_client:
            try:
                await admin_client.start(bot_token=Config.BOT_TOKEN)
                background_tasks.append(asyncio.create_task(admin_client.run_until_disconnected()))
                logger.info("🤖 Admin bot online")
            except Exception as e:
                logger.error(f"Admin bot: {e}")
        cfg0 = await db.system_config.find_one({"_id": "config"}) or {}
        Config.apply_pace(cfg0.get("pace") or Config.PACE, cfg0.get("cap_override"))
        if cfg0.get("quality_min") is not None:
            Config.QUALITY_MIN = int(cfg0["quality_min"])
        if cfg0.get("mix_preset_ver") != "5.14.4":
            await db.system_config.update_one(
                {"_id": "config"},
                {"$set": {"active_mix": list(Config.ACTIVE_MIX), "active_quota": Config.ACTIVE_DAILY_QUOTA, "mix_preset_ver": "5.14.4"}},
                upsert=True,
            )
            cfg0["active_mix"] = list(Config.ACTIVE_MIX)
            cfg0["active_quota"] = Config.ACTIVE_DAILY_QUOTA
        if cfg0.get("active_mix"):
            Config.ACTIVE_MIX = tuple(int(x) for x in cfg0["active_mix"])
        if cfg0.get("active_quota") is not None:
            Config.ACTIVE_DAILY_QUOTA = int(cfg0["active_quota"])
        # v5.15: general section overrides load (agri upar wala locked block unchanged).
        cfg_gen = await db.system_config.find_one({"_id": "general_config"}) or {}
        g = SECTIONS["general"]
        if cfg_gen.get("daily_cap"):
            g["daily_cap"] = int(cfg_gen["daily_cap"])
        if cfg_gen.get("tier_daily"):
            g["tier_daily"] = {int(k): int(v) for k, v in cfg_gen["tier_daily"].items()}
        if cfg_gen.get("active_mix"):
            g["mix"] = tuple(int(x) for x in cfg_gen["active_mix"])
        if cfg_gen.get("active_quota") is not None:
            g["active_quota"] = int(cfg_gen["active_quota"])
        logger.info(f"⚙️ agri pace={Config.PACE} cap={Config.GLOBAL_MAX_ADDS_PER_DAY} | general cap={g['daily_cap']} mix={g['mix']} target={g['target']} | mode={SECTION_SCHEDULE.get('mode')} manual_active={SECTION_SCHEDULE.get('manual_active') or '-'}")
        await migrate_legacy_statuses()
        try:
            await dedupe_identities()
        except Exception as e:
            logger.warning(f"dedupe: {type(e).__name__}: {e}")
        if Config.INSTANCE_ROLE in ("both", "harvester"):
            background_tasks.append(asyncio.create_task(harvester_engine()))
        if Config.INSTANCE_ROLE in ("both", "injector"):
            background_tasks.append(asyncio.create_task(injector_engine()))
            background_tasks.append(asyncio.create_task(messenger_engine()))   # v5.13 DM track
            background_tasks.append(asyncio.create_task(warmup_engine()))      # v5.14 warm-up track
            background_tasks.append(asyncio.create_task(health_loop()))
            background_tasks.append(asyncio.create_task(service_cleanup_loop()))  # v5.18 service-message cleanup
        background_tasks.append(asyncio.create_task(self_ping_loop()))
        await notify_admin(f"🚀 `{Config.INSTANCE_ID}` up — {VERSION} (role={Config.INSTANCE_ROLE}, cap {Config.GLOBAL_MAX_ADDS_PER_DAY}/day)")
    except asyncio.CancelledError:
        pass


@asynccontextmanager
async def lifespan(app: FastAPI):
    global is_engine_running
    await db.connect()
    await load_section_schedule()
    is_engine_running = True
    background_tasks.append(asyncio.create_task(schedule_pause_watch()))
    background_tasks.append(asyncio.create_task(delayed_engine_start()))
    yield
    logger.info("🛑 shutting down")
    is_engine_running = False
    for t in background_tasks:
        t.cancel()
    await asyncio.gather(*background_tasks, return_exceptions=True)
    try:
        await release_all_my_locks()
    except Exception:
        pass
    if admin_client:
        try:
            await admin_client.disconnect()
        except Exception:
            pass
    await db.disconnect()


app = FastAPI(lifespan=lifespan)


@app.api_route("/", methods=["GET", "HEAD"])
async def root():
    return {"status": "online", "instance": Config.INSTANCE_ID, "role": Config.INSTANCE_ROLE, "version": VERSION, "test_mode": Config.TEST_MODE}


@app.get("/health")
async def health():
    old = active_key()
    try:
        counts = {}
        async for a in db.accounts_pool.find({}, {"state": 1}):
            counts[a.get("state", "?")] = counts.get(a.get("state", "?"), 0) + 1
        sections = {}
        for key, s in SECTIONS.items():
            set_active_section(key)
            cfg = await db.system_config.find_one({"_id": s["config_id"]}) or {}
            sections[key] = {
                "target": s["target"] or Config.TARGET_GROUP,
                "config_id": s["config_id"],
                "adds_today": await global_adds_today(),
                "cap": s["daily_cap"] or Config.GLOBAL_MAX_ADDS_PER_DAY,
                "pending": await sec_col("queue").count_documents({"status": "pending"}),
                "pending_usable": await sec_col("queue").count_documents({"status": "pending", "username": {"$nin": [None, ""]}}),
                "pending_good": await sec_col("queue").count_documents({"status": "pending", "username": {"$nin": [None, ""]}, "score": {"$gte": Config.QUALITY_MIN}}),
                "pending_unscored": await sec_col("queue").count_documents({"status": "pending", "username": {"$nin": [None, ""]}, "score": {"$exists": False}}),
                "unusable": await sec_col("queue").count_documents({"status": "unusable"}),
                "quality_min": int(cfg.get("quality_min") or Config.QUALITY_MIN),
                "active_mix": s["mix"] or list(Config.ACTIVE_MIX),
                "active_quota": s["active_quota"] if s["active_quota"] is not None else Config.ACTIVE_DAILY_QUOTA,
                "tier_daily": s["tier_daily"] or Config.TIER_DAILY,
                "paused": bool(cfg.get("is_paused")),
                "breaker": float(cfg.get("breaker_until") or 0) > now_ts(),
            }
        add_key = current_add_section()
        active = sections[add_key]
        return {"ok": True, "version": VERSION, "states": counts,
                "active_section": add_key, "active_target": SECTIONS[add_key]["target"] or Config.TARGET_GROUP,
                "sections": sections,
                # backward-compatible top-level fields = aaj ke add-section ke
                "adds_24h": active["adds_today"], "pending": active["pending"],
                "pending_usable": active["pending_usable"], "pending_good": active["pending_good"],
                "pending_unscored": active["pending_unscored"], "unusable": active["unusable"],
                "quality_min": active["quality_min"], "active_mix": active["active_mix"],
                "active_quota": active["active_quota"], "tier_daily": active["tier_daily"],
                "dm_sent_today": await dm_sent_today(), "dm_accounts": await db.accounts_pool.count_documents({"roles": "dm"}),
                "warming": await db.accounts_pool.count_documents({"state": STATE_WARMING}),
                "admin_bot_configured": bool(admin_client),
                "admin_bot_connected": bool(admin_client and admin_client.is_connected()),
                "paused": active["paused"], "breaker": active["breaker"], "instance": Config.INSTANCE_ID}
    except Exception as e:
        return {"ok": False, "error": str(e)}
    finally:
        set_active_section(old)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=int(os.getenv("PORT", "8000")))
