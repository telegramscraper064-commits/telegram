"""Dual-Section Telegram Group Manager (Official Bot API + MongoDB).

Manages two isolated Telegram groups from a single official admin bot:
  1. agri    -> @agriquizworld
  2. general -> @examupdatehubindia

Features:
  - Separate MongoDB config documents and collections per section.
  - Automatic section disambiguation via inline buttons when a command omits
    'agri' or 'general'.
  - Combined /status with live member counts for both groups.
  - Trackable organic invite-link creation (/invite) via official Bot API.
  - Section-scoped exam update publishing (/post) and pause/resume controls.

Required environment variables:
  BOT_TOKEN        Telegram Bot API token from @BotFather
  MONGO_URI        MongoDB connection URI
  MONGO_DB         MongoDB database name (default: telegram_manager)
  ADMIN_USER_IDS   Comma-separated numeric Telegram user IDs allowed to run commands
  AGRI_CHAT_ID     Target chat username or numeric ID (default: @agriquizworld)
  GENERAL_CHAT_ID  Target chat username or numeric ID (default: @examupdatehubindia)

Install dependencies:
  pip install python-telegram-bot pymongo
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from typing import Any

from pymongo import MongoClient
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
)

logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger("dual_section_manager")


def _parse_admin_ids(raw: str) -> set[int]:
    ids: set[int] = set()
    for part in raw.split(","):
        part = part.strip()
        if part.isdigit():
            ids.add(int(part))
    return ids


BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
MONGO_URI = os.environ.get("MONGO_URI", "")
MONGO_DB = os.environ.get("MONGO_DB", "telegram_manager")
ADMIN_USER_IDS = _parse_admin_ids(os.environ.get("ADMIN_USER_IDS", ""))

SECTIONS: dict[str, dict[str, str]] = {
    "agri": {
        "label": "Agriculture",
        "chat_id": os.environ.get("AGRI_CHAT_ID", "@agriquizworld"),
        "config_id": "config",
        "invites_col": "agri_invite_links",
        "posts_col": "agri_posts",
    },
    "general": {
        "label": "General Exam",
        "chat_id": os.environ.get("GENERAL_CHAT_ID", "@examupdatehubindia"),
        "config_id": "general_config",
        "invites_col": "general_invite_links",
        "posts_col": "general_posts",
    },
}


class DualSectionDB:
    """Isolated MongoDB storage for agri and general_exam sections."""

    def __init__(self, uri: str, db_name: str) -> None:
        self.client = MongoClient(uri)
        self.db = self.client[db_name]
        self.config_col = self.db["system_config"]
        self._ensure_defaults()

    def _ensure_defaults(self) -> None:
        for key, meta in SECTIONS.items():
            self.config_col.update_one(
                {"_id": meta["config_id"]},
                {
                    "$setOnInsert": {
                        "section": key,
                        "chat_id": meta["chat_id"],
                        "is_paused": False,
                        "created_at": datetime.now(timezone.utc),
                    }
                },
                upsert=True,
            )

    def get_config(self, section: str) -> dict[str, Any]:
        meta = SECTIONS[section]
        return self.config_col.find_one({"_id": meta["config_id"]}) or {}

    def set_paused(self, section: str, paused: bool) -> None:
        meta = SECTIONS[section]
        self.config_col.update_one(
            {"_id": meta["config_id"]},
            {
                "$set": {
                    "is_paused": paused,
                    "updated_at": datetime.now(timezone.utc),
                }
            },
            upsert=True,
        )

    def save_invite_link(
        self, section: str, label: str, url: str, created_by: int
    ) -> None:
        col = self.db[SECTIONS[section]["invites_col"]]
        col.insert_one(
            {
                "label": label,
                "invite_link": url,
                "created_by": created_by,
                "created_at": datetime.now(timezone.utc),
            }
        )

    def list_invite_links(self, section: str, limit: int = 10) -> list[dict[str, Any]]:
        col = self.db[SECTIONS[section]["invites_col"]]
        return list(col.find().sort("created_at", -1).limit(limit))

    def log_post(
        self, section: str, text: str, message_id: int, created_by: int
    ) -> None:
        col = self.db[SECTIONS[section]["posts_col"]]
        col.insert_one(
            {
                "message_id": message_id,
                "text": text,
                "created_by": created_by,
                "created_at": datetime.now(timezone.utc),
            }
        )

    def section_counts(self, section: str) -> tuple[int, int]:
        meta = SECTIONS[section]
        invites = self.db[meta["invites_col"]].count_documents({})
        posts = self.db[meta["posts_col"]].count_documents({})
        return invites, posts


def is_authorized(update: Update) -> bool:
    user = update.effective_user
    if not user:
        return False
    if not ADMIN_USER_IDS:
        return True
    return user.id in ADMIN_USER_IDS


def parse_section_arg(args: list[str]) -> tuple[str | None, list[str]]:
    if args and args[0].lower() in SECTIONS:
        return args[0].lower(), args[1:]
    return None, args


def section_picker_keyboard(action: str, payload: str = "") -> InlineKeyboardMarkup:
    # Telegram callback_data has a 64-byte limit; store longer payloads in user_data.
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(
                    "Agriculture (@agriquizworld)",
                    callback_data=f"pick:{action}:agri",
                ),
                InlineKeyboardButton(
                    "General Exam (@examupdatehubindia)",
                    callback_data=f"pick:{action}:general",
                ),
            ]
        ]
    )


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_authorized(update) or not update.message:
        return
    await update.message.reply_text(
        "Dual-Section Manager active.\n\n"
        "Commands:\n"
        "/status — Dono sections ka live status\n"
        "/invite [agri|general] <label> — Trackable invite link banayein\n"
        "/links [agri|general] — Saved invite links dekhein\n"
        "/post [agri|general] <message> — Exam update post karein\n"
        "/pause [agri|general] — Section posting pause karein\n"
        "/resume [agri|general] — Section posting resume karein"
    )


async def cmd_status(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_authorized(update) or not update.message:
        return

    db: DualSectionDB = context.bot_data["db"]
    lines = ["Dual-Section Status\n"]

    for key, meta in SECTIONS.items():
        cfg = db.get_config(key)
        chat_id = cfg.get("chat_id", meta["chat_id"])
        paused = cfg.get("is_paused", False)
        invites_cnt, posts_cnt = db.section_counts(key)

        try:
            member_count = await context.bot.get_chat_member_count(chat_id=chat_id)
            members_str = str(member_count)
        except Exception as exc:
            members_str = f"N/A ({exc.__class__.__name__})"

        state = "PAUSED" if paused else "ACTIVE"
        lines.append(
            f"[{meta['label']} — {key}]\n"
            f"  Group: {chat_id}\n"
            f"  State: {state}\n"
            f"  Members: {members_str}\n"
            f"  Invite Links: {invites_cnt} | Posts: {posts_cnt}\n"
        )

    await update.message.reply_text("\n".join(lines))


async def _execute_invite(
    update: Update, context: ContextTypes.DEFAULT_TYPE, section: str, label: str
) -> str:
    db: DualSectionDB = context.bot_data["db"]
    chat_id = db.get_config(section).get("chat_id", SECTIONS[section]["chat_id"])
    link = await context.bot.create_chat_invite_link(
        chat_id=chat_id,
        name=label[:32],
    )
    user_id = update.effective_user.id if update.effective_user else 0
    db.save_invite_link(section, label, link.invite_link, user_id)
    return (
        f"[{SECTIONS[section]['label']}] Invite link created:\n"
        f"Label: {label}\n"
        f"Link: {link.invite_link}"
    )


async def _execute_links(context: ContextTypes.DEFAULT_TYPE, section: str) -> str:
    db: DualSectionDB = context.bot_data["db"]
    rows = db.list_invite_links(section, limit=10)
    if not rows:
        return f"[{SECTIONS[section]['label']}] Koi invite link saved nahi hai."
    lines = [f"[{SECTIONS[section]['label']}] Recent Invite Links:"]
    for row in rows:
        lines.append(f"- {row['label']}: {row['invite_link']}")
    return "\n".join(lines)


async def _execute_post(
    update: Update, context: ContextTypes.DEFAULT_TYPE, section: str, text: str
) -> str:
    db: DualSectionDB = context.bot_data["db"]
    cfg = db.get_config(section)
    if cfg.get("is_paused"):
        return f"[{SECTIONS[section]['label']}] Section paused hai. Pehle /resume {section} chalayein."
    chat_id = cfg.get("chat_id", SECTIONS[section]["chat_id"])
    sent = await context.bot.send_message(chat_id=chat_id, text=text)
    user_id = update.effective_user.id if update.effective_user else 0
    db.log_post(section, text, sent.message_id, user_id)
    return f"[{SECTIONS[section]['label']}] Post published (message_id={sent.message_id})."


async def cmd_invite(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_authorized(update) or not update.message:
        return
    section, rest = parse_section_arg(context.args or [])
    label = " ".join(rest).strip() or "general-campaign"

    if section is None:
        context.user_data["pending_payload"] = label
        await update.message.reply_text(
            f"Kis section ke liye invite link banana hai (label: `{label}`)?",
            reply_markup=section_picker_keyboard("invite"),
        )
        return

    try:
        reply = await _execute_invite(update, context, section, label)
    except Exception as exc:
        reply = f"Invite link create nahi ho saka: {exc}"
    await update.message.reply_text(reply)


async def cmd_links(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_authorized(update) or not update.message:
        return
    section, _ = parse_section_arg(context.args or [])
    if section is None:
        await update.message.reply_text(
            "Kis section ke invite links dekhne hain?",
            reply_markup=section_picker_keyboard("links"),
        )
        return
    await update.message.reply_text(await _execute_links(context, section))


async def cmd_post(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_authorized(update) or not update.message:
        return
    section, rest = parse_section_arg(context.args or [])
    text = " ".join(rest).strip()
    if not text:
        await update.message.reply_text(
            "Usage: /post [agri|general] <message text>"
        )
        return

    if section is None:
        context.user_data["pending_payload"] = text
        await update.message.reply_text(
            "Yeh update kis section me post karni hai?",
            reply_markup=section_picker_keyboard("post"),
        )
        return

    try:
        reply = await _execute_post(update, context, section, text)
    except Exception as exc:
        reply = f"Post send nahi ho saka: {exc}"
    await update.message.reply_text(reply)


async def cmd_pause_resume(
    update: Update, context: ContextTypes.DEFAULT_TYPE, paused: bool
) -> None:
    if not is_authorized(update) or not update.message:
        return
    action = "pause" if paused else "resume"
    section, _ = parse_section_arg(context.args or [])
    if section is None:
        await update.message.reply_text(
            f"Kis section ko {action} karna hai?",
            reply_markup=section_picker_keyboard(action),
        )
        return
    db: DualSectionDB = context.bot_data["db"]
    db.set_paused(section, paused)
    await update.message.reply_text(
        f"[{SECTIONS[section]['label']}] Section ab {'PAUSED' if paused else 'ACTIVE'} hai."
    )


async def cmd_pause(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await cmd_pause_resume(update, context, paused=True)


async def cmd_resume(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await cmd_pause_resume(update, context, paused=False)


async def on_section_picked(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
    query = update.callback_query
    if not query or not is_authorized(update):
        return
    await query.answer()

    parts = (query.data or "").split(":")
    if len(parts) != 3 or parts[0] != "pick":
        return

    _, action, section = parts
    if section not in SECTIONS:
        return

    db: DualSectionDB = context.bot_data["db"]
    payload = str(context.user_data.pop("pending_payload", "")).strip()

    try:
        if action == "invite":
            reply = await _execute_invite(
                update, context, section, payload or "general-campaign"
            )
        elif action == "links":
            reply = await _execute_links(context, section)
        elif action == "post":
            if not payload:
                reply = "Post text missing hai. Dobara /post chalayein."
            else:
                reply = await _execute_post(update, context, section, payload)
        elif action == "pause":
            db.set_paused(section, True)
            reply = f"[{SECTIONS[section]['label']}] Section ab PAUSED hai."
        elif action == "resume":
            db.set_paused(section, False)
            reply = f"[{SECTIONS[section]['label']}] Section ab ACTIVE hai."
        else:
            reply = "Unknown action."
    except Exception as exc:
        reply = f"Action failed: {exc}"

    await query.edit_message_text(reply)


def main() -> None:
    if not BOT_TOKEN or not MONGO_URI:
        raise RuntimeError(
            "Set BOT_TOKEN and MONGO_URI environment variables before running."
        )

    db = DualSectionDB(MONGO_URI, MONGO_DB)
    app = Application.builder().token(BOT_TOKEN).build()
    app.bot_data["db"] = db

    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler("invite", cmd_invite))
    app.add_handler(CommandHandler("links", cmd_links))
    app.add_handler(CommandHandler("post", cmd_post))
    app.add_handler(CommandHandler("pause", cmd_pause))
    app.add_handler(CommandHandler("resume", cmd_resume))
    app.add_handler(CallbackQueryHandler(on_section_picked, pattern=r"^pick:"))

    logger.info("Starting dual-section Telegram manager...")
    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()