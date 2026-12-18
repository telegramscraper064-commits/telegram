#!/usr/bin/env python3
"""
agents.py — Autonomous multi-agent supervisor for the Telegram engine.
Runs on GitHub Actions (every 30 min, .github/workflows/agents.yml). Zero LLM cost: rule-based agents.

Agents (all coordinated by MASTER):
  MASTER    : runs the loop, gives every agent its turn, merges findings, decides actions, sends ONE report.
  WATCHER   : reads engine state from MongoDB (heartbeats, errors, accounts, events, adds, queue) + pings Render.
  ANALYST   : turns raw observations into problems with severity + root cause + recommended fix.
  CODER     : auto-fixes what can be fixed safely (DB-level self-healing; never edits main.py blindly).
              For code-level bugs it opens a GitHub Issue with the traceback + diagnosis so it is not lost.
  MANAGER   : problem lifecycle (open/ack/resolved in db.agent_problems), de-dup, escalation, daily digest.
  REPORTER  : talks to the user via Telegram: WATCHER_SESSION (Krishna) → sends message to the admin
              account/bot chat, and (optionally) asks the engine bot `status` and forwards the reply.
  UPDATER   : self-update — checks engine VERSION vs repo, verifies Render runs the latest commit,
              triggers re-deploy if stale, records agent version so the loop upgrades itself.

Env (GitHub secrets):
  MONGO_URI, API_ID, API_HASH, WATCHER_SESSION (Krishna's session, read/send DMs only),
  SERVICE_URL_1, SERVICE_URL_2, RENDER_API_KEY_1/2, SERVICE_ID_1/2, GITHUB_TOKEN (auto), GITHUB_REPOSITORY (auto)
  REPORT_TO   : where to DM the report (default: "me" = Saved Messages of watcher account)
  ENGINE_BOT  : engine admin bot username (default krishnascrapper_bot)
"""
import asyncio
import json
import logging
import os
import time
import traceback
import urllib.request
from datetime import datetime, timedelta, timezone, date

AGENTS_VERSION = "1.5.7-schedule"
IST = timezone(timedelta(hours=5, minutes=30))
NOW = time.time()

# v5.16: same bot-settable schedule as main.py (system_config._id="section_schedule").
# Default: 18-19 Dec 2026 = general, 20 Dec = agri, 21 Dec = general, then alternate.
SECTION_ANCHOR = date(2026, 12, 20)
SECTION_SCHEDULE = {"anchor": SECTION_ANCHOR, "pre_anchor": "general", "overrides": {}}
BOT_FORCE = {"section": "", "until": 0.0}
SECTIONS = {
    "agri": {"label": "Agri", "target": "", "config_id": "config", "blacklist": "master_blacklist", "queue": "scraped_queue"},
    "general": {"label": "General", "target": "@examupdatehubindia", "config_id": "general_config",
                "blacklist": "general_blacklist", "queue": "general_scraped_queue"},
}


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
    overrides = SECTION_SCHEDULE.get("overrides") or {}
    for key in (d, d.isoformat()):
        if overrides.get(key) in SECTIONS:
            return overrides[key]
    anchor = _as_date(SECTION_SCHEDULE.get("anchor"))
    if d < anchor:
        pre = SECTION_SCHEDULE.get("pre_anchor") or "general"
        return pre if pre in SECTIONS else "general"
    return "agri" if ((d - anchor).days % 2 == 0) else "general"


def load_section_schedule(db):
    try:
        doc = db.system_config.find_one({"_id": "section_schedule"}) or {}
    except Exception as e:
        log.warning(f"section_schedule load failed: {type(e).__name__}: {e}")
        return
    overrides = {}
    for k, value in (doc.get("overrides") or {}).items():
        try:
            overrides[datetime.strptime(str(k)[:10], "%Y-%m-%d").date()] = value
        except Exception:
            continue
    SECTION_SCHEDULE.update({
        "anchor": _as_date(doc.get("anchor") or SECTION_ANCHOR),
        "pre_anchor": (doc.get("pre_anchor") or "general").lower(),
        "overrides": overrides,
    })
    BOT_FORCE["section"] = (doc.get("forced_section") or "").lower()
    try:
        BOT_FORCE["until"] = float(doc.get("forced_until") or 0)
    except (TypeError, ValueError):
        BOT_FORCE["until"] = 0


def current_add_section() -> str:
    force = (BOT_FORCE.get("section") or "").lower()
    if force in SECTIONS:
        try:
            until = float(BOT_FORCE.get("until") or 0)
        except (TypeError, ValueError):
            until = 0
        if not until or time.time() <= until:
            return force
    return scheduled_add_section(datetime.now(IST).date())

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("agents")

MONGO_URI = os.environ["MONGO_URI"]
API_ID = int(os.environ.get("API_ID", "0") or 0)
API_HASH = os.environ.get("API_HASH", "")
WATCHER_SESSION = os.environ.get("WATCHER_SESSION", "")
REPORT_TO = os.environ.get("REPORT_TO", "me")
ENGINE_BOT = os.environ.get("ENGINE_BOT", "krishnascrapper_bot")
SERVICE_URLS = [u for u in (os.environ.get("SERVICE_URL_1", ""), os.environ.get("SERVICE_URL_2", "")) if u]
RENDER = [(os.environ.get("RENDER_API_KEY_1", ""), os.environ.get("SERVICE_ID_1", "")),
          (os.environ.get("RENDER_API_KEY_2", ""), os.environ.get("SERVICE_ID_2", ""))]
GH_TOKEN = os.environ.get("GITHUB_TOKEN", "")
GH_REPO = os.environ.get("GITHUB_REPOSITORY", "")
GH_SHA = os.environ.get("GITHUB_SHA", "")[:7]


def ist(ts) -> str:
    try:
        return datetime.fromtimestamp(float(ts), IST).strftime("%d %b %H:%M") if ts else "-"
    except Exception:
        return "-"


def sec_col(db, kind: str, key=None):
    """Collection for a section (default: aaj ka add-section)."""
    key = key or current_add_section()
    return db[SECTIONS[key][kind]]


def http_json(url, method="GET", data=None, headers=None, timeout=40):
    req = urllib.request.Request(url, method=method, data=json.dumps(data).encode() if data is not None else None,
                                 headers={"Content-Type": "application/json", **(headers or {})})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        body = r.read()
        return r.status, (json.loads(body) if body else {})


# ----------------------------------------------------------------------------------------------
# Shared blackboard: every agent reads/writes here; MASTER owns it.
# ----------------------------------------------------------------------------------------------
class Board:
    def __init__(self):
        self.obs: dict = {}          # WATCHER output
        self.problems: list = []     # ANALYST output: {key, sev, title, detail, fix, auto}
        self.actions: list = []      # CODER/MANAGER actions taken
        self.notes: list = []        # anything worth telling the user
        self.report_lines: list = []


# ----------------------------------------------------------------------------------------------
class Watcher:
    """Collects facts. Never decides."""
    name = "WATCHER"

    def __init__(self, db):
        self.db = db

    async def _verify_today(self):
        """Ground truth: group admin log 'ParticipantInvite' events today (by our accounts) vs master_blacklist today."""
        if not (WATCHER_SESSION and API_ID and API_HASH):
            return None
        from telethon import TelegramClient
        from telethon.sessions import StringSession
        from telethon.tl.functions.channels import GetAdminLogRequest
        from telethon.tl.types import ChannelAdminLogEventsFilter
        key = current_add_section()
        group = SECTIONS[key]["target"] or os.environ.get("TARGET_GROUP", "agriquizworld")
        day0 = datetime.now(IST).replace(hour=0, minute=0, second=0, microsecond=0)
        c = TelegramClient(StringSession(WATCHER_SESSION), API_ID, API_HASH, connection_retries=2, auto_reconnect=False,
                           device_model="Agents Supervisor", system_version="GitHub Actions", app_version=AGENTS_VERSION)
        try:
            await c.connect()
            ent = await c.get_entity(group)
            F = ChannelAdminLogEventsFilter(invite=True, join=False, leave=False, ban=False, unban=False, kick=False, unkick=False, promote=False,
                                            demote=False, info=False, settings=False, pinned=False, edit=False, delete=False, group_call=False,
                                            invites=False, send=False, forums=False, sub_extend=False)
            targets, max_id = set(), 0
            for _ in range(6):
                r = await c(GetAdminLogRequest(ent, q="", events_filter=F, max_id=max_id, min_id=0, limit=100))
                if not r.events:
                    break
                for e in r.events:
                    if e.date.astimezone(IST) >= day0 and type(e.action).__name__.endswith("ParticipantInvite"):
                        targets.add(e.action.participant.user_id)
                max_id = r.events[-1].id
                if r.events[-1].date.astimezone(IST) < day0:
                    break
            dbu = {x["user_id"] for x in sec_col(self.db, "blacklist", key).find({"added_at": {"$gt": day0.timestamp()}}, {"user_id": 1})}
            # admin log kabhi entries chhod deta hai (18 Sep: 8/41 asli adds log me nahi the) → DB-only ko membership se confirm karo
            from telethon.tl.functions.channels import GetParticipantRequest
            confirmed, not_in = 0, 0
            for uid in list(dbu - targets)[:40]:
                q = sec_col(self.db, "queue", key).find_one({"user_id": uid}, {"username": 1, "access_hash": 1}) or {}
                try:
                    if q.get("username"):
                        ent_u = await c.get_entity(q["username"])
                    else:
                        from telethon.tl.types import InputPeerUser
                        ent_u = InputPeerUser(uid, q.get("access_hash") or 0)
                    await c(GetParticipantRequest(ent, ent_u))
                    confirmed += 1
                except Exception:
                    not_in += 1
                await asyncio.sleep(0.4)
        finally:
            await c.disconnect()
        return {"tg": len(targets), "db": len(dbu), "verified": len(dbu & targets) + confirmed,
                "db_only": not_in, "log_missed": confirmed, "tg_only": len(targets - dbu)}

    def run(self, b: Board):
        o = b.obs
        key = current_add_section()
        o["active_section"] = key
        o["active_target"] = SECTIONS[key]["target"] or os.environ.get("TARGET_GROUP", "agriquizworld")
        hb = self.db.system_config.find_one({"_id": "heartbeat"}) or {}
        o["heartbeat"] = {k: hb.get(k) for k in ("injector_at", "harvester_at", "health_at", "version", "pace", "cap",
                                                 "injector_inst", "section", "target")}
        o["sections"] = {}
        for k, s in SECTIONS.items():
            cfg = self.db.system_config.find_one({"_id": s["config_id"]}) or {}
            bl = sec_col(self.db, "blacklist", k)
            q = sec_col(self.db, "queue", k)
            o["sections"][k] = {
                "label": s["label"], "target": s["target"] or os.environ.get("TARGET_GROUP", "agriquizworld"),
                "pace": cfg.get("pace", "safe"), "cap_override": cfg.get("cap_override"),
                "breaker_until": float(cfg.get("breaker_until") or 0), "paused": bool(cfg.get("is_paused")),
                "flood_events": [e for e in cfg.get("flood_events", []) if e.get("t", 0) > NOW - 6 * 3600],
                "adds_24h": bl.count_documents({"added_at": {"$gt": NOW - 86400}}),
                "adds_total": bl.count_documents({}),
                "adds_since_last_run": bl.count_documents({"added_at": {"$gt": NOW - 1800}}),
                "pending": q.count_documents({"status": "pending"}),
                "processing_stale": q.count_documents({"status": "processing", "processing_at": {"$lt": NOW - 3600}}),
            }
        cfg = self.db.system_config.find_one({"_id": SECTIONS[key]["config_id"]}) or {}
        # backward-compatible top-level = aaj ke active section ke
        o["config"] = o["sections"][key]
        o["accounts"] = list(self.db.accounts_pool.find({}, {"session_string": 0}))
        o["adds_24h"] = o["sections"][key]["adds_24h"]
        o["adds_total"] = o["sections"][key]["adds_total"]
        o["adds_since_last_run"] = o["sections"][key]["adds_since_last_run"]
        o["pending"] = o["sections"][key]["pending"]
        o["processing_stale"] = o["sections"][key]["processing_stale"]
        o["errors"] = list(self.db.errors.find({"t": {"$gt": NOW - 1800}}).sort("t", -1).limit(50))
        o["errors_24h"] = self.db.errors.count_documents({"t": {"$gt": NOW - 86400}})
        # 1.5.4: flood/block ki log-lines "errors" collection me bhi jaati hain (per flood 2 lines) — ye info hain, trouble nahi.
        o["errors_24h_real"] = self.db.errors.count_documents({"t": {"$gt": NOW - 86400},
                                                               "msg": {"$not": {"$regex": r"^(❌ \[\S+\] \d+: flood_peer|🚫 \d+ .*BLOCKED|↩️ )"}}})
        o["events"] = list(self.db.events.find({"t": {"$gt": NOW - 1800}}).sort("t", -1).limit(100))
        o["floods_24h"] = self.db.events.count_documents({"t": {"$gt": NOW - 86400}, "kind": {"$in": ["flood", "limit"]}, "verdict": {"$ne": "ok"}})
        o["throttle_floods_24h"] = self.db.events.count_documents({"t": {"$gt": NOW - 86400}, "kind": "flood", "verdict": "ok"})
        o["state_events_24h"] = list(self.db.events.find({"t": {"$gt": NOW - 86400}, "kind": "state"}, {"acc": 1, "frm": 1, "to": 1, "t": 1}))
        # Render services
        svc = []
        for u in SERVICE_URLS:
            st = {"url": u, "http": None, "version": None, "ok": False}
            try:
                t0 = time.time()
                code, body = http_json(u.rstrip("/") + "/health", timeout=75)
                st.update(http=code, ok=bool(body.get("ok")), version=body.get("version"), instance=body.get("instance"),
                          breaker=body.get("breaker"), paused=body.get("paused"), latency=round(time.time() - t0, 1))
            except Exception as e:
                st["error"] = f"{type(e).__name__}: {str(e)[:80]}"
            svc.append(st)
        o["services"] = svc
        # Render deploy status (which commit is live)
        deploys = []
        for key, sid in RENDER:
            if not key or not sid:
                continue
            try:
                _, s = http_json(f"https://api.render.com/v1/services/{sid}", headers={"Authorization": f"Bearer {key}"})
                _, d = http_json(f"https://api.render.com/v1/services/{sid}/deploys?limit=1", headers={"Authorization": f"Bearer {key}"})
                d0 = (d[0]["deploy"] if d else {})
                deploys.append({"sid": sid, "suspended": s.get("suspended"), "deploy_status": d0.get("status"),
                                "commit": (d0.get("commit") or {}).get("id", "")[:7], "finished": d0.get("finishedAt")})
            except Exception as e:
                deploys.append({"sid": sid, "error": f"{type(e).__name__}"})
        o["deploys"] = deploys
        # --- VERIFIER: Telegram admin-log (ground truth) vs DB count for today ---
        o["verify"] = None
        try:
            o["verify"] = asyncio.run(self._verify_today())
        except Exception as e:
            o["verify"] = {"error": f"{type(e).__name__}: {str(e)[:60]}"}
        # in active hours?
        h = datetime.now(IST).hour
        o["active_hours"] = 8 <= h < 23
        o["ist_now"] = datetime.now(IST).strftime("%d %b %H:%M")
        log.info(f"[{self.name}] accounts={len(o['accounts'])} adds24h={o['adds_24h']} errors30m={len(o['errors'])} services={[(s['http'], s.get('version')) for s in svc]}")


# ----------------------------------------------------------------------------------------------
class Analyst:
    """Turns observations into problems (severity: CRIT / WARN / INFO)."""
    name = "ANALYST"

    def __init__(self, db=None):
        self.db = db
        self.db_state = db.agent_state if db is not None else None

    def run(self, b: Board):
        o = b.obs
        P = b.problems
        self.recent_state_events = o.get("state_events_24h", [])

        def add(key, sev, title, detail="", fix="", auto=None):
            P.append({"key": key, "sev": sev, "title": title, "detail": detail, "fix": fix, "auto": auto})

        # --- service alive ---
        live = [s for s in o["services"] if s["ok"]]
        if not live:
            add("svc_down", "CRIT", "Koi Render service /health pe respond nahi kar rahi",
                "; ".join(f"{s['url']} → {s.get('http') or s.get('error')}" for s in o["services"]),
                "Switcher ko force run / Render dashboard dekho", auto="wake_service")
        elif len(live) > 1:
            add("svc_two", "CRIT", "DONO Render services live hain (session clash risk)",
                ", ".join(s["url"] for s in live), "Ek ko suspend karo (switcher)", auto=None)

        # --- cold start = service was asleep = engine was NOT running ---
        for s_ in live:
            if (s_.get("latency") or 0) > 20:
                add("svc_was_asleep", "WARN", f"Service cold-start ({s_['latency']}s) — Render so gaya tha, engine tab tak band tha",
                    "keep-alive ping miss hua (GitHub cron delay)", "engine v5.4.1+ self-ping (4 min) — deploy check", auto=None)
        # --- heartbeats (only meaningful if a service is live) ---
        hb = o["heartbeat"]
        if live:
            for loop_name, max_age in (("injector", 2 * 3600), ("harvester", 2 * 3600), ("health", 45 * 60)):
                at = hb.get(f"{loop_name}_at") or 0
                if not at:
                    add(f"hb_{loop_name}_none", "WARN", f"{loop_name} loop ka heartbeat kabhi nahi aaya",
                        "engine v5.2+ chahiye (heartbeat feature)", "deploy latest", auto=None)
                elif NOW - at > max_age:
                    add(f"hb_{loop_name}_stale", "CRIT", f"{loop_name} loop {int((NOW - at) / 60)} min se chup hai",
                        f"last {ist(at)} by {hb.get(loop_name + '_inst')}", "engine hang → restart deploy", auto="redeploy")

        # --- version drift ---
        vers = {s.get("version") for s in live if s.get("version")}
        if hb.get("version") and vers and hb["version"] not in vers:
            add("ver_mismatch", "WARN", "Heartbeat version ≠ live service version", f"hb={hb['version']} live={vers}", "purana instance abhi bhi likh raha?", auto=None)

        # --- breaker / pause ---
        cfg = o["config"]
        if cfg["breaker_until"] > NOW:
            add("breaker", "WARN", f"Breaker OPEN till {ist(cfg['breaker_until'])}", f"{len(cfg['flood_events'])} floods in 6h", "auto-closes; agar roz ho to pace safe", auto=None)
        if cfg["paused"]:
            add("paused", "WARN", "Engine PAUSED hai (manual)", "", "bot: resume", auto=None)

        # --- accounts ---
        acc = o["accounts"]
        states = {}
        for a in acc:
            states[a.get("state", "?")] = states.get(a.get("state", "?"), 0) + 1
        o["states"] = states
        addable = [a for a in acc if a.get("state") in ("active", "probation") and not a.get("duplicate")]
        if not addable:
            add("no_addable", "CRIT", "Koi account add karne layak nahi (sab limited/flagged/resting/dead)", json.dumps(states), "wait / naye accounts", auto=None)
        for a in acc:
            if a.get("state") == "session_dead":
                add(f"dead_{a['account_id']}", "CRIT", f"{a['account_id']} session_dead", str(a.get("state_reason", ""))[:120], "nayi session string + revive", auto=None)
            if a.get("locked_by") and (a.get("locked_at") or 0) < NOW - 3600:
                add(f"lock_{a['account_id']}", "WARN", f"{a['account_id']} 1h+ se locked (stale lock)", f"by {a['locked_by']} since {ist(a.get('locked_at'))}", "unlock", auto="unlock")
            if a.get("state") == "resting" and (a.get("rest_until") or 0) < NOW - 3600:
                add(f"rest_{a['account_id']}", "WARN", f"{a['account_id']} rest khatam par abhi bhi resting", f"rest_until {ist(a.get('rest_until'))}", "lifecycle_tick", auto="flip_resting")
            if a.get("state") == "limited" and (a.get("limited_until") or 0) < NOW - 3 * 3600:
                add(f"lim_{a['account_id']}", "WARN", f"{a['account_id']} limit khatam 3h+ par verify nahi hua", f"limited_until {ist(a.get('limited_until'))}", "health sweep", auto=None)
        dup_ids = {}
        for a in acc:
            if a.get("tg_user_id") and not a.get("duplicate"):
                dup_ids.setdefault(a["tg_user_id"], []).append(a["account_id"])
        for uid, ids in dup_ids.items():
            if len(ids) > 1:
                add(f"dup_{uid}", "CRIT", f"Ek Telegram account 2 entries me: {ids}", "", "delete one", auto=None)

        # --- throughput ---
        if o["active_hours"] and addable and o["adds_24h"] < 20 and not cfg["paused"] and cfg["breaker_until"] < NOW:
            recent_add = any(e.get("kind") == "add" for e in o["events"])
            last_add = next((e for e in o["events"] if e.get("kind") == "add"), None)
            if not recent_add and (hb.get("injector_at") or 0) > NOW - 7200:
                # injector alive, capacity available, active hours, but no adds in 30 min — allowed (idle turns/gaps) unless persists
                add("no_adds_30m", "INFO", "30 min me koi add nahi (cap/accounts available)", f"adds24h={o['adds_24h']} addable={len(addable)}", "agar 3 run tak rahe → CRIT", auto=None)
        # ---- PACE GOVERNOR: fast → safe on trouble; safe → fast after quiet period ----
        pace = cfg["pace"]
        gov0 = (self.db_state.find_one({"_id": "pace_governor"}) if getattr(self, "db_state", None) is not None else None) or {}
        # Sirf FAST hone ke BAAD ke trouble ko gino (1.5.2): pehle governor purane (pre-FAST) limits dekh ke
        # turant wapas SAFE kar deta tha — user ne jaan-boojh ke un limits ke saath FAST chuna tha.
        since_fast = max(NOW - 86400, gov0.get("upgraded_at", 0) or 0) if pace == "fast" else NOW - 86400
        # "newly limited" = state-change EVENT where an account went active/probation → limited/flagged
        # (state_since alone is misleading: rechecks/migration refresh it for OLD limits)
        newly_limited = sorted({e.get("acc") for e in self.recent_state_events if e.get("to") in ("limited", "flagged")
                                and e.get("frm") in ("active", "probation", "resting") and (e.get("t") or 0) > since_fast})
        o["newly_limited_24h"] = newly_limited
        floods_window = o["floods_24h"]
        if since_fast > NOW - 86400 and getattr(self, "db", None) is not None:
            floods_window = self.db.events.count_documents(
                {"t": {"$gt": since_fast}, "kind": {"$in": ["flood", "limit"]}, "verdict": {"$ne": "ok"}})
        if floods_window >= 3:
            add("floods", "WARN", f"{floods_window} flood/limit events (window since FAST/24h)", "", "pace safe", auto="pace_safe")
        trouble = []
        if len(newly_limited) >= 2:
            trouble.append(f"{len(newly_limited)} accounts limited/flagged since FAST: {newly_limited}")
        if floods_window >= 2:
            trouble.append(f"{floods_window} floods since FAST")
        # 1.5.4: breaker sirf tab trouble hai jab usme ASLI (SpamBot != ok) flood ho; clean-verdict (group throttle / magnet
        # target) wala 2h breaker account-safety ka issue nahi — us pe FAST→SAFE karke poora agla din cap 45 pe nahi khona.
        if cfg["breaker_until"] > NOW and floods_window > 0:
            trouble.append("breaker open (real floods)")
        if o.get("errors_24h_real", o["errors_24h"]) >= 20:
            trouble.append(f"{o.get('errors_24h_real', o['errors_24h'])} real errors 24h")
        if pace == "fast" and trouble:
            add("pace_downgrade", "WARN", "Pace governor: FAST → SAFE (trouble detected)", "; ".join(trouble),
                "auto; 24h clean ke baad wapas fast", auto="pace_safe")
        elif pace == "safe":
            gov = self.db_state.find_one({"_id": "pace_governor"}) if hasattr(self, "db_state") else None
            downgraded_at = (gov or {}).get("downgraded_at", 0)
            manual_safe = (gov or {}).get("manual_safe", False)
            if not trouble and not manual_safe and downgraded_at and NOW - downgraded_at > 24 * 3600 and o["floods_24h"] == 0 and not newly_limited:
                add("pace_upgrade", "INFO", "Pace governor: 24h clean → SAFE → FAST", "", "auto", auto="pace_fast")

        # --- VERIFIER result ---
        v = o.get("verify") or {}
        if v and "error" not in v and v.get("db", 0) >= 5:
            ratio = v["db_only"] / max(1, v["db"])
            if ratio > 0.15:
                add("count_mismatch", "CRIT" if ratio > 0.3 else "WARN",
                    f"DB adds {v['db']} vs Telegram verified {v['verified']} — {v['db_only']} counted but NOT actually added ({int(ratio*100)}%)",
                    "InviteToChannel silently failing (privacy/premium) — engine v5.5+ checks missing_invitees", "deploy latest / check attempt_add", auto=None)
        elif v and "error" in v:
            add("verify_error", "INFO", f"Verifier could not read admin log: {v['error']}", "", "", auto=None)

        # --- queue ---
        if o["pending"] < 200:
            add("queue_low", "WARN", f"Queue sirf {o['pending']} pending", "", "harvest now", auto=None)
        if o["processing_stale"] > 0:
            add("proc_stale", "INFO", f"{o['processing_stale']} queue items 1h+ se processing", "", "auto-release", auto="release_processing")

        # --- errors ---
        errs = o["errors"]
        if errs:
            sigs = {}
            for e in errs:
                k = (e.get("msg") or "")[:60]
                sigs[k] = sigs.get(k, 0) + 1
            top = sorted(sigs.items(), key=lambda x: -x[1])[:5]
            # Telegram/network transient errors are NOT code bugs → never CRIT, never GitHub issue
            TRANSIENT = ("ServerError", "RPCError -500", "No workers running", "Request was unsuccessful", "ConnectionError",
                         "TimeoutError", "ServerDisconnected", "Connection reset", "Temporary failure", "ServerSelectionTimeout",
                         "FloodWaitError", "BREAKER:", "flood_peer")
            def is_transient(e):
                m = (e.get("msg") or "") + (e.get("exc") or "")
                return any(t in m for t in TRANSIENT)
            real = [e for e in errs if not is_transient(e)]
            crit = any("Traceback" in (e.get("exc") or "") or e.get("level") == "ERROR" for e in real)
            if not real:
                add("transient_errors", "INFO", f"{len(errs)} Telegram/network transient errors 30 min me (engine ne retry kiya)",
                    "\n".join(f"  ×{n} {m}" for m, n in top), "koi action nahi; agar 3 run tak rahe → WARN", auto=None)
                errs = []
            else:
                errs = real
        if errs:
            add("errors", "CRIT" if crit else "WARN", f"{len(errs)} warning/error logs 30 min me",
                "\n".join(f"  ×{n} {m}" for m, n in top), "coder agent → issue", auto="file_issue" if crit else None)

        # --- deploys ---
        for d in o["deploys"]:
            is_susp = str(d.get("suspended") or "").lower() == "suspended"
            if d.get("deploy_status") in ("build_failed", "update_failed", "canceled") and not is_susp:
                add(f"deploy_{d['sid']}", "CRIT", f"Render deploy FAILED on {d['sid']}", f"status={d['deploy_status']} commit={d.get('commit')}", "check build logs; redeploy previous", auto="redeploy")
            if GH_SHA and d.get("commit") and not is_susp and d["commit"] != GH_SHA and d.get("deploy_status") == "live":
                add("stale_deploy", "WARN", f"Render pe purana commit live ({d['commit']}) vs repo {GH_SHA}", "", "trigger deploy", auto="redeploy")

        log.info(f"[{self.name}] problems={[(p['sev'], p['key']) for p in P]}")


# ----------------------------------------------------------------------------------------------
class Coder:
    """Applies SAFE automatic fixes. Code bugs → GitHub issue (never blind-edits main.py)."""
    name = "CODER"

    def __init__(self, db):
        self.db = db

    def run(self, b: Board):
        for p in b.problems:
            a = p.get("auto")
            if not a:
                continue
            try:
                res = getattr(self, "fix_" + a)(p, b)
                if res:
                    b.actions.append(f"🔧 {p['key']}: {res}")
                    p["fixed"] = res
            except Exception as e:
                b.actions.append(f"❌ {p['key']} fix failed: {type(e).__name__}: {str(e)[:80]}")

    def fix_unlock(self, p, b):
        aid = p["key"].split("_", 1)[1]
        r = self.db.accounts_pool.update_one({"account_id": aid, "locked_at": {"$lt": NOW - 3600}}, {"$set": {"locked_by": None, "locked_at": 0}})
        return f"unlocked {aid}" if r.modified_count else None

    def fix_flip_resting(self, p, b):
        aid = p["key"].split("_", 1)[1]
        a = self.db.accounts_pool.find_one({"account_id": aid})
        back = "probation" if (a or {}).get("probation_until", 0) > NOW else "active"
        r = self.db.accounts_pool.update_one({"account_id": aid, "state": "resting"}, {"$set": {"state": back, "rest_until": 0, "state_reason": "agents: rest over", "state_since": NOW}})
        return f"{aid} → {back}" if r.modified_count else None

    def fix_release_processing(self, p, b):
        total = 0
        for k in SECTIONS:
            r = sec_col(self.db, "queue", k).update_many({"status": "processing", "processing_at": {"$lt": NOW - 3600}},
                                                         {"$set": {"status": "pending"}, "$unset": {"processing_at": "", "processing_by": ""}})
            total += r.modified_count
        return f"released {total} queue items (both sections)"

    def fix_pace_safe(self, p, b):
        cfg = self.db.system_config.find_one({"_id": "config"}) or {}
        if cfg.get("pace", "safe") != "safe":
            saved_cap = cfg.get("cap_override")  # FAST wapas aane par restore hoga
            self.db.system_config.update_one({"_id": "config"}, {"$set": {"pace": "safe", "pace_set_by": "agents"}, "$unset": {"cap_override": ""}})
            self.db.agent_state.update_one({"_id": "pace_governor"}, {"$set": {"downgraded_at": NOW, "reason": p.get("detail", "")[:200], "manual_safe": False, "saved_cap_override": saved_cap}}, upsert=True)
            b.notes.append("⚙️ PACE → SAFE (auto). 24h clean → wapas FAST. Manual override: bot pe `pace fast`")
            return "pace fast → safe"
        return None

    def fix_pace_fast(self, p, b):
        cfg = self.db.system_config.find_one({"_id": "config"}) or {}
        if cfg.get("pace", "safe") != "fast":
            gov = self.db.agent_state.find_one({"_id": "pace_governor"}) or {}
            saved_cap = gov.get("saved_cap_override")
            upd = {"$set": {"pace": "fast", "pace_set_by": "agents"}}
            if saved_cap:
                upd["$set"]["cap_override"] = int(saved_cap)
            else:
                upd["$unset"] = {"cap_override": ""}
            self.db.system_config.update_one({"_id": "config"}, upd)
            self.db.agent_state.update_one({"_id": "pace_governor"}, {"$set": {"upgraded_at": NOW, "downgraded_at": 0}}, upsert=True)
            b.notes.append(f"⚙️ PACE → FAST (auto, 24h clean){' + cap ' + str(saved_cap) if saved_cap else ''}")
            return "pace safe → fast"
        return None

    def fix_wake_service(self, p, b):
        # cold start: hit root of both; switcher workflow will handle the rest
        woke = []
        for u in SERVICE_URLS:
            try:
                code, _ = http_json(u, timeout=90)
                woke.append(f"{u}:{code}")
            except Exception as e:
                woke.append(f"{u}:{type(e).__name__}")
        return "pinged " + ", ".join(woke)

    def fix_redeploy(self, p, b):
        # only redeploy the non-suspended service, and at most once per 6h
        st = self.db.agent_state.find_one({"_id": "coder"}) or {}
        if (st.get("last_redeploy") or 0) > NOW - 6 * 3600:
            return None
        for key, sid in RENDER:
            if not key or not sid:
                continue
            try:
                _, s = http_json(f"https://api.render.com/v1/services/{sid}", headers={"Authorization": f"Bearer {key}"})
                if s.get("suspended") == "suspended":
                    continue
                http_json(f"https://api.render.com/v1/services/{sid}/deploys", "POST", {"clearCache": "do_not_clear"}, headers={"Authorization": f"Bearer {key}"})
                self.db.agent_state.update_one({"_id": "coder"}, {"$set": {"last_redeploy": NOW}}, upsert=True)
                return f"redeploy triggered on {sid}"
            except Exception as e:
                return f"redeploy failed: {type(e).__name__}"
        return None

    def fix_file_issue(self, p, b):
        if not GH_TOKEN or not GH_REPO:
            return None
        errs = b.obs["errors"]
        tb = next((e for e in errs if e.get("exc")), errs[0])
        sig = (tb.get("msg") or "")[:70]
        # de-dup by signature within 24h
        if self.db.agent_problems.find_one({"key": "issue:" + sig, "t": {"$gt": NOW - 86400}}):
            return "issue already filed"
        body = (f"**Auto-filed by CODER agent** ({ist(NOW)} IST)\n\n"
                f"Engine version: `{tb.get('version')}`  instance: `{tb.get('inst')}`\n\n"
                f"Message:\n```\n{tb.get('msg')}\n```\n\nTraceback:\n```\n{(tb.get('exc') or '')[:2500]}\n```\n\n"
                f"Recent problems: {[q['key'] for q in b.problems]}\n"
                f"Fix suggestion: check the function in the traceback; add try/except + event log; bump VERSION.")
        try:
            st, r = http_json(f"https://api.github.com/repos/{GH_REPO}/issues", "POST",
                              {"title": f"[auto] {sig}", "body": body, "labels": ["auto-detected"]},
                              headers={"Authorization": f"token {GH_TOKEN}", "Accept": "application/vnd.github+json"})
            self.db.agent_problems.insert_one({"key": "issue:" + sig, "t": NOW, "issue": r.get("number")})
            return f"GitHub issue #{r.get('number')} filed"
        except Exception as e:
            return f"issue filing failed: {type(e).__name__}"


# ----------------------------------------------------------------------------------------------
class Manager:
    """Problem lifecycle: dedup across runs, escalation, resolution tracking."""
    name = "MANAGER"

    def __init__(self, db):
        self.db = db

    def run(self, b: Board):
        col = self.db.agent_problems
        open_keys = {p["key"] for p in b.problems if not p.get("fixed")}
        # escalate repeated INFO → WARN → CRIT
        for p in b.problems:
            prev = col.find_one({"key": p["key"], "status": "open"})
            if prev:
                n = prev.get("seen", 1) + 1
                col.update_one({"_id": prev["_id"]}, {"$set": {"last": NOW, "seen": n, "sev": p["sev"], "fixed": p.get("fixed")}})
                p["seen"] = n
                if p["sev"] == "INFO" and n >= 3:
                    p["sev"] = "WARN"; p["title"] += f" (×{n})"
                if p["sev"] == "WARN" and n >= 6:
                    p["sev"] = "CRIT"; p["title"] += " — persistent"
                p["new"] = False
            else:
                col.insert_one({"key": p["key"], "sev": p["sev"], "title": p["title"], "status": "open", "first": NOW, "last": NOW, "seen": 1, "fixed": p.get("fixed")})
                p["seen"] = 1; p["new"] = True
        # resolve those no longer seen
        r = col.update_many({"status": "open", "key": {"$nin": list(open_keys | {p['key'] for p in b.problems})}}, {"$set": {"status": "resolved", "resolved": NOW}})
        if r.modified_count:
            b.actions.append(f"✅ {r.modified_count} purani problem(s) resolved")
        # fixed ones resolve immediately
        for p in b.problems:
            if p.get("fixed"):
                col.update_many({"key": p["key"], "status": "open"}, {"$set": {"status": "resolved", "resolved": NOW}})
        # decide report level
        sevs = [p["sev"] for p in b.problems]
        b.obs["report_level"] = "CRIT" if "CRIT" in sevs else ("WARN" if "WARN" in sevs else "OK")
        log.info(f"[{self.name}] level={b.obs['report_level']} open={len(open_keys)}")


# ----------------------------------------------------------------------------------------------
class Updater:
    """Self-update: keep agents + engine on latest; record own version."""
    name = "UPDATER"

    def __init__(self, db):
        self.db = db

    def run(self, b: Board):
        st = self.db.agent_state.find_one({"_id": "updater"}) or {}
        if st.get("agents_version") != AGENTS_VERSION:
            b.notes.append(f"🆕 agents.py updated → v{AGENTS_VERSION}")
        self.db.agent_state.update_one({"_id": "updater"}, {"$set": {"agents_version": AGENTS_VERSION, "repo_sha": GH_SHA, "last_run": NOW}}, upsert=True)
        live_ver = {s.get("version") for s in b.obs["services"] if s.get("version")}
        b.obs["live_version"] = ",".join(v for v in live_ver if v) or "?"


# ----------------------------------------------------------------------------------------------
class Reporter:
    """Telegram delivery via WATCHER_SESSION. Also asks engine bot `status` and forwards it."""
    name = "REPORTER"

    def __init__(self, db):
        self.db = db

    def build(self, b: Board) -> str:
        o = b.obs
        lvl = o["report_level"]
        icon = {"CRIT": "🔴", "WARN": "🟡", "OK": "🟢"}[lvl]
        L = [f"{icon} AGENTS REPORT {o['ist_now']} IST — {lvl}",
             f"engine {o.get('live_version', '?')} | agents v{AGENTS_VERSION} | {'🕐 active hrs' if o['active_hours'] else '🌙 off hrs'}",
             f"📆 add-day *{o.get('active_section', 'agri')}* → {o.get('active_target', '?')} (18 Dec 2026 anchor, alternate)",
             f"adds 24h {o['adds_24h']} (+{o['adds_since_last_run']} last 30m) | total {o['adds_total']} | pending {o['pending']}"]
        for k, s in o.get("sections", {}).items():
            L.append(f"  • {s['label']}: {s['adds_24h']} adds/24h | pending {s['pending']} | breaker {'OPEN' if s['breaker_until'] > NOW else 'off'}")
        L += [
             (lambda v: f"✔ verified today (Telegram log): {v['verified']}/{v['db']}" + (f" ⚠ {v['db_only']} unverified" if v['db_only'] else "") if v and 'error' not in v else "verify: n/a")(o.get("verify")),
             f"states: " + " ".join(f"{k}:{v}" for k, v in sorted(o.get("states", {}).items())),
             f"pace {o['config']['pace']} | breaker {'OPEN' if o['config']['breaker_until'] > NOW else 'off'} | errors 24h {o['errors_24h']}"]
        def svc_line(s):
            name = s['url'].split('//')[-1].split('.')[0]
            if s['ok']:
                return f"✅ {name} {s.get('version')}"
            if "503" in str(s.get('error', '')):
                return f"⏸ {name} standby"
            return f"❌ {name} {s.get('http') or s.get('error', '')}"
        svc = " | ".join(svc_line(s) for s in o["services"])
        L.append(svc)
        probs = [p for p in b.problems if p["sev"] != "INFO" or p.get("fixed")]
        if probs:
            L.append("\nPROBLEMS:")
            for p in sorted(probs, key=lambda x: {"CRIT": 0, "WARN": 1, "INFO": 2}[x["sev"]]):
                tag = {"CRIT": "🔴", "WARN": "🟡", "INFO": "ℹ️"}[p["sev"]]
                L.append(f"{tag} {p['title']}" + (f" [seen ×{p['seen']}]" if p.get("seen", 1) > 1 else "") + (f"\n   ✔ fixed: {p['fixed']}" if p.get("fixed") else ""))
                if p.get("detail"):
                    L.append(f"   {p['detail'][:300]}")
                if p.get("fix") and not p.get("fixed"):
                    L.append(f"   → {p['fix']}")
        if b.actions:
            L.append("\nACTIONS:")
            L += [f"  {a}" for a in b.actions]
        if b.notes:
            L += [""] + b.notes
        # last events
        ev = [e for e in o["events"] if e.get("kind") in ("add", "flood", "state", "limit")][:6]
        if ev:
            L.append("\nLAST EVENTS:")
            L += [f"  {ist(e['t'])} {e.get('acc', '')} {e.get('kind')} {(e.get('msg') or e.get('to') or '')[:40]}" for e in ev]
        return "\n".join(L)[:4000]

    async def send(self, text: str, ask_bot: bool):
        if not (WATCHER_SESSION and API_ID and API_HASH):
            log.warning("no WATCHER_SESSION; printing report only")
            print(text)
            return
        from telethon import TelegramClient
        from telethon.sessions import StringSession
        c = TelegramClient(StringSession(WATCHER_SESSION), API_ID, API_HASH, connection_retries=3, auto_reconnect=False,
                           device_model="Agents Supervisor", system_version="GitHub Actions", app_version=AGENTS_VERSION)
        try:
            await c.connect()
            if not await c.is_user_authorized():
                log.error("watcher session not authorized")
                return
            await c.send_message(REPORT_TO, text, link_preview=False)
            if ask_bot:
                try:
                    await c.send_message(ENGINE_BOT, "status")
                    await asyncio.sleep(8)
                    msgs = await c.get_messages(ENGINE_BOT, limit=3)
                    reply = next((m.message for m in msgs if not m.out and m.message and "Engine" in m.message), None)
                    if reply and REPORT_TO != ENGINE_BOT:
                        await c.send_message(REPORT_TO, "🤖 engine bot says:\n" + reply[:3500], link_preview=False)
                    elif not reply:
                        await c.send_message(REPORT_TO, "⚠️ engine bot ne 8s me `status` ka jawab nahi diya (admin bot down?)")
                except Exception as e:
                    await c.send_message(REPORT_TO, f"⚠️ bot status check failed: {type(e).__name__}")
        finally:
            await c.disconnect()


# ----------------------------------------------------------------------------------------------
class Master:
    """Coordinates all agents. Decides when to message the user (avoid spam):
       - CRIT: every run
       - WARN: every run if new problem, else every 3h
       - OK  : digest every 6h (and always at 09:00 / 21:00 IST run)"""
    name = "MASTER"

    def __init__(self):
        from pymongo import MongoClient
        self.db = MongoClient(MONGO_URI, serverSelectionTimeoutMS=20000)["telegram_automation"]
        load_section_schedule(self.db)
        self.b = Board()
        self.agents = [Watcher(self.db), Analyst(self.db), Coder(self.db), Manager(self.db), Updater(self.db)]
        self.reporter = Reporter(self.db)

    def should_report(self) -> tuple[bool, bool]:
        st = self.db.agent_state.find_one({"_id": "master"}) or {}
        last = st.get("last_report") or 0
        lvl = self.b.obs["report_level"]
        hour = datetime.now(IST).hour
        digest_slot = hour in (9, 21) and NOW - last > 3000
        new_prob = any(p.get("new") and p["sev"] != "INFO" for p in self.b.problems)
        if lvl == "CRIT":
            return True, True
        if lvl == "WARN":
            return (new_prob or NOW - last > 3 * 3600 or digest_slot), new_prob
        return (NOW - last > 6 * 3600 or digest_slot), digest_slot

    def run(self):
        t0 = time.time()
        for ag in self.agents:
            try:
                ag.run(self.b)
            except Exception as e:
                log.error(f"[{ag.name}] crashed: {e}\n{traceback.format_exc()}")
                self.b.problems.append({"key": f"agent_{ag.name}", "sev": "WARN", "title": f"{ag.name} agent crashed: {type(e).__name__}", "detail": str(e)[:200], "fix": "check agents.py", "seen": 1, "new": True})
                if ag.name == "WATCHER":
                    self.b.obs.setdefault("services", []); self.b.obs.setdefault("accounts", []); self.b.obs.setdefault("events", [])
                    self.b.obs.setdefault("errors", []); self.b.obs.setdefault("config", {"pace": "?", "breaker_until": 0, "paused": False, "flood_events": []})
                    self.b.obs.setdefault("heartbeat", {}); self.b.obs.setdefault("adds_24h", -1); self.b.obs.setdefault("adds_total", -1)
                    self.b.obs.setdefault("adds_since_last_run", 0); self.b.obs.setdefault("pending", -1); self.b.obs.setdefault("errors_24h", -1)
                    self.b.obs.setdefault("active_hours", True); self.b.obs.setdefault("ist_now", datetime.now(IST).strftime("%d %b %H:%M"))
                    self.b.obs["report_level"] = "CRIT"
        self.b.obs.setdefault("report_level", "OK")
        report = self.reporter.build(self.b)
        print("\n" + report + "\n")
        send, ask_bot = self.should_report()
        self.db.agent_runs.insert_one({"t": NOW, "level": self.b.obs["report_level"], "problems": [p["key"] for p in self.b.problems],
                                       "actions": self.b.actions, "sent": send, "dur": round(time.time() - t0, 1), "sha": GH_SHA})
        if send:
            asyncio.run(self.reporter.send(report, ask_bot))
            self.db.agent_state.update_one({"_id": "master"}, {"$set": {"last_report": NOW, "last_level": self.b.obs["report_level"]}}, upsert=True)
            log.info("[MASTER] report sent")
        else:
            log.info("[MASTER] nothing new; report suppressed (logged to agent_runs)")
        return 0


if __name__ == "__main__":
    raise SystemExit(Master().run())
