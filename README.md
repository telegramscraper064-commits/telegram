# Telegram Automation Engine — v5.8.1 "self-regulating"

Agri-exam students ko source channels se harvest karke target supergroup (`agriquizworld`) me add karne wala
**24×7 self-regulating engine** + **AI agents supervisor**. Zero manual kaam ka lakshya: error khud pakdo → khud theek karo → report do.

> ⚠️ **Secrets policy (04 Oct):** koi bhi key/session string/URI **sirf GitHub Secrets ya MongoDB** me. Repo, code, logs, workspace files me kabhi nahi.
> Repo **PRIVATE** hai (Actions budget 2000 min/mahina → ek hourly workflow).

---

## v5.14.4-mix-50-25-25
- Target mix updated to **50:25:25** — Active (`online`/`recently`) 50% + Week (`last week`) 25% (= 75%), Month (`last month`/`offline`) 25%.
- `ACTIVE_DAILY_QUOTA` hard cap removed (default `0` = unlimited; only % mix governs). Bot: `mix quota off` / `mix quota <n>`.
- Injector strictly filters to `online`, `recently`, `week`, `month`, `offline` (`empty`/`unknown` skipped at both queue pick and JIT resolve). One-time DB migration resets old `20,50,30` / `quota 10` on first boot.

## v5.14.3-status-names
- Admin bot `status` output shows account names (username fallback) instead of phone/account IDs; phone fields are not selected for this report.

## v5.14.2-adminbot-fix — Telegram admin bot command fix
- Admin bot accepts plain commands and Telegram slash forms (`/status`, `/status@krishnascrapper_bot`, `/help`, `/start`).
- Fixed `block <uid>` / `unblock <uid>` parser; both previously never matched after tokenization.
- `/health` exposes only safe booleans: `admin_bot_configured`, `admin_bot_connected` (no token).

## v5.14.0-warmup (01 Dec 2026) — naye account ka warm-up track
- `state: warming` + `roles: ["warmup"]`: 7 din tak account insaan jaisa chalta hai — roz 3 sessions me partner account se padhai (agri-exam) ki
  Hinglish baatcheet (`warmup_talk.py`, 14 threads, random opener/closer), roz 1 channel join (pehle target group, fir source list), group padhna.
- Add/harvest/DM/health-sweep sab warming ko ignore karte hain. Warm-up khatam → SpamBot clean to *add track* (probation T1), warna +3 din aur admin ko note.
- Bot: `warmup` `warmup <id> <partner> [days]` `warmup stop <id>`. /health: `warming`.

## v5.13.1-dm (01 Dec 2026)
- DM templates: 4 templates x 3 greetings random rotation (user approved). `dm preview` = chaaron dikhata hai.
- Send ke 1-3 min baad chat **sirf apni side se** delete (`delete_dialog(revoke=False)`) — chat list saaf, receiver ke paas message rahta hai.
  Reply aa chuka ho to delete nahi; reply chats kabhi delete nahi hote.

## v5.13.0-dm (01 Dec 2026) — DM / invite-link track
- Naya **messenger_engine**: `roles: ["dm"]` accounts privacy-restricted users (jo add nahi ho sakte, queue me `invalid/…privacy`) ko
  ek **bilingual personal DM + per-account invite link** bhejte hain. Add-track se zero overlap: dm accounts na add karte hain na harvest.
- Pace: dm_tier 1-4 = 8/12/16/25 DM per day, 1-3 per session, 6-12 min gap, 40 min same-account gap, 09-21 IST only. 3 clean days -> tier up.
- Safety: PeerFlood/FloodWait -> SpamBot verdict -> wahi state machine (limited/flagged) + dm_tier-1; 2 DM floods/din -> DM track 24h pause.
  Replies auto-read, admin ko forward (auto-reply kabhi nahi); "stop/nahi/no…" -> opt-out + permanent block. Ek user ko ek hi DM, follow-up nahi.
- Tracking: per-account named invite link (admin rights ho to auto, warna `dm link`), 24h baad GetParticipant -> `dm_joined`; events dm_sent/dm_reply/dm_joined/dm_flood/dm_optout.
- Bot: `dm` `dm pause|resume|preview|events` `dm tier <id> <n>` `dm link <id> <url>` `role <id> add|dm`. /health: dm_sent_today, dm_accounts.
- Template LOCKED by user (01 Dec) — `Config.DM_TEMPLATE`; change sirf user approval se.

## 1. Architecture

```
┌──────────────── Render (free) ────────────────┐      ┌──── MongoDB Atlas (free) ────┐
│ ACC-2 telegram-w6do  ACTIVE  INSTANCE_ROLE=both│◄────►│ telegram_automation            │
│ ACC-1 telegram-1-gt1q STANDBY (suspended)      │      │ accounts_pool, scraped_queue,  │
│   main.py = FastAPI + Telethon                 │      │ master_blacklist, blocked_users│
│   loops: injector · harvester · health_sweep   │      │ system_config, harvest_state,  │
│          advocate · self_ping · admin bot      │      │ events, errors, agent_*        │
└───────────────────────────────────────────────┘      └──────────────────────────────┘
                 ▲ /health, deploy                                  ▲ read/write
┌──────────── GitHub Actions: ops.yml (hourly, 17 * * * *) ─────────┴──────────────────┐
│ keep_alive.py → render_switcher.py → agents.py (MASTER→WATCHER→ANALYST→CODER→MANAGER│
│ →UPDATER→REPORTER)  — report Krishna ke Saved Messages me + engine bot `status`       │
└──────────────────────────────────────────────────────────────────────────────────────┘
```

| File | Kaam |
|---|---|
| `main.py` | Engine (FastAPI + Telethon). Multi-instance safe: atomic account lock, unique per-process id, `STARTUP_DELAY`, deploy-overlap safe |
| `agents.py` | Supervisor agents (v1.5.3). Hourly GitHub Actions se chalta hai |
| `keep_alive.py` | Sirf **running** Render service ko ping (backup; asli keep-alive engine ka `self_ping_loop` har 4 min) |
| `render_switcher.py` | Active gira → standby resume. Dono live → non-preferred suspend (session clash se bachne ke liye) |
| `.github/workflows/ops.yml` | Hourly: keep-alive → switcher → agents (ek job, ~25 s, ~720 min/mahina) |
| `.github/workflows/{agents,keep_alive,render_switcher,render_env}.yml` | Sirf `workflow_dispatch` (manual) |
| `requirements.txt` | Render build deps |

### Render env (dono services same, sirf `INSTANCE_ID` alag)
`INSTANCE_ROLE=both` · `ENABLE_ADMIN_BOT=true` · `STARTUP_DELAY=30` · `ACTIVE_HOURS_IST=8-23` · `TARGET_GROUP=agriquizworld` · `ADMIN_USERNAME=…` · `SELF_PING_URL=<apni URL>/health` · `MONGO_URI` · `API_ID` · `API_HASH` · `TELEGRAM_BOT_TOKEN`
Build `pip install -r requirements.txt` · Start `uvicorn main:app --host 0.0.0.0 --port $PORT`

### GitHub Secrets (13)
`MONGO_URI, WATCHER_SESSION, API_ID, API_HASH, RENDER_API_KEY_1/2, SERVICE_ID_1/2, SERVICE_URL_1/2, TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID`

---

## 2. Account state machine (v5)

| State | Add | Harvest | Kaise nikle |
|---|---|---|---|
| 🟢 active | tier ke hisaab se | ✅ | — |
| 🟡 probation | T1 (3/din) | ✅ | 3 din clean → active |
| 💤 resting | ✗ | ✅ | `rest_until` (group-throttle 3h / admin_required 6h) |
| ⛔ limited | ✗ | ✅ | `limited_until` + SpamBot verify → probation |
| 🚩 flagged | ✗ | ✅ | har 24h SpamBot recheck; clean → probation |
| 💀 session_dead | ✗ | ✗ | nayi string DB me + bot `revive <id>` |

- **Strike** → tier −1 · **7 din clean** → tier +1 (max T4)
- **`GROUP_PER_INVITER_DAILY = 5`** — group ki asli deewar: ek admin ~5 add/din ke baad `PeerFlood` (SpamBot clean) deta hai. Isliye koi tier 5 se upar nahi.
- SpamBot classify: clean → group throttle (3h rest) · harsh/limited text → `limited` (date parse) · "number flagged" → `flagged`
- Report-type limits ("inner peace" text) appeal nahi hoti; sirf harsh-number limits pe ADVOCATE kaam karta hai

### Pace profiles (`system_config.pace`, bot `pace safe|fast`, `cap <n>`)
| | adds/session | in-session gap | same-account gap | T1/T2/T3/T4 per din | global cap |
|---|---|---|---|---|---|
| safe | 2 | 150–200 s | 90 min | 2/4/5/5 | 60 (v5.9.3; pehle 45) |
| fast | 2 | 120–180 s | 150 min | 3/5/5/5 | 60 (`cap_override` se badla — abhi **90**) |

Account switch gap 4–7 min · Active hours 08–23 IST · Breaker (v5.9.3): 2 real floods /1h → 12h pause; clean (SpamBot ok) floods sirf 5+/1h → 1h pause.
⚠️ Bot `pace <x>` `cap_override` hata deta hai → `pace fast` ke **baad** `cap 90` dobara bhejo. (Agents 1.5.2+ auto SAFE/FAST me cap yaad rakhta hai.)

---

## 3. Harvester (v5.8 always-on)
- 24 source channels (`system_config.source_channels`), per-channel `last_msg_id` checkpoint (`harvest_state`)
- **Active posters** hi usable (≈47% add success); silent member-list import = 0/15 → `unusable`
- Queue: `pending` (username wale = usable) / `unusable` (bina username) / `invalid` / `done`
- Harvest sirf non-adding accounts (limited/flagged/resting) karte hain — adding accounts ko haath nahi
- 3× fail → channel auto-disable + alert; `channel enable <name>`

## 4. Add pipeline (injector)
1. Account chuno (state/tier/gap/lock) → 2. target `scraped_queue` se (blocklist + already-member prefilter) →
3. `GetParticipantRequest` (already member? skip) → 4. `InviteToChannel` → 5. **verify** (`missing_invitees` + participant `date`) →
6. `master_blacklist` me likho → 7. outcome classify (ok / flood → SpamBot / privacy / admin_required …)
- **v5.6 blocklist:** jis target pe `flood_peer` aaye wo `blocked_users` me — koi account dobara touch nahi karta (bot `blocked`, `block/unblock <id>`)
- Naya account checklist: verify `get_me` → DP/username/bio → SpamBot + group **mute** → group join → **admin (sirf Add users) + Remain Anonymous** → DB insert (probation T1)

## 5. ADVOCATE (v5.6.3)
Limited/flagged account ke liye SpamBot complaint khud file karta hai, insaan jaisa: anchor `advocate.flagged_at`, 09–22 IST, buttons click, personal wording, max 3 attempts, 5 din gap. Report-type limit → `NOT_APPEALABLE`, dobara try nahi. Bot `complain <id>`.

## 6. Admin bot commands
`status` · `spamcheck` · `events` · `pause` / `resume` · `breaker reset` · `revive <id>` · `tier <id> <1-4>` · `cap <n>` · `pace safe|fast` · `complain <id>` · `delete <id>` · `unlock` · `harvest` · `channel add|remove|enable|reset|bad|ok <name>` · `quality` · `quality min <n>` · `blocked` · `block <id>` / `unblock <id>` · `help`

## 7. AI Agents Supervisor (`agents.py` v1.5.3, hourly)
| Agent | Kaam |
|---|---|
| WATCHER | Tathya: /health dono services, heartbeats, config, adds 24h, pool, errors/events, queue, deploys, **reality check** (admin-log invites vs DB) |
| ANALYST | Problems + severity (`svc_down`, `svc_two`, `no_addable`, `count_mismatch`, `errors`, `breaker`, `floods`, `queue_low`, `stale_deploy`…) + **Pace Governor**: FAST→SAFE on trouble (**sirf FAST hone ke baad** ke events), SAFE→FAST 24h clean |
| CODER | Safe auto-fix: `unlock`, `flip_resting`, `release_processing`, `pace_safe/fast` (cap yaad), `wake_service`, `redeploy`; code bug → GitHub issue (main.py khud edit nahi karta) |
| MANAGER | Problem lifecycle: dedup, seen count, resolve |
| UPDATER | Version drift note (engine/agents), self-version record |
| REPORTER | Krishna Saved Messages + engine bot `status` forward |
| MASTER | Order + report policy: CRIT har run · WARN nayi/3h · OK digest 6h + 09:00/21:00 |

Engine v5.2+: WARNING+ logs → `db.errors` (TTL 7d), loop heartbeats → `system_config.heartbeat`.

## 8. Session rules (session kill se bachne ke liye)
1. Ek session string = ek jagah (do IP se ek session → Telegram revoke kar deta hai — yahi pehla bada crash tha)
2. `accounts_pool` me duplicate string kabhi nahi
3. Phone pe "Terminate all other sessions" **kabhi nahi** → engine ki session mar jaati hai
4. Baar-baar deploy nahi (har deploy = overlap window)
5. `VERSION` bump + `/health` se verify har deploy pe

## 9. Numbers (reference)
- 16 accounts (Oct 2026), ~60/din FAST pe; 11 Oct 58 → 16 Oct 63 (record). Group 2,235 (04 Oct) → 2,869 (17 Oct)
- Limits ka sach: ~75% user-report type (appeal nahi), baaki group throttle/number flag. IP/fingerprint ban: 0 case
- Growth = accounts × 5/din. Zyada adds ke liye zyada accounts, gap kam karne se nahi.

## 10. Changelog (recent)
- **v5.8.2/5.8.3** — group per-inviter throttle (5th add, SpamBot clean) → account "done for today" rest, target requeue `not_before +2d` (block nahi); repeat target → block (magnet).
- **v5.9.0–5.9.2 quality** — target score 0–100 (`quality_score`: last-seen, activity, photo, age, name/username, source track record), pick = score desc ≥ `QUALITY_MIN`(30) → unscored → low; JIT re-score on resolve; `bulk_scorer_tick` (idle top-scraper, 100/call, 20 min); `source_stats` (rate + limit attribution); bot `quality`, `quality min <n>`; index `quality_pick`.
- **agents 1.5.4** — governor: clean-throttle breaker ≠ downgrade; cap_override yaad; `since_fast` window.
- **v5.9.3 sources (13 Nov)** — 10–13 Nov ke 38 floods me 34 do *videshi* sources (Agriversex = Indonesian users, VeterinaryWorldVetsLibrary = Egypt vets) ke targets the; Indian group me unpe PeerFlood aata hai, SpamBot clean → engine ise "group throttle" samajhta tha → account done-for-today + target 2 din baad score 90 ke saath top pe wapas → dusre account pe phir flood = "magnet" (real flood) → breaker → governor SAFE. Fix:
  1. `source_stats` me per-source `floods`/`flood_rate` + `bad` flag (success <35% @ ≥20 tried, ya flood-rate ≥20% @ ≥5 floods) → score `src_bad −60` + **auto-quarantine** (`quarantine_sources`: pending → `unusable` reason `bad_source_auto`, harvest disabled, admin alert). Bot `channel bad <name>` / `channel ok <name>` (restore + `manual_ok`).
  2. Throttle-requeue pe score `−30` aur `throttle_hits` scoring me (`throttled −30/hit`) → wapas top pe nahi aata.
  3. Breaker: clean floods 3→**5**/1h, pause 2h→**1h**.
  4. SAFE cap 45→**60**.
  Manual 13 Nov: Agriversex + VeterinaryWorldVetsLibrary ke 5,305 pending quarantine (`foreign_source_quarantine_13nov`), FAST+cap 90 restore.
- **v5.12.0 mid (30 Nov)** — 3-din review of 10/din: adds 54→69/din, par floods 2→7-11/din, Mahaveer+Netaji (best T4) 28 Nov limited, 30 Nov pehli baar InviteToChannel FloodWait 1h+. Beech ka raasta: tiers 3/4/6/8, per-inviter ceiling 8, cap 100 (safe 90).
- **v5.11.1 (28 Nov)** — active quota overshoot fix: JIT par active nikle to skip cap 3→8, requeue `not_before` +1 din.
- **v5.11.0 ten (27 Nov)** — user: per account 10/din + sirf purane log. (1) `PER_INVITER_DAILY` 5→10; tiers safe 3/6/10/10 cap 100, fast 4/8/10/10 cap 120 — group ka ~5th-add throttle clean-flood handler sambhalta hai (early → 3h rest → retry, 2nd → done for today); kuch din baad review. (2) `ACTIVE_DAILY_QUOTA` 10: din me max 10 online/recently adds (counter `config.active_day/active_used`, $inc multi-instance safe); quota full → active kisi lane me nahi uthte, JIT me active nikle to requeue. Bot `mix quota <n>`; `/health.active_quota/tier_daily`; add events me `st`. (3) Human-like: har session JoinChannel nahi (pehle GetParticipant me), 60% session group read-ack, 50% add se pehle GetFullUser (profile dekhna).
- **v5.10.0 mix (21 Nov)** — "member count first": (1) target mix `ACTIVE_MIX` 20:50:30 (online/recently : last-week : last-month/offline) — har pick alag bucket se; scorer me seen-bonus ulta (recently 5 / week 25 / month 20) kyunki super-active log add dekhte hi report/left karte the (left 28%, ~3 limit/hafta); 13.9k pending re-scored. (2) Fast recovery: limit clear → tier wahi (limit pe -1 ho chuka: T4→T3), probation 3→2 din; T1 reset sirf flagged ya 30 din me 2+ limits (`limit_times`). (3) Bot `mix` / `mix a,w,m`; `/health.active_mix`. Satyam/Shudha/Sunny/Vikash manually T1→T3.
- **v5.9.4 rest (13 Nov)** — clean flood jo JALDI aaye (aaj ke adds tier-limit se 2+ kam) aur din ka pehla ho → sirf `CLEAN_FLOOD_RETRY_HOURS` (3h) rest, phir wapas; dusra clean flood usi din ya 4th/5th add pe → done for today. Fields `clean_flood_day`, `clean_floods_today`. Saath me: Agriversex + VeterinaryWorldVetsLibrary `source_channels` se bhi hataye (22 sources, sab Indian); 7 accounts profile fix (flower DP + professional username); 2 videshi desktop logins (Amsterdam/Washington) terminate.
- **Flagged numbers ("harsh response")** = number-level, bypass nahi; sirf complaint + wait + clean number. Naya number lene se pehle us phone se @SpamBot `/start` → "Good news" tabhi string banao.
