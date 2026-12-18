# Telegram Automation Engine — Two Sections (agri + general)

One repo, one engine (`main.py`), one shared `accounts_pool`. Two isolated data sections run on alternate IST calendar days.

## Sections

| Section | Target group | Add days | Collections | Config document |
|---|---|---|---|---|
| `agri` | `TARGET_GROUP` (existing `@agriquizworld` setup) | 18 Dec 2026, then every alternate day | `scraped_queue`, `master_blacklist`, `harvest_state`, `source_stats`, `blocked_users` | `system_config._id = "config"` |
| `general` | `@examupdatehubindia` | 19 Dec 2026, then every alternate day | `general_scraped_queue`, `general_blacklist`, `general_harvest_state`, `general_source_stats`, `general_blocked_users` | `system_config._id = "general_config"` |

Date lock: `SECTION_ANCHOR = 2026-12-18`. Even day offset = `agri`, odd day offset = `general`. This is date-based, not uptime-based, so a restart never changes which section is active.

`agri` cap, tiers, mix and collections are unchanged from the previous engine. `general` uses cap `200/day`, tiers `T1:3, T2:4, T3:8, T4:10`, and mix `0:0:100` (100% inactive bucket).

Both sections harvest into their own queues; injection adds members to only the active day's target.

## Run locally (Windows PowerShell)

```powershell
Set-Location "C:\Users\lenovo\telegram"
$env:PYTHONUTF8 = "1"
pip install -r requirements.txt
# set the env vars from env.example
python main.py
```

`main.py` starts a FastAPI app on `PORT` (default `8000`). Health: `GET /health` reports both sections plus the active add-day.

## Deploy

The existing Render/GitHub Actions setup stays the same. Start command is unchanged (`python main.py` / uvicorn entrypoint). No `dual_section_manager.py` is involved.

## Admin bot commands

`status` shows both sections and the active add-day. Section commands accept an optional `agri` or `general` token; without it they use today's active section.

```text
status
pause [agri|general]
resume [agri|general]
breaker [agri|general] reset
cap [agri|general] <n>
pace [agri|general] safe|fast
harvest [agri|general]
harvest [agri|general] now
channel [agri|general] add|remove|enable|reset|bad|ok <channel>
blocked [agri|general]
block [agri|general] <user_id>
unblock [agri|general] <user_id>
quality [agri|general]
quality [agri|general] min <0-100>
mix [agri|general]
mix [agri|general] 20,50,30
mix [agri|general] quota <n|off>
```

Account-level commands (`revive`, `tier`, `role`, `dm`, `warmup`, `spamcheck`, `events`) remain shared across both sections.

## Monitoring

`agents.py` reports the active add-day, per-section adds/pending/breaker state, and verifies today's adds against the active target group's admin log.

Manual GitHub workflow `General Section — enable harvest + verify` (`.github/workflows/general_verify.yml`) unpauses both sections, resets the harvest round, checks the 50 general sources / cap / mix / collections / date-lock, and writes a `general_section_verify` audit event.
