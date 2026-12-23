# Telegram Automation Engine — Two Sections (agri + general)

One repo, one engine (`main.py`), one shared `accounts_pool`. Two isolated data sections run on a bot-settable IST calendar-day schedule.

## Sections

| Section | Target group | Add days | Collections | Config document |
|---|---|---|---|---|
| `agri` | `TARGET_GROUP` (existing `@agriquizworld` setup) | 20 Dec 2026, then every alternate day | `scraped_queue`, `master_blacklist`, `harvest_state`, `source_stats`, `blocked_users` | `system_config._id = "config"` |
| `general` | `-1005681917446` | 18-19 Dec 2026, 21 Dec, then every alternate day | `general_scraped_queue`, `general_blacklist`, `general_harvest_state`, `general_source_stats`, `general_blocked_users` | `system_config._id = "general_config"` |

Default schedule: `anchor = 2026-12-20` (that day and every even offset = `agri`, odd offset = `general`); earlier dates default to `general`. So 18-19 Dec = `general`, 20 Dec = `agri`, 21 Dec = `general`, then alternate. It is date-based, not uptime-based, so a restart never changes which section is active. The whole schedule is bot-settable (see `schedule` commands below) and stored in `system_config._id = "section_schedule"`. At startup and on each IST day rollover (or when a bot `schedule`/force change switches today's active section), the active section is automatically unpaused and the off-day section paused; a manual `pause`/`resume` for the same day is preserved.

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
panel
on [agri|general]
off [agri|general]
pause [agri|general]
resume [agri|general]
auto on|off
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
schedule
schedule auto on|off
schedule anchor YYYY-MM-DD
schedule date YYYY-MM-DD agri|general
schedule force agri|general|off [epoch]
schedule reset
cleanup
cleanup on|off
cleanup now
```

Service-message cleanup (`v5.18`): the engine's cleanup loop uses an admin/owner account (`SERVICE_CLEANUP_ACCOUNT`, default `8787291649`) to delete recent join/invite/leave/revoke service messages from the scheduled target groups, without touching normal chat messages. Control it with `cleanup`, `cleanup off`, `cleanup on`, or run one pass immediately with `cleanup now`. State lives in `system_config._id = "service_cleanup"`; interval/lookback/accounts can be overridden there. Manual GitHub workflow `Group service cleanup + invite audit` (`.github/workflows/group_service_cleanup.yml`) can scan recent service actions, run a one-off clean (`filter=join|all`), inspect exported invite links/admin log (`mode=invites`), or repair a revoked `invite_link` in config (`mode=fixlink`, reuses a valid existing link before exporting a new one).

`schedule` (admin-only) sets the whole add-day schedule without a redeploy. `anchor` resets date overrides; `date` pins a single day; `force` temporarily overrides the schedule (optionally until an epoch); `reset` restores the default. State lives in `system_config._id = "section_schedule"`. Priority: Render env force (`FORCE_ADD_SECTION`) > bot `schedule force` > date schedule.

Control panel (`v5.19`): `panel` (also `menu` / `buttons`, and `help`/`start`) sends inline buttons — **Agri ON/OFF**, **General ON/OFF**, **Alternate ON/OFF**, **Status**, **Refresh**. `section_schedule.mode = "manual"` means only the manually turned-ON section runs and automatic day switching is off; turning one section ON pauses the other. `mode = "schedule"` (buttons **Alternate ON** or `auto on` / `schedule auto on`) restores the alternate-day auto schedule and daily auto-pause sync. Default state after v5.19: manual mode, **agri ON, general PAUSED** until turned ON from the bot.

Account-level commands (`revive`, `tier`, `role`, `dm`, `warmup`, `spamcheck`, `events`) remain shared across both sections. `role <id> harvest` makes an account harvest-only: injector never picks it for adds (`roles` excludes `dm` and `harvest`), and the harvester claims `harvest`-role accounts first. `role <id> add|dm` changes it back. Status shows `🌾 harvest-only (no adds)` for these accounts.

## Monitoring

`agents.py` reports the active add-day, per-section adds/pending/breaker state, and verifies today's adds against the active target group's admin log.

Manual GitHub workflow `General Section — enable harvest + verify` (`.github/workflows/general_verify.yml`) unpauses both sections, resets the harvest round, checks the 50 general sources / cap / mix / collections / date-lock, and writes a `general_section_verify` audit event.

### Temporary manual section shift (override)

Default bot-settable schedule (18-19 Dec 2026 = general, 20 Dec = agri, then alternate) is unchanged. For an immediate one-off shift:

1. `Force general section now` (`.github/workflows/force_general.yml`) sets `FORCE_ADD_SECTION=general` + `FORCE_SECTION_UNTIL` on Render, redeploys, pauses `config` (agri) and resumes `general_config`. It records `system_config._id="section_override"` and a `force_general` audit event.
2. `General harvest report` (`.github/workflows/general_harvest_report.yml`) waits (default 15 min, configurable) and prints queue/harvest-state/source-stats/events counts plus the override state.
3. `Restore default date lock` (`.github/workflows/restore_default.yml`) deletes the two Render env vars, redeploys, and removes `section_override`. The bot-settable schedule applies again. Agri stays paused until its 20 Dec turn; general remains active through 19 Dec.

`FORCE_SECTION_UNTIL` is an epoch-second string; blank `hours` input in workflow 1 means "until 23:59:59 IST today". Removing the env vars (or letting `until` pass) restores the default lock automatically.
