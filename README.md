# Dual-Section Telegram Group Manager

Official Telegram Bot API + MongoDB manager for two isolated groups:
- `agri`: `@agriquizworld`
- `general`: `@examupdatehubindia`

## Local Run (Windows PowerShell)
```powershell
Set-Location "C:\path\to\dual_section_telegram_manager"
$env:PYTHONUTF8 = "1"
pip install -r requirements.txt
$env:BOT_TOKEN = "YOUR_TELEGRAM_BOT_TOKEN"
$env:MONGO_URI = "YOUR_MONGODB_CONNECTION_URI"
$env:MONGO_DB = "telegram_manager"
$env:ADMIN_USER_IDS = "YOUR_NUMERIC_TELEGRAM_ID"
python dual_section_manager.py
```

## Render Deployment
- Service Type: **Background Worker**
- Build Command: `pip install -r requirements.txt`
- Start Command: `python dual_section_manager.py`
- Add the environment variables from `.env.example`.

## Bot Commands
- `/status` — Combined live status for `agri` and `general`
- `/invite [agri|general] <label>` — Create & save a trackable invite link
- `/links [agri|general]` — List saved invite links
- `/post [agri|general] <message>` — Publish an update to the selected group
- `/pause [agri|general]` / `/resume [agri|general]` — Pause or resume posting
