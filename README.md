# Deploying on Render (with MongoDB)

## What changed
- `sqlite3` (a local file `bot_data.db`) is replaced with **MongoDB** (via `pymongo`).
  Render's disks are ephemeral/redeploy-wiped, so a MongoDB Atlas (or any hosted Mongo)
  database is what actually survives restarts and redeploys.
- The bot token / owner ID / admin ID / username / channel are now read from
  **environment variables**, with the old hardcoded values kept only as a local
  fallback. Never leave a real bot token hardcoded in code you deploy publicly —
  rotate the token in @BotFather since the one in this file was exposed.
- The Termux DNS auto-patch for hosted bots is untouched — it only fires when the
  path `/data/data/com.termux` exists, so it's a no-op on Render.

## 1. Get a MongoDB connection string
Easiest free option: [MongoDB Atlas](https://www.mongodb.com/atlas) → create a free
(M0) cluster → Database Access (create a user) → Network Access (allow `0.0.0.0/0`,
since Render's IPs aren't static) → Connect → "Drivers" → copy the `mongodb+srv://...`
string.

## 2. Create the Render service
1. Push this code to a GitHub repo.
2. On Render: **New → Web Service** → connect the repo.
3. Build command: `pip install -r requirements.txt`
4. Start command: `python eren-2.py`
5. Render's free web services need something listening on `$PORT` — the Flask
   `keep_alive()` thread already in this file does that, so nothing else to do there.

## 3. Set environment variables (Render dashboard → Environment)
| Key | Value |
|---|---|
| `BOT_TOKEN` | your bot token from @BotFather |
| `OWNER_ID` | your numeric Telegram user ID |
| `ADMIN_ID` | numeric admin user ID (can equal `OWNER_ID`) |
| `YOUR_USERNAME` | your Telegram @username |
| `UPDATE_CHANNEL` | your update channel, e.g. `@yourchannel` |
| `MONGO_URI` | the `mongodb+srv://...` string from step 1 |
| `MONGO_DB_NAME` | optional, defaults to `telegram_bot_hoster` |

## 4. Deploy
Render will install deps and start the bot. On first run it prints
`✅ Connected to MongoDB.` in the logs — if instead it prints a connection error,
double check `MONGO_URI` and that Atlas Network Access allows Render's IPs
(`0.0.0.0/0` is the simplest fix).

## Note on this bot's purpose
This bot runs whatever scripts users upload to it as subprocesses. That's inherently
risky if you open it up to strangers — anything you'd say about running untrusted
code on a shared server applies here too. Keep the owner/admin list to people you
trust, since they're the ones who can approve/host scripts.
