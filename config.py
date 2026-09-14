# =============================================================================
# Bot Hoster Configuration
# =============================================================================
# Fill in your own values below, then just run Bothoster.py -- no environment
# variables needed.
#
# ⚠️ SECURITY WARNING ⚠️
# This file holds real secrets (your bot token, your database password).
# - NEVER upload this file publicly (GitHub, Discord, pastebin, etc.)
# - If you use git, add "config.py" to your .gitignore BEFORE committing.
# - Anyone who gets this file can fully control your bot and your database.
# =============================================================================

# Get this from @BotFather on Telegram (/mybots -> your bot -> API Token)
BOT_TOKEN = "8727251343:AAGJQRQEsqQFKYTcCrkbboSkc4jgJ4SYRm4"

# Your own Telegram user ID (the main owner of this host). Get it from
# @userinfobot on Telegram.
OWNER_ID = 8590705407

# The Telegram user ID of your (first) admin. Can be the same as OWNER_ID.
ADMIN_ID = 8536019525

# A Telegram channel/group ID where the bot forwards logs to.
# Must be a negative number for channels/groups, e.g. -1001234567890
LOG_CHANNEL_ID = -1003932194408

# Your MongoDB Atlas connection string (Database -> Connect -> Drivers).
# Example: mongodb+srv://myuser:mypassword@cluster0.xxxxx.mongodb.net/?retryWrites=true&w=majority
MONGO_URI = "mongodb+srv://Eratri:eratri@cluster0.zippnsi.mongodb.net/?appName=Cluster0"

# Optional -- database name inside MongoDB. Leave as-is unless you have a reason to change it.
MONGO_DB_NAME = "Eratri"

# --- Optional / cosmetic settings ---

# Your own Telegram username, shown as a contact link in the bot (no @ needed, but @ is fine too)
YOUR_USERNAME = "@eoruo"

# Your updates/announcements channel, shown as a link in the bot
UPDATE_CHANNEL = "@eskpt"

# If True (default), only ADMIN_ID/OWNER_ID (and anyone added via the admin
# panel) can upload/deploy bots on this host. Set to False to let any user
# who talks to the bot upload and host their own bots too.
ADMIN_ONLY_UPLOADS = True
