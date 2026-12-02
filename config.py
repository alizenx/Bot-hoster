# -*- coding: utf-8 -*-
"""
config.py -- Bot configuration.

Edit the values below directly. No .env file, no environment variables,
no Render dashboard needed -- just fill these in and run EBothoster.py.
"""

# Get API_ID and API_HASH from https://my.telegram.org
API_ID= "4216194"
API_HASH= "bcb1507e45dcc4ce24444d824b4cf48d"

# Get from @BotFather
BOT_TOKEN= "8727251343:AAG64_N-EhgQQ0VfV4z4-kf1cXBH9z-Eyzs"

# Your Telegram numeric user ID (you = owner)
OWNER_ID= "8536019525"

# Admin's Telegram numeric user ID
ADMIN_ID= "8536019525"

# Channel where logs/backups are sent, format: -100xxxxxxxxxx
LOG_CHANNEL_ID= "-1003932194408"

# Your Telegram @username (used for the "Contact Owner" button)
YOUR_USERNAME= "@era_Zenx"

# Updates channel @username
UPDATE_CHANNEL= "@eric_vanitas"
# MongoDB connection string, e.g. mongodb+srv://user:pass@cluster.mongodb.net/?appName=Cluster0
MONGO_URI= "mongodb+srv://Eratri:eratri@cluster0.zippnsi.mongodb.net/?appName=Cluster0"

# MongoDB database name
MONGO_DB_NAME= "Hostify"

# Optional -- defaults to 8080 if not set
PORT=8080
# ---- v3 features ----
AUTO_RESTORE_ON_START = True           # host restart par saare bots Mongo/channel se wapas
AUTO_RESTART_ENABLED = True            # bot band ho to auto-restart
AUTO_RESTART_DELAY = 30                # seconds
AUTO_RESTART_MAX = 15                  # itni baar ...
AUTO_RESTART_WINDOW = 3600             # ... itne seconds me, uske baad pause


