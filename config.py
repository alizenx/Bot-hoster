# -*- coding: utf-8 -*-
"""
config.py -- Bot configuration.

Edit the values below directly. No .env file, no environment variables,
no Render dashboard needed -- just fill these in and run EBothoster.py.
"""

# Get these from https://my.telegram.org (API Development Tools)
API_ID = 12345678
API_HASH = "your_api_hash_here"

# Bot token from @BotFather
BOT_TOKEN = "123456789:AAExampleTokenGoesHere"

# Your personal Telegram user ID (get it from @userinfobot)
OWNER_ID = 123456789

# Admin user ID (can be same as OWNER_ID)
ADMIN_ID = 123456789

# Chat ID of the log channel/group (add the bot as admin there first).
# Channel IDs usually look like -1001234567890
LOG_CHANNEL_ID = -1001234567890

# Your Telegram username (with or without @) or a t.me/tg:// link
YOUR_USERNAME = "your_username"

# Update channel username (with or without @) or a t.me/tg:// link
UPDATE_CHANNEL = "your_update_channel"

# --- MongoDB ---
MONGO_URI = "mongodb+srv://username:password@cluster.mongodb.net"
MONGO_DB_NAME = "ebothoster"

# --- Flask keep-alive web server port (optional) ---
PORT = 8080
