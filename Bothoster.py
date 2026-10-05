# -*- coding: utf-8 -*-
"""
Bothoster.py -- converted from pyTelegramBotAPI (telebot) to Pyrofork
(pyrofork==2.3.50, a Pyrogram fork).

IMPORTANT ARCHITECTURE NOTES (read before deploying):

1. Pyrofork/Pyrogram talks to Telegram's MTProto layer directly, unlike
   telebot which only talks to the HTTP Bot API. This means you now need
   API_ID and API_HASH (from https://my.telegram.org) in addition to the
   bot token -- these did not exist in the telebot version.

2. Pyrofork is async. Every Telegram call is now a coroutine. To avoid
   rewriting every single function (run_script, kill_process_tree, the
   watchdog thread, broadcast, etc.) as async, this file keeps almost all
   of the original *business logic* synchronous and funnels Telegram API
   calls through a small sync/async bridge (see "SYNC/ASYNC BRIDGE" below)
   that uses asyncio.run_coroutine_threadsafe() against the bot's single
   running event loop. Handlers themselves are async and hand off to the
   (unchanged) synchronous logic functions via asyncio.to_thread(), which
   is what makes the bridge safe (it's always called from a worker thread,
   never from the loop's own thread -- calling it from the loop's own
   thread would deadlock).

3. telebot's bot.register_next_step_handler()/clear_step_handler_by_chat_id()
   has no equivalent in Pyrogram. It's replaced here with a plain dict
   (NEXT_STEP) keyed by chat_id, plus a group=-1 message handler that runs
   before every other handler and intercepts the next message for chats
   that have a pending step -- see "NEXT-STEP REPLACEMENT" below.

4. Markup building: pyrofork's InlineKeyboardMarkup/ReplyKeyboardMarkup use
   a `list-of-lists` constructor instead of telebot's `.add()/.row()`
   builder pattern. Small helper classes (IKM/RKM) below reproduce the
   `.add()/.row()` API so the many menu-building functions did not all
   need to be rewritten -- they now build an IKM/RKM instance, and the
   sync bridge functions call `.to_markup()` on it automatically.

This file was produced by an automated conversion. IT IS UNTESTED against
a live Telegram session (no pyrofork install / network available in the
environment that generated it). Test carefully, especially:
  - the NEXT_STEP wizard flows (requirements.txt / config.py / .env upload)
  - file upload + download (Pyrogram's download_media API differs from
    telebot's get_file+download_file)
  - the broadcast flow (FloodWait handling)
  - message.id vs message.message_id (Pyrogram canonical attribute is
    `.id`; this file uses `.id` throughout)
"""
import asyncio
import atexit
import io
import json  # Kept in case needed elsewhere, but not used in provided logic
import logging  # Kept in case needed elsewhere
import os
import queue
import re
import shutil
import signal  # Kept in case needed elsewhere
import subprocess
import sys
import tempfile
import threading
import time
import zipfile
from datetime import datetime, timedelta

import psutil
import requests  # For GitHub API / codeload downloads
from pymongo import MongoClient
from pymongo.errors import PyMongoError

# Python 3.10+ deprecated (and 3.14 fully removed) asyncio.get_event_loop()'s
# implicit auto-creation of a loop in the main thread when none is running.
# Pyrogram's `sync` module calls asyncio.get_event_loop() at *import time*
# (to wrap every Client method for optional synchronous use), so on Python
# 3.14 that import blows up with "There is no current event loop in thread
# 'MainThread'" before we ever get a chance to create one ourselves. Fix:
# create and set one explicitly before importing pyrogram, and keep a
# reference to it -- the Client we construct right after this will capture
# "the current event loop" internally, so we MUST later run everything
# (main()) on this exact same loop object, not a second one created by
# asyncio.run(). Using a different loop to run main() would let the
# connection itself work (it just awaits things directly) while the
# dispatcher's internal handler tasks -- scheduled against the loop the
# Client captured at construction -- silently never execute, since nothing
# ever iterates that loop. That looks exactly like "starts fine, never
# responds to any message, no errors".
try:
    MAIN_EVENT_LOOP = asyncio.get_event_loop()
except RuntimeError:
    MAIN_EVENT_LOOP = asyncio.new_event_loop()
    asyncio.set_event_loop(MAIN_EVENT_LOOP)

from pyrogram import Client, filters, idle
from pyrogram.types import (
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    ReplyKeyboardMarkup,
)
from pyrogram.errors import RPCError, FloodWait
from pyrogram.enums import ParseMode

# --- Flask Keep Alive ---
from flask import Flask
from threading import Thread

flask_app = Flask('')


@flask_app.route('/')
def home():
    return "I'am Marco File Host"


def run_flask():
    port = int(getattr(config, "PORT", 8080))
    try:
        from waitress import serve
        serve(flask_app, host='0.0.0.0', port=port)
    except ImportError:
        flask_app.run(host='0.0.0.0', port=port)


def keep_alive():
    t = Thread(target=run_flask)
    t.daemon = True
    t.start()
    print("Flask Keep-Alive server started.")
# --- End Flask Keep Alive ---

# --- Configuration ---
# All settings now come straight from config.py -- edit that file directly,
# no .env file or environment variables needed.
try:
    import config
except ImportError:
    print("❌ config.py not found. Create it next to this file and fill in your values.")
    sys.exit(1)

API_ID = int(config.API_ID)                    # from https://my.telegram.org
API_HASH = config.API_HASH                     # from https://my.telegram.org
TOKEN = config.BOT_TOKEN
OWNER_ID = int(config.OWNER_ID)
ADMIN_ID = int(config.ADMIN_ID)
LOG_CHANNEL_ID = int(config.LOG_CHANNEL_ID)
YOUR_USERNAME = config.YOUR_USERNAME
UPDATE_CHANNEL = config.UPDATE_CHANNEL


def _tg_link(handle: str) -> str:
    handle = (handle or "").strip()
    if handle.startswith("http://") or handle.startswith("https://") or handle.startswith("tg://"):
        return handle
    return f"https://t.me/{handle.lstrip('@')}"


BASE_DIR = os.path.abspath(os.path.dirname(__file__))
UPLOAD_BOTS_DIR = os.path.join(BASE_DIR, 'upload_bots')
IROTECH_DIR = os.path.join(BASE_DIR, 'inf')

IS_TERMUX = os.path.exists('/data/data/com.termux')

# --- MongoDB Setup ---
MONGO_URI = config.MONGO_URI
MONGO_DB_NAME = config.MONGO_DB_NAME

try:
    mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)
    mongo_client.admin.command('ping')
    mongo_db = mongo_client[MONGO_DB_NAME]
    subscriptions_col = mongo_db['subscriptions']
    user_files_col = mongo_db['user_files']
    active_users_col = mongo_db['active_users']
    admins_col = mongo_db['admins']
    print("✅ Connected to MongoDB.")
except Exception as e:
    print(f"❌ Could not connect to MongoDB at startup: {e}")
    raise

FREE_USER_LIMIT = 3
SUBSCRIBED_USER_LIMIT = 15
ADMIN_LIMIT = 999
OWNER_LIMIT = float('inf')

os.makedirs(UPLOAD_BOTS_DIR, exist_ok=True)
os.makedirs(IROTECH_DIR, exist_ok=True)

# --- Initialize Pyrofork client ---
# in_memory=True avoids writing a .session file for the HOST bot itself
# (hosted/uploaded bots still manage their own sessions independently).
app = Client(
    "bothoster_bot",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=TOKEN,
    in_memory=True,
)

# Set once main() starts -- every sync bridge call below schedules
# coroutines onto this loop from whatever thread it's called from.
BOT_LOOP: asyncio.AbstractEventLoop | None = None

# --- Data structures ---
bot_scripts = {}
user_subscriptions = {}
user_files = {}
active_users = set()
admin_ids = {ADMIN_ID, OWNER_ID}
bot_locked = False

# --- Logging Setup ---
logging.basicConfig(level=logging.INFO,
                     format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


# =====================================================================
# SYNC/ASYNC BRIDGE
# Every one of these is safe to call from a plain (non-async) thread.
# NEVER call these from inside an `async def` handler on the bot's own
# event loop thread directly -- they will deadlock. From an async
# handler, either `await` the underlying Pyrogram call directly, or hand
# the whole synchronous function off via `await asyncio.to_thread(...)`.
# =====================================================================
def run_coro(coro_func, *args, timeout=60, **kwargs):
    """Runs coro_func(*args, **kwargs) -- which must itself be an async def --
    on BOT_LOOP and blocks the calling thread until it completes.

    IMPORTANT: takes the *function*, not an already-created coroutine object.
    Pyrofork wraps every Client/Message/CallbackQuery method (via its `sync`
    module) so that calling one from a thread with no *running* event loop
    executes it immediately, synchronously, right there on a throwaway loop,
    and returns the real result instead of a coroutine object. Our worker
    threads (spawned via asyncio.to_thread) never have a running loop, so if
    we build the coroutine object ourselves on that thread -- e.g.
    `run_coro(app.send_photo(...))` -- pyrofork has *already* executed it by
    the time run_coro sees it, on the wrong loop entirely, and handed us a
    concrete result where we expected a coroutine. Passing the function
    (`lambda: app.send_photo(...)`) instead defers that call until it's
    actually invoked *inside* BOT_LOOP (which is running), so pyrofork
    correctly treats it as async and hands back an awaitable for us.
    """
    if BOT_LOOP is None:
        raise RuntimeError("BOT_LOOP not set yet -- app hasn't started.")

    async def _runner():
        return await coro_func(*args, **kwargs)

    fut = asyncio.run_coroutine_threadsafe(_runner(), BOT_LOOP)
    return fut.result(timeout=timeout)


def _resolve_markup(reply_markup):
    if reply_markup is not None and hasattr(reply_markup, 'to_markup'):
        return reply_markup.to_markup()
    return reply_markup


def sync_reply(message, text, reply_markup=None, parse_mode=None):
    """Mimics telebot's bot.reply_to(message, text, ...)."""
    return run_coro(message.reply_text,
                     text, reply_markup=_resolve_markup(reply_markup), parse_mode=parse_mode)


def sync_send(chat_id, text, reply_markup=None, parse_mode=None):
    return run_coro(app.send_message,
                     chat_id, text, reply_markup=_resolve_markup(reply_markup), parse_mode=parse_mode)


def sync_edit_text(chat_id, message_id, text, reply_markup=None, parse_mode=None):
    return run_coro(app.edit_message_text,
                     chat_id, message_id, text, reply_markup=_resolve_markup(reply_markup), parse_mode=parse_mode)


def sync_edit_markup(chat_id, message_id, reply_markup=None):
    return run_coro(app.edit_message_reply_markup,
                     chat_id, message_id, reply_markup=_resolve_markup(reply_markup))


def sync_answer_cb(call, text=None, show_alert=False):
    try:
        return run_coro(call.answer, text or "", show_alert=show_alert)
    except Exception as e:
        logger.error(f"answer_callback_query failed: {e}")
        return None


def sync_send_photo(chat_id, photo, caption=None, parse_mode=None):
    return run_coro(app.send_photo, chat_id, photo, caption=caption, parse_mode=parse_mode)


def sync_send_video(chat_id, video, caption=None, parse_mode=None):
    return run_coro(app.send_video, chat_id, video, caption=caption, parse_mode=parse_mode)


def sync_send_document(chat_id, document, caption=None, file_name=None, parse_mode=None):
    return run_coro(app.send_document, chat_id, document, caption=caption, file_name=file_name, parse_mode=parse_mode, timeout=900)


def sync_forward(chat_id, from_chat_id, message_id):
    return run_coro(app.forward_messages, chat_id, from_chat_id, message_id)


def sync_send_chat_action(chat_id, action="typing"):
    try:
        return run_coro(app.send_chat_action, chat_id, action)
    except Exception:
        return None


def sync_delete_message(chat_id, message_id):
    return run_coro(app.delete_messages, chat_id, message_id)


def sync_get_chat(chat_id):
    return run_coro(app.get_chat, chat_id)


def sync_get_chat_photos(user_id, limit=1):
    async def _collect():
        photos = []
        async for p in app.get_chat_photos(user_id, limit=limit):
            photos.append(p)
        return photos
    return run_coro(_collect)


def sync_download_media(target, file_name=None, in_memory=False):
    # Pyrogram does os.path.split(file_name) first, so never pass file_name=None
    # (crashes with "expected str, bytes or os.PathLike object, not NoneType").
    kwargs = {}
    if file_name is not None:
        kwargs['file_name'] = file_name
    if in_memory:
        kwargs['in_memory'] = True
    return run_coro(app.download_media, target, timeout=900, **kwargs)


def sync_get_messages(chat_id, message_ids):
    return run_coro(app.get_messages, chat_id, message_ids)


# --- NEXT-STEP REPLACEMENT (telebot's register_next_step_handler) ---
NEXT_STEP = {}  # chat_id -> (func, args)


def register_next_step(message_like, func, *args):
    """message_like must have .chat.id (a Message)."""
    NEXT_STEP[message_like.chat.id] = (func, args)


def clear_step_handler_by_chat_id(chat_id):
    NEXT_STEP.pop(chat_id, None)


# --- Markup compatibility shims (telebot-style .add()/.row() builders) ---
class IKM:
    """Drop-in replacement for telebot.types.InlineKeyboardMarkup that
    builds a real pyrogram.types.InlineKeyboardMarkup via .to_markup()."""

    def __init__(self, row_width=None):
        self.rows = []

    def add(self, *buttons):
        self.rows.append(list(buttons))
        return self

    def row(self, *buttons):
        self.rows.append(list(buttons))
        return self

    def to_markup(self):
        return InlineKeyboardMarkup(inline_keyboard=self.rows) if self.rows else None


class RKM:
    """Drop-in replacement for telebot.types.ReplyKeyboardMarkup."""

    def __init__(self, resize_keyboard=True, row_width=None):
        self.resize_keyboard = resize_keyboard
        self.rows = []

    def add(self, *buttons):
        self.rows.append(list(buttons))
        return self

    def to_markup(self):
        return ReplyKeyboardMarkup(keyboard=self.rows, resize_keyboard=self.resize_keyboard)


# --- Command Button Layouts (ReplyKeyboardMarkup) ---
COMMAND_BUTTONS_LAYOUT_USER_SPEC = [
    ["📢 Updates Channel"],
    ["📤 Upload File", "📂 Check Files"],
    ["⚡ Bot Speed", "📊 Statistics"],
    ["📞 Contact Owner"]
]
ADMIN_COMMAND_BUTTONS_LAYOUT_USER_SPEC = [
    ["📢 Updates Channel"],
    ["📤 Upload File", "📂 Check Files"],
    ["⚡ Bot Speed", "📊 Statistics"],
    ["💳 Subscriptions", "📢 Broadcast"],
    ["🔒 Lock Bot", "🟢 Running All Code"],
    ["📋 Check All Files"],
    ["👑 Admin Panel", "📞 Contact Owner"]
]


class TelegramChannelLogHandler(logging.Handler):
    """Forwards every log record to a Telegram channel, batched every few
    seconds. Uses the sync bridge, so it must run in its own thread (it
    already does -- see _worker)."""

    def __init__(self, channel_id, level=logging.INFO, flush_interval=5):
        super().__init__(level)
        self.channel_id = channel_id
        self.flush_interval = flush_interval
        self._queue = queue.Queue()
        self._thread = threading.Thread(target=self._worker, daemon=True)
        self._thread.start()

    def emit(self, record):
        try:
            self._queue.put(self.format(record))
        except Exception:
            pass

    def _worker(self):
        while True:
            time.sleep(self.flush_interval)
            if BOT_LOOP is None:
                continue  # app hasn't started yet
            lines = []
            while True:
                try:
                    lines.append(self._queue.get_nowait())
                except queue.Empty:
                    break
            if not lines:
                continue
            text = "\n".join(lines)
            for i in range(0, len(text), 3800):
                chunk = text[i:i + 3800]
                try:
                    sync_send(self.channel_id, f"```\n{chunk}\n```", parse_mode=ParseMode.MARKDOWN)
                except Exception:
                    pass


logger.addHandler(TelegramChannelLogHandler(LOG_CHANNEL_ID))


# --- Database Setup ---
def init_db():
    logger.info(f"Initializing MongoDB database: {MONGO_DB_NAME}")
    try:
        user_files_col.create_index([('user_id', 1), ('file_name', 1)], unique=True)
        admins_col.update_one({'_id': OWNER_ID}, {'$setOnInsert': {'_id': OWNER_ID}}, upsert=True)
        if ADMIN_ID != OWNER_ID:
            admins_col.update_one({'_id': ADMIN_ID}, {'$setOnInsert': {'_id': ADMIN_ID}}, upsert=True)
        logger.info("Database initialized successfully.")
    except Exception as e:
        logger.error(f"❌ Database initialization error: {e}", exc_info=True)


def load_data():
    logger.info("Loading data from database...")
    try:
        for doc in subscriptions_col.find():
            try:
                user_subscriptions[doc['_id']] = {'expiry': datetime.fromisoformat(doc['expiry'])}
            except (ValueError, KeyError):
                logger.warning(f"⚠️ Invalid expiry date format for user {doc.get('_id')}: {doc.get('expiry')}. Skipping.")

        for doc in user_files_col.find():
            user_id = doc['user_id']
            if user_id not in user_files:
                user_files[user_id] = []
            user_files[user_id].append((doc['file_name'], doc['file_type']))

        active_users.update(doc['_id'] for doc in active_users_col.find())
        admin_ids.update(doc['_id'] for doc in admins_col.find())

        logger.info(f"Data loaded: {len(active_users)} users, {len(user_subscriptions)} subscriptions, {len(admin_ids)} admins.")
    except Exception as e:
        logger.error(f"❌ Error loading data: {e}", exc_info=True)


init_db()
load_data()
# --- End Database Setup ---

# --- Helper Functions ---
def get_user_folder(user_id):
    user_folder = os.path.join(UPLOAD_BOTS_DIR, str(user_id))
    os.makedirs(user_folder, exist_ok=True)
    return user_folder


def get_user_file_limit(user_id):
    if user_id == OWNER_ID: return OWNER_LIMIT
    if user_id in admin_ids: return ADMIN_LIMIT
    if user_id in user_subscriptions and user_subscriptions[user_id]['expiry'] > datetime.now():
        return SUBSCRIBED_USER_LIMIT
    return FREE_USER_LIMIT


def get_user_file_count(user_id):
    return len(user_files.get(user_id, []))


def is_bot_running(script_owner_id, file_name):
    script_key = f"{script_owner_id}_{file_name}"
    script_info = bot_scripts.get(script_key)
    if script_info and script_info.get('process'):
        try:
            proc = psutil.Process(script_info['process'].pid)
            is_running = proc.is_running() and proc.status() != psutil.STATUS_ZOMBIE
            if not is_running:
                logger.warning(f"Process {script_info['process'].pid} for {script_key} found in memory but not running/zombie. Cleaning up.")
                if 'log_file' in script_info and hasattr(script_info['log_file'], 'close') and not script_info['log_file'].closed:
                    try:
                        script_info['log_file'].close()
                    except Exception as log_e:
                        logger.error(f"Error closing log file during zombie cleanup {script_key}: {log_e}")
                if script_key in bot_scripts:
                    del bot_scripts[script_key]
            return is_running
        except psutil.NoSuchProcess:
            logger.warning(f"Process for {script_key} not found (NoSuchProcess). Cleaning up.")
            if 'log_file' in script_info and hasattr(script_info['log_file'], 'close') and not script_info['log_file'].closed:
                try:
                    script_info['log_file'].close()
                except Exception as log_e:
                    logger.error(f"Error closing log file during cleanup of non-existent process {script_key}: {log_e}")
            if script_key in bot_scripts:
                del bot_scripts[script_key]
            return False
        except Exception as e:
            logger.error(f"Error checking process status for {script_key}: {e}", exc_info=True)
            return False
    return False


def kill_process_tree(process_info):
    pid = None
    log_file_closed = False
    script_key = process_info.get('script_key', 'N/A')

    try:
        if 'log_file' in process_info and hasattr(process_info['log_file'], 'close') and not process_info['log_file'].closed:
            try:
                process_info['log_file'].close()
                log_file_closed = True
                logger.info(f"Closed log file for {script_key} (PID: {getattr(process_info.get('process'), 'pid', 'N/A')})")
            except Exception as log_e:
                logger.error(f"Error closing log file during kill for {script_key}: {log_e}")

        process = process_info.get('process')
        if process and hasattr(process, 'pid'):
            pid = process.pid
            if pid:
                try:
                    parent = psutil.Process(pid)
                    children = parent.children(recursive=True)
                    logger.info(f"Attempting to kill process tree for {script_key} (PID: {pid}, Children: {[c.pid for c in children]})")

                    for child in children:
                        try:
                            child.terminate()
                            logger.info(f"Terminated child process {child.pid} for {script_key}")
                        except psutil.NoSuchProcess:
                            logger.warning(f"Child process {child.pid} for {script_key} already gone.")
                        except Exception as e:
                            logger.error(f"Error terminating child {child.pid} for {script_key}: {e}. Trying kill...")
                            try:
                                child.kill(); logger.info(f"Killed child process {child.pid} for {script_key}")
                            except Exception as e2:
                                logger.error(f"Failed to kill child {child.pid} for {script_key}: {e2}")

                    gone, alive = psutil.wait_procs(children, timeout=1)
                    for p in alive:
                        logger.warning(f"Child process {p.pid} for {script_key} still alive. Killing.")
                        try:
                            p.kill()
                        except Exception as e:
                            logger.error(f"Failed to kill child {p.pid} for {script_key} after wait: {e}")

                    try:
                        parent.terminate()
                        logger.info(f"Terminated parent process {pid} for {script_key}")
                        try:
                            parent.wait(timeout=1)
                        except psutil.TimeoutExpired:
                            logger.warning(f"Parent process {pid} for {script_key} did not terminate. Killing.")
                            parent.kill()
                            logger.info(f"Killed parent process {pid} for {script_key}")
                    except psutil.NoSuchProcess:
                        logger.warning(f"Parent process {pid} for {script_key} already gone.")
                    except Exception as e:
                        logger.error(f"Error terminating parent {pid} for {script_key}: {e}. Trying kill...")
                        try:
                            parent.kill(); logger.info(f"Killed parent process {pid} for {script_key}")
                        except Exception as e2:
                            logger.error(f"Failed to kill parent {pid} for {script_key}: {e2}")

                except psutil.NoSuchProcess:
                    logger.warning(f"Process {pid or 'N/A'} for {script_key} not found during kill. Already terminated?")
            else:
                logger.error(f"Process PID is None for {script_key}.")
        elif log_file_closed:
            logger.warning(f"Process object missing for {script_key}, but log file closed.")
        else:
            logger.error(f"Process object missing for {script_key}, and no log file. Cannot kill.")
    except Exception as e:
        logger.error(f"❌ Unexpected error killing process tree for PID {pid or 'N/A'} ({script_key}): {e}", exc_info=True)


# --- Automatic Package Installation & Script Running ---
def get_bot_libs_dir(user_folder):
    libs_dir = os.path.join(user_folder, '.pylibs')
    os.makedirs(libs_dir, exist_ok=True)
    return libs_dir


def python_launch_argv(script_path):
    wrapper = (
        "import sys, runpy\n"
        "try:\n"
        "    sys.stdout.reconfigure(line_buffering=True)\n"
        "    sys.stderr.reconfigure(line_buffering=True)\n"
        "except Exception:\n"
        "    pass\n"
        "try:\n"
        "    import asyncio\n"
        "    asyncio.get_event_loop()\n"
        "except RuntimeError:\n"
        "    import asyncio as _a\n"
        "    _a.set_event_loop(_a.new_event_loop())\n"
        "except Exception:\n"
        "    pass\n"
        f"sys.argv = [{script_path!r}]\n"
        f"runpy.run_path({script_path!r}, run_name='__main__')\n"
    )
    return [sys.executable, '-c', wrapper]


def write_sitecustomize_patch(user_folder):
    sitecustomize_path = os.path.join(user_folder, 'sitecustomize.py')
    patch_code = (
        "# Auto-generated by the bot host -- safe to delete, will be re-created\n"
        "# on the next deploy. See write_sitecustomize_patch() in the host's source.\n"
        "import sys\n"
        "try:\n"
        "    sys.stdout.reconfigure(line_buffering=True)\n"
        "    sys.stderr.reconfigure(line_buffering=True)\n"
        "except Exception:\n"
        "    pass\n"
        "\n"
        "try:\n"
        "    import asyncio\n"
        "    asyncio.get_event_loop()\n"
        "except RuntimeError:\n"
        "    asyncio.set_event_loop(asyncio.new_event_loop())\n"
        "except Exception:\n"
        "    pass\n"
    )
    if IS_TERMUX:
        patch_code += (
            "\n"
            "try:\n"
            "    import dns.resolver\n"
            "\n"
            "    _FALLBACK_NAMESERVERS = ['8.8.8.8', '1.1.1.1']\n"
            "    _original_read_resolv_conf = dns.resolver.Resolver.read_resolv_conf\n"
            "\n"
            "    def _patched_read_resolv_conf(self, f):\n"
            "        try:\n"
            "            return _original_read_resolv_conf(self, f)\n"
            "        except (FileNotFoundError, OSError):\n"
            "            self.nameservers = _FALLBACK_NAMESERVERS\n"
            "            self.search = []\n"
            "\n"
            "    dns.resolver.Resolver.read_resolv_conf = _patched_read_resolv_conf\n"
            "\n"
            "    dns.resolver.default_resolver = dns.resolver.Resolver(configure=False)\n"
            "    dns.resolver.default_resolver.nameservers = _FALLBACK_NAMESERVERS\n"
            "except Exception:\n"
            "    pass\n"
        )
    try:
        with open(sitecustomize_path, 'w', encoding='utf-8') as f:
            f.write(patch_code)
    except Exception as e:
        logger.error(f"Failed to write sitecustomize.py patch in {user_folder}: {e}")


def cleanup_stale_sessions(user_folder, keep_file_name=None):
    try:
        for fname in os.listdir(user_folder):
            if fname.endswith('.session') or fname.endswith('.session-journal'):
                try:
                    os.remove(os.path.join(user_folder, fname))
                    logger.info(f"Removed stale session file: {fname} in {user_folder}")
                except Exception as e:
                    logger.warning(f"Could not remove stale session file {fname}: {e}")
    except FileNotFoundError:
        pass
    except Exception as e:
        logger.warning(f"cleanup_stale_sessions failed for {user_folder}: {e}")


def stop_existing_script(script_key):
    existing = bot_scripts.get(script_key)
    if existing:
        logger.warning(f"A process for {script_key} is already running -- stopping it before restart.")
        kill_process_tree(existing)
        bot_scripts.pop(script_key, None)
        time.sleep(1)


def attempt_install_pip(module_name, message, user_folder):
    package_name = TELEGRAM_MODULES.get(module_name.lower(), module_name)
    if package_name is None:
        logger.info(f"Module '{module_name}' is core. Skipping pip install.")
        return False
    try:
        sync_reply(message, f"🐍 Module `{module_name}` not found. Installing `{package_name}` (isolated for this bot)...", parse_mode=ParseMode.MARKDOWN)
        libs_dir = get_bot_libs_dir(user_folder)
        command = [sys.executable, '-m', 'pip', 'install', '--target', libs_dir, '--upgrade', '--ignore-installed', package_name]
        logger.info(f"Running install: {' '.join(command)}")
        result = subprocess.run(command, capture_output=True, text=True, check=False, encoding='utf-8', errors='ignore')
        if result.returncode == 0:
            logger.info(f"Installed {package_name}. Output:\n{result.stdout}")
            sync_reply(message, f"✅ Package `{package_name}` (for `{module_name}`) installed.", parse_mode=ParseMode.MARKDOWN)
            return True
        else:
            error_msg = f"❌ Failed to install `{package_name}` for `{module_name}`.\nLog:\n```\n{result.stderr or result.stdout}\n```"
            logger.error(error_msg)
            if len(error_msg) > 4000: error_msg = error_msg[:4000] + "\n... (Log truncated)"
            sync_reply(message, error_msg, parse_mode=ParseMode.MARKDOWN)
            return False
    except Exception as e:
        error_msg = f"❌ Error installing `{package_name}`: {str(e)}"
        logger.error(error_msg, exc_info=True)
        sync_reply(message, error_msg)
        return False


def attempt_install_npm(module_name, user_folder, message):
    try:
        sync_reply(message, f"🟠 Node package `{module_name}` not found. Installing locally...", parse_mode=ParseMode.MARKDOWN)
        command = ['npm', 'install', module_name]
        logger.info(f"Running npm install: {' '.join(command)} in {user_folder}")
        result = subprocess.run(command, capture_output=True, text=True, check=False, cwd=user_folder, encoding='utf-8', errors='ignore')
        if result.returncode == 0:
            logger.info(f"Installed {module_name}. Output:\n{result.stdout}")
            sync_reply(message, f"✅ Node package `{module_name}` installed locally.", parse_mode=ParseMode.MARKDOWN)
            return True
        else:
            error_msg = f"❌ Failed to install Node package `{module_name}`.\nLog:\n```\n{result.stderr or result.stdout}\n```"
            logger.error(error_msg)
            if len(error_msg) > 4000: error_msg = error_msg[:4000] + "\n... (Log truncated)"
            sync_reply(message, error_msg, parse_mode=ParseMode.MARKDOWN)
            return False
    except FileNotFoundError:
        error_msg = "❌ Error: 'npm' not found. Ensure Node.js/npm are installed and in PATH."
        logger.error(error_msg)
        sync_reply(message, error_msg)
        return False
    except Exception as e:
        error_msg = f"❌ Error installing Node package `{module_name}`: {str(e)}"
        logger.error(error_msg, exc_info=True)
        sync_reply(message, error_msg)
        return False


def load_user_env(user_folder):
    merged = os.environ.copy()
    merged.setdefault('PYTHONUNBUFFERED', '1')
    libs_dir = get_bot_libs_dir(user_folder)
    existing_pp = merged.get('PYTHONPATH', '')
    merged['PYTHONPATH'] = libs_dir + (os.pathsep + existing_pp if existing_pp else '')
    env_path = os.path.join(user_folder, '.env')
    if os.path.exists(env_path):
        try:
            with open(env_path, 'r', encoding='utf-8', errors='ignore') as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith('#') or '=' not in line:
                        continue
                    key, _, value = line.partition('=')
                    key = key.strip()
                    value = value.strip().strip('"').strip("'")
                    if key:
                        merged[key] = value
        except Exception as e:
            logger.error(f"Error reading .env at {env_path}: {e}", exc_info=True)
    return merged


def run_script(script_path, script_owner_id, user_folder, file_name, message_obj_for_reply, attempt=1):
    max_attempts = 10
    if attempt > max_attempts:
        sync_reply(message_obj_for_reply, f"❌ '{file_name}' still failing after auto-installing {max_attempts - 1} missing module(s). Check logs — some dependency may not be pip-installable under the same name.")
        return

    script_key = f"{script_owner_id}_{file_name}"
    # Project bots (zip/GitHub) live in their own subfolder: run, load .env and
    # install libs there. For flat single-file bots this is just the user folder.
    work_dir = os.path.dirname(os.path.abspath(script_path))
    logger.info(f"Attempt {attempt} to run Python script: {script_path} (Key: {script_key}) for user {script_owner_id}")

    try:
        if not os.path.exists(script_path):
            sync_reply(message_obj_for_reply, f"❌ Error: Script '{file_name}' not found at '{script_path}'!")
            logger.error(f"Script not found: {script_path} for user {script_owner_id}")
            if script_owner_id in user_files:
                user_files[script_owner_id] = [f for f in user_files.get(script_owner_id, []) if f[0] != file_name]
            remove_user_file_db(script_owner_id, file_name)
            return

        write_sitecustomize_patch(work_dir)

        if attempt == 1:
            check_command = python_launch_argv(script_path)
            logger.info(f"Running Python pre-check: {' '.join(check_command)}")
            check_proc = None
            try:
                check_proc = subprocess.Popen(check_command, cwd=work_dir, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding='utf-8', errors='ignore', env=load_user_env(work_dir))
                stdout, stderr = check_proc.communicate(timeout=5)
                return_code = check_proc.returncode
                logger.info(f"Python Pre-check early. RC: {return_code}. Stderr: {stderr[:200]}...")
                if return_code != 0 and stderr:
                    match_py = re.search(r"ModuleNotFoundError: No module named '(.+?)'", stderr)
                    if match_py:
                        module_name = match_py.group(1).strip().strip("'\"")
                        logger.info(f"Detected missing Python module: {module_name}")
                        if attempt_install_pip(module_name, message_obj_for_reply, work_dir):
                            logger.info(f"Install OK for {module_name}. Retrying run_script...")
                            sync_reply(message_obj_for_reply, f"🔄 Install successful. Retrying '{file_name}'...")
                            time.sleep(2)
                            threading.Thread(target=run_script, args=(script_path, script_owner_id, user_folder, file_name, message_obj_for_reply, attempt + 1)).start()
                            return
                        else:
                            sync_reply(message_obj_for_reply, f"❌ Install failed. Cannot run '{file_name}'.")
                            return
                    else:
                        error_summary = stderr[-3500:]
                        if len(stderr) > 3500:
                            error_summary = "...(truncated)...\n" + error_summary
                        sync_reply(message_obj_for_reply, f"❌ Error in script pre-check for '{file_name}':\n```\n{error_summary}\n```\nFix the script.", parse_mode=ParseMode.MARKDOWN)
                        return
            except subprocess.TimeoutExpired:
                logger.info("Python Pre-check timed out (>5s), imports likely OK. Killing check process.")
                if check_proc and check_proc.poll() is None: check_proc.kill(); check_proc.communicate()
                logger.info("Python Check process killed. Proceeding to long run.")
            except FileNotFoundError:
                logger.error(f"Python interpreter not found: {sys.executable}")
                sync_reply(message_obj_for_reply, f"❌ Error: Python interpreter '{sys.executable}' not found.")
                return
            except Exception as e:
                logger.error(f"Error in Python pre-check for {script_key}: {e}", exc_info=True)
                sync_reply(message_obj_for_reply, f"❌ Unexpected error in script pre-check for '{file_name}': {e}")
                return
            finally:
                if check_proc and check_proc.poll() is None:
                    logger.warning(f"Python Check process {check_proc.pid} still running. Killing.")
                    check_proc.kill(); check_proc.communicate()

        stop_existing_script(script_key)
        cleanup_stale_sessions(work_dir)

        logger.info(f"Starting long-running Python process for {script_key}")
        log_file_path = os.path.join(user_folder, f"{os.path.splitext(file_name)[0]}.log")
        log_file = None; process = None
        try:
            log_file = open(log_file_path, 'w', encoding='utf-8', errors='ignore')
        except Exception as e:
            logger.error(f"Failed to open log file '{log_file_path}' for {script_key}: {e}", exc_info=True)
            sync_reply(message_obj_for_reply, f"❌ Failed to open log file '{log_file_path}': {e}")
            return
        try:
            startupinfo = None; creationflags = 0
            if os.name == 'nt':
                startupinfo = subprocess.STARTUPINFO(); startupinfo.dwFlags |= subprocess.STARTF_USESHOWWINDOW
                startupinfo.wShowWindow = subprocess.SW_HIDE
            process = subprocess.Popen(
                python_launch_argv(script_path), cwd=work_dir, stdout=log_file, stderr=log_file,
                stdin=subprocess.PIPE, startupinfo=startupinfo, creationflags=creationflags,
                encoding='utf-8', errors='ignore', env=load_user_env(work_dir)
            )
            logger.info(f"Started Python process {process.pid} for {script_key}")
            bot_scripts[script_key] = {
                'process': process, 'log_file': log_file, 'file_name': file_name,
                'chat_id': message_obj_for_reply.chat.id,
                'script_owner_id': script_owner_id,
                'start_time': datetime.now(), 'user_folder': user_folder, 'type': 'py', 'script_key': script_key
            }
            sync_reply(message_obj_for_reply, f"✅ Python script '{file_name}' started! (PID: {process.pid}) (For User: {script_owner_id})")
        except FileNotFoundError:
            logger.error(f"Python interpreter {sys.executable} not found for long run {script_key}")
            sync_reply(message_obj_for_reply, f"❌ Error: Python interpreter '{sys.executable}' not found.")
            if log_file and not log_file.closed: log_file.close()
            if script_key in bot_scripts: del bot_scripts[script_key]
        except Exception as e:
            if log_file and not log_file.closed: log_file.close()
            error_msg = f"❌ Error starting Python script '{file_name}': {str(e)}"
            logger.error(error_msg, exc_info=True)
            sync_reply(message_obj_for_reply, error_msg)
            if process and process.poll() is None:
                logger.warning(f"Killing potentially started Python process {process.pid} for {script_key}")
                kill_process_tree({'process': process, 'log_file': log_file, 'script_key': script_key})
            if script_key in bot_scripts: del bot_scripts[script_key]
    except Exception as e:
        error_msg = f"❌ Unexpected error running Python script '{file_name}': {str(e)}"
        logger.error(error_msg, exc_info=True)
        sync_reply(message_obj_for_reply, error_msg)
        if script_key in bot_scripts:
            logger.warning(f"Cleaning up {script_key} due to error in run_script.")
            kill_process_tree(bot_scripts[script_key])
            del bot_scripts[script_key]


def run_js_script(script_path, script_owner_id, user_folder, file_name, message_obj_for_reply, attempt=1):
    max_attempts = 10
    if attempt > max_attempts:
        sync_reply(message_obj_for_reply, f"❌ '{file_name}' still failing after auto-installing {max_attempts - 1} missing module(s). Check logs — some dependency may not be npm-installable under the same name.")
        return

    script_key = f"{script_owner_id}_{file_name}"
    # Project bots (zip/GitHub) live in their own subfolder: run, load .env and
    # install libs there. For flat single-file bots this is just the user folder.
    work_dir = os.path.dirname(os.path.abspath(script_path))
    logger.info(f"Attempt {attempt} to run JS script: {script_path} (Key: {script_key}) for user {script_owner_id}")

    try:
        if not os.path.exists(script_path):
            sync_reply(message_obj_for_reply, f"❌ Error: Script '{file_name}' not found at '{script_path}'!")
            logger.error(f"JS Script not found: {script_path} for user {script_owner_id}")
            if script_owner_id in user_files:
                user_files[script_owner_id] = [f for f in user_files.get(script_owner_id, []) if f[0] != file_name]
            remove_user_file_db(script_owner_id, file_name)
            return

        if attempt == 1:
            check_command = ['node', script_path]
            logger.info(f"Running JS pre-check: {' '.join(check_command)}")
            check_proc = None
            try:
                check_proc = subprocess.Popen(check_command, cwd=work_dir, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding='utf-8', errors='ignore', env=load_user_env(work_dir))
                stdout, stderr = check_proc.communicate(timeout=5)
                return_code = check_proc.returncode
                logger.info(f"JS Pre-check early. RC: {return_code}. Stderr: {stderr[:200]}...")
                if return_code != 0 and stderr:
                    match_js = re.search(r"Cannot find module '(.+?)'", stderr)
                    if match_js:
                        module_name = match_js.group(1).strip().strip("'\"")
                        if not module_name.startswith('.') and not module_name.startswith('/'):
                            logger.info(f"Detected missing Node module: {module_name}")
                            if attempt_install_npm(module_name, work_dir, message_obj_for_reply):
                                logger.info(f"NPM Install OK for {module_name}. Retrying run_js_script...")
                                sync_reply(message_obj_for_reply, f"🔄 NPM Install successful. Retrying '{file_name}'...")
                                time.sleep(2)
                                threading.Thread(target=run_js_script, args=(script_path, script_owner_id, user_folder, file_name, message_obj_for_reply, attempt + 1)).start()
                                return
                            else:
                                sync_reply(message_obj_for_reply, f"❌ NPM Install failed. Cannot run '{file_name}'.")
                                return
                        else:
                            logger.info(f"Skipping npm install for relative/core: {module_name}")
                    error_summary = stderr[-3500:]
                    if len(stderr) > 3500:
                        error_summary = "...(truncated)...\n" + error_summary
                    sync_reply(message_obj_for_reply, f"❌ Error in JS script pre-check for '{file_name}':\n```\n{error_summary}\n```\nFix script or install manually.", parse_mode=ParseMode.MARKDOWN)
                    return
            except subprocess.TimeoutExpired:
                logger.info("JS Pre-check timed out (>5s), imports likely OK. Killing check process.")
                if check_proc and check_proc.poll() is None: check_proc.kill(); check_proc.communicate()
                logger.info("JS Check process killed. Proceeding to long run.")
            except FileNotFoundError:
                error_msg = "❌ Error: 'node' not found. Ensure Node.js is installed for JS files."
                logger.error(error_msg)
                sync_reply(message_obj_for_reply, error_msg)
                return
            except Exception as e:
                logger.error(f"Error in JS pre-check for {script_key}: {e}", exc_info=True)
                sync_reply(message_obj_for_reply, f"❌ Unexpected error in JS pre-check for '{file_name}': {e}")
                return
            finally:
                if check_proc and check_proc.poll() is None:
                    logger.warning(f"JS Check process {check_proc.pid} still running. Killing.")
                    check_proc.kill(); check_proc.communicate()

        stop_existing_script(script_key)
        cleanup_stale_sessions(work_dir)

        logger.info(f"Starting long-running JS process for {script_key}")
        log_file_path = os.path.join(user_folder, f"{os.path.splitext(file_name)[0]}.log")
        log_file = None; process = None
        try:
            log_file = open(log_file_path, 'w', encoding='utf-8', errors='ignore')
        except Exception as e:
            logger.error(f"Failed to open log file '{log_file_path}' for JS script {script_key}: {e}", exc_info=True)
            sync_reply(message_obj_for_reply, f"❌ Failed to open log file '{log_file_path}': {e}")
            return
        try:
            startupinfo = None; creationflags = 0
            if os.name == 'nt':
                startupinfo = subprocess.STARTUPINFO(); startupinfo.dwFlags |= subprocess.STARTF_USESHOWWINDOW
                startupinfo.wShowWindow = subprocess.SW_HIDE
            process = subprocess.Popen(
                ['node', script_path], cwd=work_dir, stdout=log_file, stderr=log_file,
                stdin=subprocess.PIPE, startupinfo=startupinfo, creationflags=creationflags,
                encoding='utf-8', errors='ignore', env=load_user_env(work_dir)
            )
            logger.info(f"Started JS process {process.pid} for {script_key}")
            bot_scripts[script_key] = {
                'process': process, 'log_file': log_file, 'file_name': file_name,
                'chat_id': message_obj_for_reply.chat.id,
                'script_owner_id': script_owner_id,
                'start_time': datetime.now(), 'user_folder': user_folder, 'type': 'js', 'script_key': script_key
            }
            sync_reply(message_obj_for_reply, f"✅ JS script '{file_name}' started! (PID: {process.pid}) (For User: {script_owner_id})")
        except FileNotFoundError:
            error_msg = "❌ Error: 'node' not found for long run. Ensure Node.js is installed."
            logger.error(error_msg)
            if log_file and not log_file.closed: log_file.close()
            sync_reply(message_obj_for_reply, error_msg)
            if script_key in bot_scripts: del bot_scripts[script_key]
        except Exception as e:
            if log_file and not log_file.closed: log_file.close()
            error_msg = f"❌ Error starting JS script '{file_name}': {str(e)}"
            logger.error(error_msg, exc_info=True)
            sync_reply(message_obj_for_reply, error_msg)
            if process and process.poll() is None:
                logger.warning(f"Killing potentially started JS process {process.pid} for {script_key}")
                kill_process_tree({'process': process, 'log_file': log_file, 'script_key': script_key})
            if script_key in bot_scripts: del bot_scripts[script_key]
    except Exception as e:
        error_msg = f"❌ Unexpected error running JS script '{file_name}': {str(e)}"
        logger.error(error_msg, exc_info=True)
        sync_reply(message_obj_for_reply, error_msg)
        if script_key in bot_scripts:
            logger.warning(f"Cleaning up {script_key} due to error in run_js_script.")
            kill_process_tree(bot_scripts[script_key])
            del bot_scripts[script_key]

# --- Map Telegram import names to actual PyPI package names ---
TELEGRAM_MODULES = {
    'telebot': 'pyTelegramBotAPI',
    'telegram': 'python-telegram-bot',
    'python_telegram_bot': 'python-telegram-bot',
    'aiogram': 'aiogram',
    'pyrogram': 'pyrogram',
    'telethon': 'telethon',
    'telethon.sync': 'telethon',
    'from telethon.sync import telegramclient': 'telethon',
    'telepot': 'telepot',
    'pytg': 'pytg',
    'tgcrypto': 'tgcrypto',
    'telegram_upload': 'telegram-upload',
    'telegram_send': 'telegram-send',
    'telegram_text': 'telegram-text',
    'mtproto': 'telegram-mtproto',
    'tl': 'telethon',
    'telegram_utils': 'telegram-utils',
    'telegram_logger': 'telegram-logger',
    'telegram_handlers': 'python-telegram-handlers',
    'telegram_redis': 'telegram-redis',
    'telegram_sqlalchemy': 'telegram-sqlalchemy',
    'telegram_payment': 'telegram-payment',
    'telegram_shop': 'telegram-shop-sdk',
    'pytest_telegram': 'pytest-telegram',
    'telegram_debug': 'telegram-debug',
    'telegram_scraper': 'telegram-scraper',
    'telegram_analytics': 'telegram-analytics',
    'telegram_nlp': 'telegram-nlp-toolkit',
    'telegram_ai': 'telegram-ai',
    'telegram_api': 'telegram-api-client',
    'telegram_web': 'telegram-web-integration',
    'telegram_games': 'telegram-games',
    'telegram_quiz': 'telegram-quiz-bot',
    'telegram_ffmpeg': 'telegram-ffmpeg',
    'telegram_media': 'telegram-media-utils',
    'telegram_2fa': 'telegram-twofa',
    'telegram_crypto': 'telegram-crypto-bot',
    'telegram_i18n': 'telegram-i18n',
    'telegram_translate': 'telegram-translate',
    'bs4': 'beautifulsoup4',
    'requests': 'requests',
    'pillow': 'Pillow',
    'cv2': 'opencv-python',
    'yaml': 'PyYAML',
    'dotenv': 'python-dotenv',
    'dateutil': 'python-dateutil',
    'pandas': 'pandas',
    'numpy': 'numpy',
    'flask': 'Flask',
    'django': 'Django',
    'sqlalchemy': 'SQLAlchemy',
    'asyncio': None,
    'json': None,
    'datetime': None,
    'os': None,
    'sys': None,
    're': None,
    'time': None,
    'math': None,
    'random': None,
    'logging': None,
    'threading': None,
    'subprocess': None,
    'zipfile': None,
    'tempfile': None,
    'shutil': None,
    'sqlite3': None,
    'psutil': 'psutil',
    'atexit': None,
    'pymongo': 'pymongo',
    'dns': 'dnspython',
    'motor': 'motor',
}
# --- End Automatic Package Installation & Script Running ---


# --- Database Operations ---
DB_LOCK = threading.Lock()


def save_user_file(user_id, file_name, file_type='py', backup_file_id=None, backup_message_id=None):
    with DB_LOCK:
        try:
            update_fields = {'user_id': user_id, 'file_name': file_name, 'file_type': file_type}
            if backup_file_id:
                update_fields['backup_file_id'] = backup_file_id
            if backup_message_id:
                # Pyrogram file_ids can go stale (FILE_REFERENCE_EXPIRED) once the
                # reference ages out -- unlike the Bot API, MTProto requires
                # re-fetching the origin message to get a fresh reference before
                # downloading. We keep the channel message_id for that purpose;
                # backup_file_id above is kept only for logging/debugging.
                update_fields['backup_message_id'] = backup_message_id
            user_files_col.update_one(
                {'user_id': user_id, 'file_name': file_name},
                {'$set': update_fields},
                upsert=True
            )
            if user_id not in user_files:
                user_files[user_id] = []
            if not any(f[0] == file_name for f in user_files[user_id]):
                user_files[user_id].append((file_name, file_type))
            logger.info(f"Saved file '{file_name}' ({file_type}) for user {user_id}" + (" [with Telegram backup]" if backup_message_id else ""))
        except PyMongoError as e:
            logger.error(f"❌ MongoDB error saving file for user {user_id}, {file_name}: {e}")
        except Exception as e:
            logger.error(f"❌ Unexpected error saving file for {user_id}, {file_name}: {e}", exc_info=True)


BACKUP_EXCLUDE_DIRS = {'.pylibs', '.venv', '__pycache__', '.git'}
BACKUP_EXCLUDE_SUFFIXES = ('.log', '.session', '.session-journal')


def backup_user_folder_zip(user_folder, file_name):
    zip_path = None
    try:
        # file_name is 'proj/main.py' for zip/GitHub projects (back up only that
        # project) or plain 'x.py' for flat uploads (back up the flat files but
        # skip project folders -- they are marked with a '.project' file).
        project = os.path.dirname(file_name)
        walk_root = os.path.join(user_folder, project) if project else user_folder
        safe_name = file_name.replace('/', '__').replace('\\', '__')
        zip_path = os.path.join(tempfile.gettempdir(), f"backup_{os.path.basename(user_folder)}_{int(time.time())}.zip")
        with zipfile.ZipFile(zip_path, 'w', zipfile.ZIP_DEFLATED) as zf:
            for root, dirs, files in os.walk(walk_root):
                dirs[:] = [d for d in dirs if d not in BACKUP_EXCLUDE_DIRS
                           and (project or not os.path.exists(os.path.join(root, d, '.project')))]
                for f in files:
                    if f.endswith(BACKUP_EXCLUDE_SUFFIXES):
                        continue
                    full_path = os.path.join(root, f)
                    zf.write(full_path, os.path.relpath(full_path, user_folder))
        size_mb = os.path.getsize(zip_path) / (1024 * 1024)
        if size_mb > 19:
            logger.warning(f"Backup zip for '{file_name}' is {size_mb:.1f}MB -- close to Telegram's ~20MB download limit, restore-on-restart may fail.")
        sent = sync_send_document(LOG_CHANNEL_ID, zip_path, file_name=f"backup_{safe_name}.zip", caption=f"🗄️ backup: {file_name}")
        # Return both: message_id is what restore actually needs (see note in
        # save_user_file) -- file_id is kept only for logging/debugging since
        # it can go stale (FILE_REFERENCE_EXPIRED) between restarts.
        return sent.document.file_id, sent.id
    except Exception as e:
        logger.error(f"Failed to back up folder '{user_folder}' for '{file_name}' to Telegram: {e}", exc_info=True)
        return None, None
    finally:
        if zip_path and os.path.exists(zip_path):
            try: os.remove(zip_path)
            except Exception: pass


def remove_user_file_db(user_id, file_name):
    with DB_LOCK:
        try:
            user_files_col.delete_one({'user_id': user_id, 'file_name': file_name})
            if user_id in user_files:
                user_files[user_id] = [f for f in user_files[user_id] if f[0] != file_name]
                if not user_files[user_id]: del user_files[user_id]
            logger.info(f"Removed file '{file_name}' for user {user_id} from DB")
        except PyMongoError as e: logger.error(f"❌ MongoDB error removing file for {user_id}, {file_name}: {e}")
        except Exception as e: logger.error(f"❌ Unexpected error removing file for {user_id}, {file_name}: {e}", exc_info=True)


def add_active_user(user_id):
    active_users.add(user_id)
    with DB_LOCK:
        try:
            active_users_col.update_one({'_id': user_id}, {'$setOnInsert': {'_id': user_id}}, upsert=True)
            logger.info(f"Added/Confirmed active user {user_id} in DB")
        except PyMongoError as e: logger.error(f"❌ MongoDB error adding active user {user_id}: {e}")
        except Exception as e: logger.error(f"❌ Unexpected error adding active user {user_id}: {e}", exc_info=True)


def save_subscription(user_id, expiry):
    with DB_LOCK:
        try:
            expiry_str = expiry.isoformat()
            subscriptions_col.update_one({'_id': user_id}, {'$set': {'expiry': expiry_str}}, upsert=True)
            user_subscriptions[user_id] = {'expiry': expiry}
            logger.info(f"Saved subscription for {user_id}, expiry {expiry_str}")
        except PyMongoError as e: logger.error(f"❌ MongoDB error saving subscription for {user_id}: {e}")
        except Exception as e: logger.error(f"❌ Unexpected error saving subscription for {user_id}: {e}", exc_info=True)


def remove_subscription_db(user_id):
    with DB_LOCK:
        try:
            subscriptions_col.delete_one({'_id': user_id})
            if user_id in user_subscriptions: del user_subscriptions[user_id]
            logger.info(f"Removed subscription for {user_id} from DB")
        except PyMongoError as e: logger.error(f"❌ MongoDB error removing subscription for {user_id}: {e}")
        except Exception as e: logger.error(f"❌ Unexpected error removing subscription for {user_id}: {e}", exc_info=True)


def add_admin_db(admin_id):
    with DB_LOCK:
        try:
            admins_col.update_one({'_id': admin_id}, {'$setOnInsert': {'_id': admin_id}}, upsert=True)
            admin_ids.add(admin_id)
            logger.info(f"Added admin {admin_id} to DB")
        except PyMongoError as e: logger.error(f"❌ MongoDB error adding admin {admin_id}: {e}")
        except Exception as e: logger.error(f"❌ Unexpected error adding admin {admin_id}: {e}", exc_info=True)


def remove_admin_db(admin_id):
    if admin_id == OWNER_ID:
        logger.warning("Attempted to remove OWNER_ID from admins.")
        return False
    with DB_LOCK:
        try:
            result = admins_col.delete_one({'_id': admin_id})
            removed = result.deleted_count > 0
            if removed:
                admin_ids.discard(admin_id)
                logger.info(f"Removed admin {admin_id} from DB")
            else:
                logger.warning(f"Admin {admin_id} not found in DB.")
                admin_ids.discard(admin_id)
            return removed
        except PyMongoError as e: logger.error(f"❌ MongoDB error removing admin {admin_id}: {e}"); return False
        except Exception as e: logger.error(f"❌ Unexpected error removing admin {admin_id}: {e}", exc_info=True); return False
# --- End Database Operations ---


# --- Menu creation (Inline and ReplyKeyboards) ---
def create_main_menu_inline(user_id):
    markup = IKM(row_width=2)
    buttons = [
        InlineKeyboardButton('📢 Updates Channel', url=_tg_link(UPDATE_CHANNEL)),
        InlineKeyboardButton('📤 Upload File', callback_data='upload'),
        InlineKeyboardButton('📂 Check Files', callback_data='check_files'),
        InlineKeyboardButton('⚡ Bot Speed', callback_data='speed'),
        InlineKeyboardButton('📞 Contact Owner', url=_tg_link(YOUR_USERNAME))
    ]

    if user_id in admin_ids:
        admin_buttons = [
            InlineKeyboardButton('💳 Subscriptions', callback_data='subscription'),
            InlineKeyboardButton('📊 Statistics', callback_data='stats'),
            InlineKeyboardButton('🔒 Lock Bot' if not bot_locked else '🔓 Unlock Bot',
                                  callback_data='lock_bot' if not bot_locked else 'unlock_bot'),
            InlineKeyboardButton('📢 Broadcast', callback_data='broadcast'),
            InlineKeyboardButton('👑 Admin Panel', callback_data='admin_panel'),
            InlineKeyboardButton('🟢 Run All User Scripts', callback_data='run_all_scripts')
        ]
        markup.add(buttons[0])
        markup.add(buttons[1], buttons[2])
        markup.add(buttons[3], admin_buttons[0])
        markup.add(admin_buttons[1], admin_buttons[3])
        markup.add(admin_buttons[2], admin_buttons[5])
        markup.add(admin_buttons[4])
        markup.add(buttons[4])
    else:
        markup.add(buttons[0])
        markup.add(buttons[1], buttons[2])
        markup.add(buttons[3])
        markup.add(InlineKeyboardButton('📊 Statistics', callback_data='stats'))
        markup.add(buttons[4])
    return markup


def create_reply_keyboard_main_menu(user_id):
    markup = RKM(resize_keyboard=True, row_width=2)
    layout_to_use = ADMIN_COMMAND_BUTTONS_LAYOUT_USER_SPEC if user_id in admin_ids else COMMAND_BUTTONS_LAYOUT_USER_SPEC
    for row_buttons_text in layout_to_use:
        markup.add(*[KeyboardButton(text) for text in row_buttons_text])
    return markup


def create_control_buttons(script_owner_id, file_name, is_running=True):
    markup = IKM(row_width=2)
    if is_running:
        markup.row(
            InlineKeyboardButton("🔴 Stop", callback_data=f'stop_{script_owner_id}_{file_name}'),
            InlineKeyboardButton("🔄 Restart", callback_data=f'restart_{script_owner_id}_{file_name}')
        )
        markup.row(
            InlineKeyboardButton("🗑️ Delete", callback_data=f'delete_{script_owner_id}_{file_name}'),
            InlineKeyboardButton("📜 Logs", callback_data=f'logs_{script_owner_id}_{file_name}')
        )
    else:
        markup.row(
            InlineKeyboardButton("🟢 Start", callback_data=f'start_{script_owner_id}_{file_name}'),
            InlineKeyboardButton("🗑️ Delete", callback_data=f'delete_{script_owner_id}_{file_name}')
        )
        markup.row(
            InlineKeyboardButton("📜 View Logs", callback_data=f'logs_{script_owner_id}_{file_name}')
        )
    markup.add(InlineKeyboardButton("🔙 Back to Files", callback_data='check_files'))
    return markup


def create_admin_panel():
    markup = IKM(row_width=2)
    markup.row(
        InlineKeyboardButton('➕ Add Admin', callback_data='add_admin'),
        InlineKeyboardButton('➖ Remove Admin', callback_data='remove_admin')
    )
    markup.row(InlineKeyboardButton('📋 List Admins', callback_data='list_admins'))
    markup.row(InlineKeyboardButton('🔙 Back to Main', callback_data='back_to_main'))
    return markup


def create_subscription_menu():
    markup = IKM(row_width=2)
    markup.row(
        InlineKeyboardButton('➕ Add Subscription', callback_data='add_subscription'),
        InlineKeyboardButton('➖ Remove Subscription', callback_data='remove_subscription')
    )
    markup.row(InlineKeyboardButton('🔍 Check Subscription', callback_data='check_subscription'))
    markup.row(InlineKeyboardButton('🔙 Back to Main', callback_data='back_to_main'))
    return markup
# --- End Menu Creation ---

# --- File Handling ---
def install_requirements_file(req_path, message, user_folder):
    try:
        sync_reply(message, "🔄 Installing Python deps from `requirements.txt` (isolated for this bot)...")
        libs_dir = get_bot_libs_dir(user_folder)
        command = [sys.executable, '-m', 'pip', 'install', '--target', libs_dir, '--upgrade', '--ignore-installed', '-r', req_path]
        result = subprocess.run(command, capture_output=True, text=True, check=True, encoding='utf-8', errors='ignore')
        logger.info(f"pip install from requirements.txt OK. Output:\n{result.stdout}")
        sync_reply(message, "✅ Python deps from `requirements.txt` installed.")
        return True
    except subprocess.CalledProcessError as e:
        error_msg = f"❌ Failed to install Python deps from `requirements.txt`.\nLog:\n```\n{e.stderr or e.stdout}\n```"
        logger.error(error_msg)
        if len(error_msg) > 4000: error_msg = error_msg[:4000] + "\n... (Log truncated)"
        sync_reply(message, error_msg, parse_mode=ParseMode.MARKDOWN)
        return False
    except Exception as e:
        error_msg = f"❌ Unexpected error installing Python deps: {e}"
        logger.error(error_msg, exc_info=True)
        sync_reply(message, error_msg)
        return False


# --- Single-file upload follow-up: optional requirements.txt + config.py + env vars ---
def _skip_markup(callback_data):
    markup = IKM()
    markup.add(InlineKeyboardButton('⏭ Skip', callback_data=callback_data))
    return markup


def prompt_upload_requirements(message, script_owner_id, user_folder, file_name, file_ext):
    msg = sync_reply(
        message,
        "📦 Ab is bot ka `requirements.txt` bhejo, ya niche Skip dabao / `/skip` type karo agar iski zaroorat nahi.",
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=_skip_markup(f'skipreq_{script_owner_id}_{file_name}')
    )
    register_next_step(msg, process_upload_requirements, script_owner_id, user_folder, file_name, file_ext)


def process_upload_requirements(message, script_owner_id, user_folder, file_name, file_ext):
    if message.document and message.document.file_name and message.document.file_name.lower() == 'requirements.txt':
        try:
            req_path = os.path.join(user_folder, 'requirements.txt')
            sync_download_media(message, file_name=req_path)
            logger.info(f"Saved requirements.txt for {script_owner_id} ({file_name}) at {req_path}")
            install_requirements_file(req_path, message, user_folder)
        except Exception as e:
            logger.error(f"Error saving/installing requirements.txt for {script_owner_id}: {e}", exc_info=True)
            sync_reply(message, f"❌ requirements.txt handle karne mein error: {e}")
    elif message.text and message.text.strip().lower() == '/skip':
        logger.info(f"User {script_owner_id} skipped requirements.txt for {file_name}")
    else:
        msg = sync_reply(
            message, "⚠️ Sirf `requirements.txt` naam ki file bhejo, ya Skip dabao / `/skip` type karo.",
            parse_mode=ParseMode.MARKDOWN, reply_markup=_skip_markup(f'skipreq_{script_owner_id}_{file_name}')
        )
        register_next_step(msg, process_upload_requirements, script_owner_id, user_folder, file_name, file_ext)
        return
    prompt_upload_config(message, script_owner_id, user_folder, file_name, file_ext)


def skip_requirements_callback(call):
    _, script_owner_id_str, file_name = call.data.split('_', 2)
    script_owner_id = int(script_owner_id_str)
    file_ext = os.path.splitext(file_name)[1].lower()
    user_folder = get_user_folder(script_owner_id)
    sync_answer_cb(call, "Skipped requirements.txt")
    try: sync_edit_markup(call.message.chat.id, call.message.id, reply_markup=None)
    except Exception: pass
    clear_step_handler_by_chat_id(call.message.chat.id)
    logger.info(f"User {script_owner_id} skipped requirements.txt (button) for {file_name}")
    prompt_upload_config(call.message, script_owner_id, user_folder, file_name, file_ext)


def prompt_upload_config(message, script_owner_id, user_folder, file_name, file_ext):
    msg = sync_reply(
        message,
        "⚙️ Ab is bot ka `config.py` bhejo, ya niche Skip dabao / `/skip` type karo agar iski zaroorat nahi.",
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=_skip_markup(f'skipcfg_{script_owner_id}_{file_name}')
    )
    register_next_step(msg, process_upload_config, script_owner_id, user_folder, file_name, file_ext)


def process_upload_config(message, script_owner_id, user_folder, file_name, file_ext):
    if message.document and message.document.file_name and message.document.file_name.lower() == 'config.py':
        try:
            config_path = os.path.join(user_folder, 'config.py')
            sync_download_media(message, file_name=config_path)
            logger.info(f"Saved config.py for {script_owner_id} ({file_name}) at {config_path}")
            sync_reply(message, "✅ `config.py` save ho gayi.", parse_mode=ParseMode.MARKDOWN)
        except Exception as e:
            logger.error(f"Error saving config.py for {script_owner_id}: {e}", exc_info=True)
            sync_reply(message, f"❌ config.py handle karne mein error: {e}")
    elif message.text and message.text.strip().lower() == '/skip':
        logger.info(f"User {script_owner_id} skipped config.py for {file_name}")
    else:
        msg = sync_reply(
            message, "⚠️ Sirf `config.py` naam ki file bhejo, ya Skip dabao / `/skip` type karo.",
            parse_mode=ParseMode.MARKDOWN, reply_markup=_skip_markup(f'skipcfg_{script_owner_id}_{file_name}')
        )
        register_next_step(msg, process_upload_config, script_owner_id, user_folder, file_name, file_ext)
        return
    prompt_upload_env(message, script_owner_id, user_folder, file_name, file_ext)


def skip_config_callback(call):
    _, script_owner_id_str, file_name = call.data.split('_', 2)
    script_owner_id = int(script_owner_id_str)
    file_ext = os.path.splitext(file_name)[1].lower()
    user_folder = get_user_folder(script_owner_id)
    sync_answer_cb(call, "Skipped config.py")
    try: sync_edit_markup(call.message.chat.id, call.message.id, reply_markup=None)
    except Exception: pass
    clear_step_handler_by_chat_id(call.message.chat.id)
    logger.info(f"User {script_owner_id} skipped config.py (button) for {file_name}")
    prompt_upload_env(call.message, script_owner_id, user_folder, file_name, file_ext)


def prompt_upload_env(message, script_owner_id, user_folder, file_name, file_ext):
    msg = sync_reply(
        message,
        "🔑 Ab agar is bot ke liye env variables set karne hain to `KEY=VALUE` (ek line mein ek) bhejo, "
        "ya niche Skip dabao / `/skip` type karo.\n\nExample:\n```\nBOT_TOKEN=123:abc\nMONGO_URI=mongodb+srv://...\n```",
        parse_mode=ParseMode.MARKDOWN,
        reply_markup=_skip_markup(f'skipenv_{script_owner_id}_{file_name}')
    )
    register_next_step(msg, process_upload_env, script_owner_id, user_folder, file_name, file_ext)


def _merge_env_file(env_path, new_lines):
    """Merge KEY=VALUE lines into .env: same key -> replaced in place,
    new key -> appended, everything else (incl. comments) kept."""
    lines = []
    if os.path.exists(env_path):
        with open(env_path, 'r', encoding='utf-8', errors='ignore') as f:
            lines = f.read().splitlines()

    def _key(l):
        s = l.strip()
        if not s or s.startswith('#') or '=' not in s:
            return None
        return s.partition('=')[0].strip() or None

    index = {}
    for i, l in enumerate(lines):
        k = _key(l)
        if k:
            index[k] = i
    for nl in new_lines:
        k = _key(nl)
        if not k:
            continue
        if k in index:
            lines[index[k]] = nl
        else:
            index[k] = len(lines)
            lines.append(nl)
    with open(env_path, 'w', encoding='utf-8') as f:
        f.write('\n'.join(lines).rstrip('\n') + '\n')


def process_upload_env(message, script_owner_id, user_folder, file_name, file_ext):
    if message.text and message.text.strip().lower() == '/skip':
        logger.info(f"User {script_owner_id} skipped env vars for {file_name}")
    elif message.text and '=' in message.text:
        try:
            lines = [l.strip() for l in message.text.strip().splitlines() if l.strip() and '=' in l]
            env_path = os.path.join(os.path.dirname(os.path.join(user_folder, file_name)), '.env')
            _merge_env_file(env_path, lines)
            logger.info(f"Saved {len(lines)} env var(s) for {script_owner_id} ({file_name}) at {env_path}")
            sync_reply(message, f"✅ {len(lines)} env variable(s) saved.")
        except Exception as e:
            logger.error(f"Error saving .env for {script_owner_id}: {e}", exc_info=True)
            sync_reply(message, f"❌ Env variables save karne mein error: {e}")
    else:
        msg = sync_reply(
            message, "⚠️ `KEY=VALUE` format mein bhejo (ek line mein ek), ya Skip dabao / `/skip` type karo.",
            parse_mode=ParseMode.MARKDOWN, reply_markup=_skip_markup(f'skipenv_{script_owner_id}_{file_name}')
        )
        register_next_step(msg, process_upload_env, script_owner_id, user_folder, file_name, file_ext)
        return
    _finish_upload_and_start(message, script_owner_id, user_folder, file_name, file_ext)


def skip_env_callback(call):
    _, script_owner_id_str, file_name = call.data.split('_', 2)
    script_owner_id = int(script_owner_id_str)
    file_ext = os.path.splitext(file_name)[1].lower()
    user_folder = get_user_folder(script_owner_id)
    sync_answer_cb(call, "Skipped env variables")
    try: sync_edit_markup(call.message.chat.id, call.message.id, reply_markup=None)
    except Exception: pass
    clear_step_handler_by_chat_id(call.message.chat.id)
    logger.info(f"User {script_owner_id} skipped env vars (button) for {file_name}")
    _finish_upload_and_start(call.message, script_owner_id, user_folder, file_name, file_ext)


def _finish_upload_and_start(message_obj_for_reply, script_owner_id, user_folder, file_name, file_ext):
    try: clear_step_handler_by_chat_id(message_obj_for_reply.chat.id)
    except Exception: pass
    script_path = os.path.join(user_folder, file_name)
    sync_reply(message_obj_for_reply, f"🚀 `{file_name}` start ho raha hai...", parse_mode=ParseMode.MARKDOWN)
    if file_ext == '.py':
        handle_py_file(script_path, script_owner_id, user_folder, file_name, message_obj_for_reply)
    elif file_ext == '.js':
        handle_js_file(script_path, script_owner_id, user_folder, file_name, message_obj_for_reply)
# --- End Single-file upload follow-up ---


MAX_ZIP_ENTRIES = 3000
MAX_ZIP_UNCOMPRESSED = 200 * 1024 * 1024  # 200 MB after extraction
MAX_DOWNLOAD_BYTES = 50 * 1024 * 1024     # GitHub zip download cap


def _get_capped(url, timeout=30, max_bytes=MAX_DOWNLOAD_BYTES):
    """GET with a hard size cap. Returns (status_code, bytes_or_None)."""
    with requests.get(url, timeout=timeout, stream=True) as r:
        if r.status_code != 200:
            return r.status_code, None
        cl = r.headers.get('Content-Length')
        if cl and cl.isdigit() and int(cl) > max_bytes:
            raise ValueError("Download too large")
        buf = io.BytesIO()
        total = 0
        for chunk in r.iter_content(65536):
            total += len(chunk)
            if total > max_bytes:
                raise ValueError("Download too large")
            buf.write(chunk)
        return 200, buf.getvalue()


def _project_slug(zip_name):
    base = os.path.splitext(os.path.basename(zip_name))[0]
    slug = re.sub(r'[^A-Za-z0-9._-]+', '_', base).strip('._-')[:24]
    return slug or 'project'


def handle_zip_file(downloaded_file_content, file_name_zip, message):
    user_id = message.from_user.id
    user_folder = get_user_folder(user_id)
    # Every zip / GitHub repo gets its OWN folder (named after the zip / repo),
    # so two projects that both have main.py, config.py, .env... don't clash.
    # Deploying the same zip/repo name again = update of that project.
    project_slug = _project_slug(file_name_zip)
    project_dir = os.path.join(user_folder, project_slug)
    if os.path.isfile(project_dir):
        project_slug += '_proj'
        project_dir = os.path.join(user_folder, project_slug)
    temp_dir = None
    try:
        temp_dir = tempfile.mkdtemp(prefix=f"user_{user_id}_zip_")
        logger.info(f"Temp dir for zip: {temp_dir}")
        zip_path = os.path.join(temp_dir, file_name_zip)
        with open(zip_path, 'wb') as new_file: new_file.write(downloaded_file_content)
        with zipfile.ZipFile(zip_path, 'r') as zip_ref:
            _members = zip_ref.infolist()
            if len(_members) > MAX_ZIP_ENTRIES:
                raise zipfile.BadZipFile(f"Zip has too many files (max {MAX_ZIP_ENTRIES}).")
            if sum(m.file_size for m in _members) > MAX_ZIP_UNCOMPRESSED:
                raise zipfile.BadZipFile(f"Zip too large when extracted (max {MAX_ZIP_UNCOMPRESSED // 1024 // 1024} MB).")
            _temp_abs = os.path.abspath(temp_dir)
            for member in _members:
                member_path = os.path.abspath(os.path.join(temp_dir, member.filename))
                if os.path.commonpath([_temp_abs, member_path]) != _temp_abs:
                    raise zipfile.BadZipFile(f"Zip has unsafe path: {member.filename}")
            zip_ref.extractall(temp_dir)
            logger.info(f"Extracted zip to {temp_dir}")
        # Drop the uploaded archive itself so it isn't moved into the project folder
        try: os.remove(zip_path)
        except OSError: pass

        while True:
            _top_level = os.listdir(temp_dir)
            if len(_top_level) == 1 and os.path.isdir(os.path.join(temp_dir, _top_level[0])):
                nested_dir = os.path.join(temp_dir, _top_level[0])
                for item_name in os.listdir(nested_dir):
                    shutil.move(os.path.join(nested_dir, item_name), os.path.join(temp_dir, item_name))
                shutil.rmtree(nested_dir)
                logger.info(f"Flattened single root folder '{_top_level[0]}' from zip")
            else:
                break

        extracted_items = os.listdir(temp_dir)
        py_files = [f for f in extracted_items if f.endswith('.py')]
        js_files = [f for f in extracted_items if f.endswith('.js')]

        if not py_files and not js_files:
            preferred_names = ('main.py', 'bot.py', 'app.py', 'index.js', 'main.js', 'bot.js', 'app.js')
            best_match = None
            for root, dirs, files in os.walk(temp_dir):
                dirs[:] = [d for d in dirs if not d.startswith('.') and d not in ('__pycache__', 'node_modules')]
                for f in files:
                    full_path = os.path.join(root, f)
                    if f in preferred_names:
                        priority = preferred_names.index(f)
                    elif f.endswith('.py') or f.endswith('.js'):
                        priority = len(preferred_names)
                    else:
                        continue
                    if best_match is None or priority < best_match[0]:
                        best_match = (priority, full_path)
            if best_match:
                entry_dir = os.path.dirname(best_match[1])
                if entry_dir != temp_dir:
                    logger.info(f"No script at zip root; promoting '{os.path.relpath(entry_dir, temp_dir)}' (found {os.path.basename(best_match[1])}) to top level")
                    for item_name in os.listdir(entry_dir):
                        dest = os.path.join(temp_dir, item_name)
                        if os.path.exists(dest):
                            if os.path.isdir(dest):
                                shutil.rmtree(dest)
                            else:
                                os.remove(dest)
                        shutil.move(os.path.join(entry_dir, item_name), dest)
                extracted_items = os.listdir(temp_dir)
                py_files = [f for f in extracted_items if f.endswith('.py')]
                js_files = [f for f in extracted_items if f.endswith('.js')]

        req_file = 'requirements.txt' if 'requirements.txt' in extracted_items else None
        pkg_json = 'package.json' if 'package.json' in extracted_items else None

        if req_file:
            req_path = os.path.join(temp_dir, req_file)
            logger.info(f"requirements.txt found, installing: {req_path}")
            sync_reply(message, f"🔄 Installing Python deps from `{req_file}` (isolated for this bot)...")
            try:
                libs_dir = get_bot_libs_dir(project_dir)
                command = [sys.executable, '-m', 'pip', 'install', '--target', libs_dir, '--upgrade', '--ignore-installed', '-r', req_path]
                result = subprocess.run(command, capture_output=True, text=True, check=True, encoding='utf-8', errors='ignore')
                logger.info(f"pip install from requirements.txt OK. Output:\n{result.stdout}")
                sync_reply(message, f"✅ Python deps from `{req_file}` installed.")
            except subprocess.CalledProcessError as e:
                error_msg = f"❌ Failed to install Python deps from `{req_file}`.\nLog:\n```\n{e.stderr or e.stdout}\n```"
                logger.error(error_msg)
                if len(error_msg) > 4000: error_msg = error_msg[:4000] + "\n... (Log truncated)"
                sync_reply(message, error_msg, parse_mode=ParseMode.MARKDOWN); return
            except Exception as e:
                error_msg = f"❌ Unexpected error installing Python deps: {e}"
                logger.error(error_msg, exc_info=True); sync_reply(message, error_msg); return

        if pkg_json:
            logger.info(f"package.json found, npm install in: {temp_dir}")
            sync_reply(message, f"🔄 Installing Node deps from `{pkg_json}`...")
            try:
                command = ['npm', 'install']
                result = subprocess.run(command, capture_output=True, text=True, check=True, cwd=temp_dir, encoding='utf-8', errors='ignore')
                logger.info(f"npm install OK. Output:\n{result.stdout}")
                sync_reply(message, f"✅ Node deps from `{pkg_json}` installed.")
            except FileNotFoundError:
                sync_reply(message, "❌ 'npm' not found. Cannot install Node deps."); return
            except subprocess.CalledProcessError as e:
                error_msg = f"❌ Failed to install Node deps from `{pkg_json}`.\nLog:\n```\n{e.stderr or e.stdout}\n```"
                logger.error(error_msg)
                if len(error_msg) > 4000: error_msg = error_msg[:4000] + "\n... (Log truncated)"
                sync_reply(message, error_msg, parse_mode=ParseMode.MARKDOWN); return
            except Exception as e:
                error_msg = f"❌ Unexpected error installing Node deps: {e}"
                logger.error(error_msg, exc_info=True); sync_reply(message, error_msg); return

        # Move extracted project into the user's persistent folder and start it.
        extracted_items = os.listdir(temp_dir)
        py_files = [f for f in extracted_items if f.endswith('.py')]
        js_files = [f for f in extracted_items if f.endswith('.js')]
        main_script_name = None
        if py_files:
            main_script_name = next((f for f in ('main.py', 'bot.py', 'app.py') if f in py_files), py_files[0])
        elif js_files:
            main_script_name = next((f for f in ('index.js', 'main.js', 'bot.js', 'app.js') if f in js_files), js_files[0])

        if not main_script_name:
            sync_reply(message, "⚠️ ZIP mein koi `.py` ya `.js` entry script nahi mila.")
            return

        # Same project deployed again -> stop its running bot(s) and replace the
        # files (but keep the user's .env and installed libs).
        _prefix = f"{user_id}_{project_slug}/"
        for _k in [k for k in list(bot_scripts.keys()) if k.startswith(_prefix)]:
            try: kill_process_tree(bot_scripts[_k])
            except Exception as _e: logger.warning(f"Could not stop old {_k}: {_e}")
            bot_scripts.pop(_k, None)
        os.makedirs(project_dir, exist_ok=True)
        for old_name in os.listdir(project_dir):
            if old_name in ('.env', '.pylibs'):
                continue
            old_path = os.path.join(project_dir, old_name)
            if os.path.isdir(old_path): shutil.rmtree(old_path, ignore_errors=True)
            else:
                try: os.remove(old_path)
                except OSError: pass
        for item_name in os.listdir(temp_dir):
            src = os.path.join(temp_dir, item_name)
            dest = os.path.join(project_dir, item_name)
            if os.path.exists(dest):
                if os.path.isdir(dest): shutil.rmtree(dest)
                else: os.remove(dest)
            shutil.move(src, dest)
        with open(os.path.join(project_dir, '.project'), 'w', encoding='utf-8') as _pf:
            _pf.write(f"project={project_slug}\nentry={main_script_name}\n")

        # Registered name = "<project>/<entry>" so it's unique per project
        # (script_key, logs, buttons, backups all use it).
        reg_name = f"{project_slug}/{main_script_name}"
        sync_reply(message, f"📁 Project folder: `{project_slug}` — entry: `{main_script_name}`", parse_mode=ParseMode.MARKDOWN)

        # Ask for optional env vars (KEY=VALUE / Skip) before backup + start.
        # Covers .zip uploads AND GitHub links (both end up in this function).
        file_ext = os.path.splitext(main_script_name)[1].lower()
        prompt_upload_env(message, user_id, user_folder, reg_name, file_ext)

    except zipfile.BadZipFile as e:
        logger.error(f"Bad zip file from {user_id}: {e}")
        sync_reply(message, f"❌ Error: Invalid/corrupted ZIP. {e}")
    except Exception as e:
        logger.error(f"❌ Error processing zip for {user_id}: {e}", exc_info=True)
        sync_reply(message, f"❌ Error processing zip: {str(e)}")
    finally:
        if temp_dir and os.path.exists(temp_dir):
            try: shutil.rmtree(temp_dir); logger.info(f"Cleaned temp dir: {temp_dir}")
            except Exception as e: logger.error(f"Failed to clean temp dir {temp_dir}: {e}", exc_info=True)


def handle_js_file(file_path, script_owner_id, user_folder, file_name, message):
    try:
        backup_file_id, backup_message_id = backup_user_folder_zip(user_folder, file_name)
        save_user_file(script_owner_id, file_name, 'js', backup_file_id=backup_file_id, backup_message_id=backup_message_id)
        threading.Thread(target=run_js_script, args=(file_path, script_owner_id, user_folder, file_name, message)).start()
    except Exception as e:
        logger.error(f"❌ Error processing JS file {file_name} for {script_owner_id}: {e}", exc_info=True)
        sync_reply(message, f"❌ Error processing JS file: {str(e)}")


def handle_py_file(file_path, script_owner_id, user_folder, file_name, message):
    try:
        backup_file_id, backup_message_id = backup_user_folder_zip(user_folder, file_name)
        save_user_file(script_owner_id, file_name, 'py', backup_file_id=backup_file_id, backup_message_id=backup_message_id)
        threading.Thread(target=run_script, args=(file_path, script_owner_id, user_folder, file_name, message)).start()
    except Exception as e:
        logger.error(f"❌ Error processing Python file {file_name} for {script_owner_id}: {e}", exc_info=True)
        sync_reply(message, f"❌ Error processing Python file: {str(e)}")
# --- End File Handling ---

# --- Logic Functions (called by commands and text handlers) ---
def _logic_send_welcome(message):
    user_id = message.from_user.id
    chat_id = message.chat.id
    user_name = message.from_user.first_name
    user_username = message.from_user.username

    logger.info(f"Welcome request from user_id: {user_id}, username: @{user_username}")

    if bot_locked and user_id not in admin_ids:
        sync_send(chat_id, "⚠️ Bot locked by admin. Try later.")
        return

    user_bio = "Could not fetch bio"; photo_file_id = None
    try:
        chat_obj = sync_get_chat(user_id)
        user_bio = getattr(chat_obj, 'bio', None) or "No bio"
    except Exception: pass
    try:
        photos = sync_get_chat_photos(user_id, limit=1)
        if photos: photo_file_id = photos[0].file_id
    except Exception: pass

    if user_id not in active_users:
        add_active_user(user_id)
        try:
            owner_notification = (f"🎉 New user!\n👤 Name: {user_name}\n✳️ User: @{user_username or 'N/A'}\n"
                                   f"🆔 ID: `{user_id}`\n📝 Bio: {user_bio}")
            sync_send(OWNER_ID, owner_notification, parse_mode=ParseMode.MARKDOWN)
            if photo_file_id: sync_send_photo(OWNER_ID, photo_file_id, caption=f"Pic of new user {user_id}")
        except Exception as e: logger.error(f"⚠️ Failed to notify owner about new user {user_id}: {e}")

    file_limit = get_user_file_limit(user_id)
    current_files = get_user_file_count(user_id)
    limit_str = str(file_limit) if file_limit != float('inf') else "Unlimited"
    expiry_info = ""
    if user_id == OWNER_ID: user_status = "👑 Owner"
    elif user_id in admin_ids: user_status = "🛡️ Admin"
    elif user_id in user_subscriptions:
        expiry_date = user_subscriptions[user_id].get('expiry')
        if expiry_date and expiry_date > datetime.now():
            user_status = "⭐ Premium"; days_left = (expiry_date - datetime.now()).days
            expiry_info = f"\n⏳ Subscription expires in: {days_left} days"
        else: user_status = "🆓 Free User (Expired Sub)"; remove_subscription_db(user_id)
    else: user_status = "🆓 Free User"

    welcome_msg_text = (f"〽️ Welcome, {user_name}!\n\n🆔 Your User ID: `{user_id}`\n"
                        f"✳️ Username: `@{user_username or 'Not set'}`\n"
                        f"🔰 Your Status: {user_status}{expiry_info}\n"
                        f"📁 Files Uploaded: {current_files} / {limit_str}\n\n"
                        f"🤖 Host & run Python (`.py`) or JS (`.js`) scripts.\n"
                        f"   Upload single scripts or `.zip` archives.\n\n"
                        f"👇 Use buttons or type commands.")
    main_reply_markup = create_reply_keyboard_main_menu(user_id)
    try:
        if photo_file_id: sync_send_photo(chat_id, photo_file_id)
        sync_send(chat_id, welcome_msg_text, reply_markup=main_reply_markup, parse_mode=ParseMode.MARKDOWN)
    except Exception as e:
        logger.error(f"Error sending welcome to {user_id}: {e}", exc_info=True)
        try: sync_send(chat_id, welcome_msg_text, reply_markup=main_reply_markup, parse_mode=ParseMode.MARKDOWN)
        except Exception as fallback_e: logger.error(f"Fallback send_message failed for {user_id}: {fallback_e}")


def _logic_updates_channel(message):
    markup = IKM()
    markup.add(InlineKeyboardButton('📢 Updates Channel', url=_tg_link(UPDATE_CHANNEL)))
    sync_reply(message, "Visit our Updates Channel:", reply_markup=markup)


def _logic_upload_file(message):
    user_id = message.from_user.id
    if bot_locked and user_id not in admin_ids:
        sync_reply(message, "⚠️ Bot locked by admin, cannot accept files.")
        return

    file_limit = get_user_file_limit(user_id)
    current_files = get_user_file_count(user_id)
    if current_files >= file_limit:
        limit_str = str(file_limit) if file_limit != float('inf') else "Unlimited"
        sync_reply(message, f"⚠️ File limit ({current_files}/{limit_str}) reached. Delete files first.")
        return
    sync_reply(message, "📤 Send your Python (`.py`), JS (`.js`), or ZIP (`.zip`) file — or just paste a public GitHub repo link (e.g. `https://github.com/owner/repo`).", parse_mode=ParseMode.MARKDOWN)


def _logic_check_files(message):
    user_id = message.from_user.id
    user_files_list = user_files.get(user_id, [])
    if not user_files_list:
        sync_reply(message, "📂 Your files:\n\n(No files uploaded yet)")
        return
    markup = IKM(row_width=1)
    for file_name, file_type in sorted(user_files_list):
        is_running = is_bot_running(user_id, file_name)
        status_icon = "🟢 Running" if is_running else "🔴 Stopped"
        btn_text = f"{file_name} ({file_type}) - {status_icon}"
        markup.add(InlineKeyboardButton(btn_text, callback_data=f'file_{user_id}_{file_name}'))
    sync_reply(message, "📂 Your files:\nClick to manage.", reply_markup=markup, parse_mode=ParseMode.MARKDOWN)


def _logic_bot_speed(message):
    user_id = message.from_user.id
    chat_id = message.chat.id
    start_time_ping = time.time()
    wait_msg = sync_reply(message, "🏃 Testing speed...")
    try:
        sync_send_chat_action(chat_id, 'typing')
        response_time = round((time.time() - start_time_ping) * 1000, 2)
        status = "🔓 Unlocked" if not bot_locked else "🔒 Locked"
        if user_id == OWNER_ID: user_level = "👑 Owner"
        elif user_id in admin_ids: user_level = "🛡️ Admin"
        elif user_id in user_subscriptions and user_subscriptions[user_id].get('expiry', datetime.min) > datetime.now(): user_level = "⭐ Premium"
        else: user_level = "🆓 Free User"
        speed_msg = (f"⚡ Bot Speed & Status:\n\n⏱️ API Response Time: {response_time} ms\n"
                     f"🚦 Bot Status: {status}\n"
                     f"👤 Your Level: {user_level}")
        sync_edit_text(chat_id, wait_msg.id, speed_msg)
    except Exception as e:
        logger.error(f"Error during speed test (cmd): {e}", exc_info=True)
        sync_edit_text(chat_id, wait_msg.id, "❌ Error during speed test.")


def _logic_contact_owner(message):
    markup = IKM()
    markup.add(InlineKeyboardButton('📞 Contact Owner', url=_tg_link(YOUR_USERNAME)))
    sync_reply(message, "Click to contact Owner:", reply_markup=markup)


# --- Admin Logic Functions ---
def _logic_subscriptions_panel(message):
    if message.from_user.id not in admin_ids:
        sync_reply(message, "⚠️ Admin permissions required.")
        return
    sync_reply(message, "💳 Subscription Management\nUse inline buttons from /start or admin command menu.", reply_markup=create_subscription_menu())


def _logic_statistics(message):
    user_id = message.from_user.id
    total_users = len(active_users)
    total_files_records = sum(len(files) for files in user_files.values())

    running_bots_count = 0
    user_running_bots = 0

    for script_key_iter, script_info_iter in list(bot_scripts.items()):
        s_owner_id, _ = script_key_iter.split('_', 1)
        if is_bot_running(int(s_owner_id), script_info_iter['file_name']):
            running_bots_count += 1
            if int(s_owner_id) == user_id:
                user_running_bots += 1

    stats_msg_base = (f"📊 Bot Statistics:\n\n"
                       f"👥 Total Users: {total_users}\n"
                       f"📂 Total File Records: {total_files_records}\n"
                       f"🟢 Total Active Bots: {running_bots_count}\n")

    if user_id in admin_ids:
        stats_msg_admin = (f"🔒 Bot Status: {'🔴 Locked' if bot_locked else '🟢 Unlocked'}\n"
                            f"🤖 Your Running Bots: {user_running_bots}")
        stats_msg = stats_msg_base + stats_msg_admin
    else:
        stats_msg = stats_msg_base + f"🤖 Your Running Bots: {user_running_bots}"

    sync_reply(message, stats_msg)


def _logic_broadcast_init(message):
    if message.from_user.id not in admin_ids:
        sync_reply(message, "⚠️ Admin permissions required.")
        return
    msg = sync_reply(message, "📢 Send message to broadcast to all active users.\n/cancel to abort.")
    register_next_step(msg, process_broadcast_message)


def _logic_toggle_lock_bot(message):
    if message.from_user.id not in admin_ids:
        sync_reply(message, "⚠️ Admin permissions required.")
        return
    global bot_locked
    bot_locked = not bot_locked
    status = "locked" if bot_locked else "unlocked"
    logger.warning(f"Bot {status} by Admin {message.from_user.id} via command/button.")
    sync_reply(message, f"🔒 Bot has been {status}.")


def _logic_admin_panel(message):
    if message.from_user.id not in admin_ids:
        sync_reply(message, "⚠️ Admin permissions required.")
        return
    sync_reply(message, "👑 Admin Panel\nManage admins. Use inline buttons from /start or admin menu.",
               reply_markup=create_admin_panel())


def _logic_run_all_scripts(message_or_call):
    from pyrogram.types import Message as PMessage, CallbackQuery as PCallbackQuery
    if isinstance(message_or_call, PMessage):
        admin_user_id = message_or_call.from_user.id
        admin_chat_id = message_or_call.chat.id
        reply_func = lambda text, **kwargs: sync_reply(message_or_call, text, **kwargs)
        admin_message_obj_for_script_runner = message_or_call
    elif isinstance(message_or_call, PCallbackQuery):
        admin_user_id = message_or_call.from_user.id
        admin_chat_id = message_or_call.message.chat.id
        sync_answer_cb(message_or_call)
        reply_func = lambda text, **kwargs: sync_send(admin_chat_id, text, **kwargs)
        admin_message_obj_for_script_runner = message_or_call.message
    else:
        logger.error("Invalid argument for _logic_run_all_scripts")
        return

    if admin_user_id not in admin_ids:
        reply_func("⚠️ Admin permissions required.")
        return

    reply_func("⏳ Starting process to run all user scripts. This may take a while...")
    logger.info(f"Admin {admin_user_id} initiated 'run all scripts' from chat {admin_chat_id}.")

    started_count = 0; attempted_users = 0; skipped_files = 0; error_files_details = []

    all_user_files_snapshot = dict(user_files)

    for target_user_id, files_for_user in all_user_files_snapshot.items():
        if not files_for_user: continue
        attempted_users += 1
        logger.info(f"Processing scripts for user {target_user_id}...")
        user_folder = get_user_folder(target_user_id)

        for file_name, file_type in files_for_user:
            if not is_bot_running(target_user_id, file_name):
                file_path = os.path.join(user_folder, file_name)
                if os.path.exists(file_path):
                    logger.info(f"Admin {admin_user_id} attempting to start '{file_name}' ({file_type}) for user {target_user_id}.")
                    try:
                        if file_type == 'py':
                            threading.Thread(target=run_script, args=(file_path, target_user_id, user_folder, file_name, admin_message_obj_for_script_runner)).start()
                            started_count += 1
                        elif file_type == 'js':
                            threading.Thread(target=run_js_script, args=(file_path, target_user_id, user_folder, file_name, admin_message_obj_for_script_runner)).start()
                            started_count += 1
                        else:
                            logger.warning(f"Unknown file type '{file_type}' for {file_name} (user {target_user_id}). Skipping.")
                            error_files_details.append(f"`{file_name}` (User {target_user_id}) - Unknown type")
                            skipped_files += 1
                        time.sleep(0.7)
                    except Exception as e:
                        logger.error(f"Error queueing start for '{file_name}' (user {target_user_id}): {e}")
                        error_files_details.append(f"`{file_name}` (User {target_user_id}) - Start error")
                        skipped_files += 1
                else:
                    logger.warning(f"File '{file_name}' for user {target_user_id} not found at '{file_path}'. Skipping.")
                    error_files_details.append(f"`{file_name}` (User {target_user_id}) - File not found")
                    skipped_files += 1

    summary_msg = (f"✅ All Users' Scripts - Processing Complete:\n\n"
                   f"▶️ Attempted to start: {started_count} scripts.\n"
                   f"👥 Users processed: {attempted_users}.\n")
    if skipped_files > 0:
        summary_msg += f"⚠️ Skipped/Error files: {skipped_files}\n"
        if error_files_details:
            summary_msg += "Details (first 5):\n" + "\n".join([f"  - {err}" for err in error_files_details[:5]])
            if len(error_files_details) > 5: summary_msg += "\n  ... and more (check logs)."

    reply_func(summary_msg, parse_mode=ParseMode.MARKDOWN)
    logger.info(f"Run all scripts finished. Admin: {admin_user_id}. Started: {started_count}. Skipped/Errors: {skipped_files}")


# =====================================================================
# HANDLERS
# =====================================================================

# --- NEXT-STEP interceptor (must run before every other handler) ---
async def _has_next_step(_, __, message):
    return message.chat.id in NEXT_STEP


@app.on_message(filters.create(_has_next_step), group=-1)
async def _next_step_dispatch(client, message):
    entry = NEXT_STEP.pop(message.chat.id, None)
    if entry:
        text = (message.text or "").strip()
        if text.startswith('/') and text.split()[0].split('@')[0].lower() not in ('/skip', '/cancel'):
            # Any other command (/start, /help, ...) abandons the pending step
            # and is handled normally by the regular handlers.
            return
        func, args = entry
        try:
            await asyncio.to_thread(func, message, *args)
        except Exception as e:
            logger.error(f"Next-step handler {getattr(func, '__name__', func)} failed: {e}", exc_info=True)
        # Consumed by the wizard -- don't let group-0 handlers see it again
        # (otherwise an uploaded config.py is also treated as a new script).
        message.stop_propagation()


# --- Command Handlers & Text Handlers for ReplyKeyboard ---
@app.on_message(filters.command(['start', 'help']))
async def command_send_welcome(client, message):
    await asyncio.to_thread(_logic_send_welcome, message)


@app.on_message(filters.command(['status']))
async def command_show_status(client, message):
    await asyncio.to_thread(_logic_statistics, message)


def _logic_check_all_files(message):
    """ADMIN ONLY. One-shot overview of every deployed file of every user,
    with running/stopped status."""
    if message.from_user.id not in admin_ids:
        sync_reply(message, "⚠️ Admin permissions required.")
        return
    snapshot = {uid: list(files) for uid, files in user_files.items() if files}
    if not snapshot:
        sync_reply(message, "📂 Koi deployed file nahi hai.")
        return

    total = running = 0
    blocks = []
    for uid in sorted(snapshot.keys()):
        lines = [f"👤 User {uid} ({len(snapshot[uid])} files)"]
        for file_name, file_type in snapshot[uid]:
            total += 1
            if is_bot_running(uid, file_name):
                running += 1
                icon = "🟢"
            else:
                icon = "🔴"
            lines.append(f"  {icon} {file_name} ({file_type})")
        blocks.append("\n".join(lines))

    header = (f"📋 All Deployed Files\n"
              f"👥 Users: {len(snapshot)} | 📁 Files: {total} | "
              f"🟢 Running: {running} | 🔴 Stopped: {total - running}\n"
              f"{'-' * 28}\n")

    # Telegram limit is 4096 chars -- split into several messages if needed
    chunks, cur = [], header
    for b in blocks:
        if len(cur) + len(b) + 2 > 3800:
            chunks.append(cur); cur = ""
        cur += b + "\n\n"
    if cur.strip():
        chunks.append(cur)
    for c in chunks:
        sync_send(message.chat.id, c)


BUTTON_TEXT_TO_LOGIC = {
    "📢 Updates Channel": _logic_updates_channel,
    "📤 Upload File": _logic_upload_file,
    "📂 Check Files": _logic_check_files,
    "⚡ Bot Speed": _logic_bot_speed,
    "📞 Contact Owner": _logic_contact_owner,
    "📊 Statistics": _logic_statistics,
    "💳 Subscriptions": _logic_subscriptions_panel,
    "📢 Broadcast": _logic_broadcast_init,
    "🔒 Lock Bot": _logic_toggle_lock_bot,
    "🟢 Running All Code": _logic_run_all_scripts,
    "📋 Check All Files": _logic_check_all_files,
    "👑 Admin Panel": _logic_admin_panel,
}


@app.on_message(filters.text & filters.create(lambda _, __, m: m.text in BUTTON_TEXT_TO_LOGIC))
async def handle_button_text(client, message):
    logic_func = BUTTON_TEXT_TO_LOGIC.get(message.text)
    if logic_func:
        await asyncio.to_thread(logic_func, message)
    else:
        logger.warning(f"Button text '{message.text}' matched but no logic func.")


@app.on_message(filters.command(['updateschannel']))
async def command_updates_channel(client, message): await asyncio.to_thread(_logic_updates_channel, message)


@app.on_message(filters.command(['uploadfile']))
async def command_upload_file(client, message): await asyncio.to_thread(_logic_upload_file, message)


@app.on_message(filters.command(['checkfiles']))
async def command_check_files(client, message): await asyncio.to_thread(_logic_check_files, message)


@app.on_message(filters.command(['botspeed']))
async def command_bot_speed(client, message): await asyncio.to_thread(_logic_bot_speed, message)


@app.on_message(filters.command(['contactowner']))
async def command_contact_owner(client, message): await asyncio.to_thread(_logic_contact_owner, message)


@app.on_message(filters.command(['subscriptions']))
async def command_subscriptions(client, message): await asyncio.to_thread(_logic_subscriptions_panel, message)


@app.on_message(filters.command(['statistics']))
async def command_statistics(client, message): await asyncio.to_thread(_logic_statistics, message)


@app.on_message(filters.command(['broadcast']))
async def command_broadcast(client, message): await asyncio.to_thread(_logic_broadcast_init, message)


@app.on_message(filters.command(['lockbot']))
async def command_lock_bot(client, message): await asyncio.to_thread(_logic_toggle_lock_bot, message)


@app.on_message(filters.command(['adminpanel']))
async def command_admin_panel(client, message): await asyncio.to_thread(_logic_admin_panel, message)


@app.on_message(filters.command(['runningallcode']))
async def command_run_all_code(client, message): await asyncio.to_thread(_logic_run_all_scripts, message)


@app.on_message(filters.command(['checkallfiles']))
async def command_check_all_files(client, message): await asyncio.to_thread(_logic_check_all_files, message)


@app.on_message(filters.command(['resetall']))
async def command_reset_all(client, message): await asyncio.to_thread(_logic_reset_all, message)


def _logic_reset_all(message):
    """OWNER ONLY. Step 1: ask for confirmation."""
    if message.from_user.id != OWNER_ID:
        sync_reply(message, "⚠️ Owner permission required.")
        return
    msg = sync_reply(
        message,
        "☢️ RESET ALL\n\nYeh sab kuch permanently delete kar dega:\n"
        "• saare running bots stop\n• saari uploaded files/folders\n"
        "• MongoDB: users, subscriptions, files, admins\n• Telegram backups (log channel)\n\n"
        "Confirm karne ke liye type karo: CONFIRM\n/cancel se abort.")
    register_next_step(msg, process_reset_all_confirm)


def process_reset_all_confirm(message):
    if message.from_user.id != OWNER_ID:
        sync_reply(message, "⚠️ Not authorized."); return
    if (message.text or "").strip() != "CONFIRM":
        sync_reply(message, "❎ Reset cancelled."); return
    sync_reply(message, "🧹 Resetting everything... please wait.")
    errors = []
    global bot_locked

    # 1) stop every running hosted script
    for key in list(bot_scripts.keys()):
        try: kill_process_tree(bot_scripts[key])
        except Exception as e: errors.append(f"stop {key}: {e}")
    bot_scripts.clear()

    with DB_LOCK:
        # 2) delete Telegram backup messages (best effort)
        try:
            ids = [d['backup_message_id'] for d in user_files_col.find({'backup_message_id': {'$exists': True, '$ne': None}})]
            for i in range(0, len(ids), 100):
                try: sync_delete_message(LOG_CHANNEL_ID, ids[i:i + 100])
                except Exception as e: errors.append(f"backup delete: {e}")
        except Exception as e:
            errors.append(f"backup lookup: {e}")

        # 3) wipe database, then re-seed owner/admin
        for col in (subscriptions_col, user_files_col, active_users_col, admins_col):
            try: col.delete_many({})
            except Exception as e: errors.append(f"db {col.name}: {e}")
        try:
            admins_col.update_one({'_id': OWNER_ID}, {'$setOnInsert': {'_id': OWNER_ID}}, upsert=True)
            if ADMIN_ID != OWNER_ID:
                admins_col.update_one({'_id': ADMIN_ID}, {'$setOnInsert': {'_id': ADMIN_ID}}, upsert=True)
        except Exception as e:
            errors.append(f"db reseed: {e}")

        # 4) clear in-memory state
        user_subscriptions.clear(); user_files.clear(); active_users.clear()
        admin_ids.clear(); admin_ids.update({ADMIN_ID, OWNER_ID})
        NEXT_STEP.clear()
        bot_locked = False

    # 5) wipe disk storage (uploads + data dir), recreate empty dirs
    for d in (UPLOAD_BOTS_DIR, IROTECH_DIR):
        try: shutil.rmtree(d, ignore_errors=True)
        except Exception as e: errors.append(f"rmtree {d}: {e}")
        os.makedirs(d, exist_ok=True)

    logger.warning(f"☢️ RESET ALL executed by owner {message.from_user.id}. Errors: {errors}")
    text = "✅ Reset complete. Saara data aur storage clean ho gaya."
    if errors:
        text += "\n\n⚠️ Kuch steps me error aaya:\n" + "\n".join(errors[:10])
    sync_send(message.chat.id, text)


@app.on_message(filters.command(['github']))
async def command_deploy_github(client, message): await asyncio.to_thread(_logic_deploy_github, message)


def _logic_deploy_github(message):
    """Deploy a public GitHub repo the same way a .zip upload works."""
    user_id = message.from_user.id
    chat_id = message.chat.id

    if bot_locked and user_id not in admin_ids:
        sync_send(chat_id, "⚠️ Bot locked by admin. Try later.")
        return

    parts = message.text.split(maxsplit=2)
    if len(parts) < 2:
        sync_reply(
            message,
            "Usage:\n`/github <repo_url> [branch]`\n\n"
            "Example:\n`/github https://github.com/Soloflixbots/Filestore`\n"
            "`/github https://github.com/Soloflixbots/Filestore main`",
            parse_mode=ParseMode.MARKDOWN,
        )
        return

    repo_url = parts[1].strip()
    forced_branch = parts[2].strip() if len(parts) > 2 else None

    m = re.search(r"github\.com/([\w.-]+)/([\w.-]+?)(?:\.git)?(?:[/?#].*)?$", repo_url)
    if not m:
        sync_reply(message, "⚠️ That doesn't look like a valid GitHub repo URL.")
        return
    owner, repo = m.group(1), m.group(2)

    status_msg = sync_reply(message, f"🔄 Fetching `{owner}/{repo}` from GitHub...", parse_mode=ParseMode.MARKDOWN)

    branches_to_try = [forced_branch] if forced_branch else []
    if not forced_branch:
        try:
            api_resp = requests.get(f"https://api.github.com/repos/{owner}/{repo}", timeout=15)
            if api_resp.status_code == 200:
                default_branch = api_resp.json().get("default_branch")
                if default_branch:
                    branches_to_try.append(default_branch)
        except Exception as e:
            logger.warning(f"GitHub API lookup failed for {owner}/{repo}: {e}")
        for fallback in ("main", "master"):
            if fallback not in branches_to_try:
                branches_to_try.append(fallback)

    zip_bytes = None
    used_branch = None
    for branch in branches_to_try:
        codeload_url = f"https://codeload.github.com/{owner}/{repo}/zip/refs/heads/{branch}"
        try:
            code, data = _get_capped(codeload_url, timeout=60)
            if code == 200 and data:
                zip_bytes = data
                used_branch = branch
                break
        except Exception as e:
            logger.warning(f"Failed to download {codeload_url}: {e}")

    if not zip_bytes:
        try:
            sync_edit_text(
                chat_id, status_msg.id,
                f"❌ Couldn't download `{owner}/{repo}` (tried branch(es): {', '.join(branches_to_try) or 'none'}).\n"
                "Check the repo is public and the URL/branch is correct.",
                parse_mode=ParseMode.MARKDOWN,
            )
        except Exception:
            pass
        return

    try:
        sync_edit_text(chat_id, status_msg.id, f"✅ Downloaded `{owner}/{repo}` ({used_branch}). Processing...", parse_mode=ParseMode.MARKDOWN)
    except Exception:
        pass

    handle_zip_file(zip_bytes, f"{repo}.zip", message)


def ping(message):
    start_ping_time = time.time()
    msg = sync_reply(message, "Pong!")
    latency = round((time.time() - start_ping_time) * 1000, 2)
    sync_edit_text(message.chat.id, msg.id, f"Pong! Latency: {latency} ms")


# --- GitHub Public Repo Link Handler (alternative to uploading a file) ---
GITHUB_REPO_RE = re.compile(r'^https?://github\.com/([\w.-]+)/([\w.-]+?)(?:\.git)?/?$')


def _download_github_repo_zip(owner, repo):
    for branch in ('main', 'master'):
        url = f"https://github.com/{owner}/{repo}/archive/refs/heads/{branch}.zip"
        try:
            code, data = _get_capped(url, timeout=20)
            if code == 200 and data:
                return data, branch
        except Exception as e:
            logger.warning(f"GitHub zip fetch failed for {owner}/{repo}@{branch}: {e}")
    return None, None


def _logic_handle_github_link(message):
    user_id = message.from_user.id
    if bot_locked and user_id not in admin_ids:
        sync_reply(message, "⚠️ Bot locked, cannot accept files.")
        return

    file_limit = get_user_file_limit(user_id)
    current_files = get_user_file_count(user_id)
    if current_files >= file_limit:
        limit_str = str(file_limit) if file_limit != float('inf') else "Unlimited"
        sync_reply(message, f"⚠️ File limit ({current_files}/{limit_str}) reached. Delete files via /checkfiles.")
        return

    m = GITHUB_REPO_RE.match(message.text.strip())
    owner, repo = m.group(1), m.group(2)
    wait_msg = sync_reply(message, f"⏳ Downloading GitHub repo `{owner}/{repo}`...", parse_mode=ParseMode.MARKDOWN)
    zip_bytes, branch = _download_github_repo_zip(owner, repo)
    if not zip_bytes:
        sync_edit_text(
            message.chat.id, wait_msg.id,
            f"❌ Could not download `{owner}/{repo}` (checked `main` and `master` branches). "
            f"Make sure it's a public repo and the link is correct.",
            parse_mode=ParseMode.MARKDOWN
        )
        return
    sync_edit_text(message.chat.id, wait_msg.id, f"✅ Downloaded `{owner}/{repo}@{branch}`. Extracting...", parse_mode=ParseMode.MARKDOWN)
    handle_zip_file(zip_bytes, f"{repo}.zip", message)


@app.on_message(filters.text & filters.create(lambda _, __, m: bool(m.text) and GITHUB_REPO_RE.match(m.text.strip()) is not None))
async def handle_github_link(client, message):
    await asyncio.to_thread(_logic_handle_github_link, message)
# --- End GitHub Link Handler ---


# --- Document (File) Handler ---
def _logic_handle_file_upload_doc(message):
    user_id = message.from_user.id
    chat_id = message.chat.id
    doc = message.document
    logger.info(f"Doc from {user_id}: {doc.file_name} ({doc.mime_type}), Size: {doc.file_size}")

    if bot_locked and user_id not in admin_ids:
        sync_reply(message, "⚠️ Bot locked, cannot accept files.")
        return

    file_limit = get_user_file_limit(user_id)
    current_files = get_user_file_count(user_id)
    if current_files >= file_limit:
        limit_str = str(file_limit) if file_limit != float('inf') else "Unlimited"
        sync_reply(message, f"⚠️ File limit ({current_files}/{limit_str}) reached. Delete files via /checkfiles.")
        return

    file_name = doc.file_name
    if not file_name: sync_reply(message, "⚠️ No file name. Ensure file has a name."); return
    file_name = os.path.basename(file_name)
    if not file_name or file_name in ('.', '..'):
        sync_reply(message, "⚠️ Invalid file name."); return
    file_ext = os.path.splitext(file_name)[1].lower()
    if file_ext not in ['.py', '.js', '.zip']:
        sync_reply(message, "⚠️ Unsupported type! Only `.py`, `.js`, `.zip` allowed.")
        return
    max_file_size = 20 * 1024 * 1024
    if doc.file_size and doc.file_size > max_file_size:
        sync_reply(message, f"⚠️ File too large (Max: {max_file_size // 1024 // 1024} MB)."); return

    try:
        try:
            sync_forward(OWNER_ID, chat_id, message.id)
            sync_send(OWNER_ID, f"⬆️ File '{file_name}' from {message.from_user.first_name} (`{user_id}`)", parse_mode=ParseMode.MARKDOWN)
        except Exception as e: logger.error(f"Failed to forward uploaded file to OWNER_ID {OWNER_ID}: {e}")

        download_wait_msg = sync_reply(message, f"⏳ Downloading `{file_name}`...")
        user_folder = get_user_folder(user_id)

        if file_ext == '.zip':
            downloaded_bytes = sync_download_media(message, in_memory=True)
            content = downloaded_bytes.getvalue() if isinstance(downloaded_bytes, io.BytesIO) else downloaded_bytes
            sync_edit_text(chat_id, download_wait_msg.id, f"✅ Downloaded `{file_name}`. Processing...")
            logger.info(f"Downloaded {file_name} for user {user_id}")
            handle_zip_file(content, file_name, message)
        else:
            file_path = os.path.join(user_folder, file_name)
            sync_download_media(message, file_name=file_path)
            sync_edit_text(chat_id, download_wait_msg.id, f"✅ Downloaded `{file_name}`. Processing...")
            logger.info(f"Saved single file to {file_path}")
            prompt_upload_requirements(message, user_id, user_folder, file_name, file_ext)
    except RPCError as e:
        logger.error(f"Telegram API Error handling file for {user_id}: {e}", exc_info=True)
        if "file is too big" in str(e).lower() or "FILE_TOO_BIG" in str(e):
            sync_reply(message, f"❌ Telegram API Error: File too large to download (~20MB limit).")
        else:
            sync_reply(message, f"❌ Telegram API Error: {str(e)}. Try later.")
    except Exception as e:
        logger.error(f"❌ General error handling file for {user_id}: {e}", exc_info=True)
        sync_reply(message, f"❌ Unexpected error: {str(e)}")


@app.on_message(filters.document)
async def handle_file_upload_doc(client, message):
    await asyncio.to_thread(_logic_handle_file_upload_doc, message)
# --- End Document Handler ---


# --- Callback Query Handlers (for Inline Buttons) ---
def _dispatch_callback(call):
    user_id = call.from_user.id
    data = call.data
    logger.info(f"Callback: User={user_id}, Data='{data}'")

    if bot_locked and user_id not in admin_ids and data not in ['back_to_main', 'speed', 'stats']:
        sync_answer_cb(call, "⚠️ Bot locked by admin.", show_alert=True)
        return
    try:
        if data == 'upload': upload_callback(call)
        elif data.startswith('skipreq_'): skip_requirements_callback(call)
        elif data.startswith('skipcfg_'): skip_config_callback(call)
        elif data.startswith('skipenv_'): skip_env_callback(call)
        elif data == 'check_files': check_files_callback(call)
        elif data.startswith('file_'): file_control_callback(call)
        elif data.startswith('start_'): start_bot_callback(call)
        elif data.startswith('stop_'): stop_bot_callback(call)
        elif data.startswith('restart_'): restart_bot_callback(call)
        elif data.startswith('delete_'): delete_bot_callback(call)
        elif data.startswith('logs_'): logs_bot_callback(call)
        elif data == 'speed': speed_callback(call)
        elif data == 'back_to_main': back_to_main_callback(call)
        elif data.startswith('confirm_broadcast_'): handle_confirm_broadcast(call)
        elif data == 'cancel_broadcast': handle_cancel_broadcast(call)
        elif data == 'subscription': admin_required_callback(call, subscription_management_callback)
        elif data == 'stats': stats_callback(call)
        elif data == 'lock_bot': admin_required_callback(call, lock_bot_callback)
        elif data == 'unlock_bot': admin_required_callback(call, unlock_bot_callback)
        elif data == 'run_all_scripts': admin_required_callback(call, run_all_scripts_callback)
        elif data == 'broadcast': admin_required_callback(call, broadcast_init_callback)
        elif data == 'admin_panel': admin_required_callback(call, admin_panel_callback)
        elif data == 'add_admin': owner_required_callback(call, add_admin_init_callback)
        elif data == 'remove_admin': owner_required_callback(call, remove_admin_init_callback)
        elif data == 'list_admins': admin_required_callback(call, list_admins_callback)
        elif data == 'add_subscription': admin_required_callback(call, add_subscription_init_callback)
        elif data == 'remove_subscription': admin_required_callback(call, remove_subscription_init_callback)
        elif data == 'check_subscription': admin_required_callback(call, check_subscription_init_callback)
        else:
            sync_answer_cb(call, "Unknown action.")
            logger.warning(f"Unhandled callback data: {data} from user {user_id}")
    except Exception as e:
        logger.error(f"Error handling callback '{data}' for {user_id}: {e}", exc_info=True)
        try: sync_answer_cb(call, "Error processing request.", show_alert=True)
        except Exception as e_ans: logger.error(f"Failed to answer callback after error: {e_ans}")


@app.on_callback_query()
async def handle_callbacks(client, call):
    await asyncio.to_thread(_dispatch_callback, call)


def admin_required_callback(call, func_to_run):
    if call.from_user.id not in admin_ids:
        sync_answer_cb(call, "⚠️ Admin permissions required.", show_alert=True)
        return
    func_to_run(call)


def owner_required_callback(call, func_to_run):
    if call.from_user.id != OWNER_ID:
        sync_answer_cb(call, "⚠️ Owner permissions required.", show_alert=True)
        return
    func_to_run(call)


def upload_callback(call):
    user_id = call.from_user.id
    file_limit = get_user_file_limit(user_id)
    current_files = get_user_file_count(user_id)
    if current_files >= file_limit:
        limit_str = str(file_limit) if file_limit != float('inf') else "Unlimited"
        sync_answer_cb(call, f"⚠️ File limit ({current_files}/{limit_str}) reached.", show_alert=True)
        return
    sync_answer_cb(call)
    sync_send(call.message.chat.id, "📤 Send your Python (`.py`), JS (`.js`), or ZIP (`.zip`) file.")


def check_files_callback(call):
    user_id = call.from_user.id
    chat_id = call.message.chat.id
    user_files_list = user_files.get(user_id, [])
    if not user_files_list:
        sync_answer_cb(call, "⚠️ No files uploaded.", show_alert=True)
        try:
            markup = IKM()
            markup.add(InlineKeyboardButton("🔙 Back to Main", callback_data='back_to_main'))
            sync_edit_text(chat_id, call.message.id, "📂 Your files:\n\n(No files uploaded)", reply_markup=markup)
        except Exception as e: logger.error(f"Error editing msg for empty file list: {e}")
        return
    sync_answer_cb(call)
    markup = IKM(row_width=1)
    for file_name, file_type in sorted(user_files_list):
        is_running = is_bot_running(user_id, file_name)
        status_icon = "🟢 Running" if is_running else "🔴 Stopped"
        btn_text = f"{file_name} ({file_type}) - {status_icon}"
        markup.add(InlineKeyboardButton(btn_text, callback_data=f'file_{user_id}_{file_name}'))
    markup.add(InlineKeyboardButton("🔙 Back to Main", callback_data='back_to_main'))
    try:
        sync_edit_text(chat_id, call.message.id, "📂 Your files:\nClick to manage.", reply_markup=markup, parse_mode=ParseMode.MARKDOWN)
    except RPCError as e:
        if "not modified" in str(e).lower(): logger.warning("Msg not modified (files).")
        else: logger.error(f"Error editing msg for file list: {e}")
    except Exception as e: logger.error(f"Unexpected error editing msg for file list: {e}", exc_info=True)


def file_control_callback(call):
    try:
        _, script_owner_id_str, file_name = call.data.split('_', 2)
        script_owner_id = int(script_owner_id_str)
        requesting_user_id = call.from_user.id

        if not (requesting_user_id == script_owner_id or requesting_user_id in admin_ids):
            logger.warning(f"User {requesting_user_id} tried to access file '{file_name}' of user {script_owner_id} without permission.")
            sync_answer_cb(call, "⚠️ You can only manage your own files.", show_alert=True)
            check_files_callback(call)
            return

        user_files_list = user_files.get(script_owner_id, [])
        if not any(f[0] == file_name for f in user_files_list):
            logger.warning(f"File '{file_name}' not found for user {script_owner_id} during control.")
            sync_answer_cb(call, "⚠️ File not found.", show_alert=True)
            check_files_callback(call)
            return

        sync_answer_cb(call)
        is_running = is_bot_running(script_owner_id, file_name)
        status_text = '🟢 Running' if is_running else '🔴 Stopped'
        file_type = next((f[1] for f in user_files_list if f[0] == file_name), '?')
        try:
            sync_edit_text(
                call.message.chat.id, call.message.id,
                f"⚙️ Controls for: `{file_name}` ({file_type}) of User `{script_owner_id}`\nStatus: {status_text}",
                reply_markup=create_control_buttons(script_owner_id, file_name, is_running),
                parse_mode=ParseMode.MARKDOWN
            )
        except RPCError as e:
            if "not modified" in str(e).lower(): logger.warning(f"Msg not modified (controls for {file_name})")
            else: raise
    except (ValueError, IndexError) as ve:
        logger.error(f"Error parsing file control callback: {ve}. Data: '{call.data}'")
        sync_answer_cb(call, "Error: Invalid action data.", show_alert=True)
    except Exception as e:
        logger.error(f"Error in file_control_callback for data '{call.data}': {e}", exc_info=True)
        sync_answer_cb(call, "An error occurred.", show_alert=True)


def start_bot_callback(call):
    try:
        _, script_owner_id_str, file_name = call.data.split('_', 2)
        script_owner_id = int(script_owner_id_str)
        requesting_user_id = call.from_user.id
        chat_id_for_reply = call.message.chat.id

        logger.info(f"Start request: Requester={requesting_user_id}, Owner={script_owner_id}, File='{file_name}'")

        if not (requesting_user_id == script_owner_id or requesting_user_id in admin_ids):
            sync_answer_cb(call, "⚠️ Permission denied to start this script.", show_alert=True); return

        user_files_list = user_files.get(script_owner_id, [])
        file_info = next((f for f in user_files_list if f[0] == file_name), None)
        if not file_info:
            sync_answer_cb(call, "⚠️ File not found.", show_alert=True); check_files_callback(call); return

        file_type = file_info[1]
        user_folder = get_user_folder(script_owner_id)
        file_path = os.path.join(user_folder, file_name)

        if not os.path.exists(file_path):
            sync_answer_cb(call, f"⚠️ Error: File `{file_name}` missing! Re-upload.", show_alert=True)
            remove_user_file_db(script_owner_id, file_name); check_files_callback(call); return

        if is_bot_running(script_owner_id, file_name):
            sync_answer_cb(call, f"⚠️ Script '{file_name}' already running.", show_alert=True)
            try: sync_edit_markup(chat_id_for_reply, call.message.id, reply_markup=create_control_buttons(script_owner_id, file_name, True))
            except Exception as e: logger.error(f"Error updating buttons (already running): {e}")
            return

        sync_answer_cb(call, f"⏳ Attempting to start {file_name} for user {script_owner_id}...")

        if file_type == 'py':
            threading.Thread(target=run_script, args=(file_path, script_owner_id, user_folder, file_name, call.message)).start()
        elif file_type == 'js':
            threading.Thread(target=run_js_script, args=(file_path, script_owner_id, user_folder, file_name, call.message)).start()
        else:
            sync_send(chat_id_for_reply, f"❌ Error: Unknown file type '{file_type}' for '{file_name}'."); return

        time.sleep(1.5)
        is_now_running = is_bot_running(script_owner_id, file_name)
        status_text = '🟢 Running' if is_now_running else '🟡 Starting (or failed, check logs/replies)'
        try:
            sync_edit_text(
                chat_id_for_reply, call.message.id,
                f"⚙️ Controls for: `{file_name}` ({file_type}) of User `{script_owner_id}`\nStatus: {status_text}",
                reply_markup=create_control_buttons(script_owner_id, file_name, is_now_running), parse_mode=ParseMode.MARKDOWN
            )
        except RPCError as e:
            if "not modified" in str(e).lower(): logger.warning(f"Msg not modified after starting {file_name}")
            else: raise
    except (ValueError, IndexError) as e:
        logger.error(f"Error parsing start callback '{call.data}': {e}")
        sync_answer_cb(call, "Error: Invalid start command.", show_alert=True)
    except Exception as e:
        logger.error(f"Error in start_bot_callback for '{call.data}': {e}", exc_info=True)
        sync_answer_cb(call, "Error starting script.", show_alert=True)
        try:
            _, script_owner_id_err_str, file_name_err = call.data.split('_', 2)
            script_owner_id_err = int(script_owner_id_err_str)
            sync_edit_markup(call.message.chat.id, call.message.id, reply_markup=create_control_buttons(script_owner_id_err, file_name_err, False))
        except Exception as e_btn: logger.error(f"Failed to update buttons after start error: {e_btn}")


def stop_bot_callback(call):
    try:
        _, script_owner_id_str, file_name = call.data.split('_', 2)
        script_owner_id = int(script_owner_id_str)
        requesting_user_id = call.from_user.id
        chat_id_for_reply = call.message.chat.id

        logger.info(f"Stop request: Requester={requesting_user_id}, Owner={script_owner_id}, File='{file_name}'")
        if not (requesting_user_id == script_owner_id or requesting_user_id in admin_ids):
            sync_answer_cb(call, "⚠️ Permission denied.", show_alert=True); return

        user_files_list = user_files.get(script_owner_id, [])
        file_info = next((f for f in user_files_list if f[0] == file_name), None)
        if not file_info:
            sync_answer_cb(call, "⚠️ File not found.", show_alert=True); check_files_callback(call); return

        file_type = file_info[1]
        script_key = f"{script_owner_id}_{file_name}"

        if not is_bot_running(script_owner_id, file_name):
            sync_answer_cb(call, f"⚠️ Script '{file_name}' already stopped.", show_alert=True)
            try:
                sync_edit_text(
                    chat_id_for_reply, call.message.id,
                    f"⚙️ Controls for: `{file_name}` ({file_type}) of User `{script_owner_id}`\nStatus: 🔴 Stopped",
                    reply_markup=create_control_buttons(script_owner_id, file_name, False), parse_mode=ParseMode.MARKDOWN)
            except Exception as e: logger.error(f"Error updating buttons (already stopped): {e}")
            return

        sync_answer_cb(call, f"⏳ Stopping {file_name} for user {script_owner_id}...")
        process_info = bot_scripts.get(script_key)
        if process_info:
            kill_process_tree(process_info)
            if script_key in bot_scripts: del bot_scripts[script_key]; logger.info(f"Removed {script_key} from running after stop.")
        else: logger.warning(f"Script {script_key} running by psutil but not in bot_scripts dict.")

        try:
            sync_edit_text(
                chat_id_for_reply, call.message.id,
                f"⚙️ Controls for: `{file_name}` ({file_type}) of User `{script_owner_id}`\nStatus: 🔴 Stopped",
                reply_markup=create_control_buttons(script_owner_id, file_name, False), parse_mode=ParseMode.MARKDOWN
            )
        except RPCError as e:
            if "not modified" in str(e).lower(): logger.warning(f"Msg not modified after stopping {file_name}")
            else: raise
    except (ValueError, IndexError) as e:
        logger.error(f"Error parsing stop callback '{call.data}': {e}")
        sync_answer_cb(call, "Error: Invalid stop command.", show_alert=True)
    except Exception as e:
        logger.error(f"Error in stop_bot_callback for '{call.data}': {e}", exc_info=True)
        sync_answer_cb(call, "Error stopping script.", show_alert=True)


def restart_bot_callback(call):
    try:
        _, script_owner_id_str, file_name = call.data.split('_', 2)
        script_owner_id = int(script_owner_id_str)
        requesting_user_id = call.from_user.id
        chat_id_for_reply = call.message.chat.id

        logger.info(f"Restart: Requester={requesting_user_id}, Owner={script_owner_id}, File='{file_name}'")
        if not (requesting_user_id == script_owner_id or requesting_user_id in admin_ids):
            sync_answer_cb(call, "⚠️ Permission denied.", show_alert=True); return

        user_files_list = user_files.get(script_owner_id, [])
        file_info = next((f for f in user_files_list if f[0] == file_name), None)
        if not file_info:
            sync_answer_cb(call, "⚠️ File not found.", show_alert=True); check_files_callback(call); return

        file_type = file_info[1]; user_folder = get_user_folder(script_owner_id)
        file_path = os.path.join(user_folder, file_name); script_key = f"{script_owner_id}_{file_name}"

        if not os.path.exists(file_path):
            sync_answer_cb(call, f"⚠️ Error: File `{file_name}` missing! Re-upload.", show_alert=True)
            remove_user_file_db(script_owner_id, file_name)
            if script_key in bot_scripts: del bot_scripts[script_key]
            check_files_callback(call); return

        sync_answer_cb(call, f"⏳ Restarting {file_name} for user {script_owner_id}...")
        if is_bot_running(script_owner_id, file_name):
            logger.info(f"Restart: Stopping existing {script_key}...")
            process_info = bot_scripts.get(script_key)
            if process_info: kill_process_tree(process_info)
            if script_key in bot_scripts: del bot_scripts[script_key]
            time.sleep(1.5)

        logger.info(f"Restart: Starting script {script_key}...")
        if file_type == 'py':
            threading.Thread(target=run_script, args=(file_path, script_owner_id, user_folder, file_name, call.message)).start()
        elif file_type == 'js':
            threading.Thread(target=run_js_script, args=(file_path, script_owner_id, user_folder, file_name, call.message)).start()
        else:
            sync_send(chat_id_for_reply, f"❌ Unknown type '{file_type}' for '{file_name}'."); return

        time.sleep(1.5)
        is_now_running = is_bot_running(script_owner_id, file_name)
        status_text = '🟢 Running' if is_now_running else '🟡 Starting (or failed)'
        try:
            sync_edit_text(
                chat_id_for_reply, call.message.id,
                f"⚙️ Controls for: `{file_name}` ({file_type}) of User `{script_owner_id}`\nStatus: {status_text}",
                reply_markup=create_control_buttons(script_owner_id, file_name, is_now_running), parse_mode=ParseMode.MARKDOWN
            )
        except RPCError as e:
            if "not modified" in str(e).lower(): logger.warning(f"Msg not modified (restart {file_name})")
            else: raise
    except (ValueError, IndexError) as e:
        logger.error(f"Error parsing restart callback '{call.data}': {e}")
        sync_answer_cb(call, "Error: Invalid restart command.", show_alert=True)
    except Exception as e:
        logger.error(f"Error in restart_bot_callback for '{call.data}': {e}", exc_info=True)
        sync_answer_cb(call, "Error restarting.", show_alert=True)
        try:
            _, script_owner_id_err_str, file_name_err = call.data.split('_', 2)
            script_owner_id_err = int(script_owner_id_err_str)
            sync_edit_markup(call.message.chat.id, call.message.id, reply_markup=create_control_buttons(script_owner_id_err, file_name_err, False))
        except Exception as e_btn: logger.error(f"Failed to update buttons after restart error: {e_btn}")


def delete_bot_callback(call):
    try:
        _, script_owner_id_str, file_name = call.data.split('_', 2)
        script_owner_id = int(script_owner_id_str)
        requesting_user_id = call.from_user.id
        chat_id_for_reply = call.message.chat.id

        logger.info(f"Delete: Requester={requesting_user_id}, Owner={script_owner_id}, File='{file_name}'")
        if not (requesting_user_id == script_owner_id or requesting_user_id in admin_ids):
            sync_answer_cb(call, "⚠️ Permission denied.", show_alert=True); return

        user_files_list = user_files.get(script_owner_id, [])
        if not any(f[0] == file_name for f in user_files_list):
            sync_answer_cb(call, "⚠️ File not found.", show_alert=True); check_files_callback(call); return

        sync_answer_cb(call, f"🗑️ Deleting {file_name} for user {script_owner_id}...")
        script_key = f"{script_owner_id}_{file_name}"
        if is_bot_running(script_owner_id, file_name):
            logger.info(f"Delete: Stopping {script_key}...")
            process_info = bot_scripts.get(script_key)
            if process_info: kill_process_tree(process_info)
            if script_key in bot_scripts: del bot_scripts[script_key]
            time.sleep(0.5)

        user_folder = get_user_folder(script_owner_id)
        file_path = os.path.join(user_folder, file_name)
        log_path = os.path.join(user_folder, f"{os.path.splitext(file_name)[0]}.log")
        deleted_disk = []
        if os.path.exists(file_path):
            try: os.remove(file_path); deleted_disk.append(file_name); logger.info(f"Deleted file: {file_path}")
            except OSError as e: logger.error(f"Error deleting {file_path}: {e}")
        if os.path.exists(log_path):
            try: os.remove(log_path); deleted_disk.append(os.path.basename(log_path)); logger.info(f"Deleted log: {log_path}")
            except OSError as e: logger.error(f"Error deleting log {log_path}: {e}")
        # zip/GitHub projects live in their own folder (marked by '.project')
        _proj = os.path.dirname(file_name)
        if _proj:
            _root_abs = os.path.abspath(user_folder)
            _proj_dir = os.path.abspath(os.path.join(user_folder, _proj))
            if (_proj_dir != _root_abs and os.path.commonpath([_root_abs, _proj_dir]) == _root_abs
                    and os.path.exists(os.path.join(_proj_dir, '.project'))):
                shutil.rmtree(_proj_dir, ignore_errors=True)
                deleted_disk.append(_proj + '/')
                logger.info(f"Deleted project folder: {_proj_dir}")

        remove_user_file_db(script_owner_id, file_name)
        deleted_str = ", ".join(f"`{f}`" for f in deleted_disk) if deleted_disk else "associated files"
        try:
            sync_edit_text(
                chat_id_for_reply, call.message.id,
                f"🗑️ Record `{file_name}` (User `{script_owner_id}`) and {deleted_str} deleted!",
                reply_markup=None, parse_mode=ParseMode.MARKDOWN
            )
        except Exception as e:
            logger.error(f"Error editing msg after delete: {e}")
            sync_send(chat_id_for_reply, f"🗑️ Record `{file_name}` deleted.", parse_mode=ParseMode.MARKDOWN)
    except (ValueError, IndexError) as e:
        logger.error(f"Error parsing delete callback '{call.data}': {e}")
        sync_answer_cb(call, "Error: Invalid delete command.", show_alert=True)
    except Exception as e:
        logger.error(f"Error in delete_bot_callback for '{call.data}': {e}", exc_info=True)
        sync_answer_cb(call, "Error deleting.", show_alert=True)


def logs_bot_callback(call):
    try:
        _, script_owner_id_str, file_name = call.data.split('_', 2)
        script_owner_id = int(script_owner_id_str)
        requesting_user_id = call.from_user.id
        chat_id_for_reply = call.message.chat.id

        logger.info(f"Logs: Requester={requesting_user_id}, Owner={script_owner_id}, File='{file_name}'")
        if not (requesting_user_id == script_owner_id or requesting_user_id in admin_ids):
            sync_answer_cb(call, "⚠️ Permission denied.", show_alert=True); return

        user_files_list = user_files.get(script_owner_id, [])
        if not any(f[0] == file_name for f in user_files_list):
            sync_answer_cb(call, "⚠️ File not found.", show_alert=True); check_files_callback(call); return

        user_folder = get_user_folder(script_owner_id)
        log_path = os.path.join(user_folder, f"{os.path.splitext(file_name)[0]}.log")
        if not os.path.exists(log_path):
            sync_answer_cb(call, f"⚠️ No logs for '{file_name}'.", show_alert=True); return

        sync_answer_cb(call)
        try:
            log_content = ""; file_size = os.path.getsize(log_path)
            max_log_kb = 100; max_tg_msg = 4096
            if file_size == 0: log_content = "(Log empty)"
            elif file_size > max_log_kb * 1024:
                with open(log_path, 'rb') as f: f.seek(-max_log_kb * 1024, os.SEEK_END); log_bytes = f.read()
                log_content = log_bytes.decode('utf-8', errors='ignore')
                log_content = f"(Last {max_log_kb} KB)\n...\n" + log_content
            else:
                with open(log_path, 'r', encoding='utf-8', errors='ignore') as f: log_content = f.read()

            if len(log_content) > max_tg_msg:
                log_content = log_content[-max_tg_msg:]
                first_nl = log_content.find('\n')
                if first_nl != -1: log_content = "...\n" + log_content[first_nl + 1:]
                else: log_content = "...\n" + log_content
            if not log_content.strip(): log_content = "(No visible content)"

            sync_send(chat_id_for_reply, f"📜 Logs for `{file_name}` (User `{script_owner_id}`):\n```\n{log_content}\n```", parse_mode=ParseMode.MARKDOWN)
        except Exception as e:
            logger.error(f"Error reading/sending log {log_path}: {e}", exc_info=True)
            sync_send(chat_id_for_reply, f"❌ Error reading log for `{file_name}`.")
    except (ValueError, IndexError) as e:
        logger.error(f"Error parsing logs callback '{call.data}': {e}")
        sync_answer_cb(call, "Error: Invalid logs command.", show_alert=True)
    except Exception as e:
        logger.error(f"Error in logs_bot_callback for '{call.data}': {e}", exc_info=True)
        sync_answer_cb(call, "Error fetching logs.", show_alert=True)


def speed_callback(call):
    user_id = call.from_user.id
    chat_id = call.message.chat.id
    start_cb_ping_time = time.time()
    try:
        sync_edit_text(chat_id, call.message.id, "🏃 Testing speed...")
        sync_send_chat_action(chat_id, 'typing')
        response_time = round((time.time() - start_cb_ping_time) * 1000, 2)
        status = "🔓 Unlocked" if not bot_locked else "🔒 Locked"
        if user_id == OWNER_ID: user_level = "👑 Owner"
        elif user_id in admin_ids: user_level = "🛡️ Admin"
        elif user_id in user_subscriptions and user_subscriptions[user_id].get('expiry', datetime.min) > datetime.now(): user_level = "⭐ Premium"
        else: user_level = "🆓 Free User"
        speed_msg = (f"⚡ Bot Speed & Status:\n\n⏱️ API Response Time: {response_time} ms\n"
                     f"🚦 Bot Status: {status}\n"
                     f"👤 Your Level: {user_level}")
        sync_answer_cb(call)
        sync_edit_text(chat_id, call.message.id, speed_msg, reply_markup=create_main_menu_inline(user_id))
    except Exception as e:
        logger.error(f"Error during speed test (cb): {e}", exc_info=True)
        sync_answer_cb(call, "Error in speed test.", show_alert=True)
        try: sync_edit_text(chat_id, call.message.id, "〽️ Main Menu", reply_markup=create_main_menu_inline(user_id))
        except Exception: pass


def back_to_main_callback(call):
    user_id = call.from_user.id
    chat_id = call.message.chat.id
    file_limit = get_user_file_limit(user_id)
    current_files = get_user_file_count(user_id)
    limit_str = str(file_limit) if file_limit != float('inf') else "Unlimited"
    expiry_info = ""
    if user_id == OWNER_ID: user_status = "👑 Owner"
    elif user_id in admin_ids: user_status = "🛡️ Admin"
    elif user_id in user_subscriptions:
        expiry_date = user_subscriptions[user_id].get('expiry')
        if expiry_date and expiry_date > datetime.now():
            user_status = "⭐ Premium"; days_left = (expiry_date - datetime.now()).days
            expiry_info = f"\n⏳ Subscription expires in: {days_left} days"
        else: user_status = "🆓 Free User (Expired Sub)"
    else: user_status = "🆓 Free User"
    main_menu_text = (f"〽️ Welcome back, {call.from_user.first_name}!\n\n🆔 ID: `{user_id}`\n"
                      f"🔰 Status: {user_status}{expiry_info}\n📁 Files: {current_files} / {limit_str}\n\n"
                      f"👇 Use buttons or type commands.")
    try:
        sync_answer_cb(call)
        sync_edit_text(chat_id, call.message.id, main_menu_text,
                        reply_markup=create_main_menu_inline(user_id), parse_mode=ParseMode.MARKDOWN)
    except RPCError as e:
        if "not modified" in str(e).lower(): logger.warning("Msg not modified (back_to_main).")
        else: logger.error(f"API error on back_to_main: {e}")
    except Exception as e: logger.error(f"Error handling back_to_main: {e}", exc_info=True)


# --- Admin Callback Implementations (for Inline Buttons) ---
def subscription_management_callback(call):
    sync_answer_cb(call)
    try:
        sync_edit_text(call.message.chat.id, call.message.id, "💳 Subscription Management\nSelect action:",
                        reply_markup=create_subscription_menu())
    except Exception as e: logger.error(f"Error showing sub menu: {e}")


def stats_callback(call):
    sync_answer_cb(call)
    _logic_statistics(call.message)
    try:
        sync_edit_markup(call.message.chat.id, call.message.id,
                          reply_markup=create_main_menu_inline(call.from_user.id))
    except Exception as e:
        logger.error(f"Error updating menu after stats_callback: {e}")


def lock_bot_callback(call):
    global bot_locked; bot_locked = True
    logger.warning(f"Bot locked by Admin {call.from_user.id}")
    sync_answer_cb(call, "🔒 Bot locked.")
    try: sync_edit_markup(call.message.chat.id, call.message.id, reply_markup=create_main_menu_inline(call.from_user.id))
    except Exception as e: logger.error(f"Error updating menu (lock): {e}")


def unlock_bot_callback(call):
    global bot_locked; bot_locked = False
    logger.warning(f"Bot unlocked by Admin {call.from_user.id}")
    sync_answer_cb(call, "🔓 Bot unlocked.")
    try: sync_edit_markup(call.message.chat.id, call.message.id, reply_markup=create_main_menu_inline(call.from_user.id))
    except Exception as e: logger.error(f"Error updating menu (unlock): {e}")


def run_all_scripts_callback(call):
    _logic_run_all_scripts(call)


def broadcast_init_callback(call):
    sync_answer_cb(call)
    msg = sync_send(call.message.chat.id, "📢 Send message to broadcast.\n/cancel to abort.")
    register_next_step(msg, process_broadcast_message)


def process_broadcast_message(message):
    user_id = message.from_user.id
    if user_id not in admin_ids: sync_reply(message, "⚠️ Not authorized."); return
    if message.text and message.text.lower() == '/cancel': sync_reply(message, "Broadcast cancelled."); return

    broadcast_content = message.text
    if not broadcast_content and not (message.photo or message.video or message.document or message.sticker or message.voice or message.audio):
        sync_reply(message, "⚠️ Cannot broadcast empty message. Send text or media, or /cancel.")
        msg = sync_send(message.chat.id, "📢 Send broadcast message or /cancel.")
        register_next_step(msg, process_broadcast_message)
        return

    target_count = len(active_users)
    markup = IKM()
    markup.row(InlineKeyboardButton("✅ Confirm & Send", callback_data=f"confirm_broadcast_{message.id}"),
               InlineKeyboardButton("❌ Cancel", callback_data="cancel_broadcast"))

    preview_text = broadcast_content[:1000].strip() if broadcast_content else "(Media message)"
    sync_reply(message, f"⚠️ Confirm Broadcast:\n\n```\n{preview_text}\n```\n"
                         f"To **{target_count}** users. Sure?", reply_markup=markup, parse_mode=ParseMode.MARKDOWN)


def handle_confirm_broadcast(call):
    user_id = call.from_user.id
    chat_id = call.message.chat.id
    if user_id not in admin_ids: sync_answer_cb(call, "⚠️ Admin only.", show_alert=True); return
    try:
        original_message = call.message.reply_to_message
        if not original_message: raise ValueError("Could not retrieve original message.")

        broadcast_text = None
        broadcast_photo_id = None
        broadcast_video_id = None

        if original_message.text:
            broadcast_text = original_message.text
        elif original_message.photo:
            broadcast_photo_id = original_message.photo.file_id
        elif original_message.video:
            broadcast_video_id = original_message.video.file_id
        else:
            raise ValueError("Message has no text or supported media for broadcast.")

        sync_answer_cb(call, "🚀 Starting broadcast...")
        sync_edit_text(chat_id, call.message.id, f"📢 Broadcasting to {len(active_users)} users...", reply_markup=None)
        thread = threading.Thread(target=execute_broadcast, args=(
            broadcast_text, broadcast_photo_id, broadcast_video_id,
            original_message.caption if (broadcast_photo_id or broadcast_video_id) else None,
            chat_id))
        thread.start()
    except ValueError as ve:
        logger.error(f"Error retrieving msg for broadcast confirm: {ve}")
        sync_edit_text(chat_id, call.message.id, f"❌ Error starting broadcast: {ve}", reply_markup=None)
    except Exception as e:
        logger.error(f"Error in handle_confirm_broadcast: {e}", exc_info=True)
        sync_edit_text(chat_id, call.message.id, "❌ Unexpected error during broadcast confirm.", reply_markup=None)


def handle_cancel_broadcast(call):
    sync_answer_cb(call, "Broadcast cancelled.")
    sync_delete_message(call.message.chat.id, call.message.id)
    if call.message.reply_to_message:
        try: sync_delete_message(call.message.chat.id, call.message.reply_to_message.id)
        except Exception: pass


def execute_broadcast(broadcast_text, photo_id, video_id, caption, admin_chat_id):
    sent_count = 0; failed_count = 0; blocked_count = 0
    start_exec_time = time.time()
    users_to_broadcast = list(active_users); total_users = len(users_to_broadcast)
    logger.info(f"Executing broadcast to {total_users} users.")
    batch_size = 25; delay_batches = 1.5

    for i, user_id_bc in enumerate(users_to_broadcast):
        try:
            if broadcast_text:
                sync_send(user_id_bc, broadcast_text, parse_mode=ParseMode.MARKDOWN)
            elif photo_id:
                sync_send_photo(user_id_bc, photo_id, caption=caption, parse_mode=ParseMode.MARKDOWN if caption else None)
            elif video_id:
                sync_send_video(user_id_bc, video_id, caption=caption, parse_mode=ParseMode.MARKDOWN if caption else None)
            sent_count += 1
        except FloodWait as e:
            retry_after = int(getattr(e, 'value', 5)) + 1
            logger.warning(f"Flood control. Sleeping {retry_after}s...")
            time.sleep(retry_after)
            try:
                if broadcast_text: sync_send(user_id_bc, broadcast_text, parse_mode=ParseMode.MARKDOWN)
                elif photo_id: sync_send_photo(user_id_bc, photo_id, caption=caption, parse_mode=ParseMode.MARKDOWN if caption else None)
                elif video_id: sync_send_video(user_id_bc, video_id, caption=caption, parse_mode=ParseMode.MARKDOWN if caption else None)
                sent_count += 1
            except Exception as e_retry: logger.error(f"Broadcast retry failed to {user_id_bc}: {e_retry}"); failed_count += 1
        except RPCError as e:
            err_desc = str(e).lower()
            if any(s in err_desc for s in ["bot was blocked", "user is deactivated", "chat not found", "kicked from", "restricted", "userisblocked", "usernotparticipant"]):
                logger.warning(f"Broadcast failed to {user_id_bc}: User blocked/inactive.")
                blocked_count += 1
            else:
                logger.error(f"Broadcast failed to {user_id_bc}: {e}"); failed_count += 1
        except Exception as e: logger.error(f"Unexpected error broadcasting to {user_id_bc}: {e}"); failed_count += 1

        if (i + 1) % batch_size == 0 and i < total_users - 1:
            logger.info(f"Broadcast batch {i // batch_size + 1} sent. Sleeping {delay_batches}s...")
            time.sleep(delay_batches)
        elif i % 5 == 0: time.sleep(0.2)

    duration = round(time.time() - start_exec_time, 2)
    result_msg = (f"📢 Broadcast Complete!\n\n✅ Sent: {sent_count}\n❌ Failed: {failed_count}\n"
                  f"🚫 Blocked/Inactive: {blocked_count}\n👥 Targets: {total_users}\n⏱️ Duration: {duration}s")
    logger.info(result_msg)
    try: sync_send(admin_chat_id, result_msg)
    except Exception as e: logger.error(f"Failed to send broadcast result to admin {admin_chat_id}: {e}")


def admin_panel_callback(call):
    sync_answer_cb(call)
    try:
        sync_edit_text(call.message.chat.id, call.message.id, "👑 Admin Panel\nManage admins (Owner actions may be restricted).",
                        reply_markup=create_admin_panel())
    except Exception as e: logger.error(f"Error showing admin panel: {e}")


def add_admin_init_callback(call):
    sync_answer_cb(call)
    msg = sync_send(call.message.chat.id, "👑 Enter User ID to promote to Admin.\n/cancel to abort.")
    register_next_step(msg, process_add_admin_id)


def process_add_admin_id(message):
    owner_id_check = message.from_user.id
    if owner_id_check != OWNER_ID: sync_reply(message, "⚠️ Owner only."); return
    if message.text.lower() == '/cancel': sync_reply(message, "Admin promotion cancelled."); return
    try:
        new_admin_id = int(message.text.strip())
        if new_admin_id <= 0: raise ValueError("ID must be positive")
        if new_admin_id == OWNER_ID: sync_reply(message, "⚠️ Owner is already Owner."); return
        if new_admin_id in admin_ids: sync_reply(message, f"⚠️ User `{new_admin_id}` already Admin."); return
        add_admin_db(new_admin_id)
        logger.warning(f"Admin {new_admin_id} added by Owner {owner_id_check}.")
        sync_reply(message, f"✅ User `{new_admin_id}` promoted to Admin.")
        try: sync_send(new_admin_id, "🎉 Congrats! You are now an Admin.")
        except Exception as e: logger.error(f"Failed to notify new admin {new_admin_id}: {e}")
    except ValueError:
        sync_reply(message, "⚠️ Invalid ID. Send numerical ID or /cancel.")
        msg = sync_send(message.chat.id, "👑 Enter User ID to promote or /cancel.")
        register_next_step(msg, process_add_admin_id)
    except Exception as e: logger.error(f"Error processing add admin: {e}", exc_info=True); sync_reply(message, "Error.")


def remove_admin_init_callback(call):
    sync_answer_cb(call)
    msg = sync_send(call.message.chat.id, "👑 Enter User ID of Admin to remove.\n/cancel to abort.")
    register_next_step(msg, process_remove_admin_id)


def process_remove_admin_id(message):
    owner_id_check = message.from_user.id
    if owner_id_check != OWNER_ID: sync_reply(message, "⚠️ Owner only."); return
    if message.text.lower() == '/cancel': sync_reply(message, "Admin removal cancelled."); return
    try:
        admin_id_remove = int(message.text.strip())
        if admin_id_remove <= 0: raise ValueError("ID must be positive")
        if admin_id_remove == OWNER_ID: sync_reply(message, "⚠️ Owner cannot remove self."); return
        if admin_id_remove not in admin_ids: sync_reply(message, f"⚠️ User `{admin_id_remove}` not Admin."); return
        if remove_admin_db(admin_id_remove):
            logger.warning(f"Admin {admin_id_remove} removed by Owner {owner_id_check}.")
            sync_reply(message, f"✅ Admin `{admin_id_remove}` removed.")
            try: sync_send(admin_id_remove, "ℹ️ You are no longer an Admin.")
            except Exception as e: logger.error(f"Failed to notify removed admin {admin_id_remove}: {e}")
        else: sync_reply(message, f"❌ Failed to remove admin `{admin_id_remove}`. Check logs.")
    except ValueError:
        sync_reply(message, "⚠️ Invalid ID. Send numerical ID or /cancel.")
        msg = sync_send(message.chat.id, "👑 Enter Admin ID to remove or /cancel.")
        register_next_step(msg, process_remove_admin_id)
    except Exception as e: logger.error(f"Error processing remove admin: {e}", exc_info=True); sync_reply(message, "Error.")


def list_admins_callback(call):
    sync_answer_cb(call)
    try:
        admin_list_str = "\n".join(f"- `{aid}` {'(Owner)' if aid == OWNER_ID else ''}" for aid in sorted(list(admin_ids)))
        if not admin_list_str: admin_list_str = "(No Owner/Admins configured!)"
        sync_edit_text(call.message.chat.id, call.message.id, f"👑 Current Admins:\n\n{admin_list_str}",
                        reply_markup=create_admin_panel(), parse_mode=ParseMode.MARKDOWN)
    except Exception as e: logger.error(f"Error listing admins: {e}")


def add_subscription_init_callback(call):
    sync_answer_cb(call)
    msg = sync_send(call.message.chat.id, "💳 Enter User ID & days (e.g., `12345678 30`).\n/cancel to abort.")
    register_next_step(msg, process_add_subscription_details)


def process_add_subscription_details(message):
    admin_id_check = message.from_user.id
    if admin_id_check not in admin_ids: sync_reply(message, "⚠️ Not authorized."); return
    if message.text.lower() == '/cancel': sync_reply(message, "Sub add cancelled."); return
    try:
        parts = message.text.split()
        if len(parts) != 2: raise ValueError("Incorrect format")
        sub_user_id = int(parts[0].strip()); days = int(parts[1].strip())
        if sub_user_id <= 0 or days <= 0: raise ValueError("User ID/days must be positive")

        current_expiry = user_subscriptions.get(sub_user_id, {}).get('expiry')
        start_date_new_sub = datetime.now()
        if current_expiry and current_expiry > start_date_new_sub: start_date_new_sub = current_expiry
        new_expiry = start_date_new_sub + timedelta(days=days)
        save_subscription(sub_user_id, new_expiry)

        logger.info(f"Sub for {sub_user_id} by admin {admin_id_check}. Expiry: {new_expiry:%Y-%m-%d}")
        sync_reply(message, f"✅ Sub for `{sub_user_id}` by {days} days.\nNew expiry: {new_expiry:%Y-%m-%d}")
        try: sync_send(sub_user_id, f"🎉 Sub activated/extended by {days} days! Expires: {new_expiry:%Y-%m-%d}.")
        except Exception as e: logger.error(f"Failed to notify {sub_user_id} of new sub: {e}")
    except ValueError as e:
        sync_reply(message, f"⚠️ Invalid: {e}. Format: `ID days` or /cancel.")
        msg = sync_send(message.chat.id, "💳 Enter User ID & days, or /cancel.")
        register_next_step(msg, process_add_subscription_details)
    except Exception as e: logger.error(f"Error processing add sub: {e}", exc_info=True); sync_reply(message, "Error.")


def remove_subscription_init_callback(call):
    sync_answer_cb(call)
    msg = sync_send(call.message.chat.id, "💳 Enter User ID to remove sub.\n/cancel to abort.")
    register_next_step(msg, process_remove_subscription_id)


def process_remove_subscription_id(message):
    admin_id_check = message.from_user.id
    if admin_id_check not in admin_ids: sync_reply(message, "⚠️ Not authorized."); return
    if message.text.lower() == '/cancel': sync_reply(message, "Sub removal cancelled."); return
    try:
        sub_user_id_remove = int(message.text.strip())
        if sub_user_id_remove <= 0: raise ValueError("ID must be positive")
        if sub_user_id_remove not in user_subscriptions:
            sync_reply(message, f"⚠️ User `{sub_user_id_remove}` no active sub in memory."); return
        remove_subscription_db(sub_user_id_remove)
        logger.warning(f"Sub removed for {sub_user_id_remove} by admin {admin_id_check}.")
        sync_reply(message, f"✅ Sub for `{sub_user_id_remove}` removed.")
        try: sync_send(sub_user_id_remove, "ℹ️ Your subscription removed by admin.")
        except Exception as e: logger.error(f"Failed to notify {sub_user_id_remove} of sub removal: {e}")
    except ValueError:
        sync_reply(message, "⚠️ Invalid ID. Send numerical ID or /cancel.")
        msg = sync_send(message.chat.id, "💳 Enter User ID to remove sub from, or /cancel.")
        register_next_step(msg, process_remove_subscription_id)
    except Exception as e: logger.error(f"Error processing remove sub: {e}", exc_info=True); sync_reply(message, "Error.")


def check_subscription_init_callback(call):
    sync_answer_cb(call)
    msg = sync_send(call.message.chat.id, "💳 Enter User ID to check sub.\n/cancel to abort.")
    register_next_step(msg, process_check_subscription_id)


def process_check_subscription_id(message):
    admin_id_check = message.from_user.id
    if admin_id_check not in admin_ids: sync_reply(message, "⚠️ Not authorized."); return
    if message.text.lower() == '/cancel': sync_reply(message, "Sub check cancelled."); return
    try:
        sub_user_id_check = int(message.text.strip())
        if sub_user_id_check <= 0: raise ValueError("ID must be positive")
        if sub_user_id_check in user_subscriptions:
            expiry_dt = user_subscriptions[sub_user_id_check].get('expiry')
            if expiry_dt:
                if expiry_dt > datetime.now():
                    days_left = (expiry_dt - datetime.now()).days
                    sync_reply(message, f"✅ User `{sub_user_id_check}` active sub.\nExpires: {expiry_dt:%Y-%m-%d %H:%M:%S} ({days_left} days left).")
                else:
                    sync_reply(message, f"⚠️ User `{sub_user_id_check}` expired sub (On: {expiry_dt:%Y-%m-%d %H:%M:%S}).")
                    remove_subscription_db(sub_user_id_check)
            else: sync_reply(message, f"⚠️ User `{sub_user_id_check}` in sub list, but expiry missing. Re-add if needed.")
        else: sync_reply(message, f"ℹ️ User `{sub_user_id_check}` no active sub record.")
    except ValueError:
        sync_reply(message, "⚠️ Invalid ID. Send numerical ID or /cancel.")
        msg = sync_send(message.chat.id, "💳 Enter User ID to check, or /cancel.")
        register_next_step(msg, process_check_subscription_id)
    except Exception as e: logger.error(f"Error processing check sub: {e}", exc_info=True); sync_reply(message, "Error.")
# --- End Callback Query Handlers ---


# --- SAFETY: Crash Watchdog ---
_notified_crashes = set()


def watchdog_loop():
    """Background thread: periodically checks every running hosted script and,
    if its process died on its own, notifies the user with the tail of its
    log instead of silently going dark. Does NOT auto-restart."""
    while True:
        try:
            for script_key, info in list(bot_scripts.items()):
                process = info.get('process')
                if process is None:
                    continue
                if process.poll() is not None:
                    if script_key in _notified_crashes:
                        continue
                    _notified_crashes.add(script_key)
                    file_name = info.get('file_name', script_key)
                    chat_id = info.get('chat_id')
                    exit_code = process.returncode
                    log_file = info.get('log_file')
                    tail = ""
                    try:
                        log_path = getattr(log_file, 'name', None)
                        if log_path and os.path.exists(log_path):
                            with open(log_path, 'r', encoding='utf-8', errors='ignore') as f:
                                content = f.read()
                            tail = content[-1500:]
                    except Exception as e:
                        logger.warning(f"watchdog: couldn't read log for {script_key}: {e}")
                    logger.warning(f"watchdog: '{file_name}' (key={script_key}) exited on its own with code {exit_code}.")
                    if chat_id:
                        try:
                            msg = f"⚠️ Your bot `{file_name}` stopped unexpectedly (exit code {exit_code})."
                            if tail:
                                msg += f"\n\nLast log lines:\n```\n{tail}\n```"
                            sync_send(chat_id, msg, parse_mode=ParseMode.MARKDOWN)
                        except Exception as e:
                            logger.error(f"watchdog: failed to notify chat {chat_id} about {script_key}: {e}")
                    try:
                        if info.get('log_file') and not info['log_file'].closed:
                            info['log_file'].close()
                    except Exception:
                        pass
                    bot_scripts.pop(script_key, None)
                    _notified_crashes.discard(script_key)
        except Exception as e:
            logger.error(f"watchdog_loop error: {e}", exc_info=True)
        time.sleep(15)


def start_watchdog():
    t = threading.Thread(target=watchdog_loop, daemon=True)
    t.start()
    logger.info("Crash watchdog started.")
# --- End Crash Watchdog ---


# --- Cleanup Function ---
def cleanup():
    logger.warning("Shutdown. Cleaning up processes...")
    script_keys_to_stop = list(bot_scripts.keys())
    if not script_keys_to_stop: logger.info("No scripts running. Exiting."); return
    logger.info(f"Stopping {len(script_keys_to_stop)} scripts...")
    for key in script_keys_to_stop:
        if key in bot_scripts: logger.info(f"Stopping: {key}"); kill_process_tree(bot_scripts[key])
        else: logger.info(f"Script {key} already removed.")
    logger.warning("Cleanup finished.")


atexit.register(cleanup)


# --- Main Execution ---
_BG_STARTED = False


async def main():
    global BOT_LOOP, _BG_STARTED
    BOT_LOOP = MAIN_EVENT_LOOP

    logger.info("=" * 40 + "\n🤖 Bot Starting Up...\n" + f"🐍 Python: {sys.version.split()[0]}\n" +
                f"🔧 Base Dir: {BASE_DIR}\n📁 Upload Dir: {UPLOAD_BOTS_DIR}\n" +
                f"📊 Data Dir: {IROTECH_DIR}\n🔑 Owner ID: {OWNER_ID}\n🛡️ Admins: {admin_ids}\n" + "=" * 40)

    if not API_ID or not API_HASH:
        logger.critical("API_ID / API_HASH are not set -- Pyrofork cannot log in without them. "
                         "Get them from https://my.telegram.org and set API_ID / API_HASH env vars.")
        sys.exit(1)

    # After a crash-restart the client may still be connected; stop it first.
    try:
        if app.is_connected:
            await app.stop()
    except Exception as e:
        logger.warning(f"Could not stop stale client before restart: {e}")
    await app.start()
    logger.info("✅ Pyrofork client started.")

    if not _BG_STARTED:
        _BG_STARTED = True
        keep_alive()
        start_watchdog()
        # Auto-redeploy/auto-restore of hosted bots is disabled on purpose.

    logger.info("🚀 Bot is up. Idling...")
    await idle()

    logger.info("Shutting down...")
    await app.stop()


if __name__ == '__main__':
    while True:
        try:
            # Must reuse MAIN_EVENT_LOOP (the loop that was current when the
            # Client was constructed above) -- NOT asyncio.run(), which would
            # create a brand new loop and reintroduce the mismatch described
            # in the comment near MAIN_EVENT_LOOP's definition.
            MAIN_EVENT_LOOP.run_until_complete(main())
            break  # idle() returned via a clean stop signal -- don't loop forever
        except KeyboardInterrupt:
            break
        except Exception as e:
            logger.critical(f"💥 Unrecoverable error: {e}", exc_info=True)
            logger.info("Restarting client in 15s due to critical error...")
            time.sleep(15)
