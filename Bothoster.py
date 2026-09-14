# -*- coding: utf-8 -*-
import telebot
import subprocess
import os
import zipfile
import tempfile
import shutil
from telebot import types
import time
from datetime import datetime, timedelta
# Removed unused telegram.* imports as we are using telebot consistently
# from telegram import Update
# from telegram.ext import Updater, CommandHandler, CallbackContext
import psutil
from pymongo import MongoClient
from pymongo.errors import PyMongoError
import json # Kept in case needed elsewhere, but not used in provided logic
import logging # Kept in case needed elsewhere
import signal # Kept in case needed elsewhere
import threading
import queue
import re # Added for regex matching in auto-install
import sys # Added for sys.executable
import atexit
import requests # For polling exceptions

# --- Flask Keep Alive ---
from flask import Flask
from threading import Thread

app = Flask('')

@app.route('/')
def home():
    return "I'am Marco File Host"

def run_flask():
  # Make sure to run on port provided by environment or default to 8080
  port = int(os.environ.get("PORT", 8080))
  try:
      from waitress import serve
      serve(app, host='0.0.0.0', port=port)
  except ImportError:
      # waitress not installed (e.g. local quick test) -- fall back to Flask's
      # dev server. On Render, waitress is in requirements.txt so this path
      # normally isn't hit; add 'waitress' to requirements.txt if you see
      # the "development server" warning in your logs.
      app.run(host='0.0.0.0', port=port)

def keep_alive():
    t = Thread(target=run_flask)
    t.daemon = True # Allows program to exit even if this thread is running
    t.start()
    print("Flask Keep-Alive server started.")
# --- End Flask Keep Alive ---

# --- Configuration ---
# You can set these two ways:
#   1) Edit config.py directly (simplest -- just fill in your values there)
#   2) Set them as Environment Variables (Render -> Settings -> Environment)
# Environment variables take priority if both are set, so you can still use
# Render's env vars later without touching this file again.
try:
    import config as _user_config
except ImportError:
    _user_config = None

def _require_env(name):
    value = os.environ.get(name)
    if not value and _user_config is not None:
        value = getattr(_user_config, name, None)
    if not value:
        raise SystemExit(
            f"❌ Missing required value: {name}. "
            f"Set it in config.py, or as an environment variable, before starting the bot."
        )
    return value

def _optional_config(name, default=None):
    value = os.environ.get(name)
    if not value and _user_config is not None:
        value = getattr(_user_config, name, None)
    return value if value else default

TOKEN = _require_env('BOT_TOKEN')
OWNER_ID = int(_require_env('OWNER_ID'))
ADMIN_ID = int(_require_env('ADMIN_ID'))
LOG_CHANNEL_ID = int(_require_env('LOG_CHANNEL_ID'))  # all bot logs are forwarded here
YOUR_USERNAME = _optional_config('YOUR_USERNAME', '@eoruo')  # Without the leading @ where used as a link
UPDATE_CHANNEL = _optional_config('UPDATE_CHANNEL', '@eskpt')

def _tg_link(handle: str) -> str:
    """Turn '@handle', 'handle', or an already-full t.me/https link into a
    proper https://t.me/... URL that Telegram will accept for a button."""
    handle = (handle or "").strip()
    if handle.startswith("http://") or handle.startswith("https://") or handle.startswith("tg://"):
        return handle
    return f"https://t.me/{handle.lstrip('@')}"

# Folder setup - using absolute paths
BASE_DIR = os.path.abspath(os.path.dirname(__file__)) # Get script's directory
UPLOAD_BOTS_DIR = os.path.join(BASE_DIR, 'upload_bots')
IROTECH_DIR = os.path.join(BASE_DIR, 'inf') # Assuming this name is intentional

# Detect Termux/Android: /etc/resolv.conf doesn't exist there, which crashes any hosted
# bot using dnspython (pymongo+srv, motor, email-validator, etc). Used to auto-patch DNS
# for every hosted bot below, so users don't have to edit each bot's code by hand.
IS_TERMUX = os.path.exists('/data/data/com.termux')

# --- MongoDB Setup (replaces the old sqlite3 file DB) ---
# Set MONGO_URI in config.py or as an env var, e.g. an Atlas SRV string:
# mongodb+srv://user:pass@cluster.mongodb.net/?retryWrites=true&w=majority
MONGO_URI = _require_env('MONGO_URI')
MONGO_DB_NAME = _optional_config('MONGO_DB_NAME', 'Eratri')

try:
    mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)
    mongo_client.admin.command('ping') # Fail fast if the URI/credentials are wrong
    mongo_db = mongo_client[MONGO_DB_NAME]
    subscriptions_col = mongo_db['subscriptions']   # {_id: user_id, expiry: iso_string}
    user_files_col = mongo_db['user_files']         # {_id: f"{user_id}:{file_name}", user_id, file_name, file_type}
    active_users_col = mongo_db['active_users']     # {_id: user_id}
    admins_col = mongo_db['admins']                 # {_id: user_id}
    print("✅ Connected to MongoDB.")
except Exception as e:
    print(f"❌ Could not connect to MongoDB at startup: {e}")
    raise

# File upload limits
FREE_USER_LIMIT = 3
SUBSCRIBED_USER_LIMIT = 15 # Changed from 10 to 15
ADMIN_LIMIT = 999       # Changed from 50 to 999
OWNER_LIMIT = float('inf') # Changed from 999 to infinity
# FREE_MODE_LIMIT = 3 # Removed as free_mode is removed

# Create necessary directories
os.makedirs(UPLOAD_BOTS_DIR, exist_ok=True)
os.makedirs(IROTECH_DIR, exist_ok=True)
VENVS_DIR = os.path.join(BASE_DIR, 'venvs')
os.makedirs(VENVS_DIR, exist_ok=True)

# Initialize bot
bot = telebot.TeleBot(TOKEN)

# --- Data structures ---
bot_scripts = {} # Stores info about running scripts {script_key: info_dict}
user_subscriptions = {} # {user_id: {'expiry': datetime_object}}
user_files = {} # {user_id: [(file_name, file_type), ...]}
active_users = set() # Set of all user IDs that have interacted with the bot
admin_ids = {ADMIN_ID, OWNER_ID} # Set of admin IDs
bot_locked = False
# free_mode = False # Removed free_mode

# ACCESS CONTROL: as requested, bot deploys are restricted to admins/owner only
# by default. Set ADMIN_ONLY_UPLOADS = False in config.py (or the env var
# ADMIN_ONLY_UPLOADS=false) if you ever want to open uploads to regular
# (non-admin) users again.
ADMIN_ONLY_UPLOADS = str(_optional_config('ADMIN_ONLY_UPLOADS', 'true')).strip().lower() != 'false'

# RATE LIMITING: simple per-user cooldown so one user can't spam uploads /
# heavy commands and hammer the host. {user_id: last_action_timestamp}
_last_upload_time = {}
UPLOAD_COOLDOWN_SECONDS = 15

def is_rate_limited(user_id, store, cooldown_seconds):
    """Returns True (and does NOT update the timestamp) if user_id acted too
    recently. Returns False and records 'now' if this action is allowed."""
    now = time.time()
    last = store.get(user_id, 0)
    if now - last < cooldown_seconds:
        return True
    store[user_id] = now
    return False

# --- Logging Setup ---
# Configure basic logging
logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


class TelegramChannelLogHandler(logging.Handler):
    """Forwards every log record (info/warning/error/...) straight to a
    Telegram channel, batched every few seconds instead of one message per
    line -- sending one Telegram message per log line would very quickly
    hit flood limits and could itself crash the host bot."""

    def __init__(self, bot_instance, channel_id, level=logging.INFO, flush_interval=5):
        super().__init__(level)
        self.bot_instance = bot_instance
        self.channel_id = channel_id
        self.flush_interval = flush_interval
        self._queue = queue.Queue()
        self._thread = threading.Thread(target=self._worker, daemon=True)
        self._thread.start()

    def emit(self, record):
        try:
            self._queue.put(self.format(record))
        except Exception:
            pass  # logging must never itself raise / crash the app

    def _worker(self):
        while True:
            time.sleep(self.flush_interval)
            lines = []
            while True:
                try:
                    lines.append(self._queue.get_nowait())
                except queue.Empty:
                    break
            if not lines:
                continue
            text = "\n".join(lines)
            # Telegram caps messages at 4096 chars -- split into safe chunks.
            for i in range(0, len(text), 3800):
                chunk = text[i:i + 3800]
                try:
                    self.bot_instance.send_message(self.channel_id, f"```\n{chunk}\n```", parse_mode='Markdown')
                except Exception:
                    # Do NOT log this failure via `logger` -- it would just
                    # re-enter this same queue and loop forever.
                    pass


logger.addHandler(TelegramChannelLogHandler(bot, LOG_CHANNEL_ID))

# --- Command Button Layouts (ReplyKeyboardMarkup) ---
COMMAND_BUTTONS_LAYOUT_USER_SPEC = [
    ["📢 Updates Channel"],
    ["📤 Upload File", "📂 Check Files"],
    ["⚡ Bot Speed", "📊 Statistics"], # Statistics button kept for users, logic will restrict if not admin
    ["📞 Contact Owner"]
]
ADMIN_COMMAND_BUTTONS_LAYOUT_USER_SPEC = [
    ["📢 Updates Channel"],
    ["📤 Upload File", "📂 Check Files"],
    ["⚡ Bot Speed", "📊 Statistics"],
    ["💳 Subscriptions", "📢 Broadcast"],
    ["🔒 Lock Bot", "🟢 Running All Code"], # Changed "Free Mode" to "Running All Code"
    ["👑 Admin Panel", "📞 Contact Owner"]
]

# --- Database Setup ---
def init_db():
    """Initialize MongoDB collections/indexes and seed the owner/admin."""
    logger.info(f"Initializing MongoDB database: {MONGO_DB_NAME}")
    try:
        # user_files uses a compound unique index instead of sqlite's composite PK
        user_files_col.create_index([('user_id', 1), ('file_name', 1)], unique=True)

        # Ensure owner and initial admin exist (equivalent of INSERT OR IGNORE)
        admins_col.update_one({'_id': OWNER_ID}, {'$setOnInsert': {'_id': OWNER_ID}}, upsert=True)
        if ADMIN_ID != OWNER_ID:
            admins_col.update_one({'_id': ADMIN_ID}, {'$setOnInsert': {'_id': ADMIN_ID}}, upsert=True)

        logger.info("Database initialized successfully.")
    except Exception as e:
        logger.error(f"❌ Database initialization error: {e}", exc_info=True)

def load_data():
    """Load data from MongoDB into memory"""
    logger.info("Loading data from database...")
    try:
        # Load subscriptions
        for doc in subscriptions_col.find():
            try:
                user_subscriptions[doc['_id']] = {'expiry': datetime.fromisoformat(doc['expiry'])}
            except (ValueError, KeyError):
                logger.warning(f"⚠️ Invalid expiry date format for user {doc.get('_id')}: {doc.get('expiry')}. Skipping.")

        # Load user files
        for doc in user_files_col.find():
            user_id = doc['user_id']
            if user_id not in user_files:
                user_files[user_id] = []
            user_files[user_id].append((doc['file_name'], doc['file_type']))

        # Load active users
        active_users.update(doc['_id'] for doc in active_users_col.find())

        # Load admins
        admin_ids.update(doc['_id'] for doc in admins_col.find()) # Load admins into the set

        logger.info(f"Data loaded: {len(active_users)} users, {len(user_subscriptions)} subscriptions, {len(admin_ids)} admins.")
    except Exception as e:
        logger.error(f"❌ Error loading data: {e}", exc_info=True)

# Initialize DB and Load Data at startup
init_db()
load_data()
# --- End Database Setup ---

# --- Helper Functions ---
def get_user_folder(user_id):
    """Get or create user's folder for storing files"""
    user_folder = os.path.join(UPLOAD_BOTS_DIR, str(user_id))
    os.makedirs(user_folder, exist_ok=True)
    return user_folder

def get_user_file_limit(user_id):
    """Get the file upload limit for a user"""
    # if free_mode: return FREE_MODE_LIMIT # Removed free_mode check
    if user_id == OWNER_ID: return OWNER_LIMIT
    if user_id in admin_ids: return ADMIN_LIMIT
    if user_id in user_subscriptions and user_subscriptions[user_id]['expiry'] > datetime.now():
        return SUBSCRIBED_USER_LIMIT
    return FREE_USER_LIMIT

def get_user_file_count(user_id):
    """Get the number of files uploaded by a user"""
    return len(user_files.get(user_id, []))

def is_bot_running(script_owner_id, file_name): # Parameter renamed for clarity
    """Check if a bot script is currently running for a specific user"""
    script_key = f"{script_owner_id}_{file_name}" # Key uses script_owner_id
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
    """Kill a process and all its children, ensuring log file is closed."""
    pid = None
    log_file_closed = False
    script_key = process_info.get('script_key', 'N/A') 

    try:
        if 'log_file' in process_info and hasattr(process_info['log_file'], 'close') and not process_info['log_file'].closed:
            try:
                process_info['log_file'].close()
                log_file_closed = True
                logger.info(f"Closed log file for {script_key} (PID: {process_info.get('process', {}).get('pid', 'N/A')})")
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
                            try: child.kill(); logger.info(f"Killed child process {child.pid} for {script_key}")
                            except Exception as e2: logger.error(f"Failed to kill child {child.pid} for {script_key}: {e2}")

                    gone, alive = psutil.wait_procs(children, timeout=1)
                    for p in alive:
                        logger.warning(f"Child process {p.pid} for {script_key} still alive. Killing.")
                        try: p.kill()
                        except Exception as e: logger.error(f"Failed to kill child {p.pid} for {script_key} after wait: {e}")

                    try:
                        parent.terminate()
                        logger.info(f"Terminated parent process {pid} for {script_key}")
                        try: parent.wait(timeout=1)
                        except psutil.TimeoutExpired:
                            logger.warning(f"Parent process {pid} for {script_key} did not terminate. Killing.")
                            parent.kill()
                            logger.info(f"Killed parent process {pid} for {script_key}")
                    except psutil.NoSuchProcess:
                        logger.warning(f"Parent process {pid} for {script_key} already gone.")
                    except Exception as e:
                        logger.error(f"Error terminating parent {pid} for {script_key}: {e}. Trying kill...")
                        try: parent.kill(); logger.info(f"Killed parent process {pid} for {script_key}")
                        except Exception as e2: logger.error(f"Failed to kill parent {pid} for {script_key}: {e2}")

                except psutil.NoSuchProcess:
                    logger.warning(f"Process {pid or 'N/A'} for {script_key} not found during kill. Already terminated?")
           else: logger.error(f"Process PID is None for {script_key}.")
        elif log_file_closed: logger.warning(f"Process object missing for {script_key}, but log file closed.")
        else: logger.error(f"Process object missing for {script_key}, and no log file. Cannot kill.")
    except Exception as e:
        logger.error(f"❌ Unexpected error killing process tree for PID {pid or 'N/A'} ({script_key}): {e}", exc_info=True)

# --- Automatic Package Installation & Script Running ---

def python_launch_argv(script_path, python_exe=None):
    """Builds a `python -c ...` command that runs script_path the same way
    `python script_path` would (same __main__ semantics via runpy), but with
    two universal safety patches applied FIRST -- before the target script's
    own top-level code, and regardless of what that code imports or in what
    order:

    1. Pre-create an asyncio event loop. Python 3.14+ removed the implicit
       one for the main thread, which breaks any library (Pyrogram is the
       common one here) that calls asyncio.get_event_loop() at IMPORT time
       with "RuntimeError: There is no current event loop in thread
       'MainThread'" before the bot's own code ever runs.
    2. Force line-buffered stdout/stderr so print()/tracebacks show up in
       the hosting panel's log viewer immediately, instead of sitting in a
       buffer (looking like "(Log empty)") until the process exits.

    python_exe: which Python interpreter to launch with. Pass this bot's own
    isolated venv interpreter (see ensure_venv) so its installed packages
    stay separate from every other hosted bot's packages. Falls back to
    sys.executable (the shared environment) only if no venv is available.

    We do this via an explicit wrapper instead of a sitecustomize.py
    drop-in in the script's folder, because some Python installations
    already ship their OWN system-wide sitecustomize.py that gets imported
    during interpreter startup -- before the running script's own directory
    is even added to sys.path -- which silently shadows a same-named file
    placed next to the script and makes that trick a no-op."""
    python_exe = python_exe or sys.executable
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
    return [python_exe, '-c', wrapper]


def write_sitecustomize_patch(user_folder):
    """Drops a sitecustomize.py into the hosted bot's own folder. Python
    auto-imports any module named 'sitecustomize' found on sys.path *before*
    running the target script's own top-level code -- and the script's own
    directory is always sys.path[0] when you run `python script.py`. This
    lets us silently pre-fix two whole classes of bugs in EVERY hosted
    Python bot, no matter what its own code does or in what order it does
    its own imports:

    1. Python 3.14+ removed the auto-creation of an event loop for the main
       thread. Libraries like Pyrogram call asyncio.get_event_loop() at
       IMPORT time (inside pyrogram/sync.py), which now raises
       "RuntimeError: There is no current event loop in thread 'MainThread'"
       before the bot's own code ever runs. Creating one first avoids this.
    2. Force unbuffered stdout/stderr so print()/tracebacks show up in the
       hosting panel's log viewer immediately, instead of sitting in a
       buffer (looking like "(Log empty)") until the process exits.

    On Termux specifically, we also patch dnspython so pymongo+srv/motor/
    email-validator etc. don't crash just because /etc/resolv.conf doesn't
    exist on Android."""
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
    """SAFETY: Pyrogram/Telethon-based hosted bots save a local *.session
    (sqlite) file the first time they log in. Since every uploaded script for
    a user shares the same folder, a leftover session file from a PREVIOUS
    upload/token gets silently reused by the NEW script if it uses the same
    client/session name -- Telegram then sees an auth-key mismatch and kills
    it with 401 SESSION_REVOKED / AUTH_KEY_UNREGISTERED. Wiping old session
    files whenever a (re)deploy happens avoids this whole class of bug.
    keep_file_name is reserved for future use if we ever want to spare a
    specific file; currently we always clear all of them since only one
    script should be authenticating as a given session at a time."""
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
    """SAFETY: if a script with this exact key is already running (e.g. the
    user re-uploaded the same file, or a previous run wasn't cleaned up),
    kill it before starting a new instance. Prevents two copies of the same
    bot polling/logging in at once, which causes flood errors, duplicate
    replies, or the same session-revoked class of issue."""
    existing = bot_scripts.get(script_key)
    if existing:
        logger.warning(f"A process for {script_key} is already running -- stopping it before restart.")
        kill_process_tree(existing)
        bot_scripts.pop(script_key, None)
        time.sleep(1)  # give the OS a moment to fully release the port/socket/file handles


def attempt_install_pip(module_name, message, script_key):
    package_name = TELEGRAM_MODULES.get(module_name.lower(), module_name) 
    if package_name is None: 
        logger.info(f"Module '{module_name}' is core. Skipping pip install.")
        return False 
    try:
        bot.reply_to(message, f"🐍 Module `{module_name}` not found. Installing `{package_name}`...", parse_mode='Markdown')
        # Prefers the shared/global environment (reused by every bot); only
        # falls back to a per-bot override venv if this exact package
        # conflicts with a different version another bot already needs.
        ok, log = install_package_smart(package_name, script_key, message)
        if ok:
            logger.info(f"Installed {package_name}. Output:\n{log}")
            bot.reply_to(message, f"✅ Package `{package_name}` (for `{module_name}`) installed.", parse_mode='Markdown')
            return True
        else:
            error_msg = f"❌ Failed to install `{package_name}` for `{module_name}`.\nLog:\n```\n{log}\n```"
            logger.error(error_msg)
            if len(error_msg) > 4000: error_msg = error_msg[:4000] + "\n... (Log truncated)"
            bot.reply_to(message, error_msg, parse_mode='Markdown')
            return False
    except Exception as e:
        error_msg = f"❌ Error installing `{package_name}`: {str(e)}"
        logger.error(error_msg, exc_info=True)
        bot.reply_to(message, error_msg)
        return False

def attempt_install_npm(module_name, user_folder, message):
    try:
        bot.reply_to(message, f"🟠 Node package `{module_name}` not found. Installing locally...", parse_mode='Markdown')
        command = ['npm', 'install', module_name]
        logger.info(f"Running npm install: {' '.join(command)} in {user_folder}")
        result = subprocess.run(command, capture_output=True, text=True, check=False, cwd=user_folder, encoding='utf-8', errors='ignore')
        if result.returncode == 0:
            logger.info(f"Installed {module_name}. Output:\n{result.stdout}")
            bot.reply_to(message, f"✅ Node package `{module_name}` installed locally.", parse_mode='Markdown')
            return True
        else:
            error_msg = f"❌ Failed to install Node package `{module_name}`.\nLog:\n```\n{result.stderr or result.stdout}\n```"
            logger.error(error_msg)
            if len(error_msg) > 4000: error_msg = error_msg[:4000] + "\n... (Log truncated)"
            bot.reply_to(message, error_msg, parse_mode='Markdown')
            return False
    except FileNotFoundError:
         error_msg = "❌ Error: 'npm' not found. Ensure Node.js/npm are installed and in PATH."
         logger.error(error_msg)
         bot.reply_to(message, error_msg)
         return False
    except Exception as e:
        error_msg = f"❌ Error installing Node package `{module_name}`: {str(e)}"
        logger.error(error_msg, exc_info=True)
        bot.reply_to(message, error_msg)
        return False

# --- SAFETY: Basic per-process resource limits (Linux/Render only) ---
# Caps how much memory a SINGLE hosted bot can use, so one runaway/leaking
# script can't exhaust the whole host's RAM and take every other hosted bot
# down with it. This is a lightweight mitigation, not full sandboxing (that
# would need Docker-per-bot).
#
# NOTE: we deliberately do NOT set RLIMIT_NPROC here (we used to, and it
# caused "RuntimeError: can't start new thread" crashes). RLIMIT_NPROC on
# Linux is a per-UID limit, not per-process -- since Render runs the main
# host process AND every hosted bot under the same user, limiting it on one
# child actually throttles thread/process creation for the ENTIRE host
# (including pyTelegramBotAPI's own worker threads inside that same bot).
# RLIMIT_AS (address space/memory) is per-process and doesn't have this
# problem, so that's the only limit we apply.
MAX_MEMORY_MB = int(_optional_config('HOSTED_BOT_MAX_MEMORY_MB', '150'))

def _limit_hosted_process_resources():
    """Runs INSIDE the child process (via preexec_fn) right after fork,
    before the hosted script's own code executes. POSIX-only -- Render runs
    Linux, so this is safe; on Windows this is simply never wired up."""
    try:
        import resource
        mem_bytes = MAX_MEMORY_MB * 1024 * 1024
        resource.setrlimit(resource.RLIMIT_AS, (mem_bytes, mem_bytes))
    except Exception:
        # Never let a resource-limit failure block the script from starting
        pass

# --- SAFETY/ISOLATION: Shared-by-default dependencies, per-bot override only on conflict ---
# ROOT CAUSE (from earlier): previously every hosted bot shared ONE global
# Python environment. If bot A needs pyrogram and bot B needs pyrofork (or
# any two bots need conflicting versions of the same library), installing
# one could silently break the other.
#
# BUDGET CONSTRAINT: giving every single bot its own fully isolated venv
# (as a first attempt at fixing that) works, but on a tight host (e.g.
# Render's 512MB plan) it wastes RAM/disk -- N bots all separately install
# and load their own copies of the same common packages (pyTelegramBotAPI,
# requests, etc.) instead of sharing them.
#
# So: by default every bot's dependencies install into the ONE shared/global
# environment (sys.executable) and are reused by every other bot -- zero
# extra venv overhead in the common case. ONLY when a genuine conflict is
# detected (two bots need different versions of the same package, or two
# different packages that occupy the same import "slot" -- e.g. pyrogram vs
# pyrofork) does the LOSING bot get its own small override venv, created
# with --system-site-packages so it still inherits everything shared/global
# for free and only the one conflicting package is actually duplicated.
VENVS_DIR_ALREADY_DEFINED = True  # (kept for readability; VENVS_DIR itself is defined earlier)

# Known "same import slot, different pip package" families: installing any
# one of these is treated as conflicting with any OTHER member already
# installed globally, even though pip sees them as unrelated package names.
_CONFLICT_GROUPS = {
    'pyrogram': 'pyrogram_family',
    'pyrofork': 'pyrogram_family',
    'kurigram': 'pyrogram_family',
}

def _conflict_group(pkg_name):
    return _CONFLICT_GROUPS.get(pkg_name.lower().replace('-', '_'), pkg_name.lower())

def _parse_requirement(req_str):
    """'pyrofork==2.3.60' -> ('pyrofork', '==2.3.60'); 'requests' -> ('requests', None)."""
    req_str = req_str.strip()
    m = re.match(r'^([A-Za-z0-9_.\-]+)\s*(.*)$', req_str)
    if not m:
        return req_str, None
    name, spec = m.group(1), m.group(2).strip()
    return name, (spec or None)

_venv_locks = {}
_venv_locks_guard = threading.Lock()
_global_pkg_registry = {}    # conflict_group -> {'package': str, 'spec': str|None, 'owner': script_key}
_global_pkg_lock = threading.Lock()
_bot_override_venv = {}      # script_key -> python exe path, only set once a real conflict forces one

def _safe_venv_name(script_key):
    """Turn a script_key like '12345_bot.py' into a filesystem-safe venv folder name."""
    return re.sub(r'[^A-Za-z0-9_.-]', '_', script_key)

def get_venv_dir(script_key):
    return os.path.join(VENVS_DIR, _safe_venv_name(script_key))

def get_venv_python(script_key):
    venv_dir = get_venv_dir(script_key)
    if os.name == 'nt':
        return os.path.join(venv_dir, 'Scripts', 'python.exe')
    return os.path.join(venv_dir, 'bin', 'python')

def _get_lock_for(script_key):
    with _venv_locks_guard:
        lock = _venv_locks.get(script_key)
        if lock is None:
            lock = threading.Lock()
            _venv_locks[script_key] = lock
        return lock

def get_python_for_bot(script_key):
    """Which interpreter to run/pre-check this bot with: its own override
    venv if a conflict already forced one to be created, otherwise the
    shared global environment (the common, cheap case)."""
    venv_python = _bot_override_venv.get(script_key)
    if venv_python and os.path.exists(venv_python):
        return venv_python
    return sys.executable

def ensure_override_venv(script_key, message_obj_for_reply=None, notify=False):
    """Creates a SMALL override venv for this bot only -- with
    --system-site-packages, so it still inherits every package already
    installed in the shared environment for free, and only the specific
    conflicting package(s) actually get duplicated here. Thread-safe per
    script_key."""
    venv_dir = get_venv_dir(script_key)
    venv_python = get_venv_python(script_key)
    lock = _get_lock_for(script_key)
    with lock:
        if os.path.exists(venv_python):
            _bot_override_venv[script_key] = venv_python
            return venv_python
        try:
            if notify and message_obj_for_reply:
                try:
                    bot.reply_to(message_obj_for_reply, "🧪 Dependency conflict mila (kisi package ka alag version chahiye) — is bot ke liye ek chhota override environment bana raha hoon (baaki sab shared se milega)...")
                except Exception:
                    pass
            logger.info(f"Creating override venv (--system-site-packages) for '{script_key}' at {venv_dir}...")
            result = subprocess.run(
                [sys.executable, '-m', 'venv', '--system-site-packages', venv_dir],
                capture_output=True, text=True, encoding='utf-8', errors='ignore', timeout=180
            )
            if result.returncode != 0 or not os.path.exists(venv_python):
                logger.error(f"override venv creation failed for {script_key}: {result.stderr}")
                if message_obj_for_reply:
                    try:
                        bot.reply_to(message_obj_for_reply, "⚠️ Override environment nahi ban paya; shared environment hi use ho raha hai (conflict ho sakta hai).")
                    except Exception:
                        pass
                return None
            _bot_override_venv[script_key] = venv_python
            logger.info(f"Override venv ready for '{script_key}' at {venv_dir}")
            return venv_python
        except Exception as e:
            logger.error(f"Exception creating override venv for {script_key}: {e}", exc_info=True)
            return None

def _pip_install_one(python_exe, requirement_str):
    try:
        command = [python_exe, '-m', 'pip', 'install', requirement_str]
        logger.info(f"Running install: {' '.join(command)}")
        result = subprocess.run(command, capture_output=True, text=True, encoding='utf-8', errors='ignore', timeout=600)
        if result.returncode == 0:
            return True, result.stdout
        logger.error(f"pip install failed for '{requirement_str}' via {python_exe}:\n{result.stderr}")
        return False, (result.stderr or result.stdout)
    except Exception as e:
        logger.error(f"pip install exception for '{requirement_str}': {e}", exc_info=True)
        return False, str(e)

def install_package_smart(requirement_str, script_key, message_obj_for_reply=None, notify_venv=True):
    """Installs ONE requirement (e.g. 'pyrofork==2.3.60' or a bare module
    name like 'requests'). Prefers the SHARED global environment so every
    bot reuses the same install. Only creates/uses this bot's override venv
    if the package genuinely conflicts with what another bot already needs.
    Returns (success: bool, log_output: str)."""
    name, spec = _parse_requirement(requirement_str)
    group = _conflict_group(name)
    existing_venv = _bot_override_venv.get(script_key)

    with _global_pkg_lock:
        existing = _global_pkg_registry.get(group)
        if existing is None:
            # Nobody needs this package family yet -- install it globally so
            # every future bot can reuse it for free.
            ok, log = _pip_install_one(sys.executable, requirement_str)
            if ok:
                _global_pkg_registry[group] = {'package': name, 'spec': spec, 'owner': script_key}
            return ok, log
        compatible = (
            existing['package'].lower() == name.lower()
            and (spec is None or existing['spec'] is None or spec == existing['spec'])
        )
        if compatible:
            # Already satisfied globally (or by inheritance if this bot
            # already has an override venv) -- nothing to install.
            return True, f"'{name}' already satisfied by the shared environment."

    # Real conflict with another bot's dependency -- isolate JUST this bot.
    venv_python = ensure_override_venv(script_key, message_obj_for_reply, notify=notify_venv)
    if not venv_python:
        return False, "Could not create override environment."
    return _pip_install_one(venv_python, requirement_str)

def remove_venv(script_key):
    """Deletes the override venv for a bot (if it has one) -- called when
    that bot is deleted, so nothing left over from it lingers on disk."""
    _bot_override_venv.pop(script_key, None)
    venv_dir = get_venv_dir(script_key)
    if os.path.exists(venv_dir):
        try:
            shutil.rmtree(venv_dir)
            logger.info(f"Deleted venv for '{script_key}' at {venv_dir}")
            return True
        except Exception as e:
            logger.error(f"Failed to delete venv for {script_key} at {venv_dir}: {e}")
    return False

def load_user_env(user_folder):
    """Merge os.environ with a user's saved .env file (KEY=VALUE per line), if any."""
    merged = os.environ.copy()
    # SAFETY: force unbuffered stdout/stderr on every hosted script so print()
    # output and crash tracebacks show up in the log immediately instead of
    # sitting in a buffer forever (this was the "(Log empty)" symptom).
    merged.setdefault('PYTHONUNBUFFERED', '1')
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
    """Run Python script. script_owner_id is used for the script_key. message_obj_for_reply is for sending feedback."""
    max_attempts = 10  # Allows auto-installing several different missing modules one by one
    if attempt > max_attempts:
        bot.reply_to(message_obj_for_reply, f"❌ '{file_name}' still failing after auto-installing {max_attempts - 1} missing module(s). Check logs — some dependency may not be pip-installable under the same name.")
        return

    script_key = f"{script_owner_id}_{file_name}"
    logger.info(f"Attempt {attempt} to run Python script: {script_path} (Key: {script_key}) for user {script_owner_id}")

    try:
        if not os.path.exists(script_path):
             bot.reply_to(message_obj_for_reply, f"❌ Error: Script '{file_name}' not found at '{script_path}'!")
             logger.error(f"Script not found: {script_path} for user {script_owner_id}")
             if script_owner_id in user_files:
                 user_files[script_owner_id] = [f for f in user_files.get(script_owner_id, []) if f[0] != file_name]
             remove_user_file_db(script_owner_id, file_name)
             return

        write_sitecustomize_patch(user_folder)

        # SHARED-BY-DEFAULT DEPENDENCIES: run this bot with the shared global
        # interpreter unless an earlier conflict already forced it into its
        # own small override venv (see install_package_smart). This means
        # zero extra RAM/disk overhead for the common case of no conflicts.
        python_exe = get_python_for_bot(script_key)

        if attempt == 1:
            check_command = python_launch_argv(script_path, python_exe)
            logger.info(f"Running Python pre-check: {' '.join(check_command)}")
            check_proc = None
            try:
                check_proc = subprocess.Popen(check_command, cwd=user_folder, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding='utf-8', errors='ignore', env=load_user_env(user_folder))
                stdout, stderr = check_proc.communicate(timeout=5)
                return_code = check_proc.returncode
                logger.info(f"Python Pre-check early. RC: {return_code}. Stderr: {stderr[:200]}...")
                if return_code != 0 and stderr:
                    match_py = re.search(r"ModuleNotFoundError: No module named '(.+?)'", stderr)
                    if match_py:
                        module_name = match_py.group(1).strip().strip("'\"")
                        logger.info(f"Detected missing Python module: {module_name}")
                        if attempt_install_pip(module_name, message_obj_for_reply, script_key):
                            logger.info(f"Install OK for {module_name}. Retrying run_script...")
                            bot.reply_to(message_obj_for_reply, f"🔄 Install successful. Retrying '{file_name}'...")
                            time.sleep(2)
                            threading.Thread(target=run_script, args=(script_path, script_owner_id, user_folder, file_name, message_obj_for_reply, attempt + 1)).start()
                            return
                        else:
                            bot.reply_to(message_obj_for_reply, f"❌ Install failed. Cannot run '{file_name}'.")
                            return
                    else:
                         # Show the tail of stderr (not the head) since Python's real error
                         # is always the last line of a traceback. Sized close to Telegram's
                         # ~4096 char message limit, leaving room for the wrapper text.
                         error_summary = stderr[-3500:]
                         if len(stderr) > 3500:
                             error_summary = "...(truncated)...\n" + error_summary
                         bot.reply_to(message_obj_for_reply, f"❌ Error in script pre-check for '{file_name}':\n```\n{error_summary}\n```\nFix the script.", parse_mode='Markdown')
                         return
            except subprocess.TimeoutExpired:
                logger.info("Python Pre-check timed out (>5s), imports likely OK. Killing check process.")
                if check_proc and check_proc.poll() is None: check_proc.kill(); check_proc.communicate()
                logger.info("Python Check process killed. Proceeding to long run.")
            except FileNotFoundError:
                 logger.error(f"Python interpreter not found: {python_exe}")
                 bot.reply_to(message_obj_for_reply, f"❌ Error: Python interpreter '{python_exe}' not found.")
                 return
            except Exception as e:
                 logger.error(f"Error in Python pre-check for {script_key}: {e}", exc_info=True)
                 bot.reply_to(message_obj_for_reply, f"❌ Unexpected error in script pre-check for '{file_name}': {e}")
                 return
            finally:
                 if check_proc and check_proc.poll() is None:
                     logger.warning(f"Python Check process {check_proc.pid} still running. Killing.")
                     check_proc.kill(); check_proc.communicate()

        # SAFETY: never run two instances of the same script at once, and never
        # let a stale session file from a previous deploy get reused.
        stop_existing_script(script_key)
        cleanup_stale_sessions(user_folder)

        logger.info(f"Starting long-running Python process for {script_key}")
        log_file_path = os.path.join(user_folder, f"{os.path.splitext(file_name)[0]}.log")
        log_file = None; process = None
        try: log_file = open(log_file_path, 'w', encoding='utf-8', errors='ignore')
        except Exception as e:
             logger.error(f"Failed to open log file '{log_file_path}' for {script_key}: {e}", exc_info=True)
             bot.reply_to(message_obj_for_reply, f"❌ Failed to open log file '{log_file_path}': {e}")
             return
        try:
            startupinfo = None; creationflags = 0
            if os.name == 'nt':
                 startupinfo = subprocess.STARTUPINFO(); startupinfo.dwFlags |= subprocess.STARTF_USESHOWWINDOW
                 startupinfo.wShowWindow = subprocess.SW_HIDE
            process = subprocess.Popen(
                python_launch_argv(script_path, python_exe), cwd=user_folder, stdout=log_file, stderr=log_file,
                stdin=subprocess.PIPE, startupinfo=startupinfo, creationflags=creationflags,
                encoding='utf-8', errors='ignore', env=load_user_env(user_folder),
                preexec_fn=_limit_hosted_process_resources if os.name != 'nt' else None
            )
            logger.info(f"Started Python process {process.pid} for {script_key}")
            bot_scripts[script_key] = {
                'process': process, 'log_file': log_file, 'file_name': file_name,
                'chat_id': message_obj_for_reply.chat.id, # Chat ID for potential future direct replies from script, defaults to admin/triggering user
                'script_owner_id': script_owner_id, # Actual owner of the script
                'start_time': datetime.now(), 'user_folder': user_folder, 'type': 'py', 'script_key': script_key,
                'script_path': script_path
            }
            bot.reply_to(message_obj_for_reply, f"✅ Python script '{file_name}' started! (PID: {process.pid}) (For User: {script_owner_id})")
        except FileNotFoundError:
             logger.error(f"Python interpreter {python_exe} not found for long run {script_key}")
             bot.reply_to(message_obj_for_reply, f"❌ Error: Python interpreter '{python_exe}' not found.")
             if log_file and not log_file.closed: log_file.close()
             if script_key in bot_scripts: del bot_scripts[script_key]
        except Exception as e:
            if log_file and not log_file.closed: log_file.close()
            error_msg = f"❌ Error starting Python script '{file_name}': {str(e)}"
            logger.error(error_msg, exc_info=True)
            bot.reply_to(message_obj_for_reply, error_msg)
            if process and process.poll() is None:
                 logger.warning(f"Killing potentially started Python process {process.pid} for {script_key}")
                 kill_process_tree({'process': process, 'log_file': log_file, 'script_key': script_key})
            if script_key in bot_scripts: del bot_scripts[script_key]
    except Exception as e:
        error_msg = f"❌ Unexpected error running Python script '{file_name}': {str(e)}"
        logger.error(error_msg, exc_info=True)
        bot.reply_to(message_obj_for_reply, error_msg)
        if script_key in bot_scripts:
             logger.warning(f"Cleaning up {script_key} due to error in run_script.")
             kill_process_tree(bot_scripts[script_key])
             del bot_scripts[script_key]

def run_js_script(script_path, script_owner_id, user_folder, file_name, message_obj_for_reply, attempt=1):
    """Run JS script. script_owner_id is used for the script_key. message_obj_for_reply is for sending feedback."""
    max_attempts = 10  # Allows auto-installing several different missing npm modules one by one
    if attempt > max_attempts:
        bot.reply_to(message_obj_for_reply, f"❌ '{file_name}' still failing after auto-installing {max_attempts - 1} missing module(s). Check logs — some dependency may not be npm-installable under the same name.")
        return

    script_key = f"{script_owner_id}_{file_name}"
    logger.info(f"Attempt {attempt} to run JS script: {script_path} (Key: {script_key}) for user {script_owner_id}")

    try:
        if not os.path.exists(script_path):
             bot.reply_to(message_obj_for_reply, f"❌ Error: Script '{file_name}' not found at '{script_path}'!")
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
                check_proc = subprocess.Popen(check_command, cwd=user_folder, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding='utf-8', errors='ignore', env=load_user_env(user_folder))
                stdout, stderr = check_proc.communicate(timeout=5)
                return_code = check_proc.returncode
                logger.info(f"JS Pre-check early. RC: {return_code}. Stderr: {stderr[:200]}...")
                if return_code != 0 and stderr:
                    match_js = re.search(r"Cannot find module '(.+?)'", stderr)
                    if match_js:
                        module_name = match_js.group(1).strip().strip("'\"")
                        if not module_name.startswith('.') and not module_name.startswith('/'):
                             logger.info(f"Detected missing Node module: {module_name}")
                             if attempt_install_npm(module_name, user_folder, message_obj_for_reply):
                                 logger.info(f"NPM Install OK for {module_name}. Retrying run_js_script...")
                                 bot.reply_to(message_obj_for_reply, f"🔄 NPM Install successful. Retrying '{file_name}'...")
                                 time.sleep(2)
                                 threading.Thread(target=run_js_script, args=(script_path, script_owner_id, user_folder, file_name, message_obj_for_reply, attempt + 1)).start()
                                 return
                             else:
                                 bot.reply_to(message_obj_for_reply, f"❌ NPM Install failed. Cannot run '{file_name}'.")
                                 return
                        else: logger.info(f"Skipping npm install for relative/core: {module_name}")
                    # Show the tail (not head) since Node's real error is usually the last
                    # lines of the stack. Sized close to Telegram's ~4096 char message limit.
                    error_summary = stderr[-3500:]
                    if len(stderr) > 3500:
                        error_summary = "...(truncated)...\n" + error_summary
                    bot.reply_to(message_obj_for_reply, f"❌ Error in JS script pre-check for '{file_name}':\n```\n{error_summary}\n```\nFix script or install manually.", parse_mode='Markdown')
                    return
            except subprocess.TimeoutExpired:
                logger.info("JS Pre-check timed out (>5s), imports likely OK. Killing check process.")
                if check_proc and check_proc.poll() is None: check_proc.kill(); check_proc.communicate()
                logger.info("JS Check process killed. Proceeding to long run.")
            except FileNotFoundError:
                 error_msg = "❌ Error: 'node' not found. Ensure Node.js is installed for JS files."
                 logger.error(error_msg)
                 bot.reply_to(message_obj_for_reply, error_msg)
                 return
            except Exception as e:
                 logger.error(f"Error in JS pre-check for {script_key}: {e}", exc_info=True)
                 bot.reply_to(message_obj_for_reply, f"❌ Unexpected error in JS pre-check for '{file_name}': {e}")
                 return
            finally:
                 if check_proc and check_proc.poll() is None:
                     logger.warning(f"JS Check process {check_proc.pid} still running. Killing.")
                     check_proc.kill(); check_proc.communicate()

        # SAFETY: never run two instances of the same script at once, and never
        # let a stale session file from a previous deploy get reused.
        stop_existing_script(script_key)
        cleanup_stale_sessions(user_folder)

        logger.info(f"Starting long-running JS process for {script_key}")
        log_file_path = os.path.join(user_folder, f"{os.path.splitext(file_name)[0]}.log")
        log_file = None; process = None
        try: log_file = open(log_file_path, 'w', encoding='utf-8', errors='ignore')
        except Exception as e:
            logger.error(f"Failed to open log file '{log_file_path}' for JS script {script_key}: {e}", exc_info=True)
            bot.reply_to(message_obj_for_reply, f"❌ Failed to open log file '{log_file_path}': {e}")
            return
        try:
            startupinfo = None; creationflags = 0
            if os.name == 'nt':
                 startupinfo = subprocess.STARTUPINFO(); startupinfo.dwFlags |= subprocess.STARTF_USESHOWWINDOW
                 startupinfo.wShowWindow = subprocess.SW_HIDE
            process = subprocess.Popen(
                ['node', script_path], cwd=user_folder, stdout=log_file, stderr=log_file,
                stdin=subprocess.PIPE, startupinfo=startupinfo, creationflags=creationflags,
                encoding='utf-8', errors='ignore', env=load_user_env(user_folder),
                preexec_fn=_limit_hosted_process_resources if os.name != 'nt' else None
            )
            logger.info(f"Started JS process {process.pid} for {script_key}")
            bot_scripts[script_key] = {
                'process': process, 'log_file': log_file, 'file_name': file_name,
                'chat_id': message_obj_for_reply.chat.id, # Chat ID for potential future direct replies
                'script_owner_id': script_owner_id, # Actual owner of the script
                'start_time': datetime.now(), 'user_folder': user_folder, 'type': 'js', 'script_key': script_key
            }
            bot.reply_to(message_obj_for_reply, f"✅ JS script '{file_name}' started! (PID: {process.pid}) (For User: {script_owner_id})")
        except FileNotFoundError:
             error_msg = "❌ Error: 'node' not found for long run. Ensure Node.js is installed."
             logger.error(error_msg)
             if log_file and not log_file.closed: log_file.close()
             bot.reply_to(message_obj_for_reply, error_msg)
             if script_key in bot_scripts: del bot_scripts[script_key]
        except Exception as e:
            if log_file and not log_file.closed: log_file.close()
            error_msg = f"❌ Error starting JS script '{file_name}': {str(e)}"
            logger.error(error_msg, exc_info=True)
            bot.reply_to(message_obj_for_reply, error_msg)
            if process and process.poll() is None:
                 logger.warning(f"Killing potentially started JS process {process.pid} for {script_key}")
                 kill_process_tree({'process': process, 'log_file': log_file, 'script_key': script_key})
            if script_key in bot_scripts: del bot_scripts[script_key]
    except Exception as e:
        error_msg = f"❌ Unexpected error running JS script '{file_name}': {str(e)}"
        logger.error(error_msg, exc_info=True)
        bot.reply_to(message_obj_for_reply, error_msg)
        if script_key in bot_scripts:
             logger.warning(f"Cleaning up {script_key} due to error in run_js_script.")
             kill_process_tree(bot_scripts[script_key])
             del bot_scripts[script_key]

# --- Map Telegram import names to actual PyPI package names ---
TELEGRAM_MODULES = {
    # Main Bot Frameworks
    'telebot': 'pyTelegramBotAPI',
    'telegram': 'python-telegram-bot',
    'python_telegram_bot': 'python-telegram-bot',
    'aiogram': 'aiogram',
    'pyrogram': 'pyrogram',
    'telethon': 'telethon',
    'telethon.sync': 'telethon', # Handle specific imports
    'from telethon.sync import telegramclient': 'telethon', # Example

    # Additional Libraries (add more specific mappings if import name differs)
    'telepot': 'telepot',
    'pytg': 'pytg',
    'tgcrypto': 'tgcrypto',
    'telegram_upload': 'telegram-upload',
    'telegram_send': 'telegram-send',
    'telegram_text': 'telegram-text',

    # MTProto & Low-Level
    'mtproto': 'telegram-mtproto', # Example, check actual package name
    'tl': 'telethon',  # Part of Telethon, install 'telethon'

    # Utilities & Helpers (examples, verify package names)
    'telegram_utils': 'telegram-utils',
    'telegram_logger': 'telegram-logger',
    'telegram_handlers': 'python-telegram-handlers',

    # Database Integrations (examples)
    'telegram_redis': 'telegram-redis',
    'telegram_sqlalchemy': 'telegram-sqlalchemy',

    # Payment & E-commerce (examples)
    'telegram_payment': 'telegram-payment',
    'telegram_shop': 'telegram-shop-sdk',

    # Testing & Debugging (examples)
    'pytest_telegram': 'pytest-telegram',
    'telegram_debug': 'telegram-debug',

    # Scraping & Analytics (examples)
    'telegram_scraper': 'telegram-scraper',
    'telegram_analytics': 'telegram-analytics',

    # NLP & AI (examples)
    'telegram_nlp': 'telegram-nlp-toolkit',
    'telegram_ai': 'telegram-ai', # Assuming this exists

    # Web & API Integration (examples)
    'telegram_api': 'telegram-api-client',
    'telegram_web': 'telegram-web-integration',

    # Gaming & Interactive (examples)
    'telegram_games': 'telegram-games',
    'telegram_quiz': 'telegram-quiz-bot',

    # File & Media Handling (examples)
    'telegram_ffmpeg': 'telegram-ffmpeg',
    'telegram_media': 'telegram-media-utils',

    # Security & Encryption (examples)
    'telegram_2fa': 'telegram-twofa',
    'telegram_crypto': 'telegram-crypto-bot',

    # Localization & i18n (examples)
    'telegram_i18n': 'telegram-i18n',
    'telegram_translate': 'telegram-translate',

    # Common non-telegram examples
    'bs4': 'beautifulsoup4',
    'requests': 'requests',
    'pillow': 'Pillow', # Note the capitalization difference
    'cv2': 'opencv-python', # Common import name for OpenCV
    'yaml': 'PyYAML',
    'dotenv': 'python-dotenv',
    'dateutil': 'python-dateutil',
    'pandas': 'pandas',
    'numpy': 'numpy',
    'flask': 'Flask',
    'django': 'Django',
    'sqlalchemy': 'SQLAlchemy',
    'asyncio': None, # Core module, should not be installed
    'json': None,    # Core module
    'datetime': None,# Core module
    'os': None,      # Core module
    'sys': None,     # Core module
    're': None,      # Core module
    'time': None,    # Core module
    'math': None,    # Core module
    'random': None,  # Core module
    'logging': None, # Core module
    'threading': None,# Core module
    'subprocess':None,# Core module
    'zipfile':None,  # Core module
    'tempfile':None, # Core module
    'shutil':None,   # Core module
    'sqlite3':None,  # Core module
    'psutil': 'psutil',
    'atexit': None,  # Core module
    'pymongo': 'pymongo',
    'dns': 'dnspython',
    'motor': 'motor',

}
# --- End Automatic Package Installation & Script Running ---


# --- Database Operations ---
DB_LOCK = threading.Lock() 

def save_user_file(user_id, file_name, file_type='py'):
    with DB_LOCK:
        try:
            user_files_col.update_one(
                {'user_id': user_id, 'file_name': file_name},
                {'$set': {'user_id': user_id, 'file_name': file_name, 'file_type': file_type}},
                upsert=True
            )
            if user_id not in user_files: user_files[user_id] = []
            user_files[user_id] = [(fn, ft) for fn, ft in user_files[user_id] if fn != file_name]
            user_files[user_id].append((file_name, file_type))
            logger.info(f"Saved file '{file_name}' ({file_type}) for user {user_id}")
        except PyMongoError as e: logger.error(f"❌ MongoDB error saving file for user {user_id}, {file_name}: {e}")
        except Exception as e: logger.error(f"❌ Unexpected error saving file for {user_id}, {file_name}: {e}", exc_info=True)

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
            subscriptions_col.update_one(
                {'_id': user_id},
                {'$set': {'expiry': expiry_str}},
                upsert=True
            )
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
    markup = types.InlineKeyboardMarkup(row_width=2)
    buttons = [
        types.InlineKeyboardButton('📢 Updates Channel', url=_tg_link(UPDATE_CHANNEL)),
        types.InlineKeyboardButton('📤 Upload File', callback_data='upload'),
        types.InlineKeyboardButton('📂 Check Files', callback_data='check_files'),
        types.InlineKeyboardButton('⚡ Bot Speed', callback_data='speed'),
        types.InlineKeyboardButton('📞 Contact Owner', url=_tg_link(YOUR_USERNAME))
    ]

    if user_id in admin_ids:
        admin_buttons = [
            types.InlineKeyboardButton('💳 Subscriptions', callback_data='subscription'), #0
            types.InlineKeyboardButton('📊 Statistics', callback_data='stats'), #1
            types.InlineKeyboardButton('🔒 Lock Bot' if not bot_locked else '🔓 Unlock Bot', #2
                                     callback_data='lock_bot' if not bot_locked else 'unlock_bot'),
            types.InlineKeyboardButton('📢 Broadcast', callback_data='broadcast'), #3
            types.InlineKeyboardButton('👑 Admin Panel', callback_data='admin_panel'), #4
            types.InlineKeyboardButton('🟢 Run All User Scripts', callback_data='run_all_scripts') #5
        ]
        markup.add(buttons[0]) # Updates
        markup.add(buttons[1], buttons[2]) # Upload, Check Files
        markup.add(buttons[3], admin_buttons[0]) # Speed, Subscriptions
        markup.add(admin_buttons[1], admin_buttons[3]) # Stats, Broadcast
        markup.add(admin_buttons[2], admin_buttons[5]) # Lock Bot, Run All Scripts
        markup.add(admin_buttons[4]) # Admin Panel
        markup.add(buttons[4]) # Contact
    else:
        markup.add(buttons[0])
        markup.add(buttons[1], buttons[2])
        markup.add(buttons[3])
        markup.add(types.InlineKeyboardButton('📊 Statistics', callback_data='stats')) # Allow non-admins to see stats too
        markup.add(buttons[4])
    return markup

def create_reply_keyboard_main_menu(user_id):
    markup = types.ReplyKeyboardMarkup(resize_keyboard=True, row_width=2)
    layout_to_use = ADMIN_COMMAND_BUTTONS_LAYOUT_USER_SPEC if user_id in admin_ids else COMMAND_BUTTONS_LAYOUT_USER_SPEC
    for row_buttons_text in layout_to_use:
        markup.add(*[types.KeyboardButton(text) for text in row_buttons_text])
    return markup

def create_control_buttons(script_owner_id, file_name, is_running=True): # Parameter renamed
    markup = types.InlineKeyboardMarkup(row_width=2)
    # Callbacks use script_owner_id
    if is_running:
        markup.row(
            types.InlineKeyboardButton("🔴 Stop", callback_data=f'stop_{script_owner_id}_{file_name}'),
            types.InlineKeyboardButton("🔄 Restart", callback_data=f'restart_{script_owner_id}_{file_name}')
        )
        markup.row(
            types.InlineKeyboardButton("🗑️ Delete", callback_data=f'delete_{script_owner_id}_{file_name}'),
            types.InlineKeyboardButton("📜 Logs", callback_data=f'logs_{script_owner_id}_{file_name}')
        )
    else:
        markup.row(
            types.InlineKeyboardButton("🟢 Start", callback_data=f'start_{script_owner_id}_{file_name}'),
            types.InlineKeyboardButton("🗑️ Delete", callback_data=f'delete_{script_owner_id}_{file_name}')
        )
        markup.row(
            types.InlineKeyboardButton("📜 View Logs", callback_data=f'logs_{script_owner_id}_{file_name}')
        )
    markup.add(types.InlineKeyboardButton("🔙 Back to Files", callback_data='check_files'))
    return markup

def create_admin_panel():
    markup = types.InlineKeyboardMarkup(row_width=2)
    markup.row(
        types.InlineKeyboardButton('➕ Add Admin', callback_data='add_admin'),
        types.InlineKeyboardButton('➖ Remove Admin', callback_data='remove_admin')
    )
    markup.row(types.InlineKeyboardButton('📋 List Admins', callback_data='list_admins'))
    markup.row(types.InlineKeyboardButton('🔙 Back to Main', callback_data='back_to_main'))
    return markup

def create_subscription_menu():
    markup = types.InlineKeyboardMarkup(row_width=2)
    markup.row(
        types.InlineKeyboardButton('➕ Add Subscription', callback_data='add_subscription'),
        types.InlineKeyboardButton('➖ Remove Subscription', callback_data='remove_subscription')
    )
    markup.row(types.InlineKeyboardButton('🔍 Check Subscription', callback_data='check_subscription'))
    markup.row(types.InlineKeyboardButton('🔙 Back to Main', callback_data='back_to_main'))
    return markup
# --- End Menu Creation ---

# --- File Handling ---
def install_requirements_file(req_path, message, script_key):
    """Installs each line of a requirements.txt one at a time via
    install_package_smart: lines that don't conflict with anything another
    bot already needs go into the SHARED environment (reused by everyone);
    only genuinely conflicting lines fall back to this bot's own small
    override venv. Returns True if every line installed successfully."""
    try:
        bot.reply_to(message, "🔄 Installing Python deps from `requirements.txt`...")
        with open(req_path, 'r', encoding='utf-8', errors='ignore') as f:
            lines = [l.strip() for l in f if l.strip() and not l.strip().startswith('#')]
        all_ok = True
        failed_lines = []
        for line in lines:
            ok, log = install_package_smart(line, script_key, message, notify_venv=True)
            if not ok:
                all_ok = False
                failed_lines.append((line, log))
                logger.error(f"requirements.txt line failed for {script_key}: '{line}'\n{log}")
        if all_ok:
            bot.reply_to(message, "✅ Python deps from `requirements.txt` installed.")
            return True
        else:
            summary = "\n".join(f"- `{l}`" for l, _ in failed_lines)
            error_msg = f"❌ Some dependencies from `requirements.txt` failed to install:\n{summary}"
            if len(error_msg) > 4000: error_msg = error_msg[:4000] + "\n... (truncated)"
            bot.reply_to(message, error_msg, parse_mode='Markdown')
            return False
    except Exception as e:
        error_msg = f"❌ Unexpected error installing Python deps: {e}"
        logger.error(error_msg, exc_info=True)
        bot.reply_to(message, error_msg)
        return False

# --- Single-file upload follow-up: optional requirements.txt + config.py + env vars ---
def _skip_markup(callback_data):
    markup = types.InlineKeyboardMarkup()
    markup.add(types.InlineKeyboardButton('⏭ Skip', callback_data=callback_data))
    return markup

def prompt_upload_requirements(message, script_owner_id, user_folder, file_name, file_ext):
    msg = bot.reply_to(
        message,
        "📦 Ab is bot ka `requirements.txt` bhejo, ya niche Skip dabao / `/skip` type karo agar iski zaroorat nahi.",
        parse_mode='Markdown',
        reply_markup=_skip_markup(f'skipreq_{script_owner_id}_{file_name}')
    )
    bot.register_next_step_handler(
        msg, process_upload_requirements, script_owner_id, user_folder, file_name, file_ext
    )

def process_upload_requirements(message, script_owner_id, user_folder, file_name, file_ext):
    if message.content_type == 'document' and message.document.file_name and message.document.file_name.lower() == 'requirements.txt':
        try:
            file_info = bot.get_file(message.document.file_id)
            content = bot.download_file(file_info.file_path)
            req_path = os.path.join(user_folder, 'requirements.txt')
            with open(req_path, 'wb') as f:
                f.write(content)
            logger.info(f"Saved requirements.txt for {script_owner_id} ({file_name}) at {req_path}")
            script_key = f"{script_owner_id}_{file_name}"
            install_requirements_file(req_path, message, script_key)
        except Exception as e:
            logger.error(f"Error saving/installing requirements.txt for {script_owner_id}: {e}", exc_info=True)
            bot.reply_to(message, f"❌ requirements.txt handle karne mein error: {e}")
    elif message.text and message.text.strip().lower() == '/skip':
        logger.info(f"User {script_owner_id} skipped requirements.txt for {file_name}")
    else:
        msg = bot.reply_to(
            message, "⚠️ Sirf `requirements.txt` naam ki file bhejo, ya Skip dabao / `/skip` type karo.",
            parse_mode='Markdown', reply_markup=_skip_markup(f'skipreq_{script_owner_id}_{file_name}')
        )
        bot.register_next_step_handler(msg, process_upload_requirements, script_owner_id, user_folder, file_name, file_ext)
        return
    prompt_upload_config(message, script_owner_id, user_folder, file_name, file_ext)

def skip_requirements_callback(call):
    _, script_owner_id_str, file_name = call.data.split('_', 2)
    script_owner_id = int(script_owner_id_str)
    file_ext = os.path.splitext(file_name)[1].lower()
    user_folder = get_user_folder(script_owner_id)
    bot.answer_callback_query(call.id, "Skipped requirements.txt")
    try: bot.edit_message_reply_markup(call.message.chat.id, call.message.message_id, reply_markup=None)
    except Exception: pass
    # The earlier prompt's register_next_step_handler is still pending (a button
    # tap isn't a message, so it never got consumed) -- clear it or it'll fire
    # again on the user's *next* message alongside whatever we register below.
    bot.clear_step_handler_by_chat_id(call.message.chat.id)
    logger.info(f"User {script_owner_id} skipped requirements.txt (button) for {file_name}")
    prompt_upload_config(call.message, script_owner_id, user_folder, file_name, file_ext)

def prompt_upload_config(message, script_owner_id, user_folder, file_name, file_ext):
    msg = bot.reply_to(
        message,
        "⚙️ Ab is bot ka `config.py` bhejo, ya niche Skip dabao / `/skip` type karo agar iski zaroorat nahi.",
        parse_mode='Markdown',
        reply_markup=_skip_markup(f'skipcfg_{script_owner_id}_{file_name}')
    )
    bot.register_next_step_handler(
        msg, process_upload_config, script_owner_id, user_folder, file_name, file_ext
    )

def process_upload_config(message, script_owner_id, user_folder, file_name, file_ext):
    if message.content_type == 'document' and message.document.file_name and message.document.file_name.lower() == 'config.py':
        try:
            file_info = bot.get_file(message.document.file_id)
            content = bot.download_file(file_info.file_path)
            config_path = os.path.join(user_folder, 'config.py')
            with open(config_path, 'wb') as f:
                f.write(content)
            logger.info(f"Saved config.py for {script_owner_id} ({file_name}) at {config_path}")
            bot.reply_to(message, "✅ `config.py` save ho gayi.", parse_mode='Markdown')
        except Exception as e:
            logger.error(f"Error saving config.py for {script_owner_id}: {e}", exc_info=True)
            bot.reply_to(message, f"❌ config.py handle karne mein error: {e}")
    elif message.text and message.text.strip().lower() == '/skip':
        logger.info(f"User {script_owner_id} skipped config.py for {file_name}")
    else:
        msg = bot.reply_to(
            message, "⚠️ Sirf `config.py` naam ki file bhejo, ya Skip dabao / `/skip` type karo.",
            parse_mode='Markdown', reply_markup=_skip_markup(f'skipcfg_{script_owner_id}_{file_name}')
        )
        bot.register_next_step_handler(msg, process_upload_config, script_owner_id, user_folder, file_name, file_ext)
        return
    prompt_upload_env(message, script_owner_id, user_folder, file_name, file_ext)

def skip_config_callback(call):
    _, script_owner_id_str, file_name = call.data.split('_', 2)
    script_owner_id = int(script_owner_id_str)
    file_ext = os.path.splitext(file_name)[1].lower()
    user_folder = get_user_folder(script_owner_id)
    bot.answer_callback_query(call.id, "Skipped config.py")
    try: bot.edit_message_reply_markup(call.message.chat.id, call.message.message_id, reply_markup=None)
    except Exception: pass
    bot.clear_step_handler_by_chat_id(call.message.chat.id)
    logger.info(f"User {script_owner_id} skipped config.py (button) for {file_name}")
    prompt_upload_env(call.message, script_owner_id, user_folder, file_name, file_ext)

def prompt_upload_env(message, script_owner_id, user_folder, file_name, file_ext):
    msg = bot.reply_to(
        message,
        "🔑 Ab agar is bot ke liye env variables set karne hain to `KEY=VALUE` (ek line mein ek) bhejo, "
        "ya niche Skip dabao / `/skip` type karo.\n\nExample:\n```\nBOT_TOKEN=123:abc\nMONGO_URI=mongodb+srv://...\n```",
        parse_mode='Markdown',
        reply_markup=_skip_markup(f'skipenv_{script_owner_id}_{file_name}')
    )
    bot.register_next_step_handler(
        msg, process_upload_env, script_owner_id, user_folder, file_name, file_ext
    )

def process_upload_env(message, script_owner_id, user_folder, file_name, file_ext):
    if message.text and message.text.strip().lower() == '/skip':
        logger.info(f"User {script_owner_id} skipped env vars for {file_name}")
    elif message.text and '=' in message.text:
        try:
            lines = [l.strip() for l in message.text.strip().splitlines() if l.strip() and '=' in l]
            env_path = os.path.join(user_folder, '.env')
            with open(env_path, 'w', encoding='utf-8') as f:
                f.write('\n'.join(lines) + '\n')
            # SECURITY: .env holds secrets (tokens, DB URIs) for the hosted bot --
            # restrict it to owner read/write only (0600) so it isn't world-readable
            # on the shared host filesystem.
            try:
                os.chmod(env_path, 0o600)
            except Exception as e:
                logger.warning(f"Could not chmod .env for {script_owner_id}: {e}")
            logger.info(f"Saved {len(lines)} env var(s) for {script_owner_id} ({file_name}) at {env_path}")
            bot.reply_to(message, f"✅ {len(lines)} env variable(s) saved.")
            # Best-effort: delete the user's message containing raw secrets from
            # chat history so it doesn't linger in plain sight in the Telegram chat.
            try:
                bot.delete_message(message.chat.id, message.message_id)
            except Exception:
                pass
        except Exception as e:
            logger.error(f"Error saving .env for {script_owner_id}: {e}", exc_info=True)
            bot.reply_to(message, f"❌ Env variables save karne mein error: {e}")
    else:
        msg = bot.reply_to(
            message, "⚠️ `KEY=VALUE` format mein bhejo (ek line mein ek), ya Skip dabao / `/skip` type karo.",
            parse_mode='Markdown', reply_markup=_skip_markup(f'skipenv_{script_owner_id}_{file_name}')
        )
        bot.register_next_step_handler(msg, process_upload_env, script_owner_id, user_folder, file_name, file_ext)
        return
    _finish_upload_and_start(message, script_owner_id, user_folder, file_name, file_ext)

def skip_env_callback(call):
    _, script_owner_id_str, file_name = call.data.split('_', 2)
    script_owner_id = int(script_owner_id_str)
    file_ext = os.path.splitext(file_name)[1].lower()
    user_folder = get_user_folder(script_owner_id)
    bot.answer_callback_query(call.id, "Skipped env variables")
    try: bot.edit_message_reply_markup(call.message.chat.id, call.message.message_id, reply_markup=None)
    except Exception: pass
    bot.clear_step_handler_by_chat_id(call.message.chat.id)
    logger.info(f"User {script_owner_id} skipped env vars (button) for {file_name}")
    _finish_upload_and_start(call.message, script_owner_id, user_folder, file_name, file_ext)

def _finish_upload_and_start(message_obj_for_reply, script_owner_id, user_folder, file_name, file_ext):
    # Safety net: whichever path got here (typed /skip, sent a valid file/env,
    # or tapped Skip), make sure no stray pending handler is left over for this
    # chat before we're done with the wizard.
    try: bot.clear_step_handler_by_chat_id(message_obj_for_reply.chat.id)
    except Exception: pass
    script_path = os.path.join(user_folder, file_name)
    bot.reply_to(message_obj_for_reply, f"🚀 `{file_name}` start ho raha hai...", parse_mode='Markdown')
    if file_ext == '.py':
        handle_py_file(script_path, script_owner_id, user_folder, file_name, message_obj_for_reply)
    elif file_ext == '.js':
        handle_js_file(script_path, script_owner_id, user_folder, file_name, message_obj_for_reply)
# --- End Single-file upload follow-up ---

def handle_zip_file(downloaded_file_content, file_name_zip, message):
    user_id = message.from_user.id
    # chat_id = message.chat.id # script_owner_id (user_id here) will be used for script key context
    user_folder = get_user_folder(user_id)
    temp_dir = None 
    try:
        temp_dir = tempfile.mkdtemp(prefix=f"user_{user_id}_zip_")
        logger.info(f"Temp dir for zip: {temp_dir}")
        zip_path = os.path.join(temp_dir, file_name_zip)
        with open(zip_path, 'wb') as new_file: new_file.write(downloaded_file_content)
        with zipfile.ZipFile(zip_path, 'r') as zip_ref:
            for member in zip_ref.infolist():
                member_path = os.path.abspath(os.path.join(temp_dir, member.filename))
                if not member_path.startswith(os.path.abspath(temp_dir)):
                    raise zipfile.BadZipFile(f"Zip has unsafe path: {member.filename}")
            zip_ref.extractall(temp_dir)
            logger.info(f"Extracted zip to {temp_dir}")

        # GitHub's zip archives (and many others) wrap everything in one root
        # folder (e.g. "my-repo-main/"). Flatten it so file discovery below,
        # which expects scripts at the top level, still works. Some repos
        # nest another folder or two beyond that (e.g. "repo-main/src/"), so
        # keep flattening as long as temp_dir contains exactly one directory
        # and nothing else.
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

        # If no entry script sits at the top level (e.g. the repo keeps its
        # code in a subfolder like "src/" or "bot/" alongside other things
        # such as docs/, .github/, etc.), search the whole tree for one and
        # promote that subfolder's contents up to the top level instead.
        if not py_files and not js_files:
            preferred_names = ('main.py', 'bot.py', 'app.py', 'index.js', 'main.js', 'bot.js', 'app.js')
            best_match = None  # (priority, path) -- lower priority = better
            for root, dirs, files in os.walk(temp_dir):
                dirs[:] = [d for d in dirs if not d.startswith('.') and d not in ('__pycache__', 'node_modules')]
                for f in files:
                    full_path = os.path.join(root, f)
                    if f in preferred_names:
                        priority = preferred_names.index(f)
                    elif f.endswith('.py') or f.endswith('.js'):
                        priority = len(preferred_names)  # any other script, lowest priority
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

        # Determine the main script FIRST (before installing deps) so we know
        # which script_key to build/use an isolated venv for.
        main_script_name = None; file_type = None
        preferred_py = ['main.py', 'bot.py', 'app.py']; preferred_js = ['index.js', 'main.js', 'bot.js', 'app.js']
        for p in preferred_py:
            if p in py_files: main_script_name = p; file_type = 'py'; break
        if not main_script_name:
             for p in preferred_js:
                 if p in js_files: main_script_name = p; file_type = 'js'; break
        if not main_script_name:
            if py_files: main_script_name = py_files[0]; file_type = 'py'
            elif js_files: main_script_name = js_files[0]; file_type = 'js'
        if not main_script_name:
            bot.reply_to(message, "❌ No `.py` or `.js` script found in archive!"); return

        if req_file:
            req_path = os.path.join(temp_dir, req_file)
            logger.info(f"requirements.txt found, installing: {req_path}")
            # Shared-by-default: install into the global environment where
            # possible, reusing whatever other bots already installed; only
            # fall back to a per-bot override venv on a genuine conflict
            # (e.g. pyrogram vs pyrofork).
            zip_script_key = f"{user_id}_{main_script_name}"
            if not install_requirements_file(req_path, message, zip_script_key):
                return

        if pkg_json:
            logger.info(f"package.json found, npm install in: {temp_dir}")
            bot.reply_to(message, f"🔄 Installing Node deps from `{pkg_json}`...")
            try:
                command = ['npm', 'install']
                result = subprocess.run(command, capture_output=True, text=True, check=True, cwd=temp_dir, encoding='utf-8', errors='ignore')
                logger.info(f"npm install OK. Output:\n{result.stdout}")
                bot.reply_to(message, f"✅ Node deps from `{pkg_json}` installed.")
            except FileNotFoundError:
                bot.reply_to(message, "❌ 'npm' not found. Cannot install Node deps."); return 
            except subprocess.CalledProcessError as e:
                error_msg = f"❌ Failed to install Node deps from `{pkg_json}`.\nLog:\n```\n{e.stderr or e.stdout}\n```"
                logger.error(error_msg)
                if len(error_msg) > 4000: error_msg = error_msg[:4000] + "\n... (Log truncated)"
                bot.reply_to(message, error_msg, parse_mode='Markdown'); return
            except Exception as e:
                 error_msg = f"❌ Unexpected error installing Node deps: {e}"
                 logger.error(error_msg, exc_info=True); bot.reply_to(message, error_msg); return

        logger.info(f"Moving extracted files from {temp_dir} to {user_folder}")
        moved_count = 0
        for item_name in os.listdir(temp_dir):
            src_path = os.path.join(temp_dir, item_name)
            dest_path = os.path.join(user_folder, item_name)
            if os.path.isdir(dest_path): shutil.rmtree(dest_path)
            elif os.path.exists(dest_path): os.remove(dest_path)
            shutil.move(src_path, dest_path); moved_count +=1
        logger.info(f"Moved {moved_count} items to {user_folder}")

        save_user_file(user_id, main_script_name, file_type)
        logger.info(f"Saved main script '{main_script_name}' ({file_type}) for {user_id} from zip.")
        main_script_path = os.path.join(user_folder, main_script_name)
        bot.reply_to(message, f"✅ Files extracted. Starting main script: `{main_script_name}`...", parse_mode='Markdown')

        # Use user_id as script_owner_id for script key context
        if file_type == 'py':
             threading.Thread(target=run_script, args=(main_script_path, user_id, user_folder, main_script_name, message)).start()
        elif file_type == 'js':
             threading.Thread(target=run_js_script, args=(main_script_path, user_id, user_folder, main_script_name, message)).start()

    except zipfile.BadZipFile as e:
        logger.error(f"Bad zip file from {user_id}: {e}")
        bot.reply_to(message, f"❌ Error: Invalid/corrupted ZIP. {e}")
    except Exception as e:
        logger.error(f"❌ Error processing zip for {user_id}: {e}", exc_info=True)
        bot.reply_to(message, f"❌ Error processing zip: {str(e)}")
    finally:
        if temp_dir and os.path.exists(temp_dir):
            try: shutil.rmtree(temp_dir); logger.info(f"Cleaned temp dir: {temp_dir}")
            except Exception as e: logger.error(f"Failed to clean temp dir {temp_dir}: {e}", exc_info=True)

def handle_js_file(file_path, script_owner_id, user_folder, file_name, message):
    try:
        save_user_file(script_owner_id, file_name, 'js')
        threading.Thread(target=run_js_script, args=(file_path, script_owner_id, user_folder, file_name, message)).start()
    except Exception as e:
        logger.error(f"❌ Error processing JS file {file_name} for {script_owner_id}: {e}", exc_info=True)
        bot.reply_to(message, f"❌ Error processing JS file: {str(e)}")

def handle_py_file(file_path, script_owner_id, user_folder, file_name, message):
    try:
        save_user_file(script_owner_id, file_name, 'py')
        threading.Thread(target=run_script, args=(file_path, script_owner_id, user_folder, file_name, message)).start()
    except Exception as e:
        logger.error(f"❌ Error processing Python file {file_name} for {script_owner_id}: {e}", exc_info=True)
        bot.reply_to(message, f"❌ Error processing Python file: {str(e)}")
# --- End File Handling ---


# --- Logic Functions (called by commands and text handlers) ---
def _logic_send_welcome(message):
    user_id = message.from_user.id
    chat_id = message.chat.id
    user_name = message.from_user.first_name
    user_username = message.from_user.username

    logger.info(f"Welcome request from user_id: {user_id}, username: @{user_username}")

    if bot_locked and user_id not in admin_ids:
        bot.send_message(chat_id, "⚠️ Bot locked by admin. Try later.")
        return

    user_bio = "Could not fetch bio"; photo_file_id = None
    try: user_bio = bot.get_chat(user_id).bio or "No bio"
    except Exception: pass
    try:
        user_profile_photos = bot.get_user_profile_photos(user_id, limit=1)
        if user_profile_photos.photos: photo_file_id = user_profile_photos.photos[0][-1].file_id
    except Exception: pass

    if user_id not in active_users:
        add_active_user(user_id)
        try:
            owner_notification = (f"🎉 New user!\n👤 Name: {user_name}\n✳️ User: @{user_username or 'N/A'}\n"
                                  f"🆔 ID: `{user_id}`\n📝 Bio: {user_bio}")
            bot.send_message(OWNER_ID, owner_notification, parse_mode='Markdown')
            if photo_file_id: bot.send_photo(OWNER_ID, photo_file_id, caption=f"Pic of new user {user_id}")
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
        else: user_status = "🆓 Free User (Expired Sub)"; remove_subscription_db(user_id) # Clean up expired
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
        if photo_file_id: bot.send_photo(chat_id, photo_file_id)
        bot.send_message(chat_id, welcome_msg_text, reply_markup=main_reply_markup, parse_mode='Markdown')
    except Exception as e:
        logger.error(f"Error sending welcome to {user_id}: {e}", exc_info=True)
        try: bot.send_message(chat_id, welcome_msg_text, reply_markup=main_reply_markup, parse_mode='Markdown') # Fallback without photo
        except Exception as fallback_e: logger.error(f"Fallback send_message failed for {user_id}: {fallback_e}")

def _logic_updates_channel(message):
    markup = types.InlineKeyboardMarkup()
    markup.add(types.InlineKeyboardButton('📢 Updates Channel', url=_tg_link(UPDATE_CHANNEL)))
    bot.reply_to(message, "Visit our Updates Channel:", reply_markup=markup)

def _logic_upload_file(message):
    user_id = message.from_user.id
    if bot_locked and user_id not in admin_ids:
        bot.reply_to(message, "⚠️ Bot locked by admin, cannot accept files.")
        return

    # Removed free_mode check, relies on get_user_file_limit and FREE_USER_LIMIT
    # Users need to be admin or subscribed to upload if FREE_USER_LIMIT is 0
    # For now, FREE_USER_LIMIT > 0, so free users can upload up to that limit.
    # If we want to restrict free users entirely, set FREE_USER_LIMIT to 0.
    # For this implementation, free users get FREE_USER_LIMIT.

    file_limit = get_user_file_limit(user_id)
    current_files = get_user_file_count(user_id)
    if current_files >= file_limit:
        limit_str = str(file_limit) if file_limit != float('inf') else "Unlimited"
        bot.reply_to(message, f"⚠️ File limit ({current_files}/{limit_str}) reached. Delete files first.")
        return
    bot.reply_to(message, "📤 Send your Python (`.py`), JS (`.js`), or ZIP (`.zip`) file — or just paste a public GitHub repo link (e.g. `https://github.com/owner/repo`).", parse_mode='Markdown')

def _logic_check_files(message):
    user_id = message.from_user.id
    # chat_id = message.chat.id # user_id will be used as script_owner_id for buttons
    user_files_list = user_files.get(user_id, [])
    if not user_files_list:
        bot.reply_to(message, "📂 Your files:\n\n(No files uploaded yet)")
        return
    markup = types.InlineKeyboardMarkup(row_width=1)
    for file_name, file_type in sorted(user_files_list):
        is_running = is_bot_running(user_id, file_name) # Use user_id for checking status
        status_icon = "🟢 Running" if is_running else "🔴 Stopped"
        btn_text = f"{file_name} ({file_type}) - {status_icon}"
        # Callback data includes user_id as script_owner_id
        markup.add(types.InlineKeyboardButton(btn_text, callback_data=f'file_{user_id}_{file_name}'))
    bot.reply_to(message, "📂 Your files:\nClick to manage.", reply_markup=markup, parse_mode='Markdown')

def _logic_bot_speed(message):
    user_id = message.from_user.id
    chat_id = message.chat.id
    start_time_ping = time.time()
    wait_msg = bot.reply_to(message, "🏃 Testing speed...")
    try:
        bot.send_chat_action(chat_id, 'typing')
        response_time = round((time.time() - start_time_ping) * 1000, 2)
        status = "🔓 Unlocked" if not bot_locked else "🔒 Locked"
        # mode = "💰 Free Mode: ON" if free_mode else "💸 Free Mode: OFF" # Removed free_mode
        if user_id == OWNER_ID: user_level = "👑 Owner"
        elif user_id in admin_ids: user_level = "🛡️ Admin"
        elif user_id in user_subscriptions and user_subscriptions[user_id].get('expiry', datetime.min) > datetime.now(): user_level = "⭐ Premium"
        else: user_level = "🆓 Free User"
        speed_msg = (f"⚡ Bot Speed & Status:\n\n⏱️ API Response Time: {response_time} ms\n"
                     f"🚦 Bot Status: {status}\n"
                     # f"模式 Mode: {mode}\n" # Removed
                     f"👤 Your Level: {user_level}")
        bot.edit_message_text(speed_msg, chat_id, wait_msg.message_id)
    except Exception as e:
        logger.error(f"Error during speed test (cmd): {e}", exc_info=True)
        bot.edit_message_text("❌ Error during speed test.", chat_id, wait_msg.message_id)

def _logic_contact_owner(message):
    markup = types.InlineKeyboardMarkup()
    markup.add(types.InlineKeyboardButton('📞 Contact Owner', url=_tg_link(YOUR_USERNAME)))
    bot.reply_to(message, "Click to contact Owner:", reply_markup=markup)

# --- Admin Logic Functions ---
def _logic_subscriptions_panel(message):
    if message.from_user.id not in admin_ids:
        bot.reply_to(message, "⚠️ Admin permissions required.")
        return
    bot.reply_to(message, "💳 Subscription Management\nUse inline buttons from /start or admin command menu.", reply_markup=create_subscription_menu())

def _logic_statistics(message):
    # No admin check here, allow all users but show admin-specific info if admin
    user_id = message.from_user.id
    total_users = len(active_users)
    total_files_records = sum(len(files) for files in user_files.values())

    running_bots_count = 0
    user_running_bots = 0

    for script_key_iter, script_info_iter in list(bot_scripts.items()):
        s_owner_id, _ = script_key_iter.split('_', 1) # Extract owner_id from key
        if is_bot_running(int(s_owner_id), script_info_iter['file_name']):
            running_bots_count += 1
            if int(s_owner_id) == user_id:
                user_running_bots +=1

    stats_msg_base = (f"📊 Bot Statistics:\n\n"
                      f"👥 Total Users: {total_users}\n"
                      f"📂 Total File Records: {total_files_records}\n"
                      f"🟢 Total Active Bots: {running_bots_count}\n")

    if user_id in admin_ids:
        # Real host resource usage (psutil) -- helps admins spot an overloaded
        # host before it starts crashing hosted bots.
        try:
            cpu_percent = psutil.cpu_percent(interval=0.3)
            mem = psutil.virtual_memory()
            disk = psutil.disk_usage(BASE_DIR)
            resource_msg = (
                f"\n🖥️ Host Resources:\n"
                f"  CPU: {cpu_percent}%\n"
                f"  RAM: {mem.percent}% ({mem.used // (1024*1024)}MB / {mem.total // (1024*1024)}MB)\n"
                f"  Disk: {disk.percent}% ({disk.used // (1024*1024*1024)}GB / {disk.total // (1024*1024*1024)}GB)\n"
            )
        except Exception as e:
            logger.warning(f"Failed to fetch host resource stats: {e}")
            resource_msg = "\n🖥️ Host Resources: unavailable\n"

        stats_msg_admin = (f"🔒 Bot Status: {'🔴 Locked' if bot_locked else '🟢 Unlocked'}\n"
                           # f"💰 Free Mode: {'✅ ON' if free_mode else '❌ OFF'}\n" # Removed
                           f"🤖 Your Running Bots: {user_running_bots}"
                           f"{resource_msg}")
        stats_msg = stats_msg_base + stats_msg_admin
    else:
        stats_msg = stats_msg_base + f"🤖 Your Running Bots: {user_running_bots}"

    bot.reply_to(message, stats_msg)


def _logic_broadcast_init(message):
    if message.from_user.id not in admin_ids:
        bot.reply_to(message, "⚠️ Admin permissions required.")
        return
    msg = bot.reply_to(message, "📢 Send message to broadcast to all active users.\n/cancel to abort.")
    bot.register_next_step_handler(msg, process_broadcast_message)

def _logic_toggle_lock_bot(message):
    if message.from_user.id not in admin_ids:
        bot.reply_to(message, "⚠️ Admin permissions required.")
        return
    global bot_locked
    bot_locked = not bot_locked
    status = "locked" if bot_locked else "unlocked"
    logger.warning(f"Bot {status} by Admin {message.from_user.id} via command/button.")
    bot.reply_to(message, f"🔒 Bot has been {status}.")

# def _logic_toggle_free_mode(message): # Removed
#     pass

def _logic_admin_panel(message):
    if message.from_user.id not in admin_ids:
        bot.reply_to(message, "⚠️ Admin permissions required.")
        return
    bot.reply_to(message, "👑 Admin Panel\nManage admins. Use inline buttons from /start or admin menu.",
                 reply_markup=create_admin_panel())

def _logic_run_all_scripts(message_or_call):
    if isinstance(message_or_call, telebot.types.Message):
        admin_user_id = message_or_call.from_user.id
        admin_chat_id = message_or_call.chat.id
        reply_func = lambda text, **kwargs: bot.reply_to(message_or_call, text, **kwargs)
        admin_message_obj_for_script_runner = message_or_call
    elif isinstance(message_or_call, telebot.types.CallbackQuery):
        admin_user_id = message_or_call.from_user.id
        admin_chat_id = message_or_call.message.chat.id
        bot.answer_callback_query(message_or_call.id)
        reply_func = lambda text, **kwargs: bot.send_message(admin_chat_id, text, **kwargs)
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

    # Use a copy of user_files keys and values to avoid modification issues during iteration
    all_user_files_snapshot = dict(user_files)

    for target_user_id, files_for_user in all_user_files_snapshot.items():
        if not files_for_user: continue
        attempted_users += 1
        logger.info(f"Processing scripts for user {target_user_id}...")
        user_folder = get_user_folder(target_user_id)

        for file_name, file_type in files_for_user:
            # script_owner_id for key context is target_user_id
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
                        time.sleep(0.7) # Increased delay slightly
                    except Exception as e:
                        logger.error(f"Error queueing start for '{file_name}' (user {target_user_id}): {e}")
                        error_files_details.append(f"`{file_name}` (User {target_user_id}) - Start error")
                        skipped_files += 1
                else:
                    logger.warning(f"File '{file_name}' for user {target_user_id} not found at '{file_path}'. Skipping.")
                    error_files_details.append(f"`{file_name}` (User {target_user_id}) - File not found")
                    skipped_files += 1
            # else: logger.info(f"Script '{file_name}' for user {target_user_id} already running.")

    summary_msg = (f"✅ All Users' Scripts - Processing Complete:\n\n"
                   f"▶️ Attempted to start: {started_count} scripts.\n"
                   f"👥 Users processed: {attempted_users}.\n")
    if skipped_files > 0:
        summary_msg += f"⚠️ Skipped/Error files: {skipped_files}\n"
        if error_files_details:
             summary_msg += "Details (first 5):\n" + "\n".join([f"  - {err}" for err in error_files_details[:5]])
             if len(error_files_details) > 5: summary_msg += "\n  ... and more (check logs)."

    reply_func(summary_msg, parse_mode='Markdown')
    logger.info(f"Run all scripts finished. Admin: {admin_user_id}. Started: {started_count}. Skipped/Errors: {skipped_files}")


# --- Command Handlers & Text Handlers for ReplyKeyboard ---
@bot.message_handler(commands=['start', 'help'])
def command_send_welcome(message): _logic_send_welcome(message)

@bot.message_handler(commands=['status']) # Kept for direct command
def command_show_status(message): _logic_statistics(message) # Changed to call _logic_statistics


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
    # "💰 Free Mode": _logic_toggle_free_mode, # Removed
    "🟢 Running All Code": _logic_run_all_scripts, # Added
    "👑 Admin Panel": _logic_admin_panel,
}

@bot.message_handler(func=lambda message: message.text in BUTTON_TEXT_TO_LOGIC)
def handle_button_text(message):
    logic_func = BUTTON_TEXT_TO_LOGIC.get(message.text)
    if logic_func: logic_func(message)
    else: logger.warning(f"Button text '{message.text}' matched but no logic func.")

@bot.message_handler(commands=['updateschannel'])
def command_updates_channel(message): _logic_updates_channel(message)
@bot.message_handler(commands=['uploadfile'])
def command_upload_file(message): _logic_upload_file(message)
@bot.message_handler(commands=['checkfiles'])
def command_check_files(message): _logic_check_files(message)
@bot.message_handler(commands=['botspeed'])
def command_bot_speed(message): _logic_bot_speed(message)
@bot.message_handler(commands=['contactowner'])
def command_contact_owner(message): _logic_contact_owner(message)
@bot.message_handler(commands=['subscriptions'])
def command_subscriptions(message): _logic_subscriptions_panel(message)
@bot.message_handler(commands=['statistics']) # Alias for /status
def command_statistics(message): _logic_statistics(message)
@bot.message_handler(commands=['broadcast'])
def command_broadcast(message): _logic_broadcast_init(message)
@bot.message_handler(commands=['lockbot']) 
def command_lock_bot(message): _logic_toggle_lock_bot(message)
# @bot.message_handler(commands=['freemode']) # Removed
# def command_free_mode(message): _logic_toggle_free_mode(message)
@bot.message_handler(commands=['adminpanel'])
def command_admin_panel(message): _logic_admin_panel(message)
@bot.message_handler(commands=['runningallcode']) # Added
def command_run_all_code(message): _logic_run_all_scripts(message)

@bot.message_handler(commands=['github'])
def command_deploy_github(message): _logic_deploy_github(message)

@bot.message_handler(commands=['resetall'])
def command_reset_all(message): _logic_reset_all(message)


def _logic_deploy_github(message):
    """Deploy a public GitHub repo the same way a .zip upload works:
    download it as a zip archive from GitHub and hand it to the existing
    handle_zip_file() pipeline (installs requirements.txt/package.json,
    picks the entry script, starts it, etc.)."""
    user_id = message.from_user.id
    chat_id = message.chat.id

    if ADMIN_ONLY_UPLOADS and user_id not in admin_ids:
        bot.reply_to(message, "⚠️ Only admins can deploy bots on this host.")
        return

    if is_rate_limited(user_id, _last_upload_time, UPLOAD_COOLDOWN_SECONDS):
        bot.reply_to(message, f"⏳ Please wait a few seconds before deploying again (cooldown: {UPLOAD_COOLDOWN_SECONDS}s).")
        return

    if bot_locked and user_id not in admin_ids:
        bot.send_message(chat_id, "⚠️ Bot locked by admin. Try later.")
        return

    parts = message.text.split(maxsplit=2)
    if len(parts) < 2:
        bot.reply_to(
            message,
            "Usage:\n`/github <repo_url> [branch]`\n\n"
            "Example:\n`/github https://github.com/Soloflixbots/Filestore`\n"
            "`/github https://github.com/Soloflixbots/Filestore main`",
            parse_mode='Markdown',
        )
        return

    repo_url = parts[1].strip()
    forced_branch = parts[2].strip() if len(parts) > 2 else None

    m = re.search(r"github\.com/([^/\s]+)/([^/\s.]+)(?:\.git)?/?", repo_url)
    if not m:
        bot.reply_to(message, "⚠️ That doesn't look like a valid GitHub repo URL.")
        return
    owner, repo = m.group(1), m.group(2)

    status_msg = bot.reply_to(message, f"🔄 Fetching `{owner}/{repo}` from GitHub...", parse_mode='Markdown')

    branches_to_try = [forced_branch] if forced_branch else []
    if not forced_branch:
        # Ask the GitHub API which branch is the default, so we don't have
        # to blindly guess between 'main' and 'master'.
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
            r = requests.get(codeload_url, timeout=60)
            if r.status_code == 200 and r.content:
                zip_bytes = r.content
                used_branch = branch
                break
        except Exception as e:
            logger.warning(f"Failed to download {codeload_url}: {e}")

    if not zip_bytes:
        try:
            bot.edit_message_text(
                f"❌ Couldn't download `{owner}/{repo}` (tried branch(es): {', '.join(branches_to_try) or 'none'}).\n"
                "Check the repo is public and the URL/branch is correct.",
                chat_id, status_msg.message_id, parse_mode='Markdown',
            )
        except Exception:
            pass
        return

    try:
        bot.edit_message_text(f"✅ Downloaded `{owner}/{repo}` ({used_branch}). Processing...", chat_id, status_msg.message_id, parse_mode='Markdown')
    except Exception:
        pass

    handle_zip_file(zip_bytes, f"{repo}.zip", message)



def ping(message):
    start_ping_time = time.time() 
    msg = bot.reply_to(message, "Pong!")
    latency = round((time.time() - start_ping_time) * 1000, 2)
    bot.edit_message_text(f"Pong! Latency: {latency} ms", message.chat.id, msg.message_id)


# --- GitHub Public Repo Link Handler (alternative to uploading a file) ---
GITHUB_REPO_RE = re.compile(r'^https?://github\.com/([\w.-]+)/([\w.-]+?)(?:\.git)?/?$')

def _download_github_repo_zip(owner, repo):
    """Downloads a public GitHub repo as a zip, trying the 'main' branch then
    'master'. Returns (zip_bytes, branch_name) or (None, None) if neither worked
    (private repo, wrong name, or no internet from the host)."""
    for branch in ('main', 'master'):
        url = f"https://github.com/{owner}/{repo}/archive/refs/heads/{branch}.zip"
        try:
            resp = requests.get(url, timeout=20)
            if resp.status_code == 200 and resp.content:
                return resp.content, branch
        except Exception as e:
            logger.warning(f"GitHub zip fetch failed for {owner}/{repo}@{branch}: {e}")
    return None, None

@bot.message_handler(func=lambda m: bool(m.text) and GITHUB_REPO_RE.match(m.text.strip()) is not None)
def handle_github_link(message):
    user_id = message.from_user.id
    if ADMIN_ONLY_UPLOADS and user_id not in admin_ids:
        bot.reply_to(message, "⚠️ Only admins can deploy bots on this host.")
        return
    if is_rate_limited(user_id, _last_upload_time, UPLOAD_COOLDOWN_SECONDS):
        bot.reply_to(message, f"⏳ Please wait a few seconds before deploying again (cooldown: {UPLOAD_COOLDOWN_SECONDS}s).")
        return
    if bot_locked and user_id not in admin_ids:
        bot.reply_to(message, "⚠️ Bot locked, cannot accept files.")
        return

    file_limit = get_user_file_limit(user_id)
    current_files = get_user_file_count(user_id)
    if current_files >= file_limit:
        limit_str = str(file_limit) if file_limit != float('inf') else "Unlimited"
        bot.reply_to(message, f"⚠️ File limit ({current_files}/{limit_str}) reached. Delete files via /checkfiles.")
        return

    m = GITHUB_REPO_RE.match(message.text.strip())
    owner, repo = m.group(1), m.group(2)
    wait_msg = bot.reply_to(message, f"⏳ Downloading GitHub repo `{owner}/{repo}`...", parse_mode='Markdown')
    zip_bytes, branch = _download_github_repo_zip(owner, repo)
    if not zip_bytes:
        bot.edit_message_text(
            f"❌ Could not download `{owner}/{repo}` (checked `main` and `master` branches). "
            f"Make sure it's a public repo and the link is correct.",
            message.chat.id, wait_msg.message_id, parse_mode='Markdown'
        )
        return
    bot.edit_message_text(f"✅ Downloaded `{owner}/{repo}@{branch}`. Extracting...", message.chat.id, wait_msg.message_id, parse_mode='Markdown')
    handle_zip_file(zip_bytes, f"{repo}.zip", message)
# --- End GitHub Link Handler ---


# --- Document (File) Handler ---
@bot.message_handler(content_types=['document'])
def handle_file_upload_doc(message): # Renamed
    user_id = message.from_user.id
    chat_id = message.chat.id # Used for replies, script context uses user_id
    doc = message.document
    logger.info(f"Doc from {user_id}: {doc.file_name} ({doc.mime_type}), Size: {doc.file_size}")

    if ADMIN_ONLY_UPLOADS and user_id not in admin_ids:
        bot.reply_to(message, "⚠️ Only admins can deploy bots on this host.")
        return

    if is_rate_limited(user_id, _last_upload_time, UPLOAD_COOLDOWN_SECONDS):
        bot.reply_to(message, f"⏳ Please wait a few seconds before uploading again (cooldown: {UPLOAD_COOLDOWN_SECONDS}s).")
        return

    if bot_locked and user_id not in admin_ids:
        bot.reply_to(message, "⚠️ Bot locked, cannot accept files.")
        return

    # File limit check (relies on FREE_USER_LIMIT being > 0 for free users)
    file_limit = get_user_file_limit(user_id)
    current_files = get_user_file_count(user_id)
    if current_files >= file_limit:
        limit_str = str(file_limit) if file_limit != float('inf') else "Unlimited"
        bot.reply_to(message, f"⚠️ File limit ({current_files}/{limit_str}) reached. Delete files via /checkfiles.")
        return

    file_name = doc.file_name
    if not file_name: bot.reply_to(message, "⚠️ No file name. Ensure file has a name."); return
    # SAFETY: strip any path components so a crafted filename like
    # '../../something.py' can never write outside the user's own folder.
    file_name = os.path.basename(file_name)
    if not file_name or file_name in ('.', '..'):
        bot.reply_to(message, "⚠️ Invalid file name."); return
    file_ext = os.path.splitext(file_name)[1].lower()
    if file_ext not in ['.py', '.js', '.zip']:
        bot.reply_to(message, "⚠️ Unsupported type! Only `.py`, `.js`, `.zip` allowed.")
        return
    max_file_size = 20 * 1024 * 1024 # 20 MB
    if doc.file_size > max_file_size:
        bot.reply_to(message, f"⚠️ File too large (Max: {max_file_size // 1024 // 1024} MB)."); return

    try:
        try:
            bot.forward_message(OWNER_ID, chat_id, message.message_id)
            bot.send_message(OWNER_ID, f"⬆️ File '{file_name}' from {message.from_user.first_name} (`{user_id}`)", parse_mode='Markdown')
        except Exception as e: logger.error(f"Failed to forward uploaded file to OWNER_ID {OWNER_ID}: {e}")

        download_wait_msg = bot.reply_to(message, f"⏳ Downloading `{file_name}`...")
        file_info_tg_doc = bot.get_file(doc.file_id) # Renamed
        downloaded_file_content = bot.download_file(file_info_tg_doc.file_path)
        bot.edit_message_text(f"✅ Downloaded `{file_name}`. Processing...", chat_id, download_wait_msg.message_id)
        logger.info(f"Downloaded {file_name} for user {user_id}")
        user_folder = get_user_folder(user_id)

        if file_ext == '.zip':
            handle_zip_file(downloaded_file_content, file_name, message)
        else:
            file_path = os.path.join(user_folder, file_name)
            with open(file_path, 'wb') as f: f.write(downloaded_file_content)
            logger.info(f"Saved single file to {file_path}")
            # Pass user_id as script_owner_id. Ask for optional requirements.txt + config.py
            # before starting the script (auto-installs deps if requirements.txt is provided).
            prompt_upload_requirements(message, user_id, user_folder, file_name, file_ext)
    except telebot.apihelper.ApiTelegramException as e:
         logger.error(f"Telegram API Error handling file for {user_id}: {e}", exc_info=True)
         if "file is too big" in str(e).lower():
              bot.reply_to(message, f"❌ Telegram API Error: File too large to download (~20MB limit).")
         else: bot.reply_to(message, f"❌ Telegram API Error: {str(e)}. Try later.")
    except Exception as e:
        logger.error(f"❌ General error handling file for {user_id}: {e}", exc_info=True)
        bot.reply_to(message, f"❌ Unexpected error: {str(e)}")
# --- End Document Handler ---


# --- Callback Query Handlers (for Inline Buttons) ---
@bot.callback_query_handler(func=lambda call: True) 
def handle_callbacks(call):
    user_id = call.from_user.id
    data = call.data
    logger.info(f"Callback: User={user_id}, Data='{data}'")

    if bot_locked and user_id not in admin_ids and data not in ['back_to_main', 'speed', 'stats']: # Allow stats
        bot.answer_callback_query(call.id, "⚠️ Bot locked by admin.", show_alert=True)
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
        # --- Admin Callbacks ---
        elif data == 'subscription': admin_required_callback(call, subscription_management_callback)
        elif data == 'stats': stats_callback(call) # No admin check here, handled in func
        elif data == 'lock_bot': admin_required_callback(call, lock_bot_callback)
        elif data == 'unlock_bot': admin_required_callback(call, unlock_bot_callback)
        # elif data == 'free_mode': admin_required_callback(call, toggle_free_mode_callback) # Removed
        elif data == 'run_all_scripts': admin_required_callback(call, run_all_scripts_callback) # Added
        elif data == 'broadcast': admin_required_callback(call, broadcast_init_callback) 
        elif data == 'admin_panel': admin_required_callback(call, admin_panel_callback)
        elif data == 'add_admin': owner_required_callback(call, add_admin_init_callback) 
        elif data == 'remove_admin': owner_required_callback(call, remove_admin_init_callback) 
        elif data == 'list_admins': admin_required_callback(call, list_admins_callback)
        elif data == 'add_subscription': admin_required_callback(call, add_subscription_init_callback) 
        elif data == 'remove_subscription': admin_required_callback(call, remove_subscription_init_callback) 
        elif data == 'check_subscription': admin_required_callback(call, check_subscription_init_callback) 
        elif data == 'resetall_confirm': admin_required_callback(call, resetall_confirm_callback)
        elif data == 'resetall_cancel': admin_required_callback(call, resetall_cancel_callback)
        else:
            bot.answer_callback_query(call.id, "Unknown action.")
            logger.warning(f"Unhandled callback data: {data} from user {user_id}")
    except Exception as e:
        logger.error(f"Error handling callback '{data}' for {user_id}: {e}", exc_info=True)
        try: bot.answer_callback_query(call.id, "Error processing request.", show_alert=True)
        except Exception as e_ans: logger.error(f"Failed to answer callback after error: {e_ans}")

def _logic_reset_all(message):
    """Admin-only. Shows a confirmation prompt before wiping every hosted
    bot (running processes, files, override venvs) and every package that
    was installed globally for hosted bots (NOT the host's own base
    dependencies) -- meant to reclaim disk/RAM on a tight host like Render's
    512MB plan."""
    user_id = message.from_user.id
    if user_id not in admin_ids:
        bot.reply_to(message, "⚠️ Admin permissions required.")
        return
    running_count = len(bot_scripts)
    file_count = sum(len(v) for v in user_files.values())
    pkg_count = len(_global_pkg_registry)
    markup = types.InlineKeyboardMarkup()
    markup.row(
        types.InlineKeyboardButton('⚠️ Haan, sab reset karo', callback_data='resetall_confirm'),
        types.InlineKeyboardButton('❌ Cancel', callback_data='resetall_cancel')
    )
    bot.reply_to(
        message,
        f"⚠️ **PURA RESET** ⚠️\nYe karega:\n"
        f"• {running_count} running bot(s) stop\n"
        f"• {file_count} hosted file(s) + unke logs delete\n"
        f"• Sab override venvs delete\n"
        f"• {pkg_count} globally-installed package(s) (hosted-bots ke liye) uninstall\n\n"
        f"Bothoster ki apni files (config.py, requirements.txt, admins, subscriptions) untouched rahengi.\n"
        f"**Ye undo nahi ho sakta.** Sure ho?",
        parse_mode='Markdown', reply_markup=markup
    )

def resetall_confirm_callback(call):
    chat_id = call.message.chat.id
    bot.answer_callback_query(call.id, "🧹 Resetting...")
    try:
        bot.edit_message_text("🧹 Resetting everything, please wait...", chat_id, call.message.message_id, reply_markup=None)
    except Exception:
        pass

    try:
        disk_before = shutil.disk_usage(BASE_DIR)
    except Exception:
        disk_before = None

    # 1) Stop every running hosted bot
    stopped = 0
    for script_key, info in list(bot_scripts.items()):
        try:
            kill_process_tree(info)
            stopped += 1
        except Exception as e:
            logger.error(f"resetall: failed to stop {script_key}: {e}")
        bot_scripts.pop(script_key, None)

    # 2) Delete every hosted bot's files (whole upload_bots tree, then recreate)
    deleted_folders = 0
    try:
        for entry in os.listdir(UPLOAD_BOTS_DIR):
            full_path = os.path.join(UPLOAD_BOTS_DIR, entry)
            try:
                if os.path.isdir(full_path):
                    shutil.rmtree(full_path)
                    deleted_folders += 1
                else:
                    os.remove(full_path)
            except Exception as e:
                logger.error(f"resetall: failed to delete {full_path}: {e}")
    except Exception as e:
        logger.error(f"resetall: failed to list {UPLOAD_BOTS_DIR}: {e}")
    os.makedirs(UPLOAD_BOTS_DIR, exist_ok=True)

    # 3) Delete every override venv
    deleted_venvs = 0
    try:
        for entry in os.listdir(VENVS_DIR):
            full_path = os.path.join(VENVS_DIR, entry)
            try:
                if os.path.isdir(full_path):
                    shutil.rmtree(full_path)
                    deleted_venvs += 1
            except Exception as e:
                logger.error(f"resetall: failed to delete venv {full_path}: {e}")
    except Exception as e:
        logger.error(f"resetall: failed to list {VENVS_DIR}: {e}")
    os.makedirs(VENVS_DIR, exist_ok=True)

    # 4) Uninstall packages that were installed globally FOR hosted bots.
    # This registry only ever gets populated by install_package_smart, so it
    # never contains Bothoster's own base dependencies (those came from
    # requirements.txt at Render build time, not through this code path).
    uninstalled, uninstall_failed = [], []
    with _global_pkg_lock:
        packages_to_remove = [info['package'] for info in _global_pkg_registry.values()]
        _global_pkg_registry.clear()
    for package_name in packages_to_remove:
        try:
            result = subprocess.run(
                [sys.executable, '-m', 'pip', 'uninstall', '-y', package_name],
                capture_output=True, text=True, encoding='utf-8', errors='ignore', timeout=120
            )
            if result.returncode == 0:
                uninstalled.append(package_name)
            else:
                uninstall_failed.append(package_name)
                logger.warning(f"resetall: pip uninstall failed for {package_name}: {result.stderr}")
        except Exception as e:
            uninstall_failed.append(package_name)
            logger.error(f"resetall: exception uninstalling {package_name}: {e}")

    # 5) Clear all remaining in-memory bookkeeping + the user_files DB
    user_files.clear()
    _bot_override_venv.clear()
    _restart_counts.clear()
    _notified_crashes.clear()
    with _venv_locks_guard:
        _venv_locks.clear()
    try:
        user_files_col.delete_many({})
    except PyMongoError as e:
        logger.error(f"resetall: failed to clear user_files_col: {e}")

    try:
        disk_after = shutil.disk_usage(BASE_DIR)
    except Exception:
        disk_after = None

    freed_str = ""
    if disk_before and disk_after:
        freed_mb = (disk_after.free - disk_before.free) / (1024 * 1024)
        freed_str = f"\n💾 Disk freed: ~{freed_mb:.0f}MB"

    summary = (
        f"✅ **Reset complete**\n"
        f"• Stopped bots: {stopped}\n"
        f"• Deleted user folders: {deleted_folders}\n"
        f"• Deleted override venvs: {deleted_venvs}\n"
        f"• Uninstalled packages: {len(uninstalled)}"
        + (f" ({', '.join(uninstalled)})" if uninstalled else "")
        + (f"\n⚠️ Failed to uninstall: {', '.join(uninstall_failed)}" if uninstall_failed else "")
        + freed_str
    )
    bot.send_message(chat_id, summary, parse_mode='Markdown')
    logger.warning(f"resetall executed by admin {call.from_user.id}: stopped={stopped}, folders={deleted_folders}, venvs={deleted_venvs}, pkgs_uninstalled={uninstalled}")

def resetall_cancel_callback(call):
    bot.answer_callback_query(call.id, "Cancelled.")
    try:
        bot.edit_message_text("❌ Reset cancelled -- nothing was touched.", call.message.chat.id, call.message.message_id, reply_markup=None)
    except Exception:
        pass

def admin_required_callback(call, func_to_run):
    if call.from_user.id not in admin_ids:
        bot.answer_callback_query(call.id, "⚠️ Admin permissions required.", show_alert=True)
        return
    func_to_run(call) 

def owner_required_callback(call, func_to_run):
    if call.from_user.id != OWNER_ID:
        bot.answer_callback_query(call.id, "⚠️ Owner permissions required.", show_alert=True)
        return
    func_to_run(call)

def upload_callback(call):
    user_id = call.from_user.id
    # Removed free_mode check
    file_limit = get_user_file_limit(user_id)
    current_files = get_user_file_count(user_id)
    if current_files >= file_limit:
        limit_str = str(file_limit) if file_limit != float('inf') else "Unlimited"
        bot.answer_callback_query(call.id, f"⚠️ File limit ({current_files}/{limit_str}) reached.", show_alert=True)
        return
    bot.answer_callback_query(call.id) 
    bot.send_message(call.message.chat.id, "📤 Send your Python (`.py`), JS (`.js`), or ZIP (`.zip`) file.")

def check_files_callback(call):
    user_id = call.from_user.id
    chat_id = call.message.chat.id 
    user_files_list = user_files.get(user_id, [])
    if not user_files_list:
        bot.answer_callback_query(call.id, "⚠️ No files uploaded.", show_alert=True)
        try:
            markup = types.InlineKeyboardMarkup()
            markup.add(types.InlineKeyboardButton("🔙 Back to Main", callback_data='back_to_main'))
            bot.edit_message_text("📂 Your files:\n\n(No files uploaded)", chat_id, call.message.message_id, reply_markup=markup)
        except Exception as e: logger.error(f"Error editing msg for empty file list: {e}")
        return
    bot.answer_callback_query(call.id) 
    markup = types.InlineKeyboardMarkup(row_width=1) 
    for file_name, file_type in sorted(user_files_list): 
        is_running = is_bot_running(user_id, file_name) # Use user_id for status check
        status_icon = "🟢 Running" if is_running else "🔴 Stopped"
        btn_text = f"{file_name} ({file_type}) - {status_icon}"
        # Callback includes user_id as script_owner_id
        markup.add(types.InlineKeyboardButton(btn_text, callback_data=f'file_{user_id}_{file_name}'))
    markup.add(types.InlineKeyboardButton("🔙 Back to Main", callback_data='back_to_main'))
    try:
        bot.edit_message_text("📂 Your files:\nClick to manage.", chat_id, call.message.message_id, reply_markup=markup, parse_mode='Markdown')
    except telebot.apihelper.ApiTelegramException as e:
         if "message is not modified" in str(e): logger.warning("Msg not modified (files).")
         else: logger.error(f"Error editing msg for file list: {e}")
    except Exception as e: logger.error(f"Unexpected error editing msg for file list: {e}", exc_info=True)

def file_control_callback(call):
    try:
        _, script_owner_id_str, file_name = call.data.split('_', 2)
        script_owner_id = int(script_owner_id_str)
        requesting_user_id = call.from_user.id

        # Allow owner/admin to control any file, or user to control their own
        if not (requesting_user_id == script_owner_id or requesting_user_id in admin_ids):
            logger.warning(f"User {requesting_user_id} tried to access file '{file_name}' of user {script_owner_id} without permission.")
            bot.answer_callback_query(call.id, "⚠️ You can only manage your own files.", show_alert=True)
            check_files_callback(call) # Show their own files
            return

        user_files_list = user_files.get(script_owner_id, [])
        if not any(f[0] == file_name for f in user_files_list):
            logger.warning(f"File '{file_name}' not found for user {script_owner_id} during control.")
            bot.answer_callback_query(call.id, "⚠️ File not found.", show_alert=True)
            # If admin was viewing, this might be confusing. For now, just show their own.
            check_files_callback(call) 
            return

        bot.answer_callback_query(call.id) 
        is_running = is_bot_running(script_owner_id, file_name)
        status_text = '🟢 Running' if is_running else '🔴 Stopped'
        file_type = next((f[1] for f in user_files_list if f[0] == file_name), '?') 
        try:
            bot.edit_message_text(
                f"⚙️ Controls for: `{file_name}` ({file_type}) of User `{script_owner_id}`\nStatus: {status_text}",
                call.message.chat.id, call.message.message_id,
                reply_markup=create_control_buttons(script_owner_id, file_name, is_running),
                parse_mode='Markdown'
            )
        except telebot.apihelper.ApiTelegramException as e:
             if "message is not modified" in str(e): logger.warning(f"Msg not modified (controls for {file_name})")
             else: raise 
    except (ValueError, IndexError) as ve:
        logger.error(f"Error parsing file control callback: {ve}. Data: '{call.data}'")
        bot.answer_callback_query(call.id, "Error: Invalid action data.", show_alert=True)
    except Exception as e:
        logger.error(f"Error in file_control_callback for data '{call.data}': {e}", exc_info=True)
        bot.answer_callback_query(call.id, "An error occurred.", show_alert=True)

def start_bot_callback(call):
    try:
        _, script_owner_id_str, file_name = call.data.split('_', 2)
        script_owner_id = int(script_owner_id_str)
        requesting_user_id = call.from_user.id
        chat_id_for_reply = call.message.chat.id # Where the admin/user gets the reply

        logger.info(f"Start request: Requester={requesting_user_id}, Owner={script_owner_id}, File='{file_name}'")

        if not (requesting_user_id == script_owner_id or requesting_user_id in admin_ids):
            bot.answer_callback_query(call.id, "⚠️ Permission denied to start this script.", show_alert=True); return

        user_files_list = user_files.get(script_owner_id, [])
        file_info = next((f for f in user_files_list if f[0] == file_name), None)
        if not file_info:
            bot.answer_callback_query(call.id, "⚠️ File not found.", show_alert=True); check_files_callback(call); return

        file_type = file_info[1]
        user_folder = get_user_folder(script_owner_id)
        file_path = os.path.join(user_folder, file_name)

        if not os.path.exists(file_path):
            bot.answer_callback_query(call.id, f"⚠️ Error: File `{file_name}` missing! Re-upload.", show_alert=True)
            remove_user_file_db(script_owner_id, file_name); check_files_callback(call); return

        if is_bot_running(script_owner_id, file_name):
            bot.answer_callback_query(call.id, f"⚠️ Script '{file_name}' already running.", show_alert=True)
            try: bot.edit_message_reply_markup(chat_id_for_reply, call.message.message_id, reply_markup=create_control_buttons(script_owner_id, file_name, True))
            except Exception as e: logger.error(f"Error updating buttons (already running): {e}")
            return

        bot.answer_callback_query(call.id, f"⏳ Attempting to start {file_name} for user {script_owner_id}...")

        # Pass call.message as message_obj_for_reply so feedback goes to the person who clicked
        if file_type == 'py':
            threading.Thread(target=run_script, args=(file_path, script_owner_id, user_folder, file_name, call.message)).start()
        elif file_type == 'js':
            threading.Thread(target=run_js_script, args=(file_path, script_owner_id, user_folder, file_name, call.message)).start()
        else:
             bot.send_message(chat_id_for_reply, f"❌ Error: Unknown file type '{file_type}' for '{file_name}'."); return 

        time.sleep(1.5) # Give script time to actually start or fail early
        is_now_running = is_bot_running(script_owner_id, file_name) 
        status_text = '🟢 Running' if is_now_running else '🟡 Starting (or failed, check logs/replies)'
        try:
            bot.edit_message_text(
                f"⚙️ Controls for: `{file_name}` ({file_type}) of User `{script_owner_id}`\nStatus: {status_text}",
                chat_id_for_reply, call.message.message_id,
                reply_markup=create_control_buttons(script_owner_id, file_name, is_now_running), parse_mode='Markdown'
            )
        except telebot.apihelper.ApiTelegramException as e:
             if "message is not modified" in str(e): logger.warning(f"Msg not modified after starting {file_name}")
             else: raise
    except (ValueError, IndexError) as e:
        logger.error(f"Error parsing start callback '{call.data}': {e}")
        bot.answer_callback_query(call.id, "Error: Invalid start command.", show_alert=True)
    except Exception as e:
        logger.error(f"Error in start_bot_callback for '{call.data}': {e}", exc_info=True)
        bot.answer_callback_query(call.id, "Error starting script.", show_alert=True)
        try: # Attempt to reset buttons to 'stopped' state on error
            _, script_owner_id_err_str, file_name_err = call.data.split('_', 2)
            script_owner_id_err = int(script_owner_id_err_str)
            bot.edit_message_reply_markup(call.message.chat.id, call.message.message_id, reply_markup=create_control_buttons(script_owner_id_err, file_name_err, False))
        except Exception as e_btn: logger.error(f"Failed to update buttons after start error: {e_btn}")

def stop_bot_callback(call):
    try:
        _, script_owner_id_str, file_name = call.data.split('_', 2)
        script_owner_id = int(script_owner_id_str)
        requesting_user_id = call.from_user.id
        chat_id_for_reply = call.message.chat.id

        logger.info(f"Stop request: Requester={requesting_user_id}, Owner={script_owner_id}, File='{file_name}'")
        if not (requesting_user_id == script_owner_id or requesting_user_id in admin_ids):
            bot.answer_callback_query(call.id, "⚠️ Permission denied.", show_alert=True); return

        user_files_list = user_files.get(script_owner_id, [])
        file_info = next((f for f in user_files_list if f[0] == file_name), None)
        if not file_info:
            bot.answer_callback_query(call.id, "⚠️ File not found.", show_alert=True); check_files_callback(call); return

        file_type = file_info[1] 
        script_key = f"{script_owner_id}_{file_name}"

        if not is_bot_running(script_owner_id, file_name): 
            bot.answer_callback_query(call.id, f"⚠️ Script '{file_name}' already stopped.", show_alert=True)
            try:
                 bot.edit_message_text(
                     f"⚙️ Controls for: `{file_name}` ({file_type}) of User `{script_owner_id}`\nStatus: 🔴 Stopped",
                     chat_id_for_reply, call.message.message_id,
                     reply_markup=create_control_buttons(script_owner_id, file_name, False), parse_mode='Markdown')
            except Exception as e: logger.error(f"Error updating buttons (already stopped): {e}")
            return

        bot.answer_callback_query(call.id, f"⏳ Stopping {file_name} for user {script_owner_id}...")
        process_info = bot_scripts.get(script_key)
        if process_info:
            kill_process_tree(process_info)
            if script_key in bot_scripts: del bot_scripts[script_key]; logger.info(f"Removed {script_key} from running after stop.")
        else: logger.warning(f"Script {script_key} running by psutil but not in bot_scripts dict.")

        try:
            bot.edit_message_text(
                f"⚙️ Controls for: `{file_name}` ({file_type}) of User `{script_owner_id}`\nStatus: 🔴 Stopped",
                chat_id_for_reply, call.message.message_id,
                reply_markup=create_control_buttons(script_owner_id, file_name, False), parse_mode='Markdown'
            )
        except telebot.apihelper.ApiTelegramException as e:
             if "message is not modified" in str(e): logger.warning(f"Msg not modified after stopping {file_name}")
             else: raise
    except (ValueError, IndexError) as e:
        logger.error(f"Error parsing stop callback '{call.data}': {e}")
        bot.answer_callback_query(call.id, "Error: Invalid stop command.", show_alert=True)
    except Exception as e:
        logger.error(f"Error in stop_bot_callback for '{call.data}': {e}", exc_info=True)
        bot.answer_callback_query(call.id, "Error stopping script.", show_alert=True)

def restart_bot_callback(call):
    try:
        _, script_owner_id_str, file_name = call.data.split('_', 2)
        script_owner_id = int(script_owner_id_str)
        requesting_user_id = call.from_user.id
        chat_id_for_reply = call.message.chat.id

        logger.info(f"Restart: Requester={requesting_user_id}, Owner={script_owner_id}, File='{file_name}'")
        if not (requesting_user_id == script_owner_id or requesting_user_id in admin_ids):
            bot.answer_callback_query(call.id, "⚠️ Permission denied.", show_alert=True); return

        user_files_list = user_files.get(script_owner_id, [])
        file_info = next((f for f in user_files_list if f[0] == file_name), None)
        if not file_info:
            bot.answer_callback_query(call.id, "⚠️ File not found.", show_alert=True); check_files_callback(call); return

        file_type = file_info[1]; user_folder = get_user_folder(script_owner_id)
        file_path = os.path.join(user_folder, file_name); script_key = f"{script_owner_id}_{file_name}"

        if not os.path.exists(file_path):
            bot.answer_callback_query(call.id, f"⚠️ Error: File `{file_name}` missing! Re-upload.", show_alert=True)
            remove_user_file_db(script_owner_id, file_name)
            if script_key in bot_scripts: del bot_scripts[script_key]
            check_files_callback(call); return

        bot.answer_callback_query(call.id, f"⏳ Restarting {file_name} for user {script_owner_id}...")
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
             bot.send_message(chat_id_for_reply, f"❌ Unknown type '{file_type}' for '{file_name}'."); return

        time.sleep(1.5) 
        is_now_running = is_bot_running(script_owner_id, file_name) 
        status_text = '🟢 Running' if is_now_running else '🟡 Starting (or failed)'
        try:
            bot.edit_message_text(
                f"⚙️ Controls for: `{file_name}` ({file_type}) of User `{script_owner_id}`\nStatus: {status_text}",
                chat_id_for_reply, call.message.message_id,
                reply_markup=create_control_buttons(script_owner_id, file_name, is_now_running), parse_mode='Markdown'
            )
        except telebot.apihelper.ApiTelegramException as e:
             if "message is not modified" in str(e): logger.warning(f"Msg not modified (restart {file_name})")
             else: raise
    except (ValueError, IndexError) as e:
        logger.error(f"Error parsing restart callback '{call.data}': {e}")
        bot.answer_callback_query(call.id, "Error: Invalid restart command.", show_alert=True)
    except Exception as e:
        logger.error(f"Error in restart_bot_callback for '{call.data}': {e}", exc_info=True)
        bot.answer_callback_query(call.id, "Error restarting.", show_alert=True)
        try:
            _, script_owner_id_err_str, file_name_err = call.data.split('_', 2)
            script_owner_id_err = int(script_owner_id_err_str)
            bot.edit_message_reply_markup(call.message.chat.id, call.message.message_id, reply_markup=create_control_buttons(script_owner_id_err, file_name_err, False))
        except Exception as e_btn: logger.error(f"Failed to update buttons after restart error: {e_btn}")


def delete_bot_callback(call):
    try:
        _, script_owner_id_str, file_name = call.data.split('_', 2)
        script_owner_id = int(script_owner_id_str)
        requesting_user_id = call.from_user.id
        chat_id_for_reply = call.message.chat.id

        logger.info(f"Delete: Requester={requesting_user_id}, Owner={script_owner_id}, File='{file_name}'")
        if not (requesting_user_id == script_owner_id or requesting_user_id in admin_ids):
            bot.answer_callback_query(call.id, "⚠️ Permission denied.", show_alert=True); return

        user_files_list = user_files.get(script_owner_id, [])
        if not any(f[0] == file_name for f in user_files_list):
            bot.answer_callback_query(call.id, "⚠️ File not found.", show_alert=True); check_files_callback(call); return

        bot.answer_callback_query(call.id, f"🗑️ Deleting {file_name} for user {script_owner_id}...")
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
        # Clean up this bot's isolated venv too -- nothing from a deleted bot
        # should linger on disk (this was the whole point of isolating it).
        if remove_venv(script_key):
            deleted_disk.append("venv")
        # Clean up per-bot rate-limit/restart bookkeeping so it doesn't grow forever
        _restart_counts.pop(script_key, None)
        _notified_crashes.discard(script_key)
        with _venv_locks_guard:
            _venv_locks.pop(script_key, None)

        remove_user_file_db(script_owner_id, file_name)
        deleted_str = ", ".join(f"`{f}`" for f in deleted_disk) if deleted_disk else "associated files"
        try:
            bot.edit_message_text(
                f"🗑️ Record `{file_name}` (User `{script_owner_id}`) and {deleted_str} deleted!",
                chat_id_for_reply, call.message.message_id, reply_markup=None, parse_mode='Markdown'
            )
        except Exception as e:
            logger.error(f"Error editing msg after delete: {e}")
            bot.send_message(chat_id_for_reply, f"🗑️ Record `{file_name}` deleted.", parse_mode='Markdown')
    except (ValueError, IndexError) as e:
        logger.error(f"Error parsing delete callback '{call.data}': {e}")
        bot.answer_callback_query(call.id, "Error: Invalid delete command.", show_alert=True)
    except Exception as e:
        logger.error(f"Error in delete_bot_callback for '{call.data}': {e}", exc_info=True)
        bot.answer_callback_query(call.id, "Error deleting.", show_alert=True)

def logs_bot_callback(call):
    try:
        _, script_owner_id_str, file_name = call.data.split('_', 2)
        script_owner_id = int(script_owner_id_str)
        requesting_user_id = call.from_user.id
        chat_id_for_reply = call.message.chat.id

        logger.info(f"Logs: Requester={requesting_user_id}, Owner={script_owner_id}, File='{file_name}'")
        if not (requesting_user_id == script_owner_id or requesting_user_id in admin_ids):
            bot.answer_callback_query(call.id, "⚠️ Permission denied.", show_alert=True); return

        user_files_list = user_files.get(script_owner_id, [])
        if not any(f[0] == file_name for f in user_files_list):
            bot.answer_callback_query(call.id, "⚠️ File not found.", show_alert=True); check_files_callback(call); return

        user_folder = get_user_folder(script_owner_id)
        log_path = os.path.join(user_folder, f"{os.path.splitext(file_name)[0]}.log")
        if not os.path.exists(log_path):
            bot.answer_callback_query(call.id, f"⚠️ No logs for '{file_name}'.", show_alert=True); return

        bot.answer_callback_query(call.id) 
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
                if first_nl != -1: log_content = "...\n" + log_content[first_nl+1:]
                else: log_content = "...\n" + log_content 
            if not log_content.strip(): log_content = "(No visible content)"

            bot.send_message(chat_id_for_reply, f"📜 Logs for `{file_name}` (User `{script_owner_id}`):\n```\n{log_content}\n```", parse_mode='Markdown')
        except Exception as e:
            logger.error(f"Error reading/sending log {log_path}: {e}", exc_info=True)
            bot.send_message(chat_id_for_reply, f"❌ Error reading log for `{file_name}`.")
    except (ValueError, IndexError) as e:
        logger.error(f"Error parsing logs callback '{call.data}': {e}")
        bot.answer_callback_query(call.id, "Error: Invalid logs command.", show_alert=True)
    except Exception as e:
        logger.error(f"Error in logs_bot_callback for '{call.data}': {e}", exc_info=True)
        bot.answer_callback_query(call.id, "Error fetching logs.", show_alert=True)

def speed_callback(call):
    user_id = call.from_user.id
    chat_id = call.message.chat.id
    start_cb_ping_time = time.time() 
    try:
        bot.edit_message_text("🏃 Testing speed...", chat_id, call.message.message_id)
        bot.send_chat_action(chat_id, 'typing') 
        response_time = round((time.time() - start_cb_ping_time) * 1000, 2)
        status = "🔓 Unlocked" if not bot_locked else "🔒 Locked"
        # mode = "💰 Free Mode: ON" if free_mode else "💸 Free Mode: OFF" # Removed
        if user_id == OWNER_ID: user_level = "👑 Owner"
        elif user_id in admin_ids: user_level = "🛡️ Admin"
        elif user_id in user_subscriptions and user_subscriptions[user_id].get('expiry', datetime.min) > datetime.now(): user_level = "⭐ Premium"
        else: user_level = "🆓 Free User"
        speed_msg = (f"⚡ Bot Speed & Status:\n\n⏱️ API Response Time: {response_time} ms\n"
                     f"🚦 Bot Status: {status}\n"
                     # f"模式 Mode: {mode}\n" # Removed
                     f"👤 Your Level: {user_level}")
        bot.answer_callback_query(call.id) 
        bot.edit_message_text(speed_msg, chat_id, call.message.message_id, reply_markup=create_main_menu_inline(user_id))
    except Exception as e:
         logger.error(f"Error during speed test (cb): {e}", exc_info=True)
         bot.answer_callback_query(call.id, "Error in speed test.", show_alert=True)
         try: bot.edit_message_text("〽️ Main Menu", chat_id, call.message.message_id, reply_markup=create_main_menu_inline(user_id))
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
        else: user_status = "🆓 Free User (Expired Sub)" # Will be cleaned up by welcome if not already
    else: user_status = "🆓 Free User"
    main_menu_text = (f"〽️ Welcome back, {call.from_user.first_name}!\n\n🆔 ID: `{user_id}`\n"
                      f"🔰 Status: {user_status}{expiry_info}\n📁 Files: {current_files} / {limit_str}\n\n"
                      f"👇 Use buttons or type commands.")
    try:
        bot.answer_callback_query(call.id)
        bot.edit_message_text(main_menu_text, chat_id, call.message.message_id,
                              reply_markup=create_main_menu_inline(user_id), parse_mode='Markdown')
    except telebot.apihelper.ApiTelegramException as e:
         if "message is not modified" in str(e): logger.warning("Msg not modified (back_to_main).")
         else: logger.error(f"API error on back_to_main: {e}")
    except Exception as e: logger.error(f"Error handling back_to_main: {e}", exc_info=True)

# --- Admin Callback Implementations (for Inline Buttons) ---
def subscription_management_callback(call):
    bot.answer_callback_query(call.id)
    try:
        bot.edit_message_text("💳 Subscription Management\nSelect action:",
                              call.message.chat.id, call.message.message_id, reply_markup=create_subscription_menu())
    except Exception as e: logger.error(f"Error showing sub menu: {e}")

def stats_callback(call): # Called by user and admin
    bot.answer_callback_query(call.id)
    # The logic is now inside _logic_statistics which determines what to show based on user_id
    # We need to pass a message-like object to _logic_statistics
    # For callbacks, call.message can be used.
    _logic_statistics(call.message) 
    # To update the inline keyboard after showing stats, we need to edit the message
    try:
        bot.edit_message_reply_markup(call.message.chat.id, call.message.message_id,
                                      reply_markup=create_main_menu_inline(call.from_user.id))
    except Exception as e:
        logger.error(f"Error updating menu after stats_callback: {e}")


def lock_bot_callback(call):
    global bot_locked; bot_locked = True
    logger.warning(f"Bot locked by Admin {call.from_user.id}")
    bot.answer_callback_query(call.id, "🔒 Bot locked.")
    try: bot.edit_message_reply_markup(call.message.chat.id, call.message.message_id, reply_markup=create_main_menu_inline(call.from_user.id))
    except Exception as e: logger.error(f"Error updating menu (lock): {e}")

def unlock_bot_callback(call):
    global bot_locked; bot_locked = False
    logger.warning(f"Bot unlocked by Admin {call.from_user.id}")
    bot.answer_callback_query(call.id, "🔓 Bot unlocked.")
    try: bot.edit_message_reply_markup(call.message.chat.id, call.message.message_id, reply_markup=create_main_menu_inline(call.from_user.id))
    except Exception as e: logger.error(f"Error updating menu (unlock): {e}")

# def toggle_free_mode_callback(call): # Removed
#     pass

def run_all_scripts_callback(call): # Added
    _logic_run_all_scripts(call) # Pass the call object


def broadcast_init_callback(call):
    bot.answer_callback_query(call.id)
    msg = bot.send_message(call.message.chat.id, "📢 Send message to broadcast.\n/cancel to abort.")
    bot.register_next_step_handler(msg, process_broadcast_message)

def process_broadcast_message(message):
    user_id = message.from_user.id
    if user_id not in admin_ids: bot.reply_to(message, "⚠️ Not authorized."); return
    if message.text and message.text.lower() == '/cancel': bot.reply_to(message, "Broadcast cancelled."); return

    broadcast_content = message.text # Can also handle photos, videos etc. if message.content_type is checked
    if not broadcast_content and not (message.photo or message.video or message.document or message.sticker or message.voice or message.audio): # If no text and no other media
         bot.reply_to(message, "⚠️ Cannot broadcast empty message. Send text or media, or /cancel.")
         msg = bot.send_message(message.chat.id, "📢 Send broadcast message or /cancel.")
         bot.register_next_step_handler(msg, process_broadcast_message)
         return

    target_count = len(active_users)
    markup = types.InlineKeyboardMarkup()
    markup.row(types.InlineKeyboardButton("✅ Confirm & Send", callback_data=f"confirm_broadcast_{message.message_id}"),
               types.InlineKeyboardButton("❌ Cancel", callback_data="cancel_broadcast"))

    preview_text = broadcast_content[:1000].strip() if broadcast_content else "(Media message)"
    bot.reply_to(message, f"⚠️ Confirm Broadcast:\n\n```\n{preview_text}\n```\n" 
                          f"To **{target_count}** users. Sure?", reply_markup=markup, parse_mode='Markdown')

def handle_confirm_broadcast(call):
    user_id = call.from_user.id
    chat_id = call.message.chat.id
    if user_id not in admin_ids: bot.answer_callback_query(call.id, "⚠️ Admin only.", show_alert=True); return
    try:
        original_message = call.message.reply_to_message
        if not original_message: raise ValueError("Could not retrieve original message.")

        # Check content type and get content
        broadcast_text = None
        broadcast_photo_id = None
        broadcast_video_id = None
        # Add other types as needed: document, sticker, voice, audio

        if original_message.text:
            broadcast_text = original_message.text
        elif original_message.photo:
            broadcast_photo_id = original_message.photo[-1].file_id # Get highest quality
        elif original_message.video:
            broadcast_video_id = original_message.video.file_id
        # Add more elif for other content types
        else:
            raise ValueError("Message has no text or supported media for broadcast.")

        bot.answer_callback_query(call.id, "🚀 Starting broadcast...")
        bot.edit_message_text(f"📢 Broadcasting to {len(active_users)} users...",
                              chat_id, call.message.message_id, reply_markup=None)
        # Pass all potential content types to execute_broadcast
        thread = threading.Thread(target=execute_broadcast, args=(
            broadcast_text, broadcast_photo_id, broadcast_video_id, 
            original_message.caption if (broadcast_photo_id or broadcast_video_id) else None, # Pass caption
            chat_id))
        thread.start()
    except ValueError as ve: 
        logger.error(f"Error retrieving msg for broadcast confirm: {ve}")
        bot.edit_message_text(f"❌ Error starting broadcast: {ve}", chat_id, call.message.message_id, reply_markup=None)
    except Exception as e:
        logger.error(f"Error in handle_confirm_broadcast: {e}", exc_info=True)
        bot.edit_message_text("❌ Unexpected error during broadcast confirm.", chat_id, call.message.message_id, reply_markup=None)

def handle_cancel_broadcast(call):
    bot.answer_callback_query(call.id, "Broadcast cancelled.")
    bot.delete_message(call.message.chat.id, call.message.message_id)
    # Optionally delete the original message too if call.message.reply_to_message exists
    if call.message.reply_to_message:
        try: bot.delete_message(call.message.chat.id, call.message.reply_to_message.message_id)
        except: pass


def execute_broadcast(broadcast_text, photo_id, video_id, caption, admin_chat_id):
    sent_count = 0; failed_count = 0; blocked_count = 0
    start_exec_time = time.time() 
    users_to_broadcast = list(active_users); total_users = len(users_to_broadcast)
    logger.info(f"Executing broadcast to {total_users} users.")
    batch_size = 25; delay_batches = 1.5

    for i, user_id_bc in enumerate(users_to_broadcast): # Renamed
        try:
            if broadcast_text:
                bot.send_message(user_id_bc, broadcast_text, parse_mode='Markdown')
            elif photo_id:
                bot.send_photo(user_id_bc, photo_id, caption=caption, parse_mode='Markdown' if caption else None)
            elif video_id:
                bot.send_video(user_id_bc, video_id, caption=caption, parse_mode='Markdown' if caption else None)
            # Add other send methods for other types
            sent_count += 1
        except telebot.apihelper.ApiTelegramException as e:
            err_desc = str(e).lower()
            if any(s in err_desc for s in ["bot was blocked", "user is deactivated", "chat not found", "kicked from", "restricted"]): 
                logger.warning(f"Broadcast failed to {user_id_bc}: User blocked/inactive.")
                blocked_count += 1
            elif "flood control" in err_desc or "too many requests" in err_desc:
                retry_after = 5; match = re.search(r"retry after (\d+)", err_desc)
                if match: retry_after = int(match.group(1)) + 1 
                logger.warning(f"Flood control. Sleeping {retry_after}s...")
                time.sleep(retry_after)
                try: # Retry once
                    if broadcast_text: bot.send_message(user_id_bc, broadcast_text, parse_mode='Markdown')
                    elif photo_id: bot.send_photo(user_id_bc, photo_id, caption=caption, parse_mode='Markdown' if caption else None)
                    elif video_id: bot.send_video(user_id_bc, video_id, caption=caption, parse_mode='Markdown' if caption else None)
                    sent_count += 1
                except Exception as e_retry: logger.error(f"Broadcast retry failed to {user_id_bc}: {e_retry}"); failed_count +=1
            else: logger.error(f"Broadcast failed to {user_id_bc}: {e}"); failed_count += 1
        except Exception as e: logger.error(f"Unexpected error broadcasting to {user_id_bc}: {e}"); failed_count += 1

        if (i + 1) % batch_size == 0 and i < total_users - 1:
            logger.info(f"Broadcast batch {i//batch_size + 1} sent. Sleeping {delay_batches}s...")
            time.sleep(delay_batches)
        elif i % 5 == 0: time.sleep(0.2) 

    duration = round(time.time() - start_exec_time, 2)
    result_msg = (f"📢 Broadcast Complete!\n\n✅ Sent: {sent_count}\n❌ Failed: {failed_count}\n"
                  f"🚫 Blocked/Inactive: {blocked_count}\n👥 Targets: {total_users}\n⏱️ Duration: {duration}s")
    logger.info(result_msg)
    try: bot.send_message(admin_chat_id, result_msg)
    except Exception as e: logger.error(f"Failed to send broadcast result to admin {admin_chat_id}: {e}")

def admin_panel_callback(call):
    bot.answer_callback_query(call.id)
    try:
        bot.edit_message_text("👑 Admin Panel\nManage admins (Owner actions may be restricted).",
                              call.message.chat.id, call.message.message_id, reply_markup=create_admin_panel())
    except Exception as e: logger.error(f"Error showing admin panel: {e}")

def add_admin_init_callback(call):
    bot.answer_callback_query(call.id)
    msg = bot.send_message(call.message.chat.id, "👑 Enter User ID to promote to Admin.\n/cancel to abort.")
    bot.register_next_step_handler(msg, process_add_admin_id)

def process_add_admin_id(message):
    owner_id_check = message.from_user.id 
    if owner_id_check != OWNER_ID: bot.reply_to(message, "⚠️ Owner only."); return
    if message.text.lower() == '/cancel': bot.reply_to(message, "Admin promotion cancelled."); return
    try:
        new_admin_id = int(message.text.strip())
        if new_admin_id <= 0: raise ValueError("ID must be positive")
        if new_admin_id == OWNER_ID: bot.reply_to(message, "⚠️ Owner is already Owner."); return
        if new_admin_id in admin_ids: bot.reply_to(message, f"⚠️ User `{new_admin_id}` already Admin."); return
        add_admin_db(new_admin_id) 
        logger.warning(f"Admin {new_admin_id} added by Owner {owner_id_check}.")
        bot.reply_to(message, f"✅ User `{new_admin_id}` promoted to Admin.")
        try: bot.send_message(new_admin_id, "🎉 Congrats! You are now an Admin.")
        except Exception as e: logger.error(f"Failed to notify new admin {new_admin_id}: {e}")
    except ValueError:
        bot.reply_to(message, "⚠️ Invalid ID. Send numerical ID or /cancel.")
        msg = bot.send_message(message.chat.id, "👑 Enter User ID to promote or /cancel.")
        bot.register_next_step_handler(msg, process_add_admin_id)
    except Exception as e: logger.error(f"Error processing add admin: {e}", exc_info=True); bot.reply_to(message, "Error.")

def remove_admin_init_callback(call):
    bot.answer_callback_query(call.id)
    msg = bot.send_message(call.message.chat.id, "👑 Enter User ID of Admin to remove.\n/cancel to abort.")
    bot.register_next_step_handler(msg, process_remove_admin_id)

def process_remove_admin_id(message):
    owner_id_check = message.from_user.id
    if owner_id_check != OWNER_ID: bot.reply_to(message, "⚠️ Owner only."); return
    if message.text.lower() == '/cancel': bot.reply_to(message, "Admin removal cancelled."); return
    try:
        admin_id_remove = int(message.text.strip()) # Renamed
        if admin_id_remove <= 0: raise ValueError("ID must be positive")
        if admin_id_remove == OWNER_ID: bot.reply_to(message, "⚠️ Owner cannot remove self."); return
        if admin_id_remove not in admin_ids: bot.reply_to(message, f"⚠️ User `{admin_id_remove}` not Admin."); return
        if remove_admin_db(admin_id_remove): 
            logger.warning(f"Admin {admin_id_remove} removed by Owner {owner_id_check}.")
            bot.reply_to(message, f"✅ Admin `{admin_id_remove}` removed.")
            try: bot.send_message(admin_id_remove, "ℹ️ You are no longer an Admin.")
            except Exception as e: logger.error(f"Failed to notify removed admin {admin_id_remove}: {e}")
        else: bot.reply_to(message, f"❌ Failed to remove admin `{admin_id_remove}`. Check logs.")
    except ValueError:
        bot.reply_to(message, "⚠️ Invalid ID. Send numerical ID or /cancel.")
        msg = bot.send_message(message.chat.id, "👑 Enter Admin ID to remove or /cancel.")
        bot.register_next_step_handler(msg, process_remove_admin_id)
    except Exception as e: logger.error(f"Error processing remove admin: {e}", exc_info=True); bot.reply_to(message, "Error.")

def list_admins_callback(call):
    bot.answer_callback_query(call.id)
    try:
        admin_list_str = "\n".join(f"- `{aid}` {'(Owner)' if aid == OWNER_ID else ''}" for aid in sorted(list(admin_ids)))
        if not admin_list_str: admin_list_str = "(No Owner/Admins configured!)"
        bot.edit_message_text(f"👑 Current Admins:\n\n{admin_list_str}", call.message.chat.id,
                              call.message.message_id, reply_markup=create_admin_panel(), parse_mode='Markdown')
    except Exception as e: logger.error(f"Error listing admins: {e}")

def add_subscription_init_callback(call):
    bot.answer_callback_query(call.id)
    msg = bot.send_message(call.message.chat.id, "💳 Enter User ID & days (e.g., `12345678 30`).\n/cancel to abort.")
    bot.register_next_step_handler(msg, process_add_subscription_details)

def process_add_subscription_details(message):
    admin_id_check = message.from_user.id 
    if admin_id_check not in admin_ids: bot.reply_to(message, "⚠️ Not authorized."); return
    if message.text.lower() == '/cancel': bot.reply_to(message, "Sub add cancelled."); return
    try:
        parts = message.text.split();
        if len(parts) != 2: raise ValueError("Incorrect format")
        sub_user_id = int(parts[0].strip()); days = int(parts[1].strip())
        if sub_user_id <= 0 or days <= 0: raise ValueError("User ID/days must be positive")

        current_expiry = user_subscriptions.get(sub_user_id, {}).get('expiry')
        start_date_new_sub = datetime.now() # Renamed
        if current_expiry and current_expiry > start_date_new_sub: start_date_new_sub = current_expiry
        new_expiry = start_date_new_sub + timedelta(days=days)
        save_subscription(sub_user_id, new_expiry)

        logger.info(f"Sub for {sub_user_id} by admin {admin_id_check}. Expiry: {new_expiry:%Y-%m-%d}")
        bot.reply_to(message, f"✅ Sub for `{sub_user_id}` by {days} days.\nNew expiry: {new_expiry:%Y-%m-%d}")
        try: bot.send_message(sub_user_id, f"🎉 Sub activated/extended by {days} days! Expires: {new_expiry:%Y-%m-%d}.")
        except Exception as e: logger.error(f"Failed to notify {sub_user_id} of new sub: {e}")
    except ValueError as e:
        bot.reply_to(message, f"⚠️ Invalid: {e}. Format: `ID days` or /cancel.")
        msg = bot.send_message(message.chat.id, "💳 Enter User ID & days, or /cancel.")
        bot.register_next_step_handler(msg, process_add_subscription_details)
    except Exception as e: logger.error(f"Error processing add sub: {e}", exc_info=True); bot.reply_to(message, "Error.")

def remove_subscription_init_callback(call):
    bot.answer_callback_query(call.id)
    msg = bot.send_message(call.message.chat.id, "💳 Enter User ID to remove sub.\n/cancel to abort.")
    bot.register_next_step_handler(msg, process_remove_subscription_id)

def process_remove_subscription_id(message):
    admin_id_check = message.from_user.id
    if admin_id_check not in admin_ids: bot.reply_to(message, "⚠️ Not authorized."); return
    if message.text.lower() == '/cancel': bot.reply_to(message, "Sub removal cancelled."); return
    try:
        sub_user_id_remove = int(message.text.strip()) # Renamed
        if sub_user_id_remove <= 0: raise ValueError("ID must be positive")
        if sub_user_id_remove not in user_subscriptions:
            bot.reply_to(message, f"⚠️ User `{sub_user_id_remove}` no active sub in memory."); return
        remove_subscription_db(sub_user_id_remove) 
        logger.warning(f"Sub removed for {sub_user_id_remove} by admin {admin_id_check}.")
        bot.reply_to(message, f"✅ Sub for `{sub_user_id_remove}` removed.")
        try: bot.send_message(sub_user_id_remove, "ℹ️ Your subscription removed by admin.")
        except Exception as e: logger.error(f"Failed to notify {sub_user_id_remove} of sub removal: {e}")
    except ValueError:
        bot.reply_to(message, "⚠️ Invalid ID. Send numerical ID or /cancel.")
        msg = bot.send_message(message.chat.id, "💳 Enter User ID to remove sub from, or /cancel.")
        bot.register_next_step_handler(msg, process_remove_subscription_id)
    except Exception as e: logger.error(f"Error processing remove sub: {e}", exc_info=True); bot.reply_to(message, "Error.")

def check_subscription_init_callback(call):
    bot.answer_callback_query(call.id)
    msg = bot.send_message(call.message.chat.id, "💳 Enter User ID to check sub.\n/cancel to abort.")
    bot.register_next_step_handler(msg, process_check_subscription_id)

def process_check_subscription_id(message):
    admin_id_check = message.from_user.id
    if admin_id_check not in admin_ids: bot.reply_to(message, "⚠️ Not authorized."); return
    if message.text.lower() == '/cancel': bot.reply_to(message, "Sub check cancelled."); return
    try:
        sub_user_id_check = int(message.text.strip()) # Renamed
        if sub_user_id_check <= 0: raise ValueError("ID must be positive")
        if sub_user_id_check in user_subscriptions:
            expiry_dt = user_subscriptions[sub_user_id_check].get('expiry')
            if expiry_dt:
                if expiry_dt > datetime.now():
                    days_left = (expiry_dt - datetime.now()).days
                    bot.reply_to(message, f"✅ User `{sub_user_id_check}` active sub.\nExpires: {expiry_dt:%Y-%m-%d %H:%M:%S} ({days_left} days left).")
                else:
                    bot.reply_to(message, f"⚠️ User `{sub_user_id_check}` expired sub (On: {expiry_dt:%Y-%m-%d %H:%M:%S}).")
                    remove_subscription_db(sub_user_id_check) # Clean up
            else: bot.reply_to(message, f"⚠️ User `{sub_user_id_check}` in sub list, but expiry missing. Re-add if needed.")
        else: bot.reply_to(message, f"ℹ️ User `{sub_user_id_check}` no active sub record.")
    except ValueError:
        bot.reply_to(message, "⚠️ Invalid ID. Send numerical ID or /cancel.")
        msg = bot.send_message(message.chat.id, "💳 Enter User ID to check, or /cancel.")
        bot.register_next_step_handler(msg, process_check_subscription_id)
    except Exception as e: logger.error(f"Error processing check sub: {e}", exc_info=True); bot.reply_to(message, "Error.")

# --- End Callback Query Handlers ---

# --- SAFETY: Crash Watchdog ---
_notified_crashes = set()  # script_keys we've already alerted about (final failure), so we don't spam
MAX_AUTO_RESTARTS = 3          # give up after this many auto-restarts in a row
RESTART_COOLDOWN_SECONDS = 10  # wait a bit before restarting, to avoid a tight crash loop
_restart_counts = {}  # script_key -> consecutive auto-restart count

class _FakeChat:
    __slots__ = ('id',)
    def __init__(self, id):
        self.id = id

class _FakeMessage:
    """Minimal stand-in for a telebot Message, just enough for run_script's
    reply_to/chat.id usage when the watchdog auto-restarts a bot with no
    real incoming message to reply to."""
    __slots__ = ('chat', 'message_id')
    def __init__(self, chat_id):
        self.chat = _FakeChat(chat_id)
        self.message_id = None

def watchdog_loop():
    """Background thread: periodically checks every running hosted script and,
    if its process died on its own (crash, uncaught exception, OOM-kill, etc.),
    tries auto-restarting it a limited number of times (MAX_AUTO_RESTARTS) with
    a cooldown between attempts. If it keeps crashing past that limit, it gives
    up and notifies the user with the tail of its log instead of looping
    forever burning CPU/RAM on a script that's broken at startup."""
    while True:
        try:
            for script_key, info in list(bot_scripts.items()):
                process = info.get('process')
                if process is None:
                    continue
                if process.poll() is not None:  # process has exited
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

                    # Clean up the dead process entry so /checkfiles etc. don't show it as running
                    try:
                        if info.get('log_file') and not info['log_file'].closed:
                            info['log_file'].close()
                    except Exception:
                        pass
                    bot_scripts.pop(script_key, None)

                    restart_count = _restart_counts.get(script_key, 0)
                    script_path = info.get('script_path') or os.path.join(info.get('user_folder', ''), file_name)
                    can_retry = (
                        restart_count < MAX_AUTO_RESTARTS
                        and info.get('type') == 'py'
                        and os.path.exists(script_path)
                    )

                    if can_retry:
                        _restart_counts[script_key] = restart_count + 1
                        logger.warning(f"watchdog: auto-restarting '{file_name}' (attempt {restart_count + 1}/{MAX_AUTO_RESTARTS}) after cooldown...")
                        if chat_id:
                            try:
                                bot.send_message(chat_id, f"⚠️ `{file_name}` crashed (exit code {exit_code}). Auto-restarting (attempt {restart_count + 1}/{MAX_AUTO_RESTARTS})...", parse_mode='Markdown')
                            except Exception as e:
                                logger.error(f"watchdog: failed to notify chat {chat_id} about restart of {script_key}: {e}")
                        time.sleep(RESTART_COOLDOWN_SECONDS)
                        try:
                            fake_message = _FakeMessage(chat_id)
                            run_script(script_path, info.get('script_owner_id'), info.get('user_folder'), file_name, fake_message)
                        except Exception as e:
                            logger.error(f"watchdog: auto-restart of {script_key} failed to launch: {e}", exc_info=True)
                        continue

                    # Exhausted retries (or not eligible) -- alert once and stop trying
                    if script_key in _notified_crashes:
                        continue
                    _notified_crashes.add(script_key)
                    _restart_counts.pop(script_key, None)
                    if chat_id:
                        try:
                            msg = f"❌ Your bot `{file_name}` stopped and could not be auto-restarted (exit code {exit_code})."
                            if tail:
                                msg += f"\n\nLast log lines:\n```\n{tail}\n```"
                            bot.send_message(chat_id, msg, parse_mode='Markdown')
                        except Exception as e:
                            logger.error(f"watchdog: failed to notify chat {chat_id} about {script_key}: {e}")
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
if __name__ == '__main__':
    logger.info("="*40 + "\n🤖 Bot Starting Up...\n" + f"🐍 Python: {sys.version.split()[0]}\n" +
                f"🔧 Base Dir: {BASE_DIR}\n📁 Upload Dir: {UPLOAD_BOTS_DIR}\n" +
                f"📊 Data Dir: {IROTECH_DIR}\n🔑 Owner ID: {OWNER_ID}\n🛡️ Admins: {admin_ids}\n" + "="*40)
    keep_alive()
    start_watchdog()
    logger.info("🚀 Starting polling...")
    while True:
        try:
            bot.infinity_polling(logger_level=logging.INFO, timeout=60, long_polling_timeout=30)
        except requests.exceptions.ReadTimeout: logger.warning("Polling ReadTimeout. Restarting in 5s..."); time.sleep(5)
        except requests.exceptions.ConnectionError as ce: logger.error(f"Polling ConnectionError: {ce}. Retrying in 15s..."); time.sleep(15)
        except Exception as e:
            logger.critical(f"💥 Unrecoverable polling error: {e}", exc_info=True)
            logger.info("Restarting polling in 30s due to critical error..."); time.sleep(30)
        finally: logger.warning("Polling attempt finished. Will restart if in loop."); time.sleep(1)
