import os
import re
import logging
import asyncio
import threading
import json
from decimal import Decimal, ROUND_DOWN
import urllib.error
import urllib.request
from types import SimpleNamespace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Optional

import psycopg
from dotenv import load_dotenv
from telethon import TelegramClient, events
from telethon.sessions import StringSession
from telethon.errors import FloodWaitError

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)


# ============================================================
# HEALTH SERVER (RENDER)
# ============================================================

class HealthHandler(BaseHTTPRequestHandler):
    def _send_ok(self, send_body: bool = True):
        body = b"OK"
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if send_body:
            self.wfile.write(body)

    def do_GET(self):
        self._send_ok(send_body=True)

    def do_HEAD(self):
        self._send_ok(send_body=False)

    def log_message(self, format, *args):
        return


def start_health_server():
    raw_port = os.getenv("PORT", "").strip()
    port = int(raw_port) if raw_port else 10000
    server = ThreadingHTTPServer(("0.0.0.0", port), HealthHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    logging.info("Health server listening on 0.0.0.0:%s", port)


def required(name):
    value = os.getenv(name, "").strip()

    if not value:
        raise RuntimeError(f"Missing required variable: {name}")

    return value


def integer(name):
    try:
        return int(required(name))
    except Exception:
        raise RuntimeError(f"{name} must be a valid integer")


def int_set(value):
    result = set()

    for item in value.split(","):
        item = item.strip()

        if not item:
            continue

        try:
            result.add(int(item))
        except Exception:
            logging.warning("Invalid integer ignored: %s", item)

    return result


# ============================================================
# ENV VARIABLES
# ============================================================

API_ID = integer("API_ID")
API_HASH = required("API_HASH")
BOT_TOKEN = required("BOT_TOKEN")

OWNER_ID = integer("OWNER_ID")
SOURCE_CHAT_ID = integer("SOURCE_CHAT_ID")

DATABASE_URL = required("DATABASE_URL")


# ============================================================
# ADMINS
# ============================================================

ADMIN_IDS = int_set(os.getenv("ADMIN_IDS", ""))
ADMIN_IDS.add(OWNER_ID)


# ============================================================
# TARGET CHAT IDS
# ============================================================

TARGET_CHAT_IDS = list(int_set(os.getenv("TARGET_CHAT_IDS", "")))

if not TARGET_CHAT_IDS:
    raise RuntimeError("TARGET_CHAT_IDS is empty")


# ============================================================
# PERSONAL CHANNELS
# ============================================================

def parse_personal_channels(value):
    result = {}

    if not value:
        return result

    for item in value.split(";"):
        item = item.strip()

        if not item or ":" not in item:
            continue

        user_part, channel_part = item.split(":", 1)

        try:
            user_id = int(user_part.strip())
            channel_id = int(channel_part.strip())
            result[user_id] = channel_id
        except Exception:
            logging.warning("Invalid PERSONAL_CHANNELS entry: %s", item)

    return result


PERSONAL_CHANNELS = parse_personal_channels(
    os.getenv("PERSONAL_CHANNELS", "")
)


# ============================================================
# USER BLOCKED TARGETS
# ============================================================

def parse_blocked_targets(value):
    result = {}

    if not value:
        return result

    for item in value.split(";"):
        item = item.strip()

        if not item or ":" not in item:
            continue

        user_part, targets_part = item.split(":", 1)

        try:
            user_id = int(user_part.strip())
        except Exception:
            logging.warning("Invalid blocked user: %s", user_part)
            continue

        blocked = set()

        for target in targets_part.split(","):
            target = target.strip()

            if not target:
                continue

            try:
                blocked.add(int(target))
            except Exception:
                logging.warning("Invalid blocked target: %s", target)

        if blocked:
            result[user_id] = blocked

    return result


USER_BLOCKED_TARGETS = parse_blocked_targets(
    os.getenv("USER_BLOCKED_TARGETS", "")
)


# ============================================================
# DATABASE (POSTGRESQL / SUPABASE)
# ============================================================

db_conn = None
db_lock = asyncio.Lock()


def _get_db_conn():
    global db_conn

    if db_conn is None or db_conn.closed or db_conn.broken:
        url = DATABASE_URL
        if url.startswith("postgres://"):
            url = "postgresql://" + url[len("postgres://"):]

        kwargs = {
            "autocommit": True,
            "prepare_threshold": None,
            "connect_timeout": 10,
        }
        if "sslmode=" not in url:
            kwargs["sslmode"] = "require"

        db_conn = psycopg.connect(url, **kwargs)

    return db_conn


def _close_db_conn():
    global db_conn

    if db_conn is not None:
        try:
            db_conn.close()
        except Exception:
            pass
        db_conn = None


def _run_db(operation):
    try:
        conn = _get_db_conn()
        return operation(conn)
    except (psycopg.OperationalError, psycopg.InterfaceError):
        logging.warning("Database connection dropped, reconnecting...")
        _close_db_conn()
        conn = _get_db_conn()
        return operation(conn)


def init_db():
    def _op(conn):
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS published_messages (
                    source_msg_id BIGINT NOT NULL,
                    target_chat_id BIGINT NOT NULL,
                    target_msg_id BIGINT NOT NULL,
                    PRIMARY KEY (source_msg_id, target_chat_id)
                )
                """
            )

    _run_db(_op)


async def save_mapping(source_msg_id, target_chat_id, target_msg_id):
    def _op(conn):
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO published_messages
                (source_msg_id, target_chat_id, target_msg_id)
                VALUES (%s, %s, %s)
                ON CONFLICT (source_msg_id, target_chat_id)
                DO UPDATE SET target_msg_id = EXCLUDED.target_msg_id
                """,
                (int(source_msg_id), int(target_chat_id), int(target_msg_id))
            )

    async with db_lock:
        await asyncio.to_thread(_run_db, _op)


async def get_mappings(source_msg_id):
    def _op(conn):
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT target_chat_id, target_msg_id
                FROM published_messages
                WHERE source_msg_id = %s
                """,
                (int(source_msg_id),)
            )
            return cur.fetchall()

    async with db_lock:
        return await asyncio.to_thread(_run_db, _op)


async def delete_all_mappings(source_msg_id):
    def _op(conn):
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM published_messages WHERE source_msg_id = %s",
                (int(source_msg_id),)
            )

    async with db_lock:
        await asyncio.to_thread(_run_db, _op)


# ============================================================
# BOT CLIENT
# ============================================================

bot_client = TelegramClient(
    "lex_publisher_bot_2",
    API_ID,
    API_HASH
)


# ============================================================
# USER CLIENT
# ============================================================

USER_SESSION = os.getenv("USER_SESSION", "").strip()

if not USER_SESSION:
    raise RuntimeError("USER_SESSION is required.")

user_client = TelegramClient(
    StringSession(USER_SESSION),
    API_ID,
    API_HASH
)


# ============================================================
# TARGETS
# ============================================================

def get_targets_for_user(sender_id: Optional[int]):
    targets = list(TARGET_CHAT_IDS)

    if sender_id is not None:
        personal = PERSONAL_CHANNELS.get(sender_id)

        if personal:
            targets.append(personal)

    targets = list(dict.fromkeys(targets))

    blocked = USER_BLOCKED_TARGETS.get(sender_id, set())

    targets = [t for t in targets if t not in blocked]

    return targets


# ============================================================
# SEND AS
# ============================================================

async def send_with_send_as(target_chat_id, message, reply_to=None):
    try:
        sent = await user_client.send_message(
            entity=target_chat_id,
            message=message,
            reply_to=reply_to,
            send_as=target_chat_id
        )

        logging.info("SEND AS SUCCESS -> %s", target_chat_id)

        return sent

    except FloodWaitError as e:
        logging.warning("USER FLOOD WAIT: %s seconds", e.seconds)

        await asyncio.sleep(e.seconds)

        try:
            return await user_client.send_message(
                entity=target_chat_id,
                message=message,
                reply_to=reply_to,
                send_as=target_chat_id
            )
        except Exception as retry_error:
            logging.error(
                "SEND AS RETRY FAILED -> %s: %s",
                target_chat_id,
                retry_error
            )

    except Exception as e:
        logging.warning("SEND AS FAILED -> %s: %s", target_chat_id, e)

    return None


# ============================================================
# BOT FALLBACK
# ============================================================

async def send_with_bot(target_chat_id, message, reply_to=None):
    try:
        return await bot_client.send_message(
            entity=target_chat_id,
            message=message,
            reply_to=reply_to
        )

    except FloodWaitError as e:
        logging.warning("BOT FLOOD WAIT: %s seconds", e.seconds)

        await asyncio.sleep(e.seconds)

        try:
            return await bot_client.send_message(
                entity=target_chat_id,
                message=message,
                reply_to=reply_to
            )
        except Exception as retry_error:
            logging.error(
                "BOT RETRY FAILED -> %s: %s",
                target_chat_id,
                retry_error
            )

    except Exception as e:
        logging.error("BOT SEND FAILED -> %s: %s", target_chat_id, e)

    return None


async def send_to_target(target_chat_id, message, reply_to=None):
    sent = await send_with_send_as(target_chat_id, message, reply_to)

    if sent:
        return sent

    logging.info("USING BOT FALLBACK -> %s", target_chat_id)

    return await send_with_bot(target_chat_id, message, reply_to)


# ============================================================
# REPLY MAPPING
# ============================================================

async def find_reply_target(source_reply_msg_id, target_chat_id):
    mappings = await get_mappings(source_reply_msg_id)

    for chat_id, target_msg_id in mappings:
        if int(chat_id) == int(target_chat_id):
            return target_msg_id

    return None


# ============================================================
# USERNAME CHECK
# ============================================================

# معرّف تيليغرام: يبدأ بحرف، 5 إلى 32 خانة (حروف إنجليزية أو أرقام أو _)
# ولا يكون ملتصقاً بحرف قبله (حتى لا يُحسب الإيميل مثل a@b.com)
USERNAME_RE = re.compile(r"(?<![A-Za-z0-9_])@[A-Za-z][A-Za-z0-9_]{4,31}")


def has_username(message):

    text = message.text or ""

    return bool(USERNAME_RE.search(text))


QUOTE_OPEN = ('"', "“", "”", "«")
QUOTE_CLOSE = ('"', "”", "“", "»")


def is_quoted(message):
    """الرسالة تبدأ وتنتهي بعلامة تنصيص: "هكذا تُنشر" """

    text = (message.text or "").strip()

    if len(text) < 2:
        return False

    return text.startswith(QUOTE_OPEN) and text.endswith(QUOTE_CLOSE)


async def is_reply_to_published(message):
    """هل الرسالة رد على منشور تم نشره سابقاً؟"""

    try:

        if not message.is_reply:
            return False

        reply_msg = await message.get_reply_message()

        if not reply_msg:
            return False

        mappings = await get_mappings(reply_msg.id)

        return bool(mappings)

    except Exception as e:

        logging.warning("REPLY CHECK FAILED: %s", e)

        return False


async def should_publish(message):
    """تُنشر الرسالة إذا فيها معرّف @ أو كانت رداً على منشور منشور."""

    # الملصقات و GIF تُنشر دائماً بدون شرط
    if message.sticker or message.gif:
        return True

    if has_username(message):
        return True

    if is_quoted(message):
        return True

    return await is_reply_to_published(message)


# ============================================================
# PUBLISH
# ============================================================

async def publish_message(message, sender_id=None):

    if not message:
        return

    source_msg_id = message.id

    # ========================================================
    # LOCAL ONLY
    # أي رسالة تبدأ بـ "." لا يتم نشرها في أي Target
    # وتبقى فقط في SOURCE_CHAT_ID
    # ========================================================

    if message.text and message.text.strip().startswith("."):

        logging.info(
            "LOCAL ONLY MESSAGE -> %s | sender=%s",
            source_msg_id,
            sender_id
        )

        return

    # ========================================================
    # لا يتم النشر إلا إذا كانت الرسالة تحتوي على @
    # ========================================================

    if not await should_publish(message):

        logging.info(
            "NO @USERNAME AND NOT A REPLY TO PUBLISHED -> NOT PUBLISHED | %s | sender=%s",
            source_msg_id,
            sender_id
        )

        return

    # ========================================================
    # NORMAL TARGETS
    # ========================================================

    start_calc(sender_id, message.text)

    targets = get_targets_for_user(sender_id)

    if not targets:
        return

    reply_source_id = None

    try:
        if message.is_reply:
            reply_msg = await message.get_reply_message()

            if reply_msg:
                reply_source_id = reply_msg.id

    except Exception as e:
        logging.warning("REPLY DETECTION FAILED: %s", e)

    # النشر في عدة قنوات في نفس الوقت (5 على الأكثر) باش يكون أسرع
    limit = asyncio.Semaphore(5)

    async def publish_to(target_chat_id):
        async with limit:

            try:
                reply_to = None

                if reply_source_id:
                    reply_to = await find_reply_target(
                        reply_source_id,
                        target_chat_id
                    )

                sent = await send_to_target(
                    target_chat_id,
                    message,
                    reply_to
                )

                if sent:
                    await save_mapping(
                        source_msg_id,
                        target_chat_id,
                        sent.id
                    )

                    logging.info(
                        "PUBLISHED %s -> %s -> %s",
                        source_msg_id,
                        target_chat_id,
                        sent.id
                    )

            except Exception as e:
                logging.error("PUBLISH ERROR -> %s: %s", target_chat_id, e)

    await asyncio.gather(*(publish_to(target) for target in targets))


# ============================================================
# CONTROL COMMANDS
# ============================================================

# ============================================================
# QUICK AD: "150 0.940"
# ============================================================

QUICK_AD_RE = re.compile(r"^\s*(?:@([A-Za-z0-9_]+)\s+)?(\d+(?:[.,]\d+)?[Kk]?(?:\s*\+\s*\d+(?:[.,]\d+)?[Kk]?)*)\s+(\d+(?:[.,]\d+)?)(?:\s+(0|[Bb]2[Bb]|[Pp]2[Bb]|[Pp]2[Pp]))?(?:\s+([MmمCc]))?\s*$")


# قالب خاص لكل ناشر (المعرف بحروف صغيرة). {amount} الكمية و {price} السعر
AD_TEMPLATES = {
    "madjid_m7": (
        "➡️ 🔴\n\n"
        "➡️ {amount}\n\n"
        "➡️ {price}\n\n"
        "➡️ Myfin ✅✅\n\n"
        "➡️ @Madjid_M7\n\n"
        "➡️I  نرسلك بعد ما يحرر البائع"
    ),
    "tarike113": (
        "➡️  {amount} 💸\n\n"
        "➡️ {price}\n\n"
        "➡️ @Tarike113\n\n"
        "⬅️ ممنوع تفعيل الحذف الذاتي للمحادثة 🚫\n"
        "⬅️ احذف من جيهتك فقط اذا اردت\n"
        "⬅️التحرير بعد ما يحرر البائع"
    ),
    "amindesetif": (
        "➡️ 🔴\n"
        "➡️ {amount}\n"
        "➡️ {price}\n"
        "➡️ @amindesetif\n"
        "➡️ MYFIN ✅\n"
        "⬅️ ممنوع تفعيل الحذف الذاتي للمحادثة 🚫\n"
        "⬅️ احذف من جيهتك فقط اذا اردت\n"
        "⬅️التحرير بعد ما يحرر البائع"
    ),
    "seiben888": (
        "🔴 مترسلش خفيف مكلاه تحجز\n\n"
        "➡️ {amount}\n\n"
        "➡️ {price}\n\n"
        "➡️ Myfin ✅\n\n\n"
        "@seiben888"
    ),
    "its_kazanix": (
        "🔴\n\n"
        "➡️ {amount}\n\n"
        "➡️ {price}\n\n"
        "➡️Myfin ✅️\n\n"
        "➡️@Its_Kazanix"
    ),
}

DEFAULT_AD_TEMPLATE = (
    "🔴 {amount}\n\n"
    "➡️ {price}\n\n"
    "➡️ myfin✅️\n\n"
    "@{username}"
)


# بلدان SEPA: يكتب رمز البلد مع المبلغ، مثلا "100 0.940 PL"
SEPA_CODES = (
    "AT BE BG HR CY CZ DK EE FI FR DE GR HU IE IT LV LT LU MT NL PL PT "
    "RO SK SI ES SE IS LI NO CH GB GI MC SM AD VA AL ME MD MK RS"
).split()

IBAN_CODE_RE = re.compile(
    r"(?<=\s)(?:" + "|".join(SEPA_CODES) + r")(?=\s|$)",
    re.IGNORECASE
)


def split_iban(text):
    codes = [code.upper() for code in IBAN_CODE_RE.findall(text)]
    return IBAN_CODE_RE.sub("", text).rstrip(), codes


def iban_line(codes):
    names = []

    for code in codes:
        flag = "".join(chr(0x1F1E6 + ord(c) - ord("A")) for c in code)
        names.append(f"{flag} {code}")

    return "➡️ IBAN " + " / ".join(names)


async def apply_quick_ad(event):
    message = event.message

    if message.media:
        return

    text, codes = split_iban(message.message or "")
    match = QUICK_AD_RE.match(text)

    if not match:
        return

    target, amount, price, option, split = match.groups()

    # في اللخر: "M" ولا "م" = المبلغ مقسم، "C" = دفعة وحدة
    if split:
        note = "1 pay only" if split.lower() == "c" else "m9asem"
        amount = f"{amount} {note}"

    # "@معرف" فوق الأعداد = النشر بقالب صاحب المعرف
    username = target

    if not username:
        sender = await event.get_sender()
        username = getattr(sender, "username", None)

    if not username:
        logging.warning("QUICK AD: sender %s has no username", event.sender_id)
        return

    template = AD_TEMPLATES.get(username.lower(), DEFAULT_AD_TEMPLATE)

    message.text = template.format(
        amount=amount,
        price=price,
        username=username
    )

    # في بلاصة Myfin: "0" = بلا Myfin، ولا نوع التحويل B2B / P2B / P2P
    if option:
        label = "MYFIN ❌❌" if option == "0" else option.upper()

        message.text, found = re.subn(
            r"(?im)^.*myfin.*$",
            f"➡️ {label}",
            message.text
        )

        # القالب اللي ما فيهش سطر Myfin: نزيدوه قبل المعرف
        if not found:
            message.text = re.sub(
                r"(?m)^(?=.*@)",
                f"➡️ {label}\n\n",
                message.text,
                count=1
            )
    # سطر IBAN يجي مباشرة تحت السعر
    if codes:
        message.text = re.sub(
            rf"(?m)^(➡️\s*{re.escape(price)})[ \t]*$",
            # نفس الفراغ تاع القالب: القالب الصغير بلا أسطر فارغة
            lambda m: (
                m.group(1)
                + ("\n\n" if "\n\n" in m.string else "\n")
                + iban_line(codes)
            ),
            message.text,
            count=1
        )

    message.entities = None
    message.message = message.text


# ============================================================
# PRICE BUTTONS: اكتب الكمية برك ثم اختر السعر
# ============================================================

AMOUNT_ONLY_RE = re.compile(
    r"^\s*(?:@([A-Za-z0-9_]+)\s+)?"
    r"(\d+(?:[.,]\d+)?[Kk]?(?:\s*\+\s*\d+(?:[.,]\d+)?[Kk]?)*)(?:\s+([MmمCc]))?\s*$"
)

BUTTON_PRICES = ["0.938", "0.939", "0.940", "0.941", "0.942", "0.943", "0.944"]

# رسائل راهي تتنشر دوك (ضد الضغط مرتين)
publishing_now = set()


def is_amount_only(message):
    if message.media or message.is_reply:
        return False

    return bool(AMOUNT_ONLY_RE.match(split_iban(message.message or "")[0]))


TRANSFER_TYPES = ["B2B", "P2B", "P2P"]


def price_buttons(msg_id, owner_id, kind=None):
    def button(text, price, flag):
        return {
            "text": text,
            "callback_data": f"ad:{msg_id}:{owner_id}:{price}:{flag}"
        }

    # kind: نوع التحويل المختار، ولا None للأزرار الأولى
    marks = [(kind, f" {kind}")] if kind else [("", ""), ("0", " ❌")]
    rows = []

    for flag, mark in marks:
        row = [button(price + mark, price, flag) for price in BUTTON_PRICES]
        rows.extend([row[:4], row[4:]])

    if kind:
        rows.append([button("⬅️ رجوع", "", "")])
    else:
        rows.append([button(t, "", t) for t in TRANSFER_TYPES])

    return {"inline_keyboard": rows}


# ------------------------------------------------------------
# الرسائل الخاصة داخل القروب (Ephemeral) ما تخدمش بـ Telethon،
# على هذا نستعملو Bot API مباشرة للأزرار
# ------------------------------------------------------------

def _bot_api_request(method, params):
    request = urllib.request.Request(
        f"https://api.telegram.org/bot{BOT_TOKEN}/{method}",
        data=json.dumps(params).encode(),
        headers={"Content-Type": "application/json"}
    )

    try:
        with urllib.request.urlopen(request, timeout=40) as response:
            return json.load(response)["result"]

    except urllib.error.HTTPError as e:
        raise RuntimeError(
            f"{method}: {e.read().decode(errors='replace')}"
        ) from None


async def bot_api(method, **params):
    return await asyncio.to_thread(_bot_api_request, method, params)


async def price_button_pressed(query):
    query_id = query["id"]
    user = query["from"]
