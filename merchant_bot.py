import os
import re
import logging
import asyncio
import threading
import json
import html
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
from telethon.tl.types import MessageEntityCustomEmoji
from telethon.errors import FloodWaitError, MessageNotModifiedError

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


# ============================================================
# CONFIG HELPERS
# ============================================================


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


def int_list(value):
    result = []

    for item in value.split(","):
        item = item.strip()

        if not item:
            continue

        try:
            result.append(int(item))
        except Exception:
            logging.warning("Invalid integer ignored: %s", item)

    return list(dict.fromkeys(result))


def int_set(value):
    return set(int_list(value))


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
# TARGET CHAT IDS (يحافظ على ترتيب القنوات بدون تكرار)
# ============================================================

TARGET_CHAT_IDS = int_list(os.getenv("TARGET_CHAT_IDS", ""))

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

        blocked = int_set(targets_part)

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
        with conn.transaction():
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
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS calc_items (
                        source_msg_id BIGINT NOT NULL,
                        part_idx INT NOT NULL,
                        user_id BIGINT NOT NULL,
                        expression TEXT NOT NULL DEFAULT '',
                        amount NUMERIC NOT NULL,
                        cancelled BOOLEAN NOT NULL DEFAULT FALSE,
                        PRIMARY KEY (source_msg_id, part_idx)
                    )
                    """
                )
                cur.execute(
                    """
                    CREATE INDEX IF NOT EXISTS idx_calc_items_user_id
                    ON calc_items (user_id)
                    """
                )
                # ترقية تلقائية لبيانات الجدول القديم calc_totals إن وجد (بلا ضياع المجموع)
                cur.execute(
                    """
                    SELECT EXISTS (
                        SELECT 1
                        FROM information_schema.tables
                        WHERE table_schema = current_schema()
                          AND table_name = 'calc_totals'
                    )
                    """
                )
                if cur.fetchone()[0]:
                    cur.execute(
                        """
                        INSERT INTO calc_items
                        (source_msg_id, part_idx, user_id, expression, amount, cancelled)
                        SELECT source_msg_id, 0, user_id, '', amount, FALSE
                        FROM calc_totals
                        ON CONFLICT (source_msg_id, part_idx) DO NOTHING
                        """
                    )
                    cur.execute(
                        """
                        SELECT EXISTS (
                            SELECT 1
                            FROM information_schema.tables
                            WHERE table_schema = current_schema()
                              AND table_name = 'calc_totals_backup'
                        )
                        """
                    )
                    if cur.fetchone()[0]:
                        cur.execute("DROP TABLE calc_totals")
                    else:
                        cur.execute("ALTER TABLE calc_totals RENAME TO calc_totals_backup")

    _run_db(_op)


async def calc_query(sql, params):
    def _op(conn):
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchone() if cur.description else None

    async with db_lock:
        return await asyncio.to_thread(_run_db, _op)


async def get_total(user_id):
    row = await calc_query(
        """
        SELECT COALESCE(SUM(amount), 0)
        FROM calc_items
        WHERE user_id = %s AND NOT cancelled
        """,
        (int(user_id),)
    )
    return f"{row[0]:.2f}"


async def clear_total(user_id):
    await calc_query(
        "DELETE FROM calc_items WHERE user_id = %s",
        (int(user_id),)
    )


async def save_calc_items(source_msg_id, user_id, results):
    """حفظ كل دفعة من الإعلان كصف مستقل ويرجع المجموع الحالي للمستخدم."""
    source_msg_id = int(source_msg_id)
    user_id = int(user_id)

    def _op(conn):
        with conn.transaction():
            with conn.cursor() as cur:
                # يحافظ على user_id الأصلي إذا كان موجوداً
                cur.execute(
                    """
                    SELECT user_id
                    FROM calc_items
                    WHERE source_msg_id = %s
                    ORDER BY part_idx
                    LIMIT 1
                    """,
                    (source_msg_id,)
                )
                row = cur.fetchone()
                owner_id = int(row[0]) if row else user_id

                cur.execute(
                    """
                    DELETE FROM calc_items
                    WHERE source_msg_id = %s AND part_idx >= %s
                    """,
                    (source_msg_id, len(results))
                )

                for part_idx, (expression, number) in enumerate(results):
                    amount = Decimal(number)
                    cur.execute(
                        """
                        INSERT INTO calc_items
                        (source_msg_id, part_idx, user_id, expression, amount, cancelled)
                        VALUES (%s, %s, %s, %s, %s, TRUE)
                        ON CONFLICT (source_msg_id, part_idx)
                        DO UPDATE SET
                            expression = EXCLUDED.expression,
                            amount = EXCLUDED.amount,
                            cancelled = CASE
                                WHEN calc_items.amount IS DISTINCT FROM EXCLUDED.amount
                                  OR calc_items.expression IS DISTINCT FROM EXCLUDED.expression
                                THEN TRUE
                                ELSE calc_items.cancelled
                            END
                        """,
                        (source_msg_id, part_idx, owner_id, expression, amount)
                    )

                cur.execute(
                    """
                    SELECT COALESCE(SUM(amount), 0)
                    FROM calc_items
                    WHERE user_id = %s AND NOT cancelled
                    """,
                    (owner_id,)
                )
                return f"{cur.fetchone()[0]:.2f}"

    async with db_lock:
        if source_msg_id in deleting_now:
            return None
        return await asyncio.to_thread(_run_db, _op)


async def set_calc_cancelled(source_msg_id, part_idx, user_id, cancelled):
    """إلغاء أو إعادة تفعيل دفعة محددة وإرجاع بياناتها والمجموع الحقيقي."""
    source_msg_id = int(source_msg_id)
    part_idx = int(part_idx)
    user_id = int(user_id)
    cancelled = bool(cancelled)

    def _op(conn):
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE calc_items
                    SET cancelled = %s
                    WHERE source_msg_id = %s
                      AND part_idx = %s
                      AND user_id = %s
                    RETURNING expression, amount, cancelled
                    """,
                    (cancelled, source_msg_id, part_idx, user_id)
                )
                item = cur.fetchone()

                total_parts = 0
                if item is not None:
                    cur.execute(
                        "SELECT COUNT(*) FROM calc_items WHERE source_msg_id = %s",
                        (source_msg_id,)
                    )
                    total_parts = int(cur.fetchone()[0])

                cur.execute(
                    """
                    SELECT COALESCE(SUM(amount), 0)
                    FROM calc_items
                    WHERE user_id = %s AND NOT cancelled
                    """,
                    (user_id,)
                )
                current_total = f"{cur.fetchone()[0]:.2f}"

                return item, total_parts, current_total

    async with db_lock:
        return await asyncio.to_thread(_run_db, _op)


async def forget_calc(source_msg_id):
    # الإعلان تحذف أو ما بقاش فيه أرقام = يتنحاو كامل دفعاته من المجموع
    try:
        await calc_query(
            "DELETE FROM calc_items WHERE source_msg_id = %s",
            (int(source_msg_id),)
        )
    except Exception:
        logging.exception("CALC DELETE ERROR")


async def update_calc(source_msg_id, user_id, text):
    # تعديل الإعلان يبدل الدفعات (مع الحفاظ على حالة الإلغاء إذا ما تبدلش المبلغ/الصيغة)
    results = calc_result(text)

    if not results:
        await forget_calc(source_msg_id)
        return

    source_msg_id = int(source_msg_id)

    def _op(conn):
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT user_id
                    FROM calc_items
                    WHERE source_msg_id = %s
                    ORDER BY part_idx
                    LIMIT 1
                    """,
                    (source_msg_id,)
                )
                row = cur.fetchone()
                owner_id = int(row[0]) if row else (
                    int(user_id) if user_id and user_id > 0 else None
                )

                if owner_id is None:
                    return

                cur.execute(
                    """
                    DELETE FROM calc_items
                    WHERE source_msg_id = %s AND part_idx >= %s
                    """,
                    (source_msg_id, len(results))
                )

                for part_idx, (expression, number) in enumerate(results):
                    amount = Decimal(number)
                    cur.execute(
                        """
                        INSERT INTO calc_items
                        (source_msg_id, part_idx, user_id, expression, amount, cancelled)
                        VALUES (%s, %s, %s, %s, %s, TRUE)
                        ON CONFLICT (source_msg_id, part_idx)
                        DO UPDATE SET
                            expression = EXCLUDED.expression,
                            amount = EXCLUDED.amount,
                            cancelled = CASE
                                WHEN calc_items.amount IS DISTINCT FROM EXCLUDED.amount
                                  OR calc_items.expression IS DISTINCT FROM EXCLUDED.expression
                                THEN TRUE
                                ELSE calc_items.cancelled
                            END
                        """,
                        (source_msg_id, part_idx, owner_id, expression, amount)
                    )

    try:
        async with db_lock:
            if source_msg_id in deleting_now:
                return
            await asyncio.to_thread(_run_db, _op)
    except Exception:
        logging.exception("CALC UPDATE ERROR")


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
# CLIENTS
# ============================================================

bot_client = TelegramClient(
    "lex_publisher_bot_2",
    API_ID,
    API_HASH
)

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

    return [t for t in targets if t not in blocked]


# ============================================================
# SEND / EDIT / DELETE HELPERS
# ============================================================


async def send_with_send_as(target_chat_id, message, reply_to=None):
    kwargs = {
        "entity": target_chat_id,
        "reply_to": reply_to,
        "send_as": target_chat_id,
    }
    if message.media:
        kwargs["message"] = message
    else:
        kwargs["message"] = message.message or ""
        kwargs["formatting_entities"] = message.entities
        kwargs["parse_mode"] = None

    try:
        sent = await user_client.send_message(**kwargs)
        logging.info("SEND AS SUCCESS -> %s", target_chat_id)
        return sent

    except FloodWaitError as e:
        logging.warning("USER FLOOD WAIT: %s seconds", e.seconds)
        await asyncio.sleep(e.seconds)

        try:
            return await user_client.send_message(**kwargs)
        except Exception as retry_error:
            logging.error(
                "SEND AS RETRY FAILED -> %s: %s",
                target_chat_id,
                retry_error
            )

    except Exception as e:
        logging.warning("SEND AS FAILED -> %s: %s", target_chat_id, e)

    return None


async def send_with_bot(target_chat_id, message, reply_to=None):
    kwargs = {
        "entity": target_chat_id,
        "reply_to": reply_to,
    }
    if message.media:
        kwargs["message"] = message
    else:
        kwargs["message"] = message.message or ""
        kwargs["formatting_entities"] = message.entities
        kwargs["parse_mode"] = None

    try:
        return await bot_client.send_message(**kwargs)

    except FloodWaitError as e:
        logging.warning("BOT FLOOD WAIT: %s seconds", e.seconds)
        await asyncio.sleep(e.seconds)

        try:
            return await bot_client.send_message(**kwargs)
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


async def edit_on_target(target_chat_id, target_msg_id, message):
    # parse_mode=None يحافظ على الـ _ في المعرفات مثل @Madjid_M7
    # و formatting_entities يحافظ على التنسيق ورموز Premium إذا كانت موجودة
    text = message.message or ""
    entities = message.entities

    for label, client in (("USER", user_client), ("BOT", bot_client)):
        try:
            await client.edit_message(
                entity=target_chat_id,
                message=target_msg_id,
                text=text,
                formatting_entities=entities,
                parse_mode=None
            )
            return True

        except MessageNotModifiedError:
            return True

        except FloodWaitError as e:
            logging.warning("%s EDIT FLOOD WAIT: %s seconds", label, e.seconds)
            await asyncio.sleep(e.seconds)
            try:
                await client.edit_message(
                    entity=target_chat_id,
                    message=target_msg_id,
                    text=text,
                    formatting_entities=entities,
                    parse_mode=None
                )
                return True
            except MessageNotModifiedError:
                return True
            except Exception as retry_error:
                logging.warning(
                    "%s EDIT RETRY FAILED -> %s/%s: %s",
                    label, target_chat_id, target_msg_id, retry_error
                )

        except Exception as e:
            if label == "BOT":
                logging.error(
                    "EDIT FAILED -> %s/%s: %s",
                    target_chat_id, target_msg_id, e
                )

    return False


async def delete_on_target(target_chat_id, target_msg_id):
    for label, client in (("USER", user_client), ("BOT", bot_client)):
        try:
            await client.delete_messages(
                entity=target_chat_id,
                message_ids=[target_msg_id]
            )
            logging.info(
                "DELETED TARGET (%s) -> %s/%s",
                label, target_chat_id, target_msg_id
            )
            return True

        except Exception as e:
            if label == "BOT":
                logging.error(
                    "DELETE FAILED -> %s/%s: %s",
                    target_chat_id, target_msg_id, e
                )

    return False


# ضد تنفيذ الحذف مرتين في نفس الوقت (لأن bot_client و user_client يسمعو الحدث مع بعض)
deleting_now = set()


async def delete_source_everywhere(source_msg_id):
    source_msg_id = int(source_msg_id)

    if source_msg_id in deleting_now:
        return

    deleting_now.add(source_msg_id)

    try:
        await forget_calc(source_msg_id)

        mappings = await get_mappings(source_msg_id)

        if mappings:
            limit = asyncio.Semaphore(5)

            async def _delete_one(chat_id, msg_id):
                async with limit:
                    await delete_on_target(chat_id, msg_id)

            await asyncio.gather(
                *(_delete_one(chat_id, msg_id) for chat_id, msg_id in mappings)
            )

        await delete_all_mappings(source_msg_id)

    finally:
        deleting_now.discard(source_msg_id)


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
# PUBLISH FILTERS
# ============================================================

# معرّف تيليغرام: يبدأ بحرف، 5 إلى 32 خانة، ولا يُحسب الإيميل مثل a@b.com
USERNAME_RE = re.compile(r"(?<![A-Za-z0-9_])@[A-Za-z][A-Za-z0-9_]{4,31}")

QUOTE_OPEN = ('"', "“", "”", "«")
QUOTE_CLOSE = ('"', "”", "“", "»")


def has_username(message):
    text = message.message or message.text or ""
    return bool(USERNAME_RE.search(text))


def is_quoted(message):
    """الرسالة تبدأ وتنتهي بعلامة تنصيص: "هكذا تُنشر" """
    text = (message.message or message.text or "").strip()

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
    """تُنشر الرسالة إذا: ملصق/GIF أو فيها @ أو بين علامات تنصيص أو رد على منشور."""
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
    raw_text = message.message or message.text or ""

    # أي رسالة تبدأ بـ "." تبقى في SOURCE_CHAT_ID فقط
    if raw_text.strip().startswith("."):
        logging.info(
            "LOCAL ONLY MESSAGE -> %s | sender=%s",
            source_msg_id,
            sender_id
        )
        return

    if not await should_publish(message):
        logging.info(
            "NOT PUBLISHED (no @ / quote / reply / media) -> %s | sender=%s",
            source_msg_id,
            sender_id
        )
        return

    calc_items = calc_result(raw_text)

    if calc_items and sender_id and sender_id > 0:
        try:
            saved_total = await save_calc_items(
                source_msg_id,
                sender_id,
                calc_items
            )
            if saved_total is not None:
                start_calc_messages(
                    source_msg_id,
                    sender_id,
                    calc_items,
                    saved_total
                )
        except Exception:
            logging.exception("CALC SAVE ERROR")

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

    # النشر في عدة قنوات في نفس الوقت (5 على الأكثر)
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
# QUICK AD: "150 0.940" / "150 0.940 B2B m PL" / "150 0.940 m 0"
# ============================================================

QUICK_AD_BASE_RE = re.compile(
    r"^\s*(?:@([A-Za-z0-9_]+)\s+)?"
    r"(\d+(?:[.,]\d+)?[Kk]?(?:\s*\+\s*\d+(?:[.,]\d+)?[Kk]?)*)"
    r"\s+(\d+(?:[.,]\d+)?)"
    r"(?:\s+(.+))?\s*$"
)

OPTION_TOKENS = {"0", "b2b", "p2b", "p2p"}
SPLIT_TOKENS = {"m", "م", "c"}


def parse_quick_ad(text):
    match = QUICK_AD_BASE_RE.match(text or "")

    if not match:
        return None

    target, amount, price, tail = match.groups()
    option = None
    split = None

    if tail:
        tokens = tail.split()

        if len(tokens) > 2:
            return None

        for tok in tokens:
            low = tok.lower()
            if low in OPTION_TOKENS and option is None:
                option = tok
            elif low in SPLIT_TOKENS and split is None:
                split = tok
            else:
                return None

    return target, amount, price, option, split


# قالب خاص لكل ناشر (المعرف بحروف صغيرة). {amount} الكمية و {price} السعر
# رموز بريميوم خاصة بقالب معين
# قائمة = رموز متكررة بـ IDs مختلفة (بالترتيب)

USER_PREMIUM_EMOJI = {
    "its_kazanix": {
        "🔴": 4926956800005112527,
        "➡️": 5260450573768990626,
        "🔤": [
            5280946436878381512,
            5210890482283988215,
            5210932667452768696,
            5210925232864384443,
            5211032856154885824,
            5213301251722203632,
        ],
        "⛔": 5017122105011995219,
    },
    "coinh1": {
        "🔴": 5411225014148014586,
        "➡️": 5416117059207572332,
        "💸": 5233326571099534068,
        "✅": 5318906075099968565,
    },
    "kii_moe": {
        "🔴": 5411225014148014586,
        "➡️": 5416117059207572332,
        "💸": 5233326571099534068,
        "✅": 5318906075099968565,
    },
    "voidxmyno": {
        "🔴": 5411225014148014586,
        "➡️": 5416117059207572332,
        "💸": 5233326571099534068,
        "✅": 5318906075099968565,
    },
    "anonymos4004": {
        "🔴": 5891190603068215457,
        "➡️": 5260450573768990626,
        "✅": [
            5318906075099968565,
            6291719522013416620,
            6291719522013416620,
        ],
    },
    "evaan_0001": {
        "➡️": 6219864508697940177,
        "💸": 4958869558065627840,
        "💱": 5402186569006210455,
        "🔠": [
            5220127019907430342,
            5231188789782656188,
            5199847107753686162,
            5215249453182629379,
            5220073444485379408,
        ],
        "✔️": 4956721670690702265,
    },
    "schnaiderbakhti": {
        "🔴": 4926956800005112527,
        "➡️": 5260450573768990626,
    },
}

DEFAULT_PREMIUM_EMOJI = {
    "🔴": 5411225014148014586,
    "➡️": 5416117059207572332,
    "💸": 5233326571099534068,
    "✅": 5318906075099968565,
}


def premium_entities(text, emoji_ids):
    # مواقع الرموز في تيليجرام تتحسب بـ UTF-16
    def units(value):
        return len(value.encode("utf-16-le")) // 2

    pattern = "|".join(map(re.escape, emoji_ids))
    matches = list(re.finditer(pattern, text))
    entities = []
    seen = {}

    # نبداو من اللخر: إذا تنحى سطر Myfin، الرموز اللي تحتو تبقى صحيحة
    for match in reversed(matches):
        emoji = match.group()
        value = emoji_ids[emoji]

        if isinstance(value, list):
            index = seen.get(emoji, 0)
            seen[emoji] = index + 1

            if index >= len(value):
                continue

            value = value[-1 - index]

        entities.append(MessageEntityCustomEmoji(
            offset=units(text[:match.start()]),
            length=units(match.group()),
            document_id=value
        ))

    return entities[::-1]


AD_TEMPLATES = {
    "coinh1": (
        "🔴\n\n"
        "  ➡️ {amount}💸\n\n"
        "  ➡️  {price}\n\n"
        "  ➡️ Myfin  ✅\n\n"
        "  ➡️  @coinH1"
    ),
    "kii_moe": (
        "🔴\n\n"
        "  ➡️ {amount}💸\n\n"
        "  ➡️  {price}\n\n"
        "  ➡️ Myfin ✅\n\n"
        "  ➡️ l ترسل تخلص\n\n"
        "  ➡️  @Kii_Moe"
    ),
    "voidxmyno": (
        "🔴\n\n"
        "  ➡️ {amount}💸\n\n"
        "  ➡️  {price}\n\n"
        "  ➡️ Myfin  ✅\n\n"
        "  ➡️  @voidxmyno"
    ),
    "anonymos4004": (
        "🔴\n\n"
        "➡️ {amount}\n\n"
        "➡️ {price}\n\n"
        "➡️ myfin ✅\n\n"
        "✅ترسل تخلص تم تم ✌️ ✅\n\n"
        "@anonymos4004"
    ),
    "evaan_0001": (
        "🔴\n\n"
        "➡️{amount}💸\n\n"
        "➡️{price}💱\n\n"
        "➡️ Transfer\n\n"
        "➡️I 🔠🔠🔠🔠🔠✔️\n\n"
        "@Evaan_0001"
    ),
    "schnaiderbakhti": (
        "🔴\n\n"
        "➡️ {amount}\n\n"
        "➡️ {price}\n\n"
        "➡️  Myfin ✅ / BE\n\n"
        "@schnaiderbakhti"
    ),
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
        "➡️ {amount} 🔤\n\n"
        "➡️ {price}\n\n"
        "➡️🔤🔤🔤🔤🔤 ⛔\n\n"
        "➡️ @Its_Kazanix"
    ),
}

DEFAULT_AD_TEMPLATE = (
    "🔴\n\n"
    "  ➡️ {amount}💸\n\n"
    "  ➡️  {price}\n\n"
    "  ➡️ Myfin  ✅\n\n"
    "  ➡️  @{username}"
)


def resolve_username(sender):
    """يجيب المعرّف الأساسي أو أي معرّف مفعّل (مثل Fragment) مع تفضيل الموجود في القوالب."""
    if not sender:
        return None

    primary = getattr(sender, "username", None)
    active_extra = [
        u.username
        for u in (getattr(sender, "usernames", None) or [])
        if getattr(u, "active", False) and getattr(u, "username", None)
    ]
    candidates = ([primary] if primary else []) + active_extra

    for name in candidates:
        if name.lower() in AD_TEMPLATES:
            return name

    return candidates[0] if candidates else None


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
    codes = list(dict.fromkeys(code.upper() for code in IBAN_CODE_RE.findall(text)))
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
        return False

    text, codes = split_iban(message.message or "")
    parsed = parse_quick_ad(text)

    if not parsed:
        return False

    target, amount, price, option, split = parsed

    # في اللخر أو قبل الخيار: "M" ولا "م" = المبلغ مقسم، "C" = دفعة وحدة
    if split:
        note = "1 pay only" if split.lower() == "c" else "m9asem"
        amount = f"{amount} {note}"

    # "@معرف" قبل الأعداد = النشر بقالب صاحب المعرف
    username = target

    if not username:
        sender = await event.get_sender()
        username = resolve_username(sender)

    if not username:
        logging.warning("QUICK AD: sender %s has no username", event.sender_id)
        return False

    username_key = username.lower()
    is_known_template = username_key in AD_TEMPLATES
    template = AD_TEMPLATES.get(username_key, DEFAULT_AD_TEMPLATE)

    formatted = template.format(
        amount=amount,
        price=price,
        username=username
    )

    # في بلاصة Myfin: "0" = بلا Myfin، ولا نوع التحويل B2B / P2B / P2P
    if option:
        label = "MYFIN ❌❌" if option == "0" else option.upper()

        formatted, found = re.subn(
            r"(?im)^([ \t]*).*myfin.*$",
            lambda m: f"{m.group(1)}➡️ {label}",
            formatted
        )

        # القالب اللي ما فيهش سطر Myfin: نزيدوه قبل المعرف
        if not found:
            formatted = re.sub(
                r"(?m)^(?=.*@)",
                f"➡️ {label}\n\n",
                formatted,
                count=1
            )

    # قالب schnaiderbakhti: البلد يتكتب مع Myfin، ماشي في سطر وحدو
    if username_key == "schnaiderbakhti":
        country = (
            iban_line(codes).removeprefix("➡️ IBAN ") if codes else "BE"
        )
        label = (
            "Myfin ✅" if not option
            else "MYFIN ❌❌" if option == "0"
            else option.upper()
        )
        formatted = re.sub(
            r"(?im)^.*myfin.*$|^➡️ (?:B2B|P2B|P2P)$",
            f"➡️  {label} / {country}",
            formatted,
            count=1
        )
        codes = []

    # سطر IBAN يجي مباشرة تحت السعر
    if codes:
        formatted = re.sub(
            rf"(?m)^([ \t]*➡️\s*{re.escape(price)}💱?)[ \t]*$",
            lambda m: (
                m.group(1)
                + ("\n\n" if "\n\n" in m.string else "\n")
                + re.match(r"[ \t]*", m.group(1)).group()
                + iban_line(codes)
            ),
            formatted,
            count=1
        )

    if is_known_template:
        emoji_ids = USER_PREMIUM_EMOJI.get(username_key)
    else:
        emoji_ids = DEFAULT_PREMIUM_EMOJI

    entities = premium_entities(formatted, emoji_ids) if emoji_ids else None

    message.message = formatted
    message.entities = entities
    if hasattr(message, "_text"):
        message._text = None

    logging.info(
        "QUICK AD APPLIED -> sender_id=%s | username=%r | template=%s | premium_entities=%s",
        event.sender_id,
        username,
        username_key if is_known_template else "DEFAULT(coinh1)",
        len(entities or [])
    )
    return True


# ============================================================
# PRICE BUTTONS: اكتب الكمية برك ثم اختر السعر
# ============================================================

AMOUNT_ONLY_RE = re.compile(
    r"^\s*(?:@([A-Za-z0-9_]+)\s+)?"
    r"(\d+(?:[.,]\d+)?[Kk]?(?:\s*\+\s*\d+(?:[.,]\d+)?[Kk]?)*)"
    r"(?:\s+([MmمCc]))?\s*$"
)

DEFAULT_BUTTON_PRICES = [
    "0.938", "0.939", "0.940", "0.941", "0.942", "0.943", "0.944"
]


def parse_button_prices(value):
    items = [item.strip() for item in value.split(",") if item.strip()]
    return items if items else list(DEFAULT_BUTTON_PRICES)


BUTTON_PRICES = parse_button_prices(os.getenv("BUTTON_PRICES", ""))

PRICE_RE = re.compile(r"^\d+\.\d{1,4}$")


def read_prices(text):
    # "0.938-0.944" (من - إلى) ولا "0.938 0.940 0.942"
    text = text.replace(",", ".").strip()
    match = re.match(r"^(\d+\.\d{3})\s*-\s*(\d+\.\d{3})$", text)

    if match:
        low, high = (int(v.replace(".", "")) for v in match.groups())
        prices = [f"{n / 1000:.3f}" for n in range(low, high + 1)[:13]]
    else:
        prices = text.split()

    if not 1 <= len(prices) <= 12:
        return None

    if not all(PRICE_RE.match(p) and 0.5 <= float(p) <= 2 for p in prices):
        return None

    return prices


async def load_button_prices():
    # الأسعار اللي تبدلت بـ /prices تبقى حتى بعد الديبلوي
    try:
        await calc_query(
            "CREATE TABLE IF NOT EXISTS bot_settings "
            "(key TEXT PRIMARY KEY, value TEXT NOT NULL)",
            None
        )
        row = await calc_query(
            "SELECT value FROM bot_settings WHERE key = %s",
            ("button_prices",)
        )

        if row:
            BUTTON_PRICES[:] = row[0].split(",")

    except Exception:
        logging.exception("LOAD PRICES ERROR")


async def save_button_prices(prices):
    await calc_query(
        "INSERT INTO bot_settings (key, value) VALUES (%s, %s) "
        "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        ("button_prices", ",".join(prices))
    )
    BUTTON_PRICES[:] = prices


@bot_client.on(events.NewMessage(
    chats=SOURCE_CHAT_ID, pattern=r"(?is)^/prices(?:@\w+)?(?:\s+(.*))?$"
))
async def command_prices(event):

    if event.sender_id not in ADMIN_IDS:
        return

    try:
        value = (event.pattern_match.group(1) or "").strip()
        prices = read_prices(value) if value else None

        if prices:
            await save_button_prices(prices)
            text = "✅ الأسعار الجديدة:\n" + "  ".join(prices)

        else:
            text = (
                "الأسعار الحالية:\n" + "  ".join(BUTTON_PRICES)
                + "\n\nباش تبدلها (حتى 12 سعر):\n"
                "<code>/prices 0.938-0.944</code>\n"
                "<code>/prices 0.938 0.940 0.942</code>"
            )

        await send_private(event.sender_id, text)
        await event.delete()

    except Exception:
        logging.exception("PRICES COMMAND ERROR")


TRANSFER_TYPES = ["B2B", "P2B", "P2P"]

# رسائل راهي تتنشر دوك (ضد الضغط مرتين)
publishing_now = set()


def is_amount_only(message):
    if message.media or message.is_reply:
        return False

    return bool(AMOUNT_ONLY_RE.match(split_iban(message.message or "")[0]))


def price_buttons(msg_id, owner_id, kind=None):
    def button(text, price, flag):
        return {
            "text": text,
            "callback_data": f"ad:{msg_id}:{owner_id}:{price}:{flag}"
        }

    marks = [(kind, f" {kind}")] if kind else [("", ""), ("0", " ❌")]
    rows = []

    for flag, mark in marks:
        row = [button(price + mark, price, flag) for price in BUTTON_PRICES]
        rows.extend(row[i:i + 4] for i in range(0, len(row), 4))

    if kind:
        rows.append([button("⬅️ رجوع", "", "")])
    else:
        rows.append([button(t, "", t) for t in TRANSFER_TYPES])

    return {"inline_keyboard": rows}


# ------------------------------------------------------------
# الرسائل الخاصة داخل القروب (Ephemeral) عبر Bot API مباشرة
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


async def send_private(user_id, text, buttons=None):
    params = {
        "chat_id": SOURCE_CHAT_ID,
        "text": text,
        "parse_mode": "HTML",
        "ephemeral_message_parameters": {"receiver_user_id": user_id}
    }

    if buttons:
        params["reply_markup"] = {"inline_keyboard": buttons}

    await bot_api("sendMessage", **params)


async def edit_private(user_id, ephemeral_message_id, text, buttons=None, parse_mode=None):
    params = {
        "chat_id": SOURCE_CHAT_ID,
        "receiver_user_id": user_id,
        "ephemeral_message_id": ephemeral_message_id,
        "text": text
    }
    if parse_mode:
        params["parse_mode"] = parse_mode
    if buttons is not None:
        params["reply_markup"] = {"inline_keyboard": buttons}

    try:
        await bot_api("editEphemeralMessageText", **params)
    except RuntimeError as e:
        if "message is not modified" in str(e).lower():
            return
        raise


async def delete_private(user_id, ephemeral_message_id):
    if not ephemeral_message_id:
        return
    try:
        await bot_api(
            "deleteEphemeralMessage",
            chat_id=SOURCE_CHAT_ID,
            receiver_user_id=user_id,
            ephemeral_message_id=ephemeral_message_id
        )
    except RuntimeError as e:
        err = str(e).lower()
        if "not found" in err or "can't be deleted" in err:
            return
        raise


async def price_button_pressed(query):
    query_id = query["id"]
    user = query["from"]
    shown = query.get("message") or {}
    ephemeral_id = shown.get("ephemeral_message_id")

    async def answer(text=None, alert=False):
        params = {"callback_query_id": query_id, "show_alert": alert}
        if text:
            params["text"] = text
        await bot_api("answerCallbackQuery", **params)

    async def remove_buttons():
        await delete_private(user["id"], ephemeral_id)

    _, msg_id, owner_id, price, flag = query["data"].split(":")
    msg_id = int(msg_id)

    if user["id"] != int(owner_id):
        await answer("هذي ماشي الأزرار تاعك", True)
        return

    # ضغط على نوع التحويل ولا "رجوع": نبدلو الأزرار برك
    if not price:
        await answer()
        markup = price_buttons(msg_id, owner_id, flag or None)
        await edit_private(
            user["id"],
            ephemeral_id,
            f"اختر السعر ({flag}):" if flag else "اختر السعر:",
            buttons=markup["inline_keyboard"]
        )
        return

    if msg_id in publishing_now:
        await answer()
        return

    publishing_now.add(msg_id)

    try:
        message = await bot_client.get_messages(SOURCE_CHAT_ID, ids=msg_id)

        if not message or not is_amount_only(message):
            await answer("الرسالة تنحذفت ولا تبدلت", True)
            await remove_buttons()
            return

        if await get_mappings(msg_id):
            await answer("تنشرت من قبل")
            await remove_buttons()
            return

        text, codes = split_iban((message.message or "").strip())
        match = AMOUNT_ONLY_RE.match(text)

        if not match:
            await answer("الرسالة تنحذفت ولا تبدلت", True)
            await remove_buttons()
            return

        target_username, _, split = match.groups()
        split = split or ""

        button_username = user.get("username")
        sender_obj = SimpleNamespace(username=button_username, usernames=None)

        if not target_username and (
            not button_username or button_username.lower() not in AD_TEMPLATES
        ):
            try:
                sender_obj = await bot_client.get_entity(user["id"])
            except Exception as e:
                logging.warning("BUTTON SENDER LOOKUP FAILED: %s", e)

        resolved_button_username = resolve_username(sender_obj)

        if not target_username and not resolved_button_username:
            await answer(
                "لازم يكون عندك @username ولا تكتب @المعرف قبل الكمية",
                True
            )
            await remove_buttons()
            return

        await answer(f"جاري النشر بـ {price}")

        if split:
            text = text[:-len(split)].rstrip()

        message.message = " ".join(
            part for part in (text, price, flag, split, *codes) if part
        )

        async def get_sender():
            return sender_obj

        await apply_quick_ad(SimpleNamespace(
            message=message,
            sender_id=user["id"],
            get_sender=get_sender
        ))
        await publish_message(message, sender_id=user["id"])
        await remove_buttons()

    finally:
        publishing_now.discard(msg_id)


async def handle_callback(query):
    try:
        data = query.get("data", "")

        if data.startswith("ad:"):
            await price_button_pressed(query)

        elif data.startswith("calc:"):
            await total_button_pressed(query)

        elif data.startswith("cx:"):
            await cancel_calc_button_pressed(query)

    except Exception:
        logging.exception("CALLBACK ERROR")


async def price_buttons_listener():
    offset = 0
    tasks = set()

    while True:
        try:
            updates = await bot_api(
                "getUpdates",
                offset=offset,
                timeout=25,
                allowed_updates=["callback_query"]
            )

        except Exception as e:
            logging.warning("PRICE BUTTONS LISTENER: %s", e)
            await asyncio.sleep(5)
            continue

        for update in updates:
            offset = update["update_id"] + 1

            if "callback_query" in update:
                task = asyncio.create_task(
                    handle_callback(update["callback_query"])
                )
                tasks.add(task)
                task.add_done_callback(tasks.discard)


# ============================================================
# CALCULATOR + TOTAL TRACKING
# ============================================================

# سطر فيه عدد: "➡️ 100" ولا "🔴 100+100 m9asem" ولا "➡️  10k 💸"
AD_NUMBER_RE = re.compile(
    r"(?m)^[ \t]*(?:➡️|🔴)[ \t]*"
    r"(\d+(?:[.,]\d+)?[Kk]?(?:[ \t]*\+[ \t]*\d+(?:[.,]\d+)?[Kk]?)*)"
    r"(?:[ \t]*(?:m9asem|1 pay only|💸|💶|💱|🔤))*[ \t]*$"
)

calc_tasks = set()


def calc_result(text):
    numbers = AD_NUMBER_RE.findall(text or "")

    if len(numbers) < 2:
        return None

    amount_text, price_text = numbers[0], numbers[1]

    try:
        price = Decimal(price_text.replace(",", "."))

        # سعر معقول برك، باش ما نحسبوش أرقام ماشي سعر
        if not Decimal("0.5") <= price <= Decimal("2"):
            return None

        # "100+100" كل مبلغ يتحسب وحدو
        lines = []

        for part in amount_text.split("+"):
            part = part.strip()
            if not part:
                continue

            amount = Decimal(part.rstrip("Kk").replace(",", "."))

            if part[-1] in "Kk":
                amount *= 1000

            if amount <= 0:
                continue

            # دايما نزيدو 0.01: 108.372882 تولي 108.38 و 100.00 تولي 100.01
            result = (amount / price).quantize(
                Decimal("0.01"), rounding=ROUND_DOWN
            ) + Decimal("0.01")
            lines.append((f"🧮 {part} / {price_text}", str(result)))

    except ArithmeticError:
        return None

    return lines or None


def copy_button(number, label=None):
    return {
        "text": label or f"📋 نسخ {number}",
        "copy_text": {"text": number}
    }


def total_buttons(user_id, copy_value=None):
    rows = []
    if copy_value and Decimal(copy_value) > 0:
        rows.append([copy_button(copy_value)])
    rows.append([
        {"text": "📊 Total", "callback_data": f"calc:total:{user_id}"},
        {"text": "🗑 Clear", "callback_data": f"calc:ask:{user_id}"}
    ])
    return rows


def total_text(total):
    return f"📊 Total sending: <code>{total}</code>"


def calc_item_view(
    source_msg_id,
    part_idx,
    total_parts,
    user_id,
    expression,
    amount,
    current_total,
    cancelled=False
):
    amount_str = f"{Decimal(amount):.2f}"
    formula = f"{expression} = {amount_str}" if expression else amount_str
    safe_formula = html.escape(formula)
    part_label = (
        f"دفعة {part_idx + 1}/{total_parts}"
        if total_parts > 1 else ""
    )

    status = (
        "⏳ ماهيش في المجموع" if cancelled else "✅ راهي في المجموع"
    )
    header = f"🔹 {part_label}\n" if part_label else ""
    text = (
        f"{header}"
        f"<code>{safe_formula}</code>\n"
        f"{status}\n\n"
        + total_text(current_total)
    )
    row_copy = [copy_button(amount_str)]
    if expression:
        row_copy.append(copy_button(formula, "📋 نسخ الصيغة"))
    data = f"{user_id}:{source_msg_id}:{part_idx}"
    buttons = [
        row_copy,
        [
            {"text": "❌ انيليها من طوطال", "callback_data": f"cx:off:{data}"},
            {"text": "✅ زيدها ف مجموع", "callback_data": f"cx:on:{data}"}
        ]
    ]

    buttons += total_buttons(user_id)
    return text, buttons


async def send_calc_messages(source_msg_id, user_id, results, current_total):
    total_parts = len(results)

    for part_idx, (expression, number) in enumerate(results):
        if int(source_msg_id) in deleting_now:
            return

        text, buttons = calc_item_view(
            source_msg_id=source_msg_id,
            part_idx=part_idx,
            total_parts=total_parts,
            user_id=user_id,
            expression=expression,
            amount=number,
            current_total=current_total,
            cancelled=True
        )

        try:
            await send_private(user_id, text, buttons)
        except Exception as e:
            logging.warning(
                "CALC SEND FAILED -> %s (part %s/%s): %s",
                user_id, part_idx + 1, total_parts, e
            )

        if total_parts > 3 and part_idx < total_parts - 1:
            await asyncio.sleep(0.15)


def start_calc_messages(source_msg_id, user_id, results, current_total):
    if not results or not user_id or user_id < 0:
        return

    task = asyncio.create_task(
        send_calc_messages(source_msg_id, user_id, results, current_total)
    )
    calc_tasks.add(task)
    task.add_done_callback(calc_tasks.discard)


async def cancel_calc_button_pressed(query):
    _, action, owner_id, source_msg_id, part_idx = query["data"].split(":")
    owner_id = int(owner_id)
    source_msg_id = int(source_msg_id)
    part_idx = int(part_idx)
    user_id = query["from"]["id"]

    if user_id != owner_id:
        await bot_api(
            "answerCallbackQuery",
            callback_query_id=query["id"],
            text="هذي ماشي الأزرار تاعك",
            show_alert=True
        )
        return

    cancelled = (action == "off")
    item, total_parts, current_total = await set_calc_cancelled(
        source_msg_id,
        part_idx,
        user_id,
        cancelled
    )

    ephemeral_id = (query.get("message") or {}).get("ephemeral_message_id")

    if item is None:
        await bot_api(
            "answerCallbackQuery",
            callback_query_id=query["id"],
            text="هذه العملية تم مسحها أو حذفها مسبقاً",
            show_alert=True
        )
        if ephemeral_id:
            await edit_private(
                user_id,
                ephemeral_id,
                "⚠️ هذه العملية تم مسحها أو حذفها مسبقاً\n\n"
                + total_text(current_total),
                buttons=total_buttons(user_id),
                parse_mode="HTML"
            )
        return

    expression, amount, is_cancelled = item
    amount_str = f"{Decimal(amount):.2f}"
    toast = (
        f"{amount_str} ماهيش في المجموع"
        if is_cancelled
        else f"{amount_str} زادت في المجموع"
    )

    await bot_api(
        "answerCallbackQuery",
        callback_query_id=query["id"],
        text=toast
    )

    if ephemeral_id:
        text, buttons = calc_item_view(
            source_msg_id=source_msg_id,
            part_idx=part_idx,
            total_parts=total_parts,
            user_id=user_id,
            expression=expression,
            amount=amount,
            current_total=current_total,
            cancelled=is_cancelled
        )
        await edit_private(
            user_id,
            ephemeral_id,
            text,
            buttons=buttons,
            parse_mode="HTML"
        )


async def total_button_pressed(query):
    _, action, owner_id = query["data"].split(":")
    owner_id = int(owner_id)
    user_id = query["from"]["id"]

    if user_id != owner_id:
        await bot_api(
            "answerCallbackQuery",
            callback_query_id=query["id"],
            text="هذي ماشي الأزرار تاعك",
            show_alert=True
        )
        return

    if action == "ask":
        text = "تمسح المجموع وتبدا من 0؟"
        buttons = [[
            {"text": "✅ نعم، امسح", "callback_data": f"calc:yes:{user_id}"},
            {"text": "⬅️ لا", "callback_data": f"calc:total:{user_id}"}
        ]]
        toast = None

    else:
        if action == "yes":
            await clear_total(user_id)
            toast = "تم مسح المجموع"
        else:
            toast = None

        current_total = await get_total(user_id)
        text = total_text(current_total)
        buttons = total_buttons(user_id, copy_value=current_total)

    params = {"callback_query_id": query["id"]}
    if toast:
        params["text"] = toast
    await bot_api("answerCallbackQuery", **params)

    await edit_private(
        user_id,
        (query.get("message") or {}).get("ephemeral_message_id"),
        text,
        buttons=buttons,
        parse_mode="HTML"
    )


# ============================================================
# CONTROL COMMANDS
# ============================================================

CONTROL_COMMANDS = {"/del", "/status", "/id", "/help", "/total", "/clear", "/emoji", "/prices"}


def is_control_command(message):
    raw_text = (message.message or message.text or "") if message else ""
    if not raw_text:
        return False

    parts = raw_text.strip().split()
    if not parts:
        return False

    cmd = parts[0].lower().split("@", 1)[0]
    return cmd in CONTROL_COMMANDS


@bot_client.on(events.NewMessage(
    chats=SOURCE_CHAT_ID, pattern=r"(?i)^/(total|clear)(?:@\w+)?$"
))
async def command_total(event):
    user_id = event.sender_id

    if not user_id or user_id < 0:
        return

    try:
        if event.pattern_match.group(1).lower() == "clear":
            await clear_total(user_id)

        current_total = await get_total(user_id)
        await send_private(
            user_id,
            total_text(current_total),
            total_buttons(user_id, copy_value=current_total)
        )
        await event.delete()

    except Exception:
        logging.exception("TOTAL COMMAND ERROR")


# رد على رسالة فيها رموز بريميوم واكتب /emoji
@bot_client.on(events.NewMessage(
    chats=SOURCE_CHAT_ID, pattern=r"(?i)^/emoji(?:@\w+)?$"
))
async def command_emoji(event):

    if event.sender_id not in ADMIN_IDS:
        return

    try:
        replied = await event.get_reply_message()
        found = []

        for entity in (replied.entities or []) if replied else []:
            emoji_id = getattr(entity, "document_id", None)

            if emoji_id:
                found.append(str(emoji_id))

        text = (
            "\n".join(f"{i}) <code>{e}</code>" for i, e in enumerate(found, 1))
            if found else
            "رد بـ /emoji على رسالة فيها رموز بريميوم"
        )
        await send_private(event.sender_id, text)

    except Exception:
        logging.exception("EMOJI COMMAND ERROR")


# ============================================================
# REPLY بسعر جديد = بوت الحساب يعاود يحسب (الإعلان ما يتبدلش)
# ============================================================

NEW_PRICE_RE = re.compile(r"^\s*(0[.,]\d{2,4}|1[.,]\d{3})\s*$")


async def recalc_by_reply(event):
    message = event.message

    if not message.is_reply or message.media:
        return

    match = NEW_PRICE_RE.match(message.message or "")

    if not match:
        return

    replied = await message.get_reply_message()

    if not replied:
        return

    owner_id = replied.sender_id

    # غير صاحب المنشور ولا الأدمن يبدل الحساب
    if not owner_id or owner_id < 0:
        return

    if event.sender_id != owner_id and event.sender_id not in ADMIN_IDS:
        return

    mappings = await get_mappings(replied.id)

    if not mappings:
        return

    chat_id, msg_id = mappings[0]
    published = await user_client.get_messages(chat_id, ids=msg_id)

    if not published:
        return

    numbers = list(AD_NUMBER_RE.finditer(published.message or ""))

    if len(numbers) < 2:
        return

    start, end = numbers[1].span(1)
    price = match.group(1).replace(",", ".")
    results = calc_result(
        published.message[:start] + price + published.message[end:]
    )

    if not results:
        return

    for part_idx, (expression, number) in enumerate(results):
        # "زيدها ف مجموع" تبقى كيما كانت، غير المبلغ يتبدل
        row = await calc_query(
            """
            UPDATE calc_items
            SET expression = %s, amount = %s
            WHERE source_msg_id = %s AND part_idx = %s AND user_id = %s
            RETURNING cancelled
            """,
            (expression, Decimal(number), replied.id, part_idx, owner_id)
        )

        if not row:
            continue

        text, buttons = calc_item_view(
            source_msg_id=replied.id,
            part_idx=part_idx,
            total_parts=len(results),
            user_id=owner_id,
            expression=expression,
            amount=number,
            current_total=await get_total(owner_id),
            cancelled=row[0]
        )
        await send_private(owner_id, text, buttons)


# ============================================================
# NEW MESSAGE
# ============================================================


@bot_client.on(events.NewMessage(chats=SOURCE_CHAT_ID))
async def source_new_message(event):
    try:
        message = event.message

        if not message:
            return

        if is_control_command(message):
            return

        try:
            await recalc_by_reply(event)
        except Exception:
            logging.exception("RECALC BY REPLY ERROR")

        if is_amount_only(message):
            # الأدمن المجهول (باسم القروب) ما نقدرش نبعثلو رسالة Ephemeral
            if not event.sender_id or event.sender_id < 0:
                return

            await bot_api(
                "sendMessage",
                chat_id=SOURCE_CHAT_ID,
                text=f"الكمية: {(message.message or '').strip()}\nاختر السعر:",
                reply_markup=price_buttons(message.id, event.sender_id),
                ephemeral_message_parameters={
                    "receiver_user_id": event.sender_id
                }
            )
            return

        await apply_quick_ad(event)
        await publish_message(message, sender_id=event.sender_id)

    except Exception:
        logging.exception("SOURCE NEW MESSAGE ERROR")


# ============================================================
# EDIT
# ============================================================


@bot_client.on(events.MessageEdited(chats=SOURCE_CHAT_ID))
async def source_message_edited(event):
    try:
        message = event.message

        if not message:
            return

        if is_control_command(message):
            return

        raw_text = message.message or message.text or ""

        # الرسائل التي تبدأ بـ "." لا توجد لها نسخ في Targets
        if raw_text.strip().startswith("."):
            return

        # تعديل رسالة فيها الكمية برك ما يبدلش الإعلان المنشور
        if is_amount_only(message):
            return

        await apply_quick_ad(event)

        mappings = await get_mappings(message.id)

        # رسالة لم تُنشر من قبل وأضفت فيها @ (أو صارت مؤهلة للنشر) عند التعديل
        if not mappings:
            if await should_publish(message):
                await publish_message(
                    message,
                    sender_id=event.sender_id
                )
            return

        updated_text = message.message or message.text or ""
        await update_calc(message.id, event.sender_id, updated_text)

        limit = asyncio.Semaphore(5)

        async def _edit_one(target_chat_id, target_msg_id):
            async with limit:
                await edit_on_target(target_chat_id, target_msg_id, message)

        await asyncio.gather(
            *(_edit_one(chat_id, msg_id) for chat_id, msg_id in mappings)
        )

    except Exception:
        logging.exception("SOURCE EDIT ERROR")


# ============================================================
# DELETE SOURCE
# ============================================================


@user_client.on(events.MessageDeleted(chats=SOURCE_CHAT_ID))
@bot_client.on(events.MessageDeleted(chats=SOURCE_CHAT_ID))
async def source_message_deleted(event):
    try:
        for source_msg_id in event.deleted_ids:
            await delete_source_everywhere(source_msg_id)

    except Exception:
        logging.exception("SOURCE DELETE ERROR")


# ============================================================
# /id
# ============================================================


@bot_client.on(events.NewMessage(pattern=r"^/id(?:@\w+)?$"))
async def command_id(event):
    if event.chat_id != SOURCE_CHAT_ID or event.sender_id not in ADMIN_IDS:
        return

    await event.reply(
        f"Chat ID: `{event.chat_id}`\n"
        f"User ID: `{event.sender_id}`"
    )


# ============================================================
# /status
# ============================================================


@bot_client.on(events.NewMessage(pattern=r"^/status(?:@\w+)?$"))
async def command_status(event):
    if event.chat_id != SOURCE_CHAT_ID or event.sender_id not in ADMIN_IDS:
        return

    sender_id = event.sender_id
    targets = get_targets_for_user(sender_id)
    blocked = USER_BLOCKED_TARGETS.get(sender_id, set())
    personal = PERSONAL_CHANNELS.get(sender_id)

    try:
        current_total = await get_total(sender_id)
        db_status = "OK"
    except Exception:
        current_total = "Error"
        db_status = "Disconnected"

    text = (
        "LEX AUTO PUBLISHER PRO\n\n"
        f"User: {sender_id}\n"
        "Admin: True\n"
        f"Allowed targets: {len(targets)}\n"
        f"Blocked targets: {len(blocked)}\n"
        f"Send As connected: {user_client.is_connected()}\n"
        f"Database: {db_status}\n"
        f"Your Total sending: {current_total}\n"
        f"Button prices: {', '.join(BUTTON_PRICES)}\n"
    )

    if personal:
        text += f"Personal channel: {personal}\n"

    await event.reply(text)


# ============================================================
# /del
# ============================================================


@bot_client.on(events.NewMessage(pattern=r"^/del(?:@\w+)?(?:\s+(\d+))?$"))
async def command_delete(event):
    if event.chat_id != SOURCE_CHAT_ID or event.sender_id not in ADMIN_IDS:
        return

    source_msg_id = None
    message_id_text = event.pattern_match.group(1)

    if message_id_text:
        try:
            source_msg_id = int(message_id_text)
        except Exception:
            source_msg_id = None

    if source_msg_id is None and event.is_reply:
        try:
            replied = await event.get_reply_message()
            if replied:
                source_msg_id = replied.id
        except Exception as e:
            logging.error("REPLY DELETE DETECTION ERROR: %s", e)

    if source_msg_id is None:
        try:
            await bot_client.delete_messages(
                entity=SOURCE_CHAT_ID,
                message_ids=[event.id]
            )
        except Exception:
            pass
        return

    await delete_source_everywhere(source_msg_id)

    try:
        await bot_client.delete_messages(
            entity=SOURCE_CHAT_ID,
            message_ids=[source_msg_id]
        )
    except Exception as e:
        logging.error("SOURCE DELETE ERROR: %s", e)

    try:
        await bot_client.delete_messages(
            entity=SOURCE_CHAT_ID,
            message_ids=[event.id]
        )
    except Exception:
        pass


# ============================================================
# /help
# ============================================================


@bot_client.on(events.NewMessage(pattern=r"^/help(?:@\w+)?$"))
async def command_help(event):
    if event.chat_id != SOURCE_CHAT_ID or event.sender_id not in ADMIN_IDS:
        return

    await event.reply(
        "LEX AUTO PUBLISHER PRO\n\n"
        "📌 الأوامر:\n"
        "/total — عرض مجموع التحويلات تاعك (خاص بك)\n"
        "/clear — تصفير مجموع التحويلات تاعك\n"
        "🧮 كل تحويل تجيه رسالة خاصة: ما يتحسبش حتى تضغط ✅ زيدها ف مجموع، و ❌ تنيليها من طوطال\n"
        "/del (رد أو /del 123456) — حذف الإعلان من جميع القنوات والمجموع\n"
        "/status — حالة البوت وقاعدة البيانات والأزرار\n"
        "/id — عرض Chat ID و User ID\n"
        "/help — هذه المساعدة\n\n"
        "⚡ الإعلان السريع:\n"
        "150 — تخرجلك أزرار الأسعار (خاصة بك)\n"
        "150 0.940 — نشر فوري بقالبك\n"
        "100+200 0.940 m — مقسم (m/م) أو دفعة وحدة (c)\n"
        "150 0.940 0 / B2B / P2B / P2P — بدون Myfin أو نوع التحويل\n"
        "150 0.940 PL DE — إضافة سطر IBAN بأعلام الدول\n"
        "@user 150 0.940 — النشر بقالب صاحب المعرف\n\n"
        "🔒 شروط النشر:\n"
        "• . قبل الرسالة — تبقى محلية في القروب فقط\n"
        "• تُنشر الرسالة إذا فيها @ أو \"بين علامات تنصيص\" أو رد على منشور أو Sticker/GIF"
    )


# ============================================================
# STARTUP
# ============================================================


async def startup():
    logging.info("======================================")
    logging.info("LEX AUTO PUBLISHER PRO - UNIFIED")
    logging.info("Source: %s", SOURCE_CHAT_ID)
    logging.info("Targets: %s", TARGET_CHAT_IDS)
    logging.info("Admins: %s", sorted(ADMIN_IDS))
    logging.info("Personal channels: %s", PERSONAL_CHANNELS)
    logging.info("Blocked targets: %s", USER_BLOCKED_TARGETS)
    logging.info("Button prices: %s", BUTTON_PRICES)
    logging.info("Database configured: %s", bool(DATABASE_URL))
    logging.info("USER_SESSION configured: %s", bool(USER_SESSION))
    logging.info("======================================")


# ============================================================
# MAIN
# ============================================================


async def main():
    await asyncio.to_thread(init_db)
    await load_button_prices()
    logging.info("PostgreSQL database initialized")

    await bot_client.start(bot_token=BOT_TOKEN)
    # وقت الديبلوي النسخة القديمة مازالها شاعلة: نستناو حتى تطفى
    # باش ما تخدمش نفس الجلسة من بلاصتين (AuthKeyDuplicatedError)
    delay = int(os.getenv("STARTUP_DELAY", "30"))
    logging.info("Waiting %s s before connecting user session", delay)
    await asyncio.sleep(delay)

    await user_client.connect()

    if not await user_client.is_user_authorized():
        raise RuntimeError("USER_SESSION is invalid or expired.")

    await startup()
    logging.info("BOT + USER SESSION RUNNING")

    await asyncio.gather(
        bot_client.run_until_disconnected(),
        user_client.run_until_disconnected(),
        price_buttons_listener()
    )


if __name__ == "__main__":
    try:
        start_health_server()
        asyncio.run(main())

    except KeyboardInterrupt:
        logging.info("Stopped.")

    except Exception:
        logging.exception("Fatal error")

    finally:
        _close_db_conn()
 
 
