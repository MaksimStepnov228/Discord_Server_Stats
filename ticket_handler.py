import asyncio
import hashlib
import json
import logging
import os
import sqlite3
from collections import defaultdict, deque
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands, tasks
from dotenv import load_dotenv

load_dotenv()

TOKEN = os.getenv("DISCORD_TOKEN")
GUILD_ID = int(os.getenv("GUILD_ID", "0"))
ALERT_CHANNEL_ID = int(os.getenv("ALERT_CHANNEL_ID", "0"))
MOD_ROLE_NAME = os.getenv("MOD_ROLE_NAME", "Moderator")
DATABASE_PATH = os.getenv("DATABASE_PATH", "sensor_bot.db")
TRACK_MESSAGE_CONTENT = os.getenv("TRACK_MESSAGE_CONTENT", "false").lower() == "true"
STORE_MESSAGE_HASH = os.getenv("STORE_MESSAGE_HASH", "true").lower() == "true"
ENABLE_TYPING_SENSOR = os.getenv("ENABLE_TYPING_SENSOR", "false").lower() == "true"
DELETE_BURST_THRESHOLD = int(os.getenv("DELETE_BURST_THRESHOLD", "5"))
MESSAGE_BURST_THRESHOLD = int(os.getenv("MESSAGE_BURST_THRESHOLD", "12"))
VOICE_STUCK_MINUTES = int(os.getenv("VOICE_STUCK_MINUTES", "180"))

if not TOKEN:
    raise RuntimeError("Missing DISCORD_TOKEN in .env")

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("sensorbot")

intents = discord.Intents.default()
intents.guilds = True
intents.members = True
intents.presences = True
intents.messages = True
intents.message_content = TRACK_MESSAGE_CONTENT
intents.reactions = True
intents.voice_states = True
intents.typing = ENABLE_TYPING_SENSOR

db_lock = asyncio.Lock()
message_bursts = defaultdict(deque)
delete_bursts = defaultdict(deque)
voice_join_times = {}
watchlist = set()
status_started = {}


@dataclass
class UserSnapshot:
    username: str
    global_name: str
    display_name: str
    nickname: str
    discriminator: str
    status: str
    mobile_status: str
    desktop_status: str
    web_status: str
    device_summary: str
    activity_summary: str
    roles_json: str
    avatar_url: str
    joined_at: Optional[str]
    created_at: Optional[str]


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: Optional[datetime]) -> Optional[str]:
    return dt.astimezone(timezone.utc).isoformat() if dt else None


def humanize_delta(seconds: int) -> str:
    seconds = max(0, int(seconds))
    days, rem = divmod(seconds, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, sec = divmod(rem, 60)
    parts = []
    if days:
        parts.append(f"{days}d")
    if hours:
        parts.append(f"{hours}h")
    if minutes:
        parts.append(f"{minutes}m")
    if sec or not parts:
        parts.append(f"{sec}s")
    return " ".join(parts)


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8", errors="ignore")).hexdigest()


def has_mod_role(member: discord.Member) -> bool:
    return any(role.name == MOD_ROLE_NAME for role in member.roles)


def extract_roles(member: discord.Member) -> str:
    roles = [role.name for role in member.roles if role.name != "@everyone"]
    return json.dumps(sorted(roles), ensure_ascii=False)


def status_str(value) -> str:
    return str(value) if value is not None else "unknown"


def get_device_summary(member: discord.Member) -> str:
    devices = []
    try:
        if hasattr(member, "mobile_status") and str(member.mobile_status) != "offline":
            devices.append("mobile")
        if hasattr(member, "desktop_status") and str(member.desktop_status) != "offline":
            devices.append("desktop")
        if hasattr(member, "web_status") and str(member.web_status) != "offline":
            devices.append("web")
    except Exception:
        pass
    return ", ".join(devices) if devices else "unknown/offline"


def get_activity_summary(member: discord.Member) -> str:
    items = []
    for a in (member.activities or []):
        name = getattr(a, "name", None)
        type_name = type(a).__name__
        if name:
            items.append(f"{type_name}:{name}")
        else:
            items.append(type_name)
    return " | ".join(items)[:250]


def get_snapshot(member: discord.Member) -> UserSnapshot:
    return UserSnapshot(
        username=member.name,
        global_name=member.global_name or "",
        display_name=member.display_name or "",
        nickname=member.nick or "",
        discriminator=getattr(member, "discriminator", "") or "",
        status=status_str(member.status),
        mobile_status=status_str(getattr(member, "mobile_status", "unknown")),
        desktop_status=status_str(getattr(member, "desktop_status", "unknown")),
        web_status=status_str(getattr(member, "web_status", "unknown")),
        device_summary=get_device_summary(member),
        activity_summary=get_activity_summary(member),
        roles_json=extract_roles(member),
        avatar_url=str(member.display_avatar.url) if member.display_avatar else "",
        joined_at=iso(member.joined_at),
        created_at=iso(member.created_at),
    )


def init_db() -> None:
    with closing(sqlite3.connect(DATABASE_PATH)) as conn:
        cur = conn.cursor()
        cur.executescript(
            """
            PRAGMA journal_mode=WAL;

            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                username TEXT,
                global_name TEXT,
                display_name TEXT,
                nickname TEXT,
                discriminator TEXT,
                avatar_url TEXT,
                joined_at TEXT,
                created_at TEXT,
                first_seen_at TEXT,
                last_seen_at TEXT,
                last_status TEXT,
                last_status_change_at TEXT,
                last_mobile_status TEXT,
                last_desktop_status TEXT,
                last_web_status TEXT,
                last_device_summary TEXT,
                last_activity_summary TEXT,
                total_messages INTEGER DEFAULT 0,
                total_edits INTEGER DEFAULT 0,
                total_deletes INTEGER DEFAULT 0,
                total_reactions_added INTEGER DEFAULT 0,
                total_reactions_removed INTEGER DEFAULT 0,
                total_voice_joins INTEGER DEFAULT 0,
                total_voice_seconds INTEGER DEFAULT 0,
                watchlisted INTEGER DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS status_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                old_status TEXT,
                new_status TEXT,
                old_mobile_status TEXT,
                new_mobile_status TEXT,
                old_desktop_status TEXT,
                new_desktop_status TEXT,
                old_web_status TEXT,
                new_web_status TEXT,
                device_summary TEXT,
                activity_summary TEXT,
                changed_at TEXT
            );

            CREATE TABLE IF NOT EXISTS member_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                event_type TEXT,
                old_value TEXT,
                new_value TEXT,
                changed_at TEXT
            );

            CREATE TABLE IF NOT EXISTS identity_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                field_name TEXT,
                old_value TEXT,
                new_value TEXT,
                changed_at TEXT
            );

            CREATE TABLE IF NOT EXISTS profile_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                username TEXT,
                global_name TEXT,
                display_name TEXT,
                nickname TEXT,
                discriminator TEXT,
                avatar_url TEXT,
                status TEXT,
                mobile_status TEXT,
                desktop_status TEXT,
                web_status TEXT,
                device_summary TEXT,
                activity_summary TEXT,
                roles_json TEXT,
                joined_at TEXT,
                created_at TEXT,
                captured_at TEXT
            );

            CREATE TABLE IF NOT EXISTS message_logs (
                message_id INTEGER PRIMARY KEY,
                user_id INTEGER,
                channel_id INTEGER,
                guild_id INTEGER,
                created_at TEXT,
                edited_at TEXT,
                content_hash TEXT,
                content_preview TEXT,
                message_length INTEGER,
                attachment_count INTEGER,
                mention_count INTEGER,
                deleted INTEGER DEFAULT 0,
                deleted_at TEXT
            );

            CREATE TABLE IF NOT EXISTS voice_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                old_channel_id INTEGER,
                new_channel_id INTEGER,
                event_type TEXT,
                changed_at TEXT,
                session_seconds INTEGER DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS reaction_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                channel_id INTEGER,
                message_id INTEGER,
                emoji TEXT,
                event_type TEXT,
                created_at TEXT
            );

            CREATE TABLE IF NOT EXISTS typing_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                channel_id INTEGER,
                created_at TEXT
            );

            CREATE TABLE IF NOT EXISTS alerts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                alert_type TEXT,
                details TEXT,
                created_at TEXT
            );
            """
        )

        columns = {row[1] for row in cur.execute("PRAGMA table_info(users)").fetchall()}
        if "global_name" not in columns:
            cur.execute("ALTER TABLE users ADD COLUMN global_name TEXT")
        if "nickname" not in columns:
            cur.execute("ALTER TABLE users ADD COLUMN nickname TEXT")
        if "discriminator" not in columns:
            cur.execute("ALTER TABLE users ADD COLUMN discriminator TEXT")
        if "last_mobile_status" not in columns:
            cur.execute("ALTER TABLE users ADD COLUMN last_mobile_status TEXT")
        if "last_desktop_status" not in columns:
            cur.execute("ALTER TABLE users ADD COLUMN last_desktop_status TEXT")
        if "last_web_status" not in columns:
            cur.execute("ALTER TABLE users ADD COLUMN last_web_status TEXT")
        if "last_device_summary" not in columns:
            cur.execute("ALTER TABLE users ADD COLUMN last_device_summary TEXT")
        if "last_activity_summary" not in columns:
            cur.execute("ALTER TABLE users ADD COLUMN last_activity_summary TEXT")

        conn.commit()


async def db_execute(query: str, params: tuple = ()):
    async with db_lock:
        with closing(sqlite3.connect(DATABASE_PATH)) as conn:
            cur = conn.cursor()
            cur.execute(query, params)
            conn.commit()
            return cur.lastrowid


async def db_fetchone(query: str, params: tuple = ()):
    async with db_lock:
        with closing(sqlite3.connect(DATABASE_PATH)) as conn:
            conn.row_factory = sqlite3.Row
            cur = conn.cursor()
            cur.execute(query, params)
            return cur.fetchone()


async def db_fetchall(query: str, params: tuple = ()):
    async with db_lock:
        with closing(sqlite3.connect(DATABASE_PATH)) as conn:
            conn.row_factory = sqlite3.Row
            cur = conn.cursor()
            cur.execute(query, params)
            return cur.fetchall()


async def log_identity_change(user_id: int, field_name: str, old_value: Optional[str], new_value: Optional[str]):
    old_value = old_value or ""
    new_value = new_value or ""
    if old_value == new_value:
        return
    await db_execute(
        "INSERT INTO identity_history (user_id, field_name, old_value, new_value, changed_at) VALUES (?, ?, ?, ?, ?)",
        (user_id, field_name, old_value, new_value, iso(utcnow())),
    )


async def save_profile_snapshot(member: discord.Member):
    snap = get_snapshot(member)
    await db_execute(
        """
        INSERT INTO profile_snapshots (
            user_id, username, global_name, display_name, nickname, discriminator,
            avatar_url, status, mobile_status, desktop_status, web_status,
            device_summary, activity_summary, roles_json, joined_at, created_at, captured_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            member.id,
            snap.username,
            snap.global_name,
            snap.display_name,
            snap.nickname,
            snap.discriminator,
            snap.avatar_url,
            snap.status,
            snap.mobile_status,
            snap.desktop_status,
            snap.web_status,
            snap.device_summary,
            snap.activity_summary,
            snap.roles_json,
            snap.joined_at,
            snap.created_at,
            iso(utcnow()),
        ),
    )


async def upsert_user(member: discord.Member):
    snap = get_snapshot(member)
    now = iso(utcnow())
    await db_execute(
        """
        INSERT INTO users (
            user_id, username, global_name, display_name, nickname, discriminator, avatar_url,
            joined_at, created_at, first_seen_at, last_seen_at, last_status, last_status_change_at,
            last_mobile_status, last_desktop_status, last_web_status, last_device_summary, last_activity_summary
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(user_id) DO UPDATE SET
            username=excluded.username,
            global_name=excluded.global_name,
            display_name=excluded.display_name,
            nickname=excluded.nickname,
            discriminator=excluded.discriminator,
            avatar_url=excluded.avatar_url,
            joined_at=COALESCE(users.joined_at, excluded.joined_at),
            created_at=COALESCE(users.created_at, excluded.created_at),
            last_seen_at=excluded.last_seen_at,
            last_status=excluded.last_status,
            last_mobile_status=excluded.last_mobile_status,
            last_desktop_status=excluded.last_desktop_status,
            last_web_status=excluded.last_web_status,
            last_device_summary=excluded.last_device_summary,
            last_activity_summary=excluded.last_activity_summary
        """,
        (
            member.id,
            snap.username,
            snap.global_name,
            snap.display_name,
            snap.nickname,
            snap.discriminator,
            snap.avatar_url,
            snap.joined_at,
            snap.created_at,
            now,
            now,
            snap.status,
            now,
            snap.mobile_status,
            snap.desktop_status,
            snap.web_status,
            snap.device_summary,
            snap.activity_summary,
        ),
    )


async def add_alert(user_id: int, alert_type: str, details: str):
    await db_execute(
        "INSERT INTO alerts (user_id, alert_type, details, created_at) VALUES (?, ?, ?, ?)",
        (user_id, alert_type, details, iso(utcnow())),
    )
    if ALERT_CHANNEL_ID:
        channel = bot.get_channel(ALERT_CHANNEL_ID)
        if channel:
            try:
                await channel.send(f"[ALERT] user={user_id} type={alert_type} details={details[:1500]}")
            except Exception as e:
                log.warning("failed to send alert: %s", e)


async def ensure_mod(interaction: discord.Interaction) -> bool:
    if not interaction.user or not isinstance(interaction.user, discord.Member):
        return False

    if interaction.user.guild_permissions.administrator or has_mod_role(interaction.user):
        return True

    if interaction.response.is_done():
        await interaction.followup.send("You need admin or the configured mod role for this command.", ephemeral=True)
    else:
        await interaction.response.send_message("You need admin or the configured mod role for this command.", ephemeral=True)
    return False


class SensorBot(commands.Bot):
    async def setup_hook(self):
        init_db()

        if GUILD_ID:
            guild = discord.Object(id=GUILD_ID)
            self.tree.copy_global_to(guild=guild)
            synced = await self.tree.sync(guild=guild)
            log.info("synced %s guild commands to guild_id=%s", len(synced), GUILD_ID)
        else:
            synced = await self.tree.sync()
            log.info("synced %s global commands", len(synced))


bot = SensorBot(command_prefix="!", intents=intents)


@bot.event
async def on_ready():
    for guild_obj in bot.guilds:
        for member in guild_obj.members:
            await upsert_user(member)
            await save_profile_snapshot(member)
            if str(member.status) != "offline":
                status_started[member.id] = utcnow()
            row = await db_fetchone("SELECT watchlisted FROM users WHERE user_id = ?", (member.id,))
            if row and row["watchlisted"]:
                watchlist.add(member.id)

    if not stale_voice_checker.is_running():
        stale_voice_checker.start()

    log.info("bot ready as %s", bot.user)
    log.info("connected guilds: %s", [f"{g.name} ({g.id})" for g in bot.guilds])


@bot.event
async def on_member_join(member: discord.Member):
    await upsert_user(member)
    await save_profile_snapshot(member)
    await db_execute(
        "INSERT INTO member_logs (user_id, event_type, old_value, new_value, changed_at) VALUES (?, ?, ?, ?, ?)",
        (member.id, "join", None, member.guild.name, iso(utcnow())),
    )


@bot.event
async def on_member_remove(member: discord.Member):
    await db_execute(
        "INSERT INTO member_logs (user_id, event_type, old_value, new_value, changed_at) VALUES (?, ?, ?, ?, ?)",
        (member.id, "leave", member.guild.name, None, iso(utcnow())),
    )


@bot.event
async def on_member_update(before: discord.Member, after: discord.Member):
    await upsert_user(after)

    await log_identity_change(after.id, "username", before.name, after.name)
    await log_identity_change(after.id, "global_name", before.global_name, after.global_name)
    await log_identity_change(after.id, "display_name", before.display_name, after.display_name)
    await log_identity_change(after.id, "nickname", before.nick, after.nick)
    await log_identity_change(
        after.id,
        "avatar_url",
        str(before.display_avatar.url) if before.display_avatar else "",
        str(after.display_avatar.url) if after.display_avatar else "",
    )

    if before.display_name != after.display_name:
        await db_execute(
            "INSERT INTO member_logs (user_id, event_type, old_value, new_value, changed_at) VALUES (?, ?, ?, ?, ?)",
            (after.id, "display_name_change", before.display_name, after.display_name, iso(utcnow())),
        )

    if before.nick != after.nick:
        await db_execute(
            "INSERT INTO member_logs (user_id, event_type, old_value, new_value, changed_at) VALUES (?, ?, ?, ?, ?)",
            (after.id, "nickname_change", before.nick, after.nick, iso(utcnow())),
        )

    before_roles = sorted([r.name for r in before.roles if r.name != "@everyone"])
    after_roles = sorted([r.name for r in after.roles if r.name != "@everyone"])
    if before_roles != after_roles:
        await db_execute(
            "INSERT INTO member_logs (user_id, event_type, old_value, new_value, changed_at) VALUES (?, ?, ?, ?, ?)",
            (after.id, "roles_change", json.dumps(before_roles), json.dumps(after_roles), iso(utcnow())),
        )

    await save_profile_snapshot(after)


@bot.event
async def on_presence_update(before: discord.Member, after: discord.Member):
    await upsert_user(after)

    before_status = status_str(before.status)
    after_status = status_str(after.status)

    before_mobile = status_str(getattr(before, "mobile_status", "unknown"))
    after_mobile = status_str(getattr(after, "mobile_status", "unknown"))

    before_desktop = status_str(getattr(before, "desktop_status", "unknown"))
    after_desktop = status_str(getattr(after, "desktop_status", "unknown"))

    before_web = status_str(getattr(before, "web_status", "unknown"))
    after_web = status_str(getattr(after, "web_status", "unknown"))

    activity_summary = get_activity_summary(after)
    device_summary = get_device_summary(after)

    changed = any([
        before_status != after_status,
        before_mobile != after_mobile,
        before_desktop != after_desktop,
        before_web != after_web,
        before.activities != after.activities,
    ])

    if changed:
        await db_execute(
            """
            INSERT INTO status_logs (
                user_id, old_status, new_status,
                old_mobile_status, new_mobile_status,
                old_desktop_status, new_desktop_status,
                old_web_status, new_web_status,
                device_summary, activity_summary, changed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                after.id,
                before_status, after_status,
                before_mobile, after_mobile,
                before_desktop, after_desktop,
                before_web, after_web,
                device_summary, activity_summary,
                iso(utcnow()),
            ),
        )

        await db_execute(
            """
            UPDATE users
            SET last_status = ?, last_status_change_at = ?, last_seen_at = ?,
                last_mobile_status = ?, last_desktop_status = ?, last_web_status = ?,
                last_device_summary = ?, last_activity_summary = ?
            WHERE user_id = ?
            """,
            (
                after_status, iso(utcnow()), iso(utcnow()),
                after_mobile, after_desktop, after_web,
                device_summary, activity_summary,
                after.id,
            ),
        )

        await save_profile_snapshot(after)

    if before_status == "offline" and after_status != "offline":
        status_started[after.id] = utcnow()

    if before_status != "offline" and after_status == "offline":
        started = status_started.pop(after.id, None)
        if started and after.id in watchlist:
            await add_alert(
                after.id,
                "watch_user_went_offline",
                f"online_for={humanize_delta((utcnow() - started).total_seconds())}",
            )

    if after.id in watchlist and changed:
        await add_alert(after.id, "watch_presence_change", f"{before_status} -> {after_status} | devices={device_summary}")


@bot.event
async def on_message(message: discord.Message):
    if message.author.bot or not message.guild:
        return

    author = message.author
    if isinstance(author, discord.Member):
        await upsert_user(author)

    now = utcnow()
    preview = None
    content_hash = None

    if TRACK_MESSAGE_CONTENT:
        preview = message.content[:1800]
    elif STORE_MESSAGE_HASH and message.content:
        content_hash = sha256_text(message.content)

    await db_execute(
        """
        INSERT OR REPLACE INTO message_logs (
            message_id, user_id, channel_id, guild_id, created_at, edited_at,
            content_hash, content_preview, message_length, attachment_count, mention_count, deleted, deleted_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, NULL)
        """,
        (
            message.id,
            author.id,
            message.channel.id,
            message.guild.id,
            iso(message.created_at),
            iso(message.edited_at),
            content_hash,
            preview,
            len(message.content or ""),
            len(message.attachments),
            len(message.mentions),
        ),
    )

    await db_execute(
        "UPDATE users SET total_messages = total_messages + 1, last_seen_at = ? WHERE user_id = ?",
        (iso(now), author.id),
    )

    q = message_bursts[author.id]
    q.append(now)
    while q and (now - q[0]).total_seconds() > 60:
        q.popleft()

    if len(q) >= MESSAGE_BURST_THRESHOLD:
        await add_alert(author.id, "message_burst", f"{len(q)} messages in 60s")

    await bot.process_commands(message)


@bot.event
async def on_message_edit(before: discord.Message, after: discord.Message):
    if after.author.bot or not after.guild:
        return

    preview = after.content[:1800] if TRACK_MESSAGE_CONTENT else None
    content_hash = sha256_text(after.content) if (STORE_MESSAGE_HASH and after.content and not TRACK_MESSAGE_CONTENT) else None

    await db_execute(
        "UPDATE message_logs SET edited_at = ?, content_hash = COALESCE(?, content_hash), content_preview = COALESCE(?, content_preview), message_length = ? WHERE message_id = ?",
        (iso(utcnow()), content_hash, preview, len(after.content or ""), after.id),
    )

    await db_execute(
        "UPDATE users SET total_edits = total_edits + 1, last_seen_at = ? WHERE user_id = ?",
        (iso(utcnow()), after.author.id),
    )


@bot.event
async def on_message_delete(message: discord.Message):
    if not message.guild or message.author.bot:
        return

    now = utcnow()
    await db_execute(
        "UPDATE message_logs SET deleted = 1, deleted_at = ? WHERE message_id = ?",
        (iso(now), message.id),
    )
    await db_execute(
        "UPDATE users SET total_deletes = total_deletes + 1 WHERE user_id = ?",
        (message.author.id,),
    )

    q = delete_bursts[message.author.id]
    q.append(now)
    while q and (now - q[0]).total_seconds() > 120:
        q.popleft()

    if len(q) >= DELETE_BURST_THRESHOLD:
        await add_alert(message.author.id, "delete_burst", f"{len(q)} deletions in 120s")


@bot.event
async def on_voice_state_update(member: discord.Member, before: discord.VoiceState, after: discord.VoiceState):
    await upsert_user(member)
    now = utcnow()
    key = (member.guild.id, member.id)
    before_id = before.channel.id if before.channel else None
    after_id = after.channel.id if after.channel else None
    session_seconds = 0

    if before_id != after_id:
        event_type = "voice_move"

        if before_id is None and after_id is not None:
            event_type = "voice_join"
            voice_join_times[key] = now
            await db_execute("UPDATE users SET total_voice_joins = total_voice_joins + 1 WHERE user_id = ?", (member.id,))
        elif before_id is not None and after_id is None:
            event_type = "voice_leave"
            started = voice_join_times.pop(key, None)
            session_seconds = int((now - started).total_seconds()) if started else 0
            await db_execute("UPDATE users SET total_voice_seconds = total_voice_seconds + ? WHERE user_id = ?", (session_seconds, member.id))
        else:
            started = voice_join_times.get(key)
            session_seconds = int((now - started).total_seconds()) if started else 0

        await db_execute(
            "INSERT INTO voice_logs (user_id, old_channel_id, new_channel_id, event_type, changed_at, session_seconds) VALUES (?, ?, ?, ?, ?, ?)",
            (member.id, before_id, after_id, event_type, iso(now), session_seconds),
        )

    if member.id in watchlist and before_id != after_id:
        await add_alert(member.id, "watch_voice_change", f"{before_id} -> {after_id}")


@bot.event
async def on_reaction_add(reaction: discord.Reaction, user: discord.User):
    if user.bot or not reaction.message.guild:
        return

    await db_execute(
        "INSERT INTO reaction_logs (user_id, channel_id, message_id, emoji, event_type, created_at) VALUES (?, ?, ?, ?, ?, ?)",
        (user.id, reaction.message.channel.id, reaction.message.id, str(reaction.emoji), "add", iso(utcnow())),
    )
    await db_execute("UPDATE users SET total_reactions_added = total_reactions_added + 1 WHERE user_id = ?", (user.id,))


@bot.event
async def on_reaction_remove(reaction: discord.Reaction, user: discord.User):
    if user.bot or not reaction.message.guild:
        return

    await db_execute(
        "INSERT INTO reaction_logs (user_id, channel_id, message_id, emoji, event_type, created_at) VALUES (?, ?, ?, ?, ?, ?)",
        (user.id, reaction.message.channel.id, reaction.message.id, str(reaction.emoji), "remove", iso(utcnow())),
    )
    await db_execute("UPDATE users SET total_reactions_removed = total_reactions_removed + 1 WHERE user_id = ?", (user.id,))


@bot.event
async def on_typing(channel, user, when):
    if not ENABLE_TYPING_SENSOR:
        return
    if getattr(user, "bot", False):
        return
    guild = getattr(channel, "guild", None)
    if guild is None:
        return

    await db_execute(
        "INSERT INTO typing_logs (user_id, channel_id, created_at) VALUES (?, ?, ?)",
        (user.id, channel.id, iso(when if isinstance(when, datetime) else utcnow())),
    )


@tasks.loop(minutes=10)
async def stale_voice_checker():
    now = utcnow()
    for (guild_id, user_id), started in list(voice_join_times.items()):
        minutes = (now - started).total_seconds() / 60
        if minutes >= VOICE_STUCK_MINUTES and user_id in watchlist:
            await add_alert(user_id, "long_voice_session", f"in_voice_for={int(minutes)}m guild={guild_id}")


@stale_voice_checker.before_loop
async def before_stale_voice_checker():
    await bot.wait_until_ready()


@bot.tree.command(name="sensor_help", description="Show available sensor features")
async def sensor_help(interaction: discord.Interaction):
    text = (
        "Features: presence logs, member join/leave logs, username/global/display/nickname history, "
        "avatar history, metadata snapshots, device summary, message counters, edits/deletes, "
        "reaction tracking, voice tracking, watchlist alerts, burst detection, long voice alerts, "
        "user stats, server stats, channel heatmap, and export-ready SQLite storage."
    )
    await interaction.response.send_message(text, ephemeral=True)


@bot.tree.command(name="watch_user", description="Add a user to the watchlist")
@app_commands.describe(member="Member to add to watchlist")
async def watch_user(interaction: discord.Interaction, member: discord.Member):
    if not await ensure_mod(interaction):
        return
    watchlist.add(member.id)
    await db_execute("UPDATE users SET watchlisted = 1 WHERE user_id = ?", (member.id,))
    await interaction.response.send_message(f"Watching {member} now.", ephemeral=True)


@bot.tree.command(name="unwatch_user", description="Remove a user from the watchlist")
@app_commands.describe(member="Member to remove from watchlist")
async def unwatch_user(interaction: discord.Interaction, member: discord.Member):
    if not await ensure_mod(interaction):
        return
    watchlist.discard(member.id)
    await db_execute("UPDATE users SET watchlisted = 0 WHERE user_id = ?", (member.id,))
    await interaction.response.send_message(f"Stopped watching {member}.", ephemeral=True)


@bot.tree.command(name="userstats", description="Show advanced stats for a user")
@app_commands.describe(member="Member to inspect")
async def userstats(interaction: discord.Interaction, member: discord.Member):
    row = await db_fetchone("SELECT * FROM users WHERE user_id = ?", (member.id,))
    if not row:
        await interaction.response.send_message("No data yet for that user.", ephemeral=True)
        return

    embed = discord.Embed(title=f"User stats: {member}", color=discord.Color.blurple())
    embed.add_field(name="Messages", value=str(row["total_messages"]), inline=True)
    embed.add_field(name="Edits", value=str(row["total_edits"]), inline=True)
    embed.add_field(name="Deletes", value=str(row["total_deletes"]), inline=True)
    embed.add_field(name="Reactions +", value=str(row["total_reactions_added"]), inline=True)
    embed.add_field(name="Reactions -", value=str(row["total_reactions_removed"]), inline=True)
    embed.add_field(name="Voice time", value=humanize_delta(row["total_voice_seconds"]), inline=True)
    embed.add_field(name="Last status", value=str(row["last_status"] or "unknown"), inline=True)
    embed.add_field(name="Watchlisted", value="yes" if row["watchlisted"] else "no", inline=True)
    embed.add_field(name="Last seen", value=str(row["last_seen_at"] or "unknown"), inline=False)
    await interaction.response.send_message(embed=embed, ephemeral=True)


@bot.tree.command(name="statushistory", description="Show recent status changes for a user")
@app_commands.describe(member="Member to inspect", limit="How many records to show")
async def statushistory(interaction: discord.Interaction, member: discord.Member, limit: app_commands.Range[int, 1, 15] = 8):
    rows = await db_fetchall(
        """
        SELECT old_status, new_status, old_mobile_status, new_mobile_status,
               old_desktop_status, new_desktop_status, old_web_status, new_web_status,
               device_summary, activity_summary, changed_at
        FROM status_logs
        WHERE user_id = ?
        ORDER BY id DESC
        LIMIT ?
        """,
        (member.id, limit),
    )
    if not rows:
        await interaction.response.send_message("No status history yet.", ephemeral=True)
        return

    lines = []
    for r in rows:
        lines.append(
            f"{r['changed_at']} | status {r['old_status']} -> {r['new_status']} | "
            f"mobile {r['old_mobile_status']} -> {r['new_mobile_status']} | "
            f"desktop {r['old_desktop_status']} -> {r['new_desktop_status']} | "
            f"web {r['old_web_status']} -> {r['new_web_status']} | "
            f"devices={r['device_summary']} | activity={r['activity_summary'] or 'none'}"
        )

    await interaction.response.send_message("\n".join(lines)[:1900], ephemeral=True)


@bot.tree.command(name="identityhistory", description="Show username and profile history for a user")
@app_commands.describe(member="Member to inspect", limit="How many records to show")
async def identityhistory(interaction: discord.Interaction, member: discord.Member, limit: app_commands.Range[int, 1, 20] = 10):
    rows = await db_fetchall(
        """
        SELECT field_name, old_value, new_value, changed_at
        FROM identity_history
        WHERE user_id = ?
        ORDER BY id DESC
        LIMIT ?
        """,
        (member.id, limit),
    )
    if not rows:
        await interaction.response.send_message("No identity history yet.", ephemeral=True)
        return

    lines = [
        f"{r['changed_at']} | {r['field_name']}: {r['old_value'] or '-'} -> {r['new_value'] or '-'}"
        for r in rows
    ]
    await interaction.response.send_message("\n".join(lines)[:1900], ephemeral=True)


@bot.tree.command(name="metadata", description="Show extended metadata for a user")
@app_commands.describe(member="Member to inspect")
async def metadata(interaction: discord.Interaction, member: discord.Member):
    row = await db_fetchone("SELECT * FROM users WHERE user_id = ?", (member.id,))
    if not row:
        await interaction.response.send_message("No metadata yet for that user.", ephemeral=True)
        return

    embed = discord.Embed(title=f"Metadata: {member}", color=discord.Color.gold())
    embed.add_field(name="Username", value=row["username"] or "unknown", inline=True)
    embed.add_field(name="Global name", value=row["global_name"] or "none", inline=True)
    embed.add_field(name="Display name", value=row["display_name"] or "unknown", inline=True)
    embed.add_field(name="Nickname", value=row["nickname"] or "none", inline=True)
    embed.add_field(name="Discriminator", value=row["discriminator"] or "none", inline=True)
    embed.add_field(name="Status", value=row["last_status"] or "unknown", inline=True)
    embed.add_field(name="Mobile", value=row["last_mobile_status"] or "unknown", inline=True)
    embed.add_field(name="Desktop", value=row["last_desktop_status"] or "unknown", inline=True)
    embed.add_field(name="Web", value=row["last_web_status"] or "unknown", inline=True)
    embed.add_field(name="Device summary", value=row["last_device_summary"] or "unknown", inline=False)
    embed.add_field(name="Activity summary", value=row["last_activity_summary"] or "none", inline=False)
    embed.add_field(name="Joined at", value=row["joined_at"] or "unknown", inline=False)
    embed.add_field(name="Created at", value=row["created_at"] or "unknown", inline=False)
    embed.add_field(name="First seen", value=row["first_seen_at"] or "unknown", inline=False)
    embed.add_field(name="Last seen", value=row["last_seen_at"] or "unknown", inline=False)
    await interaction.response.send_message(embed=embed, ephemeral=True)


@bot.tree.command(name="devices", description="Show current platform presence info for a user")
@app_commands.describe(member="Member to inspect")
async def devices(interaction: discord.Interaction, member: discord.Member):
    lines = [
        f"overall_status: {status_str(member.status)}",
        f"mobile_status: {status_str(getattr(member, 'mobile_status', 'unknown'))}",
        f"desktop_status: {status_str(getattr(member, 'desktop_status', 'unknown'))}",
        f"web_status: {status_str(getattr(member, 'web_status', 'unknown'))}",
        f"device_summary: {get_device_summary(member)}",
        f"is_on_mobile: {member.is_on_mobile() if hasattr(member, 'is_on_mobile') else 'unknown'}",
        f"activity_summary: {get_activity_summary(member) or 'none'}",
    ]
    await interaction.response.send_message("\n".join(lines), ephemeral=True)


@bot.tree.command(name="serverstats", description="Show aggregate server stats from the sensor bot")
async def serverstats(interaction: discord.Interaction):
    rows = await db_fetchall("SELECT * FROM users ORDER BY total_messages DESC LIMIT 5")
    total_users = await db_fetchone("SELECT COUNT(*) AS c FROM users")
    total_messages = await db_fetchone("SELECT COALESCE(SUM(total_messages), 0) AS c FROM users")
    total_voice = await db_fetchone("SELECT COALESCE(SUM(total_voice_seconds), 0) AS c FROM users")
    leaderboard = "\n".join(f"<@{r['user_id']}>: {r['total_messages']}" for r in rows) or "none"

    embed = discord.Embed(title="Server sensor stats", color=discord.Color.green())
    embed.add_field(name="Tracked users", value=str(total_users["c"]), inline=True)
    embed.add_field(name="Messages seen", value=str(total_messages["c"]), inline=True)
    embed.add_field(name="Voice tracked", value=humanize_delta(total_voice["c"]), inline=True)
    embed.add_field(name="Top chatters", value=leaderboard[:1024], inline=False)
    await interaction.response.send_message(embed=embed, ephemeral=True)


@bot.tree.command(name="channelheatmap", description="Show busiest channels by message volume")
@app_commands.describe(limit="How many channels to show")
async def channelheatmap(interaction: discord.Interaction, limit: app_commands.Range[int, 1, 10] = 5):
    rows = await db_fetchall(
        "SELECT channel_id, COUNT(*) AS c FROM message_logs GROUP BY channel_id ORDER BY c DESC LIMIT ?",
        (limit,),
    )
    if not rows:
        await interaction.response.send_message("No channel data yet.", ephemeral=True)
        return

    lines = [f"<#{r['channel_id']}>: {r['c']} messages" for r in rows]
    await interaction.response.send_message("\n".join(lines), ephemeral=True)


@bot.tree.command(name="recentalerts", description="Show recent triggered alerts")
@app_commands.describe(limit="How many alerts to show")
async def recentalerts(interaction: discord.Interaction, limit: app_commands.Range[int, 1, 10] = 5):
    if not await ensure_mod(interaction):
        return

    rows = await db_fetchall(
        "SELECT user_id, alert_type, details, created_at FROM alerts ORDER BY id DESC LIMIT ?",
        (limit,),
    )
    if not rows:
        await interaction.response.send_message("No alerts yet.", ephemeral=True)
        return

    lines = [f"{r['created_at']} | <@{r['user_id']}> | {r['alert_type']} | {r['details']}" for r in rows]
    await interaction.response.send_message("\n".join(lines)[:1900], ephemeral=True)


@bot.tree.command(name="exportdb", description="Send the SQLite database file")
async def exportdb(interaction: discord.Interaction):
    if not await ensure_mod(interaction):
        return

    path = Path(DATABASE_PATH)
    if not path.exists():
        await interaction.response.send_message("Database file does not exist yet.", ephemeral=True)
        return

    await interaction.response.send_message(file=discord.File(path), ephemeral=True)


bot.run(TOKEN)