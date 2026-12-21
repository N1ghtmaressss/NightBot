"""NightBot — Discord server management bot. Python 3.12+, discord.py 2.x."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlparse

import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands, tasks
from dotenv import load_dotenv

load_dotenv()
TOKEN = '25f43e9b4c2864e713b1a6c9401b3aaa9e8ef895c74350518aa486908261a962'
DB_PATH = os.getenv("DATABASE_PATH", "nightbot.sqlite3")
MAX_TIMEOUT = timedelta(days=28)
UTC = timezone.utc
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("nightbot")

EVENTS = {
    "message_delete": "Удаление сообщений", "message_edit": "Редактирование сообщений",
    "ban": "Баны", "unban": "Разбаны", "kick": "Кики", "mute": "Муты",
    "unmute": "Размуты", "warn": "Предупреждения", "unwarn": "Снятие предупреждений",
    "temprole": "Временные роли", "member_join": "Вход участников", "member_leave": "Выход участников",
    "settings": "Изменения настроек",
}
MOD_COMMANDS = {"ban", "unban", "kick", "mute", "unmute", "warn", "unwarn", "warnings", "temprole"}
DURATION_RE = re.compile(r"^\s*(?:(\d+)d)?\s*(?:(\d+)h)?\s*(?:(\d+)m)?\s*(?:(\d+)s)?\s*$", re.I)


def utcnow() -> datetime:
    return datetime.now(UTC)


def stamp(dt: datetime | None = None) -> str:
    return (dt or utcnow()).isoformat()


def parse_duration(value: str) -> timedelta:
    m = DURATION_RE.fullmatch(value or "")
    if not m or not any(m.groups()):
        raise ValueError("Укажите срок в формате `1d2h30m` (дни, часы, минуты, секунды).")
    days, hours, minutes, seconds = (int(x or 0) for x in m.groups())
    result = timedelta(days=days, hours=hours, minutes=minutes, seconds=seconds)
    if result <= timedelta(0):
        raise ValueError("Срок должен быть больше нуля.")
    return result


def valid_url(value: str | None) -> bool:
    if not value:
        return True
    try:
        parsed = urlparse(value)
        return parsed.scheme in ("http", "https") and bool(parsed.netloc)
    except Exception:
        return False


def embed(title: str, description: str = "", color: discord.Color = discord.Color.blurple()) -> discord.Embed:
    e = discord.Embed(title=title[:256], description=description[:4096] or None, color=color, timestamp=utcnow())
    return e


def user_label(user: discord.abc.User) -> str:
    return f"{discord.utils.escape_markdown(str(user))} (`{user.id}`)"


class Store:
    """Small asynchronous SQLite persistence layer. Webhook credentials never leave this class."""
    def __init__(self, path: str):
        self.path = path
        self.db: aiosqlite.Connection | None = None

    async def open(self) -> None:
        self.db = await aiosqlite.connect(self.path)
        self.db.row_factory = aiosqlite.Row
        await self.db.executescript("""
        PRAGMA journal_mode=WAL;
        CREATE TABLE IF NOT EXISTS settings(guild_id INTEGER NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL, PRIMARY KEY(guild_id,key));
        CREATE TABLE IF NOT EXISTS warnings(id INTEGER PRIMARY KEY AUTOINCREMENT,guild_id INTEGER NOT NULL,user_id INTEGER NOT NULL,moderator_id INTEGER NOT NULL,reason TEXT NOT NULL,created_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS jobs(id INTEGER PRIMARY KEY AUTOINCREMENT,guild_id INTEGER NOT NULL,kind TEXT NOT NULL,user_id INTEGER NOT NULL,role_id INTEGER,expires_at TEXT NOT NULL, UNIQUE(guild_id,kind,user_id,role_id));
        """)
        await self.db.commit()

    async def close(self) -> None:
        if self.db:
            await self.db.close()

    async def get(self, guild_id: int, key: str, default: Any = None) -> Any:
        assert self.db
        cur = await self.db.execute("SELECT value FROM settings WHERE guild_id=? AND key=?", (guild_id, key))
        row = await cur.fetchone()
        if row is None:
            return default
        try:
            return json.loads(row[0])
        except (ValueError, TypeError):
            return row[0]

    async def set(self, guild_id: int, key: str, value: Any) -> None:
        assert self.db
        encoded = json.dumps(value, ensure_ascii=False)
        await self.db.execute("INSERT INTO settings(guild_id,key,value) VALUES(?,?,?) ON CONFLICT(guild_id,key) DO UPDATE SET value=excluded.value", (guild_id, key, encoded))
        await self.db.commit()

    async def delete(self, guild_id: int, key: str) -> None:
        assert self.db
        await self.db.execute("DELETE FROM settings WHERE guild_id=? AND key=?", (guild_id, key))
        await self.db.commit()

    async def reset(self, guild_id: int, prefix: str | None = None) -> None:
        assert self.db
        if prefix:
            await self.db.execute("DELETE FROM settings WHERE guild_id=? AND key LIKE ?", (guild_id, prefix + "%"))
        else:
            await self.db.execute("DELETE FROM settings WHERE guild_id=?", (guild_id,))
        await self.db.commit()

    async def add_job(self, guild: int, kind: str, user: int, role: int | None, expires: datetime) -> None:
        assert self.db
        await self.db.execute("INSERT OR REPLACE INTO jobs(guild_id,kind,user_id,role_id,expires_at) VALUES(?,?,?,?,?)", (guild, kind, user, role, expires.isoformat()))
        await self.db.commit()

    async def remove_job(self, guild: int, kind: str, user: int, role: int | None = None) -> None:
        assert self.db
        if role is None:
            await self.db.execute("DELETE FROM jobs WHERE guild_id=? AND kind=? AND user_id=?", (guild, kind, user))
        else:
            await self.db.execute("DELETE FROM jobs WHERE guild_id=? AND kind=? AND user_id=? AND role_id=?", (guild, kind, user, role))
        await self.db.commit()

    async def jobs(self) -> list[aiosqlite.Row]:
        assert self.db
        cur = await self.db.execute("SELECT * FROM jobs")
        return await cur.fetchall()


class NightBot(commands.Bot):
    def __init__(self):
        intents = discord.Intents.default()
        intents.members = True  # privileged: enable Server Members Intent in Developer Portal
        intents.message_content = True  # privileged: enables message content in edit/delete audit logs
        super().__init__(command_prefix=commands.when_mentioned, intents=intents)
        self.store = Store(DB_PATH)
        self.ready_once = False

    async def setup_hook(self) -> None:
        await self.store.open()
        await self.tree.sync()
        self.expiry_worker.start()

    async def close(self) -> None:
        if self.expiry_worker.is_running():
            self.expiry_worker.cancel()
        await self.store.close()
        await super().close()

    async def on_ready(self) -> None:
        if not self.ready_once:
            log.info("Logged in as %s (%s); connected to %d guilds", self.user, self.user.id if self.user else 0, len(self.guilds))
            self.ready_once = True
        await self.change_presence(activity=discord.Activity(type=discord.ActivityType.watching, name="за порядком на сервере"))

    async def say(self, interaction: discord.Interaction, title: str, description: str, *, ephemeral: bool = True, color: discord.Color | None = None) -> None:
        e = embed(title, description, color or discord.Color.blurple())
        if interaction.response.is_done():
            await interaction.followup.send(embed=e, ephemeral=ephemeral)
        else:
            await interaction.response.send_message(embed=e, ephemeral=ephemeral)

    async def log_event(self, guild: discord.Guild, event: str, title: str, details: str, *, color: discord.Color | None = None, target: str | None = None, moderator: str | None = None, reason: str | None = None) -> None:
        if event not in EVENTS:
            return
        channel_id = await self.store.get(guild.id, "log_channel")
        enabled = await self.store.get(guild.id, "log_events", list(EVENTS))
        if not channel_id or event not in enabled:
            return
        data = await self.store.get(guild.id, "log_webhook")
        webhook: discord.Webhook | None = None
        try:
            channel = guild.get_channel(int(channel_id))
            if not isinstance(channel, (discord.TextChannel, discord.ForumChannel)):
                await self.store.delete(guild.id, "log_webhook")
                return
            if data and data.get("channel_id") == channel.id:
                webhook = discord.Webhook.partial(int(data["id"]), data["token"], bot_token=self.http.token)
            else:
                hooks = await channel.webhooks()
                hook = next((h for h in hooks if h.name == "NightBot Logs" and h.user == self.user), None)
                if hook is None:
                    hook = await channel.create_webhook(name="NightBot Logs", reason="Канал журналов NightBot")
                if hook.token:
                    await self.store.set(guild.id, "log_webhook", {"id": hook.id, "token": hook.token, "channel_id": channel.id})
                    webhook = hook
                else:
                    webhook = hook
            e = embed(title, details, color or discord.Color.dark_grey())
            if target:
                e.add_field(name="Участник / объект", value=target[:1024], inline=False)
            if moderator:
                e.add_field(name="Модератор", value=moderator[:1024], inline=True)
            if reason:
                e.add_field(name="Причина", value=reason[:1024], inline=False)
            e.set_footer(text=f"{guild.name} • {guild.id} • {event}")
            await webhook.send(embed=e, username="NightBot • Журнал", allowed_mentions=discord.AllowedMentions.none())
        except (discord.Forbidden, discord.NotFound, discord.HTTPException, ValueError, KeyError) as exc:
            log.warning("Не удалось отправить журнал (%s): %s", event, exc)

    async def audit_actor(self, guild: discord.Guild, action: discord.AuditLogAction, target_id: int) -> tuple[discord.abc.User | None, str | None]:
        """Return an actor only when a recent audit entry unambiguously matches the target."""
        try:
            async for entry in guild.audit_logs(limit=8, action=action):
                if entry.target and getattr(entry.target, "id", None) == target_id and (utcnow() - entry.created_at).total_seconds() < 20:
                    return entry.user, entry.reason
        except (discord.Forbidden, discord.HTTPException):
            pass
        return None, None

    @tasks.loop(seconds=20)
    async def expiry_worker(self) -> None:
        now = utcnow()
        for row in await self.store.jobs():
            try:
                expires = datetime.fromisoformat(row["expires_at"])
                if expires.tzinfo is None:
                    expires = expires.replace(tzinfo=UTC)
                if expires > now:
                    continue
                guild = self.get_guild(row["guild_id"])
                if guild is None:
                    await self.store.remove_job(row["guild_id"], row["kind"], row["user_id"], row["role_id"])
                    continue
                member = guild.get_member(row["user_id"])
                kind = row["kind"]
                if member is None and kind in ("temprole", "mute_role"):
                    try:
                        member = await guild.fetch_member(row["user_id"])
                    except (discord.NotFound, discord.Forbidden, discord.HTTPException):
                        member = None
                try:
                    if kind == "ban":
                        await guild.unban(discord.Object(id=row["user_id"]), reason="Истёк срок временного бана NightBot")
                    elif kind == "temprole" and member:
                        role = guild.get_role(row["role_id"])
                        if role and role in member.roles:
                            await member.remove_roles(role, reason="Истёк срок временной роли NightBot")
                            await self.log_event(guild, "temprole", "Срок временной роли истёк", f"Снята роль {role.mention}.", target=user_label(member), moderator="NightBot")
                    elif kind == "mute_role" and member:
                        role = guild.get_role(row["role_id"])
                        if role and role in member.roles:
                            await member.remove_roles(role, reason="Истёк срок постоянного мута NightBot")
                except (discord.Forbidden, discord.NotFound, discord.HTTPException) as exc:
                    log.warning("Не удалось выполнить истёкшую задачу %s в %s: %s", kind, guild.id, exc)
                finally:
                    await self.store.remove_job(row["guild_id"], kind, row["user_id"], row["role_id"])
            except Exception:
                log.exception("Ошибка обработки истёкшей задачи")

    @expiry_worker.before_loop
    async def before_expiry(self) -> None:
        await self.wait_until_ready()

    async def on_message_delete(self, message: discord.Message) -> None:
        if not message.guild or message.author.bot:
            return
        text = message.content or "Содержимое недоступно (кэш/интент Discord ограничил доступ)."
        await self.log_event(message.guild, "message_delete", "Сообщение удалено", f"Канал: {message.channel.mention}\nСодержимое: {discord.utils.escape_markdown(text)[:3000]}", target=user_label(message.author))

    async def on_raw_message_delete(self, payload: discord.RawMessageDeleteEvent) -> None:
        if payload.guild_id is None or payload.cached_message is not None:
            return
        guild = self.get_guild(payload.guild_id)
        if guild:
            channel = guild.get_channel(payload.channel_id)
            await self.log_event(guild, "message_delete", "Сообщение удалено (не было в кэше)", f"Канал: {getattr(channel, 'mention', f'ID {payload.channel_id}')}\nСодержимое недоступно: Discord не предоставил сообщение из кэша.", target=f"ID сообщения `{payload.message_id}`")

    async def on_message_edit(self, before: discord.Message, after: discord.Message) -> None:
        if not after.guild or after.author.bot or before.content == after.content:
            return
        a = before.content or "Содержимое исходной версии недоступно."
        b = after.content or "Содержимое новой версии недоступно."
        await self.log_event(after.guild, "message_edit", "Сообщение отредактировано", f"Канал: {after.channel.mention}\nДо: {discord.utils.escape_markdown(a)[:1200]}\nПосле: {discord.utils.escape_markdown(b)[:1200]}\n[Перейти к сообщению]({after.jump_url})", target=user_label(after.author))

    async def on_raw_message_edit(self, payload: discord.RawMessageUpdateEvent) -> None:
        if payload.guild_id is None or payload.cached_message is not None:
            return
        guild = self.get_guild(payload.guild_id)
        if guild:
            channel = guild.get_channel(payload.channel_id)
            await self.log_event(guild, "message_edit", "Сообщение отредактировано (не было в кэше)", f"Канал: {getattr(channel, 'mention', f'ID {payload.channel_id}')}\nСодержимое недоступно: сообщение отсутствовало в кэше Discord.", target=f"ID сообщения `{payload.message_id}`")

    async def on_member_join(self, member: discord.Member) -> None:
        await self.log_event(member.guild, "member_join", "Участник присоединился", f"Аккаунт создан: <t:{int(member.created_at.timestamp())}:R>\nУчастников: {member.guild.member_count}", target=user_label(member))
        if await self.store.get(member.guild.id, "welcome_enabled", False):
            ch = member.guild.get_channel(await self.store.get(member.guild.id, "welcome_channel", 0))
            if isinstance(ch, discord.TextChannel):
                data = await self.store.get(member.guild.id, "welcome_embed", {})
                try:
                    e = render_embed(data, member, member.guild)
                    await ch.send(embed=e, allowed_mentions=discord.AllowedMentions(users=True, roles=False, everyone=False))
                except (discord.HTTPException, ValueError) as exc:
                    log.warning("Приветствие не отправлено: %s", exc)

    async def on_member_update(self, before: discord.Member, after: discord.Member) -> None:
        old_timeout, new_timeout = before.timed_out_until, after.timed_out_until
        if old_timeout != new_timeout:
            actor, reason = await self.audit_actor(after.guild, discord.AuditLogAction.member_update, after.id)
            if not (actor and self.user and actor.id == self.user.id):
                event = "mute" if new_timeout and new_timeout > utcnow() else "unmute"
                title = "Участнику выдан тайм-аут" if event == "mute" else "Тайм-аут снят или истёк"
                await self.log_event(after.guild,event,title,f"Срок: <t:{int(new_timeout.timestamp())}:F>" if new_timeout else "Событие Discord.",target=user_label(after),moderator=user_label(actor) if actor else "Не удалось достоверно определить",reason=reason or "Причина не указана")
        muted = discord.utils.get(after.guild.roles,name="Muted")
        if muted and ((muted in before.roles) != (muted in after.roles)):
            actor, reason = await self.audit_actor(after.guild, discord.AuditLogAction.member_role_update, after.id)
            if not (actor and self.user and actor.id == self.user.id):
                adding = muted in after.roles
                await self.log_event(after.guild,"mute" if adding else "unmute","Роль постоянного мута изменена",f"Роль: {muted.mention}",target=user_label(after),moderator=user_label(actor) if actor else "Не удалось достоверно определить",reason=reason or "Причина не указана")

    async def on_member_remove(self, member: discord.Member) -> None:
        actor, reason = await self.audit_actor(member.guild, discord.AuditLogAction.kick, member.id)
        if actor and self.user and actor.id == self.user.id:
            return  # Команда уже создала подробный лог с исходным модератором.
        if actor:
            await self.log_event(member.guild, "kick", "Участник исключён", "Определено по журналу аудита Discord.", target=user_label(member), moderator=user_label(actor), reason=reason or "Причина не указана")
        else:
            await self.log_event(member.guild, "member_leave", "Участник покинул сервер", "Выход или кик; достоверно отличить без подходящей записи аудита невозможно.", target=user_label(member))

    async def on_member_ban(self, guild: discord.Guild, user: discord.User) -> None:
        actor, reason = await self.audit_actor(guild, discord.AuditLogAction.ban, user.id)
        if actor and self.user and actor.id == self.user.id:
            return  # Slash-команда уже записала действие с точным модератором.
        await self.log_event(guild, "ban", "Пользователь забанен", "Событие Discord; автор указывается только при совпадающей записи аудита.", target=user_label(user), moderator=user_label(actor) if actor else "Не удалось достоверно определить", reason=reason or "Причина не указана")

    async def on_member_unban(self, guild: discord.Guild, user: discord.User) -> None:
        actor, reason = await self.audit_actor(guild, discord.AuditLogAction.unban, user.id)
        await self.store.remove_job(guild.id, "ban", user.id)
        if actor and self.user and actor.id == self.user.id:
            return
        await self.log_event(guild, "unban", "Пользователь разбанен", "Событие Discord.", target=user_label(user), moderator=user_label(actor) if actor else "Не удалось достоверно определить", reason=reason or "Причина не указана")

    async def on_app_command_error(self, interaction: discord.Interaction, error: app_commands.AppCommandError) -> None:
        original = getattr(error, "original", error)
        if isinstance(original, (app_commands.CheckFailure, commands.MissingPermissions)):
            msg = "Недостаточно прав для этой команды."
        elif isinstance(original, app_commands.CommandOnCooldown):
            msg = "Команда временно ограничена. Попробуйте позже."
        elif isinstance(original, (discord.Forbidden, discord.NotFound)):
            msg = "Discord отказал в действии. Проверьте права бота и иерархию ролей."
        elif isinstance(original, (ValueError, app_commands.AppCommandError)):
            msg = str(original)[:1500] or "Некорректные параметры команды."
        else:
            log.exception("Ошибка slash-команды", exc_info=original)
            msg = "Внутренняя ошибка. Подробности сохранены в журнале процесса."
        await self.say(interaction, "Ошибка", msg, ephemeral=True, color=discord.Color.red())


bot = NightBot()


def render_embed(data: dict[str, Any], member: discord.Member | None = None, guild: discord.Guild | None = None) -> discord.Embed:
    def fmt(s: str | None) -> str | None:
        if s is None:
            return None
        return s.replace("{user}", member.mention if member else "{user}").replace("{username}", member.display_name if member else "{username}").replace("{server}", guild.name if guild else "{server}").replace("{member_count}", str(guild.member_count or 0) if guild else "{member_count}")
    color_value = data.get("color", "#5865F2")
    try:
        color = discord.Color(int(color_value.lstrip("#"), 16))
    except Exception:
        color = discord.Color.blurple()
    e = discord.Embed(title=fmt(data.get("title")), description=fmt(data.get("description")), color=color)
    for f in data.get("fields", [])[:25]:
        e.add_field(name=fmt(f.get("name")) or "—", value=fmt(f.get("value")) or "—", inline=bool(f.get("inline", False)))
    author = data.get("author", {})
    if author.get("name"):
        e.set_author(name=fmt(author["name"]), url=author.get("url") if valid_url(author.get("url")) else None, icon_url=author.get("icon") if valid_url(author.get("icon")) else None)
    footer = data.get("footer", {})
    if footer.get("text"):
        e.set_footer(text=fmt(footer["text"]), icon_url=footer.get("icon") if valid_url(footer.get("icon")) else None)
    for key, method in (("image", e.set_image), ("thumbnail", e.set_thumbnail)):
        if data.get(key) and valid_url(data[key]):
            method(url=data[key])
    if data.get("timestamp"):
        e.timestamp = utcnow()
    if len(e) > 6000:
        raise ValueError("Embed превышает общий лимит Discord в 6000 символов.")
    if not e.title and not e.description and not e.fields and not data.get("image") and not data.get("thumbnail"):
        raise ValueError("Добавьте хотя бы один элемент Embed.")
    return e


async def command_allowed(interaction: discord.Interaction, command: str) -> bool:
    if not interaction.guild or not isinstance(interaction.user, discord.Member):
        return False
    guild = interaction.guild
    if not await bot.store.get(guild.id, f"enabled:{command}", True):
        await bot.say(interaction, "Команда отключена", "Владелец сервера отключил эту команду.")
        return False
    allowed = await bot.store.get(guild.id, f"access:{command}", [])
    if allowed and not (interaction.user.guild_permissions.administrator or any(r.id in allowed for r in interaction.user.roles)):
        await bot.say(interaction, "Нет доступа", "Владелец сервера ограничил эту команду по ролям.")
        return False
    return True


def hierarchy_error(actor: discord.Member, target: discord.Member, guild: discord.Guild) -> str | None:
    if target.id == guild.owner_id:
        return "Нельзя применять это действие к владельцу сервера."
    if actor.id == target.id:
        return "Нельзя применять это действие к самому себе."
    if actor.id != guild.owner_id and target.top_role >= actor.top_role:
        return "Участник имеет равную или более высокую роль."
    if guild.me and target.top_role >= guild.me.top_role:
        return "Роль участника находится выше или на уровне роли бота."
    return None


def bot_can(guild: discord.Guild, permission: str) -> bool:
    me = guild.me
    return bool(me and getattr(me.guild_permissions, permission, False))


async def moderation_guard(interaction: discord.Interaction, command: str, permission: str, target: discord.Member | None = None) -> bool:
    if not await command_allowed(interaction, command):
        return False
    if not isinstance(interaction.user, discord.Member) or not interaction.user.guild_permissions.administrator and not getattr(interaction.user.guild_permissions, permission, False):
        await bot.say(interaction, "Недостаточно прав", f"Требуется право Discord: `{permission}`.")
        return False
    if not bot_can(interaction.guild, permission):
        await bot.say(interaction, "Нет прав у бота", f"Боту требуется право Discord: `{permission}`.")
        return False
    if target:
        problem = hierarchy_error(interaction.user, target, interaction.guild)
        if problem:
            await bot.say(interaction, "Действие запрещено", problem)
            return False
    return True


async def log_manual(interaction: discord.Interaction, event: str, title: str, target: discord.abc.User | discord.Member, reason: str) -> None:
    await bot.log_event(interaction.guild, event, title, "Действие выполнено командой NightBot.", target=user_label(target), moderator=user_label(interaction.user), reason=reason)


@bot.tree.command(name="ban", description="Забанить участника; срок необязателен")
@app_commands.rename(участник="target", причина="reason", срок="duration")
@app_commands.describe(участник="Кого забанить", причина="Причина бана", срок="Например 2d12h; пусто — постоянно")
async def ban_cmd(interaction: discord.Interaction, участник: discord.Member, причина: str = "Причина не указана", срок: str | None = None):
    if not await moderation_guard(interaction, "ban", "ban_members", участник): return
    expiry = None
    try:
        if срок:
            duration = parse_duration(срок)
            if duration > timedelta(days=365): raise ValueError("Временный бан не может быть длиннее 365 дней.")
            expiry = utcnow() + duration
        await interaction.guild.ban(участник, reason=f"{причина} | Модератор: {interaction.user} ({interaction.user.id})", delete_message_seconds=0)
        if expiry:
            await bot.store.add_job(interaction.guild.id, "ban", участник.id, None, expiry)
        await bot.say(interaction, "Бан выполнен", f"{user_label(участник)}\nПричина: {причина}" + (f"\nСрок: <t:{int(expiry.timestamp())}:R>" if expiry else "\nСрок: бессрочно"), color=discord.Color.red())
        await log_manual(interaction, "ban", "Бан участника", участник, причина)
    except (ValueError, discord.HTTPException, discord.Forbidden) as exc: raise app_commands.AppCommandError(str(exc))


@bot.tree.command(name="unban", description="Разбанить пользователя по ID")
@app_commands.rename(причина="reason")
@app_commands.describe(user_id="Числовой Discord ID", причина="Причина разбана")
async def unban_cmd(interaction: discord.Interaction, user_id: str, причина: str = "Причина не указана"):
    if not await moderation_guard(interaction, "unban", "ban_members"): return
    try:
        uid = int(user_id)
        user = await bot.fetch_user(uid)
        await interaction.guild.unban(discord.Object(id=uid), reason=f"{причина} | Модератор: {interaction.user} ({interaction.user.id})")
        await bot.store.remove_job(interaction.guild.id, "ban", uid)
        await bot.say(interaction, "Разбан выполнен", f"{user_label(user)}\nПричина: {причина}")
        await log_manual(interaction, "unban", "Разбан пользователя", user, причина)
    except (ValueError, discord.HTTPException, discord.Forbidden) as exc: raise app_commands.AppCommandError(str(exc))


@bot.tree.command(name="kick", description="Исключить участника с сервера")
@app_commands.rename(участник="target", причина="reason")
async def kick_cmd(interaction: discord.Interaction, участник: discord.Member, причина: str = "Причина не указана"):
    if not await moderation_guard(interaction, "kick", "kick_members", участник): return
    await участник.kick(reason=f"{причина} | Модератор: {interaction.user} ({interaction.user.id})")
    await bot.say(interaction, "Исключение выполнено", f"{user_label(участник)}\nПричина: {причина}")
    await log_manual(interaction, "kick", "Исключение участника", участник, причина)


@bot.tree.command(name="mute", description="Временный тайм-аут или мут ролью; без срока — постоянный")
@app_commands.rename(участник="target", причина="reason", срок="duration")
@app_commands.describe(участник="Кого заглушить", причина="Причина мута", срок="До 28 дней. Без срока — роль Muted")
async def mute_cmd(interaction: discord.Interaction, участник: discord.Member, причина: str = "Причина не указана", срок: str | None = None):
    if not await moderation_guard(interaction, "mute", "moderate_members", участник): return
    try:
        if срок:
            duration = parse_duration(срок)
            if duration > MAX_TIMEOUT: raise ValueError("Тайм-аут Discord ограничен 28 днями. Укажите меньший срок или используйте постоянный мут без срока.")
            await участник.timeout(duration, reason=f"{причина} | Модератор: {interaction.user} ({interaction.user.id})")
            await bot.store.add_job(interaction.guild.id, "mute_timeout", участник.id, None, utcnow() + duration)
            desc = f"{user_label(участник)}\nТайм-аут до <t:{int((utcnow()+duration).timestamp())}:F>\nПричина: {причина}"
        else:
            role = await ensure_muted_role(interaction.guild)
            if role >= interaction.guild.me.top_role: raise ValueError("Переместите роль Muted ниже роли бота.")
            await участник.add_roles(role, reason=f"{причина} | Модератор: {interaction.user} ({interaction.user.id})")
            desc = f"{user_label(участник)}\nПостоянный мут ролью {role.mention}.\nПричина: {причина}"
        await bot.say(interaction, "Мут применён", desc)
        await log_manual(interaction, "mute", "Мут участника", участник, причина)
    except (ValueError, discord.Forbidden, discord.HTTPException) as exc: raise app_commands.AppCommandError(str(exc))


async def ensure_muted_role(guild: discord.Guild) -> discord.Role:
    role = discord.utils.get(guild.roles, name="Muted")
    if role is None:
        if not bot_can(guild, "manage_roles"): raise ValueError("Для постоянного мута боту требуется Manage Roles.")
        role = await guild.create_role(name="Muted", reason="NightBot: роль постоянного мута")
    # Configure categories first so synchronized channels keep their category sync.
    channels = list(guild.categories) + [c for c in guild.channels if isinstance(c, (discord.TextChannel, discord.ForumChannel, discord.VoiceChannel, discord.StageChannel)) and (c.category is None or not c.permissions_synced)]
    for channel in channels:
        try:
            overwrite = channel.overwrites_for(role)
            overwrite.send_messages = False
            overwrite.send_messages_in_threads = False
            overwrite.add_reactions = False
            if isinstance(channel, (discord.VoiceChannel, discord.StageChannel)):
                overwrite.connect = False
                overwrite.speak = False
            await channel.set_permissions(role, overwrite=overwrite, reason="NightBot: настройка роли Muted")
        except (discord.Forbidden, discord.HTTPException):
            log.warning("Не удалось настроить Muted в канале %s", channel.id)
    return role


@bot.tree.command(name="unmute", description="Снять тайм-аут или роль постоянного мута")
@app_commands.rename(участник="target", причина="reason")
async def unmute_cmd(interaction: discord.Interaction, участник: discord.Member, причина: str = "Причина не указана"):
    if not await moderation_guard(interaction, "unmute", "moderate_members", участник): return
    if участник.is_timed_out():
        await участник.timeout(None, reason=f"{причина} | Модератор: {interaction.user} ({interaction.user.id})")
    role = discord.utils.get(interaction.guild.roles, name="Muted")
    if role and role in участник.roles:
        if not bot_can(interaction.guild, "manage_roles"):
            await bot.say(interaction, "Нет прав у бота", "Для снятия роли Muted требуется Manage Roles.")
            return
        await участник.remove_roles(role, reason=f"{причина} | Модератор: {interaction.user} ({interaction.user.id})")
    await bot.store.remove_job(interaction.guild.id, "mute_timeout", участник.id)
    await bot.say(interaction, "Мут снят", f"{user_label(участник)}\nПричина: {причина}")
    await log_manual(interaction, "unmute", "Снятие мута", участник, причина)


@bot.tree.command(name="warn", description="Выдать предупреждение участнику")
@app_commands.rename(участник="target", причина="reason")
async def warn_cmd(interaction: discord.Interaction, участник: discord.Member, причина: str):
    if not await moderation_guard(interaction, "warn", "moderate_members", участник): return
    db = bot.store.db; assert db
    cur = await db.execute("INSERT INTO warnings(guild_id,user_id,moderator_id,reason,created_at) VALUES(?,?,?,?,?)", (interaction.guild.id, участник.id, interaction.user.id, причина, stamp()))
    await db.commit(); warning_id = cur.lastrowid
    await bot.say(interaction, "Предупреждение выдано", f"ID предупреждения: `{warning_id}`\nУчастник: {user_label(участник)}\nПричина: {причина}")
    await log_manual(interaction, "warn", f"Выдано предупреждение #{warning_id}", участник, причина)


@bot.tree.command(name="unwarn", description="Снять предупреждение по ID")
@app_commands.rename(причина="reason")
async def unwarn_cmd(interaction: discord.Interaction, warning_id: int, причина: str = "Причина не указана"):
    if not await moderation_guard(interaction, "unwarn", "moderate_members"): return
    db = bot.store.db; assert db
    cur = await db.execute("SELECT user_id,reason FROM warnings WHERE id=? AND guild_id=?", (warning_id, interaction.guild.id)); row = await cur.fetchone()
    if not row: raise app_commands.AppCommandError("Предупреждение с таким ID не найдено на этом сервере.")
    await db.execute("DELETE FROM warnings WHERE id=?", (warning_id,)); await db.commit()
    target = await bot.fetch_user(row["user_id"])
    await bot.say(interaction, "Предупреждение снято", f"ID: `{warning_id}` • {user_label(target)}\nПричина снятия: {причина}")
    await log_manual(interaction, "unwarn", f"Снято предупреждение #{warning_id}", target, причина)


@bot.tree.command(name="warnings", description="Посмотреть предупреждения участника")
@app_commands.rename(участник="target")
async def warnings_cmd(interaction: discord.Interaction, участник: discord.Member):
    if not await moderation_guard(interaction, "warnings", "moderate_members"): return
    db = bot.store.db; assert db
    cur = await db.execute("SELECT id,moderator_id,reason,created_at FROM warnings WHERE guild_id=? AND user_id=? ORDER BY id DESC LIMIT 20", (interaction.guild.id, участник.id)); rows = await cur.fetchall()
    e = embed("Предупреждения", f"Для {user_label(участник)}" if rows else f"У {user_label(участник)} нет предупреждений.")
    for r in rows:
        e.add_field(name=f"#{r['id']} • {r['created_at'][:10]}", value=f"Причина: {r['reason'][:700]}\nМодератор ID: `{r['moderator_id']}`", inline=False)
    await interaction.response.send_message(embed=e, ephemeral=True)


@bot.tree.command(name="temprole", description="Выдать роль на срок с автоматическим снятием")
@app_commands.rename(участник="target", роль="role", срок="duration", причина="reason")
@app_commands.describe(участник="Кому выдать роль", роль="Выдаваемая роль", срок="Например 12h или 7d", причина="Причина выдачи")
async def temprole_cmd(interaction: discord.Interaction, участник: discord.Member, роль: discord.Role, срок: str, причина: str = "Причина не указана"):
    if not await moderation_guard(interaction, "temprole", "manage_roles", участник): return
    try:
        duration = parse_duration(срок)
        if duration > timedelta(days=365): raise ValueError("Максимальный срок временной роли — 365 дней.")
        if роль.is_default() or роль.managed or роль >= interaction.guild.me.top_role or (interaction.user.id != interaction.guild.owner_id and роль >= interaction.user.top_role):
            raise ValueError("Роль нельзя выдать: проверьте, что она ниже ролей модератора и бота, и не является управляемой.")
        await участник.add_roles(роль, reason=f"{причина} | Модератор: {interaction.user} ({interaction.user.id})")
        exp = utcnow() + duration
        await bot.store.add_job(interaction.guild.id, "temprole", участник.id, роль.id, exp)
        await bot.say(interaction, "Временная роль выдана", f"{роль.mention} для {user_label(участник)} до <t:{int(exp.timestamp())}:F>.\nПричина: {причина}")
        await log_manual(interaction, "temprole", "Выдана временная роль", участник, f"{роль.name}; до {stamp(exp)}; {причина}")
    except (ValueError, discord.Forbidden, discord.HTTPException) as exc: raise app_commands.AppCommandError(str(exc))


# Embed builder: ephemeral interaction panel, modal inputs and a channel selector.
class EmbedModal(discord.ui.Modal, title="Основные данные Embed"):
    title_input = discord.ui.TextInput(label="Заголовок", required=False, max_length=256)
    description_input = discord.ui.TextInput(label="Описание", style=discord.TextStyle.paragraph, required=False, max_length=4000)
    color_input = discord.ui.TextInput(label="Цвет HEX (например #5865F2)", required=False, max_length=7, default="#5865F2")
    def __init__(self, view: "EmbedBuilder"):
        super().__init__(); self.view_ref = view
        self.title_input.default = view.data.get("title", "")
        self.description_input.default = view.data.get("description", "")
        self.color_input.default = view.data.get("color", "#5865F2")
    async def on_submit(self, interaction: discord.Interaction):
        if not await self.view_ref.allowed(interaction): return
        color = self.color_input.value.strip() or "#5865F2"
        if not re.fullmatch(r"#?[0-9a-fA-F]{6}", color):
            await bot.say(interaction, "Некорректный цвет", "Введите HEX-цвет из шести цифр, например #5865F2."); return
        self.view_ref.data.update(title=self.title_input.value or None, description=self.description_input.value or None, color=color if color.startswith("#") else "#"+color)
        await self.view_ref.refresh(interaction, "Основные параметры обновлены.")

class ExtraModal(discord.ui.Modal, title="Автор, футер и изображения"):
    author = discord.ui.TextInput(label="Автор (необязательно)", required=False, max_length=256)
    author_url = discord.ui.TextInput(label="Ссылка автора (https://)", required=False, max_length=300)
    author_icon = discord.ui.TextInput(label="URL иконки автора", required=False, max_length=300)
    footer = discord.ui.TextInput(label="Текст футера", required=False, max_length=2048)
    footer_icon = discord.ui.TextInput(label="URL иконки футера", required=False, max_length=300)
    def __init__(self, view: "EmbedBuilder"):
        super().__init__(); self.view_ref=view; a=view.data.get("author",{}); f=view.data.get("footer",{})
        self.author.default=a.get("name",""); self.author_url.default=a.get("url",""); self.author_icon.default=a.get("icon",""); self.footer.default=f.get("text",""); self.footer_icon.default=f.get("icon","")
    async def on_submit(self, interaction: discord.Interaction):
        if not await self.view_ref.allowed(interaction): return
        for val in (self.author_url.value, self.author_icon.value, self.footer_icon.value):
            if val and not valid_url(val):
                await bot.say(interaction, "Некорректная ссылка", "Разрешены только полные ссылки http:// или https://."); return
        self.view_ref.data["author"]={"name":self.author.value,"url":self.author_url.value,"icon":self.author_icon.value}
        self.view_ref.data["footer"]={"text":self.footer.value,"icon":self.footer_icon.value}
        await self.view_ref.refresh(interaction, "Автор и футер обновлены.")

class MediaModal(discord.ui.Modal, title="Изображения Embed"):
    image = discord.ui.TextInput(label="URL большого изображения", required=False, max_length=300)
    thumbnail = discord.ui.TextInput(label="URL миниатюры", required=False, max_length=300)
    def __init__(self, view: "EmbedBuilder"):
        super().__init__(); self.view_ref=view; self.image.default=view.data.get("image",""); self.thumbnail.default=view.data.get("thumbnail","")
    async def on_submit(self, interaction: discord.Interaction):
        if not await self.view_ref.allowed(interaction): return
        if any(v and not valid_url(v) for v in (self.image.value,self.thumbnail.value)):
            await bot.say(interaction,"Некорректная ссылка","Изображения должны использовать URL http:// или https://."); return
        self.view_ref.data["image"]=self.image.value; self.view_ref.data["thumbnail"]=self.thumbnail.value
        await self.view_ref.refresh(interaction,"Изображения обновлены.")

class FieldModal(discord.ui.Modal, title="Добавить поле"):
    name_input=discord.ui.TextInput(label="Название",max_length=256)
    value_input=discord.ui.TextInput(label="Значение",style=discord.TextStyle.paragraph,max_length=1024)
    inline_input=discord.ui.TextInput(label="В строку? yes/no",required=False,max_length=3,default="no")
    def __init__(self,view:"EmbedBuilder"):
        super().__init__();self.view_ref=view
    async def on_submit(self,interaction:discord.Interaction):
        if not await self.view_ref.allowed(interaction):return
        fields=self.view_ref.data.setdefault("fields",[])
        if len(fields)>=25: await bot.say(interaction,"Лимит полей","Discord допускает не более 25 полей.");return
        fields.append({"name":self.name_input.value,"value":self.value_input.value,"inline":self.inline_input.value.lower() in ("yes","y","да")})
        try: render_embed(self.view_ref.data)
        except ValueError as exc: fields.pop(); await bot.say(interaction,"Лимит Embed",str(exc));return
        await self.view_ref.refresh(interaction,"Поле добавлено.")

class EmbedBuilder(discord.ui.View):
    def __init__(self, owner_id:int, publish:bool=True):
        super().__init__(timeout=600); self.owner_id=owner_id;self.publish=publish;self.data={"color":"#5865F2","fields":[]};self.channel_id=None;self.timestamp=False
        self.data["timestamp"]=False
    async def allowed(self,interaction:discord.Interaction)->bool:
        if interaction.user.id!=self.owner_id:return False
        if not isinstance(interaction.user,discord.Member) or not (interaction.user.guild_permissions.manage_messages or interaction.user.guild_permissions.administrator):
            await bot.say(interaction,"Нет доступа","Требуется право Manage Messages.");return False
        return True
    async def refresh(self,interaction:discord.Interaction,note:str=""):
        if not await self.allowed(interaction):return
        try:e=render_embed(self.data)
        except ValueError as exc: await bot.say(interaction,"Предпросмотр",str(exc));return
        await interaction.response.edit_message(content=note or "Предпросмотр Embed:",embed=e,view=self)
    @discord.ui.button(label="Текст и цвет",style=discord.ButtonStyle.primary,row=0)
    async def basic(self,interaction:discord.Interaction,button:discord.ui.Button):
        if await self.allowed(interaction):await interaction.response.send_modal(EmbedModal(self))
    @discord.ui.button(label="Автор и футер",style=discord.ButtonStyle.secondary,row=0)
    async def extras(self,interaction:discord.Interaction,button:discord.ui.Button):
        if await self.allowed(interaction):await interaction.response.send_modal(ExtraModal(self))
    @discord.ui.button(label="Изображения",style=discord.ButtonStyle.secondary,row=0)
    async def media(self,interaction:discord.Interaction,button:discord.ui.Button):
        if await self.allowed(interaction):await interaction.response.send_modal(MediaModal(self))
    @discord.ui.button(label="Добавить поле",style=discord.ButtonStyle.secondary,row=1)
    async def add_field(self,interaction:discord.Interaction,button:discord.ui.Button):
        if await self.allowed(interaction):await interaction.response.send_modal(FieldModal(self))
    @discord.ui.button(label="Убрать последнее поле",style=discord.ButtonStyle.secondary,row=1)
    async def remove_field(self,interaction:discord.Interaction,button:discord.ui.Button):
        if not await self.allowed(interaction):return
        fields=self.data.setdefault("fields",[])
        removed=bool(fields)
        if removed:fields.pop()
        await self.refresh(interaction,"Последнее поле удалено." if removed else "Полей для удаления нет.")
    @discord.ui.button(label="Предпросмотр",style=discord.ButtonStyle.primary,row=1)
    async def preview(self,interaction:discord.Interaction,button:discord.ui.Button):
        if await self.allowed(interaction): await self.refresh(interaction,"Предпросмотр Embed:")
    @discord.ui.button(label="Сброс",style=discord.ButtonStyle.danger,row=1)
    async def reset(self,interaction:discord.Interaction,button:discord.ui.Button):
        if not await self.allowed(interaction):return
        self.data={"color":"#5865F2","fields":[],"timestamp":False}
        await self.refresh(interaction,"Embed сброшен.")
    @discord.ui.select(cls=discord.ui.ChannelSelect,channel_types=[discord.ChannelType.text],placeholder="Канал для публикации",row=2)
    async def select_channel(self,interaction:discord.Interaction,select:discord.ui.ChannelSelect):
        if not await self.allowed(interaction):return
        self.channel_id=select.values[0].id
        await interaction.response.send_message(embed=embed("Канал выбран",f"Публикация: {select.values[0].mention}"),ephemeral=True)
    @discord.ui.button(label="Временная метка: выкл.",style=discord.ButtonStyle.secondary,row=3)
    async def timestamp_button(self,interaction:discord.Interaction,button:discord.ui.Button):
        if not await self.allowed(interaction):return
        self.data["timestamp"]=not self.data.get("timestamp",False);button.label="Временная метка: вкл." if self.data["timestamp"] else "Временная метка: выкл."
        await self.refresh(interaction)
    @discord.ui.button(label="Отправить",style=discord.ButtonStyle.success,row=3)
    async def send_embed(self,interaction:discord.Interaction,button:discord.ui.Button):
        if not await self.allowed(interaction):return
        if not self.publish:return await bot.say(interaction,"Недоступно","Этот редактор используется как шаблон приветствия. Сохраните настройки в меню.")
        channel=interaction.guild.get_channel(self.channel_id) if self.channel_id else None
        if not isinstance(channel,discord.TextChannel):await bot.say(interaction,"Выберите канал","Перед публикацией выберите текстовый канал.");return
        if not channel.permissions_for(interaction.guild.me).send_messages or not channel.permissions_for(interaction.guild.me).embed_links:
            await bot.say(interaction,"Нет прав в канале","Боту нужны Send Messages и Embed Links.");return
        try:e=render_embed(self.data)
        except ValueError as exc:await bot.say(interaction,"Некорректный Embed",str(exc));return
        await channel.send(embed=e,allowed_mentions=discord.AllowedMentions.none())
        await bot.say(interaction,"Опубликовано",f"Embed отправлен в {channel.mention}.")
        await bot.log_event(interaction.guild,"settings","Опубликован Embed",f"Автор: {user_label(interaction.user)}; канал: {channel.mention}",target=user_label(interaction.user))


@bot.tree.command(name="embed",description="Открыть интерактивный конструктор Embed")
async def embed_cmd(interaction:discord.Interaction):
    if not await command_allowed(interaction,"embed"):return
    if not isinstance(interaction.user,discord.Member) or not (interaction.user.guild_permissions.manage_messages or interaction.user.guild_permissions.administrator):
        await bot.say(interaction,"Нет доступа","Для публикации Embed требуется Manage Messages.");return
    await interaction.response.send_message(embed=embed("Конструктор Embed","Настройте содержимое, выберите канал, проверьте предпросмотр и отправьте готовый Embed."),view=EmbedBuilder(interaction.user.id),ephemeral=True)


# Owner dashboard: every component callback rechecks guild ownership.
class OwnerModal(discord.ui.Modal,title="Настройка приветствия"):
    title_input=discord.ui.TextInput(label="Заголовок",required=False,max_length=256,default="Добро пожаловать, {username}!")
    description=discord.ui.TextInput(label="Описание",style=discord.TextStyle.paragraph,required=False,max_length=4000,default="Рады видеть тебя на сервере {server}! Сейчас нас {member_count}.")
    color=discord.ui.TextInput(label="Цвет HEX",required=False,max_length=7,default="#5865F2")
    def __init__(self,view:"OwnerPanel"):
        super().__init__();self.panel=view
    async def on_submit(self,interaction:discord.Interaction):
        if not await self.panel.guard(interaction):return
        col=self.color.value if self.color.value.startswith("#") else "#"+self.color.value
        if not re.fullmatch(r"#[0-9a-fA-F]{6}",col):await bot.say(interaction,"Цвет неверен","Введите HEX вида #5865F2.");return
        data={"title":self.title_input.value,"description":self.description.value,"color":col,"timestamp":False,"fields":[]}
        await bot.store.set(interaction.guild.id,"welcome_embed",data)
        await bot.log_event(interaction.guild,"settings","Изменён шаблон приветствия",f"Изменил {user_label(interaction.user)}",target=user_label(interaction.user))
        await self.panel.show(interaction,"Шаблон приветствия сохранён.")

class OwnerPanel(discord.ui.View):
    def __init__(self,owner_id:int):super().__init__(timeout=600);self.owner_id=owner_id
    async def guard(self,interaction:discord.Interaction)->bool:
        if not interaction.guild or interaction.user.id!=interaction.guild.owner_id or interaction.user.id!=self.owner_id:
            await bot.say(interaction,"Доступ запрещён","Панель доступна только владельцу этого сервера.");return False
        return True
    async def show(self,interaction:discord.Interaction,note:str=""):
        if not await self.guard(interaction):return
        g=interaction.guild
        cfg={k:await bot.store.get(g.id,k) for k in ("log_channel","log_events","welcome_enabled","welcome_channel")}
        description=(note+"\n\n" if note else "")+f"**Настройки сервера**\nКанал логов: <#{cfg['log_channel']}>\nСобытия логов: {len(cfg['log_events'] or [])}/{len(EVENTS)}\nПриветствия: {'включены' if cfg['welcome_enabled'] else 'отключены'}\nКанал приветствий: <#{cfg['welcome_channel']}>\n\nВыберите действие ниже."
        try:
            if interaction.response.is_done(): await interaction.edit_original_response(embed=embed("Панель владельца",description),view=self)
            else: await interaction.response.edit_message(embed=embed("Панель владельца",description),view=self)
        except discord.HTTPException: await bot.say(interaction,"Панель владельца",description)
    @discord.ui.select(placeholder="Включение и настройки команд",min_values=1,max_values=1,row=0,options=[discord.SelectOption(label="Вкл/выкл команду",value="toggle"),discord.SelectOption(label="Настроить доступ по ролям",value="access"),discord.SelectOption(label="Показать настройки",value="settings")])
    async def commands_select(self,interaction:discord.Interaction,select:discord.ui.Select):
        if not await self.guard(interaction):return
        mode=select.values[0]
        if mode=="settings": await self.show(interaction);return
        if mode=="toggle":
            options=[discord.SelectOption(label=x,value=x) for x in sorted(MOD_COMMANDS|{"embed","welcome"})]
            await interaction.response.send_message(embed=embed("Выбор функции","Выберите slash-команду /welcome для функции приветствий."),view=ToggleView(self.owner_id,options),ephemeral=True);return
        await interaction.response.send_message(embed=embed("Доступ команд","Выберите команду, затем роли, которым разрешён вызов. Пустой список ролей означает доступ без ролевого ограничения; системные права всё равно обязательны."),view=AccessView(self.owner_id),ephemeral=True)
    @discord.ui.select(placeholder="Журналы: выбрать события",min_values=1,max_values=len(EVENTS),row=1,options=[discord.SelectOption(label=v,value=k,default=True) for k,v in EVENTS.items()])
    async def events_select(self,interaction:discord.Interaction,select:discord.ui.Select):
        if not await self.guard(interaction):return
        await bot.store.set(interaction.guild.id,"log_events",select.values)
        await bot.log_event(interaction.guild,"settings","Изменены типы событий логов",f"Автор: {user_label(interaction.user)}")
        await self.show(interaction,"Фильтр логов сохранён.")
    @discord.ui.select(cls=discord.ui.ChannelSelect,channel_types=[discord.ChannelType.text],placeholder="Канал логов (создаст webhook)",row=2)
    async def logs_channel(self,interaction:discord.Interaction,select:discord.ui.ChannelSelect):
        if not await self.guard(interaction):return
        channel=select.values[0]
        if not channel.permissions_for(interaction.guild.me).manage_webhooks:
            await bot.say(interaction,"Не хватает прав","В канале логов боту необходимо Manage Webhooks, View Channel и Send Messages.");return
        await bot.store.set(interaction.guild.id,"log_channel",channel.id);await bot.store.delete(interaction.guild.id,"log_webhook")
        await bot.log_event(interaction.guild,"settings","Изменён канал логов",f"Канал: {channel.mention}; автор: {user_label(interaction.user)}")
        await self.show(interaction,"Канал логов сохранён; webhook создаётся при следующей записи.")
    @discord.ui.select(cls=discord.ui.ChannelSelect,channel_types=[discord.ChannelType.text],placeholder="Канал приветствий",row=3)
    async def welcome_channel(self,interaction:discord.Interaction,select:discord.ui.ChannelSelect):
        if not await self.guard(interaction):return
        await bot.store.set(interaction.guild.id,"welcome_channel",select.values[0].id)
        await bot.log_event(interaction.guild,"settings","Изменён канал приветствий",f"Канал: {select.values[0].mention}",target=user_label(interaction.user))
        await self.show(interaction,"Канал приветствий сохранён.")
    @discord.ui.button(label="Приветствия: переключить",style=discord.ButtonStyle.primary,row=4)
    async def welcome_toggle(self,interaction:discord.Interaction,button:discord.ui.Button):
        if not await self.guard(interaction):return
        val=not await bot.store.get(interaction.guild.id,"welcome_enabled",False);await bot.store.set(interaction.guild.id,"welcome_enabled",val)
        await bot.log_event(interaction.guild,"settings","Изменён статус приветствий",f"Включены: {val}; автор: {user_label(interaction.user)}")
        await self.show(interaction,"Приветствия включены." if val else "Приветствия отключены.")
    @discord.ui.button(label="Шаблон приветствия",style=discord.ButtonStyle.secondary,row=4)
    async def welcome_template(self,interaction:discord.Interaction,button:discord.ui.Button):
        if await self.guard(interaction):await interaction.response.send_modal(OwnerModal(self))
    @discord.ui.button(label="Тест приветствия",style=discord.ButtonStyle.secondary,row=4)
    async def welcome_test(self,interaction:discord.Interaction,button:discord.ui.Button):
        if not await self.guard(interaction):return
        cid=await bot.store.get(interaction.guild.id,"welcome_channel")
        ch=interaction.guild.get_channel(cid) if cid else None
        if not isinstance(ch,discord.TextChannel):await bot.say(interaction,"Канал не задан","Выберите канал приветствий.");return
        try:
            e=render_embed(await bot.store.get(interaction.guild.id,"welcome_embed",{"title":"Добро пожаловать, {username}!","description":"Рады видеть тебя на сервере {server}!","color":"#5865F2"}),interaction.user,interaction.guild)
            await ch.send(embed=e,allowed_mentions=discord.AllowedMentions(users=True,roles=False,everyone=False));await bot.say(interaction,"Тест отправлен",f"Приветствие отправлено в {ch.mention}.")
        except (ValueError,discord.HTTPException) as exc:await bot.say(interaction,"Ошибка теста",str(exc))
    @discord.ui.button(label="Настройка модерации",style=discord.ButtonStyle.secondary,row=4)
    async def moderation_settings(self,interaction:discord.Interaction,button:discord.ui.Button):
        if await self.guard(interaction):await interaction.response.send_message(embed=embed("Модерация","Предупреждения доступны через /warnings и /unwarn. Ограничение ролей модераторов задаётся через доступ по ролям в меню.\n\nПримечание: Discord permissions и иерархия всегда проверяются отдельно и не могут быть обойдены настройками."),ephemeral=True)
    @discord.ui.button(label="Сброс настроек",style=discord.ButtonStyle.danger,row=4)
    async def reset_settings(self,interaction:discord.Interaction,button:discord.ui.Button):
        if await self.guard(interaction):await interaction.response.send_message(embed=embed("Подтверждение сброса","Сбросить настройки этого сервера? Данные предупреждений и активные временные задачи сохранятся."),view=ResetConfirm(self.owner_id),ephemeral=True)

class ToggleView(discord.ui.View):
    def __init__(self,owner_id:int,options:list[discord.SelectOption]):
        super().__init__(timeout=300);self.owner_id=owner_id;self.options=options
        self.select.options=options
    @discord.ui.select(placeholder="Выберите команду",min_values=1,max_values=1)
    async def select(self,interaction:discord.Interaction,select:discord.ui.Select):
        if interaction.user.id!=interaction.guild.owner_id or interaction.user.id!=self.owner_id:return
        name=select.values[0];key=f"enabled:{name}";enabled=not await bot.store.get(interaction.guild.id,key,True);await bot.store.set(interaction.guild.id,key,enabled)
        await bot.log_event(interaction.guild,"settings","Изменён статус команды",f"Команда: {name}; включена: {enabled}; автор: {user_label(interaction.user)}")
        await bot.say(interaction,"Настройка сохранена",f"Команда `{name}` теперь {'включена' if enabled else 'отключена'}. ")

class AccessView(discord.ui.View):
    def __init__(self,owner_id:int):super().__init__(timeout=300);self.owner_id=owner_id;self.command=None
    async def owner(self,interaction):
        if interaction.guild and interaction.user.id==interaction.guild.owner_id==self.owner_id:return True
        await bot.say(interaction,"Доступ запрещён","Только владелец сервера может менять настройки.");return False
    @discord.ui.select(placeholder="Команда для настройки",min_values=1,max_values=1,options=[discord.SelectOption(label=x,value=x) for x in sorted(MOD_COMMANDS|{"embed"})])
    async def command_select(self,interaction:discord.Interaction,select:discord.ui.Select):
        if not await self.owner(interaction):return
        self.command=select.values[0]
        await interaction.response.send_message(embed=embed("Роли доступа",f"Теперь выберите роли для `{self.command}`. Список ролей ограничивает вызов сверх обязательных Discord-разрешений."),view=RoleAccessView(self.owner_id,self.command),ephemeral=True)

class RoleAccessView(discord.ui.View):
    def __init__(self,owner_id:int,command:str):super().__init__(timeout=300);self.owner_id=owner_id;self.command=command
    @discord.ui.select(cls=discord.ui.RoleSelect,placeholder="Разрешённые роли",min_values=0,max_values=25)
    async def roles(self,interaction:discord.Interaction,select:discord.ui.RoleSelect):
        if not interaction.guild or interaction.user.id!=interaction.guild.owner_id or interaction.user.id!=self.owner_id:return
        role_ids=[r.id for r in select.values]
        await bot.store.set(interaction.guild.id,f"access:{self.command}",role_ids)
        await bot.log_event(interaction.guild,"settings","Изменён доступ команды по ролям",f"Команда: {self.command}; роли: {role_ids}; автор: {user_label(interaction.user)}")
        await bot.say(interaction,"Доступ сохранён",f"Команда `{self.command}`: {'рольное ограничение снято' if not role_ids else f'доступ для {len(role_ids)} ролей'}.")

class ResetConfirm(discord.ui.View):
    def __init__(self,owner_id:int):
        super().__init__(timeout=60);self.owner_id=owner_id;self.section="all"
    @discord.ui.select(placeholder="Выберите раздел для сброса",min_values=1,max_values=1,options=[
        discord.SelectOption(label="Все настройки",value="all"),
        discord.SelectOption(label="Логи",value="logs"),
        discord.SelectOption(label="Приветствия",value="welcome"),
        discord.SelectOption(label="Доступ команд и ролей",value="access"),
    ])
    async def choose(self,interaction:discord.Interaction,select:discord.ui.Select):
        if not interaction.guild or interaction.user.id!=interaction.guild.owner_id or interaction.user.id!=self.owner_id:return
        self.section=select.values[0]
        await bot.say(interaction,"Сброс выбран",f"Будет сброшен раздел `{self.section}`. Нажмите кнопку подтверждения для продолжения.")
    @discord.ui.button(label="Подтвердить сброс",style=discord.ButtonStyle.danger)
    async def confirm(self,interaction:discord.Interaction,button:discord.ui.Button):
        if not interaction.guild or interaction.user.id!=interaction.guild.owner_id or interaction.user.id!=self.owner_id:return
        g=interaction.guild
        if self.section=="all":await bot.store.reset(g.id)
        elif self.section=="logs":
            for key in ("log_channel","log_events","log_webhook"):await bot.store.delete(g.id,key)
        elif self.section=="welcome":
            for key in ("welcome_enabled","welcome_channel","welcome_embed"):await bot.store.delete(g.id,key)
        else:
            assert bot.store.db
            await bot.store.reset(g.id,"access:")
            await bot.store.delete(g.id,"target_role_matrix")
            await bot.store.delete(g.id,"enabled:")
        await bot.log_event(g,"settings","Сброшены настройки",f"Раздел: {self.section}; автор: {user_label(interaction.user)}")
        await bot.say(interaction,"Сброс выполнен",f"Настройки раздела `{self.section}` сброшены. Предупреждения и уже запланированные временные задачи сохранены.")
    @discord.ui.button(label="Отмена",style=discord.ButtonStyle.secondary)
    async def cancel(self,interaction:discord.Interaction,button:discord.ui.Button):
        if not interaction.guild or interaction.user.id!=interaction.guild.owner_id or interaction.user.id!=self.owner_id:return
        await bot.say(interaction,"Сброс отменён","Настройки не изменены.")

@bot.tree.command(name="menu",description="Панель управления сервером (только владелец)")
async def menu_cmd(interaction:discord.Interaction):
    if not interaction.guild or interaction.user.id!=interaction.guild.owner_id:
        await bot.say(interaction,"Доступ запрещён","Команда доступна только владельцу Discord-сервера.");return
    await interaction.response.send_message(embed=embed("Панель владельца","Настройки сервера доступны только вам. Для каждого действия система повторно проверяет владельца."),view=OwnerPanel(interaction.user.id),ephemeral=True)


@bot.tree.command(name="setlogs",description="Быстро настроить канал webhook-журналов")
@app_commands.rename(канал="channel")
@app_commands.default_permissions(administrator=True)
async def setlogs_cmd(interaction:discord.Interaction,канал:discord.TextChannel):
    if not await command_allowed(interaction,"setlogs"):return
    if not isinstance(interaction.user,discord.Member) or not interaction.user.guild_permissions.administrator:
        await bot.say(interaction,"Нет доступа","Нужны права администратора.");return
    perms=канал.permissions_for(interaction.guild.me)
    if not perms.view_channel or not perms.send_messages or not perms.manage_webhooks:
        await bot.say(interaction,"Нет прав в канале","Требуются View Channel, Send Messages и Manage Webhooks.");return
    await bot.store.set(interaction.guild.id,"log_channel",канал.id);await bot.store.delete(interaction.guild.id,"log_webhook")
    await bot.log_event(interaction.guild,"settings","Настроен канал логов",f"Канал: {канал.mention}; автор: {user_label(interaction.user)}")
    await bot.say(interaction,"Канал логов настроен",f"Webhook будет создан при первом событии в {канал.mention}.")


@bot.tree.command(name="welcome",description="Настроить шаблон приветствия быстрым способом")
@app_commands.rename(включить="enabled",канал="channel")
@app_commands.default_permissions(administrator=True)
async def welcome_cmd(interaction:discord.Interaction,включить:bool,канал:discord.TextChannel):
    if not await command_allowed(interaction,"welcome"):return
    if not isinstance(interaction.user,discord.Member) or not interaction.user.guild_permissions.administrator:
        await bot.say(interaction,"Нет доступа","Нужны права администратора.");return
    await bot.store.set(interaction.guild.id,"welcome_enabled",включить);await bot.store.set(interaction.guild.id,"welcome_channel",канал.id)
    if await bot.store.get(interaction.guild.id,"welcome_embed") is None:
        await bot.store.set(interaction.guild.id,"welcome_embed",{"title":"Добро пожаловать, {username}!","description":"Рады видеть тебя на сервере {server}! Сейчас нас {member_count}.","color":"#5865F2","fields":[],"timestamp":False})
    await bot.log_event(interaction.guild,"settings","Настроено приветствие",f"Включено: {включить}; канал: {канал.mention}; автор: {user_label(interaction.user)}")
    await bot.say(interaction,"Настройка сохранена",f"Приветствия {'включены' if включить else 'отключены'}, канал: {канал.mention}. Переменные: {{user}}, {{username}}, {{server}}, {{member_count}}.")


@bot.tree.command(name="setroleaccess",description="Задать роли, которые могут модерировать выбранные роли участников")
@app_commands.rename(роль_модератора="moderator_role",роль_цели="target_role",разрешить="allow")
@app_commands.default_permissions(administrator=True)
async def setroleaccess_cmd(interaction:discord.Interaction,роль_модератора:discord.Role,роль_цели:discord.Role,разрешить:bool):
    if not interaction.guild or interaction.user.id != interaction.guild.owner_id:
        await bot.say(interaction,"Нет доступа","Матрицу ролей может изменять только владелец сервера.");return
    if not await command_allowed(interaction,"setroleaccess"):return
    matrix=await bot.store.get(interaction.guild.id,"target_role_matrix",{})
    key=str(роль_модератора.id);targets=set(matrix.get(key,[]))
    if разрешить:targets.add(роль_цели.id)
    else:targets.discard(роль_цели.id)
    matrix[key]=list(targets);await bot.store.set(interaction.guild.id,"target_role_matrix",matrix)
    await bot.log_event(interaction.guild,"settings","Изменена матрица ролей модерации",f"{роль_модератора.name} → {роль_цели.name}: {разрешить}; автор: {user_label(interaction.user)}")
    await bot.say(interaction,"Матрица сохранена",f"Настройка {роль_модератора.mention} → {роль_цели.mention}: {'разрешено' if разрешить else 'запрещено'}. Ограничение действует дополнительно к системным правам.")


# Enforce optional target-role matrix in each moderation call (fail closed only when matrix is configured).
_original_moderation_guard = moderation_guard
async def moderation_guard(interaction:discord.Interaction,command:str,permission:str,target:discord.Member|None=None)->bool:
    ok=await _original_moderation_guard(interaction,command,permission,target)
    if not ok or not target:return ok
    matrix=await bot.store.get(interaction.guild.id,"target_role_matrix",{})
    if matrix and interaction.user.id!=interaction.guild.owner_id:
        actor_roles={str(r.id) for r in interaction.user.roles}; target_roles={r.id for r in target.roles}
        allowed_targets=set()
        for role_id, ids in matrix.items():
            if role_id in actor_roles:allowed_targets.update(ids)
        if not any(str(rid) in allowed_targets for rid in target_roles):
            await bot.say(interaction,"Роль действия запрещена","Матрица владельца сервера не разрешает эту роль модератору.");return False
    return True


async def main() -> None:
    if not TOKEN:
        raise SystemExit("Не задан DISCORD_TOKEN. Создайте .env из .env.example и укажите токен бота.")
    async with bot:
        await bot.start(TOKEN)

if __name__ == "__main__":
    try: asyncio.run(main())
    except KeyboardInterrupt: pass
