
# ===============================
#  Bot: Sanktionen + Rollen-Logik (Prefix only)
#  Für Railway + UptimeRobot optimiert (mit keep_alive Webserver)
# ===============================

# --- Webserver für UptimeRobot ---
from flask import Flask
from threading import Thread

app = Flask(__name__)

@app.route("/")
def home():
    return "Ich bin wach!"

def run():
    app.run(host="0.0.0.0", port=8080)

def keep_alive():
    Thread(target=run, daemon=True).start()


# --- Discord Bot ---
import discord
from discord.ext import commands, tasks
import asyncio
import os
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Optional, List, Tuple

# ===== Konfiguration =====
TOKEN = os.getenv("TOKEN")
GUILD_ID = 1383444915127849020
SANCTIONS_CHANNEL_ID = 1403788714374598857

SANCTION_PAY_DAYS = 3
MITARBEITER_ROLE_NAME = "Mitarbeiter"
PROBEZEIT_ROLE_NAME   = "Probezeit"
KUENDIGUNG_ROLE_NAME  = "Kündigung"

ALLOWED_SANCTION_ROLE_IDS = {
    1383482750920691753,
    1383437263702327408,
    1383437260933824646,
}

intents = discord.Intents.default()
intents.members = True
intents.message_content = True
bot = commands.Bot(command_prefix="!", intents=intents)

DB_PATH = Path("botdata.sqlite3")
_db_lock = asyncio.Lock()

# ===== Utils =====
def utcnow() -> datetime:
    return datetime.now(timezone.utc)

def _fmt_usd(cents: int) -> str:
    d = Decimal(cents) / Decimal(100)
    return f"${d:,.2f}"

def _parse_amount_to_cents(text: str) -> int:
    s = str(text).replace(",", ".").strip()
    q = Decimal(s)
    return int((q * Decimal("100")).quantize(Decimal("1"), rounding=ROUND_HALF_UP))

def _extract_id(text: str) -> Optional[int]:
    s = text.strip()
    if s.startswith("<@") and s.endswith(">"):
        s = s[2:-1]
        if s.startswith("!"):
            s = s[1:]
    return int(s) if s.isdigit() else None

# ===== DB Init =====
def _init_db():
    con = sqlite3.connect(DB_PATH)
    try:
        con.execute("""
            CREATE TABLE IF NOT EXISTS role_removals (
                guild_id  INTEGER NOT NULL,
                user_id   INTEGER NOT NULL,
                role_id   INTEGER NOT NULL,
                remove_at INTEGER NOT NULL,
                PRIMARY KEY (guild_id, user_id, role_id)
            )
        """)
        con.execute("""
            CREATE TABLE IF NOT EXISTS sanctions (
                message_id   INTEGER PRIMARY KEY,
                guild_id     INTEGER NOT NULL,
                channel_id   INTEGER NOT NULL,
                user_id      INTEGER NOT NULL,
                amount_cents INTEGER NOT NULL,
                reason       TEXT NOT NULL,
                issued_at    INTEGER NOT NULL,
                due_at       INTEGER NOT NULL,
                paid_at      INTEGER,
                cancelled_at INTEGER
            )
        """)
        con.commit()
    finally:
        con.close()

# ---- role_removals ----
async def add_role_removal(gid: int, uid: int, rid: int, when: datetime):
    async with _db_lock:
        con = sqlite3.connect(DB_PATH)
        con.execute("INSERT OR REPLACE INTO role_removals VALUES (?, ?, ?, ?)", (gid, uid, rid, int(when.timestamp())))
        con.commit(); con.close()

async def delete_role_removal(gid: int, uid: int, rid: int):
    async with _db_lock:
        con = sqlite3.connect(DB_PATH)
        con.execute("DELETE FROM role_removals WHERE guild_id=? AND user_id=? AND role_id=?", (gid, uid, rid))
        con.commit(); con.close()

async def fetch_due_removals(now_ts: int) -> List[Tuple[int,int,int,int]]:
    async with _db_lock:
        con = sqlite3.connect(DB_PATH)
        rows = con.execute("""
            SELECT guild_id, user_id, role_id, remove_at
            FROM role_removals WHERE remove_at <= ? ORDER BY remove_at ASC
        """, (now_ts,)).fetchall()
        con.close()
        return rows

# ---- sanctions ----
async def sanctions_add(message_id: int, guild_id: int, channel_id: int, user_id: int,
                        amount_cents: int, reason: str, issued_at: datetime, due_at: datetime):
    async with _db_lock:
        con = sqlite3.connect(DB_PATH)
        con.execute("""
            INSERT OR REPLACE INTO sanctions
            (message_id, guild_id, channel_id, user_id, amount_cents, reason, issued_at, due_at, paid_at, cancelled_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL)
        """, (message_id, guild_id, channel_id, user_id, amount_cents, reason,
              int(issued_at.timestamp()), int(due_at.timestamp())))
        con.commit(); con.close()

async def sanctions_mark_paid(message_id: int, when: datetime):
    async with _db_lock:
        con = sqlite3.connect(DB_PATH)
        con.execute("UPDATE sanctions SET paid_at=? WHERE message_id=?", (int(when.timestamp()), message_id))
        con.commit(); con.close()

async def sanctions_mark_cancelled(message_id: int, when: datetime):
    async with _db_lock:
        con = sqlite3.connect(DB_PATH)
        con.execute("UPDATE sanctions SET cancelled_at=? WHERE message_id=?", (int(when.timestamp()), message_id))
        con.commit(); con.close()

async def sanctions_get(message_id: int):
    async with _db_lock:
        con = sqlite3.connect(DB_PATH)
        row = con.execute("""
            SELECT message_id, guild_id, channel_id, user_id, amount_cents, reason,
                   issued_at, due_at, paid_at, cancelled_at
            FROM sanctions WHERE message_id=?
        """, (message_id,)).fetchone()
        con.close()
        return row

async def sanctions_list(guild_id: int, status: str = "offen",
                         user_id: Optional[int] = None, now_ts: Optional[int] = None,
                         limit: int = 10, offset: int = 0):
    async with _db_lock:
        con = sqlite3.connect(DB_PATH)
        params = [guild_id]
        where = ["guild_id = ?"]

        if status == "storniert":
            where.append("cancelled_at IS NOT NULL")
        else:
            where.append("cancelled_at IS NULL")
            if status == "offen":
                where.append("paid_at IS NULL")
                if now_ts is not None:
                    where.append("due_at > ?"); params.append(now_ts)
            elif status == "ueberfaellig":
                where.append("paid_at IS NULL")
                if now_ts is None:
                    now_ts = int(utcnow().timestamp())
                where.append("due_at <= ?"); params.append(now_ts)
            elif status == "bezahlt":
                where.append("paid_at IS NOT NULL")
            elif status == "alle":
                pass

        if user_id is not None:
            where.append("user_id = ?"); params.append(user_id)

        params.extend([limit, offset])
        sql = f"""
            SELECT message_id, channel_id, user_id, amount_cents, reason, issued_at, due_at, paid_at, cancelled_at
            FROM sanctions
            WHERE {' AND '.join(where)}
            ORDER BY issued_at DESC
            LIMIT ? OFFSET ?
        """
        rows = con.execute(sql, params).fetchall()
        con.close()
        return rows

async def sanctions_due_unpaid(now_ts: int):
    async with _db_lock:
        con = sqlite3.connect(DB_PATH)
        rows = con.execute("""
            SELECT message_id, guild_id, channel_id, user_id, amount_cents, reason, due_at
            FROM sanctions
            WHERE paid_at IS NULL AND cancelled_at IS NULL AND due_at <= ?
            ORDER BY due_at ASC
        """, (now_ts,)).fetchall()
        con.close()
        return rows

# ===== Rechte =====
def _has_mod_rights(member: discord.Member) -> bool:
    perms = member.guild_permissions
    if perms.administrator or perms.manage_messages:
        return True
    role_ids = {r.id for r in getattr(member, "roles", [])}
    return bool(role_ids & ALLOWED_SANCTION_ROLE_IDS)

# ===== Views =====
class SanctionActionView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=None)

    def _is_allowed(self, member: discord.Member) -> bool:
        return _has_mod_rights(member)

    def _disable_all(self):
        for child in self.children:
            if isinstance(child, discord.ui.Button):
                child.disabled = True

    @discord.ui.button(label="💰 Bezahlt", style=discord.ButtonStyle.success, custom_id="sanction_paid")
    async def btn_paid(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self._is_allowed(interaction.user):
            return await interaction.response.send_message("❌ Keine Berechtigung.", ephemeral=True)
        sanc = await sanctions_get(interaction.message.id)
        if not sanc:
            return await interaction.response.send_message("⚠️ Kein Datensatz gefunden.", ephemeral=True)
        if sanc[9] is not None:
            return await interaction.response.send_message("ℹ️ Bereits storniert.", ephemeral=True)
        if sanc[8] is not None:
            return await interaction.response.send_message("ℹ️ Bereits bezahlt.", ephemeral=True)

        await interaction.response.defer(ephemeral=True)
        paid_time = utcnow()
        await sanctions_mark_paid(interaction.message.id, paid_time)

        old = interaction.message.embeds[0] if interaction.message.embeds else discord.Embed(title="🛑 Sanktion")
        new = discord.Embed(
            title=old.title or "🛑 Sanktion",
            description=old.description or discord.Embed.Empty,
            color=discord.Color.green(),
            timestamp=old.timestamp or paid_time
        )
        for f in old.fields:
            if f.name.lower().strip() == "status": continue
            new.add_field(name=f.name, value=f.value, inline=f.inline)
        try:
            pretty_paid = discord.utils.format_dt(paid_time, style="F")
        except Exception:
            pretty_paid = paid_time.isoformat()
        new.add_field(name="Status", value=f"✅ Bezahlt am {pretty_paid} (UTC)", inline=False)

        self._disable_all()
        await interaction.message.edit(embed=new, view=self)
        await interaction.followup.send("✅ Als **bezahlt** markiert.", ephemeral=True)

    @discord.ui.button(label="❌ Stornieren", style=discord.ButtonStyle.danger, custom_id="sanction_cancel")
    async def btn_cancel(self, interaction: discord.Interaction, button: discord.ui.Button):
        if not self._is_allowed(interaction.user):
            return await interaction.response.send_message("❌ Keine Berechtigung.", ephemeral=True)
        sanc = await sanctions_get(interaction.message.id)
        if not sanc:
            return await interaction.response.send_message("⚠️ Kein Datensatz gefunden.", ephemeral=True)
        if sanc[9] is not None:
            return await interaction.response.send_message("ℹ️ Bereits storniert.", ephemeral=True)
        if sanc[8] is not None:
            return await interaction.response.send_message("ℹ️ Bereits bezahlt – Storno nicht möglich.", ephemeral=True)

        await interaction.response.defer(ephemeral=True)
        cancel_time = utcnow()
        await sanctions_mark_cancelled(interaction.message.id, cancel_time)

        old = interaction.message.embeds[0] if interaction.message.embeds else discord.Embed(title="🛑 Sanktion")
        new = discord.Embed(
            title=old.title or "🛑 Sanktion",
            description=(old.description or "") + "\n\n**Storno:** per Button",
            color=discord.Color.light_grey(),
            timestamp=old.timestamp or cancel_time
        )
        for f in old.fields:
            if f.name.lower().strip() == "status": continue
            new.add_field(name=f.name, value=f.value, inline=f.inline)
        try:
            pretty_cancel = discord.utils.format_dt(cancel_time, style="F")
        except Exception:
            pretty_cancel = cancel_time.isoformat()
        new.add_field(name="Status", value=f"🛑 Storniert am {pretty_cancel} (UTC)", inline=False)

        self._disable_all()
        await interaction.message.edit(embed=new, view=self)
        await interaction.followup.send("🛑 Sanktion **storniert**.", ephemeral=True)

class SanktionModal(discord.ui.Modal, title="Neue Sanktion"):
    feld_id = discord.ui.TextInput(label="Discord-ID oder @Mention", placeholder="123456789012345678 / @User", max_length=32)
    feld_betrag = discord.ui.TextInput(label="Betrag in $", placeholder="z. B. 25.00", max_length=16)
    feld_grund = discord.ui.TextInput(label="Grund", style=discord.TextStyle.paragraph, required=False, max_length=1000)

    def __init__(self, guild: discord.Guild, author: discord.Member):
        super().__init__()
        self.guild = guild
        self.author = author

    async def on_submit(self, interaction: discord.Interaction):
        if not _has_mod_rights(self.author):
            return await interaction.response.send_message("❌ Keine Berechtigung (Nachrichten verwalten).", ephemeral=True)

        chan = interaction.client.get_channel(SANCTIONS_CHANNEL_ID)
        if chan is None:
            return await interaction.response.send_message("❌ Sanktions-Channel nicht gefunden.", ephemeral=True)

        uid = _extract_id(str(self.feld_id)) or _extract_id(getattr(self.feld_id, "value", ""))
        if uid is None:
            return await interaction.response.send_message("❌ Ungültige ID/Mention.", ephemeral=True)

        try:
            cents = _parse_amount_to_cents(str(self.feld_betrag))
        except (InvalidOperation, ValueError):
            return await interaction.response.send_message("❌ Ungültiger Betrag. Beispiel: 25.00 oder 25,00", ephemeral=True)

        grund = (str(self.feld_grund) or "").strip() or "Kein Grund angegeben"

        now = utcnow()
        due = now + timedelta(days=SANCTION_PAY_DAYS)

        # >>> Ping im Haupttext ganz oben <<<
        desc_lines = [
            f"**Bestrafte Person:** <@{uid}>",
            f"**Betrag:** {_fmt_usd(cents)}",
            f"**Grund:** {grund}",
        ]
        embed = discord.Embed(title="🛑 Sanktion", description="\n".join(desc_lines), color=discord.Color.red(), timestamp=now)
        embed.add_field(name="Moderator", value=self.author.mention, inline=False)
        try:
            pretty_due = discord.utils.format_dt(due, style="F")
        except Exception:
            pretty_due = due.isoformat()
        embed.add_field(name="Status", value=f"🕒 Offen – zu bezahlen bis {pretty_due} (UTC)", inline=False)

        try:
            msg = await chan.send(embed=embed, view=SanctionActionView())
            await sanctions_add(msg.id, self.guild.id, chan.id, uid, cents, grund, now, due)
            await interaction.response.send_message("✅ Sanktion erstellt.", ephemeral=True)
        except discord.Forbidden:
            await interaction.response.send_message("❌ Mir fehlen Rechte in dem Channel.", ephemeral=True)
        except discord.HTTPException as e:
            await interaction.response.send_message(f"⚠️ Konnte nicht posten: {e}", ephemeral=True)

class StartSanctionView(discord.ui.View):
    def __init__(self, guild: discord.Guild, author_id: int):
        super().__init__(timeout=300)
        self.guild_id = guild.id
        self.author_id = author_id

    @discord.ui.button(label="Formular öffnen", style=discord.ButtonStyle.primary, custom_id="open_sanction_modal")
    async def open_modal(self, interaction: discord.Interaction, button: discord.ui.Button):
        allowed = (interaction.user.id == self.author_id) or _has_mod_rights(interaction.user)
        if not allowed:
            return await interaction.response.send_message("❌ Du darfst dieses Formular nicht öffnen.", ephemeral=True)
        guild = interaction.client.get_guild(self.guild_id)
        await interaction.response.send_modal(SanktionModal(guild, interaction.user))

# ===== Events & Tasks =====
@bot.event
async def on_ready():
    print(f"✅ Bot ist online als {bot.user}")
    _init_db()
    bot.add_view(SanctionActionView())
    if not process_role_removals.is_running():
        process_role_removals.start()
    if not process_overdue_sanctions.is_running():
        process_overdue_sanctions.start()

@tasks.loop(minutes=5)
async def process_role_removals():
    now_ts = int(utcnow().timestamp())
    due = await fetch_due_removals(now_ts)
    for guild_id, user_id, role_id, _ in due:
        guild = bot.get_guild(guild_id)
        if not guild:
            await delete_role_removal(guild_id, user_id, role_id); continue
        member = guild.get_member(user_id)
        role = guild.get_role(role_id)
        if member and role and role in member.roles:
            try:
                await member.remove_roles(role, reason="Automatische Entfernung nach 7 Tagen.")
            except discord.Forbidden:
                pass
        await delete_role_removal(guild_id, user_id, role_id)

@tasks.loop(minutes=5)
async def process_overdue_sanctions():
    now_ts = int(utcnow().timestamp())
    rows = await sanctions_due_unpaid(now_ts)
    for (message_id, guild_id, channel_id, user_id, amount_cents, reason, due_at) in rows:
        guild = bot.get_guild(guild_id)
        if not guild:
            continue
        member = None
        try:
            member = guild.get_member(user_id) or await guild.fetch_member(user_id)
        except Exception:
            pass
        mitarbeiter = discord.utils.get(guild.roles, name=MITARBEITER_ROLE_NAME)
        kuendigung = discord.utils.get(guild.roles, name=KUENDIGUNG_ROLE_NAME)

        actions = []
        if isinstance(member, discord.Member):
            if kuendigung and kuendigung not in member.roles:
                try:
                    await member.add_roles(kuendigung, reason="Sanktion nicht bezahlt – Frist überschritten")
                    actions.append(f"➕ '{kuendigung.name}' vergeben")
                except discord.Forbidden:
                    actions.append("❌ Keine Berechtigung: Kündigung")
            if mitarbeiter and mitarbeiter in member.roles:
                try:
                    await member.remove_roles(mitarbeiter, reason="Sanktion nicht bezahlt – Frist überschritten")
                    actions.append(f"➖ '{mitarbeiter.name}' entfernt")
                except discord.Forbidden:
                    actions.append("❌ Keine Berechtigung: Mitarbeiter")

        channel = guild.get_channel(channel_id)
        if channel:
            try:
                msg = await channel.fetch_message(message_id)
                if msg and msg.embeds:
                    old = msg.embeds[0]
                    new = discord.Embed(
                        title=old.title or "🛑 Sanktion",
                        description=old.description or discord.Embed.Empty,
                        color=discord.Color.orange(),
                        timestamp=old.timestamp or utcnow()
                    )
                    for f in old.fields:
                        if f.name.lower().strip() == "status": continue
                        new.add_field(name=f.name, value=f.value, inline=f.inline)
                    try:
                        pretty_due = discord.utils.format_dt(datetime.fromtimestamp(due_at, tz=timezone.utc), style="F")
                    except Exception:
                        pretty_due = datetime.fromtimestamp(due_at, tz=timezone.utc).isoformat()
                    new.add_field(name="Status", value=f"⛔ Nicht bezahlt – Frist {pretty_due} (UTC) überschritten. Maßnahmen ergriffen.", inline=False)
                    view = SanctionActionView()
                    for c in view.children:
                        if isinstance(c, discord.ui.Button):
                            c.disabled = True
                    await msg.edit(embed=new, view=view)

                info = "\n".join(actions) if actions else "keine Maßnahmen (Berechtigungen/Rollen fehlen)"
                await channel.send(f"⛔ Sanktion überfällig: <@{user_id}> – Betrag **{_fmt_usd(amount_cents)}**\n{info}")
            except Exception:
                pass

# === Rollen-Automatik ===
@bot.event
async def on_member_update(before: discord.Member, after: discord.Member):
    before_roles = set(before.roles)
    after_roles = set(after.roles)

    guild = after.guild
    mitarbeiter_role = discord.utils.get(guild.roles, name=MITARBEITER_ROLE_NAME)
    probezeit_role  = discord.utils.get(guild.roles, name=PROBEZEIT_ROLE_NAME)
    kuendigung_role = discord.utils.get(guild.roles, name=KUENDIGUNG_ROLE_NAME)

    if mitarbeiter_role and mitarbeiter_role not in before_roles and mitarbeiter_role in after_roles:
        if probezeit_role and probezeit_role not in after_roles:
            try:
                await after.add_roles(probezeit_role, reason="Probezeit Start")
            except discord.Forbidden:
                pass
        if probezeit_role:
            await add_role_removal(guild.id, after.id, probezeit_role.id, utcnow() + timedelta(days=7))

    if probezeit_role and probezeit_role not in before_roles and probezeit_role in after_roles:
        await add_role_removal(guild.id, after.id, probezeit_role.id, utcnow() + timedelta(days=7))

    if kuendigung_role and kuendigung_role not in before_roles and kuendigung_role in after_roles:
        await add_role_removal(guild.id, after.id, kuendigung_role.id, utcnow() + timedelta(days=7))

# ===== Commands =====
@bot.command(name="sanktion", help="Erstellt eine Sanktion per Formular (ID/Mention, Betrag in $, Grund). (Berechtigung: Nachrichten verwalten / Admin / freigegebene Rollen)")
@commands.has_permissions(manage_messages=True)
async def sanktion_cmd(ctx: commands.Context):
    if ctx.guild is None:
        return await ctx.reply("❌ Nur auf einem Server nutzbar.", mention_author=False)
    view = StartSanctionView(ctx.guild, ctx.author.id)
    await ctx.reply("Klicke auf **Formular öffnen**, um die Sanktion zu erstellen:", view=view, mention_author=False)

@bot.command(name="sanktion-bezahlt", help="Markiert eine Sanktion per message_id als bezahlt. (Berechtigung: Nachrichten verwalten / Admin / freigegebene Rollen)")
@commands.has_permissions(manage_messages=True)
async def sanktion_bezahlt_cmd(ctx: commands.Context, message_id: int):
    sanc = await sanctions_get(message_id)
    if not sanc or sanc[1] != ctx.guild.id:
        return await ctx.reply("❌ Keine passende Sanktion gefunden.", mention_author=False)
    if sanc[9] is not None:
        return await ctx.reply("ℹ️ Diese Sanktion ist bereits **storniert**.", mention_author=False)
    if sanc[8] is not None:
        return await ctx.reply("ℹ️ Diese Sanktion ist bereits **bezahlt**.", mention_author=False)

    channel = ctx.guild.get_channel(sanc[2])
    if channel is None:
        return await ctx.reply("⚠️ Sanktionskanal nicht gefunden.", mention_author=False)

    try:
        msg = await channel.fetch_message(message_id)
    except discord.HTTPException:
        return await ctx.reply("⚠️ Nachricht konnte nicht geladen werden.", mention_author=False)

    paid_time = utcnow()
    await sanctions_mark_paid(message_id, paid_time)

    if msg.embeds:
        old = msg.embeds[0]
        new = discord.Embed(title=old.title or "🛑 Sanktion",
                            description=old.description or discord.Embed.Empty,
                            color=discord.Color.green(),
                            timestamp=old.timestamp or paid_time)
        for f in old.fields:
            if f.name.lower().strip() == "status": continue
            new.add_field(name=f.name, value=f.value, inline=f.inline)
        try:
            pretty_paid = discord.utils.format_dt(paid_time, style="F")
        except Exception:
            pretty_paid = paid_time.isoformat()
        new.add_field(name="Status", value=f"✅ Bezahlt am {pretty_paid} (UTC)", inline=False)
        view = SanctionActionView()
        for c in view.children:
            if isinstance(c, discord.ui.Button):
                c.disabled = True
        try:
            await msg.edit(embed=new, view=view)
        except discord.HTTPException:
            pass

    await ctx.reply("✅ Markiert als **bezahlt**.", mention_author=False)

@bot.command(name="sanktion-storno", help="Storniert eine Sanktion per message_id. (Berechtigung: Nachrichten verwalten / Admin / freigegebene Rollen)")
@commands.has_permissions(manage_messages=True)
async def sanktion_storno_cmd(ctx: commands.Context, message_id: int):
    sanc = await sanctions_get(message_id)
    if not sanc or sanc[1] != ctx.guild.id:
        return await ctx.reply("❌ Keine passende Sanktion gefunden.", mention_author=False)
    if sanc[9] is not None:
        return await ctx.reply("ℹ️ Diese Sanktion ist bereits **storniert**.", mention_author=False)
    if sanc[8] is not None:
        return await ctx.reply("ℹ️ Diese Sanktion ist bereits **bezahlt** – Storno nicht möglich.", mention_author=False)

    channel = ctx.guild.get_channel(sanc[2])
    if channel is None:
        return await ctx.reply("⚠️ Sanktionskanal nicht gefunden.", mention_author=False)

    try:
        msg = await channel.fetch_message(message_id)
    except discord.HTTPException:
        return await ctx.reply("⚠️ Nachricht konnte nicht geladen werden.", mention_author=False)

    cancel_time = utcnow()
    await sanctions_mark_cancelled(message_id, cancel_time)

    if msg.embeds:
        old = msg.embeds[0]
        new = discord.Embed(title=old.title or "🛑 Sanktion",
                            description=(old.description or "") + "\n\n**Storno:** manuell",
                            color=discord.Color.light_grey(),
                            timestamp=old.timestamp or cancel_time)
        for f in old.fields:
            if f.name.lower().strip() == "status": continue
            new.add_field(name=f.name, value=f.value, inline=f.inline)
        try:
            pretty_cancel = discord.utils.format_dt(cancel_time, style="F")
        except Exception:
            pretty_cancel = cancel_time.isoformat()
        new.add_field(name="Status", value=f"🛑 Storniert am {pretty_cancel} (UTC)", inline=False)
        view = SanctionActionView()
        for c in view.children:
            if isinstance(c, discord.ui.Button):
                c.disabled = True
        try:
            await msg.edit(embed=new, view=view)
        except discord.HTTPException:
            pass

    await ctx.reply("🛑 Sanktion **storniert**.", mention_author=False)

@bot.command(name="sanktion-liste", help="Listet Sanktionen: !sanktion-liste [offen|ueberfaellig|bezahlt|storniert|alle] [@user|id] [limit]. (Berechtigung: Nachrichten verwalten / Admin / freigegebene Rollen)")
@commands.has_permissions(manage_messages=True)
async def sanktion_liste_cmd(ctx: commands.Context, status: str = "offen", user: Optional[str] = None, limit: int = 10):
    status = status.lower().strip()
    if status not in {"offen", "ueberfaellig", "bezahlt", "storniert", "alle"}:
        return await ctx.reply("⚠️ Ungültiger Status. Erlaubt: offen, ueberfaellig, bezahlt, storniert, alle", mention_author=False)

    target_id = None
    if user:
        if user.isdigit():
            target_id = int(user)
        elif ctx.message.mentions:
            target_id = ctx.message.mentions[0].id

    limit = max(1, min(20, int(limit or 10)))
    rows = await sanctions_list(ctx.guild.id, status=status, user_id=target_id, now_ts=int(utcnow().timestamp()), limit=limit, offset=0)
    if not rows:
        return await ctx.reply("ℹ️ Keine Einträge gefunden.", mention_author=False)

    lines = []
    now_ts = int(utcnow().timestamp())
    for (message_id, channel_id, user_id, amount_cents, reason, issued_at, due_at, paid_at, cancelled_at) in rows:
        ch_ref = f"<#{channel_id}>"
        usr = f"<@{user_id}>"
        amt = _fmt_usd(amount_cents)
        if cancelled_at:
            stat = "🛑 storniert"
        elif paid_at:
            stat = f"✅ bezahlt <t:{paid_at}:d>"
        else:
            overdue = "⛔ überfällig" if due_at <= now_ts else "🕒 offen"
            stat = f"{overdue} (Frist <t:{due_at}:d>)"
        lines.append(f"• **ID** `{message_id}` – {usr} – {amt} – {stat} – {ch_ref}\n  Grund: {reason}")

    embed = discord.Embed(title=f"📋 Sanktionen – {status.capitalize()}", color=discord.Color.blurple(), timestamp=utcnow())
    if target_id:
        embed.add_field(name="Filter: Person", value=f"<@{target_id}>", inline=False)
    embed.add_field(name=f"Einträge (max {limit})", value="\n".join(lines)[:4000], inline=False)
    await ctx.reply(embed=embed, mention_author=False)

@bot.command(name="restage", help="Backfill für Probezeit/Kündigung: fehlende Auto-Entfernungen in X Tagen eintragen (Standard 7). (Berechtigung: Server verwalten)")
@commands.has_permissions(manage_guild=True)
async def restage(ctx, tage: int = 7):
    guild = ctx.guild
    if guild is None:
        return

    probezeit_role = discord.utils.get(guild.roles, name=PROBEZEIT_ROLE_NAME)
    kuendigung_role = discord.utils.get(guild.roles, name=KUENDIGUNG_ROLE_NAME)
    if probezeit_role is None and kuendigung_role is None:
        await ctx.send("❌ Weder 'Probezeit' noch 'Kündigung' Rolle gefunden.")
        return

    await ctx.trigger_typing()

    members = list(guild.members)
    if not members:
        try:
            members = [m async for m in guild.fetch_members(limit=None)]
        except Exception as e:
            await ctx.send(f"⚠️ Konnte Mitglieder nicht laden: {e}")
            return

    planned_probezeit = planned_kuendigung = 0
    remove_at = utcnow() + timedelta(days=tage)

    for m in members:
        if probezeit_role and probezeit_role in m.roles:
            await add_role_removal(guild.id, m.id, probezeit_role.id, remove_at)
            planned_probezeit += 1
        if kuendigung_role and kuendigung_role in m.roles:
            await add_role_removal(guild.id, m.id, kuendigung_role.id, remove_at)
            planned_kuendigung += 1

    await ctx.send(
        f"✅ Backfill abgeschlossen.\n"
        f"• Neue geplante Entfernungen (Probezeit): **{planned_probezeit}**\n"
        f"• Neue geplante Entfernungen (Kündigung): **{planned_kuendigung}**\n"
        f"• Entfernungstermin für neue Einträge: in **{tage}** Tagen ab jetzt."
    )

@restage.error
async def restage_error(ctx, error):
    if isinstance(error, commands.MissingPermissions):
        await ctx.send("❌ Dir fehlt die Berechtigung **Server verwalten**, um !restage zu nutzen.")
    else:
        await ctx.send(f"⚠️ Fehler bei !restage: {error}")

@bot.command(name="hilfe", help="Zeigt alle verfügbaren Befehle dynamisch an (inkl. Kurzbeschreibung).")
async def hilfe_cmd(ctx: commands.Context):
    lines = []
    for c in sorted([c for c in bot.commands if not c.hidden], key=lambda x: x.name):
        usage = f"!{c.name}"
        if c.signature:
            usage += f" {c.signature}"
        desc = c.help or (c.brief or "keine Beschreibung")
        lines.append(f"• **{usage}** — {desc}")
    embed = discord.Embed(title="📜 Befehlsübersicht", color=discord.Color.blurple(), timestamp=utcnow())
    embed.description = "\n".join(lines) if lines else "Keine Befehle gefunden."
    await ctx.reply(embed=embed, mention_author=False)

# --- Starten ---
keep_alive()
if not TOKEN:
    print("⚠️ Umgebungsvariable TOKEN ist nicht gesetzt! Bitte setze TOKEN=<dein_bot_token>")
bot.run(TOKEN)
