from telethon import TelegramClient, events
import asyncio
import datetime
import hashlib
import json
import re
import sqlite3
import time
import pytz
import requests
from src.core.config import Config
from src.core import env_file
from src.core.logger import logger, redact_secrets
from src.trading.execution.book_key import broker_symbol, channel_id_of, is_book_key
from src.trading.reference.option_symbols import is_index_fno
from src.integrations.ai.assistant import Assistant
from src.integrations.telegram.split_signals import (
    SplitSignalCoordinator,
    current_message as current_split_message,
    event_timestamp,
    is_barrier,
    is_trigger_hint,
    looks_like_buy_candidate,
    merge_into_signal,
    parse_protection_levels,
    track_listener_message,
)
from src.trading.execution.split_protection import publish_levels, publish_trigger
from src.trading.execution.multi_account_manager import MultiAccountExecutionManager
from src.integrations.telegram.notifier import Notifier
from src.integrations.telegram.session import BusyTimeoutSQLiteSession
from src.trading.reference.symbol_manager import symbol_manager
from app.bootstrap import request_graceful_restart


REPLY_CHAIN_MAX_DEPTH = 5


class _CatchupEvent:
    """Minimal Telethon-like event used to replay missed channel messages."""

    def __init__(self, message, chat_id: int):
        self._message = message
        self.raw_text = str(getattr(message, "raw_text", None) or getattr(message, "message", None) or "")
        self.chat_id = int(chat_id)
        self.id = int(getattr(message, "id", 0) or 0)
        self.sender_id = getattr(message, "sender_id", None)
        self.is_reply = bool(getattr(message, "reply_to", None) or getattr(message, "is_reply", False))
        self.is_private = False
        self.is_group = False
        self.is_channel = True
        self.chat = None
        self.via_bot_id = getattr(message, "via_bot_id", None)
        self.date = getattr(message, "date", None)

    async def get_reply_message(self):
        getter = getattr(self._message, "get_reply_message", None)
        if callable(getter):
            return await getter()
        return None


def collapse_reply_ancestor_texts(texts: list[str] | None) -> str:
    """
    Join reply-chain texts (immediate parent first, then older ancestors).
    Dedupes exact repeats. Empty / whitespace-only parts are skipped.
    """
    parts: list[str] = []
    seen: set[str] = set()
    for raw in texts or []:
        text = str(raw or "").strip()
        if not text or text in seen:
            continue
        parts.append(text)
        seen.add(text)
    return "\n\n".join(parts)


def bot_user_id_from_token(token: str | None) -> int | None:
    """Telegram bot user id is the numeric prefix of ``BOT_ID:SECRET``."""
    prefix = str(token or "").split(":", 1)[0]
    return int(prefix) if prefix.isdigit() else None


def is_foreign_bot_private_chat(
    *,
    chat_id,
    is_private: bool,
    is_group: bool,
    is_channel: bool,
    own_bot_user_id: int | None,
    admin_id,
    target_chat_id=None,
    signal_chat_ids=None,
    chat_is_bot: bool | None = None,
) -> bool:
    """True when Telethon saw a DM that is not our Groww bot / admin / signal chat.

    The listener uses the admin's user session, so it also sees DMs with other
    bots (for example the ORB bot). Those must not be treated as Groww commands.
    """
    if is_group or is_channel:
        return False
    try:
        peer = int(chat_id)
    except (TypeError, ValueError):
        return False

    def _as_int(value):
        try:
            return int(value) if value is not None else None
        except (TypeError, ValueError):
            return None

    watched = list(signal_chat_ids or [])
    if target_chat_id is not None:
        watched.append(target_chat_id)
    if any(_as_int(chat) == peer for chat in watched):
        return False
    if _as_int(admin_id) == peer:
        return False
    if own_bot_user_id is not None and int(own_bot_user_id) == peer:
        return False
    if is_private:
        return True
    return bool(chat_is_bot)


def same_chat_id(left, right) -> bool:
    try:
        if left is None or right is None:
            return False
        return int(left) == int(right)
    except (TypeError, ValueError):
        return False


def should_forward_signal_message(signal_chat_id, alerts_chat_id) -> bool:
    """Copy signal-channel text into alerts only when the two chats differ."""
    if signal_chat_id is None:
        return False
    return not same_chat_id(signal_chat_id, alerts_chat_id)


def is_own_bot_sender(sender_id, bot_token, *, via_bot_id=None) -> bool:
    bot_id = bot_user_id_from_token(bot_token)
    if bot_id is None:
        return False
    return same_chat_id(sender_id, bot_id) or same_chat_id(via_bot_id, bot_id)


def is_bot_generated_text(text: str) -> bool:
    """Error alerts posted by the logging handler, which bypass Notifier."""
    return str(text or "").lstrip().startswith("❌ BOT ERROR ALERT")


def authorized_bot_command_text(update: dict, *, command_chat_id, admin_id) -> str | None:
    """
    Text of an admin command from a Bot API update.

    Accepted only in the command chat and only from the admin user.
    Private admin DMs have no separate sender when Telegram omits ``from``.
    """
    if not isinstance(update, dict):
        return None
    msg = update.get("message") or update.get("channel_post")
    if not isinstance(msg, dict):
        return None
    chat = msg.get("chat") if isinstance(msg.get("chat"), dict) else {}
    if not same_chat_id(chat.get("id"), command_chat_id):
        return None
    sender = (msg.get("from") or {}).get("id") if isinstance(msg.get("from"), dict) else None
    if sender is None and same_chat_id(chat.get("id"), admin_id):
        sender = admin_id
    if not same_chat_id(sender, admin_id):
        return None
    text = str(msg.get("text") or msg.get("caption") or "").strip()
    return text or None


# Admin override commands (sent to the admin bot, or the user session when no bot token)
_OVERRIDE_COMMANDS = {
    "PAUSE":    "pause",
    "RESUME":   "resume",
    "KILL":     "kill",
    "RESTART":  "restart",
    "REBOOT":   "restart",
    "STATUS":   "status",
    "TRADES":   "trades",
    "ACTIVE TRADES": "trades",
    "POSITIONS": "trades",
    "SIZING":   "sizing_status",
    "SIZING MODE": "sizing_status",
    "REARM":   "rearm",
    "DAY SUMMARY": "profit_day",
    "EOD SUMMARY": "profit_day",
    "MARKET CLOSING SUMMARY": "profit_day",
    "PROFIT": "profit_day",
    "PROFIT DAY": "profit_day",
    "PROFIT TODAY": "profit_day",
    "PROFIT WEEK": "profit_week",
    "PROFIT MONTH": "profit_month",
    "PNL DIFF": "pnl_diff",
    "PROFIT DIFF": "pnl_diff",
    "BROKER DIFF": "pnl_diff",
    "BROKER VS LOCAL": "pnl_diff",
    "HELP":     "help",
    "DRYRUN ON":  "dryrun_on",
    "DRYRUN OFF": "dryrun_off",
    "CLEAR PENDING": "clear_pending",
    "CLEAR QUEUE": "clear_pending",
    "QUEUE": "queue",
    "PENDING": "queue",
    "PENDING QUEUE": "queue",
    "SHOW QUEUE": "queue",
    "VIEW QUEUE": "queue",
    "QUEUE STATUS": "queue",
}
_SIZE_OVERRIDE_FIXED_PHRASES = (
    "RISKY TRADE",
    "HIGH RISK",
    "TRADE LESS QTY",
    "LESS QTY",
    "LOW QTY",
    "SMALL QTY",
    "REDUCE QTY",
    "TRADE SMALL",
)
def _startup_command_reference() -> str:
    """Compact admin command/help text shown in startup notification."""
    return "Send HELP to view all available commands."


def _help_command_texts() -> tuple[str, str]:
    """Grouped admin HELP text. Split so each Telegram message stays readable."""
    trading = (
        "Bot Command Help (1/2) — trading\n"
        "Setup commands follow: channels, accounts, sizing, trail, and gates.\n\n"
        "Everyday\n"
        "- HELP — show this help\n"
        "- STATUS — bot state, dry-run, active/pending counts\n"
        "- TRADES — list all active trades\n"
        "- PAUSE — ignore incoming signals\n"
        "- RESUME — resume signal processing\n"
        "- DAY SUMMARY / PROFIT DAY — today's realized P&L (per leg)\n\n"
        "Trades\n"
        "Single-trade commands need the trading symbol. No reply is required.\n"
        "- EXIT <TRADING_SYMBOL> — close one active trade\n"
        "- EXIT ALL — close all active trades\n"
        "- TSL <PRICE> <TRADING_SYMBOL> — move SL (legacy: TSL TO <PRICE> <SYMBOL>)\n"
        "- TARGET <PRICE> <TRADING_SYMBOL> — change target (legacy: CHANGE TARGET TO <PRICE> <SYMBOL>)\n"
        "- RESTORE SL <TRADING_SYMBOL> — restore broker SL to sl_true\n"
        "- PROGRESS — multi-target SL progression for all active trades\n"
        "- PROGRESS <TRADING_SYMBOL> — progression sync for one active trade\n"
        "- REARM — re-arm missing OCO protection\n"
        "- VOLSL DROP — cancel all OCO legs now (open-auction; ignores today's idempotency)\n"
        "- VOLSL REARM — re-arm OCO with sl_true now (post-auction; ignores today's idempotency)\n"
        "- QUEUE — list pending entries and management retries\n"
        "- CLEAR QUEUE / CLEAR PENDING — clear the pending entry queue\n\n"
        "P&L\n"
        "- PROFIT WEEK — last 7 days realized P&L by symbol\n"
        "- PROFIT MONTH — current month realized P&L by symbol\n"
        "- PROFIT SIGNAL <TRADING_SYMBOL> — all-time per-signal P&L\n"
        "- PNL DIFF / BROKER DIFF — local book + leg_exits vs broker (today)\n"
        "- PNL DIFF WEEK / PNL DIFF MONTH — same diff for week or month\n\n"
        "Safety\n"
        "- DRYRUN ON — no live entry orders\n"
        "- DRYRUN OFF — live entry orders enabled\n"
        "- KILL — emergency stop (restart required)\n"
        "- RESTART / REBOOT — graceful shutdown and start a fresh bot process\n\n"
        "Examples\n"
        "EXIT NIFTY26424300PE\n"
        "TSL 40 NIFTY26424300PE\n"
        "TARGET 55 NIFTY26424300PE\n"
        "RESTORE SL NIFTY26424300PE"
    )
    setup = (
        "Bot Command Help (2/2) — setup\n"
        "Trading commands are on the previous message.\n\n"
        "Channels\n"
        "Replies go to the command chat and the alerts chat.\n"
        "- CHANNELS — signal channels, alerts, and the command chat\n"
        "- CHANNEL SIGNAL ADD <id> — read trade calls (CHANNEL SIGNAL <id> also works)\n"
        "- CHANNEL SIGNAL REMOVE <id> — drop a channel with no open or pending trade\n"
        "- CHANNEL SIGNAL DISABLE <id> — stop reading; open trades stay managed\n"
        "- CHANNEL SIGNAL ENABLE <id> — read it again\n"
        "- CHANNEL ALERTS <id> — every bot alert (admin bot must be an admin)\n"
        "- CHANNEL COMMANDS <id> — chat where the admin bot accepts commands\n"
        "- A signal channel gets alerts only when it is also the alerts chat\n\n"
        "Accounts and capital\n"
        "- ACCOUNTS — Groww accounts and whether each is enabled\n"
        "- ACCOUNT ENABLE <ACCOUNT_ID> — trade new signals on this account\n"
        "- ACCOUNT DISABLE <ACCOUNT_ID> — skip new entries; open trades stay managed\n"
        "- PROTECTION <ACCOUNT_ID> [OCO|REGULAR] — show or set protection for new trades\n"
        "- INVESTMENT / CAPITAL — show per-account capital\n"
        "- INVESTMENT <AMOUNT> — set capital for all accounts (updates .env when present)\n"
        "- INVESTMENT <ACCOUNT_ID> <AMOUNT> — set capital for one account\n\n"
        "Sizing\n"
        "Lot counts are saved. FIXED|RISK applies until restart.\n"
        "- SIZING — show modes and fixed lot counts\n"
        "- SIZING INDEX FIXED|RISK / SIZING STOCK FIXED|RISK\n"
        "- SIZING FIXED|RISK — set both modes\n"
        "- SIZING INDEX LOTS <n> / SIZING STOCK LOTS <n> / SIZING LOTS <n>\n"
        "- SIZING <ACCOUNT_ID> INDEX|STOCK LOTS <n>\n"
        "- SIZING <ACCOUNT_ID> LOTS <n>\n"
        "- SIZING <ACCOUNT_ID> INDEX|STOCK LOTS DEFAULT\n"
        "- SIZING <ACCOUNT_ID> LOTS DEFAULT — clear both overrides\n\n"
        "Trail and splits\n"
        "- TRAIL / SPLIT — show 1-lot trail and target split ratios\n"
        "- TRAIL ON|OFF — aim 1-lot runners at the last target, or book them at T1\n"
        "- SPLIT 2 <T1:T2> — two-target lot split (must sum to 100)\n"
        "- SPLIT 3 <T1:T2:T3> — three-target lot split (must sum to 100)\n\n"
        "Entry gates\n"
        "Open trades stay managed when a gate is off.\n"
        "- FNO — show index/stock F&O entry gates\n"
        "- FNO INDEX ON|OFF / FNO STOCK ON|OFF\n"
        "- FNO ALL ON — enable both segments\n"
        "- FNO NONE — disable new F&O entries\n"
        "- CUTOFF — show new-entry cutoff and queued-fill deadline\n"
        "- CUTOFF ON|OFF — enable or disable the cutoff\n"
        "- CUTOFF HH:MM — set cutoff (default 15:15 IST)\n"
        "- CUTOFF FILL HH:MM — how late a pre-cutoff queued entry may still fill"
    )
    return trading, setup


def _telegram_login_prompt() -> str:
    return input(
        "Please enter your phone in international format (e.g. +91XXXXXXXXXX), "
        "or bot token: "
    )


class BotListener:
    """
    Connects to Telegram via Telethon and coordinates the full pipeline:
      Telegram -> Message listener -> AI parser -> State engine -> Trade executor -> Notifier
    """

    def __init__(self):
        self.api_id = Config.API_ID
        self.api_hash = Config.API_HASH
        self.session_name = Config.SESSION_PATH
        # Open the SQLite session only when connecting. Holding it open during
        # Groww init is a long-lived lock that collides with leftover processes.
        self.client = None
        self.assistant = Assistant()
        self.multi_account = MultiAccountExecutionManager(Config.groww_accounts())
        self.notifier = Notifier()
        self._pending_size_override: dict[int, tuple[str, str, str, float]] = {}
        self._groww_ready_last_state: dict[str, bool] = {}
        self._stop = asyncio.Event()
        self._tasks: list[asyncio.Task] = []
        self._seen_message_ids: set[tuple[int, int]] = set()
        self._recent_signal_texts: dict[tuple[int, str], float] = {}
        self._channel_titles: dict[int, str] = {}
        self._last_named_contract: dict[int, tuple[str, float]] = {}
        self._channel_breakout_hold: dict[int, float] = {}

    @staticmethod
    def _parse_hhmm_ist(raw: str) -> tuple[int, int] | None:
        s = str(raw or "").strip()
        m = re.match(r"^(\d{1,2}):(\d{2})$", s)
        if not m:
            return None
        hh, mm = int(m.group(1)), int(m.group(2))
        if hh < 0 or hh > 23 or mm < 0 or mm > 59:
            return None
        return hh, mm

    def _is_broker_window_open_ist(self) -> bool:
        ist = pytz.timezone("Asia/Kolkata")
        now = datetime.datetime.now(ist)
        if now.weekday() >= 5:
            return False
        open_t = self._parse_hhmm_ist(Config.MARKET_OPEN_TIME_IST)
        close_t = self._parse_hhmm_ist(Config.MARKET_CLOSE_TIME_IST)
        if not open_t or not close_t:
            return False
        market_open = now.replace(hour=open_t[0], minute=open_t[1], second=0, microsecond=0)
        market_close = now.replace(hour=close_t[0], minute=close_t[1], second=0, microsecond=0)
        window_start = market_open - datetime.timedelta(minutes=int(Config.BROKER_WINDOW_PREOPEN_MIN))
        window_end = market_close + datetime.timedelta(minutes=int(Config.BROKER_WINDOW_POSTCLOSE_MIN))
        return window_start <= now <= window_end

    # ------------------------------------------------------------------
    # Background tasks
    # ------------------------------------------------------------------

    async def _pending_entry_watcher(self):
        if not Config.ENTRY_QUEUE_ENABLED:
            return
        interval = max(5, Config.ENTRY_QUEUE_POLL_SEC)
        breakout_interval = max(5, int(getattr(Config, "ENTRY_BREAKOUT_POLL_SEC", 5) or 5))
        logger.info(
            f"Pending entry watcher started (every {interval}s; breakout queues every {breakout_interval}s)."
        )
        while not self._stop.is_set():
            try:
                sleep_for = breakout_interval
                if self.multi_account.any_active() and self._is_broker_window_open_ist():
                    any_pending = False
                    any_breakout = False
                    for rt in self.multi_account.enabled_runtimes().values():
                        pending_items = await asyncio.to_thread(rt.trader._load_pending)
                        if pending_items:
                            any_pending = True
                        if await asyncio.to_thread(rt.trader.pending_needs_fast_poll):
                            any_breakout = True
                    if any_breakout or not any_pending:
                        sleep_for = breakout_interval
                    else:
                        sleep_for = interval
                await asyncio.sleep(sleep_for)
                if not self.multi_account.any_active():
                    continue
                if not self._is_broker_window_open_ist():
                    continue
                for account_id, rt in self.multi_account.enabled_runtimes().items():
                    pending_items = await asyncio.to_thread(rt.trader._load_pending)
                    pending_count = len(pending_items)
                    if pending_count:
                        logger.info(f"[PENDING][{account_id}] Watcher polling {pending_count} queued item(s)...")
                    messages = await asyncio.to_thread(rt.trader.process_pending_queue)
                    for msg in messages:
                        logger.info(f"PENDING[{account_id}]: {msg}")
                        try:
                            await self.notifier.send(f"Pending entry [{account_id}]\n\n{msg}")
                        except Exception as notify_err:
                            logger.error(f"Pending notify error: {notify_err}")
                            try:
                                if self.client is not None and not self.client.is_connected():
                                    await self.client.connect()
                            except Exception as reconnect_err:
                                logger.error(f"Pending watcher reconnect error: {reconnect_err}")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"Pending watcher error: {e}")

    async def _protection_fallback_watcher(self):
        """Monitor linked regular protection for every account, including disabled ones."""
        logger.info("Protection fallback watcher started (every 3s).")

        async def run_account(account_id, rt, market_open):
            try:
                if market_open:
                    await asyncio.to_thread(rt.trader.monitor_protection_fallbacks)
                alerts = await asyncio.to_thread(rt.trader.drain_protection_alerts)
                for index, alert in enumerate(alerts):
                    try:
                        await self.notifier.send(alert)
                    except Exception:
                        await asyncio.to_thread(rt.trader.requeue_protection_alerts, alerts[index:])
                        raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(f"[PROTECTION][{account_id}] Watcher error: {exc}")

        while not self._stop.is_set():
            try:
                market_open = self._is_broker_window_open_ist()
                await asyncio.gather(
                    *(
                        run_account(account_id, rt, market_open)
                        for account_id, rt in self.multi_account.runtimes().items()
                    )
                )
                await asyncio.sleep(3)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(f"Protection fallback watcher error: {exc}")
                await asyncio.sleep(3)

    async def _scheduled_alerts(self):
        ist = pytz.timezone("Asia/Kolkata")
        logger.info("Market Alert Scheduler Started.")
        while not self._stop.is_set():
            try:
                if not self._is_broker_window_open_ist():
                    await asyncio.sleep(30)
                    continue
                now = datetime.datetime.now(ist)
                current_time = now.strftime("%H:%M")
                if current_time in ["14:45", "15:15"]:
                    total_active = 0
                    body_lines = []
                    for account_id, rt in self.multi_account.runtimes().items():
                        active_trades = await asyncio.to_thread(rt.trader._load_active_trades)
                        total_active += len(active_trades)
                        if active_trades:
                            trades_list = "\n".join([f"🔹 {s}" for s in active_trades.keys()])
                            body_lines.append(f"[{account_id}] {len(active_trades)} active:\n{trades_list}")
                    body = (
                        "\n\n".join(body_lines)
                        if body_lines
                        else "No active trades currently open across all accounts. All clear! ✅"
                    )
                    await self.notifier.send_alert(f"MARKET ALERT ({current_time} IST)", body)
                    logger.info(f"Pushed Bot Notification for {current_time}.")
                    await asyncio.sleep(61)
                await asyncio.sleep(30)
            except Exception as e:
                logger.error(f"Alert Scheduler Error: {str(e)}")
                await asyncio.sleep(60)

    async def _vol_sl_scheduler(self):
        if not Config.VOL_SL_SCHEDULE_ENABLED:
            return
        interval = max(10, Config.VOL_SL_SCHEDULE_POLL_SEC)
        logger.info(f"Volatility SL scheduler started (every {interval}s, IST widen/restore).")
        while not self._stop.is_set():
            try:
                await asyncio.sleep(interval)
                if not self.multi_account.any_active():
                    continue
                if not self._is_broker_window_open_ist():
                    continue
                for account_id, rt in self.multi_account.runtimes().items():
                    lines = await asyncio.to_thread(rt.trader.run_volatility_sl_schedule_tick)
                    for line in lines:
                        logger.info(f"[VOL_SL][{account_id}] {line}")
                        try:
                            await self.notifier.send(f"[{account_id}] {line}")
                        except Exception as notify_err:
                            logger.error(f"VOL_SL notify error: {notify_err}")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"VOL_SL scheduler error: {e}")
                await asyncio.sleep(interval)

    async def _eod_summary_scheduler(self):
        if not Config.EOD_SUMMARY_ENABLED:
            return
        interval = max(10, Config.EOD_SUMMARY_POLL_SEC)
        logger.info(f"EOD summary scheduler started (every {interval}s).")
        while not self._stop.is_set():
            try:
                await asyncio.sleep(interval)
                if not self._is_broker_window_open_ist():
                    continue
                parts = []
                compact = len(self.multi_account.runtimes()) > 1
                for account_id, rt in self.multi_account.runtimes().items():
                    msg = await asyncio.to_thread(rt.trader.run_eod_summary_tick)
                    if msg:
                        if compact and str(msg).startswith("📊"):
                            msg = await asyncio.to_thread(
                                rt.trader._build_profit_summary_text,
                                "day",
                                compact=True,
                                include_header=False,
                            )
                        parts.append(f"[{account_id}]\n{msg}")
                if parts:
                    logger.info("[EOD] Sending end-of-day summary alert.")
                    await self.notifier.send_alert("Market Closing Summary", "\n\n".join(parts))
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"EOD summary scheduler error: {e}")
                await asyncio.sleep(interval)

    async def _single_lot_trail_watcher(self):
        # Stay alive when trail starts OFF so TRAIL ON can take effect without a restart.
        logger.info("SL trail watcher started.")
        while not self._stop.is_set():
            try:
                interval = max(3, int(Config.SINGLE_LOT_TRAIL_POLL_SEC))
                await asyncio.sleep(interval)
                if not self._is_broker_window_open_ist():
                    continue
                await self._run_multi_target_trail_now()
                await self._run_single_lot_trail_now()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"Single-lot trail watcher error: {e}")

    async def _run_multi_target_trail_now(self):
        """Multi-lot trades trail even when the 1-lot trail is switched off."""
        for account_id, rt in self.multi_account.runtimes().items():
            alerts = await asyncio.to_thread(rt.trader.run_multi_target_trail_tick)
            for alert in alerts or []:
                try:
                    await self.notifier.send(f"Multi-lot trail [{account_id}]\n\n{alert}")
                except Exception as notify_err:
                    logger.error(f"Multi-lot trail notify error: {notify_err}")

    async def _run_single_lot_trail_now(self):
        if not Config.SINGLE_LOT_TRAIL_ENABLED or not Config.MULTI_TARGET_ENABLED:
            return
        if not self._is_broker_window_open_ist():
            return
        for account_id, rt in self.multi_account.runtimes().items():
            alerts = await asyncio.to_thread(rt.trader.run_single_lot_trail_tick)
            for alert in alerts or []:
                try:
                    await self.notifier.send(f"1-lot trail [{account_id}]\n\n{alert}")
                except Exception as notify_err:
                    logger.error(f"Single-lot trail notify error: {notify_err}")

    async def _active_trade_reconciler(self):
        if not Config.ACTIVE_RECONCILE_ENABLED:
            return
        interval = max(10, Config.ACTIVE_RECONCILE_POLL_SEC)
        logger.info(f"Active trade reconciler started (every {interval}s).")
        idle_backfill: dict[str, float] = {}
        while not self._stop.is_set():
            try:
                await asyncio.sleep(interval)
                if not self._is_broker_window_open_ist():
                    continue
                for account_id, rt in self.multi_account.runtimes().items():
                    active_trades = await asyncio.to_thread(rt.trader._load_active_trades)
                    active_count = len(active_trades)
                    if active_count:
                        logger.info(f"[RECONCILE][{account_id}] Polling broker for {active_count} active trade(s)...")
                    else:
                        # Pending exit prices still need backfilling after the last trade closes.
                        now = time.monotonic()
                        last = idle_backfill.get(account_id)
                        if last is not None and now - last < 300:
                            continue
                        idle_backfill[account_id] = now
                    stats = await asyncio.to_thread(rt.trader.maintain_active_trades, include_rearm=False)
                    if stats.get("removed"):
                        logger.info(
                            f"[RECONCILE][{account_id}] Maintenance result: active={stats.get('active', 0)} "
                            f"removed={stats.get('removed', 0)} rearmed={stats.get('rearmed', 0)}"
                        )
                    for alert in (stats.get("alerts") or []):
                        try:
                            await self.notifier.send(f"Protection Maintenance [{account_id}]\n\n{alert}")
                        except Exception as notify_err:
                            logger.error(f"Active maintenance alert notify error: {notify_err}")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"Active trade reconciler error: {e}")

    async def _auto_rearm_scheduler(self):
        if not Config.AUTO_REARM_PROTECTION:
            return
        interval = max(10, Config.AUTO_REARM_POLL_SEC)
        logger.info(f"Auto re-arm scheduler started (every {interval}s).")
        while not self._stop.is_set():
            try:
                await asyncio.sleep(interval)
                if not self.multi_account.any_active():
                    continue
                if not self._is_broker_window_open_ist():
                    continue
                for account_id, rt in self.multi_account.runtimes().items():
                    active_trades = await asyncio.to_thread(rt.trader._load_active_trades)
                    if not active_trades:
                        continue
                    logger.debug(f"[REARM][{account_id}] Polling broker for {len(active_trades)} active trade(s)...")
                    stats = await asyncio.to_thread(rt.trader.run_auto_rearm_protection_tick)
                    if stats.get("rearmed"):
                        logger.info(
                            f"[REARM][{account_id}] Maintenance result: active={stats.get('active', 0)} "
                            f"rearmed={stats.get('rearmed', 0)}"
                        )
                    for alert in (stats.get("alerts") or []):
                        try:
                            await self.notifier.send(f"Protection Maintenance [{account_id}]\n\n{alert}")
                        except Exception as notify_err:
                            logger.error(f"Auto re-arm alert notify error: {notify_err}")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"Auto re-arm scheduler error: {e}")

    async def _management_queue_watcher(self):
        if not Config.MGMT_QUEUE_ENABLED:
            return
        interval = max(5, Config.MGMT_QUEUE_POLL_SEC)
        logger.info(f"Management queue watcher started (every {interval}s).")
        while not self._stop.is_set():
            try:
                await asyncio.sleep(interval)
                if not self.multi_account.any_active():
                    continue
                if not self._is_broker_window_open_ist():
                    continue
                for account_id, rt in self.multi_account.runtimes().items():
                    messages = await asyncio.to_thread(rt.trader.process_management_queue)
                    for msg in messages:
                        logger.info(f"[MGMT_QUEUE][{account_id}] {msg}")
                        try:
                            await self.notifier.send(f"Management Queue [{account_id}]\n\n{msg}")
                        except Exception as notify_err:
                            logger.error(f"Management queue notify error: {notify_err}")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"Management queue watcher error: {e}")
                await asyncio.sleep(interval)

    async def _groww_auth_watcher(self):
        """
        Keep probing Groww readiness in background so the bot can start before
        daily manual approval/IP readiness and recover automatically when ready.
        """
        interval = max(15, int(getattr(Config, "GROWW_AUTH_POLL_SEC", 60)))
        logger.info(f"Groww auth watcher started (every {interval}s).")
        while not self._stop.is_set():
            try:
                await asyncio.sleep(interval)
                if not self._is_broker_window_open_ist():
                    continue
                for account_id, rt in self.multi_account.runtimes().items():
                    conn_ok = await asyncio.to_thread(rt.trader.check_connection, log_fail=False)
                    trade_ok = await asyncio.to_thread(rt.trader.check_trading_access, log_fail=False) if conn_ok else False
                    ready = bool(conn_ok and trade_ok)
                    prev = self._groww_ready_last_state.get(account_id, None)
                    if prev is None:
                        self._groww_ready_last_state[account_id] = ready
                        if not ready:
                            await self.notifier.send(
                                f"⚠️ Groww not ready yet for [{account_id}]. Bot is running and will retry automatically."
                            )
                        continue
                    if ready == prev:
                        continue
                    self._groww_ready_last_state[account_id] = ready
                    if ready:
                        await self.notifier.send(
                            f"✅ Groww connection and trading access restored for [{account_id}]."
                        )
                        try:
                            boot_stats = await asyncio.to_thread(rt.trader.maintain_active_trades, include_rearm=False)
                            logger.info(
                                f"[GROWW][{account_id}] Post-recovery maintenance: active={boot_stats.get('active', 0)} "
                                f"removed={boot_stats.get('removed', 0)} rearmed={boot_stats.get('rearmed', 0)}"
                            )
                            for alert in (boot_stats.get("alerts") or []):
                                try:
                                    await self.notifier.send(f"Protection Maintenance [{account_id}]\n\n{alert}")
                                except Exception as notify_err:
                                    logger.error(f"Post-recovery maintenance alert notify error: {notify_err}")
                        except Exception as e:
                            logger.error(f"[GROWW][{account_id}] Post-recovery maintenance failed: {e}")
                    else:
                        await self.notifier.send(
                            f"⚠️ Groww became unavailable for [{account_id}]. Bot remains online and will keep retrying."
                        )
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"Groww auth watcher error: {e}")
                await asyncio.sleep(interval)

    # ------------------------------------------------------------------
    # Admin override handler
    # ------------------------------------------------------------------

    def _parse_override(self, text: str) -> str | None:
        """Returns override command key if text matches, else None."""
        t = re.sub(r"\s+", " ", str(text or "").strip().upper())
        # Accept bot-style slash commands: /status, /help, /pause@my_bot
        if t.startswith("/"):
            t = t[1:]
            if " " in t:
                first, rest = t.split(" ", 1)
            else:
                first, rest = t, ""
            if "@" in first:
                first = first.split("@", 1)[0]
            t = f"{first} {rest}".strip()
        # HELP accepts suffixes like "HELP SYMBOL", "HELP COMMANDS", etc.
        if t == "HELP" or t.startswith("HELP "):
            return "help"
        # Position sizing controls:
        # SIZING / SIZING MODE                            -> show modes and fixed lots
        # SIZING INDEX FIXED|RISK / SIZING STOCK ...      -> set per segment (until restart)
        # SIZING FIXED|RISK                               -> set both segments (until restart)
        # SIZING INDEX|STOCK LOTS <n> / SIZING LOTS <n>   -> set default fixed lots (saved)
        # SIZING <ACCOUNT_ID> INDEX|STOCK LOTS <n|DEFAULT>
        # SIZING <ACCOUNT_ID> LOTS <n|DEFAULT>
        if t in ("SIZING", "SIZING MODE", "POSITION SIZING", "POSITION_SIZING_MODE"):
            return "sizing_status"
        sizing_prefix = r"(?:SIZING|SIZING MODE|POSITION SIZING|POSITION_SIZING_MODE)"
        m = re.fullmatch(
            rf"{sizing_prefix}\s+(INDEX|STOCK)\s+LOTS\s+(\d+)",
            t,
        )
        if m:
            return f"sizing_lots:{m.group(1).lower()}:{int(m.group(2))}"
        m = re.fullmatch(
            rf"{sizing_prefix}\s+LOTS\s+(\d+)",
            t,
        )
        if m:
            return f"sizing_lots:all:{int(m.group(1))}"
        reserved_sizing_tokens = {
            "INDEX",
            "STOCK",
            "LOTS",
            "MODE",
            "FIXED",
            "RISK",
            "ALL",
        }
        m = re.fullmatch(
            rf"{sizing_prefix}\s+([A-Z0-9_-]+)\s+(INDEX|STOCK)\s+LOTS\s+(\d+|DEFAULT)",
            t,
        )
        if m and m.group(1) not in reserved_sizing_tokens:
            value = m.group(3)
            encoded = "DEFAULT" if value == "DEFAULT" else str(int(value))
            return f"sizing_acct_lots:{m.group(1)}:{m.group(2).lower()}:{encoded}"
        m = re.fullmatch(
            rf"{sizing_prefix}\s+([A-Z0-9_-]+)\s+LOTS\s+(\d+|DEFAULT)",
            t,
        )
        if m and m.group(1) not in reserved_sizing_tokens:
            value = m.group(2)
            encoded = "DEFAULT" if value == "DEFAULT" else str(int(value))
            return f"sizing_acct_lots:{m.group(1)}:all:{encoded}"
        m = re.fullmatch(
            rf"{sizing_prefix}\s+(INDEX|STOCK)\s+(FIXED|RISK)",
            t,
        )
        if m:
            return f"sizing_{m.group(1).lower()}_{m.group(2).lower()}"
        m = re.fullmatch(
            rf"{sizing_prefix}\s+(FIXED|RISK)",
            t,
        )
        if m:
            return f"sizing_all_{m.group(1).lower()}"
        # New-entry cutoff (runtime + persist). Management is not gated.
        # CUTOFF / CUTOFF STATUS                 -> show cutoff
        # CUTOFF ON|OFF                          -> enable or disable
        # CUTOFF 15:15                           -> set new-entry cutoff
        # CUTOFF FILL 15:20                      -> set queued-fill deadline
        if t in ("CUTOFF", "CUTOFF STATUS", "NEW ENTRY CUTOFF", "ENTRY CUTOFF"):
            return "cutoff_status"
        m = re.fullmatch(r"(?:CUTOFF|NEW ENTRY CUTOFF|ENTRY CUTOFF)\s+(ON|OFF|TRUE|FALSE|ENABLE|DISABLE)", t)
        if m:
            enabled = m.group(1) in ("ON", "TRUE", "ENABLE")
            return f"cutoff_{'on' if enabled else 'off'}"
        m = re.fullmatch(r"(?:CUTOFF|NEW ENTRY CUTOFF|ENTRY CUTOFF)\s+FILL\s+(\d{1,2}:\d{2})", t)
        if m:
            return f"cutoff_fill:{m.group(1)}"
        m = re.fullmatch(r"(?:CUTOFF|NEW ENTRY CUTOFF|ENTRY CUTOFF)\s+(\d{1,2}:\d{2})", t)
        if m:
            return f"cutoff_set:{m.group(1)}"
        # F&O entry gates (runtime + persist):
        # FNO / TRADE SCOPE                         -> show current gates
        # FNO INDEX ON|OFF / TRADES STOCK OFF       -> set one segment
        # FNO ALL ON / FNO NONE                     -> both segments
        if t in ("FNO", "FNO STATUS", "TRADE SCOPE", "TRADES FNO", "FNO TRADES"):
            return "fno_status"
        m = re.fullmatch(
            r"(?:FNO|TRADES|TRADE SCOPE|SCOPE)\s+(INDEX|STOCK)\s+"
            r"(ON|OFF|TRUE|FALSE|ENABLE|DISABLE|ENABLED|DISABLED)",
            t,
        )
        if m:
            enabled = m.group(2) in ("ON", "TRUE", "ENABLE", "ENABLED")
            return f"fno_{m.group(1).lower()}_{'on' if enabled else 'off'}"
        m = re.fullmatch(r"(?:FNO|TRADES|TRADE SCOPE|SCOPE)\s+(ALL|BOTH)(?:\s+ON)?", t)
        if m:
            return "fno_all_on"
        m = re.fullmatch(
            r"(?:FNO|TRADES|TRADE SCOPE|SCOPE)\s+(NONE|ALL OFF|BOTH OFF)",
            t,
        )
        if m:
            return "fno_none"
        m = re.fullmatch(r"(ENABLE|DISABLE)\s+(INDEX|STOCK|ALL|BOTH)", t)
        if m:
            turning_on = m.group(1) == "ENABLE"
            scope = m.group(2)
            if scope in ("ALL", "BOTH"):
                return "fno_all_on" if turning_on else "fno_none"
            return f"fno_{scope.lower()}_{'on' if turning_on else 'off'}"
        # 1-lot trail and multi-lot target splits (saved):
        # TRAIL / SPLIT                         -> show current policy
        # TRAIL ON|OFF                          -> enable or book 1-lot at T1
        # SPLIT 2 20:80 / SPLIT 3 10:20:70      -> set lot ratios
        if t in (
            "TRAIL",
            "TRAIL STATUS",
            "1 LOT TRAIL",
            "SINGLE LOT TRAIL",
            "SPLIT",
            "SPLIT STATUS",
            "TARGET SPLIT",
            "TARGET POLICY",
        ):
            return "target_policy_status"
        m = re.fullmatch(
            r"(?:1\s+LOT\s+TRAIL|SINGLE\s+LOT\s+TRAIL|TRAIL)\s+"
            r"(ON|OFF|TRUE|FALSE|ENABLE|DISABLE|ENABLED|DISABLED)",
            t,
        )
        if m:
            enabled = m.group(1) in ("ON", "TRUE", "ENABLE", "ENABLED")
            return "trail_on" if enabled else "trail_off"
        m = re.fullmatch(
            r"(?:TARGET\s+)?SPLIT\s+([23])\s+(.+)",
            t,
        )
        if m:
            return f"split_set:{m.group(1)}:{m.group(2).replace(' ', ':')}"
        if t.startswith("TRAIL ") or t.startswith("SPLIT ") or t.startswith("TARGET SPLIT "):
            return "target_policy_usage"
        # Admin fast exits:
        # - EXIT <TRADING_SYMBOL> : close one position
        # - EXIT ALL              : close every active position
        if t == "EXIT ALL":
            return "exit_all_positions"
        m_exit_symbol = re.fullmatch(r"EXIT\s+([A-Z0-9]+)", t)
        if m_exit_symbol:
            return f"exit_symbol:{m_exit_symbol.group(1)}"
        m_tsl = re.fullmatch(r"TSL(?:\s+TO)?\s+(\d+(?:\.\d+)?)\s+([A-Z0-9]+)", t)
        if m_tsl:
            return f"admin_tsl:{m_tsl.group(2).upper()}:{m_tsl.group(1)}"
        m_ut = re.fullmatch(
            r"(?:CHANGE\s+TARGET(?:\s+TO)?|TARGET)\s+(\d+(?:\.\d+)?)\s+([A-Z0-9]+)",
            t,
        )
        if m_ut:
            return f"admin_target:{m_ut.group(2).upper()}:{m_ut.group(1)}"
        if t in ("PROGRESS", "PROGRESS ALL", "SL PROGRESS", "SL PROGRESS ALL"):
            return "progress_all"
        m_prog = re.fullmatch(r"(?:SL\s+)?PROGRESS\s+([A-Z0-9]+)", t)
        if m_prog and m_prog.group(1) != "ALL":
            return f"progress_symbol:{m_prog.group(1)}"
        # PROFIT SIGNAL <SYMBOL> — per-signal view for one trading symbol
        m_profit_sig = re.fullmatch(r"PROFIT\s+SIGNAL\s+([A-Z0-9]+)", t)
        if m_profit_sig:
            return f"profit_signal:{m_profit_sig.group(1)}"
        if t in ("PNL DIFF WEEK", "PROFIT DIFF WEEK", "BROKER DIFF WEEK"):
            return "pnl_diff_week"
        if t in ("PNL DIFF MONTH", "PROFIT DIFF MONTH", "BROKER DIFF MONTH"):
            return "pnl_diff_month"
        if t in ("VOLSL DROP", "VOL_SL DROP", "VOL SL DROP"):
            return "volsl_drop"
        if t in ("VOLSL REARM", "VOL_SL REARM", "VOL SL REARM"):
            return "volsl_rearm"
        if t in (
            "INVESTMENT",
            "CAPITAL",
            "ACCOUNT CAPITAL",
            "INVESTMENT STATUS",
            "CAPITAL STATUS",
        ):
            return "investment_status"
        if t in ("ACCOUNTS", "ACCOUNT", "ACCOUNT STATUS", "GROWW ACCOUNTS"):
            return "accounts_status"
        m_protection = re.fullmatch(
            r"PROTECTION\s+([A-Z0-9_-]+)(?:\s+(OCO|REGULAR))?", t
        )
        if m_protection:
            return f"protection_mode:{m_protection.group(1)}:{m_protection.group(2) or ''}"
        m_account_toggle = re.fullmatch(
            r"(?:ACCOUNT|ACCOUNTS|GROWW ACCOUNT)\s+(ENABLE|DISABLE|ON|OFF)\s+([A-Z0-9_-]+)",
            t,
        )
        if m_account_toggle:
            enabled = m_account_toggle.group(1) in ("ENABLE", "ON")
            return f"account_{'enable' if enabled else 'disable'}:{m_account_toggle.group(2)}"
        m_invest_all = re.fullmatch(
            r"(?:INVESTMENT|CAPITAL|ACCOUNT CAPITAL)\s+(\d+(?:\.\d+)?)",
            t,
        )
        if m_invest_all:
            return f"investment_set_all:{m_invest_all.group(1)}"
        m_invest_one = re.fullmatch(
            r"(?:INVESTMENT|CAPITAL|ACCOUNT CAPITAL)\s+([A-Za-z0-9_-]+)\s+(\d+(?:\.\d+)?)",
            t,
        )
        if m_invest_one:
            return f"investment_set:{m_invest_one.group(1)}:{m_invest_one.group(2)}"
        if t in ("CHANNELS", "CHANNEL", "CHATS"):
            return "channels_status"
        m_signal_action = re.fullmatch(
            r"CHANNEL\s+SIGNAL\s+(ADD|REMOVE|DISABLE|ENABLE)\s+(-?\d+)",
            t,
        )
        if m_signal_action:
            return f"channel_signal_{m_signal_action.group(1).lower()}:{m_signal_action.group(2)}"
        m_signal_add = re.fullmatch(r"CHANNEL\s+SIGNAL\s+(-?\d+)", t)
        if m_signal_add:
            return f"channel_signal_add:{m_signal_add.group(1)}"
        m_channel = re.fullmatch(
            r"CHANNEL\s+(ALERTS|ALERT|COMMANDS|COMMAND)\s+(-?\d+)",
            t,
        )
        if m_channel:
            role = {
                "SIGNAL": "signal",
                "ALERTS": "alerts",
                "ALERT": "alerts",
                "COMMANDS": "commands",
                "COMMAND": "commands",
            }[m_channel.group(1)]
            return f"channel_set:{role}:{m_channel.group(2)}"
        for cmd in _OVERRIDE_COMMANDS:
            if t == cmd:
                return _OVERRIDE_COMMANDS[cmd]
        return None

    @staticmethod
    def _format_active_trades(active: dict) -> str:
        if not active:
            return "Active Trades\nNo active trades."

        lines = [f"Active Trades ({len(active)})"]
        for symbol, info in active.items():
            data = info if isinstance(info, dict) else {}
            side = str(data.get("entry_side", "BUY")).upper()
            qty = data.get("entry_qty", data.get("quantity", "-"))
            entry = data.get("entry_avg_price", data.get("entry_price", "-"))
            sl = data.get("sl_true", data.get("stop_loss", "-"))
            tgt = data.get("target", "-")
            label = broker_symbol(symbol) if is_book_key(symbol) else str(symbol)
            channel_note = f" | ch={channel_id_of(symbol)}" if is_book_key(symbol) else ""
            lines.append(
                f"- {label}{channel_note} | {side} | qty={qty} | entry={entry} | sl={sl} | tgt={tgt}"
            )
        return "\n".join(lines)

    @staticmethod
    def _format_multi_results(title: str, results: dict[str, str]) -> str:
        lines = [title]
        for account_id, msg in sorted(results.items()):
            lines.append(f"[{account_id}] {msg}")
        return "\n".join(lines)

    @staticmethod
    def _sizing_mode_note() -> str:
        return "Applies immediately for new entries. Mode is not saved and resets on restart."

    @staticmethod
    def _sizing_status_text() -> str:
        index_mode = str(Config.INDEX_POSITION_SIZING_MODE or "fixed").strip().lower()
        stock_mode = str(Config.STOCK_POSITION_SIZING_MODE or "fixed").strip().lower()
        return (
            "Position Sizing\n"
            f"Index: {index_mode}, fixed lots {int(Config.INDEX_ORDER_LOTS_COUNT)} "
            f"(max {int(Config.INDEX_MAX_LOTS)})\n"
            f"Stock: {stock_mode}, fixed lots {int(Config.STOCK_ORDER_LOTS_COUNT)} "
            f"(max {int(Config.STOCK_MAX_LOTS)})\n\n"
            "Use SIZING INDEX FIXED|RISK, SIZING STOCK FIXED|RISK, or SIZING FIXED|RISK (both).\n"
            "Use SIZING INDEX LOTS <n>, SIZING STOCK LOTS <n>, or SIZING LOTS <n> (both).\n"
            "Those lot counts are the default for every account without an override.\n"
            "Use SIZING <ACCOUNT_ID> INDEX|STOCK LOTS <n>, SIZING <ACCOUNT_ID> LOTS <n>,\n"
            "or SIZING <ACCOUNT_ID> LOTS DEFAULT to set or clear a per-account override.\n"
            "Lot counts are saved. Fixed/risk mode applies until restart."
        )

    @staticmethod
    def _cutoff_status_text(persist_note: str = "", extra: str = "") -> str:
        state = "ON" if Config.NEW_ENTRY_CUTOFF_ENABLED else "OFF"
        lines = [
            "New-entry cutoff",
            f"Enabled: {state}",
            f"No new entries after: {Config.cutoff_hhmm()} IST",
            f"Queued fills allowed until: {Config.fill_deadline_hhmm()} IST",
            "",
            "Use CUTOFF ON|OFF, CUTOFF HH:MM, or CUTOFF FILL HH:MM.",
            "Running trades are still managed until market close.",
        ]
        if persist_note:
            lines.append(persist_note)
        if extra:
            lines.append(extra)
        return "\n".join(lines)

    @staticmethod
    def _fno_status_text(persist_note: str = "", extra: str = "") -> str:
        index_on = "ON" if Config.INDEX_FNO_ENABLED else "OFF"
        stock_on = "ON" if Config.STOCK_FNO_ENABLED else "OFF"
        lines = [
            "F&O entry gates",
            f"Index: {index_on}",
            f"Stock: {stock_on}",
            "",
            "Use FNO INDEX ON|OFF, FNO STOCK ON|OFF, FNO ALL ON, or FNO NONE.",
            "Open positions are still managed when a segment is OFF.",
        ]
        if persist_note:
            lines.append(persist_note)
        if extra:
            lines.append(extra)
        return "\n".join(lines)

    @staticmethod
    def _target_policy_status_text() -> str:
        trail_on = "ON" if Config.SINGLE_LOT_TRAIL_ENABLED else "OFF"
        return (
            "Target policy\n"
            f"1-lot trail: {trail_on}\n"
            f"2-target split: {Config.TARGET_SPLIT_2}\n"
            f"3-target split: {Config.TARGET_SPLIT_3}\n\n"
            "Use TRAIL ON|OFF to change the 1-lot runner.\n"
            "Use SPLIT 2 <T1:T2> or SPLIT 3 <T1:T2:T3>. Ratios must sum to 100.\n"
            "Changes are saved and apply to new entries. Open trades keep their current OCO legs."
        )

    @staticmethod
    def _channels_status_text(note: str = "") -> str:
        alerts_id = Config.alerts_chat_id()
        command_id = Config.command_chat_id()
        lines = [
            "Telegram chats",
            "Signal channels:",
        ]
        channels = Config.signal_channels()
        if not channels:
            lines.append("- (none)")
        for channel in channels:
            state = "enabled" if channel.enabled else "disabled"
            lines.append(f"- {channel.chat_id} ({state})")
        lines.extend(
            [
                f"Alerts: {alerts_id}",
                f"Commands: {command_id}",
                f"Admin user: {Config.ADMIN_ID}",
                "",
                "CHANNEL SIGNAL ADD <id>",
                "CHANNEL SIGNAL REMOVE <id>",
                "CHANNEL SIGNAL DISABLE <id>",
                "CHANNEL SIGNAL ENABLE <id>",
                "CHANNEL SIGNAL <id> adds and enables that channel",
                "CHANNEL ALERTS <id>",
                "CHANNEL COMMANDS <id>",
            ]
        )
        lines.append("Commands are accepted only from the admin user in the command chat.")
        lines.append("Command replies go to the command chat and the alerts chat.")
        lines.append(
            "Signal channels receive alerts only when the same id is also the alerts chat."
        )
        if note:
            lines.append(note)
        return "\n".join(lines)

    async def _apply_fno_gates(self, *, index: bool | None = None, stock: bool | None = None):
        written = False
        if index is not None:
            Config.INDEX_FNO_ENABLED = bool(index)
            if env_file.persist_env_bool("INDEX_FNO_ENABLED", Config.INDEX_FNO_ENABLED):
                written = True
        if stock is not None:
            Config.STOCK_FNO_ENABLED = bool(stock)
            if env_file.persist_env_bool("STOCK_FNO_ENABLED", Config.STOCK_FNO_ENABLED):
                written = True
        gate_path = env_file.save_entry_gates(
            index_fno_enabled=Config.INDEX_FNO_ENABLED,
            stock_fno_enabled=Config.STOCK_FNO_ENABLED,
            cutoff_enabled=Config.NEW_ENTRY_CUTOFF_ENABLED,
            cutoff_ist=Config.cutoff_hhmm(),
            fill_deadline_ist=Config.fill_deadline_hhmm(),
        )
        persist_note = (
            f"Saved to {env_file.dotenv_path()} and {gate_path.name}."
            if written
            else f"Saved to {gate_path.name}."
        )
        extra_parts: list[str] = []
        if index is False or stock is False:
            for account_id, rt in self.multi_account.enabled_runtimes().items():
                msgs = await asyncio.to_thread(rt.trader.process_pending_queue)
                if msgs:
                    extra_parts.append(f"[{account_id}]\n" + "\n".join(msgs))
        extra = "\n".join(extra_parts)
        await self.notifier.send(self._fno_status_text(persist_note, extra))
        logger.info(
            f"[STAGE 1] F&O gates updated: index={Config.INDEX_FNO_ENABLED} "
            f"stock={Config.STOCK_FNO_ENABLED} persisted={written}"
        )

    async def _dispatch_admin_text(self, text: str) -> bool:
        """Run text as an admin command. Returns True when it matched a command."""
        if not str(text or "").strip():
            return False
        override = self._parse_override(text)
        if not override:
            return False
        logger.info(f"[STAGE 1] Admin override command: {override}")
        with self.notifier.mirror_command_replies():
            await self._handle_override(override)
        return True

    async def _handle_override(self, command: str):
        if command == "channels_status":
            await self.notifier.send(self._channels_status_text())
            return
        if command.startswith("channel_signal_"):
            kind, _, raw_id = command.partition(":")
            action = kind.removeprefix("channel_signal_")
            try:
                chat_id = int(raw_id.strip())
            except ValueError:
                await self.notifier.send("Invalid channel command.")
                return
            try:
                if action == "remove" and self.multi_account.channel_has_open_or_pending(chat_id):
                    await self.notifier.send(
                        f"Channel {chat_id} still has an open or pending trade. "
                        "Disable it, or remove it after those close."
                    )
                    return
                if action in ("add",):
                    note = Config.add_signal_channel(chat_id)
                elif action == "remove":
                    note = Config.remove_signal_channel(chat_id)
                elif action == "disable":
                    note = Config.set_signal_channel_enabled(chat_id, False)
                elif action == "enable":
                    note = Config.set_signal_channel_enabled(chat_id, True)
                else:
                    await self.notifier.send("Invalid channel command.")
                    return
            except ValueError as e:
                await self.notifier.send(f"Channel update failed: {e}")
                return
            await self.notifier.send(self._channels_status_text(note))
            logger.info(f"[STAGE 1] Signal channel {action} {chat_id}")
            if action in ("add", "enable"):
                await self._catch_up_signal_channel(chat_id)
            return
        if command.startswith("channel_set:"):
            parts = command.split(":", 2)
            if len(parts) < 3:
                await self.notifier.send("Invalid channel command.")
                return
            role = parts[1].strip().lower()
            try:
                chat_id = int(parts[2].strip())
                note = Config.set_telegram_chat(role, chat_id)
            except ValueError as e:
                await self.notifier.send(f"Channel update failed: {e}")
                return
            await self.notifier.send(self._channels_status_text(note))
            logger.info(f"[STAGE 1] Telegram {role} chat set to {chat_id}")
            return
        if command == "pause":
            self.multi_account.pause_all()
            await self.notifier.send_status("PAUSED", "Bot will ignore all signals until RESUME.")
        elif command == "resume":
            self.multi_account.resume_all()
            await self.notifier.send_status("ACTIVE", "Bot is now active and processing signals.")
        elif command == "kill":
            self.multi_account.kill_all()
            await self.notifier.send_status("KILLED", "Kill switch activated. Restart bot to reset.")
        elif command == "restart":
            await self.notifier.send(
                "Restart requested. Shutting down gracefully and starting a new bot process..."
            )
            request_graceful_restart()
            logger.info("[STAGE 1] Admin restart requested — graceful shutdown scheduled.")
        elif command == "status":
            index_fno = "ON" if Config.INDEX_FNO_ENABLED else "OFF"
            stock_fno = "ON" if Config.STOCK_FNO_ENABLED else "OFF"
            trail_on = "ON" if Config.SINGLE_LOT_TRAIL_ENABLED else "OFF"
            lines = [
                f"State: {self.multi_account.status_summary()}",
                f"Index F&O: {index_fno}",
                f"Stock F&O: {stock_fno}",
                (
                    f"New-entry cutoff: {'ON' if Config.NEW_ENTRY_CUTOFF_ENABLED else 'OFF'} "
                    f"after {Config.cutoff_hhmm()} IST, fills until {Config.fill_deadline_hhmm()} IST"
                ),
                f"1-lot trail: {trail_on}",
                f"Target splits: {Config.TARGET_SPLIT_2} / {Config.TARGET_SPLIT_3}",
            ]
            loaded = self.multi_account.runtimes()
            for account_id, rt in loaded.items():
                active = rt.trader._load_active_trades()
                pending = rt.trader._load_pending()
                pending_mgmt = rt.trader._load_pending_management()
                dry = "ON" if not rt.trader.execute_orders else "OFF"
                enabled = "ON" if rt.config.enabled else "OFF"
                lines.append(
                    f"[{account_id}] Enabled={enabled} DryRun={dry} Active={len(active)} Pending={len(pending)} MgmtPending={len(pending_mgmt)}"
                )
            for acc in self.multi_account.configured_accounts():
                if acc.account_id in loaded:
                    continue
                lines.append(
                    f"[{acc.account_id}] Enabled=OFF DryRun=n/a Active=0 Pending=0 MgmtPending=0"
                )
            detail = "\n".join(lines)
            await self.notifier.send_status(self.multi_account.status_summary(), detail)
        elif command == "investment_status":
            await self.notifier.send(self.multi_account.investment_summary())
        elif command == "accounts_status":
            await self.notifier.send(self.multi_account.accounts_summary())
        elif command.startswith("protection_mode:"):
            _, account_id, mode = command.split(":", 2)
            rt = next(
                (
                    runtime
                    for aid, runtime in self.multi_account.runtimes().items()
                    if str(aid).upper() == account_id.upper()
                ),
                None,
            )
            if rt is None:
                await self.notifier.send(f"Unknown account: {account_id}")
                return
            if mode:
                msg = await asyncio.to_thread(rt.trader.set_protection_mode, mode)
            else:
                current_mode = await asyncio.to_thread(rt.trader.protection_mode)
                msg = f"[{rt.trader.account_id}] Protection mode for new trades: {current_mode}"
            await self.notifier.send(msg)
        elif command.startswith("account_enable:") or command.startswith("account_disable:"):
            account_id = command.split(":", 1)[1].strip()
            enabled = command.startswith("account_enable:")
            try:
                msg = await asyncio.to_thread(
                    self.multi_account.set_account_enabled, account_id, enabled
                )
            except ValueError as e:
                await self.notifier.send(f"Account update failed: {e}")
                return
            await self.notifier.send(msg)
            logger.info(
                "[STAGE 1] Admin %s account [%s]",
                "enabled" if enabled else "disabled",
                account_id,
            )
        elif command.startswith("investment_set_all:"):
            try:
                amount = float(command.split(":", 1)[1])
            except ValueError:
                await self.notifier.send("Invalid investment amount.")
                return
            if amount <= 0:
                await self.notifier.send("Investment amount must be greater than zero.")
                return
            try:
                msg = self.multi_account.update_investment(amount)
            except ValueError as e:
                await self.notifier.send(f"Investment update failed: {e}")
                return
            await self.notifier.send(msg)
            logger.info(f"[STAGE 1] Admin investment updated for all accounts: INR {amount:,.0f}")
        elif command.startswith("investment_set:"):
            parts = command.split(":", 2)
            if len(parts) < 3:
                await self.notifier.send("Invalid investment command format.")
                return
            account_id = parts[1].strip()
            try:
                amount = float(parts[2])
            except ValueError:
                await self.notifier.send("Invalid investment amount.")
                return
            if amount <= 0:
                await self.notifier.send("Investment amount must be greater than zero.")
                return
            try:
                msg = self.multi_account.update_investment(amount, account_id=account_id)
            except ValueError as e:
                await self.notifier.send(f"Investment update failed: {e}")
                return
            await self.notifier.send(msg)
            logger.info(
                f"[STAGE 1] Admin investment updated for [{account_id}]: INR {amount:,.0f}"
            )
        elif command == "sizing_status":
            text = self._sizing_status_text()
            try:
                extra = self.multi_account.fixed_lots_summary()
            except Exception:
                extra = ""
            await self.notifier.send(f"{text}\n\n{extra}".strip())
        elif command == "sizing_all_fixed":
            Config.INDEX_POSITION_SIZING_MODE = "fixed"
            Config.STOCK_POSITION_SIZING_MODE = "fixed"
            await self.notifier.send(
                "Position sizing set to fixed for index and stock.\n"
                + self._sizing_mode_note()
            )
        elif command == "sizing_all_risk":
            Config.INDEX_POSITION_SIZING_MODE = "risk"
            Config.STOCK_POSITION_SIZING_MODE = "risk"
            await self.notifier.send(
                "Position sizing set to risk for index and stock.\n"
                + self._sizing_mode_note()
            )
        elif command == "sizing_index_fixed":
            Config.INDEX_POSITION_SIZING_MODE = "fixed"
            await self.notifier.send("Index position sizing set to fixed.\n" + self._sizing_mode_note())
        elif command == "sizing_index_risk":
            Config.INDEX_POSITION_SIZING_MODE = "risk"
            await self.notifier.send("Index position sizing set to risk.\n" + self._sizing_mode_note())
        elif command == "sizing_stock_fixed":
            Config.STOCK_POSITION_SIZING_MODE = "fixed"
            await self.notifier.send("Stock position sizing set to fixed.\n" + self._sizing_mode_note())
        elif command == "sizing_stock_risk":
            Config.STOCK_POSITION_SIZING_MODE = "risk"
            await self.notifier.send("Stock position sizing set to risk.\n" + self._sizing_mode_note())
        elif command.startswith("sizing_lots:"):
            parts = command.split(":")
            if len(parts) != 3:
                await self.notifier.send("Invalid lot count command.")
                return
            scope, raw_count = parts[1], parts[2]
            try:
                count = int(raw_count)
            except ValueError:
                await self.notifier.send("Invalid lot count.")
                return
            try:
                if scope == "all":
                    note = Config.set_fixed_lots(index=count, stock=count)
                elif scope == "index":
                    note = Config.set_fixed_lots(index=count)
                elif scope == "stock":
                    note = Config.set_fixed_lots(stock=count)
                else:
                    await self.notifier.send("Invalid lot count command.")
                    return
            except ValueError as e:
                await self.notifier.send(str(e))
                return
            override_ids = []
            try:
                override_ids = self.multi_account.accounts_with_fixed_lot_overrides()
            except Exception:
                override_ids = []
            if override_ids:
                note = (
                    f"{note}\nAccounts with a per-account override keep their own lots: "
                    + ", ".join(override_ids)
                    + "."
                )
            await self.notifier.send(note)
            logger.info(f"[STAGE 1] Fixed lots updated: {note.replace(chr(10), ' | ')}")
        elif command.startswith("sizing_acct_lots:"):
            parts = command.split(":")
            if len(parts) != 4:
                await self.notifier.send("Invalid account lot count command.")
                return
            account_id, scope, raw_count = parts[1], parts[2], parts[3]
            clear = raw_count == "DEFAULT"
            count = None
            if not clear:
                try:
                    count = int(raw_count)
                except ValueError:
                    await self.notifier.send("Invalid lot count.")
                    return
            try:
                if scope == "all":
                    note = self.multi_account.update_fixed_lots(
                        account_id,
                        index=count,
                        stock=count,
                        clear_index=clear,
                        clear_stock=clear,
                    )
                elif scope == "index":
                    note = self.multi_account.update_fixed_lots(
                        account_id,
                        index=count,
                        clear_index=clear,
                    )
                elif scope == "stock":
                    note = self.multi_account.update_fixed_lots(
                        account_id,
                        stock=count,
                        clear_stock=clear,
                    )
                else:
                    await self.notifier.send("Invalid account lot count command.")
                    return
            except ValueError as e:
                await self.notifier.send(str(e))
                return
            await self.notifier.send(note)
            logger.info(
                f"[STAGE 1] Account fixed lots updated for [{account_id}]: "
                f"{note.replace(chr(10), ' | ')}"
            )
        elif command == "target_policy_status":
            await self.notifier.send(self._target_policy_status_text())
        elif command == "target_policy_usage":
            await self.notifier.send(self._target_policy_status_text())
        elif command == "trail_on":
            try:
                note = Config.set_target_policy(single_lot_trail_enabled=True)
            except ValueError as e:
                await self.notifier.send(str(e))
                return
            await self.notifier.send(note)
            logger.info("[STAGE 1] 1-lot trail enabled.")
        elif command == "trail_off":
            try:
                note = Config.set_target_policy(single_lot_trail_enabled=False)
            except ValueError as e:
                await self.notifier.send(str(e))
                return
            await self.notifier.send(note)
            logger.info("[STAGE 1] 1-lot trail disabled.")
        elif command.startswith("split_set:"):
            parts = command.split(":", 2)
            if len(parts) != 3 or parts[1] not in ("2", "3"):
                await self.notifier.send(self._target_policy_status_text())
                return
            raw_split = parts[2].replace(":", " ")
            try:
                if parts[1] == "2":
                    note = Config.set_target_policy(target_split_2=raw_split)
                else:
                    note = Config.set_target_policy(target_split_3=raw_split)
            except ValueError as e:
                await self.notifier.send(str(e))
                return
            await self.notifier.send(note)
            logger.info(f"[STAGE 1] Target split updated: {note.replace(chr(10), ' | ')}")
        elif command == "cutoff_status":
            await self.notifier.send(self._cutoff_status_text())
        elif command in ("cutoff_on", "cutoff_off"):
            try:
                note = Config.set_new_entry_cutoff(enabled=command == "cutoff_on")
            except ValueError as e:
                await self.notifier.send(str(e))
                return
            extra = ""
            if command == "cutoff_on":
                extra_parts: list[str] = []
                for account_id, rt in self.multi_account.enabled_runtimes().items():
                    msgs = await asyncio.to_thread(rt.trader.process_pending_queue)
                    if msgs:
                        extra_parts.append(f"[{account_id}]\n" + "\n".join(msgs))
                extra = "\n".join(extra_parts)
            await self.notifier.send(self._cutoff_status_text(note, extra) if extra else note)
            logger.info(
                f"[STAGE 1] New-entry cutoff {'enabled' if command == 'cutoff_on' else 'disabled'}."
            )
        elif command.startswith("cutoff_set:"):
            raw = command.split(":", 1)[1]
            try:
                note = Config.set_new_entry_cutoff(cutoff_ist=raw)
            except ValueError as e:
                await self.notifier.send(str(e))
                return
            await self.notifier.send(note)
            logger.info(f"[STAGE 1] New-entry cutoff set to {raw} IST.")
        elif command.startswith("cutoff_fill:"):
            raw = command.split(":", 1)[1]
            try:
                note = Config.set_new_entry_cutoff(fill_deadline_ist=raw)
            except ValueError as e:
                await self.notifier.send(str(e))
                return
            await self.notifier.send(note)
            logger.info(f"[STAGE 1] Queued-entry fill deadline set to {raw} IST.")
        elif command == "fno_status":
            await self.notifier.send(self._fno_status_text())
        elif command == "fno_index_on":
            await self._apply_fno_gates(index=True)
        elif command == "fno_index_off":
            await self._apply_fno_gates(index=False)
        elif command == "fno_stock_on":
            await self._apply_fno_gates(stock=True)
        elif command == "fno_stock_off":
            await self._apply_fno_gates(stock=False)
        elif command == "fno_all_on":
            await self._apply_fno_gates(index=True, stock=True)
        elif command == "fno_none":
            await self._apply_fno_gates(index=False, stock=False)
        elif command == "trades":
            parts = []
            for account_id, rt in self.multi_account.runtimes().items():
                active = rt.trader._load_active_trades()
                parts.append(f"[{account_id}]\n{self._format_active_trades(active)}")
            await self.notifier.send("\n\n".join(parts))
        elif command == "exit_all_positions":
            out = []
            total = 0
            for account_id, rt in self.multi_account.runtimes().items():
                active = rt.trader._load_active_trades()
                symbols = [str(s) for s in active.keys() if str(s)]
                if not symbols:
                    out.append(f"[{account_id}] no active trades.")
                    continue
                for symbol in symbols:
                    payload = {
                        "action": "EXIT_ALL",
                        "stock": symbol,
                        "trading_symbol": symbol,
                        "entry_range": [0, 0],
                        "buy_range_min": 0.0,
                        "buy_range_max": 0.0,
                        "stop_loss": 0,
                        "target": 0,
                        "is_trade": True,
                    }
                    msg = await asyncio.to_thread(rt.trader.execute_trade, payload)
                    out.append(f"[{account_id}] {symbol}: {msg}")
                    total += 1
            await self.notifier.send(
                "EXIT ALL completed\n"
                f"Processed {total} active trade(s).\n\n" + "\n".join(out)
            )
        elif command.startswith("exit_symbol:"):
            symbol = command.split(":", 1)[1].strip().upper()
            out = []
            for account_id, rt in self.multi_account.runtimes().items():
                payload = {
                    "action": "EXIT_ALL",
                    "stock": symbol,
                    "trading_symbol": symbol,
                    "entry_range": [0, 0],
                    "buy_range_min": 0.0,
                    "buy_range_max": 0.0,
                    "stop_loss": 0,
                    "target": 0,
                    "is_trade": True,
                }
                msg = await asyncio.to_thread(rt.trader.execute_trade, payload)
                out.append(f"[{account_id}] {msg}")
            await self.notifier.send(f"EXIT {symbol}\n\n" + "\n".join(out))
        elif command.startswith("admin_tsl:"):
            parts = command.split(":", 2)
            if len(parts) < 3:
                await self.notifier.send("⚠️ TSL: invalid command format.")
                return
            sym = parts[1].strip().upper()
            try:
                slv = float(parts[2].strip())
            except ValueError:
                await self.notifier.send(f"⚠️ TSL: invalid price {parts[2]!r}.")
                return
            logger.info(f"[STAGE 1] Admin override: TSL {sym} @ {slv}")
            payload = {
                "action": "TRAIL_SL",
                "stock": sym,
                "trading_symbol": sym,
                "entry_range": [0, 0],
                "buy_range_min": 0.0,
                "buy_range_max": 0.0,
                "stop_loss": slv,
                "target": 0,
                "is_trade": True,
            }
            out = []
            for account_id, rt in self.multi_account.runtimes().items():
                msg = await asyncio.to_thread(rt.trader.execute_trade, payload)
                out.append(f"[{account_id}] {msg}")
            await self.notifier.send(f"TSL {sym} @ {slv}\n\n" + "\n".join(out))
        elif command.startswith("admin_target:"):
            parts = command.split(":", 2)
            if len(parts) < 3:
                await self.notifier.send("⚠️ TARGET: invalid command format.")
                return
            sym = parts[1].strip().upper()
            try:
                tgt = float(parts[2].strip())
            except ValueError:
                await self.notifier.send(f"⚠️ TARGET: invalid price {parts[2]!r}.")
                return
            logger.info(f"[STAGE 1] Admin override: TARGET {sym} @ {tgt}")
            payload = {
                "action": "UPDATE_TGT",
                "stock": sym,
                "trading_symbol": sym,
                "entry_range": [0, 0],
                "buy_range_min": 0.0,
                "buy_range_max": 0.0,
                "stop_loss": 0,
                "target": tgt,
                "target_leg_index": 0,
                "is_trade": True,
            }
            out = []
            for account_id, rt in self.multi_account.runtimes().items():
                msg = await asyncio.to_thread(rt.trader.execute_trade, payload)
                out.append(f"[{account_id}] {msg}")
            await self.notifier.send(f"TARGET {sym} @ {tgt}\n\n" + "\n".join(out))
        elif command == "rearm":
            out = []
            for account_id, rt in self.multi_account.runtimes().items():
                msg = await asyncio.to_thread(rt.trader.admin_rearm_protection_for_active_trades)
                out.append(f"[{account_id}] {msg}")
            await self.notifier.send("\n".join(out))
        elif command == "progress_all":
            logger.info("[STAGE 1] Admin override command: PROGRESS (all active trades)")
            out = []
            for account_id, rt in self.multi_account.runtimes().items():
                msg = await asyncio.to_thread(rt.trader.admin_sync_target_progression, None)
                out.append(f"[{account_id}] {msg}")
            await self.notifier.send("\n\n".join(out))
        elif command.startswith("progress_symbol:"):
            sym = command.split(":", 1)[1].strip()
            logger.info(f"[STAGE 1] Admin override command: PROGRESS {sym}")
            out = []
            for account_id, rt in self.multi_account.runtimes().items():
                msg = await asyncio.to_thread(rt.trader.admin_sync_target_progression, sym)
                out.append(f"[{account_id}] {msg}")
            await self.notifier.send("\n".join(out))
        elif command == "volsl_drop":
            logger.info("[STAGE 1] Admin override command: VOLSL DROP")
            parts = []
            for account_id, rt in self.multi_account.runtimes().items():
                lines = await asyncio.to_thread(
                    lambda r=rt: r.trader.run_volatility_sl_schedule_tick(admin_drop=True)
                )
                msg = (
                    "\n".join(lines)
                    if lines
                    else "ℹ️ VOLSL DROP: no eligible active trades (need OCO ids and open broker qty)."
                )
                parts.append(f"[{account_id}] {msg}")
            msg = "\n".join(parts)
            await self.notifier.send(msg)
        elif command == "volsl_rearm":
            logger.info("[STAGE 1] Admin override command: VOLSL REARM")
            parts = []
            for account_id, rt in self.multi_account.runtimes().items():
                lines = await asyncio.to_thread(
                    lambda r=rt: r.trader.run_volatility_sl_schedule_tick(admin_rearm=True)
                )
                msg = (
                    "\n".join(lines)
                    if lines
                    else "ℹ️ VOLSL REARM: no eligible active trades (need open broker qty and sl_true > 0)."
                )
                parts.append(f"[{account_id}] {msg}")
            msg = "\n".join(parts)
            await self.notifier.send(msg)
        elif command in ("profit_day", "profit_week", "profit_month"):
            period = {
                "profit_day": "day",
                "profit_week": "week",
                "profit_month": "month",
            }[command]
            parts = []
            compact = len(self.multi_account.runtimes()) > 1
            for account_id, rt in self.multi_account.runtimes().items():
                try:
                    await asyncio.to_thread(
                        rt.trader.maintain_active_trades, include_rearm=False
                    )
                except Exception as e:
                    logger.warning(
                        f"[PROFIT][{account_id}] Pre-summary reconcile failed: {e}"
                    )
                msg = await asyncio.to_thread(
                    rt.trader._build_profit_summary_text,
                    period,
                    compact=compact,
                    include_header=not compact,
                )
                parts.append(f"[{account_id}]\n{msg}")
            title = {
                "profit_day": "Trading P&L — Day",
                "profit_week": "Trading P&L — Week",
                "profit_month": "Trading P&L — Month",
            }[command]
            await self.notifier.send_alert(title, "\n\n".join(parts))
        elif command in ("pnl_diff", "pnl_diff_week", "pnl_diff_month"):
            period = {
                "pnl_diff": "day",
                "pnl_diff_week": "week",
                "pnl_diff_month": "month",
            }[command]
            parts = []
            for account_id, rt in self.multi_account.runtimes().items():
                msg = await asyncio.to_thread(
                    rt.trader.build_broker_local_diff_text, period
                )
                parts.append(f"[{account_id}]\n{msg}")
            await self.notifier.send_alert("Broker vs Local P&L Diff", "\n\n".join(parts))
        elif command.startswith("profit_signal:"):
            sym = command.split(":", 1)[1].strip().upper()
            parts = []
            compact = len(self.multi_account.runtimes()) > 1
            for account_id, rt in self.multi_account.runtimes().items():
                msg = await asyncio.to_thread(
                    rt.trader._build_profit_summary_text,
                    "signal",
                    symbol_filter=sym,
                    compact=compact,
                    include_header=not compact,
                )
                parts.append(f"[{account_id}]\n{msg}")
            await self.notifier.send_alert(f"Signal P&L — {sym}", "\n\n".join(parts))
        elif command == "help":
            for text in _help_command_texts():
                await self.notifier.send(text)
        elif command == "dryrun_on":
            for _account_id, rt in self.multi_account.runtimes().items():
                rt.trader.execute_orders = False
            await self.notifier.send(
                "DRY RUN enabled. Entry BUY/SELL (market/limit) are not placed. "
                "LTP/quotes still use Groww if configured. EXIT/trail/target use the broker only "
                "for positions opened with a real order id; simulated trades stay local-only."
            )
        elif command == "dryrun_off":
            for _account_id, rt in self.multi_account.runtimes().items():
                rt.trader.execute_orders = True
            await self.notifier.send("DRY RUN disabled. LIVE entry orders are now active.")
        elif command == "queue":
            parts = []
            for account_id, rt in self.multi_account.runtimes().items():
                detail = await asyncio.to_thread(rt.trader.describe_pending_queue)
                parts.append(f"[{account_id}]\n{detail}")
            await self.notifier.send("Queue\n\n" + "\n\n".join(parts) if parts else "Queue\nNo accounts loaded.")
        elif command == "clear_pending":
            parts = []
            total_removed = 0
            for account_id, rt in self.multi_account.runtimes().items():
                before = await asyncio.to_thread(rt.trader._load_pending)
                symbols = []
                for item in before or []:
                    if not isinstance(item, dict):
                        continue
                    symbol = rt.trader._pending_item_display_symbol(item)
                    if symbol:
                        symbols.append(symbol)
                removed = await asyncio.to_thread(rt.trader.clear_pending_entries)
                total_removed += int(removed or 0)
                shown = ", ".join(symbols) if symbols else "none"
                parts.append(f"[{account_id}] removed={removed} | {shown}")
            await self.notifier.send(
                "Pending entry queue cleared\n"
                f"Removed {total_removed} queued item(s).\n"
                + "\n".join(parts)
                + "\nManagement retries were left in place."
            )
            logger.info(f"[STAGE 1] Admin clear_pending executed: removed={total_removed}")

    async def _collect_reply_chain_parent_text(self, event) -> str:
        """
        Walk Telegram reply ancestors (immediate parent first) so nested
        updates like TARGET 3 → TARGET 2 → original BUY still see the contract.
        """
        texts: list[str] = []
        current = event
        for depth in range(REPLY_CHAIN_MAX_DEPTH):
            try:
                reply_msg = await current.get_reply_message()
            except Exception as e:
                logger.debug(f"[STAGE 1] Reply-chain walk stopped at depth={depth}: {e}")
                break
            if not reply_msg:
                break
            texts.append(str(getattr(reply_msg, "raw_text", None) or ""))
            current = reply_msg
        parent_text = collapse_reply_ancestor_texts(texts)
        if len(texts) > 1:
            logger.info(
                f"[STAGE 1] Reply chain walked {len(texts)} ancestor(s); "
                f"parent_len={len(parent_text)}"
            )
        return parent_text

    # ------------------------------------------------------------------
    # Main signal handler
    # ------------------------------------------------------------------

    @staticmethod
    def _is_channel_active_text(text: str) -> bool:
        words = " ".join(re.sub(r"[^A-Z0-9]+", " ", str(text or "").upper()).split())
        return words in {"ACTIVE", "ACTIVE NOW", "TRADE ACTIVE"}

    @staticmethod
    def _is_breakout_caution_text(text: str) -> bool:
        n = " ".join(str(text or "").upper().split())
        return any(
            phrase in n
            for phrase in (
                "DON'T TAKE ON SPIKE",
                "DONT TAKE ON SPIKE",
                "WAIT FOR LEVEL",
                "WAIT FOR CLEAR BREAKOUT",
                "WAIT FOR THE LEVEL",
            )
        )

    def _channel_hold_active(self, chat_id: int) -> bool:
        holds = getattr(self, "_channel_breakout_hold", None) or {}
        started = float(holds.get(int(chat_id), 0) or 0)
        return bool(started) and (time.monotonic() - started) <= 30 * 60

    def _apply_channel_entry_hold(self, chat_id: int, text: str) -> str:
        holds = getattr(self, "_channel_breakout_hold", None)
        if holds is None:
            holds = {}
            self._channel_breakout_hold = holds
        manager = getattr(self, "multi_account", None)
        runtimes = manager.enabled_runtimes() if manager is not None and hasattr(manager, "enabled_runtimes") else {}
        if self._is_breakout_caution_text(text):
            holds[int(chat_id)] = time.monotonic()
            for rt in runtimes.values():
                hold = getattr(rt.trader, "hold_channel_breakouts", None)
                if callable(hold):
                    hold(int(chat_id))
            return "Channel asked to wait for a clear breakout; Buy-above entries will hold for Active."
        if self._is_channel_active_text(text):
            holds.pop(int(chat_id), None)
            notes = []
            for rt in runtimes.values():
                release = getattr(rt.trader, "release_channel_breakout_hold", None)
                if callable(release):
                    notes.extend(release(int(chat_id)) or [])
            return "Channel Active released Buy-above holds." + ((" " + "; ".join(notes)) if notes else "")
        return ""

    def _split_coordinator(self) -> SplitSignalCoordinator:
        coordinator = getattr(self, "_split_signals", None)
        if coordinator is None:
            coordinator = SplitSignalCoordinator()
            self._split_signals = coordinator
        return coordinator

    async def _apply_late_split_levels(self, channel_id: int, entry) -> None:
        async with entry.lock:
            if not entry.late:
                return
            entry.late = False
            publish_levels(entry.id, entry.stop_loss, entry.targets)

            def apply_all() -> dict[str, str]:
                from concurrent.futures import ThreadPoolExecutor

                runtimes = getattr(self.multi_account, "runtimes", None)
                if not callable(runtimes):
                    return {}

                def one(item):
                    account_id, rt = item
                    try:
                        result = rt.trader.apply_split_protection(entry.id, channel_id)
                    except Exception as exc:
                        logger.error(
                            f"[SPLIT][{account_id}] Failed to apply protection: {exc}",
                            exc_info=True,
                        )
                        result = (
                            f"⚠️ Position protection could not be updated for "
                            f"{entry.signal.trading_symbol}: {exc}. Check Groww."
                        )
                    return account_id, result

                items = list(runtimes().items())
                if not items:
                    return {}
                with ThreadPoolExecutor(max_workers=min(4, len(items))) as pool:
                    return {
                        account_id: str(result)
                        for account_id, result in pool.map(one, items)
                        if result
                    }

            results = await asyncio.to_thread(apply_all)
            if results:
                for account_id, msg in results.items():
                    logger.info(f"[SPLIT][{account_id}] RESULT: {msg}")
                await self.notifier.send_signal_result(
                    "TRAIL_SL",
                    entry.signal.trading_symbol,
                    self._format_multi_results("Protection from separate channel message", results),
                )

    async def _handle_split_levels(self, channel_id: int, fragment) -> bool:
        """Return True when the standalone levels belong to a nearby buy."""
        coordinator = self._split_coordinator()
        neighbors = coordinator.neighbors(channel_id, fragment)
        waiting = [entry.parsed.wait() for entry in neighbors if not entry.parsed.is_set()]
        if waiting:
            try:
                await asyncio.wait_for(asyncio.gather(*waiting), timeout=15)
            except asyncio.TimeoutError:
                logger.warning("[SPLIT] Timed out waiting for nearby buy signal parsing.")

        if fragment.owner is not None:
            return True

        entry = coordinator.choose(channel_id, fragment)
        if entry is None:
            return False
        if not coordinator.attach(entry, fragment):
            return False

        logger.info(
            f"[SPLIT] Combined protection levels with BUY {entry.signal.trading_symbol} "
            f"on channel {channel_id}: sl={fragment.levels.stop_loss:g} "
            f"targets={fragment.levels.targets}"
        )
        if entry.dispatched:
            # Publish immediately so an entry still resolving its instrument can
            # include these levels before placing the order or its protection.
            publish_levels(entry.id, entry.stop_loss, entry.targets)
            entry.late = True
            if entry.finished:
                await self._apply_late_split_levels(channel_id, entry)
        return True

    async def _apply_late_trigger(self, channel_id: int, entry) -> None:
        async with entry.lock:
            if not entry.late_trigger:
                return
            entry.late_trigger = False
            runtimes = getattr(self.multi_account, "runtimes", None)
            if not callable(runtimes):
                return

            async def one(account_id, rt):
                hold = getattr(rt.trader, "hold_pending_for_trigger", None)
                if not callable(hold):
                    return account_id, None
                try:
                    return account_id, await asyncio.to_thread(hold, entry.id, channel_id)
                except Exception as exc:
                    logger.error(f"[TRIGGER][{account_id}] Failed to hold entry: {exc}", exc_info=True)
                    return account_id, (
                        f"⚠️ {entry.signal.trading_symbol}: could not switch to a trigger entry ({exc})."
                    )

            pairs = await asyncio.gather(*(one(a, rt) for a, rt in list(runtimes().items())))
            results = {account_id: str(msg) for account_id, msg in pairs if msg}
            for account_id, msg in results.items():
                logger.info(f"[TRIGGER][{account_id}] RESULT: {msg}")
            if results:
                await self.notifier.send_signal_result(
                    "BUY",
                    entry.signal.trading_symbol,
                    self._format_multi_results("Trigger instruction from separate channel message", results),
                )

    async def _handle_trigger_hint(self, channel_id: int, hint, ancestors: list[str] | None = None) -> bool:
        """Attach a separate 'wait for trigger' message to its buy signal."""
        coordinator = self._split_coordinator()
        if ancestors is not None:
            target = coordinator.entry_by_text(channel_id, ancestors)
            candidates = [target] if target is not None else []
        else:
            candidates = coordinator.neighbors(channel_id, hint)
        waiting = [entry.parsed.wait() for entry in candidates if not entry.parsed.is_set()]
        if waiting:
            try:
                await asyncio.wait_for(asyncio.gather(*waiting), timeout=15)
            except asyncio.TimeoutError:
                logger.warning("[TRIGGER] Timed out waiting for nearby buy signal parsing.")

        if ancestors is not None:
            entry = candidates[0] if candidates and candidates[0].valid else None
            if entry is None:
                return False
            entry.trigger = True
        else:
            entry = coordinator.claim_trigger(channel_id, hint)
            if entry is None:
                logger.info(f"[TRIGGER] Stored trigger instruction for channel {channel_id}.")
                return True

        logger.info(
            f"[TRIGGER] BUY {entry.signal.trading_symbol} on channel {channel_id} "
            "will wait for its trigger."
        )
        if entry.eligible and entry.dispatched and not entry.trigger_applied:
            entry.trigger_applied = True
            publish_trigger(entry.id)
            entry.late_trigger = True
            if entry.finished:
                await self._apply_late_trigger(channel_id, entry)
        return True

    @staticmethod
    async def _skip_outdated_entry(event, coordinator, turn, signal, age_sec: float) -> str | None:
        action = str(signal.action).upper()
        is_entry = action in ("BUY", "SELL") or (
            signal.is_spread
            and any(str(leg.action).upper() in ("BUY", "SELL") for leg in signal.legs or [])
        )
        if not is_entry:
            return None
        label = signal.trading_symbol or "spread"
        if not isinstance(event, _CatchupEvent):
            limit_min = int(getattr(Config, "SIGNAL_LIVE_ENTRY_MAX_AGE_MIN", 10) or 0)
            if limit_min > 0 and age_sec > limit_min * 60:
                return (
                    f"⏭️ Skipped stale {action} {label}: the Telegram message was "
                    f"{age_sec / 60:.0f} min old on arrival (limit {limit_min} min)."
                )
        later = await coordinator.superseding_reply(int(event.chat_id), turn)
        if later is not None:
            what = "re-entry" if getattr(later, "reentry", False) else str(later.action)
            return f"⏭️ Skipped {action} {label}: a {what} reply arrived before this entry was placed."
        return None

    @track_listener_message
    async def _handle_message(self, event):
        child_text = str(event.raw_text or "")
        parent_text = ""
        is_reply = False
        sender_id = getattr(event, "sender_id", None)

        # User-session Telethon sees every private chat, including DMs with the
        # ORB bot. Do not treat those as Groww admin commands (HELP/STATUS/...).
        if is_foreign_bot_private_chat(
            chat_id=event.chat_id,
            is_private=bool(getattr(event, "is_private", False)),
            is_group=bool(getattr(event, "is_group", False)),
            is_channel=bool(getattr(event, "is_channel", False)),
            own_bot_user_id=bot_user_id_from_token(Config.BOT_TOKEN),
            admin_id=Config.ADMIN_ID,
            signal_chat_ids=[channel.chat_id for channel in Config.signal_channels()],
            chat_is_bot=getattr(getattr(event, "chat", None), "bot", None),
        ):
            logger.debug(
                "[STAGE 1] Ignoring private chat with another bot "
                f"(chat_id={event.chat_id})."
            )
            return

        is_target_chat = Config.is_enabled_signal_chat(event.chat_id)
        is_admin_sender = same_chat_id(sender_id, Config.ADMIN_ID) or same_chat_id(
            event.chat_id, Config.ADMIN_ID
        )
        bot_commands = bool(str(Config.BOT_TOKEN or "").strip())

        # Alerts posted into the signal channel (same id for signal and alerts)
        # must not be parsed as trade calls.
        if is_own_bot_sender(
            sender_id,
            Config.BOT_TOKEN,
            via_bot_id=getattr(event, "via_bot_id", None),
        ) or is_bot_generated_text(child_text) or self.notifier.is_recent_outgoing(child_text):
            return

        # Trade calls come only from the signal channel. With a bot token, admin
        # commands are read by the bot poller, not by this user session.
        if not is_target_chat:
            if not bot_commands and is_admin_sender:
                await self._dispatch_admin_text(child_text)
            return

        # Ignore blank/non-text messages early to avoid unnecessary parser/LLM calls.
        if not child_text.strip():
            logger.info("[STAGE 1] Empty message body — skipping parse.")
            return

        msg_id = int(getattr(event, "id", 0) or 0)
        chat_id = int(event.chat_id)
        if msg_id and (chat_id, msg_id) in self._seen_message_ids:
            logger.info(f"[STAGE 1] Duplicate Telegram message {chat_id}:{msg_id} — skipping.")
            return
        if msg_id:
            self._seen_message_ids.add((chat_id, msg_id))
            if len(self._seen_message_ids) > 4000:
                self._seen_message_ids = set(list(self._seen_message_ids)[-2000:])

        if Assistant.is_price_only_text(child_text):
            logger.info(
                f"[STAGE 1] Price-only channel tick '{child_text.strip()}' — skipping LLM."
            )
            return

        fingerprint = re.sub(r"\s+", " ", child_text).strip().upper()
        recent_key = (chat_id, fingerprint)
        now_mono = time.monotonic()
        window = float(getattr(Config, "DUPLICATE_SIGNAL_WINDOW_SEC", 120) or 120)
        last_seen = self._recent_signal_texts.get(recent_key)
        if last_seen and (now_mono - last_seen) < window and self._looks_like_entry_signal(child_text):
            logger.info(
                f"[STAGE 1] Duplicate channel text within {int(window)}s — skipping re-entry."
            )
            return
        self._recent_signal_texts[recent_key] = now_mono

        # No bot token: keep accepting admin commands on the user session.
        if not bot_commands and is_admin_sender and await self._dispatch_admin_text(child_text):
            return

        # Command chat is the signal channel: the bot executes the command.
        if (
            bot_commands
            and same_chat_id(event.chat_id, Config.command_chat_id())
            and same_chat_id(sender_id, Config.ADMIN_ID)
            and self._parse_override(child_text)
        ):
            return

        # Register before any await so concurrent channel messages can be paired
        # in send-time / message-id order.
        split_entry = None
        split_fragment = None
        coordinator = self._split_coordinator()
        levels = None if event.is_reply else parse_protection_levels(child_text)
        trigger_text = levels is None and is_trigger_hint(child_text)
        trigger_hint = None
        message_holder = current_split_message.get()
        turn = coordinator.add_turn(event)
        if message_holder is not None:
            message_holder.append(turn)
        else:
            turn.release()
        if trigger_text:
            turn.done.set()
            if not event.is_reply:
                trigger_hint = coordinator.add_trigger_hint(event)
        elif levels is not None:
            split_fragment = coordinator.add_fragment(event, levels)
            if levels.combined:
                turn.done.set()
        elif is_barrier(child_text):
            coordinator.add_entry(event, eligible=False, barrier=True)
        elif looks_like_buy_candidate(child_text):
            split_entry = coordinator.add_entry(event, eligible=not bool(event.is_reply))
            holder = current_split_message.get()
            if holder is not None:
                holder.append(split_entry)

        # Forward signal text to the alerts channel. Skip when both ids match,
        # otherwise the copy would be posted back into the source channel.
        if should_forward_signal_message(event.chat_id, Config.alerts_chat_id()):
            try:
                channel_name = await self._resolve_signal_channel_title(event)
                await self.notifier.send_channel_echo(
                    child_text,
                    channel_name=channel_name,
                    chat_id=event.chat_id,
                )
            except Exception as e:
                logger.warning(f"[STAGE 1] Channel echo failed (non-fatal): {e}")

        if event.is_reply:
            is_reply = True
            parent_text = await self._collect_reply_chain_parent_text(event)
            turn.ancestors = [str(parent_text or "")]

        named_contract = bool(Assistant._has_option_hint(child_text))
        last_contracts = getattr(self, "_last_named_contract", None)
        if last_contracts is None:
            last_contracts = {}
            self._last_named_contract = last_contracts
        if named_contract:
            last_contracts[chat_id] = (child_text, time.monotonic())
        elif not is_reply:
            last = last_contracts.get(chat_id)
            follow_up = (
                Assistant._is_addon_buy_instruction(child_text)
                or Assistant._is_reentry_instruction(child_text)
                or bool(re.search(r"\b(?:BUY|ENTRY|NEAR)\b", child_text, re.IGNORECASE))
            )
            if last and follow_up and (time.monotonic() - last[1]) <= 30 * 60:
                parent_text = last[0]
                is_reply = True
                logger.info(
                    f"[STAGE 1] Bound follow-up to last named contract on channel {chat_id}."
                )

        raw_text = f"[CONTEXT: {parent_text}] {child_text}" if is_reply else child_text
        advisory_mode, advisory_reason, advisory_scope = self._detect_size_override_advisory(child_text)
        if advisory_mode:
            self._pending_size_override[int(event.chat_id)] = (
                advisory_mode,
                advisory_reason,
                advisory_scope,
                datetime.datetime.now().timestamp() + int(Config.SIZE_ADVISORY_TTL_SEC),
            )
            logger.info(
                f"[STAGE 1] Size advisory armed for channel {event.chat_id}: mode={advisory_mode} "
                f"scope={advisory_scope} reason={advisory_reason}"
            )
        logger.info("─" * 60)
        logger.info(f"[STAGE 1] MESSAGE RECEIVED")
        logger.info(f"[STAGE 1] is_reply={is_reply} | child_len={len(child_text)} | parent_len={len(parent_text)}")
        sent_at = event_timestamp(event)
        age_sec = max(0.0, time.time() - sent_at) if sent_at is not None else 0.0
        if sent_at is not None:
            sent_ist = datetime.datetime.fromtimestamp(sent_at, pytz.timezone("Asia/Kolkata"))
            logger.info(
                f"[STAGE 1] chat={chat_id} | msg_id={msg_id} | "
                f"sent={sent_ist:%Y-%m-%d %H:%M:%S} IST | age={age_sec:.0f}s"
            )
        else:
            logger.info(f"[STAGE 1] chat={chat_id} | msg_id={msg_id}")

        if trigger_text:
            handled = await self._handle_trigger_hint(
                chat_id, trigger_hint, turn.ancestors if is_reply else None
            )
            if handled:
                logger.info("─" * 60)
                return
        logger.info(f"[STAGE 1] child : {child_text[:200]}")
        if is_reply:
            logger.info(f"[STAGE 1] parent: {parent_text[:200]}")

        hold_note = self._apply_channel_entry_hold(chat_id, child_text)
        if hold_note:
            logger.info(f"[STAGE 1] {hold_note}")

        # Sample LTP before the 1-3s parser so a brief T1 print can still lock SL.
        try:
            await self._run_single_lot_trail_now()
        except Exception as trail_err:
            logger.warning(f"[RUNNER] Immediate channel trail check failed: {trail_err}")

        if split_fragment is not None:
            if await self._handle_split_levels(chat_id, split_fragment):
                logger.info("─" * 60)
                return
            if split_fragment.levels.combined:
                logger.info(
                    f"[SPLIT] Stored standalone protection levels for channel {chat_id}; "
                    "waiting for a nearby buy signal."
                )
                logger.info("─" * 60)
                return

        # --- Stage 2: AI Parser (off event loop — OpenAI call can take 1-3s) ---
        signal = await asyncio.to_thread(
            self.assistant.parse_signal_as_event,
            {
                "is_reply": is_reply,
                "parent_text": parent_text,
                "child_text": child_text,
                "full_text": raw_text,
            },
        )

        if split_fragment is not None:
            # Preserve existing handling of standalone updates. If the parser
            # ignored one, retain it for a nearby buy.
            if split_fragment.owner is not None:
                logger.info("[SPLIT] Standalone level was already combined with a buy signal.")
                return
            if signal:
                split_fragment.discarded = True
            else:
                if await self._handle_split_levels(chat_id, split_fragment):
                    return

        if split_entry is not None:
            split_entry.signal = signal
            split_entry.valid = bool(
                signal and not signal.is_spread and str(signal.action).upper() == "BUY"
            )
            if split_entry.valid and split_entry.eligible:
                signal.split_signal_id = split_entry.id
                coordinator.attach_waiting(chat_id, split_entry)
                coordinator.claim_waiting_triggers(chat_id, split_entry)
            elif signal and str(signal.action).upper() in ("SELL", "SPREAD", "EXIT_ALL", "CANCEL_PENDING"):
                split_entry.barrier = True
            split_entry.parsed.set()

        turn.signal = signal or None
        turn.parsed.set()
        if signal:
            reorder_sec = float(getattr(Config, "SIGNAL_REORDER_WINDOW_SEC", 0) or 0)
            if reorder_sec > 0 and not isinstance(event, _CatchupEvent):
                await asyncio.sleep(reorder_sec)
            if str(signal.action).upper() == "BUY" and self._channel_hold_active(chat_id):
                signal.hold_for_active = True
            if not await coordinator.wait_turn(chat_id, turn):
                logger.warning(
                    f"[STAGE 3] Timed out waiting for earlier messages on channel {chat_id}; continuing."
                )
            skip = await self._skip_outdated_entry(event, coordinator, turn, signal, age_sec)
            if skip:
                if split_entry is not None:
                    split_entry.eligible = False
                turn.release()
                logger.warning(f"[STAGE 3] {skip}")
                await self.notifier.send_signal_result(signal.action, signal.trading_symbol, skip)
                logger.info("─" * 60)
                return

        if not signal:
            logger.info("[STAGE 2] Parser returned no signal — message ignored.")
            logger.info("─" * 60)
            return

        signal_scope = self._signal_trade_scope(signal)
        # Guard direct in-message advisory against cross-scope application.
        if signal.size_override_mode:
            direct_mode, direct_reason, direct_scope = self._detect_size_override_advisory(child_text)
            if direct_mode and not self._scope_matches_trade(direct_scope, signal_scope):
                logger.info(
                    f"[STAGE 2] Ignored direct size override due to scope mismatch: "
                    f"scope={direct_scope} trade_scope={signal_scope}"
                )
                signal.size_override_mode = ""
                signal.size_override_reason = ""

        pending_override = self._pending_size_override.get(int(event.chat_id))
        if pending_override and datetime.datetime.now().timestamp() <= pending_override[3]:
            pending_mode, pending_reason, pending_scope, _until = pending_override
            if (not signal.size_override_mode) and self._scope_matches_trade(pending_scope, signal_scope):
                signal.size_override_mode = pending_mode
                signal.size_override_reason = pending_reason
                logger.info(
                    f"[STAGE 2] Applied pending size override: {signal.size_override_mode} "
                    f"(channel={event.chat_id}, scope={pending_scope}, reason={signal.size_override_reason})"
                )
                self._pending_size_override.pop(int(event.chat_id), None)
            elif not self._scope_matches_trade(pending_scope, signal_scope):
                logger.info(
                    f"[STAGE 2] Pending size override not applied (scope mismatch): "
                    f"pending_scope={pending_scope} trade_scope={signal_scope}"
                )
        signal.signal_channel_id = int(event.chat_id)

        if split_entry is not None and split_entry.valid and split_entry.eligible:
            coordinator.claim_waiting_triggers(chat_id, split_entry)
            if split_entry.trigger:
                split_entry.trigger_applied = True
                publish_trigger(split_entry.id)
                logger.info(f"[TRIGGER] BUY {signal.trading_symbol} includes a separate trigger instruction.")
            if merge_into_signal(split_entry):
                logger.info(
                    f"[SPLIT] BUY {signal.trading_symbol} includes protection from a separate "
                    f"message: sl={signal.stop_loss:g} targets={signal.targets or [signal.target]}"
                )
            # No await occurs between this merge and marking the entry dispatched.
            split_entry.dispatched = True

        if signal.is_spread:
            symbol_summary = ", ".join(f"{l.action} {l.trading_symbol}" for l in signal.legs)
            logger.info(f"[STAGE 2] Signal: SPREAD ({len(signal.legs)} legs) {symbol_summary}")
        else:
            lots_note = f" | lots={int(signal.signal_lots)}" if int(getattr(signal, "signal_lots", 0) or 0) > 0 else ""
            logger.info(
                f"[STAGE 2] Signal: action={signal.action} | symbol={signal.trading_symbol} "
                f"| range={signal.buy_range_min}-{signal.buy_range_max} "
                f"| sl={signal.stop_loss} | tgt={signal.target}{lots_note}"
            )

        # --- Stage 3: Multi-account fan-out ---
        symbol = ", ".join(leg.trading_symbol for leg in signal.legs) if signal.is_spread else signal.trading_symbol
        raw_sid = f"{event.chat_id}:{getattr(event, 'id', '')}:{signal.action}:{symbol}"
        signal_id = hashlib.sha1(raw_sid.encode("utf-8")).hexdigest()[:20]
        try:
            account_results = await asyncio.to_thread(
                self.multi_account.process_signal,
                signal,
                signal_id=signal_id,
            )
        finally:
            try:
                if split_entry is not None and split_entry.dispatched:
                    split_entry.finished = True
                    if split_entry.late:
                        await self._apply_late_split_levels(chat_id, split_entry)
                    if split_entry.late_trigger:
                        await self._apply_late_trigger(chat_id, split_entry)
            finally:
                turn.release()

        # --- Stage 4: Notify ---
        if account_results:
            for account_id, msg in account_results.items():
                logger.info(f"[STAGE 4][{account_id}] RESULT: {msg}")
            await self.notifier.send_signal_result(
                signal.action,
                symbol,
                self._format_multi_results("Account execution results", account_results),
            )
        else:
            logger.info("[STAGE 4] No result returned — signal suppressed by all account engines.")
        logger.info("─" * 60)

    async def _resolve_signal_channel_title(self, event) -> str:
        """Return the Telegram channel title when it can be resolved."""
        try:
            chat_id = int(getattr(event, "chat_id", 0) or 0)
        except (TypeError, ValueError):
            chat_id = 0
        cached = self._channel_titles.get(chat_id, "")
        if cached:
            return cached

        title = ""
        chat = getattr(event, "chat", None)
        if chat is not None:
            title = str(getattr(chat, "title", None) or "").strip()
        if not title:
            getter = getattr(event, "get_chat", None)
            if callable(getter):
                try:
                    chat = await getter()
                    title = str(getattr(chat, "title", None) or "").strip()
                except Exception:
                    title = ""
        if not title and self.client is not None and chat_id:
            try:
                entity = await self.client.get_entity(chat_id)
                title = str(getattr(entity, "title", None) or "").strip()
            except Exception as e:
                logger.warning(f"[STAGE 1] Channel title lookup failed for {chat_id}: {e}")
        if title and chat_id:
            self._channel_titles[chat_id] = title
        return title

    @staticmethod
    def _looks_like_entry_signal(text: str) -> bool:
        raw = str(text or "")
        upper = raw.upper()
        has_contract = bool(re.search(r"\b\d{2,6}\s*(CE|PE)\b", upper)) or (" CE" in f" {upper}" or " PE" in f" {upper}")
        has_entry = bool(re.search(r"\b(BUY|SELL|ABOVE|CMP)\b", upper))
        return has_contract and has_entry

    async def _catch_up_signal_channels(self) -> None:
        for channel in Config.signal_channels():
            if channel.enabled:
                await self._catch_up_signal_channel(channel.chat_id)

    async def _catch_up_signal_channel(self, chat_id: int) -> None:
        if self.client is None:
            return
        lookback_min = int(getattr(Config, "SIGNAL_CATCHUP_LOOKBACK_MIN", 90) or 90)
        entry_max_age = int(getattr(Config, "SIGNAL_CATCHUP_ENTRY_MAX_AGE_MIN", 20) or 20)
        limit = int(getattr(Config, "SIGNAL_CATCHUP_LIMIT", 40) or 40)
        cutoff = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(minutes=lookback_min)
        entry_cutoff = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(minutes=entry_max_age)
        try:
            messages = await self.client.get_messages(chat_id, limit=limit)
        except Exception as e:
            logger.warning(f"[STAGE 1] Signal catch-up failed for {chat_id}: {redact_secrets(str(e))}")
            return
        ordered = list(reversed(list(messages or [])))
        replayed = 0
        for msg in ordered:
            msg_id = int(getattr(msg, "id", 0) or 0)
            if not msg_id or (int(chat_id), msg_id) in self._seen_message_ids:
                continue
            msg_date = getattr(msg, "date", None)
            if msg_date is not None:
                if msg_date.tzinfo is None:
                    msg_date = msg_date.replace(tzinfo=datetime.timezone.utc)
                if msg_date < cutoff:
                    continue
            text = str(getattr(msg, "raw_text", None) or getattr(msg, "message", None) or "")
            if not text.strip():
                continue
            if (
                self._looks_like_entry_signal(text)
                and msg_date is not None
                and msg_date < entry_cutoff
            ):
                logger.info(
                    f"[STAGE 1] Catch-up skipped stale entry {chat_id}:{msg_id} "
                    f"(older than {entry_max_age} min)."
                )
                self._seen_message_ids.add((int(chat_id), msg_id))
                continue
            event = _CatchupEvent(msg, int(chat_id))
            logger.info(f"[STAGE 1] Catch-up replay {chat_id}:{msg_id}")
            await self._handle_message(event)
            replayed += 1
        if replayed:
            logger.info(f"[STAGE 1] Catch-up replayed {replayed} message(s) for channel {chat_id}.")

    @staticmethod
    def _detect_size_override_advisory(text: str) -> tuple[str, str, str]:
        t = str(text or "").upper()
        scope = "ALL"
        has_index_hint = (" INDEX " in f" {t} ") or ("INDEX TRADES" in t) or ("INDEX OPTIONS" in t)
        has_stock_hint = (" STOCK " in f" {t} ") or ("STOCK OPTIONS" in t)
        if has_index_hint and not has_stock_hint:
            scope = "INDEX"
        elif has_stock_hint and not has_index_hint:
            scope = "STOCK"
        elif has_index_hint and has_stock_hint:
            # Most mixed advisories in channels are "less qty in index, focus stocks".
            scope = "INDEX"
        for phrase in _SIZE_OVERRIDE_FIXED_PHRASES:
            if phrase in t:
                return "FIXED", phrase, scope
        return "", "", "ALL"

    @staticmethod
    def _signal_trade_scope(signal) -> str:
        ts = str(getattr(signal, "trading_symbol", "") or "").upper()
        official = str(getattr(signal, "official_symbol", "") or "").upper()
        if not ts and not official:
            return "UNKNOWN"
        if is_index_fno(official or ts):
            return "INDEX"
        return "STOCK"

    @staticmethod
    def _scope_matches_trade(scope: str, trade_scope: str) -> bool:
        s = str(scope or "ALL").upper()
        t = str(trade_scope or "UNKNOWN").upper()
        if s == "ALL" or t == "UNKNOWN":
            return True
        return s == t

    # ------------------------------------------------------------------
    # Startup
    # ------------------------------------------------------------------

    def _make_telegram_client(self) -> TelegramClient:
        return TelegramClient(
            BusyTimeoutSQLiteSession(self.session_name, timeout_sec=15.0),
            self.api_id,
            self.api_hash,
            connection_retries=-1,   # retry forever on disconnect (covers WinError 121)
            retry_delay=5,           # wait 5s between reconnect attempts
            auto_reconnect=True,     # re-establish MTProto session automatically
            flood_sleep_threshold=60,
        )

    async def _close_telegram_client(self) -> None:
        client = self.client
        self.client = None
        if client is None:
            return
        try:
            await client.disconnect()
        except Exception:
            pass
        try:
            client.session.close()
        except Exception:
            pass

    async def _start_telegram_client(self):
        """Connect Telethon, rebuilding the SQLite session if it is locked."""
        from app.process_lock import terminate_other_bot_processes

        last_err: BaseException | None = None
        attempts = 6
        for attempt in range(1, attempts + 1):
            try:
                if self.client is None:
                    self.client = self._make_telegram_client()
                await self.client.start(phone=Config.PHONE or _telegram_login_prompt)
                return
            except sqlite3.OperationalError as e:
                if "locked" not in str(e).lower():
                    raise
                last_err = e
                wait = min(10, 2 * attempt)
                logger.warning(
                    "Telegram session SQLite is locked (attempt %d/%d) at %s.session. "
                    "Closing our connection, stopping leftover bot processes, "
                    "retrying in %ds.",
                    attempt,
                    attempts,
                    self.session_name,
                    wait,
                )
                await self._close_telegram_client()
                terminate_other_bot_processes(wait_sec=8.0)
                await asyncio.sleep(wait)
        raise last_err

    @staticmethod
    def _bot_api(token: str, method: str, **params):
        retries = max(1, int(getattr(Config, "TELEGRAM_HTTP_RETRIES", 3) or 3))
        last_exc = None
        resp = None
        for attempt in range(1, retries + 1):
            try:
                resp = requests.get(
                    f"https://api.telegram.org/bot{token}/{method}",
                    params=params,
                    timeout=35,
                )
                last_exc = None
                break
            except (requests.Timeout, requests.ConnectionError) as exc:
                last_exc = exc
                if attempt >= retries:
                    break
                time.sleep(min(8.0, 1.5 * attempt))
        if last_exc is not None:
            raise last_exc
        if resp is None:
            raise RuntimeError(f"Telegram {method} returned no response")
        try:
            data = resp.json()
        except ValueError as e:
            raise RuntimeError(f"Telegram {method} returned a non-JSON body") from e
        if not data.get("ok"):
            raise RuntimeError(str(data.get("description") or f"Telegram {method} failed"))
        return data.get("result")

    def _bot_skip_pending_updates(self, token: str) -> int:
        """Drop updates queued before this process started so old commands do not replay."""
        result = self._bot_api(
            token,
            "getUpdates",
            timeout=0,
            allowed_updates=json.dumps(["message", "channel_post"]),
        )
        if not result:
            return 0
        return int(result[-1]["update_id"]) + 1

    def _bot_fetch_updates(self, token: str, offset: int) -> tuple[list, int]:
        params = {
            "timeout": 25,
            "allowed_updates": json.dumps(["message", "channel_post"]),
        }
        if offset:
            params["offset"] = offset
        result = self._bot_api(token, "getUpdates", **params) or []
        if result:
            offset = int(result[-1]["update_id"]) + 1
        return result, offset

    async def _handle_bot_update(self, update: dict):
        text = authorized_bot_command_text(
            update,
            command_chat_id=Config.command_chat_id(),
            admin_id=Config.ADMIN_ID,
        )
        if not text:
            return
        await self._dispatch_admin_text(text)

    async def _bot_command_poller(self):
        """Read admin commands from the Telegram bot (Bot API getUpdates)."""
        token = str(Config.BOT_TOKEN or "").strip()
        if not token:
            logger.info("Admin command bot disabled (TELEGRAM_BOT_TOKEN is not set).")
            return
        offset = 0
        try:
            # getUpdates does not deliver commands while a webhook is set.
            await asyncio.to_thread(self._bot_api, token, "deleteWebhook")
            offset = await asyncio.to_thread(self._bot_skip_pending_updates, token)
        except Exception as e:
            logger.warning(f"Admin command bot could not skip old updates: {e}")
        logger.info(
            "Admin command bot listening in chat %s (authorized user %s).",
            Config.command_chat_id(),
            Config.ADMIN_ID,
        )
        while not self._stop.is_set():
            try:
                updates, offset = await asyncio.to_thread(self._bot_fetch_updates, token, offset)
            except Exception as e:
                logger.warning(f"Admin command bot poll failed: {redact_secrets(str(e))}")
                await asyncio.sleep(5)
                continue
            for update in updates:
                if self._stop.is_set():
                    return
                try:
                    await self._handle_bot_update(update)
                except Exception as e:
                    logger.error(f"Admin command failed: {e}")

    async def start(self):
        await self._start_telegram_client()
        self.notifier.set_client(self.client)

        # Resolve "me" to a real ID if needed
        if Config.ADMIN_ID == "me":
            me = await self.client.get_me()
            Config.ADMIN_ID = me.id
            logger.info(f"Resolved 'me' to ID: {Config.ADMIN_ID}")

        # Refresh symbol map (downloads from Groww or loads cache)
        traders = [rt.trader for rt in self.multi_account.runtimes().values()]
        symbol_manager.refresh(traders=traders)

        alerts_id = Config.alerts_chat_id()
        command_id = Config.command_chat_id()
        signal_lines = []
        for channel in Config.signal_channels():
            state = "enabled" if channel.enabled else "disabled"
            title = str(channel.chat_id)
            if channel.enabled:
                try:
                    entity = await self.client.get_entity(channel.chat_id)
                    title = getattr(entity, "title", None) or title
                except Exception as e:
                    logger.warning(f"Signal channel lookup failed for {channel.chat_id}: {e}")
            if title and title != str(channel.chat_id):
                self._channel_titles[int(channel.chat_id)] = title
            signal_lines.append(f"{title} ({channel.chat_id}, {state})")
            logger.info(f"📡 SIGNAL CHANNEL: {title} ({channel.chat_id}, {state})")
        try:
            me = await self.client.get_me()
            logger.info(f"Connected to Telegram as: {getattr(me, 'first_name', '')}")
        except Exception as e:
            logger.warning(f"Telegram identity lookup failed: {redact_secrets(str(e))}")
        logger.info(f"🔔 ALERTS CHANNEL: {alerts_id}")
        logger.info(f"🤖 COMMAND CHAT: {command_id} (admin user {Config.ADMIN_ID})")
        startup_detail = (
            "Signals:\n"
            + "\n".join(f"- {line}" for line in signal_lines)
            + f"\nAlerts: {alerts_id}\n"
            f"Commands: {command_id}\n\n"
            f"{_startup_command_reference()}"
        )
        try:
            await self.notifier.send_status("STARTED", startup_detail)
        except Exception as e:
            logger.warning(f"Startup notification failed: {e}")

        self._tasks = [
            asyncio.create_task(self._scheduled_alerts()),
            asyncio.create_task(self._vol_sl_scheduler()),
            asyncio.create_task(self._eod_summary_scheduler()),
            asyncio.create_task(self._pending_entry_watcher()),
            asyncio.create_task(self._management_queue_watcher()),
            asyncio.create_task(self._single_lot_trail_watcher()),
            asyncio.create_task(self._active_trade_reconciler()),
            asyncio.create_task(self._protection_fallback_watcher()),
            asyncio.create_task(self._auto_rearm_scheduler()),
            asyncio.create_task(self._groww_auth_watcher()),
            asyncio.create_task(self._bot_command_poller()),
        ]

        # User session reads the signal channel. Admin commands are delivered
        # to the bot poller when TELEGRAM_BOT_TOKEN is set.
        @self.client.on(events.NewMessage())
        async def handler(event):
            await self._handle_message(event)

        logger.info("Bot Connection Established.")
        await self._catch_up_signal_channels()
        await self.client.run_until_disconnected()

    async def stop(self):
        """Gracefully cancel all background tasks and disconnect from Telegram."""
        logger.info("Graceful shutdown initiated...")
        self._stop.set()
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        try:
            await self.notifier.send_status("STOPPED", "Bot shutdown completed gracefully.")
        except Exception as e:
            logger.warning(f"Failed to send shutdown status notification: {e}")
        try:
            if self.client is not None:
                await self.client.disconnect()
                try:
                    self.client.session.close()
                except Exception:
                    pass
        except Exception as e:
            logger.warning(f"Disconnect error during shutdown: {e}")
        logger.info("Bot stopped cleanly.")
