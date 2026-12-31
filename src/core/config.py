import datetime
import os
import re
import sys
import pytz
from dotenv import load_dotenv
from src.core.env_file import (
    SignalChannel,
    dotenv_path,
    format_signal_channels,
    load_account_settings_overrides,
    load_entry_gate_overrides,
    load_fixed_lots_overrides,
    load_target_policy_overrides,
    load_telegram_chat_overrides,
    parse_chat_id,
    parse_fixed_lots,
    parse_signal_channels,
    parse_target_split,
    persist_env_bool,
    persist_env_value,
    remove_env_var,
    save_entry_gates,
    save_fixed_lots,
    save_target_policy,
    save_telegram_chats,
    update_env_var,
)
from src.trading.execution.accounts import AccountConfig, parse_accounts_json

# Load all environment variables from .env
load_dotenv()

class Config:
    """
    Centralized configuration for the Trading Bot.
    All settings are loaded from environment variables for security.
    """

    # Telegram — no defaults; all must be set in .env
    API_ID = int(os.getenv("TELEGRAM_API_ID") or 0) or None
    API_HASH = os.getenv("TELEGRAM_API_HASH")
    SESSION_NAME = os.getenv("TELEGRAM_SESSION_NAME", "session_name")
    PHONE = os.getenv("TELEGRAM_PHONE", "").strip()
    DATA_DIR = os.getenv("DATA_DIR", "").strip()
    SESSION_PATH = (
        os.getenv("SESSION_PATH")
        or os.getenv("TELEGRAM_SESSION_PATH")
        or (os.path.join(DATA_DIR, SESSION_NAME) if DATA_DIR else SESSION_NAME)
    )
    # Persistent copy of the session file on durable storage (e.g. Azure Files /data/).
    # When set, main.py copies {SESSION_PERSISTENT_PATH}.session → {SESSION_PATH}.session
    # at startup and back again on clean shutdown.  This lets Telethon work against a
    # local path (no SMB locking) while still surviving container restarts.
    SESSION_PERSISTENT_PATH = os.getenv("SESSION_PERSISTENT_PATH", "").strip()
    # User allowed to send admin commands. Not the alerts channel.
    ADMIN_ID = parse_chat_id(os.getenv("TELEGRAM_ADMIN_ID"))
    BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")

    # OpenAI
    OPENAI_API_KEY = os.getenv("OPENAI_API_KEY")
    OPENAI_MODEL = os.getenv("OPENAI_MODEL", "gpt-4o-mini")

    # Groww
    GROWW_ACCOUNTS_JSON = os.getenv("GROWW_ACCOUNTS_JSON", "").strip()

    # Persistent state paths. In Azure Container Apps, point these at the
    # Azure Files mount (for example, /data/trading_bot.db and /data/session_name).
    DB_PATH = os.getenv(
        "DB_PATH",
        os.path.join(DATA_DIR, "trading_bot.db") if DATA_DIR else "trading_bot.db",
    )

    # Required at startup — bot will not start if any of these are missing.
    _REQUIRED = {
        "TELEGRAM_API_ID":      "API_ID",
        "TELEGRAM_API_HASH":    "API_HASH",
        "TELEGRAM_ADMIN_ID":    "ADMIN_ID",
        "OPENAI_API_KEY":       "OPENAI_API_KEY",
    }

    @classmethod
    def validate(cls) -> None:
        """
        Call once at startup. Raises SystemExit listing every missing required
        env var so the operator knows exactly what to set in .env.
        """
        missing = [
            env_name
            for env_name, attr in cls._REQUIRED.items()
            if not getattr(cls, attr)
        ]
        if not cls.signal_channels():
            missing.append("TELEGRAM_SIGNAL_CHAT_IDS")
        if missing:
            lines = "\n".join(f"  - {v}" for v in missing)
            print(
                f"\n[CONFIG] Bot cannot start — missing required environment variables:\n"
                f"{lines}\n"
                f"Copy .env.example to .env and fill in the missing values.\n",
                file=sys.stderr,
            )
            sys.exit(1)
    
    # Bot Settings
    # When True: skip entry MARKET/LIMIT BUY/SELL placement; LTP/quotes still use Groww if key is set.
    # EXIT/trail/target go to the broker only for real smart-order ids; simulated book rows use local handling only.
    DRY_RUN = os.getenv("DRY_RUN", "True").lower() == "true"
    LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
    # Preferred sizing: quantity = instrument_lot_size * lots_count (separate index/stock knobs).
    INDEX_ORDER_LOTS_COUNT = max(1, int(os.getenv("INDEX_ORDER_LOTS_COUNT", "1")))
    STOCK_ORDER_LOTS_COUNT = max(1, int(os.getenv("STOCK_ORDER_LOTS_COUNT", "1")))
    ORDER_QUANTITY = max(1, int(os.getenv("ORDER_QUANTITY", "1")))
    # Percentage cushion below signal target for OCO LIMIT target
    # (e.g. 2% => 100 -> 98, 5 -> 4.9).
    TARGET_BUFFER_PCT = max(0.0, min(0.5, float(os.getenv("TARGET_BUFFER_PCT", "0.02"))))
    # Multi-target OCO split for single-leg BUY entries.
    MULTI_TARGET_ENABLED = os.getenv("MULTI_TARGET_ENABLED", "true").lower() == "true"
    TARGET_SPLIT_2 = os.getenv("TARGET_SPLIT_2", "60:40").strip()
    TARGET_SPLIT_3 = os.getenv("TARGET_SPLIT_3", "60:30:10").strip()
    # One-lot runners cannot split. Aim the OCO at the last listed target and
    # lock SL when T1 / T2 print, so T2/T3 can still be captured.
    SINGLE_LOT_TRAIL_ENABLED = os.getenv("SINGLE_LOT_TRAIL_ENABLED", "true").lower() == "true"
    SINGLE_LOT_TRAIL_POLL_SEC = max(3, int(os.getenv("SINGLE_LOT_TRAIL_POLL_SEC", "5")))
    # Price tick size used to sanitize OCO target/SL prices before broker API calls.
    TARGET_PRICE_TICK_SIZE = max(0.01, float(os.getenv("TARGET_PRICE_TICK_SIZE", "0.05")))
    # Position sizing mode by segment: fixed (configured lots) or risk (SL-distance based).
    INDEX_POSITION_SIZING_MODE = os.getenv("INDEX_POSITION_SIZING_MODE", "fixed").strip().lower()
    STOCK_POSITION_SIZING_MODE = os.getenv("STOCK_POSITION_SIZING_MODE", "fixed").strip().lower()
    RISK_PCT_PER_TRADE = max(0.0, min(1.0, float(os.getenv("RISK_PCT_PER_TRADE", "0.01"))))
    MAX_TOTAL_OPEN_RISK_PCT = max(0.0, min(1.0, float(os.getenv("MAX_TOTAL_OPEN_RISK_PCT", "0.03"))))
    INDEX_MIN_LOTS = max(1, int(os.getenv("INDEX_MIN_LOTS", "1")))
    INDEX_MAX_LOTS = max(1, int(os.getenv("INDEX_MAX_LOTS", "999")))
    STOCK_MIN_LOTS = max(1, int(os.getenv("STOCK_MIN_LOTS", "1")))
    STOCK_MAX_LOTS = max(1, int(os.getenv("STOCK_MAX_LOTS", "999")))
    RISK_MODE_ON_ZERO_LOTS = os.getenv("RISK_MODE_ON_ZERO_LOTS", "fixed").strip().lower()
    # New F&O entries only. Management of already-open positions is unchanged.
    INDEX_FNO_ENABLED = os.getenv("INDEX_FNO_ENABLED", "true").lower() == "true"
    STOCK_FNO_ENABLED = os.getenv("STOCK_FNO_ENABLED", "true").lower() == "true"

    @classmethod
    def fno_entry_block_reason(cls, *symbols: str, trade_data: dict | None = None) -> str | None:
        """Return a skip reason when a new entry hits a disabled F&O segment."""
        from src.trading.reference.option_symbols import is_index_fno

        names = [str(s or "") for s in symbols]
        data = trade_data if isinstance(trade_data, dict) else {}
        for key in ("official_symbol", "underlying", "stock", "trading_symbol"):
            names.append(str(data.get(key) or ""))
        for leg in data.get("legs") or []:
            if not isinstance(leg, dict):
                continue
            names.append(str(leg.get("trading_symbol") or ""))
            names.append(str(leg.get("official_symbol") or ""))
            names.append(str(leg.get("stock") or ""))

        saw_index = False
        saw_stock = False
        for raw in names:
            if not raw.strip():
                continue
            if is_index_fno(raw):
                saw_index = True
            else:
                saw_stock = True

        index_blocked = saw_index and not cls.INDEX_FNO_ENABLED
        stock_blocked = saw_stock and not cls.STOCK_FNO_ENABLED
        if index_blocked and stock_blocked:
            return "Index and stock F&O disabled"
        if index_blocked:
            return "Index F&O disabled"
        if stock_blocked:
            return "Stock F&O disabled"
        return None

    # New entries only. Running-trade management continues until MARKET_CLOSE_TIME_IST.
    NEW_ENTRY_CUTOFF_ENABLED = os.getenv("NEW_ENTRY_CUTOFF_ENABLED", "true").lower() == "true"
    NEW_ENTRY_CUTOFF_IST = os.getenv("NEW_ENTRY_CUTOFF_IST", "15:15").strip() or "15:15"
    NEW_ENTRY_FILL_DEADLINE_IST = os.getenv("NEW_ENTRY_FILL_DEADLINE_IST", "15:20").strip() or "15:20"

    @staticmethod
    def parse_hhmm_ist(raw) -> str | None:
        """Canonical HH:MM, or None when the value is not a clock time."""
        text = str(raw or "").strip()
        match = re.fullmatch(r"(\d{1,2}):(\d{2})", text)
        if not match:
            return None
        hour, minute = int(match.group(1)), int(match.group(2))
        if hour > 23 or minute > 59:
            return None
        return f"{hour:02d}:{minute:02d}"

    @classmethod
    def _hhmm_or_default(cls, raw, default: str) -> str:
        return cls.parse_hhmm_ist(raw) or default

    @staticmethod
    def _now_ist() -> datetime.datetime:
        return datetime.datetime.now(pytz.timezone("Asia/Kolkata"))

    @classmethod
    def _ist_clock(cls, now: datetime.datetime | None = None) -> datetime.datetime:
        current = now or cls._now_ist()
        ist = pytz.timezone("Asia/Kolkata")
        if current.tzinfo is None:
            return ist.localize(current)
        return current.astimezone(ist)

    @classmethod
    def _clock_on_day(cls, now: datetime.datetime, hhmm: str) -> datetime.datetime:
        parsed = cls.parse_hhmm_ist(hhmm) or "00:00"
        hour, minute = (int(part) for part in parsed.split(":"))
        return now.replace(hour=hour, minute=minute, second=0, microsecond=0)

    @classmethod
    def cutoff_hhmm(cls) -> str:
        return cls._hhmm_or_default(cls.NEW_ENTRY_CUTOFF_IST, "15:15")

    @classmethod
    def fill_deadline_hhmm(cls) -> str:
        cutoff = cls.cutoff_hhmm()
        fill = cls._hhmm_or_default(cls.NEW_ENTRY_FILL_DEADLINE_IST, "15:20")
        return fill if fill >= cutoff else cutoff

    @classmethod
    def new_entry_cutoff_reason(cls, *, now: datetime.datetime | None = None) -> str | None:
        """Skip brand-new entries at or after the IST cutoff. Management is not gated."""
        if not cls.NEW_ENTRY_CUTOFF_ENABLED:
            return None
        current = cls._ist_clock(now)
        cutoff = cls.cutoff_hhmm()
        if current >= cls._clock_on_day(current, cutoff):
            return f"New entries closed after {cutoff} IST"
        return None

    @classmethod
    def queued_entry_fill_block_reason(
        cls,
        item: dict | None = None,
        *,
        now: datetime.datetime | None = None,
    ) -> str | None:
        """
        Drop a queued entry after the fill deadline, or if it was created at/after cutoff.
        Entries queued before the cutoff may still fill until the deadline.
        """
        if not cls.NEW_ENTRY_CUTOFF_ENABLED:
            return None
        current = cls._ist_clock(now)
        cutoff = cls.cutoff_hhmm()
        fill = cls.fill_deadline_hhmm()
        if current >= cls._clock_on_day(current, fill):
            return f"Queued entry fill window closed at {fill} IST"
        cutoff_dt = cls._clock_on_day(current, cutoff)
        if current < cutoff_dt:
            return None
        created_raw = (item or {}).get("created_at")
        try:
            created_ts = float(created_raw)
        except (TypeError, ValueError):
            created_ts = current.timestamp()
        created = datetime.datetime.fromtimestamp(created_ts, tz=current.tzinfo)
        if created >= cutoff_dt:
            return f"New entries closed after {cutoff} IST"
        return None

    @classmethod
    def set_new_entry_cutoff(
        cls,
        *,
        enabled: bool | None = None,
        cutoff_ist: str | None = None,
        fill_deadline_ist: str | None = None,
    ) -> str:
        """Update the new-entry cutoff in memory and persist it when .env exists."""
        new_enabled = cls.NEW_ENTRY_CUTOFF_ENABLED if enabled is None else bool(enabled)
        new_cutoff = cls.cutoff_hhmm()
        new_fill = cls.fill_deadline_hhmm()
        if cutoff_ist is not None:
            parsed = cls.parse_hhmm_ist(cutoff_ist)
            if parsed is None:
                raise ValueError("Cutoff time must be HH:MM IST.")
            new_cutoff = parsed
        if fill_deadline_ist is not None:
            parsed = cls.parse_hhmm_ist(fill_deadline_ist)
            if parsed is None:
                raise ValueError("Fill deadline must be HH:MM IST.")
            new_fill = parsed
        if new_fill < new_cutoff:
            raise ValueError("Fill deadline must be at or after the new-entry cutoff.")

        cls.NEW_ENTRY_CUTOFF_ENABLED = new_enabled
        cls.NEW_ENTRY_CUTOFF_IST = new_cutoff
        cls.NEW_ENTRY_FILL_DEADLINE_IST = new_fill
        written = persist_env_bool("NEW_ENTRY_CUTOFF_ENABLED", new_enabled)
        written = persist_env_value("NEW_ENTRY_CUTOFF_IST", new_cutoff) or written
        written = persist_env_value("NEW_ENTRY_FILL_DEADLINE_IST", new_fill) or written
        gate_path = save_entry_gates(
            index_fno_enabled=cls.INDEX_FNO_ENABLED,
            stock_fno_enabled=cls.STOCK_FNO_ENABLED,
            cutoff_enabled=new_enabled,
            cutoff_ist=new_cutoff,
            fill_deadline_ist=new_fill,
            db_path=os.getenv("DB_PATH") or cls.DB_PATH,
        )
        persist_note = (
            f"Saved to {dotenv_path()} and {gate_path.name}."
            if written
            else f"Saved to {gate_path.name}."
        )
        state = "ON" if new_enabled else "OFF"
        return (
            "New-entry cutoff\n"
            f"Enabled: {state}\n"
            f"No new entries after: {new_cutoff} IST\n"
            f"Queued fills allowed until: {new_fill} IST\n\n"
            f"{persist_note} Applies immediately.\n"
            "Running trades are still managed until market close."
        )

    # When LTP is outside the signal entry_range, queue and retry instead of permanently skipping
    ENTRY_QUEUE_ENABLED = os.getenv("ENTRY_QUEUE_ENABLED", "true").lower() == "true"
    ENTRY_QUEUE_POLL_SEC = int(os.getenv("ENTRY_QUEUE_POLL_SEC", "30"))
    ENTRY_BREAKOUT_POLL_SEC = max(5, int(os.getenv("ENTRY_BREAKOUT_POLL_SEC", "5")))
    ENTRY_QUEUE_MAX_WAIT_MIN = int(os.getenv("ENTRY_QUEUE_MAX_WAIT_MIN", "240"))
    SIZE_ADVISORY_TTL_SEC = max(60, int(os.getenv("SIZE_ADVISORY_TTL_SEC", "900")))

    # Single-leg only: place a broker LIMIT at range edge and poll order status (spreads still use LTP queue)
    # SELL → limit price = range low (minimum premium for short).
    # BUY never rests a limit: it waits for the level. A small overshoot queues a short pullback.
    ENTRY_SINGLE_LIMIT_ORDER = os.getenv("ENTRY_SINGLE_LIMIT_ORDER", "true").lower() == "true"
    # A plain or range BUY may fill this many points above its stated buy level.
    ENTRY_BREAKOUT_BUFFER_PTS = max(0.0, float(os.getenv("ENTRY_BREAKOUT_BUFFER_PTS", "2")))
    # If LTP is above the buy buffer but within this many extra points, wait for a pullback.
    ENTRY_PULLBACK_WAIT_PTS = max(0.0, float(os.getenv("ENTRY_PULLBACK_WAIT_PTS", "8")))
    ENTRY_PULLBACK_WAIT_MIN = max(1, int(os.getenv("ENTRY_PULLBACK_WAIT_MIN", "8")))
    # Breakout fills only while LTP is this many points through the trigger, unless Active released the hold.
    ENTRY_BREAKOUT_CHASE_PTS = max(0.0, float(os.getenv("ENTRY_BREAKOUT_CHASE_PTS", "5")))
    # Wait for a pullback when the fill would leave this many points or fewer to T1.
    # Cheaper contracts use a smaller floor so Nifty-style 5-10 point T1 ladders still fill.
    ENTRY_MIN_T1_REWARD_PTS = max(0.0, float(os.getenv("ENTRY_MIN_T1_REWARD_PTS", "8")))
    # Hold live channel messages briefly so a burst can run in send-time order. 0 disables.
    SIGNAL_REORDER_WINDOW_SEC = max(0.0, float(os.getenv("SIGNAL_REORDER_WINDOW_SEC", "4")))
    # Live channel entries older than this are skipped; exits and updates still apply. 0 disables.
    SIGNAL_LIVE_ENTRY_MAX_AGE_MIN = max(0, int(os.getenv("SIGNAL_LIVE_ENTRY_MAX_AGE_MIN", "10")))
    # Failover protection: rest a LIMIT target at the broker. When false, the bot monitors targets.
    FALLBACK_RESTING_TARGETS = os.getenv("FALLBACK_RESTING_TARGETS", "true").lower() == "true"
    # Ignore a repeated identical channel post of the same text inside this window.
    DUPLICATE_SIGNAL_WINDOW_SEC = max(15, int(os.getenv("DUPLICATE_SIGNAL_WINDOW_SEC", "120")))
    # Replay recent signal-channel messages after startup or when a channel is armed.
    SIGNAL_CATCHUP_LOOKBACK_MIN = max(5, int(os.getenv("SIGNAL_CATCHUP_LOOKBACK_MIN", "90")))
    SIGNAL_CATCHUP_ENTRY_MAX_AGE_MIN = max(5, int(os.getenv("SIGNAL_CATCHUP_ENTRY_MAX_AGE_MIN", "20")))
    SIGNAL_CATCHUP_LIMIT = max(10, int(os.getenv("SIGNAL_CATCHUP_LIMIT", "40")))
    TELEGRAM_HTTP_RETRIES = max(1, int(os.getenv("TELEGRAM_HTTP_RETRIES", "3")))
    # Kept for deploy compatibility. BUY chase uses remaining T1 points, not this unused R:R floor.
    CHASE_MIN_RR = max(0.0, float(os.getenv("CHASE_MIN_RR", "1.0")))
    # Kept for deploy compatibility. BUY chase no longer selects a target by this index.
    CHASE_RR_TARGET_INDEX = min(3, max(1, int(os.getenv("CHASE_RR_TARGET_INDEX", "1"))))

    # Active-trade reconciliation watcher (broker positions vs local active_trades.json)
    ACTIVE_RECONCILE_ENABLED = os.getenv("ACTIVE_RECONCILE_ENABLED", "true").lower() == "true"
    ACTIVE_RECONCILE_POLL_SEC = max(10, int(os.getenv("ACTIVE_RECONCILE_POLL_SEC", "60")))
    # Auto re-arm OCO for carry-forward positions. Keep FALSE when broker already carries OCO overnight.
    AUTO_REARM_PROTECTION = os.getenv("AUTO_REARM_PROTECTION", "false").lower() == "true"
    AUTO_REARM_POLL_SEC = max(10, int(os.getenv("AUTO_REARM_POLL_SEC", "60")))
    # OCO protection plan integrity enforcement rollout:
    # - SHADOW: log mismatches only (no strict failure semantics)
    # - ENFORCE: mark integrity degraded and force repair paths.
    OCO_PLAN_ENFORCEMENT_MODE = os.getenv("OCO_PLAN_ENFORCEMENT_MODE", "ENFORCE").strip().upper()

    # Volatility schedule: drop OCO SL before market open auction, re-arm after spike window (IST).
    # Drop at VOL_SL_DROP_SL_TIME_IST cancels all OCO legs (no SL during opening spike).
    # Re-arm at VOL_SL_REARM_SL_TIME_IST recreates OCO with sl_true once the spike window passes.
    VOL_SL_SCHEDULE_ENABLED = os.getenv("VOL_SL_SCHEDULE_ENABLED", "false").lower() == "true"
    VOL_SL_DROP_SL_TIME_IST = os.getenv("VOL_SL_DROP_SL_TIME_IST", "09:10")   # HH:MM cancel OCO
    VOL_SL_REARM_SL_TIME_IST = os.getenv("VOL_SL_REARM_SL_TIME_IST", "09:20")  # HH:MM re-arm OCO
    VOL_SL_SCHEDULE_POLL_SEC = max(10, int(os.getenv("VOL_SL_SCHEDULE_POLL_SEC", "30")))
    VOL_SL_SKIP_WEEKENDS = os.getenv("VOL_SL_SKIP_WEEKENDS", "true").lower() == "true"

    # End-of-day completed-trades summary (IST).
    EOD_SUMMARY_ENABLED = os.getenv("EOD_SUMMARY_ENABLED", "true").lower() == "true"
    EOD_SUMMARY_POLL_SEC = max(10, int(os.getenv("EOD_SUMMARY_POLL_SEC", "30")))
    EOD_SUMMARY_SKIP_WEEKENDS = os.getenv("EOD_SUMMARY_SKIP_WEEKENDS", "true").lower() == "true"

    # Management actions queue (EXIT/TRAIL/RESTORE/TARGET updates).
    MGMT_QUEUE_ENABLED = os.getenv("MGMT_QUEUE_ENABLED", "true").lower() == "true"
    MGMT_QUEUE_POLL_SEC = max(5, int(os.getenv("MGMT_QUEUE_POLL_SEC", "10")))
    MGMT_QUEUE_MAX_RETRIES = max(1, int(os.getenv("MGMT_QUEUE_MAX_RETRIES", "20")))
    MGMT_QUEUE_TTL_MIN = max(5, int(os.getenv("MGMT_QUEUE_TTL_MIN", "360")))
    MARKET_OPEN_TIME_IST = os.getenv("MARKET_OPEN_TIME_IST", "09:15")
    MARKET_CLOSE_TIME_IST = os.getenv("MARKET_CLOSE_TIME_IST", "15:30")
    BROKER_WINDOW_PREOPEN_MIN = max(0, int(os.getenv("BROKER_WINDOW_PREOPEN_MIN", "15")))
    BROKER_WINDOW_POSTCLOSE_MIN = max(0, int(os.getenv("BROKER_WINDOW_POSTCLOSE_MIN", "15")))
    GROWW_AUTH_POLL_SEC = max(15, int(os.getenv("GROWW_AUTH_POLL_SEC", "60")))
    # Pause Groww get_access_token after HTTP 429 so a crash-loop cannot keep
    # exhausting the broker quota. Background auth watcher resumes after this.
    GROWW_TOKEN_COOLDOWN_SEC = max(60, int(os.getenv("GROWW_TOKEN_COOLDOWN_SEC", "180")))
    # Groww allows 150 access-token requests per 24h (30/min). Re-logins after the first are
    # spaced at least GROWW_TOKEN_REFRESH_MIN_SEC apart and capped per rolling 24h.
    GROWW_TOKEN_REFRESH_MIN_SEC = max(30, int(os.getenv("GROWW_TOKEN_REFRESH_MIN_SEC", "300")))
    GROWW_TOKEN_DAILY_MAX = max(1, int(os.getenv("GROWW_TOKEN_DAILY_MAX", "100")))

    # When False (default), EXTEND_RANGE for an unknown symbol is rejected instead of
    # silently becoming a fresh BUY. Set True only if you intentionally want that behaviour.
    EXTEND_RANGE_ALLOWS_ENTRY = os.getenv("EXTEND_RANGE_ALLOWS_ENTRY", "false").lower() == "true"

    # Pending leg_exits backfill: give up when the broker fill never appears
    # (expired contracts, missing order ids). Avoids unbounded reconcile loops.
    LEG_EXIT_BACKFILL_MAX_ATTEMPTS = max(1, int(os.getenv("LEG_EXIT_BACKFILL_MAX_ATTEMPTS", "30")))
    LEG_EXIT_BACKFILL_MAX_AGE_DAYS = max(1, int(os.getenv("LEG_EXIT_BACKFILL_MAX_AGE_DAYS", "3")))

    @classmethod
    def groww_accounts(cls) -> list[AccountConfig]:
        """
        Multi-account resolution (strict):
        - GROWW_ACCOUNTS_JSON must be provided and must contain at least one enabled account.
        - Every enabled account needs api_key (the Groww TOTP token) and totp_secret.
        """
        if not cls.GROWW_ACCOUNTS_JSON:
            raise ValueError("Missing GROWW_ACCOUNTS_JSON (multi-account mode is required).")
        accounts = parse_accounts_json(cls.GROWW_ACCOUNTS_JSON)
        enabled = [a for a in accounts if a.enabled]
        if not enabled:
            raise ValueError("GROWW_ACCOUNTS_JSON has no enabled accounts.")
        for a in enabled:
            if not str(a.api_key or "").strip():
                raise ValueError(
                    f"GROWW_ACCOUNTS_JSON account '{a.account_id}' is missing api_key "
                    "(use the Groww TOTP token)."
                )
            if not str(a.totp_secret or "").strip():
                raise ValueError(
                    f"GROWW_ACCOUNTS_JSON account '{a.account_id}' is missing totp_secret "
                    "(the secret shown when generating the Groww TOTP token)."
                )
        return accounts

    @classmethod
    def signal_channels(cls) -> list[SignalChannel]:
        """Signal channels in list order. A ``:disabled`` entry is stored but not read."""
        return parse_signal_channels(os.getenv("TELEGRAM_SIGNAL_CHAT_IDS"))

    @classmethod
    def enabled_signal_chat_ids(cls) -> list[int]:
        return [channel.chat_id for channel in cls.signal_channels() if channel.enabled]

    @classmethod
    def is_enabled_signal_chat(cls, chat_id) -> bool:
        parsed = parse_chat_id(chat_id)
        return parsed is not None and parsed in cls.enabled_signal_chat_ids()

    @classmethod
    def set_signal_channels(cls, channels) -> str:
        """Replace the signal-channel list in memory, .env, and telegram_chats.json."""
        cleaned = parse_signal_channels(channels)
        if not cleaned:
            raise ValueError("At least one signal channel is required.")
        formatted = format_signal_channels(cleaned)
        os.environ["TELEGRAM_SIGNAL_CHAT_IDS"] = formatted
        os.environ.pop("TELEGRAM_SIGNAL_CHAT_ID", None)
        os.environ.pop("TELEGRAM_TARGET_CHAT_ID", None)

        env_written = False
        env_path = dotenv_path()
        if env_path.exists():
            update_env_var("TELEGRAM_SIGNAL_CHAT_IDS", formatted, env_path)
            remove_env_var("TELEGRAM_SIGNAL_CHAT_ID", env_path)
            remove_env_var("TELEGRAM_TARGET_CHAT_ID", env_path)
            env_written = True

        file_path = save_telegram_chats(
            signal_channels=cleaned,
            alerts_chat_id=cls.alerts_chat_id(),
            command_chat_id=cls.command_chat_id(),
            db_path=os.getenv("DB_PATH") or cls.DB_PATH,
        )
        if env_written:
            return f"Saved to {env_path.name} and {file_path.name}. Applies immediately and on restart."
        return f"Saved to {file_path.name}. Applies immediately and on restart."

    @classmethod
    def add_signal_channel(cls, chat_id: int) -> str:
        parsed = parse_chat_id(chat_id)
        if parsed is None:
            raise ValueError("Chat id must be a non-zero integer.")
        channels: list[SignalChannel] = []
        found = False
        for channel in cls.signal_channels():
            if channel.chat_id == parsed:
                channels.append(SignalChannel(parsed, True))
                found = True
            else:
                channels.append(channel)
        if not found:
            channels.append(SignalChannel(parsed, True))
        note = cls.set_signal_channels(channels)
        return f"Signal channel {parsed} enabled.\n{note}"

    @classmethod
    def remove_signal_channel(cls, chat_id: int) -> str:
        parsed = parse_chat_id(chat_id)
        if parsed is None:
            raise ValueError("Chat id must be a non-zero integer.")
        channels = [channel for channel in cls.signal_channels() if channel.chat_id != parsed]
        if len(channels) == len(cls.signal_channels()):
            raise ValueError(f"Signal channel {parsed} is not in the list.")
        note = cls.set_signal_channels(channels)
        return f"Signal channel {parsed} removed.\n{note}"

    @classmethod
    def set_signal_channel_enabled(cls, chat_id: int, enabled: bool) -> str:
        parsed = parse_chat_id(chat_id)
        if parsed is None:
            raise ValueError("Chat id must be a non-zero integer.")
        channels: list[SignalChannel] = []
        found = False
        for channel in cls.signal_channels():
            if channel.chat_id == parsed:
                channels.append(SignalChannel(parsed, bool(enabled)))
                found = True
            else:
                channels.append(channel)
        if not found:
            raise ValueError(f"Signal channel {parsed} is not in the list.")
        note = cls.set_signal_channels(channels)
        state = "enabled" if enabled else "disabled"
        return f"Signal channel {parsed} {state}.\n{note}"

    @classmethod
    def alerts_chat_id(cls) -> int | None:
        """Channel the admin bot posts every alert into. Falls back to the admin DM."""
        explicit = parse_chat_id(os.getenv("TELEGRAM_ALERTS_CHAT_ID"))
        if explicit is not None:
            return explicit
        return cls.ADMIN_ID if isinstance(cls.ADMIN_ID, int) else None

    @classmethod
    def command_chat_id(cls) -> int | None:
        """Chat where the admin bot accepts commands. Falls back to the admin DM."""
        explicit = parse_chat_id(os.getenv("TELEGRAM_COMMAND_CHAT_ID"))
        if explicit is not None:
            return explicit
        return cls.ADMIN_ID if isinstance(cls.ADMIN_ID, int) else None

    @classmethod
    def set_telegram_chat(cls, role: str, chat_id: int) -> str:
        """
        Update one chat id in memory, .env when that file exists, and the
        runtime file that wins on the next process start.
        """
        role_key = str(role or "").strip().lower()
        parsed = parse_chat_id(chat_id)
        if parsed is None:
            raise ValueError("Chat id must be a non-zero integer.")
        if role_key == "signal":
            raise ValueError("Use add_signal_channel, remove_signal_channel, or set_signal_channel_enabled.")
        elif role_key == "alerts":
            keys = ("TELEGRAM_ALERTS_CHAT_ID",)
        elif role_key in ("commands", "command"):
            keys = ("TELEGRAM_COMMAND_CHAT_ID",)
        else:
            raise ValueError(f"Unknown chat role '{role}'.")

        for key in keys:
            os.environ[key] = str(parsed)

        env_written = False
        env_path = dotenv_path()
        if env_path.exists():
            for key in keys:
                update_env_var(key, str(parsed), env_path)
            env_written = True

        file_path = save_telegram_chats(
            signal_channels=cls.signal_channels(),
            alerts_chat_id=cls.alerts_chat_id(),
            command_chat_id=cls.command_chat_id(),
            db_path=os.getenv("DB_PATH") or cls.DB_PATH,
        )
        if env_written:
            return f"Saved to {env_path.name} and {file_path.name}. Applies immediately and on restart."
        return f"Saved to {file_path}. Applies immediately and on restart."

    @classmethod
    def set_fixed_lots(cls, *, index: int | None = None, stock: int | None = None) -> str:
        """
        Update fixed-mode lot counts in memory, .env when that file exists,
        and the runtime file that wins on the next process start.
        """
        if index is None and stock is None:
            raise ValueError("No fixed lot count to update.")

        new_index = int(cls.INDEX_ORDER_LOTS_COUNT)
        new_stock = int(cls.STOCK_ORDER_LOTS_COUNT)
        errors: list[str] = []
        if index is not None:
            parsed = parse_fixed_lots(index, cap=int(cls.INDEX_MAX_LOTS))
            if parsed is None:
                errors.append(
                    f"Index fixed lots must be a whole number from 1 to {int(cls.INDEX_MAX_LOTS)}."
                )
            else:
                new_index = parsed
        if stock is not None:
            parsed = parse_fixed_lots(stock, cap=int(cls.STOCK_MAX_LOTS))
            if parsed is None:
                errors.append(
                    f"Stock fixed lots must be a whole number from 1 to {int(cls.STOCK_MAX_LOTS)}."
                )
            else:
                new_stock = parsed
        if errors:
            raise ValueError(" ".join(errors))

        cls.INDEX_ORDER_LOTS_COUNT = new_index
        cls.STOCK_ORDER_LOTS_COUNT = new_stock
        os.environ["INDEX_ORDER_LOTS_COUNT"] = str(new_index)
        os.environ["STOCK_ORDER_LOTS_COUNT"] = str(new_stock)

        env_written = False
        env_path = dotenv_path()
        if env_path.exists():
            update_env_var("INDEX_ORDER_LOTS_COUNT", str(new_index), env_path)
            update_env_var("STOCK_ORDER_LOTS_COUNT", str(new_stock), env_path)
            env_written = True

        file_path = save_fixed_lots(
            index_lots=new_index,
            stock_lots=new_stock,
            db_path=os.getenv("DB_PATH") or cls.DB_PATH,
        )
        where = (
            f"Saved to {env_path.name} and {file_path.name}."
            if env_written
            else f"Saved to {file_path.name}."
        )
        return (
            "Fixed lots\n"
            f"Index: {new_index} (max {int(cls.INDEX_MAX_LOTS)})\n"
            f"Stock: {new_stock} (max {int(cls.STOCK_MAX_LOTS)})\n\n"
            f"{where} Applies immediately for new entries and on restart.\n"
            "Open trades and queued orders keep their current quantity.\n"
            "Accounts without a per-account override use these defaults.\n"
            "Fixed/risk mode is unchanged and still resets on restart."
        )

    @classmethod
    def set_target_policy(
        cls,
        *,
        single_lot_trail_enabled: bool | None = None,
        target_split_2: str | None = None,
        target_split_3: str | None = None,
    ) -> str:
        """
        Update the 1-lot trail flag and/or target split ratios in memory,
        .env when that file exists, and the runtime file that wins on restart.
        """
        if (
            single_lot_trail_enabled is None
            and target_split_2 is None
            and target_split_3 is None
        ):
            raise ValueError("No target policy setting to update.")

        new_trail = bool(cls.SINGLE_LOT_TRAIL_ENABLED)
        new_split_2 = str(cls.TARGET_SPLIT_2 or "").strip()
        new_split_3 = str(cls.TARGET_SPLIT_3 or "").strip()
        errors: list[str] = []
        if single_lot_trail_enabled is not None:
            new_trail = bool(single_lot_trail_enabled)
        if target_split_2 is not None:
            parsed_2 = parse_target_split(target_split_2, 2)
            if parsed_2 is None:
                errors.append(
                    "Two-target split must be two whole numbers that sum to 100, for example 20:80."
                )
            else:
                new_split_2 = parsed_2
        if target_split_3 is not None:
            parsed_3 = parse_target_split(target_split_3, 3)
            if parsed_3 is None:
                errors.append(
                    "Three-target split must be three whole numbers that sum to 100, for example 10:20:70."
                )
            else:
                new_split_3 = parsed_3
        if errors:
            raise ValueError(" ".join(errors))

        cls.SINGLE_LOT_TRAIL_ENABLED = new_trail
        cls.TARGET_SPLIT_2 = new_split_2
        cls.TARGET_SPLIT_3 = new_split_3
        os.environ["SINGLE_LOT_TRAIL_ENABLED"] = "true" if new_trail else "false"
        os.environ["TARGET_SPLIT_2"] = new_split_2
        os.environ["TARGET_SPLIT_3"] = new_split_3

        env_written = False
        env_path = dotenv_path()
        if env_path.exists():
            update_env_var("SINGLE_LOT_TRAIL_ENABLED", "true" if new_trail else "false", env_path)
            update_env_var("TARGET_SPLIT_2", new_split_2, env_path)
            update_env_var("TARGET_SPLIT_3", new_split_3, env_path)
            env_written = True

        file_path = save_target_policy(
            single_lot_trail_enabled=new_trail,
            target_split_2=new_split_2,
            target_split_3=new_split_3,
            db_path=os.getenv("DB_PATH") or cls.DB_PATH,
        )
        where = (
            f"Saved to {env_path.name} and {file_path.name}."
            if env_written
            else f"Saved to {file_path.name}."
        )
        trail_state = "ON" if new_trail else "OFF"
        off_note = (
            "New 1-lot entries book T1 while trail is OFF."
            if not new_trail
            else "New 1-lot entries aim at the last listed target while trail is ON."
        )
        return (
            "Target policy\n"
            f"1-lot trail: {trail_state}\n"
            f"2-target split: {new_split_2}\n"
            f"3-target split: {new_split_3}\n\n"
            f"{where} Applies immediately for new entries and on restart.\n"
            f"{off_note}\n"
            "Open trades keep their current OCO legs and stop."
        )


def _lots_count_from_env(key: str, current: int) -> int:
    try:
        value = int(os.getenv(key, str(current)))
    except (TypeError, ValueError):
        return max(1, int(current))
    return value if value >= 1 else max(1, int(current))


load_account_settings_overrides(Config.DB_PATH)
Config.GROWW_ACCOUNTS_JSON = os.getenv("GROWW_ACCOUNTS_JSON", "").strip()
load_entry_gate_overrides(Config.DB_PATH)
Config.INDEX_FNO_ENABLED = os.getenv("INDEX_FNO_ENABLED", "true").lower() == "true"
Config.STOCK_FNO_ENABLED = os.getenv("STOCK_FNO_ENABLED", "true").lower() == "true"
Config.NEW_ENTRY_CUTOFF_ENABLED = os.getenv("NEW_ENTRY_CUTOFF_ENABLED", "true").lower() == "true"
load_fixed_lots_overrides(Config.DB_PATH)
Config.INDEX_ORDER_LOTS_COUNT = _lots_count_from_env(
    "INDEX_ORDER_LOTS_COUNT", Config.INDEX_ORDER_LOTS_COUNT
)
Config.STOCK_ORDER_LOTS_COUNT = _lots_count_from_env(
    "STOCK_ORDER_LOTS_COUNT", Config.STOCK_ORDER_LOTS_COUNT
)
load_target_policy_overrides(Config.DB_PATH)
Config.SINGLE_LOT_TRAIL_ENABLED = (
    os.getenv("SINGLE_LOT_TRAIL_ENABLED", "true").lower() == "true"
)
Config.TARGET_SPLIT_2 = os.getenv("TARGET_SPLIT_2", Config.TARGET_SPLIT_2).strip()
Config.TARGET_SPLIT_3 = os.getenv("TARGET_SPLIT_3", Config.TARGET_SPLIT_3).strip()
load_telegram_chat_overrides(Config.DB_PATH)
Config.NEW_ENTRY_CUTOFF_IST = Config.cutoff_hhmm()
Config.NEW_ENTRY_FILL_DEADLINE_IST = Config.fill_deadline_hhmm()

