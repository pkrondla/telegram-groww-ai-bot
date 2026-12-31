import json
import uuid
import os
import re
import csv
import copy
import time
import tempfile
import threading
import datetime
import math
import pytz
from src.core.config import Config
from src.core.metrics import metrics
from src.persistence.db import db
from src.trading.execution.book_key import book_key, broker_symbol, channel_id_of, is_book_key
from src.core.logger import logger
from src.trading.state.trade_fsm import TradeState, record_has_fill_evidence
from src.trading.reference.option_symbols import (
    INDEX_UNDERLYINGS as _SHARED_INDEX_UNDERLYINGS,
    build_index_monthly_symbol,
    build_index_weekly_symbol,
    is_index_fno,
    parse_expiry_date_field,
    weekly_token_to_month,
)
from src.trading.execution.groww_egress import (
    bind_groww_client,
    groww_egress,
    verify_account_egress,
)

# Shared across accounts so two Groww clients do not double-hit LTP for the same contract.
_LTP_CACHE: dict[tuple[str, str, str], tuple[float, float]] = {}
_LTP_CACHE_TTL_SEC = 3.0
_LTP_STALE_SEC = 30.0
_LTP_CACHE_LOCK = threading.Lock()
_LTP_RATE_LIMIT_RE = re.compile(r"rate limit|too many requests|429", re.I)

from src.trading.execution.protection_fallback import (
    OcoFallbackRequired,
    ProtectionFallbackMixin,
    _identity as _protection_identity,
    fallback_rearm,
    protection_lock,
    serialized_protection,
    wait_for_broker,
)


from src.trading.execution.split_protection import (
    SplitProtectionMixin,
    current_split_id,
    fill_missing as fill_split_missing,
    get_levels as get_split_levels,
    merge_entry_data,
    split_entry_context,
)


class Trader(SplitProtectionMixin, ProtectionFallbackMixin):
    """
    Handles order execution, instrument lookup, and local state management for Groww.

    When dry_run is True, only *entry* placement is skipped (MARKET/LIMIT BUY or SELL that
    opens a position, plus OCO attach after entry, and broker LIMIT rows for that path).
    LTP/quotes, instrument resolution, and pending-queue LTP polls still call Groww when
    the key is set.

    EXIT_ALL / TRAIL_SL / RESTORE_SL / UPDATE_TGT: if active_trades.json holds a real broker
    smart-order id, those APIs run against Groww. If the id is DRY_RUN_PLACEHOLDER_ORDER_ID
    (entry was simulated), management is local-only — no broker call, since there is no
    position/OCO.
    """
    
    # Stored in active_trades.json when a BUY was validated in dry run but not sent to Groww.
    DRY_RUN_PLACEHOLDER_ORDER_ID = "DRY_RUN_NO_ORDER"
    _SL_PROGRESS_STAGES = ("NONE", "T1_HIT", "T2_HIT", "T1_TOUCHED", "T2_TOUCHED")
    SMART_SEGMENT = "FNO"
    # GrowwBot entries use NRML. ORB on the same account uses MIS — never treat MIS net as ours.
    DEFAULT_PRODUCT = "NRML"
    _OCO_DONE_STATUSES = frozenset({"COMPLETED", "COMPLETE", "FILLED", "EXECUTED", "TRIGGERED"})
    # Shared across accounts so one 429 cools down every subsequent token fetch.
    _token_cooldown_until = 0.0
    INDEX_UNDERLYINGS = _SHARED_INDEX_UNDERLYINGS
    EXIT_LOCK_TTL_SECONDS = 180
    
    def __init__(
        self,
        dry_run=True,
        *,
        account_id: str,
        account_name: str | None = None,
        api_key: str | None = None,
        totp_secret: str | None = None,
        account_capital_inr: float = 0.0,
        index_order_lots: int | None = None,
        stock_order_lots: int | None = None,
        source_ip: str | None = None,
        static_ip: str | None = None,
    ):
        self.account_id = str(account_id or "").strip()
        if not self.account_id:
            raise ValueError("Trader requires non-empty account_id")
        self.account_name = str(account_name or self.account_id)
        self._api_key_override = str(api_key or "")
        self._totp_secret_override = str(totp_secret or "")
        self.source_ip = str(source_ip or "").strip()
        self.static_ip = str(static_ip or "").strip()
        self._egress_ok = not bool(self.source_ip)
        self._egress_verified_mono: float | None = None
        # Access-token lifecycle (Groww tokens expire daily at 06:00 IST).
        self._token_lock = threading.RLock()
        self._token_issued_at = None  # tz-aware datetime (IST) of the last successful login
        # None = never attempted. Must not be 0.0: time.monotonic() is time-since-boot, so on a
        # freshly booted host (< refresh-min-gap uptime) 0.0 would throttle the very first login.
        self._last_token_attempt_mono: float | None = None
        self._last_totp_step = None
        self._token_fetch_times: list[float] = []  # monotonic times of fetches in rolling 24h
        try:
            self.account_capital_inr = max(0.0, float(account_capital_inr or 0.0))
        except Exception:
            self.account_capital_inr = 0.0
        self.index_order_lots = self._optional_lot_override(index_order_lots)
        self.stock_order_lots = self._optional_lot_override(stock_order_lots)
        self.dry_run = dry_run
        self.active_trades_file = "active_trades.json"
        self.pending_trades_file = "pending_trades.json"
        self.pending_management_file = "pending_management.json"
        self._instrument_cache = None  # lazy-loaded dict[(exchange,trading_symbol)] -> row dict
        self._instrument_cache_lock = threading.Lock()
        self._file_lock = threading.Lock()
        self._pending_lock = threading.Lock()
        self._pending_epoch = 0
        self._trail_warned: set[tuple[str, str]] = set()
        self._closed_entry_order_ids: set[str] = set()
        self._slice_locks_guard = threading.Lock()
        self._slice_locks: dict[str, threading.Lock] = {}
        self._signal_channel = threading.local()
        self.place_entry_orders = not dry_run
        self._access_token = None

        self.client = None
        self._initialize_groww_client(log_fail=True)

    @staticmethod
    def _is_groww_rate_limit_error(exc: BaseException) -> bool:
        msg = str(exc).lower()
        return any(
            token in msg
            for token in ("rate limit", "ratelimit", "too many requests", "429")
        )

    @classmethod
    def _groww_token_cooldown_remaining(cls) -> float:
        return max(0.0, cls._token_cooldown_until - time.monotonic())

    @classmethod
    def _arm_groww_token_cooldown(cls, reason: str) -> None:
        cooldown = max(60, int(getattr(Config, "GROWW_TOKEN_COOLDOWN_SEC", 180)))
        cls._token_cooldown_until = time.monotonic() + cooldown
        logger.warning(
            "Groww token fetch paused for %ds after rate limit (%s). "
            "Do not restart the bot until this cooldown ends.",
            cooldown,
            reason[:160],
        )

    # ------------------------------------------------------------------
    # Groww authentication (TOTP flow: no daily manual approval needed)
    # ------------------------------------------------------------------
    _TOTP_STEP_SEC = 30
    _TOKEN_EXPIRY_HOUR_IST = 6  # Groww access tokens expire daily at 06:00 IST
    _TOKEN_WINDOW_SEC = 86400

    @staticmethod
    def _is_groww_totp_error(exc: BaseException) -> bool:
        msg = str(exc).lower()
        return any(t in msg for t in ("totp", "otp", "invalid", "bad request", "400"))

    @staticmethod
    def _is_groww_auth_error(exc: BaseException) -> bool:
        msg = str(exc).lower()
        return any(
            t in msg
            for t in (
                "401", "403", "unauthor", "unauthenticated", "forbidden",
                "expired", "invalid token", "invalid access token",
            )
        )

    def _token_is_stale(self, now=None) -> bool:
        """True when the current access token was issued before the latest 06:00 IST expiry."""
        issued = self._token_issued_at
        if issued is None:
            return False
        ist = pytz.timezone("Asia/Kolkata")
        now = now or datetime.datetime.now(ist)
        boundary = now.replace(hour=self._TOKEN_EXPIRY_HOUR_IST, minute=0, second=0, microsecond=0)
        if now < boundary:
            boundary -= datetime.timedelta(days=1)
        return issued < boundary

    def _fetch_access_token(self, api_key: str, totp_secret: str) -> str:
        """Exchange the Groww TOTP token + a fresh TOTP code for a daily access token."""
        import pyotp
        from growwapi import GrowwAPI

        # Never submit the same 30s TOTP code twice; wait for the next window if needed.
        step = int(time.time() // self._TOTP_STEP_SEC)
        if self._last_totp_step == step:
            time.sleep(self._TOTP_STEP_SEC - (time.time() % self._TOTP_STEP_SEC) + 0.5)
            step = int(time.time() // self._TOTP_STEP_SEC)
        self._last_totp_step = step
        code = pyotp.TOTP(totp_secret).now()
        with groww_egress(self.source_ip):
            return GrowwAPI.get_access_token(api_key=api_key, totp=code)

    def _refresh_access_token(self, reason: str) -> bool:
        """
        Re-login with TOTP (throttled/capped inside _initialize_groww_client).
        Returns True only when a new access token was actually obtained.
        """
        if not str(self._totp_secret_override or "").strip():
            return False
        before = self._access_token
        logger.info("Groww re-login for account %s (%s).", self.account_id, reason)
        self._initialize_groww_client(log_fail=True)
        return self.client is not None and bool(self._access_token) and self._access_token != before

    def _initialize_groww_client(self, *, log_fail: bool = True) -> bool:
        with self._token_lock:
            return self._initialize_groww_client_locked(log_fail=log_fail)

    def _initialize_groww_client_locked(self, *, log_fail: bool) -> bool:
        api_key = str(self._api_key_override or "").strip()
        totp_secret = str(self._totp_secret_override or "").strip()
        if not api_key or not totp_secret:
            if log_fail:
                logger.warning(
                    "Groww api_key (TOTP token) or totp_secret missing for account %s. "
                    "Groww client not initialized.",
                    self.account_id,
                )
            self.client = None
            return False
        is_refresh = self._token_issued_at is not None
        if not self._ensure_account_egress(log_fail=log_fail):
            if not is_refresh:
                self.client = None
            return False
        remaining = self._groww_token_cooldown_remaining()
        if remaining > 0:
            if log_fail:
                logger.warning(
                    "Skipping Groww token fetch for account %s (rate-limit cooldown, %.0fs left).",
                    self.account_id,
                    remaining,
                )
            return self.client is not None

        now_mono = time.monotonic()
        if self._last_token_attempt_mono is not None:
            min_gap = max(30, int(getattr(Config, "GROWW_TOKEN_REFRESH_MIN_SEC", 300)))
            if now_mono - self._last_token_attempt_mono < min_gap:
                return self.client is not None
        self._token_fetch_times = [
            t for t in self._token_fetch_times if now_mono - t < self._TOKEN_WINDOW_SEC
        ]
        daily_max = max(1, int(getattr(Config, "GROWW_TOKEN_DAILY_MAX", 100)))
        if len(self._token_fetch_times) >= daily_max:
            if log_fail:
                logger.error(
                    "Groww token fetch cap reached for account %s (%d in 24h; Groww limit is 150).",
                    self.account_id,
                    len(self._token_fetch_times),
                )
            return self.client is not None

        try:
            from growwapi import GrowwAPI

            self._last_token_attempt_mono = now_mono
            self._token_fetch_times.append(now_mono)
            token = None
            token_error: BaseException | None = None
            try:
                token = self._fetch_access_token(api_key, totp_secret)
            except Exception as e:
                token_error = e
                if not self._is_groww_rate_limit_error(e) and self._is_groww_totp_error(e):
                    # Likely clock drift / a code that was just consumed: retry once with the next code.
                    if log_fail:
                        logger.warning(f"Groww TOTP login rejected ({e}); retrying once with a fresh code.")
                    try:
                        token = self._fetch_access_token(api_key, totp_secret)
                        token_error = None
                    except Exception as e2:
                        token_error = e2
                if token_error is not None:
                    if self._is_groww_rate_limit_error(token_error):
                        self._arm_groww_token_cooldown(str(token_error))
                    if log_fail:
                        logger.error(f"Groww access token fetch failed: {token_error}")

            if not token:
                # No fallback to the raw api_key: a TOTP token is not a bearer token.
                if not is_refresh:
                    self._access_token = None
                    self.client = None
                return self.client is not None

            self._access_token = token
            self._token_issued_at = datetime.datetime.now(pytz.timezone("Asia/Kolkata"))
            with groww_egress(self.source_ip):
                raw_client = GrowwAPI(self._access_token)
            self.client = bind_groww_client(raw_client, self.source_ip)
            if log_fail:
                if is_refresh:
                    logger.info("Groww access token refreshed for account %s.", self.account_id)
                elif self.place_entry_orders:
                    logger.info("Trader initialized in LIVE mode (entry orders enabled).")
                else:
                    logger.info(
                        "Trader initialized in DRY RUN mode (entry BUY/SELL placement disabled; "
                        "quotes / LTP / exit-modify APIs still active if key is set)."
                    )
            return True
        except Exception as e:
            if log_fail:
                logger.error(f"Groww client init failed for account {self.account_id}: {e}")
            if not is_refresh:
                self.client = None
            return self.client is not None

    def _ensure_account_egress(self, *, log_fail: bool = True) -> bool:
        """Verify this account's Groww calls leave from the configured Elastic IP."""
        if not self.source_ip:
            self._egress_ok = True
            return True
        if (
            self._egress_ok
            and self._egress_verified_mono is not None
            and (time.monotonic() - self._egress_verified_mono) < 60
        ):
            return True
        ok, observed, error = False, "", ""
        for attempt in range(3):
            ok, observed, error = verify_account_egress(self.source_ip, self.static_ip)
            if ok:
                break
            err_text = str(error or "").lower()
            transient = any(
                token in err_text
                for token in ("10049", "cannot assign requested address", "timed out", "temporarily")
            )
            if not transient or attempt >= 2:
                break
            logger.warning(
                "Groww egress check retry %s for account %s: %s",
                attempt + 1,
                self.account_id,
                error,
            )
            time.sleep(1.0)
        self._egress_ok = bool(ok)
        if not ok:
            self._egress_verified_mono = None
        if ok:
            self._egress_verified_mono = time.monotonic()
            logger.info(
                "Groww egress verified for account %s: source_ip=%s static_ip=%s.",
                self.account_id,
                self.source_ip,
                self.static_ip,
            )
            return True
        if log_fail:
            logger.error(
                "Groww egress check failed for account %s (source_ip=%s static_ip=%s observed=%s): %s. "
                "Live Groww calls for this account are blocked.",
                self.account_id,
                self.source_ip,
                self.static_ip,
                observed or "n/a",
                error,
            )
        return False

    # Limit concurrent Groww broker API calls across all threads.
    _broker_semaphore = threading.Semaphore(3)

    # Groww HTTP status / exception substrings treated as transient and worth retrying.
    _TRANSIENT_BROKER_ERRORS = (
        "429", "rate limit", "ratelimit",
        "503", "502", "500", "server error",
        "timeout", "timed out", "connection",
        "temporarily unavailable",
    )

    def _groww_call(self, fn, *args, **kwargs):
        """
        Execute a single Groww API call with:
        - a shared semaphore (max 3 concurrent broker calls)
        - up to 3 attempts with exponential backoff (2 s, 4 s) on transient errors
        """
        metrics.increment("broker_calls")
        last_err: Exception | None = None
        auth_retried = False
        for attempt in range(1, 4):
            try:
                with self._broker_semaphore:
                    return fn(*args, **kwargs)
            except Exception as e:
                last_err = e
                err_str = str(e).lower()
                is_transient = any(k in err_str for k in self._TRANSIENT_BROKER_ERRORS)
                # Expired/invalid access token: re-login via TOTP once, then retry the call.
                if (
                    not is_transient
                    and not auth_retried
                    and attempt < 3
                    and str(self._totp_secret_override or "").strip()
                    and self._is_groww_auth_error(e)
                ):
                    auth_retried = True
                    old_client = self.client
                    if self._refresh_access_token("auth error on broker call"):
                        owner = getattr(fn, "__self__", None)
                        if owner is not None and owner is old_client and self.client is not None:
                            fn = getattr(self.client, getattr(fn, "__name__", ""), fn)
                        continue
                if is_transient and attempt < 3:
                    wait = 2 ** attempt  # 2 s, 4 s
                    logger.warning(
                        "[BROKER] Attempt %d transient error (%s) — retrying in %ds.",
                        attempt, str(e)[:80], wait,
                    )
                    metrics.increment("broker_retries")
                    time.sleep(wait)
                else:
                    break
        metrics.increment("broker_failed")
        raise last_err

    @property
    def execute_orders(self) -> bool:
        """Alias for place_entry_orders (entry BUY/SELL placement only)."""
        return self.place_entry_orders

    @execute_orders.setter
    def execute_orders(self, value: bool) -> None:
        self.place_entry_orders = bool(value)
        self.dry_run = not bool(value)

    def check_connection(self, *, log_fail: bool = True):
        """
        Verifies login with Groww.
        """
        if self.client is None:
            self._initialize_groww_client(log_fail=log_fail)
        elif self._token_is_stale():
            # Access tokens expire daily at 06:00 IST; renew with TOTP before using it.
            self._refresh_access_token("access token passed 06:00 IST expiry")
        if self.client is None:
            return False
        try:
            # Simple profile check to verify token (growwapi doesn't expose get_balance)
            self.client.get_user_profile()
            logger.info("Groww connection verified.")
            return True
        except Exception as e:
            if log_fail:
                logger.error(f"Groww Connection Error: {str(e)}")
            # Immediate re-init after 403/429 doubles token fetches during a crash loop.
            if self._is_groww_rate_limit_error(e) or self._groww_token_cooldown_remaining() > 0:
                return False
            # Token may be expired/invalid; re-login with TOTP (throttled) and retry once.
            self._initialize_groww_client(log_fail=log_fail)
            if self.client is None:
                return False
            try:
                self.client.get_user_profile()
                logger.info("Groww connection verified.")
                return True
            except Exception as e2:
                if log_fail:
                    logger.error(f"Groww Connection Error: {str(e2)}")
                return False

    def check_trading_access(self, *, log_fail: bool = True) -> bool:
        """
        Verifies that trading-related API endpoints are accessible from current IP.
        This catches static-IP whitelist issues early at startup.
        """
        if self.client is None:
            if log_fail:
                logger.error("Groww trading access check failed: client not initialized.")
            return False
        if self.source_ip and not self._egress_ok:
            if log_fail:
                logger.error(
                    "Groww trading access check failed for account %s: egress IP is not verified.",
                    self.account_id,
                )
            return False
        try:
            # Read-only trading endpoint, but guarded by the same infra controls.
            self.client.get_positions_for_user(segment="FNO")
            logger.info(
                "Groww trading endpoint access verified for account %s (FNO positions API).",
                self.account_id,
            )
            return True
        except Exception as e:
            msg = str(e)
            if log_fail:
                if "unregistered ip" in msg.lower():
                    logger.error(
                        "Groww trading access denied for account %s: Request from unregistered IP address. "
                        "Register static_ip %s on this Groww account and retry.",
                        self.account_id,
                        self.static_ip or "the bot host public IP",
                    )
                else:
                    logger.error(f"Groww trading access check failed: {msg}")
            return False

    @serialized_protection
    def reconcile_trades(self):
        """
        Synchronizes local active_trades.json with the broker's live state.
        Removes trades that were closed manually or were cancelled.
        """
        try:
            if self.client is None:
                logger.warning("Reconciliation skipped: Groww client not initialized.")
                return

            local_trades = self._load_active_trades()
            if not local_trades:
                return

            logger.info(f"Reconciling {len(local_trades)} active trades with Groww...")
            # Default map is this bot's product (NRML); per-symbol product is checked below.
            positions_map = self._active_positions_map(product=self.DEFAULT_PRODUCT)

            updated_trades = {}
            fallback_states = self._pf_all()
            for symbol, raw in local_trades.items():
                rec = self._normalize_active_trade_record(raw)
                if symbol in fallback_states:
                    updated_trades[symbol] = rec
                    continue
                product = self._record_product(rec)
                owned = self._owned_remaining_qty(rec)
                if product == self.DEFAULT_PRODUCT:
                    pos = positions_map.get(broker_symbol(symbol))
                    broker_qty = self._position_quantity(pos) if pos else 0
                else:
                    _, broker_qty = self._get_open_position_for_symbol(symbol, product=product)
                if owned > 0 and broker_qty != 0:
                    rec_aligned, shrunk = self._align_remaining_to_nrml_broker(rec, broker_qty)
                    updated_trades[symbol] = rec_aligned if shrunk else rec
                else:
                    logger.info(
                        f"Reconciliation: {symbol} not open for this bot "
                        f"(owned={owned}, broker_{product}={broker_qty}). Removing from bot memory."
                    )

            self._commit_reconciled_book(local_trades, updated_trades)
            logger.info("Trade reconciliation complete.")
        except Exception as e:
            logger.error(f"Reconciliation Error: {str(e)}")

    @staticmethod
    def _today_ist_iso() -> str:
        # Keep date logic simple and deterministic without extra deps.
        return (datetime.datetime.utcnow() + datetime.timedelta(hours=5, minutes=30)).date().isoformat()

    @staticmethod
    def _now_ist() -> datetime.datetime:
        return datetime.datetime.now(pytz.timezone("Asia/Kolkata"))

    @classmethod
    def _now_ist_iso(cls) -> str:
        return cls._now_ist().isoformat(timespec="seconds")

    @staticmethod
    def _parse_iso_timestamp_to_ist(raw) -> datetime.datetime | None:
        """Parse broker ISO timestamps (naive → IST; aware → converted to IST)."""
        if raw is None:
            return None
        s = str(raw).strip()
        if not s:
            return None
        ist = pytz.timezone("Asia/Kolkata")
        try:
            if s.endswith("Z"):
                s = s[:-1] + "+00:00"
            dt = datetime.datetime.fromisoformat(s)
            if dt.tzinfo is None:
                return ist.localize(dt)
            return dt.astimezone(ist)
        except (ValueError, TypeError, OSError):
            return None

    def _smart_order_payload_is_live_protection(self, payload: dict) -> tuple[bool, str]:
        """
        True if the OCO smart order can still protect a position: not a terminal
        status and not past expire_at (exchange day / session end from API).
        """
        if not isinstance(payload, dict) or not payload:
            return False, "empty_payload"
        st = str(payload.get("status") or "").upper().strip()
        terminal = {
            "CANCELLED",
            "CANCELED",
            "COMPLETED",
            "COMPLETE",
            "FILLED",
            "REJECTED",
            "FAILED",
            "EXPIRED",
            "REJECT",
        }
        if st in terminal:
            return False, f"status={st}"
        for key in ("expire_at", "expireAt"):
            raw = payload.get(key)
            if not raw:
                continue
            exp = self._parse_iso_timestamp_to_ist(raw)
            if exp is not None and self._now_ist() > exp:
                return False, f"past_{key}"
        return True, ""

    @staticmethod
    def _parse_hhmm_ist(s: str) -> tuple[int, int] | None:
        raw = str(s or "").strip()
        m = re.match(r"^(\d{1,2}):(\d{2})$", raw)
        if not m:
            return None
        h, mm = int(m.group(1)), int(m.group(2))
        if h < 0 or h > 23 or mm < 0 or mm > 59:
            return None
        return h, mm

    @staticmethod
    def _num_or(value, default: float = 0.0) -> float:
        try:
            return float(value)
        except Exception:
            return default

    @classmethod
    def _point_move(cls, side: str, entry: float, exit_: float) -> float:
        if str(side or "").upper() == "SELL":
            return entry - exit_
        return exit_ - entry

    @classmethod
    def _trade_pnl(cls, side: str, entry: float, exit_: float, qty: int) -> tuple[float, float]:
        move = cls._point_move(side, entry, exit_)
        return move, move * float(qty or 0)

    @classmethod
    def _walk_for_numeric_key(cls, payload, keys: set[str]) -> float | None:
        if isinstance(payload, dict):
            for k, v in payload.items():
                if str(k).lower() in keys:
                    try:
                        return float(v)
                    except Exception:
                        pass
            for v in payload.values():
                got = cls._walk_for_numeric_key(v, keys)
                if got is not None:
                    return got
        elif isinstance(payload, list):
            for item in payload:
                got = cls._walk_for_numeric_key(item, keys)
                if got is not None:
                    return got
        return None

    @staticmethod
    def _order_payload(resp) -> dict:
        if not isinstance(resp, dict):
            return {}
        inner = resp.get("payload")
        return inner if isinstance(inner, dict) else resp

    @classmethod
    def _order_filled_qty(cls, resp) -> int:
        """Quantity the broker reports as executed; never the requested quantity."""
        qty = cls._walk_for_numeric_key(
            resp,
            {"filled_quantity", "filled_qty", "traded_quantity", "traded_qty",
             "executed_quantity", "executed_qty"},
        )
        return max(0, int(qty or 0))

    def _read_order_payload(self, segment: str, groww_order_id: str, *, detail_first: bool = False) -> dict:
        names = ("get_order_detail", "get_order_status") if detail_first else ("get_order_status", "get_order_detail")
        error = None
        for name in names:
            fn = getattr(self.client, name, None)
            if not callable(fn):
                continue
            try:
                resp = fn(segment=segment, groww_order_id=groww_order_id)
            except Exception as e:
                error = error or e
                continue
            if isinstance(resp, dict) and resp:
                return resp
        if error is not None:
            raise error
        return {}

    def _with_partial_fill(self, segment: str, groww_order_id: str, resp: dict) -> dict:
        """Check order details for a partial fill when a cancelled status omits quantities."""
        if not self._order_status_bad_terminal(resp):
            return resp
        body = self._order_payload(resp)
        if any(k in body for k in ("filled_quantity", "filled_qty", "traded_quantity", "executed_quantity")):
            return resp
        detail_fn = getattr(self.client, "get_order_detail", None)
        if not callable(detail_fn):
            return resp
        try:
            detail = detail_fn(segment=segment, groww_order_id=groww_order_id)
        except Exception as e:
            logger.debug(f"Order detail fetch failed for {groww_order_id}: {e}")
            return resp
        if isinstance(detail, dict) and self._order_status_bad_terminal(detail) and self._order_filled_qty(detail) > 0:
            return detail
        return resp

    def _fetch_order_fill(self, *, segment: str, groww_order_id: str, fallback_price: float, fallback_qty: int) -> dict:
        info = {
            "avg_price": float(fallback_price or 0),
            "filled_qty": int(fallback_qty or 0),
            "source": "fallback",
        }
        if not self.client or not groww_order_id:
            return info
        avg_keys = {
            "average_price",
            "avg_price",
            "avgprice",
            "averageprice",
            "traded_price",
            "trade_price",
            "executed_price",
            "fill_price",
        }

        def avg_of(resp) -> float:
            value = self._walk_for_numeric_key(resp, {"average_fill_price", "avg_fill_price"})
            if not value or value <= 0:
                value = self._walk_for_numeric_key(resp, avg_keys)
            return float(value) if value and value > 0 else 0.0

        try:
            st = self._read_order_payload(segment, groww_order_id)
            avg = avg_of(st)
            # Groww's status endpoint omits the price; the detail endpoint has average_fill_price.
            detail_fn = getattr(self.client, "get_order_detail", None)
            if avg <= 0 and st and callable(detail_fn):
                def read_detail():
                    nonlocal st, avg
                    try:
                        detail = detail_fn(segment=segment, groww_order_id=groww_order_id)
                    except Exception as e:
                        logger.debug(f"Order detail fetch failed for {groww_order_id}: {e}")
                        return True
                    if not isinstance(detail, dict) or not detail:
                        return True
                    st = detail
                    avg = avg_of(detail)
                    return avg > 0 or self._order_status_bad_terminal(detail)

                if fallback_price > 0 and self._walk_order_status(st) is None and self._has_order_status(st):
                    # A market order just placed may not have executed yet.
                    wait_for_broker(read_detail, (0.4, 0.6, 1.0))
                else:
                    read_detail()
            qty = self._order_filled_qty(st)
            if qty <= 0 or (
                fallback_qty > 0 and qty < fallback_qty
                and self._has_order_status(st) and self._walk_order_status(st) is None
            ):
                # While the order is still executing, keep its full quantity.
                qty = self._walk_for_numeric_key(st, {"quantity", "qty"})
            if avg > 0:
                info["avg_price"] = avg
                info["price_confirmed"] = True
            if qty is not None and qty > 0:
                info["filled_qty"] = int(qty)
            info["source"] = "order_status"
        except Exception as e:
            logger.debug(f"Fill fetch failed for {groww_order_id}: {e}")
        return info

    @classmethod
    def _has_order_status(cls, resp) -> bool:
        body = cls._order_payload(resp)
        return bool(body.get("order_status") or body.get("status"))

    @classmethod
    def _infer_exit_fill_from_history_payload(cls, *, symbol: str, entry_side: str, payload) -> dict | None:
        """
        Best-effort extraction of executed exit fills from broker order/trade history payloads.
        Works on heterogeneous schemas by walking every dict node.
        """
        want_side = "SELL" if str(entry_side or "BUY").upper() == "BUY" else "BUY"
        symbol_u = str(symbol or "").upper().strip()
        avg_keys = {
            "average_price",
            "avg_price",
            "avgprice",
            "traded_price",
            "trade_price",
            "executed_price",
            "fill_price",
            "price",
        }
        qty_keys = {
            "filled_quantity",
            "filled_qty",
            "traded_quantity",
            "traded_qty",
            "executed_quantity",
            "executed_qty",
            "quantity",
            "qty",
        }
        side_keys = {"transaction_type", "transactiontype", "side", "order_side", "action", "type"}
        sym_keys = {"trading_symbol", "tradingsymbol", "symbol", "exchange_trading_symbol", "instrument"}
        status_keys = {"status", "order_status", "oms_order_status", "state", "order_state"}

        fills: list[dict] = []
        for node in cls._iter_dict_nodes(payload):
            if not isinstance(node, dict):
                continue
            node_sym = ""
            for k in sym_keys:
                v = node.get(k)
                if v:
                    node_sym = str(v).upper().strip()
                    break
            if not node_sym:
                continue
            node_clean = broker_symbol(node_sym).upper().strip()
            if node_clean != symbol_u and not node_clean.endswith(symbol_u) and symbol_u not in node_clean:
                continue

            node_side = ""
            for k in side_keys:
                v = node.get(k)
                if v:
                    node_side = str(v).upper().strip()
                    break
            if node_side and want_side not in node_side:
                continue

            # Prefer explicitly executed/filled rows when status exists.
            good_status = False
            for k in status_keys:
                v = node.get(k)
                if not v:
                    continue
                s = str(v).upper()
                if any(x in s for x in ("FILLED", "COMPLETE", "COMPLETED", "EXECUTED", "DONE", "TRADED")):
                    good_status = True
                    break
            if not good_status and status_keys.intersection(set(node.keys())):
                continue

            avg = cls._walk_for_numeric_key(node, {"average_fill_price"}) or 0.0
            if avg <= 0:
                avg = cls._walk_for_numeric_key(node, avg_keys) or 0.0
            qty = cls._order_filled_qty(node) or cls._walk_for_numeric_key(node, qty_keys) or 0.0
            if avg <= 0 or qty <= 0:
                continue
            fills.append(
                {
                    "exit_price": float(avg),
                    "exit_qty": int(abs(qty)),
                    "order_id": cls._extract_order_id_from_node(node),
                }
            )

        if not fills:
            return None
        total_qty = sum(int(f.get("exit_qty") or 0) for f in fills)
        if total_qty <= 0:
            return None
        weighted = sum(float(f.get("exit_price") or 0.0) * int(f.get("exit_qty") or 0) for f in fills) / float(total_qty)
        order_ids = [str(f.get("order_id") or "") for f in fills if str(f.get("order_id") or "")]
        return {
            "exit_price": float(weighted),
            "exit_qty": int(total_qty),
            "source": "broker_history",
            "order_id": (order_ids[0] if order_ids else ""),
        }

    def _infer_exit_fill_from_order_history(self, *, symbol: str, active_rec: dict | None) -> dict | None:
        """
        Try broker order/trade history endpoints for already-closed symbols where
        positions and OCO payloads may no longer carry fill details.
        """
        if self.client is None:
            return None
        rec = self._normalize_active_trade_record(active_rec or {})
        side = str(rec.get("entry_side") or "BUY").upper()
        method_candidates = (
            "get_order_history",
            "get_orders",
            "get_all_orders",
            "get_trade_history",
            "get_trades",
            "get_tradebook",
            "get_orders_for_user",
        )
        for name in method_candidates:
            fn = getattr(self.client, name, None)
            if not callable(fn):
                continue
            for kwargs in ({"segment": "FNO"}, {}):
                try:
                    payload = fn(**kwargs) if kwargs else fn()
                except TypeError:
                    continue
                except Exception as e:
                    logger.debug(f"[RECONCILE] {name} failed for {symbol}: {e}")
                    continue
                inferred = self._infer_exit_fill_from_history_payload(symbol=symbol, entry_side=side, payload=payload)
                if inferred:
                    return inferred
        return None

    def _infer_exit_fill_from_oco_child_orders(self, *, symbol: str, active_rec: dict | None) -> dict | None:
        """Direct status lookup on saved OCO stop/target child order ids."""
        if self.client is None:
            return None
        rec = self._normalize_active_trade_record(active_rec or {})
        segment = str(rec.get("segment") or "FNO")
        ids: list[str] = []
        for leg in rec.get("oco_legs") or []:
            if not isinstance(leg, dict):
                continue
            for key in ("stop_order_id", "target_order_id", "smart_order_id"):
                oid = str(leg.get(key) or "").strip()
                if oid and oid not in ids:
                    ids.append(oid)
        for oid in ids:
            fill = self._fetch_order_fill(
                segment=segment,
                groww_order_id=oid,
                fallback_price=0.0,
                fallback_qty=0,
            )
            if float(fill.get("avg_price") or 0) > 0 and int(fill.get("filled_qty") or 0) > 0:
                logger.info(
                    f"[RECONCILE] Resolved exit fill via child order_status "
                    f"for {symbol} order={oid} avg={fill['avg_price']} qty={fill['filled_qty']}"
                )
                return {
                    "exit_price": float(fill["avg_price"]),
                    "exit_qty": int(fill["filled_qty"]),
                    "order_id": oid,
                    "source": "oco_child_order_status",
                }
        return None

    def _reconcile_exit_fill_from_positions(self, *, symbol: str, active_rec: dict | None) -> dict | None:
        """
        Best-effort exit fill inference for reconcile-close scenarios where no explicit
        EXIT_ALL order id exists.
        Priority:
          0) get_order_status on stored exit_order_id (direct broker lookup — backfill path)
          1) OCO leg smart-order payloads saved in active_trades (best source)
          2) Order history bulk scan (broker-dependent)
          3) Broker FNO positions averages/quantities (fallback)
        """
        if self.client is None:
            return None
        # Step 0: if a known exit order id is available (populated by _leg_exit_active_record
        # from leg_exits.data during the backfill path), use get_order_status directly.
        # This mirrors what EXIT_ALL does via _fetch_order_fill and is the most reliable path
        # when OCO payloads and position day-quantities are unavailable post-close.
        exit_order_id = str((active_rec or {}).get("exit_order_id") or "")
        segment = str((active_rec or {}).get("segment") or "FNO")
        if exit_order_id:
            fill = self._fetch_order_fill(
                segment=segment,
                groww_order_id=exit_order_id,
                fallback_price=0.0,
                fallback_qty=0,
            )
            if float(fill.get("avg_price") or 0) > 0 and int(fill.get("filled_qty") or 0) > 0:
                logger.info(
                    f"[RECONCILE] Resolved pending exit fill via order_status "
                    f"for {symbol} order={exit_order_id} "
                    f"avg={fill['avg_price']} qty={fill['filled_qty']}"
                )
                return {
                    "exit_price": float(fill["avg_price"]),
                    "exit_qty": int(fill["filled_qty"]),
                    "order_id": exit_order_id,
                    "source": "order_status_backfill",
                }
        rec = self._normalize_active_trade_record(active_rec or {})
        oco_fill = self._infer_exit_fill_from_oco_legs(symbol=symbol, active_rec=rec)
        if oco_fill:
            return oco_fill
        child_fill = self._infer_exit_fill_from_oco_child_orders(symbol=symbol, active_rec=rec)
        if child_fill:
            return child_fill
        history_fill = self._infer_exit_fill_from_order_history(symbol=broker_symbol(symbol), active_rec=rec)
        if history_fill:
            return history_fill
        side = str(rec.get("entry_side") or "BUY").upper()
        try:
            fno_positions = self.client.get_positions_for_user(segment="FNO")
            positions = fno_positions.get("positions", []) if isinstance(fno_positions, dict) else []
        except Exception as e:
            logger.debug(f"[RECONCILE] Could not fetch positions for exit-fill inference {symbol}: {e}")
            return None

        rows = [p for p in positions if str(p.get("trading_symbol") or "") == broker_symbol(symbol)]
        if not rows:
            return None

        qty_candidates = (
            {"sell_quantity", "sell_qty", "day_sell_qty", "day_sell_quantity", "sold_qty", "sellfilledqty"}
            if side == "BUY"
            else {"buy_quantity", "buy_qty", "day_buy_qty", "day_buy_quantity", "bought_qty", "buyfilledqty"}
        )
        avg_candidates = (
            {
                "sell_average_price",
                "sell_avg_price",
                "sell_avg",
                "average_sell_price",
                "day_sell_avg_price",
                "day_sell_average_price",
                "sell_price_avg",
            }
            if side == "BUY"
            else {
                "buy_average_price",
                "buy_avg_price",
                "buy_avg",
                "average_buy_price",
                "day_buy_avg_price",
                "day_buy_average_price",
                "buy_price_avg",
            }
        )

        best: dict | None = None
        for row in rows:
            ex_qty = self._walk_for_numeric_key(row, qty_candidates) or 0.0
            ex_avg = self._walk_for_numeric_key(row, avg_candidates) or 0.0
            if ex_qty > 0 and ex_avg > 0:
                cand = {
                    "exit_price": float(ex_avg),
                    "exit_qty": int(abs(ex_qty)),
                    "source": "broker_positions",
                    "order_id": "",
                }
                if best is None or int(cand["exit_qty"]) > int(best.get("exit_qty") or 0):
                    best = cand
        if best:
            return best

        # Last resort: if broker does not expose exit average but does expose
        # realized P&L on the position row, infer exit price from entry+PnL.
        realized_keys = set(self._BROKER_REALIZED_PNL_KEYS)
        entry_price = float(self._num_or(rec.get("entry_avg_price"), 0.0))
        if entry_price <= 0:
            return None
        qty_fallback = int(abs(self._num_or(rec.get("entry_qty"), 0)))
        for row in rows:
            ex_qty = int(abs(self._walk_for_numeric_key(row, qty_candidates) or 0))
            if ex_qty <= 0:
                ex_qty = qty_fallback
            if ex_qty <= 0:
                continue
            realized = self._walk_for_numeric_key(row, realized_keys)
            if realized is None:
                continue
            pnl = float(realized)
            if abs(pnl) < 1e-9:
                # For true 0-PnL we cannot infer a directional exit from pnl alone.
                continue
            if side == "SELL":
                inferred_exit = float(entry_price) - (pnl / float(ex_qty))
            else:
                inferred_exit = float(entry_price) + (pnl / float(ex_qty))
            if inferred_exit <= 0:
                continue
            return {
                "exit_price": float(inferred_exit),
                "exit_qty": int(ex_qty),
                "pnl_inr": float(pnl),
                "source": "broker_positions_realized",
                "order_id": "",
            }
        return best

    def _record_leg_exit(
        self,
        *,
        symbol: str,
        active_rec: dict,
        target_index: int,
        exit_price: float,
        qty: int,
        close_reason: str,
        exit_pending: bool = False,
        exit_fill_source: str = "",
        data: dict | None = None,
    ) -> None:
        """
        Persist a single OCO leg exit to the ``leg_exits`` table.  This is the
        unified hook for both intermediate target hits (called from the stage
        progression hook) and final/SL exits (called from
        ``_record_completed_trade``).

        Wrapped in try/except: trading flow MUST never be interrupted by a
        persistence hiccup.  The DB-side ``UNIQUE(parent_trade_id, account_id,
        target_index)`` plus ``INSERT OR IGNORE`` make repeated writes safe.
        """
        symbol = broker_symbol(symbol)
        try:
            rec = self._normalize_active_trade_record(active_rec or {})
            parent_trade_id = str(rec.get("parent_trade_id") or "").strip()
            if not parent_trade_id:
                # Defensive: legacy active records from before parent_trade_id
                # was introduced will lack the field.  Stamp a deterministic
                # fallback so the row still groups under a stable key.
                parent_trade_id = f"legacy-{symbol}-{int(time.time())}"
                logger.warning(
                    f"[LEG_EXIT] {symbol}: missing parent_trade_id on active record; "
                    f"using fallback {parent_trade_id}."
                )

            side = str(rec.get("entry_side") or "BUY").upper()
            entry_price = self._num_or(rec.get("entry_avg_price"), 0.0)
            lot_size = int(self._num_or(rec.get("lot_size"), 0))
            if lot_size <= 0:
                lot_size = max(1, int(qty or 0))

            qty_i = max(0, int(abs(qty or 0)))
            exit_p = float(exit_price or 0.0)
            pending = bool(exit_pending)
            if pending or exit_p <= 0 or qty_i <= 0:
                points_per_lot = 0.0
                pnl_inr = 0.0
            else:
                points_per_lot, pnl_inr = self._trade_pnl(side, entry_price, exit_p, qty_i)

            row = {
                "parent_trade_id": parent_trade_id,
                "symbol": str(symbol),
                "target_index": int(target_index or 0),
                "side": side,
                "entry_price": float(entry_price),
                "exit_price": exit_p,
                "qty": qty_i,
                "lot_size": int(lot_size),
                "pnl_inr": float(pnl_inr),
                "pnl_points": float(points_per_lot),
                "close_reason": str(close_reason or ""),
                "exit_pending": pending,
                "pnl_pending": pending,
                "exit_fill_source": str(exit_fill_source or ("pending" if pending else "")),
                "opened_at_ist": str(rec.get("opened_at_ist") or ""),
                "closed_at_ist": self._now_ist_iso(),
                "data": data or {},
            }
            db.insert_leg_exit(self.account_id, self._today_ist_iso(), row)
            logger.info(
                f"[LEG_EXIT] {symbol} T{int(target_index or 0)}: qty={qty_i} "
                f"exit={exit_p:.2f} pnl_inr={pnl_inr:.2f} reason={close_reason} "
                f"pending={pending} parent={parent_trade_id}"
            )
        except Exception as e:
            logger.warning(
                f"[LEG_EXIT] Failed to record leg exit for {symbol} "
                f"T{int(target_index or 0)} ({close_reason}): {e}"
            )

    def _record_completed_trade(
        self,
        *,
        symbol: str,
        active_rec: dict | None,
        close_reason: str,
        exit_price: float,
        exit_qty: int,
        close_order_id: str = "",
        exit_pending: bool = False,
        exit_fill_source: str = "",
    ):
        """
        Record the FINAL exit for a position via the unified ``leg_exits``
        table.  Intermediate target hits are recorded by
        ``_sync_multi_target_progress_for_symbol``.

        PnL bug fix: this method now uses ``exit_qty`` (the actual quantity
        that just left the book) instead of ``entry_qty``.  Earlier T1/T2
        legs that exited at different prices are already accounted for as
        their own rows in ``leg_exits`` via the stage-progression hook.
        """
        symbol = broker_symbol(symbol)
        rec = self._normalize_active_trade_record(active_rec or {})
        side = str(rec.get("entry_side") or "BUY").upper()
        entry_price = self._num_or(rec.get("entry_avg_price"), 0.0)
        sl_true = self._num_or(rec.get("sl_true"), self._num_or(rec.get("stop_loss"), 0.0))
        entry_qty = int(self._num_or(rec.get("entry_qty"), 0))
        exit_qty_i = int(abs(exit_qty or 0))
        if exit_qty_i <= 0:
            # Defensive: callers can pass 0 in some "already-flat" paths.
            exit_qty_i = entry_qty
        lot_size = int(self._num_or(rec.get("lot_size"), 0))
        if lot_size <= 0:
            lot_size = max(1, exit_qty_i or entry_qty or 1)
        closed_ids = []
        for raw_id in list(rec.get("entry_order_ids") or []):
            sid = str(raw_id or "").strip()
            if sid and sid not in closed_ids:
                closed_ids.append(sid)
        prior_entry_id = str(rec.get("entry_order_id") or "").strip()
        if prior_entry_id and prior_entry_id not in closed_ids:
            closed_ids.append(prior_entry_id)
        if closed_ids:
            self._closed_entry_order_ids.update(closed_ids)
        group_id = str(rec.get("spread_group_id") or "")
        is_spread_leg = bool(group_id)

        # Normalize signal targets for the snapshot.
        signal_targets = rec.get("signal_targets") if isinstance(rec.get("signal_targets"), list) else []
        if not signal_targets:
            t_single = self._num_or(rec.get("target"), 0.0)
            if t_single > 0:
                signal_targets = [float(t_single)]
        norm_targets: list[float] = []
        for t in signal_targets[:4]:
            try:
                tv = float(t)
            except Exception:
                continue
            if tv > 0:
                norm_targets.append(tv)
        signal_targets = norm_targets

        # Snapshot OCO legs as of close, and determine target_index for this
        # exit:
        #   - If exactly one leg is still un-FILLED and its qty roughly
        #     matches exit_qty (and the reason looks target-related), use
        #     that leg's target_index — this catches a final T-hit that
        #     reconcile observed before stage-progression did.
        #   - Otherwise (SL hit, EXIT_ALL, manual flatten, multi-leg flush),
        #     use target_index=0.
        legs_raw = self._sorted_oco_legs(rec)
        oco_legs_snapshot: list[dict] = []
        for leg in legs_raw:
            oco_legs_snapshot.append(
                {
                    "target_index": int(self._num_or(leg.get("target_index"), 0)),
                    "qty": int(self._num_or(leg.get("qty"), 0)),
                    "target_signal": float(self._num_or(leg.get("target_signal"), 0.0)),
                    "target_broker": float(self._num_or(leg.get("target_broker"), 0.0)),
                    "status": str(leg.get("status") or "UNKNOWN").upper(),
                    "smart_order_id": str(leg.get("smart_order_id") or ""),
                    "target_order_id": str(leg.get("target_order_id") or ""),
                    "stop_order_id": str(leg.get("stop_order_id") or ""),
                }
            )

        # Per-target RR snapshot (kept for analytics in the data JSON).
        per_target_rr: list[dict] = []
        risk_pts = (
            max(float(entry_price) - float(sl_true), 0.0)
            if side == "BUY"
            else max(float(sl_true) - float(entry_price), 0.0)
        )
        for i, tgt in enumerate(signal_targets):
            tgt_idx = i + 1
            leg_qty = 0
            for leg in oco_legs_snapshot:
                if int(self._num_or(leg.get("target_index"), 0)) == tgt_idx:
                    leg_qty += int(self._num_or(leg.get("qty"), 0))
            reward_pts = (
                max(float(tgt) - float(entry_price), 0.0)
                if side == "BUY"
                else max(float(entry_price) - float(tgt), 0.0)
            )
            rr = (reward_pts / risk_pts) if risk_pts > 0 else 0.0
            per_target_rr.append(
                {
                    "target_index": tgt_idx,
                    "target_signal": float(tgt),
                    "qty": int(leg_qty),
                    "risk_points": float(risk_pts),
                    "reward_points": float(reward_pts),
                    "risk_inr": float(risk_pts * leg_qty),
                    "reward_inr": float(reward_pts * leg_qty),
                    "rr": float(rr),
                }
            )

        target_index = 0
        reason_upper = str(close_reason or "").upper()
        target_like = ("TARGET" in reason_upper) or ("OCO_FILL" in reason_upper)
        unfilled = [
            l for l in oco_legs_snapshot
            if str(l.get("status") or "").upper() not in ("FILLED", "CANCELLED", "STALE")
        ]
        if target_like and len(unfilled) == 1:
            cand_qty = int(unfilled[0].get("qty") or 0)
            if cand_qty > 0 and abs(cand_qty - exit_qty_i) <= max(1, lot_size):
                target_index = int(unfilled[0].get("target_index") or 0)

        # Rich audit JSON — preserves everything the old completed_trades row
        # carried, plus the fields _backfill_pending_leg_exits needs to
        # reconstruct an active-like record for broker-fill inference.
        data = {
            "trade_id": str(uuid.uuid4())[:12],
            "group_id": group_id,
            "is_spread_leg": is_spread_leg,
            "side": side,
            "quantity": int(entry_qty or exit_qty_i),
            "exit_qty": int(exit_qty_i),
            "lot_size": int(lot_size),
            "lots": float(max(1.0, float(exit_qty_i or entry_qty or 1) / float(lot_size))),
            "entry_avg_price": float(entry_price),
            "smart_order_id": str(rec.get("smart_order_id") or ""),
            "entry_order_id": str(rec.get("entry_order_id") or ""),
            "exit_order_id": str(close_order_id or ""),
            "signal_targets": [float(t) for t in signal_targets],
            "oco_legs": oco_legs_snapshot,
            "sl_progress_stage": str(rec.get("sl_progress_stage") or "NONE"),
            "initial_sl": float(self._num_or(rec.get("stop_loss"), 0.0)),
            "sl_true_at_close": float(sl_true),
            "target_at_close": float(self._num_or(rec.get("target"), 0.0)),
            "per_target_rr": per_target_rr,
            "reconcile_attempts": 0,
            "last_reconcile_try_ist": "",
        }

        self._record_leg_exit(
            symbol=symbol,
            active_rec=rec,
            target_index=target_index,
            exit_price=float(exit_price or 0),
            qty=exit_qty_i,
            close_reason=str(close_reason),
            exit_pending=bool(exit_pending),
            exit_fill_source=str(exit_fill_source or ""),
            data=data,
        )

    @staticmethod
    def _leg_exit_active_record(row: dict) -> dict:
        """Rebuild a minimal active-like record from a stored leg_exits row
        so reconcile fill inference can be reused on pending exits."""
        data = row.get("data") if isinstance(row.get("data"), dict) else {}
        return {
            "entry_side": str(row.get("side") or data.get("side") or "BUY").upper(),
            "entry_avg_price": float(
                row.get("entry_price") or data.get("entry_avg_price") or 0.0
            ),
            "entry_qty": int(data.get("quantity") or row.get("qty") or 0),
            "lot_size": int(row.get("lot_size") or data.get("lot_size") or 0),
            "smart_order_id": str(data.get("smart_order_id") or ""),
            "oco_legs": list(data.get("oco_legs") or []),
            "signal_targets": list(data.get("signal_targets") or []),
            "target": float(data.get("target_at_close") or 0.0),
            "parent_trade_id": str(row.get("parent_trade_id") or ""),
            "opened_at_ist": str(row.get("opened_at_ist") or ""),
            "exit_order_id": str(data.get("exit_order_id") or ""),
            "segment": str(data.get("segment") or row.get("segment") or "FNO"),
        }

    @staticmethod
    def _pending_leg_exit_abandon_reason(
        row: dict,
        data_blob: dict | None = None,
        *,
        now_ist: datetime.date | None = None,
        max_attempts: int | None = None,
        max_age_days: int | None = None,
    ) -> str:
        """
        Return a reason string if this pending leg_exit should stop polling.
        Empty string means keep trying.
        """
        blob = data_blob if isinstance(data_blob, dict) else (
            dict(row.get("data") or {}) if isinstance(row.get("data"), dict) else {}
        )
        try:
            attempts = int(float(blob.get("reconcile_attempts") or 0))
        except (TypeError, ValueError):
            attempts = 0
        cap_attempts = int(
            max_attempts if max_attempts is not None else Config.LEG_EXIT_BACKFILL_MAX_ATTEMPTS
        )
        if attempts >= cap_attempts:
            return f"max_attempts={attempts}"

        cap_age = int(
            max_age_days if max_age_days is not None else Config.LEG_EXIT_BACKFILL_MAX_AGE_DAYS
        )
        today = now_ist or datetime.datetime.now(pytz.timezone("Asia/Kolkata")).date()
        trade_date_raw = str(row.get("trade_date") or "").strip()
        trade_date = None
        if trade_date_raw:
            try:
                trade_date = datetime.date.fromisoformat(trade_date_raw[:10])
            except ValueError:
                trade_date = None
        if trade_date is not None and (today - trade_date).days >= cap_age:
            return f"max_age_days={(today - trade_date).days}"
        return ""

    def _backfill_pending_leg_exits(self) -> int:
        """
        Auto-backfill pending ``leg_exits`` rows with real broker exit fills.
        Called from the reconcile loop so no admin command is required.

        Unlike the previous date-scoped backfill, this scans **all dates**:
        a pending exit raised on Friday can be resolved on Monday once the
        broker fill is observed.
        """
        if self.client is None:
            return 0
        try:
            pending_rows = db.get_pending_leg_exits(self.account_id)
        except Exception as e:
            logger.warning(f"[RECONCILE] Could not load pending leg exits: {e}")
            return 0
        if not pending_rows:
            return 0

        # Snapshot broker position metrics once per backfill run. This avoids
        # repeated API calls and provides a direct realized-PnL fallback when
        # fill/avg fields are absent in per-symbol inference paths.
        broker_metrics_by_symbol: dict[str, dict] = {}
        try:
            for pos in self._list_fno_positions():
                m = self._broker_metrics_from_position(pos)
                sym = str(m.get("symbol") or "").upper().strip()
                if sym:
                    broker_metrics_by_symbol[sym] = m
        except Exception as e:
            logger.debug(f"[RECONCILE] Could not prefetch broker metrics for backfill: {e}")

        updated_count = 0
        for row in pending_rows:
            if not isinstance(row, dict):
                continue
            symbol = str(row.get("symbol") or "")
            if not symbol:
                continue
            leg_id = int(row.get("id") or 0)
            if leg_id <= 0:
                continue

            rec = self._leg_exit_active_record(row)
            inferred = (
                self._reconcile_exit_fill_from_positions(symbol=symbol, active_rec=rec) or {}
            )
            exit_price = float(self._num_or(inferred.get("exit_price"), 0.0))
            exit_qty = int(abs(self._num_or(inferred.get("exit_qty"), 0)))

            data_blob = dict(row.get("data") or {}) if isinstance(row.get("data"), dict) else {}
            data_blob["reconcile_attempts"] = (
                int(self._num_or(data_blob.get("reconcile_attempts"), 0)) + 1
            )
            data_blob["last_reconcile_try_ist"] = self._now_ist_iso()

            # Direct fallback: if no exit fill was inferred but broker provides
            # realized PnL for this symbol, infer exit price from entry+PnL.
            if exit_price <= 0 or exit_qty <= 0:
                m = broker_metrics_by_symbol.get(broker_symbol(symbol).upper())
                realized = None if not isinstance(m, dict) else m.get("realized_pnl")
                side = str(row.get("side") or rec.get("entry_side") or "BUY").upper()
                entry_price = float(self._num_or(row.get("entry_price"), self._num_or(rec.get("entry_avg_price"), 0.0)))
                qty_from_row = int(abs(self._num_or(row.get("qty"), 0)))
                qty_from_rec = int(abs(self._num_or(rec.get("entry_qty"), 0)))
                inferred_qty = qty_from_row if qty_from_row > 0 else qty_from_rec
                if realized is not None and inferred_qty > 0 and entry_price > 0:
                    pnl_realized = float(realized)
                    inferred_exit = (
                        float(entry_price) - (pnl_realized / float(inferred_qty))
                        if side == "SELL"
                        else float(entry_price) + (pnl_realized / float(inferred_qty))
                    )
                    if inferred_exit > 0:
                        inferred = {
                            "exit_price": float(inferred_exit),
                            "exit_qty": int(inferred_qty),
                            "pnl_inr": float(pnl_realized),
                            "source": "broker_positions_realized_metrics",
                            "order_id": "",
                        }
                        exit_price = float(inferred["exit_price"])
                        exit_qty = int(inferred["exit_qty"])

            if exit_price <= 0 or exit_qty <= 0:
                abandon_reason = self._pending_leg_exit_abandon_reason(row, data_blob)
                if abandon_reason:
                    logger.warning(
                        f"[RECONCILE] Abandoning pending exit fill for {symbol} "
                        f"(leg_id={leg_id}, {abandon_reason})."
                    )
                    data_blob["abandoned_reason"] = abandon_reason
                    data_blob["abandoned_at_ist"] = self._now_ist_iso()
                    try:
                        db.update_leg_exit_fill(
                            leg_id,
                            {
                                "exit_price": float(row.get("exit_price") or 0.0),
                                "qty": int(row.get("qty") or 0),
                                "pnl_inr": float(row.get("pnl_inr") or 0.0),
                                "pnl_points": float(row.get("pnl_points") or 0.0),
                                "exit_pending": False,
                                "pnl_pending": False,
                                "exit_fill_source": "abandoned_no_fill",
                                "close_reason": "abandoned_no_fill",
                                "closed_at_ist": self._now_ist_iso(),
                                "data": data_blob,
                            },
                            account_id=self.account_id,
                        )
                    except Exception as e:
                        logger.warning(
                            f"[RECONCILE] Failed to abandon pending exit for {symbol} "
                            f"leg_id={leg_id}: {e}"
                        )
                    continue
                # Still no fill — bump attempt counter and try again next tick.
                try:
                    db.update_leg_exit_fill(
                        leg_id,
                        {
                            "exit_price": 0.0,
                            "qty": int(row.get("qty") or 0),
                            "pnl_inr": 0.0,
                            "pnl_points": 0.0,
                            "exit_pending": True,
                            "pnl_pending": True,
                            "exit_fill_source": str(row.get("exit_fill_source") or "pending"),
                            "close_reason": "",
                            "closed_at_ist": "",
                            "data": data_blob,
                        },
                        account_id=self.account_id,
                    )
                except Exception as e:
                    logger.warning(
                        f"[RECONCILE] Failed to bump reconcile_attempts for {symbol} "
                        f"leg_id={leg_id}: {e}"
                    )
                logger.info(
                    f"[RECONCILE] Pending exit fill still unavailable for {symbol} "
                    f"(leg_id={leg_id}, attempt={int(data_blob['reconcile_attempts'])})."
                )
                continue

            side = str(row.get("side") or rec.get("entry_side") or "BUY").upper()
            entry_price = float(self._num_or(row.get("entry_price"), 0.0))
            inferred_pnl = inferred.get("pnl_inr")
            if inferred_pnl is None:
                points_per_lot, pnl_inr = self._trade_pnl(side, entry_price, exit_price, exit_qty)
            else:
                pnl_inr = float(inferred_pnl)
                points_per_lot = float(pnl_inr) / float(exit_qty or 1)

            data_blob["exit_order_id"] = str(
                inferred.get("order_id") or data_blob.get("exit_order_id") or ""
            )

            try:
                db.update_leg_exit_fill(
                    leg_id,
                    {
                        "exit_price": float(exit_price),
                        "qty": int(exit_qty),
                        "pnl_inr": float(pnl_inr),
                        "pnl_points": float(points_per_lot),
                        "exit_pending": False,
                        "pnl_pending": False,
                        "exit_fill_source": str(
                            inferred.get("source") or row.get("exit_fill_source") or "backfilled"
                        ),
                        "close_reason": str(row.get("close_reason") or ""),
                        "closed_at_ist": self._now_ist_iso(),
                        "data": data_blob,
                    },
                    account_id=self.account_id,
                )
                updated_count += 1
                logger.info(
                    f"[RECONCILE] Backfilled exit for {symbol} leg_id={leg_id}: "
                    f"price={exit_price}, qty={exit_qty}, "
                    f"source={inferred.get('source') or 'unknown'}, pnl_inr={pnl_inr:.2f}."
                )
            except Exception as e:
                logger.warning(
                    f"[RECONCILE] Failed to backfill leg_id={leg_id} for {symbol}: {e}"
                )

        return updated_count

    # ------------------------------------------------------------------
    # Profit reporting (unified day/week/month + per-signal view)
    # ------------------------------------------------------------------

    @staticmethod
    def _fmt_inr(v: float) -> str:
        """Format INR with explicit sign so +/- is unambiguous in alerts."""
        sign = "+" if float(v or 0.0) >= 0 else "-"
        return f"INR {sign}{abs(float(v or 0.0)):.2f}"

    @staticmethod
    def _target_label(target_index: int, close_reason: str = "") -> str:
        t = int(target_index or 0)
        if t > 0:
            return f"T{t}"
        reason = str(close_reason or "").upper()
        if "SL" in reason or reason.startswith("STOP"):
            return "SL"
        if "EXIT_ALL" in reason or "MANUAL" in reason:
            return "Manual"
        if "RECONCILE" in reason:
            return "Reconcile"
        return "Exit"

    def _profit_period_bounds(self, period: str) -> tuple[str, str, str]:
        """Return (start_iso, end_iso, label) for a named period in IST."""
        today = self._now_ist().date()
        p = str(period or "day").lower().strip()
        if p == "week":
            start = today - datetime.timedelta(days=6)
            return start.isoformat(), today.isoformat(), f"({start.isoformat()} → {today.isoformat()})"
        if p == "month":
            start = today.replace(day=1)
            return start.isoformat(), today.isoformat(), f"({start.isoformat()} → {today.isoformat()})"
        # day (default)
        return today.isoformat(), today.isoformat(), f"({today.isoformat()} IST)"

    def _format_leg_line(self, row: dict, *, include_date: bool = False) -> str:
        date_part = f" ({row.get('trade_date')})" if include_date else ""
        label = self._target_label(int(row.get("target_index") or 0), str(row.get("close_reason") or ""))
        return (
            f"  {label}{date_part}: {self._fmt_inr(row.get('pnl_inr') or 0.0)} "
            f"({int(row.get('qty') or 0)} qty @ "
            f"{float(row.get('entry_price') or 0):.2f} → "
            f"{float(row.get('exit_price') or 0):.2f})"
        )

    def _build_profit_summary_text(
        self,
        period: str = "day",
        *,
        symbol_filter: str | None = None,
        compact: bool = False,
        include_header: bool = True,
    ) -> str:
        """
        Unified profit summary covering:
          - period == "day" | "week" | "month": grouped by symbol, with
            per-leg breakdown.  "day" appends pending-exit and session-metrics
            sections so it remains a drop-in replacement for the old EOD
            summary.
          - symbol_filter set: per-signal (parent_trade_id) view across all
            dates for that symbol.
        """
        if symbol_filter:
            return self._build_signal_summary_text(
                symbol_filter, compact=compact, include_header=include_header
            )

        start, end, label = self._profit_period_bounds(period)
        try:
            rows = db.get_leg_exits_for_range(self.account_id, start, end)
        except Exception as e:
            logger.warning(f"[PROFIT] Failed to load leg_exits for {start}..{end}: {e}")
            rows = []

        settled = [r for r in rows if not bool(r.get("pnl_pending"))]
        pending = [r for r in rows if bool(r.get("pnl_pending"))]

        per_symbol: dict[str, list[dict]] = {}
        for r in settled:
            sym = str(r.get("symbol") or "")
            per_symbol.setdefault(sym, []).append(r)

        body_lines: list[str] = []
        total_inr = 0.0
        signals_seen: set[str] = set()
        if per_symbol:
            for sym in sorted(per_symbol.keys()):
                rs = sorted(per_symbol[sym], key=lambda x: (x.get("trade_date") or "", x.get("id") or 0))
                sym_total = sum(float(r.get("pnl_inr") or 0.0) for r in rs)
                total_inr += sym_total
                for r in rs:
                    pid = str(r.get("parent_trade_id") or "")
                    if pid:
                        signals_seen.add(pid)
                body_lines.append(f"{sym}: {self._fmt_inr(sym_total)}")
                if not compact:
                    include_date = period != "day"
                    for r in rs:
                        body_lines.append(self._format_leg_line(r, include_date=include_date))
                    body_lines.append("")
            if body_lines and body_lines[-1] == "":
                body_lines.pop()
        else:
            body_lines.append("• No realized leg exits in this period.")

        pending_section = ""
        if pending:
            pend_lines = []
            for r in pending:
                date_part = "" if period == "day" else f" ({r.get('trade_date')})"
                pend_lines.append(
                    f"• {str(r.get('symbol') or '?')}{date_part}: exit fill pending"
                )
            pending_section = "\n\nPending exit fill\n" + "\n".join(pend_lines)

        # Open / carry-forward positions are only shown for the day view —
        # the user expects the market-closing summary to enumerate everything
        # still on the books, not only what realized today.
        open_section = ""
        if period == "day":
            try:
                open_positions = self._load_active_trades() or {}
            except Exception as e:
                logger.warning(f"[PROFIT] Failed to load active trades for day summary: {e}")
                open_positions = {}
            if open_positions:
                open_lines: list[str] = []
                for sym in sorted(open_positions.keys()):
                    rec = self._normalize_active_trade_record(open_positions.get(sym))
                    side = str(rec.get("entry_side") or "BUY").upper()
                    qty = int(self._num_or(rec.get("entry_qty"), 0))
                    entry = float(self._num_or(rec.get("entry_avg_price"), 0.0))
                    sl_true = float(self._num_or(rec.get("sl_true"), self._num_or(rec.get("stop_loss"), 0.0)))
                    tgt = float(self._num_or(rec.get("target"), 0.0))
                    stage = str(rec.get("sl_progress_stage") or "NONE").upper()
                    stage_note = f", stage={stage}" if stage and stage != "NONE" else ""
                    if compact:
                        open_lines.append(f"• {sym} qty={qty} @{entry:.2f}")
                    else:
                        open_lines.append(
                            f"• {sym} | {side} | qty={qty} | entry={entry:.2f} | "
                            f"sl={sl_true:.2f} | tgt={tgt:.2f}{stage_note}"
                        )
                open_section = "\n\nOpen positions (carry-forward)\n" + "\n".join(open_lines)

        metrics_section = ""
        if period == "day" and not compact:
            try:
                metrics_snap = metrics.snapshot()
            except Exception:
                metrics_snap = {}
            metrics_lines = []
            for key in (
                "signals_received", "trades_entered", "llm_calls", "llm_cache_hits",
                "llm_retries", "llm_failed", "broker_calls", "broker_retries", "broker_failed",
            ):
                v = metrics_snap.get(key, 0) if isinstance(metrics_snap, dict) else 0
                if v:
                    metrics_lines.append(f"  {key}: {v}")
            if metrics_lines:
                metrics_section = "\n\nBot metrics (session)\n" + "\n".join(metrics_lines)

        body_text = "\n".join(body_lines) if body_lines else "• No realized leg exits in this period."
        title_period = period.capitalize() if period in ("day", "week", "month") else period
        total_line = (
            f"Total: {self._fmt_inr(total_inr)} | "
            f"{len(signals_seen)} signal{'s' if len(signals_seen) != 1 else ''}, "
            f"{len(settled)} leg exit{'s' if len(settled) != 1 else ''}"
        )
        if compact:
            body = f"{total_line}\n{body_text}{pending_section}{open_section}"
            if include_header:
                return f"📊 Trading P&L — {title_period} {label}\n{body}"
            return body
        header = f"📊 Trading P&L — {title_period} {label}\n\n" if include_header else ""
        section = "Per-leg P&L\n" if include_header or not compact else ""
        return (
            f"{header}"
            f"{section}{body_text}{pending_section}{open_section}\n\n"
            f"{total_line}"
            f"{metrics_section}"
        )

    def _build_signal_summary_text(
        self,
        symbol: str,
        *,
        compact: bool = False,
        include_header: bool = True,
    ) -> str:
        """All-time per-signal view for one symbol, grouped by parent_trade_id."""
        sym = str(symbol or "").strip().upper()
        if not sym:
            return "⚠️ PROFIT SIGNAL requires a symbol."
        try:
            rows = db.get_leg_exits_for_symbol(self.account_id, sym)
        except Exception as e:
            logger.warning(f"[PROFIT] Failed to load leg_exits for symbol {sym}: {e}")
            rows = []
        if not rows:
            empty = "• No leg exits recorded for this symbol."
            if include_header:
                return f"📊 Signal P&L — {sym}\n\n{empty}"
            return empty

        groups: dict[str, list[dict]] = {}
        for r in rows:
            pid = str(r.get("parent_trade_id") or "UNKNOWN")
            groups.setdefault(pid, []).append(r)

        lines: list[str] = []
        grand_total = 0.0
        # Sort groups by first opened_at_ist / trade_date for chronological clarity.
        def _group_key(pid: str) -> str:
            legs = groups[pid]
            return min(
                (str(l.get("opened_at_ist") or l.get("trade_date") or "") for l in legs),
                default="",
            )
        for pid in sorted(groups.keys(), key=_group_key):
            legs = sorted(groups[pid], key=lambda x: (x.get("trade_date") or "", x.get("id") or 0))
            opened = next(
                (str(l.get("opened_at_ist") or l.get("trade_date") or "") for l in legs if l.get("opened_at_ist") or l.get("trade_date")),
                "",
            )
            sig_total = 0.0
            sig_pending = False
            sig_lines: list[str] = []
            for leg in legs:
                if bool(leg.get("pnl_pending")):
                    sig_pending = True
                    sig_lines.append(
                        f"  {self._target_label(int(leg.get('target_index') or 0), str(leg.get('close_reason') or ''))} "
                        f"({leg.get('trade_date')}): pending"
                    )
                    continue
                sig_total += float(leg.get("pnl_inr") or 0.0)
                sig_lines.append(self._format_leg_line(leg, include_date=True))
            grand_total += sig_total
            tail = self._fmt_inr(sig_total) + (" (pending legs not included)" if sig_pending else "")
            if compact:
                lines.append(f"{opened or pid}: {tail}")
                continue
            lines.append(f"[{pid}] Opened: {opened or 'unknown'}")
            lines.extend(sig_lines)
            lines.append(f"  Signal total: {tail}")
            lines.append("")
        if lines and lines[-1] == "":
            lines.pop()

        body = "\n".join(lines) + f"\n\nGrand total: {self._fmt_inr(grand_total)}"
        if include_header:
            return f"📊 Signal P&L — {sym}\n\n{body}"
        return body

    _BROKER_REALIZED_PNL_KEYS = frozenset({
        "realized_pnl",
        "realised_pnl",
        "realized_profit",
        "realised_profit",
        "realized_profit_loss",
        "realised_profit_loss",
        "pnl_realized",
        "realised_pnl_amount",
        "realized_pnl_amount",
        "day_pnl",
        "total_pnl",
    })
    _BROKER_UNREALIZED_PNL_KEYS = frozenset({
        "unrealized_pnl",
        "unrealised_pnl",
        "unrealized_profit",
        "unrealised_profit",
        "mtm",
        "mark_to_market",
        "pnl_unrealized",
    })

    def _list_fno_positions(self) -> list[dict]:
        if self.client is None:
            return []
        try:
            fno_positions = self.client.get_positions_for_user(segment="FNO")
            positions = fno_positions.get("positions", []) if isinstance(fno_positions, dict) else []
        except Exception as e:
            logger.warning(f"[PNL_DIFF] Could not fetch FNO positions: {e}")
            return []
        out: list[dict] = []
        for row in positions:
            if isinstance(row, dict) and row.get("trading_symbol"):
                out.append(row)
        return out

    def _broker_metrics_from_position(self, row: dict) -> dict:
        sym = str(row.get("trading_symbol") or "").upper().strip()
        net_qty = int(self._position_quantity(row))
        raw_qty = 0
        try:
            raw_qty = int(float(row.get("quantity") or row.get("qty") or 0))
        except Exception:
            raw_qty = 0
        realized = self._walk_for_numeric_key(row, self._BROKER_REALIZED_PNL_KEYS)
        unrealized = self._walk_for_numeric_key(row, self._BROKER_UNREALIZED_PNL_KEYS)
        ltp = self._walk_for_numeric_key(
            row,
            {"ltp", "last_price", "last_traded_price", "close_price", "mark_price"},
        )
        return {
            "symbol": sym,
            "net_qty": net_qty,
            "raw_quantity": raw_qty,
            "realized_pnl": float(realized) if realized is not None else None,
            "unrealized_pnl": float(unrealized) if unrealized is not None else None,
            "ltp": float(ltp) if ltp is not None else None,
        }

    @staticmethod
    def _book_sync_status(
        *,
        local_open: bool,
        broker_open: bool,
        local_qty: int,
        broker_net_qty: int,
    ) -> str:
        """
        Compare this bot's owned qty to broker qty for our product.

        QTY_MISMATCH only when broker has *fewer* lots than we own (missing fills).
        broker_net > local is leftover (other bots) — reported as OK_WITH_LEFTOVER.
        """
        local_q = abs(int(local_qty or 0))
        broker_q = abs(int(broker_net_qty or 0))
        if local_open and broker_open:
            if broker_q == local_q:
                return "OK"
            if broker_q > local_q:
                return "OK_WITH_LEFTOVER"
            return "QTY_MISMATCH"
        if local_open and not broker_open:
            return "STALE_LOCAL"
        if not local_open and broker_open:
            return "BROKER_ONLY"
        return "FLAT"

    def build_broker_local_diff_text(self, period: str = "day") -> str:
        """
        Admin diagnostic: compare local active_trades + leg_exits vs broker FNO positions.
        Does not mutate local state (read-only aside from broker API reads).
        """
        start, end, label = self._profit_period_bounds(period)
        p = str(period or "day").lower().strip()
        title_period = p.capitalize() if p in ("day", "week", "month") else p

        if self.client is None:
            return (
                f"📊 Broker vs Local — {title_period} {label}\n\n"
                "⚠️ Groww client not initialized — cannot fetch broker positions."
            )

        try:
            local_active = self._load_active_trades() or {}
        except Exception as e:
            logger.warning(f"[PNL_DIFF] Failed to load active trades: {e}")
            local_active = {}

        try:
            leg_rows = db.get_leg_exits_for_range(self.account_id, start, end)
        except Exception as e:
            logger.warning(f"[PNL_DIFF] Failed to load leg_exits for {start}..{end}: {e}")
            leg_rows = []

        local_by_sym: dict[str, dict] = {}
        for r in leg_rows:
            sym = str(r.get("symbol") or "").upper().strip()
            if not sym:
                continue
            bucket = local_by_sym.setdefault(
                sym,
                {"settled_inr": 0.0, "pending": 0, "legs": 0},
            )
            bucket["legs"] += 1
            if bool(r.get("pnl_pending")):
                bucket["pending"] += 1
            else:
                bucket["settled_inr"] += float(r.get("pnl_inr") or 0.0)

        broker_by_sym: dict[str, dict] = {}
        broker_fetch_ok = True
        for row in self._list_fno_positions():
            # PNL DIFF for this bot compares against our product only (default NRML).
            row_product = self._position_product(row)
            if row_product and row_product != self.DEFAULT_PRODUCT:
                continue
            if not row_product and self.DEFAULT_PRODUCT != "NRML":
                continue
            metrics = self._broker_metrics_from_position(row)
            sym = str(metrics.get("symbol") or "")
            if sym:
                broker_by_sym[sym] = metrics

        local_open_qty: dict[str, int] = {}
        for key, raw in local_active.items():
            sym = broker_symbol(key)
            if not sym:
                continue
            rec = self._normalize_active_trade_record(raw)
            local_open_qty[sym] = local_open_qty.get(sym, 0) + self._owned_remaining_qty(rec)

        all_symbols = sorted(
            set(local_open_qty)
            | set(local_by_sym.keys())
            | set(broker_by_sym.keys())
        )

        local_total = sum(float(v.get("settled_inr") or 0.0) for v in local_by_sym.values())
        broker_realized_vals = [
            float(m["realized_pnl"])
            for m in broker_by_sym.values()
            if m.get("realized_pnl") is not None
        ]
        broker_realized_total = sum(broker_realized_vals) if broker_realized_vals else None

        stale_local = 0
        broker_only = 0
        qty_mismatch = 0
        pnl_mismatch = 0
        missing_local = 0
        detail_lines: list[str] = []

        for sym in all_symbols:
            local_open = sym in local_open_qty
            local_qty = local_open_qty.get(sym, 0) if local_open else 0
            loc = local_by_sym.get(sym, {"settled_inr": 0.0, "pending": 0, "legs": 0})
            bm = broker_by_sym.get(sym, {})
            broker_net = int(bm.get("net_qty") or 0)
            broker_open = broker_net != 0
            sync = self._book_sync_status(
                local_open=local_open,
                broker_open=broker_open,
                local_qty=local_qty,
                broker_net_qty=broker_net,
            )
            if sync == "STALE_LOCAL":
                stale_local += 1
            elif sync == "BROKER_ONLY":
                broker_only += 1
            elif sync == "QTY_MISMATCH":
                qty_mismatch += 1

            local_pnl = float(loc.get("settled_inr") or 0.0)
            broker_pnl = bm.get("realized_pnl")
            pnl_note = ""
            if broker_pnl is not None and loc.get("legs", 0) > 0:
                if abs(float(broker_pnl) - local_pnl) > 1.0:
                    pnl_mismatch += 1
                    pnl_note = " ⚠️ PNL_MISMATCH"
            elif broker_pnl is not None and loc.get("legs", 0) == 0 and not local_open:
                missing_local += 1
                pnl_note = " ⚠️ MISSING_LOCAL_JOURNAL"

            if sync in ("OK", "OK_WITH_LEFTOVER", "FLAT") and not pnl_note and loc.get("legs", 0) == 0 and not local_open:
                if broker_open or broker_pnl is None:
                    continue

            book_part = f"book: local={'OPEN' if local_open else 'flat'} broker={'OPEN' if broker_open else 'flat'}"
            if sync not in ("OK", "FLAT"):
                book_part += f" [{sync}]"
            if sync == "QTY_MISMATCH":
                book_part += f" (owned={local_qty} broker_nrml={broker_net})"
            elif sync == "OK_WITH_LEFTOVER":
                book_part += f" (owned={local_qty} broker_nrml={broker_net} leftover={broker_net - local_qty})"
            elif broker_open:
                raw_q = int(bm.get("raw_quantity") or 0)
                if raw_q and raw_q != broker_net:
                    book_part += f" (broker_nrml={broker_net}, raw_qty={raw_q})"

            local_pnl_s = self._fmt_inr(local_pnl) if loc.get("legs", 0) else "—"
            if loc.get("pending", 0):
                local_pnl_s += f" +{loc['pending']} pending"
            if broker_pnl is not None:
                broker_pnl_s = self._fmt_inr(float(broker_pnl))
            else:
                broker_pnl_s = "n/a"
                if bm.get("unrealized_pnl") is not None and broker_open:
                    broker_pnl_s += f" (mtm {self._fmt_inr(float(bm['unrealized_pnl']))})"

            detail_lines.append(
                f"• {sym}\n  {book_part}\n  P&L ({start}): local={local_pnl_s} broker={broker_pnl_s}{pnl_note}"
            )

        summary_lines = [
            f"📊 Broker vs Local — {title_period} {label}",
            "",
            "Summary",
            f"  Local realized ({start}→{end}): {self._fmt_inr(local_total)} "
            f"({sum(v['legs'] for v in local_by_sym.values())} leg row(s))",
        ]
        if broker_realized_total is not None:
            summary_lines.append(
                f"  Broker realized (sum of position rows): {self._fmt_inr(broker_realized_total)} "
                f"({len(broker_realized_vals)} symbol(s) with field)"
            )
        else:
            summary_lines.append(
                "  Broker realized: n/a (no realized_* field on position rows)"
            )
        if broker_realized_total is not None and abs(broker_realized_total - local_total) > 1.0:
            summary_lines.append(
                f"  Totals delta: {self._fmt_inr(broker_realized_total - local_total)}"
            )
        summary_lines.extend([
            f"  Stale local (open in bot, flat at broker): {stale_local}",
            f"  Broker-only open (not in active_trades): {broker_only}",
            f"  Qty mismatch (both open): {qty_mismatch}",
            f"  Per-symbol P&L mismatch: {pnl_mismatch}",
            f"  Broker P&L but no local leg_exits: {missing_local}",
        ])
        if stale_local:
            summary_lines.append(
                "  Tip: run PROFIT DAY (reconciles first) or wait for ACTIVE_RECONCILE poll."
            )

        if not detail_lines:
            detail_lines.append("• No mismatches — local book and broker positions align.")

        max_detail = 25
        if len(detail_lines) > max_detail:
            extra = len(detail_lines) - max_detail
            detail_lines = detail_lines[:max_detail] + [f"• … +{extra} more symbol(s)"]

        return "\n".join(summary_lines + ["", "Per symbol", *detail_lines])

    def run_eod_summary_tick(self) -> str | None:
        if not Config.EOD_SUMMARY_ENABLED:
            return None
        now = self._now_ist()
        if Config.EOD_SUMMARY_SKIP_WEEKENDS and now.weekday() >= 5:
            return None
        t = self._parse_hhmm_ist(Config.MARKET_CLOSE_TIME_IST)
        if not t:
            return "⚠️ EOD summary skipped: invalid MARKET_CLOSE_TIME_IST (expected HH:MM IST)."
        target_dt = now.replace(hour=t[0], minute=t[1], second=0, microsecond=0)
        # Robust against coarse poll intervals: trigger once/day after configured time.
        if now < target_dt:
            return None
        d = now.date().isoformat()
        try:
            already_sent = db.get_eod_sent(self.account_id, d)
        except Exception as e:
            logger.warning(f"[EOD] Could not read eod_state for {d}: {e}")
            already_sent = False
        if already_sent:
            return None
        try:
            self.maintain_active_trades(include_rearm=False)
        except Exception as e:
            logger.warning(f"[EOD] Pre-summary reconcile failed: {e}")
        summary = self._build_profit_summary_text("day")
        try:
            db.mark_eod_sent(self.account_id, d, self._now_ist_iso())
        except Exception as e:
            logger.warning(f"[EOD] Could not mark eod_state sent for {d}: {e}")
        return summary

    @staticmethod
    def _float_or(rec: dict, key: str, default: float = 0.0) -> float:
        try:
            return float(rec.get(key) or default)
        except Exception:
            return default

    @staticmethod
    def _bool_or(rec: dict, key: str, default: bool = False) -> bool:
        v = rec.get(key, default)
        if isinstance(v, bool):
            return v
        if v is None:
            return default
        s = str(v).strip().lower()
        if s in ("1", "true", "yes", "y", "on"):
            return True
        if s in ("0", "false", "no", "n", "off", ""):
            return False
        return default

    @staticmethod
    def _option_type_from_symbol(symbol: str) -> str:
        u = str(symbol or "").upper().strip()
        if u.endswith("CE"):
            return "CE"
        if u.endswith("PE"):
            return "PE"
        return ""

    @staticmethod
    def _position_quantity(position: dict) -> int:
        # When the broker sends net_* fields, they are authoritative (0 = flat).
        # ``quantity`` alone may remain as a stale day buy/sell total after exit.
        for key in ("net_quantity", "netQuantity", "net_qty"):
            if key not in position:
                continue
            try:
                return int(float(position.get(key) or 0))
            except Exception:
                break
        for key in ("quantity", "qty"):
            try:
                q = int(float(position.get(key) or 0))
                if q != 0:
                    return q
            except Exception:
                continue
        return 0

    @staticmethod
    def _position_product(position: dict | None) -> str:
        if not isinstance(position, dict):
            return ""
        return str(
            position.get("product")
            or position.get("product_type")
            or position.get("productType")
            or ""
        ).upper().strip()

    @classmethod
    def _record_product(cls, rec: dict | None) -> str:
        rec = rec if isinstance(rec, dict) else {}
        p = str(rec.get("product") or "").upper().strip()
        return p if p else cls.DEFAULT_PRODUCT

    def _filled_leg_qty(self, rec: dict | None) -> int:
        """Qty already exited on this bot's FILLED OCO / protection-plan legs."""
        rec = rec if isinstance(rec, dict) else {}
        filled = 0
        for leg in self._sorted_protection_plan_legs(rec):
            if str(leg.get("leg_state") or "").upper() != "FILLED":
                continue
            filled += max(0, int(self._num_or(leg.get("allocated_qty"), leg.get("qty"))))
        if filled > 0:
            return filled
        for leg in self._sorted_oco_legs(rec):
            if str(leg.get("status") or "").upper() != "FILLED":
                continue
            filled += max(0, int(self._num_or(leg.get("qty"), 0)))
        return filled

    def _owned_remaining_qty(self, rec: dict | None) -> int:
        """
        This bot's remaining lots for the trade — never broker net for the symbol.

        Prefer persisted ``remaining_qty``. Older rows reconstruct as
        entry_qty minus FILLED leg qty (not entry_qty - broker_net).
        """
        rec = rec if isinstance(rec, dict) else {}
        entry_qty = max(0, int(self._num_or(rec.get("entry_qty"), 0)))
        if "remaining_qty" in rec and rec.get("remaining_qty") is not None:
            try:
                rem = int(float(rec.get("remaining_qty")))
            except (TypeError, ValueError):
                rem = -1
            if rem >= 0:
                if entry_qty > 0:
                    return max(0, min(rem, entry_qty))
                return max(0, rem)
        if entry_qty <= 0:
            return 0
        return max(0, entry_qty - self._filled_leg_qty(rec))

    def _refresh_remaining_qty(self, rec: dict | None, *, from_filled_legs: bool = False) -> dict:
        """Ensure remaining_qty is set. Optionally recompute from FILLED legs after OCO sync."""
        out = dict(rec) if isinstance(rec, dict) else {}
        entry_qty = max(0, int(self._num_or(out.get("entry_qty"), 0)))
        if from_filled_legs or "remaining_qty" not in out or out.get("remaining_qty") is None:
            out["remaining_qty"] = max(0, entry_qty - self._filled_leg_qty(out))
        else:
            try:
                rem = int(float(out.get("remaining_qty")))
            except (TypeError, ValueError):
                rem = max(0, entry_qty - self._filled_leg_qty(out))
            out["remaining_qty"] = max(0, min(rem, entry_qty) if entry_qty > 0 else max(0, rem))
        if not out.get("product"):
            out["product"] = self.DEFAULT_PRODUCT
        return out

    def _broker_open_sell_qty(self, symbol: str, product: str | None = None) -> int:
        """Open covering sells already resting for this contract."""
        if self.client is None:
            return 0
        want = broker_symbol(symbol)
        total = 0
        try:
            rows = []
            listed = getattr(self, "_pf_list", None)
            if callable(listed):
                rows = listed("regular", "FNO")
            for order in rows:
                if broker_symbol(str(order.get("trading_symbol") or "")) != want:
                    continue
                if str(order.get("transaction_type") or "SELL").upper() != "SELL":
                    continue
                status = str(order.get("order_status") or order.get("status") or "").upper()
                if status in {"EXECUTED", "FILLED", "COMPLETED", "COMPLETE", "CANCELLED", "CANCELED", "REJECTED", "FAILED", "EXPIRED"}:
                    continue
                total += max(0, int(float(order.get("quantity") or 0)) - int(float(order.get("filled_quantity") or 0)))
        except Exception as exc:
            logger.warning(f"[PROTECTION] Could not list open sells for {want}: {exc}")
        try:
            listed = getattr(self, "_pf_list", None)
            smart = listed("smart", "FNO", status="ACTIVE") if callable(listed) else []
            for order in smart:
                if broker_symbol(str(order.get("trading_symbol") or "")) != want:
                    continue
                total += max(0, int(float(order.get("quantity") or 0)))
        except Exception as exc:
            logger.warning(f"[PROTECTION] Could not list open OCOs for {want}: {exc}")
        return total

    def _protection_qty_available(self, symbol: str, rec: dict | None, broker_qty: int) -> int:
        owned = self._owned_open_qty_for_protection(rec, broker_qty)
        live_sells = self._broker_open_sell_qty(symbol, self._record_product(rec or {}))
        available = max(0, owned - live_sells)
        if live_sells > owned > 0:
            logger.warning(
                f"[PROTECTION] {broker_symbol(symbol)}: sell orders cover {live_sells} vs owned {owned}."
            )
            alert = getattr(self, "_pf_alert", None)
            if callable(alert):
                alert(
                    {},
                    f"🚨 {broker_symbol(symbol)}: duplicate sell orders cover {live_sells} units "
                    f"against owned {owned}. Check Groww.",
                )
        return available

    def _owned_open_qty_for_protection(self, rec: dict | None, broker_qty: int) -> int:
        """Owned remaining capped by this product's broker qty (for OCO size / exits)."""
        owned = self._owned_remaining_qty(rec)
        broker = abs(int(broker_qty or 0))
        if owned <= 0 or broker <= 0:
            return 0
        return min(owned, broker)

    def _active_positions_map(self, product: str | None = None) -> dict[str, dict]:
        """
        Open FNO positions keyed by trading_symbol.

        When ``product`` is set (default NRML for this bot), only rows of that
        product are included so a shared-account MIS row is not treated as ours.
        """
        if self.client is None:
            return {}
        want = str(product or self.DEFAULT_PRODUCT).upper().strip() or self.DEFAULT_PRODUCT
        fno_positions = self.client.get_positions_for_user(segment="FNO")
        positions = fno_positions.get("positions", []) if isinstance(fno_positions, dict) else []
        out = {}
        for p in positions:
            if not isinstance(p, dict):
                continue
            sym = p.get("trading_symbol")
            if not sym:
                continue
            if self._position_quantity(p) == 0:
                continue
            row_product = self._position_product(p)
            # Rows with no product field: include only when asking for default NRML
            # (legacy payloads); otherwise require an exact match.
            if row_product:
                if row_product != want:
                    continue
            elif want != self.DEFAULT_PRODUCT:
                continue
            out[str(sym)] = p
        return out

    def _get_open_position_for_symbol(
        self, symbol: str, product: str | None = None
    ) -> tuple[dict | None, int]:
        """Return (position_dict, qty) for symbol+product from broker live positions."""
        symbol = broker_symbol(symbol)
        want = str(product or self.DEFAULT_PRODUCT).upper().strip() or self.DEFAULT_PRODUCT
        try:
            pmap = self._active_positions_map(product=want)
        except Exception:
            return None, 0
        pos = pmap.get(symbol)
        if not pos:
            return None, 0
        return pos, self._position_quantity(pos)

    @fallback_rearm
    def _rearm_oco_for_open_position(
        self,
        symbol: str,
        rec: dict,
        position: dict,
        *,
        force: bool = False,
        payload_cache: dict[str, dict] | None = None,
    ) -> tuple[bool, str | None]:
        """
        Recreate OCO once per day for carry-forward open positions.
        Returns True when a new OCO was created.
        """
        if self.client is None:
            return False, None

        order_id = str(rec.get("smart_order_id") or "")
        if order_id == self.DRY_RUN_PLACEHOLDER_ORDER_ID:
            return False, None

        today = self._today_ist_iso()
        if not force and str(rec.get("protection_armed_date") or "") == today:
            return False, None

        rec_norm = self._normalize_active_trade_record(rec)
        broker_qty = abs(self._position_quantity(position))
        # Protect only this bot's remaining lots (capped by NRML broker qty), never account net.
        qty = self._owned_open_qty_for_protection(rec_norm, broker_qty)
        if qty <= 0:
            return False, None
        owned_open = self._owned_remaining_qty(rec_norm)
        rec_norm = self._sync_protection_plan_from_progress(rec_norm, owned_open)
        rec_norm = self._sync_oco_snapshot_from_broker(
            symbol, rec_norm, payload_cache=payload_cache, open_qty=owned_open
        )
        rec_norm = self._refresh_remaining_qty(rec_norm, from_filled_legs=True)
        owned_open = self._owned_remaining_qty(rec_norm)
        qty = self._owned_open_qty_for_protection(rec_norm, broker_qty)
        if qty <= 0:
            return False, None
        rec_norm = self._sync_protection_plan_from_progress(rec_norm, owned_open)
        live_sells = self._broker_open_sell_qty(symbol, self._record_product(rec_norm))
        if live_sells > owned_open > 0:
            logger.warning(
                f"[REARM] {symbol}: live sells {live_sells} exceed owned {owned_open}; repairing coverage."
            )
        complete_before, reason_before = self._has_complete_oco_protection(
            symbol, rec_norm, qty, payload_cache=payload_cache
        )
        if complete_before:
            # Protection already has both SL and target legs on broker. No re-arm needed.
            trades = self._load_active_trades()
            key = self._lookup_key(symbol, trades) or symbol
            nrec = self._normalize_active_trade_record(trades.get(key))
            nrec["protection_armed_date"] = today
            self._persist_active_trade_record(key, nrec)
            logger.info(f"[REARM] Skip {symbol}: broker OCO already complete (SL + target present).")
            self._signal_channel.rearm_already_complete = True
            return False, None

        raw_true_sl = float(self._num_or(rec_norm.get("sl_true"), rec_norm.get("stop_loss")))
        if raw_true_sl <= 0:
            logger.warning(
                f"[REARM] Skip {symbol}: signal SL=0 (sl_true={raw_true_sl}); stop cannot be armed."
            )
            return False, f"⚠️ OCO re-arm skipped for {symbol}: signal SL=0 (sl_true={raw_true_sl})."
        broker_sl = self._round_price_to_tick(float(raw_true_sl), mode="nearest")
        if broker_sl <= 0:
            logger.warning(
                f"[REARM] Skip {symbol}: invalid broker SL after tick-rounding "
                f"(raw_true_sl={raw_true_sl}, rounded={broker_sl})."
            )
            return (
                False,
                f"⚠️ OCO re-arm skipped for {symbol}: invalid SL after tick-rounding (sl_true={raw_true_sl}).",
            )

        rebuilt_plan = self._build_rearm_plan_for_open_position(rec_norm, qty)
        if not rebuilt_plan:
            return (
                False,
                f"⚠️ OCO re-arm skipped for {symbol}: no valid lot-aligned legs for open_qty={qty}.",
            )
        lot_size = max(1, int(self._num_or(rec_norm.get("lot_size"), 0)))

        existing_ids = self._active_leg_order_ids(rec_norm)
        if existing_ids:
            # Prefer in-place repair to reduce broker cancel/create churn in order history.
            # If an OCO leg has SL but missing target, attempt target modify first.
            leg_by_id = {
                str(leg.get("smart_order_id") or ""): leg
                for leg in self._sorted_oco_legs(rec_norm)
                if str(leg.get("smart_order_id") or "")
            }
            repaired = 0
            for oid in existing_ids:
                sid = str(oid or "")
                if not sid or sid == self.DRY_RUN_PLACEHOLDER_ORDER_ID:
                    continue
                payload = self._get_oco_order_payload_cached(sid, payload_cache)
                has_t = self._oco_payload_has_target(payload)
                has_s = self._oco_payload_has_stop(payload)
                # If both legs already exist, nothing to repair.
                if has_t and has_s:
                    continue
                leg = leg_by_id.get(sid) or {}
                try:
                    if not has_t:
                        target_broker = float(self._num_or(leg.get("target_broker"), 0.0))
                        if target_broker > 0:
                            eff_tgt = self._round_price_to_tick(target_broker, mode="down")
                        else:
                            target_signal = float(
                                self._num_or(
                                    leg.get("target_signal"),
                                    rec_norm.get("target"),
                                )
                            )
                            eff_tgt = self._take_profit_order_price(target_signal)
                        if eff_tgt > 0:
                            self._modify_oco_target(sid, eff_tgt, symbol=symbol, payload_cache=payload_cache)
                    if not has_s and broker_sl > 0:
                        self._modify_oco_sl(symbol, sid, broker_sl, payload_cache=payload_cache)
                    repaired += 1
                    if payload_cache is not None:
                        payload_cache.pop(sid, None)
                except Exception as me:
                    logger.warning(f"[REARM] In-place leg repair failed for {symbol} id={sid}: {me}")

            if repaired > 0:
                rec_repaired = self._sync_oco_snapshot_from_broker(
                    symbol, rec_norm, payload_cache=payload_cache, open_qty=qty
                )
                complete_after_repair, reason_after_repair = self._has_complete_oco_protection(
                    symbol, rec_repaired, qty, payload_cache=payload_cache
                )
                if complete_after_repair:
                    trades = self._load_active_trades()
                    key = self._lookup_key(symbol, trades) or symbol
                    nrec = self._normalize_active_trade_record(trades.get(key))
                    nrec["protection_armed_date"] = today
                    self._persist_active_trade_record(key, nrec)
                    logger.info(
                        f"[REARM] {symbol}: repaired incomplete OCO in-place via modify "
                        f"(legs_repaired={repaired}); skipped cancel/re-create."
                    )
                    return True, f"✅ OCO repaired in-place for {symbol} (legs={repaired}); no cancel/re-create needed."
                logger.warning(
                    f"[REARM] {symbol}: in-place OCO repair did not fully restore integrity "
                    f"(reason={reason_after_repair}); falling back to cancel/re-create."
                )

            canceled, cancel_errors = self._cancel_oco_ids_for_symbol(symbol, rec_norm)
            if payload_cache is not None:
                for oid in existing_ids:
                    payload_cache.pop(str(oid or ""), None)
            logger.warning(
                f"[REARM] {symbol}: existing OCO incomplete ({reason_before}); "
                f"cancelled {canceled}/{len(existing_ids)} old OCO id(s) before re-arm."
            )
            if cancel_errors:
                logger.warning(
                    f"[REARM] {symbol}: OCO cancel warnings before re-arm: {' | '.join(cancel_errors[:5])}"
                )

        exchange = str(position.get("exchange") or "NSE")
        segment = str(position.get("segment") or self.SMART_SEGMENT)
        product_type = self._record_product(rec_norm)

        created_legs: list[dict] = []
        rearm_warnings: list[str] = []
        for leg in rebuilt_plan:
            leg_qty = int(self._num_or(leg.get("qty"), 0))
            if leg_qty <= 0:
                continue
            if lot_size > 1 and (leg_qty % lot_size != 0):
                logger.error(
                    f"[REARM] Skip OCO leg create for {symbol} T{int(leg.get('target_index') or 0)}: "
                    f"qty={leg_qty} is not a multiple of lot_size={lot_size}."
                )
                continue
            live_sells = self._broker_open_sell_qty(symbol, product_type)
            if live_sells + leg_qty > broker_qty:
                logger.warning(
                    f"[REARM] Skip extra OCO for {symbol}: live sells {live_sells} + {leg_qty} "
                    f"would exceed position {broker_qty}."
                )
                rearm_warnings.append(
                    f"duplicate sell coverage blocked for {symbol}: {live_sells}+{leg_qty}>{broker_qty}"
                )
                break
            raw_tgt = float(leg.get("target_signal") or 0)
            eff_tgt = self._take_profit_order_price(raw_tgt)
            if eff_tgt <= 0:
                continue
            leg_target = self._round_price_to_tick(eff_tgt, mode="down")
            leg_sl = self._round_price_to_tick(broker_sl, mode="nearest")
            if leg_target <= 0 or leg_sl <= 0:
                logger.warning(
                    f"[REARM] Skip OCO leg create for {symbol}: invalid rounded prices "
                    f"(target={leg_target}, sl={leg_sl}, raw_target={raw_tgt}, raw_sl={broker_sl})."
                )
                continue
            def _create_rearm_leg(ref: str):
                try:
                    if self.protection_mode() == "REGULAR":
                        raise OcoFallbackRequired("", oco_failed=False)
                    resp = self._create_smart_order_logged(
                        _source="rearm-or-automatic-retry",
                        **self._pf_oco_request(
                            ref, segment, symbol, leg_qty, product_type, exchange, leg_target, leg_sl
                        ),
                    )
                    self._pf_check_oco_response(resp)
                except OcoFallbackRequired as switch:
                    switch.details = dict(
                        exchange=exchange, segment=segment,
                        initial_plan=rebuilt_plan, created_legs=list(created_legs),
                    )
                    raise
                except Exception as exc:
                    raise OcoFallbackRequired(
                        str(exc),
                        oco_failed=True,
                        details=dict(
                            exchange=exchange, segment=segment,
                            initial_plan=rebuilt_plan, created_legs=list(created_legs),
                        ),
                    ) from exc
                logger.info(
                    f"[REARM] OCO create response {symbol}: ref={ref} target={leg_target} sl={leg_sl} "
                    f"resp={(str(resp) or '')[:800]}"
                )
                sid = self._extract_smart_order_id(resp, fallback=ref)
                vp = self._get_oco_order_payload(str(sid or ""))
                logger.info(
                    f"[REARM] OCO verify payload {symbol}: id={sid} payload={(str(vp) or '')[:800]}"
                )
                t_id, s_id = self._extract_oco_leg_child_order_ids(vp)
                has_t = self._oco_payload_has_target(vp)
                has_s = self._oco_payload_has_stop(vp)
                return sid, t_id, s_id, has_t, has_s

            rearm_ref = str(uuid.uuid4())[:15]
            logger.info(
                f"[REARM] Creating OCO for {symbol}: qty={leg_qty}, sl_true={raw_true_sl}, "
                f"broker_sl={leg_sl}, target(signal={raw_tgt}, broker={leg_target})"
            )
            try:
                new_id, target_order_id, stop_order_id, has_target, has_stop = _create_rearm_leg(rearm_ref)
            except OcoFallbackRequired:
                raise
            except Exception as e:
                msg = str(e)
                if "cannot exceed position quantity" in msg.lower():
                    logger.error(
                        f"[REARM] Re-arm create rejected for {symbol} after cleanup "
                        f"(reason='cannot exceed position quantity', raw_error={msg})."
                    )
                    return (
                        False,
                        f"⚠️ OCO re-arm failed for {symbol}: broker still reports quantity locked after cancel "
                        f"(cannot exceed position quantity).",
                    )
                raise

            if not (has_target and has_stop):
                logger.warning(
                    f"[REARM] OCO verify incomplete for {symbol} id={new_id} "
                    f"(target={has_target}, stop={has_stop}). Retrying once."
                )
                try:
                    self.client.cancel_smart_order(
                        segment=self.client.SEGMENT_FNO,
                        smart_order_type=self.client.SMART_ORDER_TYPE_OCO,
                        smart_order_id=str(new_id or ""),
                    )
                    logger.info(f"[REARM] Partial OCO canceled for retry: {symbol} id={new_id}")
                except Exception as ce:
                    logger.warning(f"[REARM] Partial OCO cancel failed for {symbol} id={new_id}: {ce}")

                retry_ref = str(uuid.uuid4())[:15]
                try:
                    new_id, target_order_id, stop_order_id, has_target, has_stop = _create_rearm_leg(retry_ref)
                except OcoFallbackRequired:
                    raise
                except Exception as re:
                    logger.warning(f"[REARM] OCO retry create failed for {symbol}: {re}")
                    has_target, has_stop = False, False
                    target_order_id, stop_order_id = "", ""

            if not (has_target and has_stop):
                warn = (
                    f"OCO re-arm partial for {symbol} T{int(leg.get('target_index') or 1)}: "
                    f"target={has_target}, stop={has_stop}."
                )
                rearm_warnings.append(warn)
                logger.error(f"[REARM] {warn}")

            created_legs.append(
                {
                    "logical_leg_id": str(leg.get("logical_leg_id") or f"L{int(leg.get('target_index') or 1)}"),
                    "smart_order_id": str(new_id or ""),
                    "qty": int(leg_qty),
                    "target_signal": float(raw_tgt),
                    "target_broker": float(leg_target),
                    "target_index": int(leg.get("target_index") or 1),
                    "status": (
                        "ACTIVE"
                        if (has_target and has_stop)
                        else ("TARGET_ONLY" if has_target else "SL_ONLY" if has_stop else "BROKEN")
                    ),
                    "target_order_id": str(target_order_id or ""),
                    "stop_order_id": str(stop_order_id or ""),
                }
            )
        if not created_legs:
            return False, f"⚠️ OCO re-arm skipped for {symbol}: no valid active target legs to re-arm."
        protection_plan_legs: list[dict] = []
        for leg in created_legs:
            logical_leg_id = str(leg.get("logical_leg_id") or f"L{int(leg.get('target_index') or 1)}")
            protection_plan_legs.append(
                {
                    "logical_leg_id": logical_leg_id,
                    "target_index": int(self._num_or(leg.get("target_index"), 0)),
                    "allocated_qty": int(self._num_or(leg.get("qty"), 0)),
                    "target_signal_original": float(self._num_or(leg.get("target_signal"), 0.0)),
                    "target_signal_current": float(self._num_or(leg.get("target_signal"), 0.0)),
                    "target_broker_current": float(self._num_or(leg.get("target_broker"), 0.0)),
                    "sl_true_current": float(raw_true_sl),
                    "leg_state": (
                        "ACTIVE"
                        if str(leg.get("status") or "").upper() in ("ACTIVE", "TARGET_ONLY", "SL_ONLY")
                        else str(leg.get("status") or "STALE").upper()
                    ),
                    "current_smart_order_id": str(leg.get("smart_order_id") or ""),
                    "prior_smart_order_ids": [],
                    "last_broker_sync_at": self._now_ist_iso(),
                }
            )
        merged_oco_legs = self._merge_oco_legs_preserving_filled(
            self._sorted_oco_legs(rec_norm), created_legs
        )
        merged_plan_legs = self._merge_protection_plan_preserving_filled(
            self._sorted_protection_plan_legs(rec_norm), protection_plan_legs
        )
        new_id = str(merged_oco_legs[0].get("smart_order_id") or created_legs[0].get("smart_order_id") or "")
        self._save_active_trade(
            symbol,
            new_id,
            stop_loss=float(broker_sl),
            target=float(self._num_or(rec_norm.get("target"), 0.0)),
            sl_progress_stage=str(rec_norm.get("sl_progress_stage") or "NONE"),
            signal_targets=rec_norm.get("signal_targets"),
            oco_legs=merged_oco_legs,
            protection_plan_legs=merged_plan_legs,
        )
        self._update_active_trade_levels(
            symbol,
            stop_loss=float(broker_sl),
            sl_true=float(raw_true_sl),
        )
        trades = self._load_active_trades()
        key = self._lookup_key(symbol, trades) or symbol
        nrec = self._normalize_active_trade_record(trades.get(key))
        all_legs_complete = all(
            str(leg.get("status") or "").upper() == "ACTIVE"
            for leg in created_legs
        )
        nrec["protection_armed_date"] = today if all_legs_complete else ""
        self._persist_active_trade_record(key, nrec)
        logger.info(
            f"[REARM] OCO re-armed for {symbol} with smart_order_id={new_id} "
            f"(all_legs_complete={all_legs_complete})."
        )
        leg_lines = []
        for leg in created_legs:
            leg_lines.append(
                f"T{int(leg.get('target_index') or 1)} qty={int(leg.get('qty') or 0)}: "
                f"signal {float(leg.get('target_signal') or 0)} → broker {float(leg.get('target_broker') or 0)}"
            )
        msg = (
            f"✅ OCO re-armed for {symbol}\n"
            f"Qty: {qty}\n"
            f"SL true: {raw_true_sl} | broker SL: {broker_sl}\n"
            + "\n".join(leg_lines)
        )
        if rearm_warnings or not all_legs_complete:
            msg += "\nWarnings:\n" + "\n".join(
                rearm_warnings or [f"OCO re-arm incomplete for {symbol}: not all legs are ACTIVE."]
            )
            return False, msg
        return True, msg

    def _retry_management_after_stale_oco(
        self, symbol: str, trade_data: dict, rec: dict | None, *, reason: str
    ) -> str | None:
        """
        Self-heal path for management actions:
        stale OCO -> force re-arm -> retry action once.
        """
        if bool(trade_data.get("_stale_rearm_retry")):
            return None
        if self.client is None:
            return None
        rec_rearm = dict(rec or self._get_active_trade_record(symbol) or {})
        product = self._record_product(rec_rearm)
        pos, qty = self._get_open_position_for_symbol(symbol, product=product)
        owned = self._owned_remaining_qty(rec_rearm)
        if self._owned_open_qty_for_protection(rec_rearm, qty) <= 0:
            return (
                f"⚠️ OCO recovery skipped for {symbol}: no owned open qty to protect "
                f"(owned={owned}, broker_{product}={qty}). "
                f"Last error: {reason}{self._ltp_suffix_for_symbol(symbol)}"
            )
        rec_rearm["protection_armed_date"] = ""
        ok, alert = self._rearm_oco_for_open_position(symbol, rec_rearm, pos or {}, force=True)
        if not ok:
            if alert:
                return f"⚠️ OCO recovery failed for {symbol}: {alert}{self._ltp_suffix_for_symbol(symbol)}"
            return (
                f"⚠️ OCO recovery failed for {symbol}: could not re-arm protection after stale OCO error. "
                f"Last error: {reason}{self._ltp_suffix_for_symbol(symbol)}"
            )
        retry_payload = dict(trade_data)
        retry_payload["_stale_rearm_retry"] = True
        # Suppress enqueue recursion; this is already an explicit local retry.
        retry_payload["_from_mgmt_queue"] = True
        retry_result = self.execute_trade(retry_payload)
        return (
            f"🔁 OCO recovered for {symbol} after stale protection error. "
            f"Re-armed and retried action.\n{retry_result}"
        )

    @classmethod
    def _stored_sl_is_zero(cls, rec: dict | None) -> bool:
        """True when the signal/book SL is 0 — stop cannot be armed until TRAIL_SL."""
        rec_norm = cls._normalize_active_trade_record(rec or {})
        sl = float(cls._num_or(rec_norm.get("sl_true"), rec_norm.get("stop_loss")))
        return sl <= 0

    def _record_has_live_oco_id(self, rec: dict | None) -> bool:
        rec_norm = self._normalize_active_trade_record(rec or {})
        sid = str(rec_norm.get("smart_order_id") or "")
        if sid and sid != self.DRY_RUN_PLACEHOLDER_ORDER_ID:
            return True
        for oid in self._oco_ids_from_record(rec_norm):
            if oid and oid != self.DRY_RUN_PLACEHOLDER_ORDER_ID:
                return True
        return False

    def _is_unprotected_zero_sl_fill(self, rec: dict | None) -> bool:
        """Filled position with no SL and no OCO — waiting for the first TRAIL_SL."""
        rec_norm = self._normalize_active_trade_record(rec or {})
        if not record_has_fill_evidence(rec_norm):
            return False
        if not self._stored_sl_is_zero(rec_norm):
            return False
        return not self._record_has_live_oco_id(rec_norm)

    def _skip_rearm_unprotected_fill(self, *, source: str, symbol: str, rec: dict) -> dict:
        """SL=0 is a valid signal state: warn once, never treat as integrity error."""
        rec_norm = self._normalize_active_trade_record(rec or {})
        already = bool(rec_norm.get("unprotected_fill_alerted"))
        has_oco = self._record_has_live_oco_id(rec_norm)
        sl = float(self._num_or(rec_norm.get("sl_true"), rec_norm.get("stop_loss")))
        if not already:
            rec_norm["unprotected_fill_alerted"] = True
            rec_norm["fsm_state"] = str(rec_norm.get("fsm_state") or TradeState.ACTIVE.value)
            self._persist_active_trade_record(symbol, rec_norm)
            if has_oco:
                logger.warning(
                    f"[REARM] {symbol}: signal SL=0 (sl_true={sl}) — stop cannot be armed "
                    f"(source={source}). Skipping integrity retry."
                )
                line = (
                    f"⚠️ REARM[{source}] {symbol}: signal SL=0 — stop cannot be armed; "
                    "not an integrity error."
                )
            else:
                logger.warning(
                    f"[REARM] {symbol}: filled with no SL/OCO — waiting for TRAIL_SL "
                    f"(source={source}). Skipping integrity retry."
                )
                line = (
                    f"⚠️ REARM[{source}] {symbol}: unprotected fill (SL=0, no OCO) — "
                    "waiting for TRAIL_SL; not an integrity error."
                )
            return {
                "rearmed": 0,
                "line": line,
                "attempted": True,
                "success": True,
                "primary_alert": line,
            }
        logger.info(
            f"[REARM] Skip {symbol}: signal SL=0; still no SL to arm."
        )
        return {
            "rearmed": 0,
            "line": None,
            "attempted": False,
            "success": True,
            "primary_alert": "",
        }

    def _trail_sl_create_protection(self, symbol: str, new_sl: float, rec: dict | None) -> str:
        """
        First TRAIL_SL on a zero-SL fill: persist sl_true and create OCO.
        Existing modify-OCO trail path is unchanged when ids already exist.
        """
        sl = float(new_sl or 0.0)
        if sl <= 0:
            return (
                f"⚠️ TRAIL_SL skipped for {symbol}: trail price must be > 0."
                f"{self._ltp_suffix_for_symbol(symbol)}"
            )
        self._update_active_trade_levels(symbol, stop_loss=sl, sl_true=sl)
        if not self.place_entry_orders:
            logger.info(
                f"[STAGE 4] DRY RUN book: TRAIL_SL {symbol} sl_true={sl} "
                "(create-protection path; not sent to broker)."
            )
            return (
                f"🧪 [DRY RUN] TRAIL_SL for {symbol}: sl_true={sl} "
                f"(simulated; would create OCO).{self._ltp_suffix_for_symbol(symbol)}"
            )
        if self.client is None:
            return (
                f"⚠️ TRAIL_SL stored sl_true={sl} for {symbol} locally, but cannot create OCO "
                f"(no Groww client).{self._ltp_suffix_for_symbol(symbol)}"
            )
        rec_rearm = dict(self._get_active_trade_record(symbol) or rec or {})
        product = self._record_product(rec_rearm)
        pos, qty = self._get_open_position_for_symbol(symbol, product=product)
        if self._owned_open_qty_for_protection(rec_rearm, qty) <= 0:
            return (
                f"⚠️ TRAIL_SL stored sl_true={sl} for {symbol} locally, but no owned "
                f"{product} position to protect.{self._ltp_suffix_for_symbol(symbol)}"
            )
        rec_rearm["stop_loss"] = sl
        rec_rearm["sl_true"] = sl
        rec_rearm["protection_armed_date"] = ""
        ok, alert = self._rearm_oco_for_open_position(symbol, rec_rearm, pos or {}, force=True)
        if ok:
            logger.info(
                f"[STAGE 4] TRAIL SUCCESS: created first OCO for {symbol} sl_true={sl}."
            )
            return (
                f"📈 TRAIL SUCCESS: Created protection for {symbol} sl_true={sl} "
                f"(first OCO after zero-SL fill).{self._ltp_suffix_for_symbol(symbol)}"
            )
        return (
            f"⚠️ TRAIL_SL stored sl_true={sl} for {symbol} but OCO create failed"
            f"{(': ' + str(alert)) if alert else '.'}"
            f"{self._ltp_suffix_for_symbol(symbol)}"
        )

    def _has_modifiable_oco(self, symbol: str, rec: dict) -> bool:
        """
        Best-effort broker OCO liveness check for maintenance runs.
        `_modify_oco_sl` fails fast when get_smart_order shows expired/cancelled OCO;
        remaining cases use a same-level SL modify probe; stale broker errors mean
        protection is missing or not modifiable.
        """
        if self.client is None:
            return False
        rec_norm = self._normalize_active_trade_record(rec or {})
        expected_legs = self._expected_oco_leg_count_for_open_qty(
            rec_norm, int(self._num_or(rec_norm.get("entry_qty"), 0))
        )
        probe_ids: list[str] = []
        if expected_legs > 1:
            probe_ids = self._oco_ids_from_record(rec_norm)
        probe_id = str(rec_norm.get("smart_order_id") or "")
        if probe_id and probe_id not in probe_ids:
            probe_ids.insert(0, probe_id)
        if not probe_ids:
            order_ids = self._oco_ids_from_record(rec)
            if order_ids:
                probe_ids = [str(order_ids[0] or "")]
        if not probe_ids:
            return False
        raw_sl = float(self._num_or(rec.get("stop_loss"), 0.0))
        raw_true = float(self._num_or(rec.get("sl_true"), 0.0))
        probe_sl = raw_sl if raw_sl > 0 else raw_true
        if probe_sl <= 0:
            return False
        probe_cache: dict[str, dict] = {}
        for probe_id in probe_ids:
            if not probe_id or probe_id == self.DRY_RUN_PLACEHOLDER_ORDER_ID:
                continue
            try:
                # Probe with current level so there is no effective price change.
                self._modify_oco_sl(symbol, probe_id, probe_sl, payload_cache=probe_cache)
            except Exception as e:
                if self._is_stale_oco_error(str(e)):
                    return False
                # Non-stale broker errors should not trigger forced re-arm.
                logger.warning(f"[REARM] OCO probe inconclusive for {symbol} id={probe_id}: {e}")
        return True

    def _has_target_legs_on_broker(
        self, symbol: str, rec: dict, *, payload_cache: dict[str, dict] | None = None
    ) -> bool:
        """
        Verify broker-side OCO payloads still contain target legs.
        This catches SL-only protection states where SL modify succeeds but target is missing.
        """
        if self.client is None:
            return False
        rec_norm = self._normalize_active_trade_record(rec or {})
        expected_legs = self._expected_oco_leg_count_for_open_qty(
            rec_norm, int(self._num_or(rec_norm.get("entry_qty"), 0))
        )
        if expected_legs > 1:
            order_ids = self._active_leg_order_ids(rec_norm)
        else:
            sid = str(rec_norm.get("smart_order_id") or "")
            if not sid:
                order_ids = self._oco_ids_from_record(rec_norm)
                sid = str(order_ids[0] or "") if order_ids else ""
            else:
                order_ids = [sid]
        if not order_ids:
            return False
        for oid in order_ids:
            sid = str(oid or "")
            if not sid or sid == self.DRY_RUN_PLACEHOLDER_ORDER_ID:
                continue
            payload = self._get_oco_order_payload_cached(sid, payload_cache)
            has_t = self._oco_payload_has_target(payload)
            has_s = self._oco_payload_has_stop(payload)
            live_ok, live_rs = self._smart_order_payload_is_live_protection(payload)
            if not has_t:
                logger.warning(f"[REARM] Missing target leg on broker for {symbol} id={sid}.")
                return False
            if not has_s:
                logger.warning(f"[REARM] Missing stop leg on broker for {symbol} id={sid}.")
                return False
            if not live_ok:
                logger.warning(
                    f"[REARM] OCO not live for {symbol} id={sid} ({live_rs}); needs re-arm."
                )
                return False
        return True

    def _expected_oco_leg_count_for_open_qty(self, rec: dict, open_qty: int) -> int:
        """
        Compute expected number of active OCO legs from current target/split policy.
        """
        qty = int(abs(open_qty or 0))
        if qty <= 0:
            return 0
        rec_norm = self._normalize_active_trade_record(rec or {})
        planned_remaining = self._remaining_plan_legs_for_open_qty(rec_norm, qty)
        if planned_remaining:
            return len([p for p in planned_remaining if int(self._num_or(p.get("allocated_qty"), 0)) > 0])
        raw_targets = rec_norm.get("signal_targets")
        signal_targets: list[float] = []
        if isinstance(raw_targets, list):
            for t in raw_targets:
                try:
                    tv = float(t)
                except Exception:
                    continue
                if tv > 0:
                    signal_targets.append(tv)
        if not signal_targets:
            fallback = float(self._num_or(rec_norm.get("target"), 0.0))
            if fallback > 0:
                signal_targets = [fallback]
        if not signal_targets:
            return 0
        lot_size = int(self._num_or(rec_norm.get("lot_size"), 0))
        plan = self._build_oco_legs_plan(
            total_qty=qty,
            lot_size=lot_size,
            signal_targets=signal_targets,
        )
        return len([p for p in plan if int(self._num_or(p.get("qty"), 0)) > 0])

    def _sync_oco_snapshot_from_broker(
        self,
        symbol: str,
        rec: dict,
        *,
        payload_cache: dict[str, dict] | None = None,
        open_qty: int | None = None,
    ) -> dict:
        """
        Refresh local oco_legs snapshot from broker smart-order payloads.
        This keeps active_trades.json aligned with broker truth before integrity checks.
        """
        rec_norm = self._normalize_active_trade_record(rec or {})
        if self.client is None:
            return rec_norm
        order_ids = self._oco_ids_from_record(rec_norm)
        if not order_ids:
            return rec_norm

        prev_legs = self._sorted_oco_legs(rec_norm)
        prev_by_id = {
            str(leg.get("smart_order_id") or ""): leg
            for leg in prev_legs
            if str(leg.get("smart_order_id") or "")
        }
        synced_legs: list[dict] = []
        for idx, oid in enumerate(order_ids):
            sid = str(oid or "")
            if not sid or sid == self.DRY_RUN_PLACEHOLDER_ORDER_ID:
                continue
            payload = self._get_oco_order_payload_cached(sid, payload_cache)
            tgt_id, sl_id = self._extract_oco_leg_child_order_ids(payload)
            # Some broker payloads expose leg IDs but not top-level target/stop keys.
            has_t = bool(self._oco_payload_has_target(payload) or tgt_id)
            has_s = bool(self._oco_payload_has_stop(payload) or sl_id)
            live_ok, _ = self._smart_order_payload_is_live_protection(payload)
            prev = prev_by_id.get(sid) or {}
            if has_t and has_s and not live_ok:
                leg_status = "STALE"
            else:
                leg_status = (
                    "ACTIVE"
                    if (has_t and has_s and live_ok)
                    else ("TARGET_ONLY" if has_t else "SL_ONLY" if has_s else "BROKEN")
                )
            synced_legs.append(
                {
                    "smart_order_id": sid,
                    "qty": int(self._num_or(prev.get("qty"), 0)),
                    "target_signal": float(self._num_or(prev.get("target_signal"), 0.0)),
                    "target_broker": float(self._num_or(prev.get("target_broker"), 0.0)),
                    "target_index": int(self._num_or(prev.get("target_index"), idx + 1)),
                    "status": leg_status,
                    "target_order_id": str(tgt_id or prev.get("target_order_id") or ""),
                    "stop_order_id": str(sl_id or prev.get("stop_order_id") or ""),
                }
            )

        if not synced_legs:
            return rec_norm

        # Preserve qty/index from existing local plan when available.
        total_synced_qty = sum(int(self._num_or(x.get("qty"), 0)) for x in synced_legs)
        if total_synced_qty <= 0:
            base_qty = int(abs(open_qty or 0)) or int(self._num_or(rec_norm.get("entry_qty"), 0))
            if base_qty <= 0:
                base_qty = len(synced_legs)
            if base_qty > 0 and synced_legs:
                per = max(1, base_qty // len(synced_legs))
                used = 0
                for i, leg in enumerate(synced_legs):
                    if i == len(synced_legs) - 1:
                        leg["qty"] = max(1, base_qty - used)
                    else:
                        leg["qty"] = per
                        used += per

        merged_legs = self._merge_oco_legs_preserving_filled(prev_legs, synced_legs)
        filled_idx = self._filled_target_indices(rec_norm, int(abs(open_qty or 0)))
        # A dead OCO whose quantity has already left the position is a fill, not protection to replace.
        closed_qty = int(self._num_or(rec_norm.get("entry_qty"), 0)) - int(abs(open_qty or 0))
        if open_qty and closed_qty > 0:
            for leg in sorted(merged_legs, key=lambda x: int(self._num_or(x.get("target_index"), 0))):
                leg_qty = int(self._num_or(leg.get("qty"), 0))
                dead = str(leg.get("status") or "").upper() in ("STALE", "BROKEN")
                if leg_qty > 0 and leg_qty <= closed_qty and (
                    str(leg.get("status") or "").upper() == "FILLED"
                    or (dead and int(self._num_or(leg.get("target_index"), 0)) in filled_idx)
                ):
                    leg["status"] = "FILLED"
                    closed_qty -= leg_qty
        merged_idx = {int(self._num_or(l.get("target_index"), 0)) for l in merged_legs}
        for pl in self._sorted_protection_plan_legs(rec_norm):
            idx = int(self._num_or(pl.get("target_index"), 0))
            if idx <= 0 or idx not in filled_idx or idx in merged_idx:
                continue
            merged_legs.append(
                {
                    "smart_order_id": str(pl.get("current_smart_order_id") or ""),
                    "qty": int(self._num_or(pl.get("allocated_qty"), 0)),
                    "target_signal": float(
                        self._num_or(pl.get("target_signal_current"), pl.get("target_signal_original"))
                    ),
                    "target_broker": float(self._num_or(pl.get("target_broker_current"), 0.0)),
                    "target_index": idx,
                    "status": "FILLED",
                    "target_order_id": "",
                    "stop_order_id": "",
                }
            )
            merged_idx.add(idx)
        merged_legs = self._sorted_oco_legs({"oco_legs": merged_legs})

        changed = self._sorted_oco_legs({"oco_legs": prev_legs}) != merged_legs
        if not changed:
            return rec_norm

        trades = self._load_active_trades()
        key = self._lookup_key(symbol, trades)
        if key is None:
            return rec_norm
        live = self._normalize_active_trade_record(trades.get(key))
        live["oco_legs"] = merged_legs
        # Keep persistent logical-leg plan as source-of-truth and refresh broker mapping.
        plan_legs = self._sorted_protection_plan_legs(live)
        if plan_legs:
            plan_by_idx = {int(self._num_or(leg.get("target_index"), 0)): dict(leg) for leg in plan_legs}
            for leg in merged_legs:
                idx = int(self._num_or(leg.get("target_index"), 0))
                if idx <= 0:
                    continue
                row = plan_by_idx.get(idx) or {
                    "logical_leg_id": f"L{idx}",
                    "target_index": idx,
                    "allocated_qty": int(self._num_or(leg.get("qty"), 0)),
                    "target_signal_original": float(self._num_or(leg.get("target_signal"), 0.0)),
                    "target_signal_current": float(self._num_or(leg.get("target_signal"), 0.0)),
                    "target_broker_current": float(self._num_or(leg.get("target_broker"), 0.0)),
                    "sl_true_current": float(self._num_or(live.get("sl_true"), live.get("stop_loss"))),
                    "leg_state": "ACTIVE",
                    "current_smart_order_id": "",
                    "prior_smart_order_ids": [],
                    "last_broker_sync_at": "",
                }
                prev_id = str(row.get("current_smart_order_id") or "")
                new_id = str(leg.get("smart_order_id") or "")
                if prev_id and new_id and prev_id != new_id:
                    prev_ids = row.get("prior_smart_order_ids") if isinstance(row.get("prior_smart_order_ids"), list) else []
                    if prev_id not in prev_ids:
                        prev_ids.append(prev_id)
                    row["prior_smart_order_ids"] = prev_ids
                row["current_smart_order_id"] = new_id
                row["allocated_qty"] = int(self._num_or(leg.get("qty"), row.get("allocated_qty")))
                row["target_signal_current"] = float(self._num_or(leg.get("target_signal"), row.get("target_signal_current")))
                row["target_broker_current"] = float(self._num_or(leg.get("target_broker"), row.get("target_broker_current")))
                st = str(leg.get("status") or "").upper()
                if st == "FILLED":
                    row["leg_state"] = "FILLED"
                elif st in ("STALE", "BROKEN"):
                    row["leg_state"] = "STALE"
                else:
                    row["leg_state"] = "ACTIVE"
                row["last_broker_sync_at"] = self._now_ist_iso()
                plan_by_idx[idx] = row
            live["protection_plan_legs"] = sorted(plan_by_idx.values(), key=lambda x: int(x.get("target_index") or 0))
            live["protection_materialized_at"] = self._now_ist_iso()
            live["protection_plan_version"] = max(1, int(self._num_or(live.get("protection_plan_version"), 1)))
        active_ids = self._active_leg_order_ids(live)
        if active_ids:
            live["smart_order_id"] = active_ids[0]
        elif merged_legs:
            live["smart_order_id"] = str(merged_legs[0].get("smart_order_id") or live.get("smart_order_id") or "")
        self._persist_active_trade_record(key, live)
        logger.info(f"[REARM] Synced broker OCO snapshot for {broker_symbol(key)}: legs={len(synced_legs)}.")
        return live

    def _has_complete_oco_protection(
        self, symbol: str, rec: dict, open_qty: int, *, payload_cache: dict[str, dict] | None = None
    ) -> tuple[bool, str]:
        """
        Protection integrity check for active positions:
        - Single-target: evaluate current smart_order_id.
        - Multi-target: evaluate each expected OCO leg id from local plan.
        Target/stop trigger dicts must be present, and the smart order must be
        "live" (not terminal status, not past API expire_at session end).
        """
        rec_norm = self._normalize_active_trade_record(rec or {})
        expected_legs = self._expected_oco_leg_count_for_open_qty(rec_norm, open_qty)
        if expected_legs <= 0:
            return False, "no expected target legs from current target configuration"

        if expected_legs == 1:
            sid = str(rec_norm.get("smart_order_id") or "")
            if not sid:
                order_ids = self._oco_ids_from_record(rec_norm)
                sid = str(order_ids[0] or "") if order_ids else ""
            if not sid:
                return False, "missing smart_order_id"
            if sid == self.DRY_RUN_PLACEHOLDER_ORDER_ID:
                return False, "dry-run placeholder order id"
            payload = self._get_oco_order_payload_cached(sid, payload_cache)
            has_t = self._oco_payload_has_target(payload)
            has_s = self._oco_payload_has_stop(payload)
            live_ok, live_rs = self._smart_order_payload_is_live_protection(payload)
            if has_t and has_s and live_ok:
                return True, ""
            if has_t and has_s and not live_ok:
                logger.warning(
                    f"[REARM] OCO not live for {symbol} id={sid} ({live_rs}); "
                    f"target={has_t}, stop={has_s}."
                )
                return False, f"oco not live ({live_rs})"
            logger.warning(
                f"[REARM] Incomplete OCO protection for {symbol} id={sid}: target={has_t}, stop={has_s}."
            )
            return False, f"incomplete trigger legs (target={has_t}, stop={has_s})"

        order_ids = self._active_leg_order_ids(rec_norm)
        if len(order_ids) < expected_legs:
            return False, f"insufficient OCO legs (expected={expected_legs}, present={len(order_ids)})"
        complete = 0
        for oid in order_ids:
            sid = str(oid or "")
            if not sid or sid == self.DRY_RUN_PLACEHOLDER_ORDER_ID:
                continue
            payload = self._get_oco_order_payload_cached(sid, payload_cache)
            has_t = self._oco_payload_has_target(payload)
            has_s = self._oco_payload_has_stop(payload)
            live_ok, live_rs = self._smart_order_payload_is_live_protection(payload)
            if has_t and has_s and live_ok:
                complete += 1
            elif has_t and has_s and not live_ok:
                logger.warning(
                    f"[REARM] OCO not live for {symbol} id={sid} ({live_rs}); "
                    f"target={has_t}, stop={has_s}."
                )
            else:
                logger.warning(
                    f"[REARM] Incomplete OCO protection for {symbol} id={sid}: target={has_t}, stop={has_s}."
                )
        if complete < expected_legs:
            return False, f"incomplete OCO protection (expected={expected_legs}, complete={complete})"
        return True, ""

    def _cancel_oco_ids_for_symbol(self, symbol: str, rec: dict) -> tuple[int, list[str]]:
        """
        Cancel all known OCO smart-order ids for symbol. Best effort.
        Returns (cancelled_count, errors).
        """
        if self.client is None:
            return 0, ["Groww client not initialized"]
        rec_norm = self._normalize_active_trade_record(rec or {})
        order_ids = self._active_leg_order_ids(rec_norm)
        cancelled = 0
        errors: list[str] = []
        for oid in order_ids:
            sid = str(oid or "")
            if not sid or sid == self.DRY_RUN_PLACEHOLDER_ORDER_ID:
                continue
            try:
                self.client.cancel_smart_order(
                    segment=self.client.SEGMENT_FNO,
                    smart_order_type=self.client.SMART_ORDER_TYPE_OCO,
                    smart_order_id=sid,
                )
                cancelled += 1
            except Exception as e:
                errors.append(f"{sid}: {e}")
        return cancelled, errors

    @staticmethod
    def _rearm_alert_line(
        *,
        source: str,
        symbol: str,
        attempted: bool,
        forced: bool,
        retried: bool,
        success: bool,
        detail: str = "",
    ) -> str | None:
        """
        Build a single human-readable rearm alert line.
        Exactly one line should be emitted per symbol rearm attempt.
        """
        if not attempted:
            return None
        mode = "forced" if forced else "normal"
        retry = " +retry" if retried else ""
        detail_up = str(detail or "").upper()
        integrity_ok = "INTEGRITY=OK" in detail_up and "INTEGRITY_FAILED" not in detail_up
        zero_sl = (
            "SIGNAL SL=0" in detail_up
            or "SL_ZERO" in detail_up
            or "INVALID STORED SL" in detail_up
        )
        if zero_sl:
            # Channel signals may publish SL=0; missing stop is expected until TRAIL_SL.
            status = "⚠️"
        elif success and ("RE-ARMED" in detail_up or "INTEGRITY_RETRY=OK" in detail_up):
            status = "✅"
        elif integrity_ok:
            # Re-arm action may skip because protection already remains intact.
            status = "ℹ️"
        elif success:
            status = "✅"
        else:
            status = "❌"
        msg = f"{status} REARM[{source}] {symbol}: {mode}{retry}"
        if detail:
            msg += f" ({detail})"
        return msg

    @serialized_protection
    def _execute_rearm_for_symbol(
        self,
        *,
        source: str,
        symbol: str,
        rec: dict,
        pos: dict,
        force_initial: bool,
    ) -> dict:
        """
        Unified per-symbol rearm flow used by both scheduled maintenance and admin REARM.
        Returns:
          {
            "rearmed": int,
            "line": str|None,
            "attempted": bool,
            "success": bool,
            "primary_alert": str,
          }
        """
        key = self._lookup_key(symbol, self._load_active_trades()) or symbol
        with self._pf_channel(key):
            fallback = self._pf_find(key)
        if fallback:
            with self._pf_channel(key):
                self._pf_sync(fallback, force=(source == "admin"))
            current = self._pf_get(key)
            success = current is None or self._pf_is_protected(current)
            summary = self._pf_summary(current)
            return {
                "rearmed": 0,
                "line": summary if source == "admin" else None,
                "attempted": source == "admin",
                "success": success,
                "primary_alert": (
                    f"{broker_symbol(key)}: linked protection already attached."
                    if source == "admin" and success else ""
                ),
            }
        payload_cache: dict[str, dict] = {}
        rec_norm = self._normalize_active_trade_record(rec)
        pos = pos or {}
        broker_qty = abs(self._position_quantity(pos))
        open_qty = self._owned_remaining_qty(rec_norm)
        protect_qty = self._owned_open_qty_for_protection(rec_norm, broker_qty)
        if self._stored_sl_is_zero(rec_norm):
            return self._skip_rearm_unprotected_fill(source=source, symbol=symbol, rec=rec_norm)
        if open_qty > 0:
            rec_norm = self._sync_protection_plan_from_progress(rec_norm, open_qty)
            rec_norm = self._refresh_remaining_qty(rec_norm)
            self._persist_active_trade_record(symbol, rec_norm)
        rec_norm = self._sync_oco_snapshot_from_broker(
            symbol, rec_norm, payload_cache=payload_cache, open_qty=open_qty
        )
        rec_norm = self._refresh_remaining_qty(rec_norm, from_filled_legs=True)
        open_qty = self._owned_remaining_qty(rec_norm)
        protect_qty = self._owned_open_qty_for_protection(rec_norm, broker_qty)
        if open_qty > 0:
            rec_norm = self._sync_protection_plan_from_progress(rec_norm, open_qty)
            rec_norm = self._refresh_remaining_qty(rec_norm)
            self._persist_active_trade_record(symbol, rec_norm)

        force_rearm = bool(force_initial)
        force_reasons: list[str] = []
        if force_initial:
            force_reasons.append("manual_force")
        integrity_ok_pre, integrity_reason_pre = self._reconcile_protection_legs(
            symbol=symbol,
            rec=rec_norm,
            pos=pos,
            source=source,
            payload_cache=payload_cache,
        )
        if not integrity_ok_pre and not force_rearm:
            force_rearm = True
            force_reasons.append(f"reconcile:{integrity_reason_pre}")

        if rec_norm.get("smart_order_id") != self.DRY_RUN_PLACEHOLDER_ORDER_ID and not force_rearm:
            oco_ids = self._oco_ids_from_record(rec_norm)
            if not oco_ids:
                force_rearm = True
                force_reasons.append("oco_missing")
            elif not self._has_modifiable_oco(symbol, rec_norm):
                force_rearm = True
                force_reasons.append("oco_stale")
            elif not self._has_target_legs_on_broker(symbol, rec_norm, payload_cache=payload_cache):
                force_rearm = True
                force_reasons.append("target_leg_missing")
            else:
                complete, reason = self._has_complete_oco_protection(
                    symbol, rec_norm, protect_qty, payload_cache=payload_cache
                )
                if not complete:
                    force_rearm = True
                    force_reasons.append(f"integrity:{reason}")

        ok, alert = self._rearm_oco_for_open_position(
            symbol, rec_norm, pos, force=force_rearm, payload_cache=payload_cache
        )
        attempted = bool(force_rearm or ok or alert)
        retried = False
        success = bool(ok)
        rearmed_inc = 1 if ok else 0
        detail_parts: list[str] = []
        if force_reasons:
            detail_parts.append("forced_by=" + ",".join(force_reasons))
        if ok:
            detail_parts.append("re-armed")
        elif alert:
            detail_parts.append(str(alert).replace("\n", " | "))

        rec_after = self._get_active_trade_record(symbol) or rec_norm
        protect_qty = self._owned_open_qty_for_protection(
            rec_after, abs(self._position_quantity(pos))
        )
        complete_after, _ = self._has_complete_oco_protection(
            symbol, rec_after, protect_qty, payload_cache=payload_cache
        )
        if not complete_after:
            rec_force = dict(rec_after)
            rec_force["protection_armed_date"] = ""
            ok2, alert2 = self._rearm_oco_for_open_position(
                symbol, rec_force, pos, force=True, payload_cache=payload_cache
            )
            retried = True
            if ok2:
                rearmed_inc += 1
                success = True
                detail_parts.append("integrity_retry=ok")
            elif alert2:
                detail_parts.append("integrity_retry=" + str(alert2).replace("\n", " | "))
            rec_final = self._get_active_trade_record(symbol) or rec_after
            protect_qty = self._owned_open_qty_for_protection(
                rec_final, abs(self._position_quantity(pos))
            )
            final_ok, final_reason = self._has_complete_oco_protection(
                symbol, rec_final, protect_qty, payload_cache=payload_cache
            )
            if not final_ok:
                if self._stored_sl_is_zero(rec_final):
                    success = True
                    detail_parts.append(f"sl_zero:{final_reason}")
                    logger.warning(
                        f"[REARM] Signal SL=0 for {symbol} after {source} re-arm "
                        f"(forced={force_rearm}, retried={retried}): {final_reason} "
                        "(expected until TRAIL_SL; not an integrity error)."
                    )
                else:
                    success = False
                    detail_parts.append(f"integrity_failed:{final_reason}")
                    logger.error(
                        f"[REARM] Final integrity failure for {symbol} after {source} re-arm "
                        f"(forced={force_rearm}, retried={retried}): {final_reason}"
                    )
            else:
                success = True
                detail_parts.append("integrity=ok")
        elif attempted:
            detail_parts.append("integrity=ok")

        line = self._rearm_alert_line(
            source=source,
            symbol=symbol,
            attempted=attempted,
            forced=force_rearm,
            retried=retried,
            success=success,
            detail="; ".join(detail_parts),
        )
        return {
            "rearmed": int(rearmed_inc),
            "line": line,
            "attempted": bool(attempted),
            "success": bool(success),
            "primary_alert": str(alert or ""),
        }

    def _reconcile_protection_legs(
        self,
        *,
        symbol: str,
        rec: dict,
        pos: dict,
        source: str,
        payload_cache: dict[str, dict] | None = None,
    ) -> tuple[bool, str]:
        """
        Deterministic integrity reconciler for protection legs.
        Returns (ok, reason). When not ok, caller should trigger force re-arm.
        """
        rec_norm = self._normalize_active_trade_record(rec or {})
        broker_qty = abs(self._position_quantity(pos or {}))
        open_qty = self._owned_remaining_qty(rec_norm)
        protect_qty = self._owned_open_qty_for_protection(rec_norm, broker_qty)
        if protect_qty <= 0:
            return True, "no_open_qty"
        rec_norm = self._sync_protection_plan_from_progress(rec_norm, open_qty)
        rec_norm = self._sync_oco_snapshot_from_broker(
            symbol, rec_norm, payload_cache=payload_cache, open_qty=open_qty
        )
        rec_norm = self._refresh_remaining_qty(rec_norm, from_filled_legs=True)
        open_qty = self._owned_remaining_qty(rec_norm)
        protect_qty = self._owned_open_qty_for_protection(rec_norm, broker_qty)
        if protect_qty <= 0:
            return True, "no_open_qty"
        rec_norm = self._sync_protection_plan_from_progress(rec_norm, open_qty)
        expected = self._expected_oco_leg_count_for_open_qty(rec_norm, protect_qty)
        complete, reason = self._has_complete_oco_protection(
            symbol,
            rec_norm,
            protect_qty,
            payload_cache=payload_cache,
        )
        if complete:
            return True, f"integrity_ok(expected={expected})"
        mode = str(getattr(Config, "OCO_PLAN_ENFORCEMENT_MODE", "ENFORCE") or "ENFORCE").upper().strip()
        if mode == "SHADOW":
            logger.warning(
                f"[REARM] OCO plan integrity mismatch (shadow) for {symbol}: expected={expected}, reason={reason}"
            )
            return True, f"shadow_only(expected={expected}, reason={reason})"
        # Keep state explicit for alerts/observability.
        trades = self._load_active_trades()
        key = self._lookup_key(symbol, trades)
        if key is not None:
            live = self._normalize_active_trade_record(trades.get(key))
            live["protection_integrity"] = "DEGRADED"
            live["protection_materialized_at"] = self._now_ist_iso()
            self._persist_active_trade_record(key, live)
        return False, f"{source}: expected={expected}, reason={reason}"

    def _run_scheduled_rearm_for_symbols(
        self,
        *,
        source: str,
        updated: dict,
        positions_map: dict[str, dict],
        stats: dict,
    ) -> None:
        today = self._today_ist_iso()
        for symbol, rec in list(updated.items()):
            try:
                rec_norm = self._normalize_active_trade_record(rec)
                product = self._record_product(rec_norm)
                if product == self.DEFAULT_PRODUCT:
                    pos = positions_map.get(broker_symbol(symbol))
                    broker_qty = self._position_quantity(pos) if pos else 0
                else:
                    pos, broker_qty = self._get_open_position_for_symbol(symbol, product=product)
                if self._owned_open_qty_for_protection(rec_norm, broker_qty) <= 0:
                    continue
                # Suppress auto-rearm during VOL_SL drop window: drop has fired today but
                # re-arm has not yet — let VOL_SL scheduler place the OCO at the right time.
                drop_done = str(rec_norm.get("vol_sl_drop_done_for") or "") == today
                rearm_done = str(rec_norm.get("vol_sl_rearm_done_for") or "") == today
                if drop_done and not rearm_done:
                    logger.debug(
                        f"[REARM] {symbol}: skipped — inside VOL_SL drop window "
                        f"(drop_done={today}, rearm_done=False)."
                    )
                    continue
                result = self._execute_rearm_for_symbol(
                    source=source,
                    symbol=symbol,
                    rec=rec_norm,
                    pos=pos or {},
                    force_initial=False,
                )
                stats["rearmed"] += int(result.get("rearmed") or 0)
                line = result.get("line")
                if line:
                    stats["alerts"].append(str(line))
            except Exception as e:
                logger.warning(f"[REARM] Failed for {symbol}: {e}")
                line = self._rearm_alert_line(
                    source=source,
                    symbol=symbol,
                    attempted=True,
                    forced=True,
                    retried=False,
                    success=False,
                    detail=f"exception:{e}",
                )
                if line:
                    stats["alerts"].append(line)

    def _journal_reconciled_close(
        self,
        symbol: str,
        nrec: dict,
        owned: int,
        broker_qty: int,
        product: str,
        stats: dict,
        inferred: dict | None = None,
    ) -> None:
        stats["removed"] = int(stats.get("removed") or 0) + 1
        try:
            inferred = inferred or self._reconcile_exit_fill_from_positions(symbol=symbol, active_rec=nrec) or {}
            has_fill = (
                float(self._num_or(inferred.get("exit_price"), 0.0)) > 0
                and int(abs(self._num_or(inferred.get("exit_qty"), 0))) > 0
            )
            fallback_exit = float(inferred.get("exit_price")) if has_fill else 0.0
            remaining = int(owned or self._owned_remaining_qty(nrec) or 0)
            inferred_qty = int(abs(self._num_or(inferred.get("exit_qty"), 0))) if has_fill else 0
            # Day sell qty includes earlier T1/T2 fills. Journal only the qty still owned.
            if has_fill and remaining > 0:
                fallback_qty = min(inferred_qty, remaining) if inferred_qty > 0 else remaining
            elif has_fill:
                fallback_qty = inferred_qty
            else:
                fallback_qty = int(remaining or self._num_or(nrec.get("entry_qty"), 0))
            close_reason = (
                "RECONCILE_OCO_FILL"
                if inferred.get("source") == "oco_legs"
                else "RECONCILE_BROKER_FILL"
                if inferred.get("source") == "broker_positions"
                else "RECONCILE_FLAT"
            )
            self._record_completed_trade(
                symbol=symbol,
                active_rec=nrec,
                close_reason=close_reason,
                exit_price=fallback_exit,
                exit_qty=fallback_qty,
                close_order_id=str(inferred.get("order_id") or ""),
                exit_pending=not has_fill,
                exit_fill_source=str(inferred.get("source") or ("pending" if not has_fill else "")),
            )
        except Exception as e:
            logger.warning(f"[RECONCILE] Could not journal closed trade for {symbol}: {e}")
        logger.info(
            f"[RECONCILE] Removing stale local trade {symbol} "
            f"(owned={owned}, broker_{product}={broker_qty})."
        )
        try:
            channel_id = int(nrec.get("signal_channel_id") or 0)
            self.cancel_pending_entries_for_symbol(
                broker_symbol(symbol), reason="RECONCILE_FLAT", channel_id=channel_id
            )
        except Exception as e:
            logger.warning(f"[RECONCILE] Pending cancel after flat failed for {symbol}: {e}")

    def _close_fill_evidence(self, symbol: str, rec: dict) -> bool:
        rec = self._normalize_active_trade_record(rec or {})
        for leg in self._sorted_oco_legs(rec):
            if str(leg.get("status") or "").upper() == "FILLED":
                return True
            oid = str(leg.get("smart_order_id") or "")
            if not oid or oid == self.DRY_RUN_PLACEHOLDER_ORDER_ID:
                continue
            try:
                payload = self._get_oco_order_payload(oid)
            except Exception:
                payload = {}
            if str((payload or {}).get("status") or "").upper() in self._OCO_DONE_STATUSES:
                return True
        inferred = {}
        try:
            inferred = self._reconcile_exit_fill_from_positions(
                symbol=broker_symbol(symbol),
                active_rec=rec,
            ) or {}
        except Exception:
            inferred = {}
        return float(self._num_or(inferred.get("exit_price"), 0.0)) > 0 and int(
            abs(self._num_or(inferred.get("exit_qty"), 0))
        ) > 0

    def _journal_closed_active_trade(self, key: str, rec: dict, position: dict | None) -> str | None:
        """Journal a fully closed runner immediately instead of waiting for reconcile."""
        nrec = self._normalize_active_trade_record(rec or {})
        if self._pf_find(key):
            return None
        broker_qty = abs(self._position_quantity(position)) if position else 0
        if broker_qty > 0:
            return None
        if not self._close_fill_evidence(key, nrec):
            return None
        owned = self._owned_remaining_qty(nrec)
        product = self._record_product(nrec)
        stats: dict = {}
        self._journal_reconciled_close(key, nrec, owned, broker_qty, product, stats)
        self._delete_slice(key)
        symbol = broker_symbol(key)
        logger.info(f"[PROGRESS] {symbol}: runner closed; journaled remaining qty {owned}.")
        return f"📘 {symbol}: position closed; remaining qty {owned} journaled."

    @serialized_protection
    def maintain_active_trades(self, *, include_rearm: bool = True) -> dict:
        """
        Position/book maintenance (split concerns):

        1) Reconcile: align local active book with broker open positions — journal
           closed rows and remove stale actives. Does **not** modify broker SL/targets;
           use event-driven `sync_target_progression_for_symbol`, VOL_SL scheduler,
           management commands, or `AUTO_REARM_PROTECTION` for that.
        2) Optionally re-arm OCO when `include_rearm` and `AUTO_REARM_PROTECTION`.
        """
        stats = {"active": 0, "removed": 0, "rearmed": 0, "alerts": []}
        if self.client is None:
            return stats

        # Keep the leg_exits journal accurate by auto-backfilling any pending
        # exits (across all dates — pending exits can persist over weekends).
        # IMPORTANT: this MUST run even when the local active book is empty:
        # the last closed position of the day can leave a pending leg_exit
        # behind, and there are no other active trades to keep the reconcile
        # alive until a new entry is queued.
        try:
            backfilled = int(self._backfill_pending_leg_exits())
            if backfilled > 0:
                logger.info(f"[RECONCILE] Backfilled {backfilled} pending leg exit(s) with broker fills.")
        except Exception as e:
            logger.warning(f"[RECONCILE] Pending leg-exit backfill failed: {e}")

        if self._pf_all():
            self.monitor_protection_fallbacks()
        local = self._load_active_trades()
        if not local:
            return stats

        positions_map = self._active_positions_map(product=self.DEFAULT_PRODUCT)
        stats["active"] = len(positions_map)

        # One broker net can back several channel slices. A single slice still
        # shrinks to that net. Multiple slices close only from their own orders.
        updated = {}
        groups: dict[str, list[tuple[str, object]]] = {}
        fallback_states = self._pf_all()
        for symbol, raw in local.items():
            if symbol in fallback_states:
                # The fallback monitor owns reconciliation of linked regular orders.
                updated[symbol] = self._normalize_active_trade_record(raw)
                continue
            groups.setdefault(broker_symbol(symbol), []).append((symbol, raw))

        for symbol in fallback_states:
            broker_sym = broker_symbol(symbol)
            if symbol in local and broker_sym in groups:
                groups[broker_sym].append((symbol, local[symbol]))

        for broker_sym, slices in groups.items():
            if len(slices) == 1:
                symbol, raw = slices[0]
                nrec = self._normalize_active_trade_record(raw)
                product = self._record_product(nrec)
                owned = self._owned_remaining_qty(nrec)
                if product == self.DEFAULT_PRODUCT:
                    pos = positions_map.get(broker_sym)
                    broker_qty = self._position_quantity(pos) if pos else 0
                else:
                    pos, broker_qty = self._get_open_position_for_symbol(broker_sym, product=product)
                if owned > 0 and broker_qty != 0:
                    nrec, shrunk = self._align_remaining_to_nrml_broker(nrec, broker_qty)
                    updated[symbol] = nrec
                    if shrunk:
                        logger.info(
                            f"[RECONCILE] {symbol}: shrunk remaining_qty to broker {product}={broker_qty}."
                        )
                    continue
                self._journal_reconciled_close(
                    symbol, nrec, owned, broker_qty, product, stats
                )
                continue

            sample = self._normalize_active_trade_record(slices[0][1])
            product = self._record_product(sample)
            if product == self.DEFAULT_PRODUCT:
                pos = positions_map.get(broker_sym)
                broker_qty = abs(int(self._position_quantity(pos) if pos else 0))
            else:
                _pos, broker_qty = self._get_open_position_for_symbol(broker_sym, product=product)
                broker_qty = abs(int(broker_qty or 0))
            open_slices: list[tuple[str, dict, int]] = []
            for symbol, raw in slices:
                nrec = self._normalize_active_trade_record(raw)
                owned = self._owned_remaining_qty(nrec)
                if symbol in fallback_states:
                    open_slices.append((symbol, nrec, owned))
                    continue
                if owned <= 0 or broker_qty == 0:
                    self._journal_reconciled_close(
                        symbol, nrec, owned, broker_qty, product, stats
                    )
                    continue
                inferred = {}
                try:
                    inferred = self._infer_exit_fill_from_oco_legs(symbol=broker_sym, active_rec=nrec) or {}
                except Exception as e:
                    logger.warning(f"[RECONCILE] OCO fill check failed for {symbol}: {e}")
                filled_qty = int(abs(self._num_or(inferred.get("exit_qty"), 0)))
                if filled_qty >= owned and float(self._num_or(inferred.get("exit_price"), 0.0)) > 0:
                    self._journal_reconciled_close(
                        symbol,
                        nrec,
                        owned,
                        broker_qty,
                        product,
                        stats,
                        inferred=inferred,
                    )
                    continue
                open_slices.append((symbol, nrec, owned))
            sum_owned = sum(owned for _key, _rec, owned in open_slices)
            if open_slices and broker_qty < sum_owned:
                message = (
                    f"{broker_sym}: broker qty {broker_qty} is below the sum of channel "
                    f"slices {sum_owned}. Slices were left unchanged."
                )
                logger.warning(f"[RECONCILE] {message}")
                stats["alerts"].append(message)
            for symbol, nrec, _owned in open_slices:
                updated[symbol] = nrec
        self._commit_reconciled_book(local, updated)

        try:
            notes = self._retry_unprotected_open_trades()
            for note in notes:
                stats.setdefault("alerts", []).append(note)
        except Exception as e:
            logger.warning(f"[RECONCILE] Unprotected-trade retry failed: {e}")

        if not (include_rearm and Config.AUTO_REARM_PROTECTION):
            return stats

        # Re-arm protection for carry-forward open positions.
        self._run_scheduled_rearm_for_symbols(
            source="schedule",
            updated=updated,
            positions_map=positions_map,
            stats=stats,
        )
        return stats

    @serialized_protection
    def run_auto_rearm_protection_tick(self) -> dict:
        """
        Re-arm-only maintenance tick.
        Intended for a dedicated scheduler separate from reconcile polling.
        """
        stats = {"active": 0, "removed": 0, "rearmed": 0, "alerts": []}
        if self.client is None or not Config.AUTO_REARM_PROTECTION:
            return stats
        updated = self._load_active_trades()
        if not updated:
            return stats
        positions_map = self._active_positions_map()
        stats["active"] = len(positions_map)
        self._run_scheduled_rearm_for_symbols(
            source="schedule",
            updated=updated,
            positions_map=positions_map,
            stats=stats,
        )
        return stats

    @serialized_protection
    def admin_rearm_protection_for_active_trades(self) -> str:
        """
        Admin-triggered OCO re-arm sweep.
        Tries to re-arm protection for all locally active trades that still have
        an open broker position. Safe to run multiple times.
        """
        if self.client is None:
            return "⚠️ REARM skipped: Groww client not initialized."

        local = self._load_active_trades()
        if not local:
            return "ℹ️ REARM: no active trades in local book."

        positions_map = self._active_positions_map(product=self.DEFAULT_PRODUCT)
        if not positions_map:
            return "ℹ️ REARM: no open broker positions found."

        rearmed = 0
        already = 0
        skipped = 0
        failed = 0
        details: list[str] = []

        for symbol, raw in local.items():
            rec = self._normalize_active_trade_record(raw)
            if rec.get("smart_order_id") == self.DRY_RUN_PLACEHOLDER_ORDER_ID:
                skipped += 1
                details.append(f"• {symbol}: skipped (dry-run placeholder)")
                continue
            product = self._record_product(rec)
            if product == self.DEFAULT_PRODUCT:
                pos = positions_map.get(broker_symbol(symbol))
                broker_qty = self._position_quantity(pos) if pos else 0
            else:
                pos, broker_qty = self._get_open_position_for_symbol(symbol, product=product)
            if self._owned_open_qty_for_protection(rec, broker_qty) <= 0:
                skipped += 1
                details.append(
                    f"• {symbol}: skipped (no owned {product} qty on broker)"
                )
                continue
            try:
                result = self._execute_rearm_for_symbol(
                    source="admin",
                    symbol=symbol,
                    rec=rec,
                    pos=pos,
                    force_initial=True,
                )
                rearmed += int(result.get("rearmed") or 0)
                line = result.get("line")
                if line:
                    details.append(f"• {line}")
                primary_alert = str(result.get("primary_alert") or "")
                attempted = bool(result.get("attempted"))
                success = bool(result.get("success"))
                line_up = str(line or "").upper()
                if (
                    (primary_alert and "already attached" in primary_alert.lower())
                    or ("INTEGRITY=OK" in line_up and "RE-ARMED" not in line_up)
                ):
                    already += 1
                elif primary_alert and not success:
                    failed += 1
                elif not attempted:
                    skipped += 1
            except Exception as e:
                failed += 1
                line = self._rearm_alert_line(
                    source="admin",
                    symbol=symbol,
                    attempted=True,
                    forced=True,
                    retried=False,
                    success=False,
                    detail=f"exception:{e}",
                )
                details.append(f"• {line or f'{symbol}: failed ({e})'}")

        summary = (
            "🛡️ REARM sweep completed\n"
            f"Re-armed: {rearmed}\n"
            f"Already protected: {already}\n"
            f"Skipped: {skipped}\n"
            f"Failed: {failed}"
        )
        if details:
            return summary + "\n\n" + "\n".join(details[:25])
        return summary

    @serialized_protection
    def reconcile_trade_symbol(self, symbol: str) -> bool:
        """
        Reconcile a single active-trade symbol against broker positions.
        Returns True when symbol is still active on broker, else False.
        """
        if not symbol:
            return False
        local = self._load_active_trades()
        key = self._lookup_key(symbol, local)
        if key is None:
            return False
        symbol = broker_symbol(key)

        # Dry-run placeholder has no broker-side position/OCO; keep local row
        # until explicit EXIT_ALL so management messages still work predictably.
        rec = self._normalize_active_trade_record(local.get(key))
        if rec.get("smart_order_id") == self.DRY_RUN_PLACEHOLDER_ORDER_ID:
            return True

        if self.client is None:
            logger.warning(f"Symbol reconcile skipped for {symbol}: Groww client not initialized.")
            return True

        fallback = self._pf_find(key)
        if fallback:
            self._pf_sync(fallback)
            return key in self._load_active_trades()

        try:
            product = self._record_product(rec)
            owned = self._owned_remaining_qty(rec)
            _, open_qty = self._get_open_position_for_symbol(symbol, product=product)
            # Still open for this bot only when we own lots AND our product has broker qty.
            # Extra MIS / leftover NRML above owned does not keep or inflate this trade.
            if owned > 0 and open_qty != 0:
                rec_aligned, shrunk = self._align_remaining_to_nrml_broker(rec, open_qty)
                if shrunk:
                    self._persist_active_trade_record(key, rec_aligned)
                return True
            if owned <= 0:
                logger.info(
                    f"Reconcile symbol: {symbol} owned remaining is 0 "
                    f"(broker_{product}={open_qty}). Removing local active trade row."
                )
            else:
                logger.info(
                    f"Reconcile symbol: {symbol} owned={owned} but broker {product} is flat. "
                    f"Removing local active trade row."
                )
            inferred = self._reconcile_exit_fill_from_positions(symbol=symbol, active_rec=rec) or {}
            has_fill = (
                float(self._num_or(inferred.get("exit_price"), 0.0)) > 0
                and int(abs(self._num_or(inferred.get("exit_qty"), 0))) > 0
            )
            fallback_exit = (
                float(inferred.get("exit_price"))
                if has_fill
                else 0.0
            )
            fallback_qty = (
                int(abs(self._num_or(inferred.get("exit_qty"), 0)))
                if has_fill
                else int(owned or self._num_or(rec.get("entry_qty"), 0))
            )
            close_reason = (
                "RECONCILE_OCO_FILL"
                if inferred.get("source") == "oco_legs"
                else "RECONCILE_BROKER_FILL"
                if inferred.get("source") == "broker_positions"
                else "RECONCILE_FLAT"
            )
            self._record_completed_trade(
                symbol=symbol,
                active_rec=rec,
                close_reason=close_reason,
                exit_price=fallback_exit,
                exit_qty=fallback_qty,
                close_order_id=str(inferred.get("order_id") or ""),
                exit_pending=not has_fill,
                exit_fill_source=str(inferred.get("source") or ("pending" if not has_fill else "")),
            )
            self._remove_active_trade(key)
            return False
        except Exception as e:
            logger.warning(f"Symbol reconcile failed for {symbol}: {e}")
            # Fail-open: don't delete local trade on transient broker/API error.
            return True

    def resolve_active_symbol(self, symbol: str, channel_id: int | None = None) -> str | None:
        """
        Resolve a management symbol to the broker symbol of one channel's slice.
        """
        s = broker_symbol(symbol).upper().strip()
        if not s:
            return None
        active = self._load_active_trades()
        if not active:
            return None
        channel = self.current_signal_channel() if channel_id is None else int(channel_id or 0)

        def allowed(key: str) -> bool:
            if not channel or not is_book_key(key):
                return True
            key_channel = channel_id_of(key)
            # Channel 0 is a legacy/unbound fill; still manage it from the live signal channel.
            return key_channel in (0, channel)

        names = [broker_symbol(key) for key in active if allowed(key)]
        if s in {name.upper() for name in names}:
            return s
        variant_hits = [v for v in self._variant_list(s) if v.upper() in {name.upper() for name in names}]
        if len(variant_hits) == 1:
            return variant_hits[0]
        if len(variant_hits) > 1:
            return variant_hits[0]

        req = self._parse_option_symbol_parts(s)
        if not req:
            return None

        candidates: list[str] = []
        for name in names:
            got = self._parse_option_symbol_parts(name)
            if not got:
                continue
            if (
                str(req.get("strike") or "") == str(got.get("strike") or "")
                and str(req.get("option_type") or "") == str(got.get("option_type") or "")
                and self._underlying_match(str(req.get("underlying") or ""), str(got.get("underlying") or ""))
            ):
                candidates.append(name)

        if len(candidates) == 1:
            return candidates[0]
        if not candidates:
            return None

        req_exp = req.get("expiry")
        if isinstance(req_exp, datetime.date):
            exact = []
            for candidate in candidates:
                got = self._parse_option_symbol_parts(candidate)
                if got and got.get("expiry") == req_exp:
                    exact.append(candidate)
            if len(exact) == 1:
                return exact[0]

        return candidates[0]

    def _align_remaining_to_nrml_broker(self, rec: dict, broker_qty: int) -> tuple[dict, bool]:
        """
        If NRML broker qty is below owned remaining, shrink remaining_qty.
        That is how OCO target/SL fills are reflected without using account net
        (extra MIS/ORB lots must not hide or invent fills).
        """
        out = dict(rec) if isinstance(rec, dict) else {}
        owned = self._owned_remaining_qty(out)
        broker = max(0, abs(int(broker_qty or 0)))
        if owned > 0 and broker < owned:
            out["remaining_qty"] = broker
            return out, True
        if "remaining_qty" not in out or out.get("remaining_qty") is None:
            out = self._refresh_remaining_qty(out)
        return out, False

    @serialized_protection
    def sync_target_progression_for_symbol(self, symbol: str, forced_touch: int = 0) -> str | None:
        """
        Immediate broker-validated progression check for one symbol.
        Used by target-hit message flow to avoid waiting for periodic reconcile.
        """
        resolved = self.resolve_active_symbol(symbol)
        if not resolved:
            return None
        fallback = self._pf_find(resolved)
        if fallback:
            if int(forced_touch or 0) > 0:
                self._pf_channel_touch(fallback, int(forced_touch))
            else:
                self._pf_sync(fallback)
            return None
        rec = self._get_active_trade_record(resolved)
        if not rec:
            return None
        product = self._record_product(rec)
        pos, qty = self._get_open_position_for_symbol(resolved, product=product)
        owned = self._owned_remaining_qty(rec)
        if owned <= 0:
            return None
        if qty <= 0:
            return None
        rec, shrunk = self._align_remaining_to_nrml_broker(rec, qty)
        if shrunk:
            self._persist_active_trade_record(resolved, rec)
        fill_msg = self._sync_multi_target_progress_for_symbol(resolved, rec, pos or {})
        runner_msg = self.sync_single_lot_runner_for_symbol(
            resolved,
            rec=self._get_active_trade_record(resolved) or rec,
            forced_touch=int(forced_touch or 0),
            position=pos or {},
        )
        if fill_msg and runner_msg:
            return f"{fill_msg}\n{runner_msg}"
        return fill_msg or runner_msg

    def admin_sync_target_progression(self, symbol_filter: str | None = None) -> str:
        """
        Admin sweep: run broker-validated multi-target SL progression for active trade(s).
        symbol_filter: None = all actives; else one trading_symbol (resolved via active book).
        """
        if self.client is None:
            return "⚠️ PROGRESS skipped: Groww client not initialized."

        active = self._load_active_trades()
        if not active:
            return "ℹ️ PROGRESS: no active trades."

        if symbol_filter:
            sym = str(symbol_filter).upper().strip()
            resolved = self.resolve_active_symbol(sym)
            if not resolved:
                return f"⚠️ PROGRESS: no active trade matched for {sym}."
            work = [(self.current_signal_channel(), resolved)]
        else:
            work = []
            for raw in active.keys():
                text = str(raw or "")
                if not text:
                    continue
                if is_book_key(text):
                    work.append((channel_id_of(text), broker_symbol(text)))
                else:
                    work.append((self.current_signal_channel(), text))

        applied: list[str] = []
        errors: list[str] = []
        unchanged = 0
        for channel_id, sym in work:
            try:
                self.bind_signal_channel(channel_id)
                msg = self.sync_target_progression_for_symbol(sym)
                if msg:
                    applied.append(f"• {sym}\n  {msg}")
                else:
                    unchanged += 1
            except Exception as e:
                errors.append(f"• {sym}: {e}")
                logger.warning(f"[PROGRESS] Admin sweep failed for {sym}: {e}")

        lines = [
            "🪜 Target progression (admin)",
            f"Processed: {len(work)} | broker SL update / message: {len(applied)} | no change: {unchanged}",
        ]
        if applied:
            lines.append("\n".join(applied))
        if errors:
            lines.append("Errors:\n" + "\n".join(errors))
        if not applied and not errors:
            lines.append(
                "No progression applied. Typical reasons: no T1/T2 lock due, "
                "no open broker qty, or SL stage already matches inferred fills."
            )
        return "\n".join(lines)

    def _atomic_json_write(self, path: str, data) -> None:
        """
        Write *data* to *path* atomically: serialise to a sibling .tmp file,
        then os.replace() so the target is never partially written.
        The file-level lock ensures concurrent to_thread() calls serialise.
        """
        tmp = path + ".tmp"
        with self._file_lock:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=4)
            os.replace(tmp, path)

    def bind_signal_channel(self, channel_id: int) -> None:
        """Trade-book writes on this thread belong to this signal channel."""
        self._signal_channel.channel_id = int(channel_id or 0)

    def current_signal_channel(self) -> int:
        return int(getattr(self._signal_channel, "channel_id", 0) or 0)

    def slice_lock(self, channel_id: int, symbol: str) -> threading.Lock:
        key = book_key(int(channel_id or 0), symbol)
        with self._slice_locks_guard:
            lock = self._slice_locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._slice_locks[key] = lock
            return lock

    def _storage_key_for_new(self, symbol: str, trade_data: dict | None = None) -> str:
        text = str(symbol or "")
        if is_book_key(text):
            return text
        channel = self.current_signal_channel()
        if not channel and isinstance(trade_data, dict):
            try:
                channel = int(trade_data.get("signal_channel_id") or 0)
            except (TypeError, ValueError):
                channel = 0
        return book_key(channel, text)

    def has_pending_slice(self, channel_id: int, symbol: str) -> bool:
        cid = int(channel_id or 0)
        for item in self._load_pending():
            if not isinstance(item, dict):
                continue
            item_symbol = broker_symbol(item.get("trading_symbol") or (item.get("trade_data") or {}).get("trading_symbol") or "")
            if not self._same_channel_contract(item_symbol, symbol):
                continue
            try:
                item_channel = int(item.get("signal_channel_id") or (item.get("trade_data") or {}).get("signal_channel_id") or 0)
            except (TypeError, ValueError):
                item_channel = 0
            if item_channel in (0, cid) or not cid:
                return True
        return False

    def _pending_item_for_slice(self, channel_id: int, symbol: str) -> dict | None:
        cid = int(channel_id or 0)
        for item in self._load_pending():
            if not isinstance(item, dict):
                continue
            item_symbol = broker_symbol(
                item.get("trading_symbol") or (item.get("trade_data") or {}).get("trading_symbol") or ""
            )
            if not self._same_channel_contract(item_symbol, symbol):
                continue
            try:
                item_channel = int(
                    item.get("signal_channel_id")
                    or (item.get("trade_data") or {}).get("signal_channel_id")
                    or 0
                )
            except (TypeError, ValueError):
                item_channel = 0
            if item_channel in (0, cid) or not cid:
                return item
        return None

    def _setup_levels(self, trade_data: dict | None) -> tuple:
        data = trade_data or {}
        er = data.get("entry_range") or [data.get("buy_range_min") or 0, data.get("buy_range_max") or 0]
        try:
            low = round(float(er[0] or 0), 2)
            high = round(float(er[1] if len(er) > 1 else er[0] or 0), 2)
        except (TypeError, ValueError, IndexError):
            low, high = 0.0, 0.0
        sl = round(float(data.get("stop_loss") or 0), 2)
        targets = tuple(
            round(float(t), 2)
            for t in (data.get("targets") or ([data.get("target")] if data.get("target") else []))
            if float(t or 0) > 0
        )
        return (low, high, sl, targets)

    def _pending_buy_is_revision(self, channel_id: int, symbol: str, trade_data: dict) -> bool:
        item = self._pending_item_for_slice(channel_id, symbol)
        if not item:
            return False
        old = item.get("trade_data") if isinstance(item.get("trade_data"), dict) else {}
        return self._setup_levels(old) != self._setup_levels(trade_data)

    def remember_channel_parent(self, channel_id: int, symbol: str) -> None:
        store = self.__dict__.setdefault("_last_channel_parent", {})
        name = broker_symbol(symbol)
        if name:
            store[int(channel_id or 0)] = name

    def last_channel_parent(self, channel_id: int) -> str:
        store = self.__dict__.get("_last_channel_parent") or {}
        return str(store.get(int(channel_id or 0)) or "")

    def release_channel_breakout_hold(self, channel_id: int) -> list[str]:
        notes: list[str] = []
        changed = False
        items = self._load_pending()
        for item in items:
            if not isinstance(item, dict):
                continue
            td = item.get("trade_data") if isinstance(item.get("trade_data"), dict) else {}
            try:
                item_channel = int(item.get("signal_channel_id") or td.get("signal_channel_id") or 0)
            except (TypeError, ValueError):
                item_channel = 0
            if channel_id and item_channel not in (0, int(channel_id)):
                continue
            if not self._is_breakout_entry(td):
                continue
            td["channel_active"] = True
            td["hold_for_active"] = False
            item["trade_data"] = td
            changed = True
            notes.append(f"Active released breakout hold for {item.get('trading_symbol')}.")
        if changed:
            self._save_pending(items)
        return notes

    def hold_channel_breakouts(self, channel_id: int) -> None:
        items = self._load_pending()
        changed = False
        for item in items:
            if not isinstance(item, dict):
                continue
            td = item.get("trade_data") if isinstance(item.get("trade_data"), dict) else {}
            try:
                item_channel = int(item.get("signal_channel_id") or td.get("signal_channel_id") or 0)
            except (TypeError, ValueError):
                item_channel = 0
            if channel_id and item_channel not in (0, int(channel_id)):
                continue
            if self._is_breakout_entry(td):
                td["hold_for_active"] = True
                item["trade_data"] = td
                changed = True
        if changed:
            self._save_pending(items)

    def _same_channel_contract(self, left: str, right: str) -> bool:
        """True when two Groww tokens are the same channel contract.

        Monthly and current-month weekly tokens of the same index/strike/type
        are treated as one contract so a monthly parse cannot bypass a weekly
        open/pending duplicate check.
        """
        a = broker_symbol(left).upper().strip()
        b = broker_symbol(right).upper().strip()
        if not a or not b:
            return False
        if a == b:
            return True
        pa = self._parse_option_symbol_parts(a)
        pb = self._parse_option_symbol_parts(b)
        if not pa or not pb:
            return False
        if str(pa.get("underlying") or "") != str(pb.get("underlying") or ""):
            return False
        if str(pa.get("strike") or "") != str(pb.get("strike") or ""):
            return False
        if str(pa.get("option_type") or "") != str(pb.get("option_type") or ""):
            return False
        if str(pa.get("underlying") or "") not in self.INDEX_UNDERLYINGS:
            return False
        if str(pa.get("yy") or "") != str(pb.get("yy") or ""):
            return False
        if int(pa.get("month_num") or 0) != int(pb.get("month_num") or 0):
            return False
        day_a = pa.get("day")
        day_b = pb.get("day")
        if day_a and day_b:
            return int(day_a) == int(day_b)
        return True

    def _entry_order_already_closed(self, entry_order_id: str) -> bool:
        oid = str(entry_order_id or "").strip()
        return bool(oid) and oid in self._closed_entry_order_ids

    def _pending_entry_already_filled(self, item: dict, symbol: str) -> bool:
        if not isinstance(item, dict):
            return False
        if str(item.get("status") or "").upper() in ("FILLED_UNPROTECTED", "FILLED", "DONE"):
            return True
        oid = str(item.get("entry_order_id") or item.get("groww_order_id") or "").strip()
        if oid and self._entry_order_already_closed(oid):
            return True
        rec = self._get_active_trade_record(symbol) or {}
        if not rec:
            return False
        remaining = int(self._owned_remaining_qty(rec) or 0)
        if remaining <= 0:
            return False
        known = {str(x or "").strip() for x in list(rec.get("entry_order_ids") or [])}
        known.add(str(rec.get("entry_order_id") or "").strip())
        if oid and oid in known:
            return True
        channel = int(item.get("signal_channel_id") or (item.get("trade_data") or {}).get("signal_channel_id") or 0)
        return self.has_open_slice(channel, symbol)

    def _retry_protection_for_symbol(self, symbol: str, trade_data: dict | None = None) -> str:
        fallback = self._pf_find(symbol)
        if fallback:
            return self._pf_summary(fallback)
        rec = self._get_active_trade_record(symbol) or {}
        if not rec:
            return f"ℹ️ {symbol}: fill already recorded; no local trade to protect."
        oco_ids = self._oco_ids_from_record(rec)
        if oco_ids:
            return f"ℹ️ {symbol}: entry already filled and OCO is attached."
        td = dict(trade_data or {})
        if td.get("split_signal_id"):
            merge_entry_data(td)
        if float(self._num_or(td.get("stop_loss"), rec.get("stop_loss")) or 0) <= 0:
            return f"ℹ️ {symbol}: entry already filled; SL is 0 so OCO is not required."
        if not self.client:
            return f"⚠️ {symbol}: entry filled but Groww client is unavailable for OCO retry."
        pos, pos_qty = self._get_open_position_for_symbol(symbol, product=self._record_product(rec))
        if pos_qty <= 0:
            return f"ℹ️ {symbol}: entry fill is closed on broker; skipped OCO retry."
        try:
            repaired, alert = self._rearm_oco_for_open_position(symbol, rec, pos or {}, force=True)
        except Exception as e:
            logger.warning(f"[STAGE 4] OCO retry failed for {symbol}: {e}")
            return f"⚠️ {symbol}: entry filled, OCO retry failed ({e}). Position is unprotected."
        if repaired:
            return f"🛡️ {symbol}: entry already filled; OCO re-armed."
        return f"⚠️ {symbol}: entry filled, OCO still missing. {alert or 'Retry REARM.'}"

    def _retry_unprotected_open_trades(self) -> list[str]:
        notes: list[str] = []
        if self.client is None or not self.place_entry_orders:
            return notes
        fallback_states = self._pf_all()
        for symbol, raw in list((self._load_active_trades() or {}).items()):
            if symbol in fallback_states:
                continue
            rec = self._normalize_active_trade_record(raw)
            if self._owned_remaining_qty(rec) <= 0:
                continue
            if self._oco_ids_from_record(rec):
                continue
            sl = float(self._num_or(rec.get("sl_true"), rec.get("stop_loss")) or 0)
            tgt = float(self._num_or(rec.get("target"), 0) or 0)
            if sl <= 0 or tgt <= 0:
                continue
            broker = broker_symbol(symbol)
            pos, pos_qty = self._get_open_position_for_symbol(broker, product=self._record_product(rec))
            if pos_qty <= 0:
                continue
            note = self._retry_protection_for_symbol(
                broker,
                {
                    "stop_loss": sl,
                    "target": tgt,
                    "targets": rec.get("signal_targets") or [tgt],
                    "quantity": self._owned_remaining_qty(rec),
                    "action": "BUY",
                },
            )
            if note:
                notes.append(note)
                logger.warning(f"[STAGE 4] Unprotected open trade retry: {note}")
        return notes

    @staticmethod
    def _is_breakout_entry(trade_data: dict | None) -> bool:
        data = trade_data or {}
        style = str(data.get("entry_style") or "").upper().strip()
        if style == "BREAKOUT":
            return True
        blob = " ".join(
            str(data.get(key) or "")
            for key in ("raw_child_text", "raw_parent_text", "source_text")
        )
        if re.search(r"\bWAIT(?:ING)?\s+FOR\s+(?:THE\s+)?TRIGGER\b", blob, re.IGNORECASE):
            return True
        if style == "RANGE":
            return False
        if re.search(
            r"\b\d+(?:\.\d+)?\s*(?:[-–—/]|TO)\s*\d+(?:\.\d+)?\s+RANGE\b",
            blob,
            re.IGNORECASE,
        ):
            return False
        return bool(
            re.search(
                r"\b(?:BUY\s+)?ABOVE\s+\d+(?:\.\d+)?",
                blob,
                re.IGNORECASE,
            )
        )

    def _breakout_entry_bounds(self, trade_data: dict) -> tuple[float, float] | None:
        low = self._range_low(trade_data)
        if low is None or low <= 0:
            return None
        buffer_pts = float(getattr(Config, "ENTRY_BREAKOUT_BUFFER_PTS", 2.0) or 0.0)
        return float(low), float(low) + max(0.0, buffer_pts)

    @classmethod
    def _first_target_price(cls, trade_data: dict) -> float:
        targets = cls._signal_targets(trade_data)
        if targets:
            return float(targets[0] or 0.0)
        return 0.0

    @classmethod
    def _buy_past_first_target(cls, trade_data: dict, ltp: float) -> bool:
        t1 = cls._first_target_price(trade_data)
        try:
            price = float(ltp or 0.0)
        except (TypeError, ValueError):
            return False
        return t1 > 0 and price >= t1

    def _t1_reward_too_thin(self, trade_data: dict, ltp: float) -> bool:
        if (trade_data.get("action") or "BUY").upper() != "BUY" or trade_data.get("spread_leg"):
            return False
        t1 = self._first_target_price(trade_data)
        try:
            price = float(ltp or 0.0)
        except (TypeError, ValueError):
            return False
        if t1 <= 0 or price <= 0 or price >= t1:
            return False
        reward = t1 - price
        min_pts = float(getattr(Config, "ENTRY_MIN_T1_REWARD_PTS", 8.0) or 0.0)
        if t1 < 250:
            min_pts = min(min_pts, 4.0) if min_pts > 0 else 0.0
        if min_pts > 0 and reward <= min_pts + 1e-9:
            return True
        return False

    def _breakout_clear_to_enter(self, trade_data: dict, ltp: float) -> bool:
        bounds = self._breakout_entry_bounds(trade_data)
        if not bounds:
            return False
        trigger, _cap = bounds
        price = float(ltp or 0.0)
        if price < float(trigger):
            return False
        if self._buy_past_first_target(trade_data, price) or self._t1_reward_too_thin(trade_data, price):
            return False
        chase = float(getattr(Config, "ENTRY_BREAKOUT_CHASE_PTS", 5.0) or 0.0)
        high = float(
            trade_data.get("breakout_band_high")
            or self._range_high(trade_data)
            or trigger
        )
        ceiling = max(float(trigger), high) + max(chase, 0.0)
        if trade_data.get("channel_active") or trade_data.get("breakout_confirmed"):
            return True
        if trade_data.get("hold_for_active") and price > ceiling:
            return False
        return price <= ceiling

    @staticmethod
    def _buy_at_or_below_stop(trade_data: dict, ltp: float) -> bool:
        if (trade_data.get("action") or "BUY").upper() != "BUY" or trade_data.get("spread_leg"):
            return False
        try:
            stop = float(trade_data.get("stop_loss") or 0.0)
            price = float(ltp or 0.0)
        except (TypeError, ValueError):
            return False
        return stop > 0 and 0 < price <= stop

    def _hold_as_breakout_below_stop(self, trade_data: dict, symbol: str, ltp: float) -> bool:
        """Turn a BUY priced at or below its stop into a wait-for-trigger entry."""
        low = float(self._range_low(trade_data) or 0.0)
        stop = float(trade_data.get("stop_loss") or 0.0)
        if low <= stop:
            return False
        trade_data["entry_style"] = "BREAKOUT"
        trade_data.pop("limit_price_override", None)
        trigger, cap = self._breakout_entry_bounds(trade_data)
        trade_data["entry_range"] = [trigger, cap]
        trade_data["buy_range_min"] = trigger
        trade_data["buy_range_max"] = cap
        logger.info(
            f"[STAGE 4] {symbol}: LTP {ltp} is at/below SL {stop}; holding as a breakout at {trigger}."
        )
        return True

    def _ltp_ready_for_entry(self, trade_data: dict, ltp: float) -> bool:
        if not ltp:
            return False
        if self._buy_at_or_below_stop(trade_data, ltp):
            return False
        action = (trade_data.get("action") or "BUY").upper()
        if action == "BUY" and self._is_breakout_entry(trade_data):
            return self._breakout_clear_to_enter(trade_data, float(ltp))
        if action == "BUY" and self._t1_reward_too_thin(trade_data, float(ltp)):
            return False
        if action == "BUY" and trade_data.get("pullback_wait"):
            high = float(self._range_high(trade_data) or 0.0)
            cap = high + max(0.0, float(getattr(Config, "ENTRY_BREAKOUT_BUFFER_PTS", 2.0) or 0.0))
            return high > 0 and float(self._range_low(trade_data) or 0.0) <= float(ltp) <= cap
        return self._ltp_in_range(trade_data, ltp)

    def pending_needs_fast_poll(self) -> bool:
        for item in self._load_pending():
            if not isinstance(item, dict):
                continue
            td = item.get("trade_data") if isinstance(item.get("trade_data"), dict) else {}
            if self._is_breakout_entry(td):
                return True
            if item.get("kind") == "limit_single":
                # Notice fills and finish unconfirmed cancellations promptly.
                try:
                    fresh = time.time() - float(item.get("created_at") or 0) < 60
                except (TypeError, ValueError):
                    fresh = False
                if fresh or item.get("cancel_requested") or item.get("marketable"):
                    return True
            if item.get("kind") == "spread":
                for leg in item.get("legs") or []:
                    if isinstance(leg, dict) and self._is_breakout_entry(leg):
                        return True
        return False

    def _pending_wait_reason(self, trade_data: dict, ltp: float, low, high) -> str:
        if (trade_data.get("action") or "BUY").upper() == "BUY" and self._is_breakout_entry(trade_data):
            bounds = self._breakout_entry_bounds(trade_data)
            trigger = bounds[0] if bounds else low
            if trade_data.get("hold_for_active") and not trade_data.get("channel_active"):
                return f"waiting for Active / clear breakout at {trigger} (LTP={ltp})"
            if float(ltp or 0) > float(trigger or 0):
                return f"waiting for pullback toward trigger {trigger} (LTP={ltp})"
            return f"waiting for trigger {trigger} (LTP={ltp})"
        if trade_data.get("pullback_wait"):
            return f"waiting for pullback to {low}-{high} (LTP={ltp})"
        if self._t1_reward_too_thin(trade_data, float(ltp or 0.0)):
            t1 = self._first_target_price(trade_data)
            return f"waiting for pullback; T1 {t1} is too close to LTP={ltp}"
        return f"LTP={ltp} not in range {low}-{high} — still waiting"

    def _pending_skip_reason(self, trade_data: dict, symbol: str, ltp: float) -> str | None:
        if (trade_data.get("action") or "BUY").upper() != "BUY":
            return None
        if not self._buy_past_first_target(trade_data, float(ltp or 0.0)):
            return None
        t1 = self._first_target_price(trade_data)
        kind = "breakout printed, " if self._is_breakout_entry(trade_data) else ""
        return (
            f"⏭️ SKIP BUY {symbol}: {kind}LTP={float(ltp):.2f} "
            f"already at/above T1={t1:.2f}."
        )

    def _index_weekly_symbol_for_current_week(self, symbol: str) -> str | None:
        parsed = self._parse_option_symbol_parts(symbol)
        if not parsed:
            return None
        underlying = str(parsed.get("underlying") or "").upper()
        if underlying not in self.INDEX_UNDERLYINGS:
            return None
        weekday = {
            "NIFTY": 1,
            "FINNIFTY": 1,
            "MIDCPNIFTY": 0,
            "BANKNIFTY": 3,
            "SENSEX": 3,
            "BANKEX": 0,
        }.get(underlying, 3)
        now = datetime.datetime.now(pytz.timezone("Asia/Kolkata"))
        days_ahead = (weekday - now.date().weekday()) % 7
        if days_ahead == 0 and now.hour >= 15:
            days_ahead = 7
        expiry = now.date() + datetime.timedelta(days=days_ahead)
        return build_index_weekly_symbol(
            underlying,
            str(expiry.year)[-2:],
            int(expiry.month),
            int(expiry.day),
            str(parsed.get("strike") or ""),
            str(parsed.get("option_type") or ""),
        )

    def _maybe_correct_index_series_from_ltp(
        self,
        trade_data: dict,
        exchange: str,
        found_symbol: str,
        segment: str,
        ltp: float,
    ) -> tuple[str, str, str, float]:
        """If a monthly index quote is far from the signal, retry this week's weekly."""
        if (trade_data.get("action") or "BUY").upper() != "BUY":
            return exchange, found_symbol, segment, ltp
        parsed = self._parse_option_symbol_parts(found_symbol)
        if not parsed or parsed.get("day") is not None:
            return exchange, found_symbol, segment, ltp
        try:
            high = float(trade_data.get("buy_range_max") or (trade_data.get("entry_range") or [0, 0])[1] or 0)
        except (TypeError, ValueError, IndexError):
            high = 0.0
        if high <= 0 or float(ltp or 0) < high * 1.8:
            return exchange, found_symbol, segment, ltp
        weekly = self._index_weekly_symbol_for_current_week(found_symbol)
        if not weekly or weekly.upper() == str(found_symbol).upper():
            return exchange, found_symbol, segment, ltp
        probe = dict(trade_data)
        probe["stock"] = weekly
        probe["trading_symbol"] = weekly
        probe["expiry_format"] = "weekly"
        resolved = self._resolve_option_instrument(probe)
        if not resolved or not resolved[0]:
            return exchange, found_symbol, segment, ltp
        w_ex, w_sym, w_seg, _inst = resolved
        w_ltp = self._fetch_ltp(w_ex, w_sym, w_seg)
        if w_ltp <= 0:
            return exchange, found_symbol, segment, ltp
        if abs(float(w_ltp) - high) + 1e-9 < abs(float(ltp) - high):
            logger.warning(
                f"[STAGE 4] LTP series mismatch: {found_symbol} LTP={ltp} vs entry {high}; "
                f"switching to weekly {w_sym} LTP={w_ltp}."
            )
            trade_data["stock"] = w_sym
            trade_data["trading_symbol"] = w_sym
            trade_data["expiry_format"] = "weekly"
            return w_ex, w_sym, w_seg, float(w_ltp)
        return exchange, found_symbol, segment, ltp

    @staticmethod
    def _pending_item_channel(item: dict) -> int:
        try:
            return int(item.get("signal_channel_id") or (item.get("trade_data") or {}).get("signal_channel_id") or 0)
        except (TypeError, ValueError):
            return 0

    def _store_pending_item(self, item: dict | None, key: str) -> None:
        """Replace one queued item, or remove it when item is None."""
        if not key:
            return
        with self._pending_lock:
            current = self._load_pending()
            out = []
            for row in current:
                if isinstance(row, dict) and str(row.get("id") or "") == key:
                    if item is not None:
                        out.append(item)
                    continue
                out.append(row)
            self._save_pending(out)

    def _current_pending_item(self, item: dict) -> dict | None:
        key = str(item.get("id") or "")
        if not key:
            return item
        for row in self._load_pending():
            if isinstance(row, dict) and str(row.get("id") or "") == key:
                return row
        return None

    def _adopt_limit_fill(self, item: dict, payload: dict | None = None) -> str:
        """Record and protect the executed part of a queued limit entry."""
        td = copy.deepcopy(item.get("trade_data") or {})
        merge_entry_data(td)
        oid = str(item.get("groww_order_id") or "")
        if payload is not None and not self._order_status_filled(payload):
            partial = self._order_filled_qty(payload)
            if partial > 0:
                td["quantity"] = partial
                td["partial_limit_fill"] = True
        previous = self.current_signal_channel()
        channel = self._pending_item_channel(item)
        if channel:
            self.bind_signal_channel(channel)
        try:
            exchange = item.get("exchange") or "NSE"
            return self._after_limit_order_filled(
                td, exchange, item.get("trading_symbol") or td.get("trading_symbol"),
                item.get("segment"), entry_order_id=oid,
            )
        finally:
            self.bind_signal_channel(previous)

    @staticmethod
    def _pending_from_previous_day(item: dict) -> bool:
        try:
            created = float(item.get("created_at") or 0)
        except (TypeError, ValueError):
            return False
        if created <= 0:
            return False
        ist = pytz.timezone("Asia/Kolkata")
        return datetime.datetime.fromtimestamp(created, ist).date() < datetime.datetime.now(ist).date()

    def _cancel_pending_limit_order(self, item: dict, reason: str = "", *, defer_fill: bool = False) -> tuple[str, str]:
        """Cancel a queued limit and confirm the result with the broker.

        Returns ("cancelled" | "filled" | "unconfirmed", message). A fill is recorded
        and protected. On "unconfirmed" the item is marked so the watcher retries;
        the caller must keep it queued.
        """
        if not isinstance(item, dict) or item.get("kind") != "limit_single":
            return "cancelled", ""
        if not self.place_entry_orders:
            return "cancelled", ""
        oid = item.get("groww_order_id")
        seg = item.get("segment")
        if not (oid and seg) or (not self.client and getattr(self, "dry_run", False)):
            return "cancelled", ""
        label = self._pending_item_display_symbol(item) or "pending entry"
        state = {"payload": {}, "error": ""}

        def read() -> bool:
            try:
                state["payload"] = self._read_order_payload(seg, oid)
            except Exception as e:
                state["payload"] = {}
                state["error"] = str(e)
                return False
            if state["payload"]:
                state["seen"] = True
            return self._walk_order_status(state["payload"]) is not None

        settled = False
        if self.client:
            settled = read()
            if not settled:
                first_error = state["error"]
                cancel_error = ""
                try:
                    self.client.cancel_order(groww_order_id=oid, segment=seg)
                except Exception as ce:
                    cancel_error = str(ce)
                    logger.warning(f"[PENDING] Cancel {label} order {oid} on {reason or 'clear'} failed: {ce}")
                state["error"] = ""
                if cancel_error or first_error:
                    settled = read()
                else:
                    settled = wait_for_broker(read)
                state["error"] = state["error"] or cancel_error
        else:
            state["error"] = "Groww client unavailable"

        payload = state["payload"]
        if settled:
            payload = self._with_partial_fill(seg, oid, payload)
            filled = self._order_status_filled(payload) or self._order_filled_qty(payload) > 0
            if not filled:
                item.pop("cancel_requested", None)
                return "cancelled", ""
            if defer_fill:
                item["cancel_requested"] = item.get("cancel_requested") or (reason or "cancel")
                return "unconfirmed", ""
            try:
                msg = self._adopt_limit_fill(item, payload)
            except Exception as e:
                logger.error(f"[PENDING] Could not record fill of {label} order {oid}: {e}", exc_info=True)
                state["error"] = str(e)
            else:
                logger.warning(f"[PENDING] {label} order {oid} filled before cancel ({reason or 'clear'}).")
                return "filled", (
                    f"⚠️ {label}: limit order {oid} had already filled before it could be cancelled"
                    + (f" ({reason})" if reason else "") + f". Recorded the position.\n{msg}"
                )
        elif self.client and self._pending_from_previous_day(item) and (
            self._is_stale_oco_error(state["error"]) or (state["error"] and not state.get("seen"))
        ):
            logger.warning(f"[PENDING] Dropping expired DAY order {oid} for {label}: {state['error']}")
            return "cancelled", ""

        item["cancel_requested"] = item.get("cancel_requested") or (reason or "cancel")
        body = self._order_payload(payload)
        detail = state["error"] or str(body.get("order_status") or body.get("status") or "unknown status")
        logger.warning(f"[PENDING] Cancellation unconfirmed for {label} order {oid}: {detail}")
        return "unconfirmed", (
            f"⚠️ {label}: cancellation of limit order {oid} is not confirmed ({detail}). "
            "The bot will keep checking and will protect any fill."
        )

    @serialized_protection
    def cancel_pending_entries_for_symbol(
        self,
        symbol: str,
        reason: str = "",
        channel_id: int = 0,
    ) -> list[str]:
        """Cancel queued/limit BUY entries for a contract (T1 done / target hit / avoid)."""
        want = broker_symbol(symbol).upper().strip()
        want_parts = self._parse_option_symbol_parts(want) if want else None
        notes: list[str] = []
        cancelled_ids: set[str] = set()
        want_channel = int(channel_id or 0)
        snapshot = [item for item in self._load_pending() if isinstance(item, dict)]
        for item in snapshot:
            if want_channel:
                try:
                    item_channel = int(
                        item.get("signal_channel_id")
                        or (item.get("trade_data") or {}).get("signal_channel_id")
                        or 0
                    )
                except (TypeError, ValueError):
                    item_channel = 0
                if item_channel not in (0, want_channel):
                    continue
            psym = broker_symbol(self._pending_item_display_symbol(item) or "").upper()
            matched = bool(want) and (
                self._same_channel_contract(psym, want)
                or (want_parts and self._parse_option_symbol_parts(psym) and (
                    str((self._parse_option_symbol_parts(psym) or {}).get("underlying") or "")
                    == str(want_parts.get("underlying") or "")
                    and str((self._parse_option_symbol_parts(psym) or {}).get("strike") or "")
                    == str(want_parts.get("strike") or "")
                    and str((self._parse_option_symbol_parts(psym) or {}).get("option_type") or "")
                    == str(want_parts.get("option_type") or "")
                ))
            )
            if not matched:
                continue
            kid = str(item.get("id") or "")
            # Reconcile removes the closed record after this call, so let the watcher adopt fills.
            defer = reason == "RECONCILE_FLAT"
            item.pop("hold_for_trigger", None)
            outcome, note = self._cancel_pending_limit_order(item, reason=reason or "T1", defer_fill=defer)
            if outcome == "unconfirmed":
                self._store_pending_item(item, kid)
                if note:
                    notes.append(note)
                    if reason in ("EXIT_ALL", "RECONCILE_FLAT"):
                        self._pf_alert({}, note)
                continue
            if outcome == "filled":
                self._store_pending_item(None, kid)
                notes.append(note)
                if reason == "EXIT_ALL":
                    self._pf_alert({}, note)
                continue
            if kid:
                cancelled_ids.add(kid)
            label = psym or want or "pending entry"
            notes.append(
                f"⌛ Cancelled pending entry for {label}"
                + (f" ({reason})." if reason else ".")
            )
            logger.info(f"[PENDING] Cancelled {label} reason={reason or 'T1/RECONCILE'}")
        if cancelled_ids:
            with self._pending_lock:
                current = self._load_pending()
                kept = [
                    item for item in current
                    if not (isinstance(item, dict) and str(item.get("id") or "") in cancelled_ids)
                ]
                self._save_pending(kept)
        return notes

    def _lookup_key(self, symbol: str, trades: dict | None = None) -> str | None:
        text = str(symbol or "")
        book = trades if trades is not None else self._load_active_trades()
        if text in book:
            return text
        channel = self.current_signal_channel()
        if channel:
            key = book_key(channel, text)
            if key in book:
                return key
        broker = broker_symbol(text)
        matches = [key for key in book if self._same_channel_contract(key, broker)]
        if channel:
            channel_matches = [
                key for key in matches
                if not is_book_key(key) or channel_id_of(key) in (0, channel)
            ]
            if len(channel_matches) == 1:
                return channel_matches[0]
            exact = [key for key in channel_matches if is_book_key(key) and channel_id_of(key) == channel]
            if len(exact) == 1:
                return exact[0]
            matches = channel_matches
        if len(matches) == 1:
            return matches[0]
        return None

    def has_open_slice(self, channel_id: int, symbol: str) -> bool:
        key = book_key(int(channel_id or 0), symbol)
        trades = self._load_active_trades()
        if key in trades:
            return True
        broker = broker_symbol(symbol)
        for existing, raw in trades.items():
            if not self._same_channel_contract(existing, broker):
                continue
            if is_book_key(existing) and channel_id_of(existing) in (0, int(channel_id or 0)):
                return True
            if not is_book_key(existing):
                rec_channel = 0
                if isinstance(raw, dict):
                    try:
                        rec_channel = int(raw.get("signal_channel_id") or 0)
                    except (TypeError, ValueError):
                        rec_channel = 0
                if rec_channel in (0, int(channel_id or 0)):
                    return True
        return False

    def channel_has_open_or_pending(self, channel_id: int) -> bool:
        cid = int(channel_id or 0)
        for key, raw in self._load_active_trades().items():
            if is_book_key(key) and channel_id_of(key) == cid:
                return True
            if isinstance(raw, dict) and int(raw.get("signal_channel_id") or 0) == cid:
                return True
        for item in self._load_pending():
            if not isinstance(item, dict):
                continue
            try:
                item_channel = int(item.get("signal_channel_id") or 0)
            except (TypeError, ValueError):
                item_channel = 0
            if item_channel == cid:
                return True
        return False

    def _load_active_trades(self) -> dict:
        return db.get_active_trades(account_id=self.account_id)

    def _upsert_slice(self, key: str, rec: dict) -> None:
        payload = self._normalize_active_trade_record(rec)
        if is_book_key(key):
            channel = channel_id_of(key)
            symbol = broker_symbol(key)
        else:
            try:
                channel = int(payload.get("signal_channel_id") or self.current_signal_channel() or 0)
            except (TypeError, ValueError):
                channel = self.current_signal_channel()
            symbol = broker_symbol(key)
        payload["signal_channel_id"] = int(channel)
        payload["trading_symbol"] = symbol
        db.upsert_active_trade(symbol, payload, self.account_id, channel_id=int(channel))

    def _delete_slice(self, key: str) -> None:
        if is_book_key(key):
            channel = channel_id_of(key)
            symbol = broker_symbol(key)
        else:
            channel = self.current_signal_channel()
            symbol = broker_symbol(key)
        db.delete_active_trade(symbol, self.account_id, channel_id=int(channel))

    def _commit_reconciled_book(self, previous: dict, updated: dict) -> None:
        """Write reconciled slices without deleting a row this pass did not load."""
        for key, rec in updated.items():
            self._upsert_slice(key, rec if isinstance(rec, dict) else {"smart_order_id": str(rec or "")})
        for key in previous:
            if key not in updated:
                self._delete_slice(key)

    def _resolved_storage_key(self, key: str, rec: dict) -> str:
        payload = self._normalize_active_trade_record(rec)
        if is_book_key(key):
            return book_key(channel_id_of(key), broker_symbol(key))
        try:
            channel = int(payload.get("signal_channel_id") or self.current_signal_channel() or 0)
        except (TypeError, ValueError):
            channel = self.current_signal_channel()
        return book_key(channel, key)

    def _save_all_trades(self, trades_dict: dict) -> None:
        """Replace this account's book with the given slices."""
        existing = self._load_active_trades()
        kept: set[str] = set()
        for key, rec in (trades_dict or {}).items():
            payload = rec if isinstance(rec, dict) else {"smart_order_id": str(rec or "")}
            self._upsert_slice(str(key), payload)
            kept.add(self._resolved_storage_key(str(key), payload))
        for key in existing:
            if key not in kept:
                self._delete_slice(key)

    @staticmethod
    def _normalize_active_trade_record(record) -> dict:
        """
        Backward-compatible active-trade schema:
        - Legacy: "SYMBOL": "smart_order_id"
        - New:    "SYMBOL": {"smart_order_id": "...", "stop_loss": x, "target": y}
        """
        if isinstance(record, dict):
            out = dict(record)
            out["smart_order_id"] = str(out.get("smart_order_id") or out.get("order_id") or "")
            legs = out.get("oco_legs")
            norm_legs = []
            if isinstance(legs, list):
                for item in legs:
                    if not isinstance(item, dict):
                        continue
                    oid = str(item.get("smart_order_id") or item.get("order_id") or "")
                    if not oid:
                        continue
                    try:
                        qty = int(float(item.get("qty") or 0))
                    except Exception:
                        qty = 0
                    try:
                        tgt_sig = float(item.get("target_signal") or 0)
                    except Exception:
                        tgt_sig = 0.0
                    try:
                        tgt_b = float(item.get("target_broker") or 0)
                    except Exception:
                        tgt_b = 0.0
                    norm_legs.append(
                        {
                            "smart_order_id": oid,
                            "qty": max(0, qty),
                            "target_signal": tgt_sig,
                            "target_broker": tgt_b,
                            "target_index": int(item.get("target_index") or 0),
                            "status": str(item.get("status") or "ACTIVE").upper(),
                            "target_order_id": str(item.get("target_order_id") or ""),
                            "stop_order_id": str(item.get("stop_order_id") or ""),
                        }
                    )
            if norm_legs:
                out["oco_legs"] = norm_legs
                if not out.get("smart_order_id"):
                    out["smart_order_id"] = str(norm_legs[0].get("smart_order_id") or "")
                inferred = []
                for leg in sorted(norm_legs, key=lambda x: int(x.get("target_index") or 0)):
                    try:
                        t = float(leg.get("target_signal") or 0)
                    except Exception:
                        t = 0.0
                    if t > 0 and t not in inferred:
                        inferred.append(t)
                existing_targets = []
                raw_existing = out.get("signal_targets")
                if isinstance(raw_existing, list):
                    for item in raw_existing:
                        try:
                            tv = float(item)
                        except Exception:
                            continue
                        if tv > 0 and tv not in existing_targets:
                            existing_targets.append(tv)
                # A 1-lot runner has one live OCO on the last target. Keep the
                # original T1/T2/T3 ladder so later locks can still see T1.
                if existing_targets:
                    out["signal_targets"] = existing_targets[:4]
                elif inferred:
                    out["signal_targets"] = inferred[:4]
            # Durable logical-leg protection plan (backward-compatible migration from oco_legs).
            raw_plan_legs = out.get("protection_plan_legs")
            norm_plan_legs: list[dict] = []
            if isinstance(raw_plan_legs, list):
                for i, item in enumerate(raw_plan_legs):
                    if not isinstance(item, dict):
                        continue
                    logical_leg_id = str(item.get("logical_leg_id") or f"L{i+1}")
                    try:
                        alloc_qty = max(0, int(float(item.get("allocated_qty") or item.get("qty") or 0)))
                    except Exception:
                        alloc_qty = 0
                    try:
                        t_idx = int(float(item.get("target_index") or (i + 1)))
                    except Exception:
                        t_idx = i + 1
                    try:
                        ts_orig = float(item.get("target_signal_original") or item.get("target_signal") or 0.0)
                    except Exception:
                        ts_orig = 0.0
                    try:
                        ts_cur = float(item.get("target_signal_current") or ts_orig or 0.0)
                    except Exception:
                        ts_cur = ts_orig
                    try:
                        tb_cur = float(item.get("target_broker_current") or item.get("target_broker") or 0.0)
                    except Exception:
                        tb_cur = 0.0
                    try:
                        sl_cur = float(item.get("sl_true_current") or out.get("sl_true") or out.get("stop_loss") or 0.0)
                    except Exception:
                        sl_cur = 0.0
                    leg_state = str(item.get("leg_state") or item.get("status") or "ACTIVE").upper().strip() or "ACTIVE"
                    cur_sid = str(item.get("current_smart_order_id") or item.get("smart_order_id") or "")
                    prev_ids = item.get("prior_smart_order_ids")
                    norm_prev_ids: list[str] = []
                    if isinstance(prev_ids, list):
                        for pv in prev_ids:
                            sid = str(pv or "").strip()
                            if sid and sid not in norm_prev_ids:
                                norm_prev_ids.append(sid)
                    norm_plan_legs.append(
                        {
                            "logical_leg_id": logical_leg_id,
                            "target_index": max(1, t_idx),
                            "allocated_qty": alloc_qty,
                            "target_signal_original": ts_orig,
                            "target_signal_current": ts_cur if ts_cur > 0 else ts_orig,
                            "target_broker_current": tb_cur,
                            "sl_true_current": sl_cur,
                            "leg_state": leg_state,
                            "current_smart_order_id": cur_sid,
                            "prior_smart_order_ids": norm_prev_ids,
                            "last_broker_sync_at": str(item.get("last_broker_sync_at") or ""),
                        }
                    )
            if not norm_plan_legs and norm_legs:
                # Migration path: initialize logical plan from existing oco_legs.
                for i, leg in enumerate(sorted(norm_legs, key=lambda x: int(x.get("target_index") or 0))):
                    t_idx = int(leg.get("target_index") or (i + 1))
                    status = str(leg.get("status") or "ACTIVE").upper().strip() or "ACTIVE"
                    norm_plan_legs.append(
                        {
                            "logical_leg_id": f"L{t_idx}",
                            "target_index": max(1, t_idx),
                            "allocated_qty": max(0, int(leg.get("qty") or 0)),
                            "target_signal_original": float(leg.get("target_signal") or 0.0),
                            "target_signal_current": float(leg.get("target_signal") or 0.0),
                            "target_broker_current": float(leg.get("target_broker") or 0.0),
                            "sl_true_current": float(out.get("sl_true") or out.get("stop_loss") or 0.0),
                            "leg_state": ("ACTIVE" if status in ("ACTIVE", "TARGET_ONLY", "SL_ONLY", "BROKEN", "STALE") else status),
                            "current_smart_order_id": str(leg.get("smart_order_id") or ""),
                            "prior_smart_order_ids": [],
                            "last_broker_sync_at": "",
                        }
                    )
            if norm_plan_legs:
                norm_plan_legs.sort(key=lambda x: int(x.get("target_index") or 0))
                out["protection_plan_legs"] = norm_plan_legs
            if "protection_plan_version" in out:
                try:
                    out["protection_plan_version"] = max(1, int(float(out.get("protection_plan_version") or 1)))
                except Exception:
                    out["protection_plan_version"] = 1
            elif norm_plan_legs:
                out["protection_plan_version"] = 1
            if "protection_integrity" in out and out.get("protection_integrity") is not None:
                out["protection_integrity"] = str(out.get("protection_integrity") or "HEALTHY").upper().strip() or "HEALTHY"
            elif norm_plan_legs:
                out["protection_integrity"] = "HEALTHY"
            if "protection_materialized_at" in out and out.get("protection_materialized_at") is not None:
                out["protection_materialized_at"] = str(out.get("protection_materialized_at") or "")
            if "stop_loss" in out:
                try:
                    out["stop_loss"] = float(out.get("stop_loss") or 0)
                except Exception:
                    out["stop_loss"] = 0.0
            if "target" in out:
                try:
                    out["target"] = float(out.get("target") or 0)
                except Exception:
                    out["target"] = 0.0
            raw_targets = out.get("signal_targets")
            norm_targets = []
            if isinstance(raw_targets, list):
                for t in raw_targets:
                    try:
                        tv = float(t)
                    except Exception:
                        continue
                    if tv > 0:
                        norm_targets.append(tv)
            if norm_targets:
                out["signal_targets"] = norm_targets[:4]
            elif float(out.get("target") or 0) > 0:
                out["signal_targets"] = [float(out.get("target") or 0)]
            stage = str(out.get("sl_progress_stage") or "").upper().strip()
            out["sl_progress_stage"] = stage if stage in Trader._SL_PROGRESS_STAGES else "NONE"
            for k in ("sl_true",):
                if k in out:
                    try:
                        out[k] = float(out.get(k) or 0)
                    except Exception:
                        out[k] = 0.0
            for k in ("entry_avg_price", "runner_peak_ltp"):
                if k in out:
                    try:
                        out[k] = float(out.get(k) or 0)
                    except Exception:
                        out[k] = 0.0
            for k in ("entry_qty", "lot_size", "remaining_qty"):
                if k in out:
                    try:
                        out[k] = int(float(out.get(k) or 0))
                    except Exception:
                        out[k] = 0
            out["product"] = (
                str(out.get("product") or Trader.DEFAULT_PRODUCT).upper().strip()
                or Trader.DEFAULT_PRODUCT
            )
            for k in ("entry_side", "opened_at_ist", "entry_order_id", "spread_group_id"):
                if k in out and out.get(k) is not None:
                    out[k] = str(out.get(k) or "")
            for k in ("vol_sl_drop_done_for", "vol_sl_rearm_done_for"):
                if k in out and out.get(k) is not None:
                    out[k] = str(out.get(k) or "").strip()
            if "exit_in_progress" in out:
                v = out.get("exit_in_progress")
                if isinstance(v, bool):
                    out["exit_in_progress"] = v
                else:
                    sv = str(v or "").strip().lower()
                    out["exit_in_progress"] = sv in ("1", "true", "yes", "y", "on")
            if "exit_started_at" in out:
                try:
                    out["exit_started_at"] = float(out.get("exit_started_at") or 0)
                except Exception:
                    out["exit_started_at"] = 0.0
            if "exit_lock_id" in out and out.get("exit_lock_id") is not None:
                out["exit_lock_id"] = str(out.get("exit_lock_id") or "")
            if "exit_reason" in out and out.get("exit_reason") is not None:
                out["exit_reason"] = str(out.get("exit_reason") or "")
            stored_fsm = str(out.get("fsm_state") or "").upper().strip()
            if stored_fsm in ("PENDING", "ACTIVE", "EXITING", "CLOSED"):
                out["fsm_state"] = stored_fsm
            elif out.get("exit_in_progress"):
                out["fsm_state"] = TradeState.EXITING.value
            elif record_has_fill_evidence(out):
                out["fsm_state"] = TradeState.ACTIVE.value
            # Policy bookkeeping: if sl_true missing, treat current stop_loss as authoritative channel SL.
            st = float(out.get("sl_true") or 0)
            if st <= 0 and float(out.get("stop_loss") or 0) > 0:
                out["sl_true"] = float(out.get("stop_loss") or 0)
            return out
        return {"smart_order_id": str(record or "")}

    def _exit_lock_ttl_seconds(self) -> int:
        cfg_ttl = getattr(Config, "EXIT_LOCK_TTL_SECONDS", self.EXIT_LOCK_TTL_SECONDS)
        try:
            ttl = int(float(cfg_ttl))
        except Exception:
            ttl = int(self.EXIT_LOCK_TTL_SECONDS)
        return max(30, ttl)

    def _get_exit_lock(self, symbol: str) -> dict:
        rec = self._get_active_trade_record(symbol) or {}
        active = bool(rec.get("exit_in_progress"))
        started_at = float(self._num_or(rec.get("exit_started_at"), 0.0))
        lock_id = str(rec.get("exit_lock_id") or "")
        reason = str(rec.get("exit_reason") or "")
        age = max(0.0, time.time() - started_at) if started_at > 0 else 0.0
        ttl = float(self._exit_lock_ttl_seconds())
        stale = bool(active and started_at > 0 and age > ttl)
        return {
            "active": active,
            "stale": stale,
            "lock_id": lock_id,
            "started_at": started_at,
            "age_seconds": age,
            "reason": reason,
        }

    def _set_exit_lock(self, symbol: str, *, lock_id: str, reason: str = "") -> None:
        trades = self._load_active_trades()
        key = self._lookup_key(symbol, trades)
        if key is None:
            return
        rec = self._normalize_active_trade_record(trades.get(key))
        rec["exit_in_progress"] = True
        rec["exit_lock_id"] = str(lock_id or "")
        rec["exit_started_at"] = float(time.time())
        rec["exit_reason"] = str(reason or "")
        rec["fsm_state"] = TradeState.EXITING.value
        self._upsert_slice(key, rec)

    def _clear_exit_lock(self, symbol: str) -> None:
        trades = self._load_active_trades()
        key = self._lookup_key(symbol, trades)
        if key is None:
            return
        rec = self._normalize_active_trade_record(trades.get(key))
        rec["exit_in_progress"] = False
        rec.pop("exit_lock_id", None)
        rec.pop("exit_started_at", None)
        rec.pop("exit_reason", None)
        rec["fsm_state"] = TradeState.ACTIVE.value
        self._upsert_slice(key, rec)

    def _get_active_trade_record(self, symbol: str) -> dict | None:
        trades = self._load_active_trades()
        key = self._lookup_key(symbol, trades)
        if key is None:
            return None
        return self._normalize_active_trade_record(trades.get(key))

    def _save_active_trade(
        self,
        symbol,
        order_id,
        *,
        stop_loss: float | None = None,
        target: float | None = None,
        entry_side: str | None = None,
        entry_qty: int | None = None,
        lot_size: int | None = None,
        entry_avg_price: float | None = None,
        opened_at_ist: str | None = None,
        entry_order_id: str | None = None,
        spread_group_id: str | None = None,
        oco_legs: list[dict] | None = None,
        signal_targets: list[float] | None = None,
        sl_progress_stage: str | None = None,
        protection_plan_legs: list[dict] | None = None,
        remaining_qty: int | None = None,
        product: str | None = None,
    ):
        trades = self._load_active_trades()
        key = self._lookup_key(symbol, trades) or self._storage_key_for_new(symbol)
        split_new_record = key not in trades
        current = self._normalize_active_trade_record(trades.get(key))
        incoming_entry_id = str(entry_order_id or "").strip()
        existing_remaining = int(current.get("remaining_qty") or current.get("entry_qty") or 0)
        if incoming_entry_id and self._entry_order_already_closed(incoming_entry_id) and existing_remaining <= 0:
            logger.warning(
                f"[STAGE 4] Refusing to reopen closed entry {incoming_entry_id} for {broker_symbol(symbol)}."
            )
            return
        oid = str(order_id or "")
        current["smart_order_id"] = oid
        known_entry_ids = []
        for raw_id in list(current.get("entry_order_ids") or []):
            sid = str(raw_id or "").strip()
            if sid and sid not in known_entry_ids:
                known_entry_ids.append(sid)
        prior_entry_id = str(current.get("entry_order_id") or "").strip()
        if prior_entry_id and prior_entry_id not in known_entry_ids:
            known_entry_ids.append(prior_entry_id)
        if (
            incoming_entry_id
            and incoming_entry_id not in known_entry_ids
            and int(current.get("remaining_qty") or current.get("entry_qty") or 0) > 0
            and entry_qty is not None
        ):
            prev_qty = int(current.get("remaining_qty") or current.get("entry_qty") or 0)
            add_qty = max(0, int(entry_qty))
            prev_px = float(current.get("entry_avg_price") or 0.0)
            add_px = float(entry_avg_price or 0.0)
            total_qty = prev_qty + add_qty
            if total_qty > 0 and prev_px > 0 and add_px > 0:
                entry_avg_price = ((prev_px * prev_qty) + (add_px * add_qty)) / total_qty
            entry_qty = total_qty
            remaining_qty = total_qty
            logger.warning(
                f"[STAGE 4] Additional fill for {broker_symbol(symbol)}: "
                f"+{add_qty} on existing {prev_qty}; book qty now {total_qty}."
            )
        if incoming_entry_id and incoming_entry_id not in known_entry_ids:
            known_entry_ids.append(incoming_entry_id)
        if known_entry_ids:
            current["entry_order_ids"] = known_entry_ids
        if stop_loss is not None:
            current["stop_loss"] = float(stop_loss)
            # Fresh protection uses channel SL as the authoritative true SL unless already explicitly tracked.
            if float(current.get("sl_true") or 0) <= 0:
                current["sl_true"] = float(stop_loss)
        if target is not None:
            current["target"] = float(target)
        if entry_side is not None:
            current["entry_side"] = str(entry_side).upper()
        if entry_qty is not None:
            current["entry_qty"] = int(entry_qty)
            # New/updated fill: remaining defaults to full entry unless caller overrides.
            if remaining_qty is None and "remaining_qty" not in current:
                current["remaining_qty"] = int(entry_qty)
        if remaining_qty is not None:
            current["remaining_qty"] = max(0, int(remaining_qty))
        if product is not None:
            current["product"] = str(product or self.DEFAULT_PRODUCT).upper().strip() or self.DEFAULT_PRODUCT
        elif not current.get("product"):
            current["product"] = self.DEFAULT_PRODUCT
        if lot_size is not None:
            current["lot_size"] = int(lot_size)
        if entry_avg_price is not None:
            current["entry_avg_price"] = float(entry_avg_price)
        if opened_at_ist is not None:
            current["opened_at_ist"] = str(opened_at_ist)
            # Stamp a stable parent_trade_id on the active record exactly once,
            # at trade-open time.  Every leg_exit row written for this signal
            # carries the same id so we can group multi-day OCO leg exits by
            # signal in profit reports.
            if not current.get("parent_trade_id"):
                current["parent_trade_id"] = str(uuid.uuid4())[:8]
        if entry_order_id is not None:
            current["entry_order_id"] = str(entry_order_id)
        if spread_group_id is not None:
            current["spread_group_id"] = str(spread_group_id)
        if signal_targets is not None:
            norm_targets = []
            for t in (signal_targets or []):
                try:
                    tv = float(t)
                except Exception:
                    continue
                if tv > 0:
                    norm_targets.append(tv)
            current["signal_targets"] = norm_targets[:4]
        if sl_progress_stage is not None:
            stage = str(sl_progress_stage or "").upper().strip()
            current["sl_progress_stage"] = stage if stage in self._SL_PROGRESS_STAGES else "NONE"
        if oco_legs is not None:
            current["oco_legs"] = []
            for leg in oco_legs:
                if not isinstance(leg, dict):
                    continue
                oid_leg = str(leg.get("smart_order_id") or "")
                if not oid_leg:
                    continue
                current["oco_legs"].append(
                    {
                        "smart_order_id": oid_leg,
                        "qty": int(float(leg.get("qty") or 0)),
                        "target_signal": float(leg.get("target_signal") or 0),
                        "target_broker": float(leg.get("target_broker") or 0),
                        "target_index": int(leg.get("target_index") or 0),
                        "status": str(leg.get("status") or "ACTIVE").upper(),
                        "target_order_id": str(leg.get("target_order_id") or ""),
                        "stop_order_id": str(leg.get("stop_order_id") or ""),
                    }
                )
            if current.get("oco_legs") and not current.get("smart_order_id"):
                current["smart_order_id"] = str(current["oco_legs"][0].get("smart_order_id") or "")
            if protection_plan_legs is None and current.get("oco_legs"):
                inferred_plan: list[dict] = []
                for i, leg in enumerate(self._sorted_oco_legs(current)):
                    t_idx = int(self._num_or(leg.get("target_index"), i + 1))
                    inferred_plan.append(
                        {
                            "logical_leg_id": f"L{t_idx}",
                            "target_index": t_idx,
                            "allocated_qty": int(self._num_or(leg.get("qty"), 0)),
                            "target_signal_original": float(self._num_or(leg.get("target_signal"), 0.0)),
                            "target_signal_current": float(self._num_or(leg.get("target_signal"), 0.0)),
                            "target_broker_current": float(self._num_or(leg.get("target_broker"), 0.0)),
                            "sl_true_current": float(self._num_or(current.get("sl_true"), current.get("stop_loss"))),
                            "leg_state": (
                                "FILLED"
                                if str(leg.get("status") or "").upper() == "FILLED"
                                else "ACTIVE"
                            ),
                            "current_smart_order_id": str(leg.get("smart_order_id") or ""),
                            "prior_smart_order_ids": [],
                            "last_broker_sync_at": "",
                        }
                    )
                current["protection_plan_legs"] = inferred_plan
                current["protection_plan_version"] = max(1, int(self._num_or(current.get("protection_plan_version"), 1)))
                current["protection_integrity"] = str(current.get("protection_integrity") or "HEALTHY").upper()
        if protection_plan_legs is not None:
            norm_plan_legs: list[dict] = []
            for i, leg in enumerate(protection_plan_legs):
                if not isinstance(leg, dict):
                    continue
                logical_leg_id = str(leg.get("logical_leg_id") or f"L{i+1}")
                try:
                    t_idx = int(float(leg.get("target_index") or (i + 1)))
                except Exception:
                    t_idx = i + 1
                try:
                    alloc_qty = max(0, int(float(leg.get("allocated_qty") or leg.get("qty") or 0)))
                except Exception:
                    alloc_qty = 0
                try:
                    ts_orig = float(leg.get("target_signal_original") or leg.get("target_signal") or 0.0)
                except Exception:
                    ts_orig = 0.0
                try:
                    ts_cur = float(leg.get("target_signal_current") or ts_orig or 0.0)
                except Exception:
                    ts_cur = ts_orig
                try:
                    tb_cur = float(leg.get("target_broker_current") or leg.get("target_broker") or 0.0)
                except Exception:
                    tb_cur = 0.0
                try:
                    sl_cur = float(leg.get("sl_true_current") or current.get("sl_true") or current.get("stop_loss") or 0.0)
                except Exception:
                    sl_cur = 0.0
                leg_state = str(leg.get("leg_state") or leg.get("status") or "ACTIVE").upper().strip() or "ACTIVE"
                cur_sid = str(leg.get("current_smart_order_id") or leg.get("smart_order_id") or "")
                prev_ids = leg.get("prior_smart_order_ids")
                norm_prev_ids: list[str] = []
                if isinstance(prev_ids, list):
                    for pv in prev_ids:
                        sid = str(pv or "").strip()
                        if sid and sid not in norm_prev_ids:
                            norm_prev_ids.append(sid)
                norm_plan_legs.append(
                    {
                        "logical_leg_id": logical_leg_id,
                        "target_index": max(1, t_idx),
                        "allocated_qty": alloc_qty,
                        "target_signal_original": ts_orig,
                        "target_signal_current": ts_cur if ts_cur > 0 else ts_orig,
                        "target_broker_current": tb_cur,
                        "sl_true_current": sl_cur,
                        "leg_state": leg_state,
                        "current_smart_order_id": cur_sid,
                        "prior_smart_order_ids": norm_prev_ids,
                        "last_broker_sync_at": str(leg.get("last_broker_sync_at") or ""),
                    }
                )
            norm_plan_legs.sort(key=lambda x: int(x.get("target_index") or 0))
            current["protection_plan_legs"] = norm_plan_legs
            if norm_plan_legs:
                current["protection_plan_version"] = max(1, int(self._num_or(current.get("protection_plan_version"), 1)))
                current["protection_integrity"] = str(current.get("protection_integrity") or "HEALTHY").upper()
                current["protection_materialized_at"] = self._now_ist_iso()
        if oid and oid != self.DRY_RUN_PLACEHOLDER_ORDER_ID:
            current["protection_armed_date"] = self._today_ist_iso()
        # A persisted active-book row is a fill (or dry-run fill), even with SL=0 / no OCO.
        if current.get("exit_in_progress") or str(current.get("fsm_state") or "").upper() == TradeState.EXITING.value:
            current["fsm_state"] = TradeState.EXITING.value
        else:
            current["fsm_state"] = TradeState.ACTIVE.value
        current["signal_channel_id"] = channel_id_of(key) if is_book_key(key) else self.current_signal_channel()
        current["trading_symbol"] = broker_symbol(symbol)
        split_id = current_split_id(self)
        if split_id and (split_new_record or str(current.get("split_signal_id") or "") == split_id):
            current["split_signal_id"] = split_id
            split_levels = get_split_levels(split_id)
            if split_levels and int(current.get("split_applied_version") or 0) < int(split_levels["version"]):
                fill_split_missing(current, split_levels, active=True)
        self._upsert_slice(key, current)

    def _remove_active_trade(self, symbol):
        trades = self._load_active_trades()
        key = self._lookup_key(symbol, trades)
        if key is not None:
            self._delete_slice(key)

    def _get_order_id(self, symbol):
        rec = self._get_active_trade_record(symbol)
        if not rec:
            return None
        return rec.get("smart_order_id")

    @staticmethod
    def _oco_ids_from_record(rec: dict | None) -> list[str]:
        if not rec:
            return []
        ids: list[str] = []
        legs = rec.get("oco_legs")
        if isinstance(legs, list):
            for leg in legs:
                if not isinstance(leg, dict):
                    continue
                oid = str(leg.get("smart_order_id") or "")
                if oid and oid not in ids:
                    ids.append(oid)
        root_id = str(rec.get("smart_order_id") or "")
        if root_id and root_id not in ids:
            ids.append(root_id)
        return ids

    @staticmethod
    def _sorted_oco_legs(rec: dict | None) -> list[dict]:
        legs = (rec or {}).get("oco_legs")
        out: list[dict] = []
        if not isinstance(legs, list):
            return out
        for i, leg in enumerate(legs):
            if not isinstance(leg, dict):
                continue
            row = dict(leg)
            try:
                row["target_index"] = int(float(row.get("target_index") or (i + 1)))
            except Exception:
                row["target_index"] = i + 1
            try:
                row["qty"] = max(0, int(float(row.get("qty") or 0)))
            except Exception:
                row["qty"] = 0
            row["status"] = str(row.get("status") or "ACTIVE").upper().strip() or "ACTIVE"
            out.append(row)
        out.sort(key=lambda x: int(x.get("target_index") or 0))
        return out

    @staticmethod
    def _sorted_protection_plan_legs(rec: dict | None) -> list[dict]:
        legs = (rec or {}).get("protection_plan_legs")
        out: list[dict] = []
        if not isinstance(legs, list):
            return out
        for i, leg in enumerate(legs):
            if not isinstance(leg, dict):
                continue
            row = dict(leg)
            try:
                row["target_index"] = int(float(row.get("target_index") or (i + 1)))
            except Exception:
                row["target_index"] = i + 1
            try:
                row["allocated_qty"] = max(0, int(float(row.get("allocated_qty") or row.get("qty") or 0)))
            except Exception:
                row["allocated_qty"] = 0
            row["logical_leg_id"] = str(row.get("logical_leg_id") or f"L{row['target_index']}")
            row["leg_state"] = str(row.get("leg_state") or row.get("status") or "ACTIVE").upper().strip() or "ACTIVE"
            row["current_smart_order_id"] = str(row.get("current_smart_order_id") or row.get("smart_order_id") or "")
            out.append(row)
        out.sort(key=lambda x: int(x.get("target_index") or 0))
        return out

    def _filled_target_indices(self, rec: dict, open_qty: int) -> set[int]:
        """
        Target indices already exited (T1 hit, etc.) even when broker sync dropped FILLED oco rows.
        """
        rec_norm = self._normalize_active_trade_record(rec or {})
        filled: set[int] = set()
        stage = str(rec_norm.get("sl_progress_stage") or "NONE").upper().strip()
        if stage == "T1_HIT":
            filled.add(1)
        elif stage == "T2_HIT":
            filled.update({1, 2})
        elif stage in ("T3_HIT", "COMPLETE"):
            filled.update({1, 2, 3})

        for leg in self._sorted_oco_legs(rec_norm):
            if str(leg.get("status") or "").upper() == "FILLED":
                idx = int(self._num_or(leg.get("target_index"), 0))
                if idx > 0:
                    filled.add(idx)
        for leg in self._sorted_protection_plan_legs(rec_norm):
            if str(leg.get("leg_state") or "").upper() == "FILLED":
                idx = int(self._num_or(leg.get("target_index"), 0))
                if idx > 0:
                    filled.add(idx)

        open_q = int(abs(open_qty or 0))
        entry_qty = int(self._num_or(rec_norm.get("entry_qty"), 0))
        closed_qty = max(0, entry_qty - open_q) if entry_qty > 0 else 0
        plan = self._sorted_protection_plan_legs(rec_norm)
        if plan:
            plan_sum = sum(max(0, int(self._num_or(pl.get("allocated_qty"), 0))) for pl in plan)
            if closed_qty <= 0 and plan_sum > open_q > 0:
                closed_qty = plan_sum - open_q
            if closed_qty > 0:
                cum = 0
                for pl in plan:
                    alloc = max(0, int(self._num_or(pl.get("allocated_qty"), 0)))
                    if alloc <= 0:
                        continue
                    cum += alloc
                    idx = int(self._num_or(pl.get("target_index"), 0))
                    if idx > 0 and closed_qty >= cum:
                        filled.add(idx)
        elif closed_qty > 0:
            cum = 0
            for leg in self._sorted_oco_legs(rec_norm):
                if str(leg.get("status") or "").upper() in ("CANCELLED", "STALE"):
                    continue
                alloc = max(0, int(self._num_or(leg.get("qty"), 0)))
                if alloc <= 0:
                    continue
                cum += alloc
                idx = int(self._num_or(leg.get("target_index"), 0))
                if idx > 0 and closed_qty >= cum:
                    filled.add(idx)
        return filled

    def _persist_active_trade_record(self, symbol: str, rec: dict) -> None:
        trades = self._load_active_trades()
        key = self._lookup_key(symbol, trades) or self._storage_key_for_new(symbol)
        self._upsert_slice(key, rec)

    @staticmethod
    def _snap_qty_to_lot_size(qty: int, lot_size: int) -> int:
        q = max(0, int(qty or 0))
        unit = max(1, int(lot_size or 1))
        if q <= 0:
            return 0
        return (q // unit) * unit

    def _finalize_rearm_leg_qtys(
        self, legs: list[dict], total_qty: int, lot_size: int
    ) -> list[dict]:
        """Snap each leg to lot_size and ensure the sum matches open position qty."""
        unit = max(1, int(lot_size or 1))
        total_qty = max(0, int(total_qty or 0))
        if not legs or total_qty <= 0:
            return []
        out: list[dict] = []
        for leg in legs:
            if not isinstance(leg, dict):
                continue
            raw_q = int(self._num_or(leg.get("qty"), leg.get("allocated_qty")))
            q = self._snap_qty_to_lot_size(raw_q, unit)
            if q < unit:
                continue
            row = dict(leg)
            row["qty"] = q
            row["allocated_qty"] = q
            out.append(row)
        out = [l for l in out if int(l["qty"]) >= unit and int(l["qty"]) % unit == 0]
        final_sum = sum(int(l["qty"]) for l in out)
        if final_sum != total_qty:
            logger.warning(
                f"[REARM] Leg qty sum mismatch after lot snap: total={total_qty}, "
                f"legs={final_sum}, lot_size={unit}, "
                f"requested={[int(self._num_or(l.get('qty'), l.get('allocated_qty'))) for l in legs]}, "
                f"kept={[int(l['qty']) for l in out]}"
            )
            return []
        return out

    def _build_rearm_plan_for_open_position(self, rec: dict, open_qty: int) -> list[dict]:
        """Build broker-valid OCO leg rows (lot-aligned) for remaining open qty."""
        qty = int(abs(open_qty or 0))
        if qty <= 0:
            return []
        rec_norm = self._sync_protection_plan_from_progress(
            self._normalize_active_trade_record(rec), qty
        )
        lot_size = max(1, int(self._num_or(rec_norm.get("lot_size"), 0)))
        filled_idx = self._filled_target_indices(rec_norm, qty)
        rebuilt: list[dict] = []
        remaining = self._remaining_plan_legs_for_open_qty(rec_norm, qty)
        if remaining:
            for i, leg in enumerate(remaining):
                rebuilt.append(
                    {
                        "logical_leg_id": str(leg.get("logical_leg_id") or f"L{i+1}"),
                        "qty": int(self._num_or(leg.get("allocated_qty"), 0)),
                        "target_index": int(self._num_or(leg.get("target_index"), i + 1)),
                        "target_signal": float(
                            self._num_or(
                                leg.get("target_signal_current"),
                                leg.get("target_signal_original"),
                            )
                        ),
                    }
                )
        else:
            plan_legs = self._sorted_protection_plan_legs(rec_norm)
            for pl in plan_legs:
                idx = int(self._num_or(pl.get("target_index"), 0))
                if idx in filled_idx:
                    continue
                alloc = int(self._num_or(pl.get("allocated_qty"), 0))
                if alloc <= 0:
                    continue
                rebuilt.append(
                    {
                        "logical_leg_id": str(pl.get("logical_leg_id") or f"L{idx}"),
                        "qty": alloc,
                        "target_index": idx,
                        "target_signal": float(
                            self._num_or(pl.get("target_signal_current"), pl.get("target_signal_original"))
                        ),
                    }
                )
            if not rebuilt:
                signal_targets = rec_norm.get("signal_targets")
                targets: list[float] = []
                if isinstance(signal_targets, list):
                    for t in signal_targets:
                        try:
                            tv = float(t)
                        except Exception:
                            continue
                        if tv > 0:
                            targets.append(tv)
                if targets:
                    full_plan = self._build_oco_legs_plan(
                        total_qty=qty, lot_size=lot_size, signal_targets=targets
                    )
                    for leg in full_plan:
                        tidx = int(self._num_or(leg.get("target_index"), 0))
                        if tidx in filled_idx:
                            continue
                        leg_qty = int(self._num_or(leg.get("qty"), 0))
                        if leg_qty <= 0:
                            continue
                        rebuilt.append(
                            {
                                "logical_leg_id": f"L{tidx}",
                                "qty": leg_qty,
                                "target_index": tidx,
                                "target_signal": float(self._num_or(leg.get("target_signal"), 0.0)),
                            }
                        )
        finalized = self._finalize_rearm_leg_qtys(rebuilt, qty, lot_size)
        if finalized:
            logger.info(
                f"[REARM] Rearm plan for open_qty={qty}: "
                + ", ".join(
                    f"T{int(l.get('target_index') or 0)} qty={int(l.get('qty') or 0)}"
                    for l in finalized
                )
            )
        return finalized

    def _remaining_plan_legs_for_open_qty(self, rec: dict, open_qty: int) -> list[dict]:
        """
        Source-of-truth remaining logical legs.
        Uses persisted protection plan when available; falls back to ACTIVE oco_legs.
        """
        qty = int(abs(open_qty or 0))
        if qty <= 0:
            return []
        rec_norm = self._normalize_active_trade_record(rec or {})
        plan_legs = self._sorted_protection_plan_legs(rec_norm)
        if not plan_legs:
            return []
        filled_idx = self._filled_target_indices(rec_norm, qty)
        oco_by_idx: dict[int, dict] = {}
        for leg in self._sorted_oco_legs(rec_norm):
            idx = int(self._num_or(leg.get("target_index"), 0))
            if idx > 0:
                oco_by_idx[idx] = leg
        candidates: list[dict] = []
        for leg in plan_legs:
            idx = int(self._num_or(leg.get("target_index"), 0))
            if idx in filled_idx:
                continue
            if str(leg.get("leg_state") or "").upper() in ("FILLED", "CANCELLED"):
                continue
            oco = oco_by_idx.get(idx) or {}
            if str(oco.get("status") or "").upper() == "FILLED":
                continue
            candidates.append(dict(leg))
        if not candidates:
            return []

        base_sum = sum(max(0, int(self._num_or(l.get("allocated_qty"), 0))) for l in candidates)
        if base_sum <= 0:
            base_sum = len(candidates)
            for leg in candidates:
                leg["allocated_qty"] = 1
        # When remaining plan allocations already match open qty, keep original lots (e.g. 500+250).
        if base_sum == qty:
            out = [leg for leg in candidates if int(self._num_or(leg.get("allocated_qty"), 0)) > 0]
        else:
            out = []
            used = 0
            for i, leg in enumerate(candidates):
                base_q = max(1, int(self._num_or(leg.get("allocated_qty"), 1)))
                if i == len(candidates) - 1:
                    alloc = max(0, int(qty - used))
                else:
                    alloc = int(math.floor((qty * base_q) / float(base_sum)))
                    if qty >= len(candidates):
                        alloc = max(1, alloc)
                used += alloc
                if alloc <= 0:
                    continue
                leg["allocated_qty"] = int(alloc)
                out.append(leg)
        lot_size = max(1, int(self._num_or(rec_norm.get("lot_size"), 0)))
        return self._finalize_rearm_leg_qtys(out, qty, lot_size)

    @classmethod
    def _derive_progression_sl_true(cls, rec: dict, hit_stage: str) -> float:
        cur_true = float(cls._num_or(rec.get("sl_true"), 0.0))
        base_sl = float(cls._num_or(rec.get("stop_loss"), 0.0))
        entry = float(cls._num_or(rec.get("entry_avg_price"), 0.0))
        signal_targets = rec.get("signal_targets") if isinstance(rec.get("signal_targets"), list) else []
        t1_signal = float(cls._num_or(signal_targets[0] if signal_targets else rec.get("target"), 0.0))

        desired = cur_true if cur_true > 0 else base_sl
        if hit_stage in ("T1_HIT", "T1_TOUCHED") and entry > 0:
            desired = max(desired, entry)
        elif hit_stage in ("T2_HIT", "T2_TOUCHED") and t1_signal > 0:
            desired = max(desired, t1_signal)
        return float(desired if desired > 0 else 0.0)

    def _recompute_leg_progress(
        self,
        *,
        rec: dict,
        open_qty: int,
    ) -> tuple[dict, str]:
        out = self._normalize_active_trade_record(rec)
        prev_stage = str(out.get("sl_progress_stage") or "NONE").upper().strip() or "NONE"
        legs = self._sorted_oco_legs(out)
        if not legs:
            return out, "NONE"
        entry_qty = int(self._num_or(out.get("entry_qty"), 0))
        if entry_qty <= 0:
            entry_qty = sum(int(self._num_or(l.get("qty"), 0)) for l in legs)
        if entry_qty <= 0:
            return out, "NONE"
        open_q = max(0, int(open_qty or 0))
        closed_qty = max(0, entry_qty - open_q)

        cum = 0
        for leg in legs:
            lq = max(0, int(self._num_or(leg.get("qty"), 0)))
            prev = str(leg.get("status") or "ACTIVE").upper()
            if prev in ("CANCELLED", "STALE"):
                continue
            cum += lq
            leg["status"] = "FILLED" if lq > 0 and closed_qty >= cum else "ACTIVE"

        highest_hit = 0
        for leg in legs:
            if str(leg.get("status") or "").upper() == "FILLED":
                highest_hit = max(highest_hit, int(self._num_or(leg.get("target_index"), 0)))
        stage = "NONE"
        if highest_hit >= 2:
            stage = "T2_HIT"
        elif highest_hit >= 1:
            stage = "T1_HIT"
        # Price-touch locks on a still-open 1-lot runner are not fills.
        if stage == "NONE" and prev_stage in ("T1_TOUCHED", "T2_TOUCHED") and open_q > 0:
            stage = prev_stage

        out["oco_legs"] = legs
        out["sl_progress_stage"] = stage
        out["sl_true"] = self._derive_progression_sl_true(out, stage)
        return out, stage

    def _sync_protection_plan_from_progress(self, rec: dict, open_qty: int) -> dict:
        """
        Align protection_plan_legs with oco_legs fill progress (e.g. T1_HIT).
        Prevents re-arm from treating exited legs as still required live OCOs.
        """
        out, stage = self._recompute_leg_progress(rec=rec, open_qty=open_qty)
        out["sl_progress_stage"] = stage
        out = self._normalize_active_trade_record(out)
        filled_idx = self._filled_target_indices(out, open_qty)
        oco_by_idx: dict[int, dict] = {}
        for leg in self._sorted_oco_legs(out):
            idx = int(self._num_or(leg.get("target_index"), 0))
            if idx > 0:
                oco_by_idx[idx] = leg
        plan_legs = self._sorted_protection_plan_legs(out)
        if not plan_legs:
            return out
        for pl in plan_legs:
            idx = int(self._num_or(pl.get("target_index"), 0))
            oco = oco_by_idx.get(idx) or {}
            if idx in filled_idx or str(oco.get("status") or "").upper() == "FILLED":
                pl["leg_state"] = "FILLED"
                sid = str(oco.get("smart_order_id") or pl.get("current_smart_order_id") or "")
                if sid:
                    pl["current_smart_order_id"] = sid
        out["protection_plan_legs"] = plan_legs
        out["sl_true"] = self._derive_progression_sl_true(out, str(out.get("sl_progress_stage") or "NONE"))
        return out

    @staticmethod
    def _merge_oco_legs_preserving_filled(prev_legs: list[dict], created_legs: list[dict]) -> list[dict]:
        by_idx: dict[int, dict] = {}
        for leg in prev_legs or []:
            if not isinstance(leg, dict):
                continue
            idx = int(leg.get("target_index") or 0)
            if idx <= 0:
                continue
            if str(leg.get("status") or "").upper() == "FILLED":
                by_idx[idx] = dict(leg)
        for leg in created_legs or []:
            if not isinstance(leg, dict):
                continue
            idx = int(leg.get("target_index") or 0)
            if idx > 0:
                by_idx[idx] = dict(leg)
        return sorted(by_idx.values(), key=lambda x: int(x.get("target_index") or 0))

    @staticmethod
    def _merge_protection_plan_preserving_filled(prev_plan: list[dict], active_plan: list[dict]) -> list[dict]:
        by_idx: dict[int, dict] = {}
        for leg in prev_plan or []:
            if not isinstance(leg, dict):
                continue
            idx = int(leg.get("target_index") or 0)
            if idx <= 0:
                continue
            if str(leg.get("leg_state") or "").upper() == "FILLED":
                by_idx[idx] = dict(leg)
        for leg in active_plan or []:
            if not isinstance(leg, dict):
                continue
            idx = int(leg.get("target_index") or 0)
            if idx > 0:
                by_idx[idx] = dict(leg)
        return sorted(by_idx.values(), key=lambda x: int(x.get("target_index") or 0))

    def _active_leg_order_ids(self, rec: dict) -> list[str]:
        ids: list[str] = []
        for leg in self._sorted_oco_legs(rec):
            if str(leg.get("status") or "").upper() != "ACTIVE":
                continue
            oid = str(leg.get("smart_order_id") or "")
            if oid and oid not in ids:
                ids.append(oid)
        return ids

    def _sync_multi_target_progress_for_symbol(self, symbol: str, rec: dict, position: dict) -> str | None:
        rec_norm = self._normalize_active_trade_record(rec)
        legs = self._sorted_oco_legs(rec_norm)
        if len(legs) < 2:
            return None
        # Progress from this bot's remaining qty / FILLED legs — never broker net
        # (extra ORB lots must not look like a T1 hit).
        open_qty = self._owned_remaining_qty(rec_norm)
        next_rec = self._sync_protection_plan_from_progress(rec_norm, open_qty)
        next_rec = self._refresh_remaining_qty(next_rec, from_filled_legs=True)
        new_stage = str(next_rec.get("sl_progress_stage") or "NONE").upper().strip() or "NONE"
        prev_stage = str(rec_norm.get("sl_progress_stage") or "NONE").upper().strip() or "NONE"
        prev_true = float(self._num_or(rec_norm.get("sl_true"), rec_norm.get("stop_loss")))
        next_true = float(self._num_or(next_rec.get("sl_true"), 0.0))
        if next_true <= 0:
            return None

        stage_advanced = new_stage != prev_stage
        sl_changed = abs(next_true - prev_true) > 1e-6
        locked = new_stage in ("T1_HIT", "T2_HIT")
        if not stage_advanced:
            if not locked and not sl_changed:
                return None
            # Once the broker stop is confirmed for a stage, a later manual SL wins.
            if locked and str(rec_norm.get("trail_confirmed_stage") or "") == new_stage:
                return None

        logger.info(
            f"[PROGRESS] {symbol}: stage {prev_stage} -> {new_stage}, "
            f"sl_true {prev_true:.2f} -> {next_true:.2f} "
            f"(open_qty={open_qty}, legs={len(legs)})"
        )

        # Record per-leg exits for newly-FILLED legs.  This must run on
        # stage advance so multi-day OCO target hits each get their own
        # leg_exits row keyed to the day they actually filled.  The DB-side
        # UNIQUE(parent_trade_id, account_id, target_index) + INSERT OR
        # IGNORE makes this safe across retries / bot restarts.
        if stage_advanced:
            try:
                prev_filled_idx = {
                    int(l.get("target_index") or 0)
                    for l in legs
                    if str(l.get("status") or "").upper() == "FILLED"
                }
                next_legs = self._sorted_oco_legs(next_rec)
                signal_targets_snap = (
                    next_rec.get("signal_targets")
                    if isinstance(next_rec.get("signal_targets"), list)
                    else []
                )
                for leg in next_legs:
                    if str(leg.get("status") or "").upper() != "FILLED":
                        continue
                    t_idx = int(leg.get("target_index") or 0)
                    if t_idx <= 0 or t_idx in prev_filled_idx:
                        continue
                    leg_qty = int(self._num_or(leg.get("qty"), 0))
                    # Prefer the actual broker limit price the leg was placed
                    # at; fall back to the signal target if broker price is
                    # missing.
                    exit_p = float(
                        self._num_or(leg.get("target_broker"), 0.0)
                        or self._num_or(leg.get("target_signal"), 0.0)
                    )
                    self._record_leg_exit(
                        symbol=symbol,
                        active_rec=next_rec,
                        target_index=t_idx,
                        exit_price=exit_p,
                        qty=leg_qty,
                        close_reason="TARGET_HIT",
                        exit_fill_source="oco_leg_fill",
                        data={
                            "smart_order_id": str(leg.get("smart_order_id") or ""),
                            "target_order_id": str(leg.get("target_order_id") or ""),
                            "stop_order_id": str(leg.get("stop_order_id") or ""),
                            "target_signal": float(leg.get("target_signal") or 0.0),
                            "target_broker": float(leg.get("target_broker") or 0.0),
                            "signal_targets": list(signal_targets_snap),
                            "sl_true_at_close": float(prev_true),
                            "prev_stage": prev_stage,
                            "new_stage": new_stage,
                        },
                    )
            except Exception as e:
                # Never let persistence interrupt the SL-progression flow.
                logger.warning(
                    f"[LEG_EXIT] stage-advance hook failed for {symbol}: {e}"
                )

        confirmed, moved, problem = True, False, ""
        if self.client is not None:
            confirmed, moved, problem = self._raise_broker_stops(symbol, next_rec, float(next_true))
        broker_sl = float(self._round_price_to_tick(next_true, mode="nearest") if confirmed else prev_true)

        self._save_active_trade(
            symbol,
            str(next_rec.get("smart_order_id") or ""),
            stop_loss=float(broker_sl),
            sl_progress_stage=str(new_stage),
            oco_legs=next_rec.get("oco_legs"),
            signal_targets=next_rec.get("signal_targets"),
            protection_plan_legs=next_rec.get("protection_plan_legs"),
        )
        # Keep the old stop in the book until the broker has the new one.
        self._update_active_trade_levels(
            symbol,
            stop_loss=float(broker_sl),
            sl_true=float(next_true if confirmed else prev_true),
        )
        warn_key = (str(rec_norm.get("parent_trade_id") or symbol), new_stage)
        if not confirmed:
            logger.warning(f"[PROGRESS] {symbol}: {new_stage} but SL not moved to {next_true:.2f}: {problem}")
            if warn_key in self._trail_warned:
                return None
            self._trail_warned.add(warn_key)
            return (
                f"⚠️ {symbol}: {new_stage.replace('_HIT', '')} filled, but SL is not yet at {next_true:.2f} "
                f"({problem}). The bot keeps retrying."
            )
        self._trail_warned.discard(warn_key)
        if locked:
            saved = self._get_active_trade_record(symbol)
            if saved:
                saved["trail_confirmed_stage"] = new_stage
                self._persist_active_trade_record(symbol, saved)
        logger.info(
            f"[PROGRESS] {symbol}: progression applied. broker_sl={broker_sl:.2f}, "
            f"sl_true={next_true:.2f}, stage={new_stage}"
        )
        if not (stage_advanced or sl_changed or moved):
            return None
        if new_stage == "T1_HIT":
            return f"🔐 SL progression for {symbol}: T1 filled, SL moved to entry ({next_true})."
        if new_stage == "T2_HIT":
            return f"🔐 SL progression for {symbol}: T2 filled, SL moved to T1 signal ({next_true})."
        return None

    def _raise_broker_stops(self, symbol: str, rec: dict, desired: float) -> tuple[bool, bool, str]:
        """
        Raise the stop on every live OCO leg to ``desired``; never lower one.
        Returns (all legs confirmed, any leg changed, problem text).
        """
        want = float(self._round_price_to_tick(desired, mode="nearest"))
        cache: dict[str, dict] = {}
        behind: list[str] = []
        for oid in self._active_leg_order_ids(rec):
            if oid == self.DRY_RUN_PLACEHOLDER_ORDER_ID:
                continue
            stop = float(self._oco_payload_stop_trigger_price(self._get_oco_order_payload_cached(oid, cache)))
            if stop + 1e-6 < want:
                behind.append(oid)
        if not behind:
            return True, False, ""
        # A sell stop at or above the market would be rejected or leave the trade unprotected.
        ltp = float(self._ltp_for_runner(symbol, rec) or 0.0)
        if ltp <= 0:
            return False, False, "price unavailable"
        if want >= ltp:
            return False, False, f"price {ltp:.2f} is at or below that level; the earlier SL stays active"
        moved, problem = False, ""
        for oid in behind:
            try:
                self._modify_oco_sl(symbol, oid, want, payload_cache=cache)
                moved = True
            except Exception as e:
                problem = f"broker update failed: {e}"
                logger.warning(f"[PROGRESS] SL sync failed for {symbol} id={oid}: {e}")
        return not problem, moved, problem

    def run_multi_target_trail_tick(self) -> list[str]:
        """Move SL to entry after T1 fills and to T1 after T2 fills on multi-lot OCO trades."""
        alerts: list[str] = []
        if self.client is None or not Config.MULTI_TARGET_ENABLED:
            return alerts
        active = self._load_active_trades()
        slices: dict[str, int] = {}
        work: list[str] = []
        for key, raw in active.items():
            slices[broker_symbol(key)] = slices.get(broker_symbol(key), 0) + 1
            if self._is_multi_leg_oco(self._normalize_active_trade_record(raw)):
                work.append(key)
        if not work:
            return alerts
        try:
            positions = self._active_positions_map(product=self.DEFAULT_PRODUCT)
        except Exception as e:
            logger.warning(f"[PROGRESS] Trail tick skipped: positions unavailable: {e}")
            return alerts
        for key in work:
            try:
                channel_id = channel_id_of(key) if is_book_key(key) else self.current_signal_channel()
                self.bind_signal_channel(channel_id)
                symbol = broker_symbol(key)
                msg = self._trail_multi_leg_trade(
                    key, symbol, positions.get(symbol), shared=slices.get(symbol, 0) > 1
                )
                if msg:
                    alerts.append(msg)
            except Exception as e:
                logger.warning(f"[PROGRESS] Trail tick failed for {key}: {e}")
        return alerts

    def _is_multi_leg_oco(self, rec: dict) -> bool:
        return (
            len(self._sorted_oco_legs(rec)) >= 2
            and not rec.get("exit_in_progress")
            and self._record_product(rec) == self.DEFAULT_PRODUCT
            and str(rec.get("smart_order_id") or "") != self.DRY_RUN_PLACEHOLDER_ORDER_ID
        )

    @serialized_protection
    def _trail_multi_leg_trade(
        self, key: str, symbol: str, position: dict | None, *, shared: bool = False
    ) -> str | None:
        """Detect filled target legs on one trade, then raise the stop on the rest."""
        raw = self._load_active_trades().get(key)
        if raw is None or self._pf_get(key):
            return None
        rec = self._normalize_active_trade_record(raw)
        if not position:
            try:
                position, confirmed_qty = self._get_open_position_for_symbol(
                    symbol, product=self._record_product(rec)
                )
            except Exception:
                return None
            if confirmed_qty <= 0:
                return self._journal_closed_active_trade(key, rec, position)
        elif abs(self._position_quantity(position)) <= 0:
            return self._journal_closed_active_trade(key, rec, position)
        if not self._is_multi_leg_oco(rec):
            return None
        stage = str(rec.get("sl_progress_stage") or "NONE")
        pending = stage in ("T1_HIT", "T2_HIT") and str(rec.get("trail_confirmed_stage") or "") != stage
        open_qty = max(0, int(self._num_or(rec.get("entry_qty"), 0)) - self._filled_leg_qty(rec))
        broker_qty = abs(self._position_quantity(position))
        # With one trade on the contract, an unchanged position means no new fill.
        if not pending and not shared and broker_qty >= open_qty:
            return None

        filled_qty = 0
        for leg in self._sorted_oco_legs(rec):
            if str(leg.get("status") or "").upper() == "FILLED":
                continue
            payload = self._get_oco_order_payload(str(leg.get("smart_order_id") or ""))
            # A smaller position alone could be a manual exit, so the leg itself must be done.
            status = str(payload.get("status") or "").upper().strip()
            if status not in self._OCO_DONE_STATUSES:
                note = (str(leg.get("smart_order_id") or ""), status)
                if broker_qty < open_qty - filled_qty and note not in self._trail_warned:
                    self._trail_warned.add(note)
                    logger.info(
                        f"[PROGRESS] {symbol}: position fell to {broker_qty} but OCO {note[0]} "
                        f"is {status or 'unknown'}; not treated as a target fill."
                    )
                break
            filled_qty += int(self._num_or(leg.get("qty"), 0))
        if filled_qty <= 0 and not pending:
            return None
        if filled_qty > 0:
            remaining = open_qty - filled_qty
            if remaining <= 0 or broker_qty <= 0:
                return self._journal_closed_active_trade(key, rec, position)
            if broker_qty < remaining:
                return None  # partial broker qty; the reconciler aligns the book
            if not shared and broker_qty > remaining:
                return None  # position not updated yet; check again on the next tick
            ltp = float(self._ltp_for_runner(symbol, rec, position) or 0.0)
            if ltp <= float(self._num_or(rec.get("sl_true"), rec.get("stop_loss"))):
                return None  # unknown price, or the stop is being hit rather than a target
            rec["remaining_qty"] = remaining
            self._persist_active_trade_record(symbol, rec)
        return self._sync_multi_target_progress_for_symbol(symbol, rec, position)

    @staticmethod
    def _channel_target_hit_index(text: str) -> int:
        raw = str(text or "")
        if not raw.strip():
            return 0
        upper = re.sub(r"\b([123])\s+(ST|ND|RD)\b", r"\1\2", raw.upper())
        hit_or_done = bool(
            re.search(r"\b(?:HITS?|DONE|ACHIEVED|REACHED)\b", upper)
        )
        if not hit_or_done:
            if not re.search(r"\b(?:1ST|FIRST|2ND|SECOND)\s+(?:TGT|TARGET)\b", upper):
                return 0
        if re.search(r"\b(?:TARGET|TGT|T)\s*3\b", upper) or re.search(r"\b(?:3RD|THIRD)\s+(?:TGT|TARGET)\b", upper):
            return 3
        if re.search(r"\b(?:TARGET|TGT|T)\s*2\b", upper) or re.search(r"\b(?:2ND|SECOND)\s+(?:TGT|TARGET)\b", upper):
            return 2
        if re.search(r"\b(?:TARGET|TGT|T)\s*1\b", upper) or re.search(r"\b(?:1ST|FIRST)\s+(?:TGT|TARGET)\b", upper):
            return 1
        # "TARGET DONE" / "TGT DONE" with no index still means the first milestone.
        if re.search(r"\b(?:TARGETS?|TGT)\s+DONE\b", upper):
            return 1
        return 0

    def _record_signal_targets(self, rec: dict) -> list[float]:
        raw = rec.get("signal_targets") if isinstance(rec, dict) else None
        out: list[float] = []
        if isinstance(raw, list):
            for item in raw:
                try:
                    value = float(item)
                except Exception:
                    continue
                if value > 0:
                    out.append(value)
        if not out:
            try:
                single = float((rec or {}).get("target") or 0)
            except Exception:
                single = 0.0
            if single > 0:
                out = [single]
        return out[:4]

    def _is_single_lot_runner(self, rec: dict) -> bool:
        if not Config.MULTI_TARGET_ENABLED or not Config.SINGLE_LOT_TRAIL_ENABLED:
            return False
        rec_norm = rec if isinstance(rec, dict) else {}
        targets = self._record_signal_targets(rec_norm)
        if len(targets) < 2:
            return False
        legs = [
            leg for leg in self._sorted_oco_legs(rec_norm)
            if str(leg.get("status") or "ACTIVE").upper() == "ACTIVE"
        ]
        if len(legs) != 1:
            return False
        lot_size = int(self._num_or(rec_norm.get("lot_size"), 0))
        qty = int(self._num_or(rec_norm.get("remaining_qty"), 0)) or int(self._num_or(rec_norm.get("entry_qty"), 0))
        if lot_size > 0 and qty > lot_size:
            return False
        leg = legs[0]
        idx = int(self._num_or(leg.get("target_index"), 0))
        signal = float(self._num_or(leg.get("target_signal"), 0.0))
        last = float(targets[-1])
        return idx >= 2 or (last > 0 and abs(signal - last) <= 0.051)

    def _ltp_for_runner(self, symbol: str, rec: dict, position: dict | None = None) -> float:
        broker = broker_symbol(symbol)
        pos = position if isinstance(position, dict) else {}
        if not pos:
            try:
                pos, _qty = self._get_open_position_for_symbol(
                    broker, product=self._record_product(rec)
                )
                pos = pos or {}
            except Exception:
                pos = {}
        exchange = str(pos.get("exchange") or rec.get("exchange") or "NSE")
        segment = str(pos.get("segment") or rec.get("segment") or self.SMART_SEGMENT)
        return float(self._fetch_ltp(exchange, broker, segment) or 0.0)

    @serialized_protection
    def sync_single_lot_runner_for_symbol(
        self,
        symbol: str,
        *,
        rec: dict | None = None,
        ltp: float | None = None,
        forced_touch: int = 0,
        position: dict | None = None,
    ) -> str | None:
        """
        One-lot runner: keep the last target live, and when T1 / T2 print
        raise SL so a failed later target does not give the trade back to the original stop.
        """
        resolved = self.resolve_active_symbol(symbol) or symbol
        current = rec if isinstance(rec, dict) else (self._get_active_trade_record(resolved) or {})
        if not current:
            return None
        current = self._normalize_active_trade_record(current)
        if not self._is_single_lot_runner(current):
            return None
        pos = position
        if pos is None and self.client is not None:
            pos, broker_qty = self._get_open_position_for_symbol(
                resolved, product=self._record_product(current)
            )
            if broker_qty <= 0:
                return self._journal_closed_active_trade(resolved, current, pos)
        elif pos is not None and abs(self._position_quantity(pos)) <= 0:
            return self._journal_closed_active_trade(resolved, current, pos)

        targets = self._record_signal_targets(current)
        observed = float(ltp) if ltp is not None else 0.0
        if observed <= 0 and int(forced_touch or 0) <= 0:
            observed = self._ltp_for_runner(resolved, current, position)

        peak = float(self._num_or(current.get("runner_peak_ltp"), 0.0))
        if observed > peak:
            peak = observed
            current["runner_peak_ltp"] = peak
            try:
                self._update_active_trade_levels(resolved, runner_peak_ltp=peak)
            except Exception as e:
                logger.debug(f"[RUNNER] {resolved}: could not persist peak LTP {peak}: {e}")

        touch = int(forced_touch or 0)
        # Use the session peak so a brief T1/T2 tag still locks after LTP retraces.
        effective = peak if peak > 0 else observed
        if effective > 0:
            if effective + 1e-9 >= float(targets[0]):
                touch = max(touch, 1)
            if len(targets) >= 3 and effective + 1e-9 >= float(targets[1]):
                touch = max(touch, 2)
        if touch <= 0:
            return None

        want_stage = "T2_TOUCHED" if touch >= 2 and len(targets) >= 3 else "T1_TOUCHED"
        prev_stage = str(current.get("sl_progress_stage") or "NONE").upper().strip() or "NONE"
        stage_rank = {"NONE": 0, "T1_TOUCHED": 1, "T1_HIT": 1, "T2_TOUCHED": 2, "T2_HIT": 2}
        if stage_rank.get(prev_stage, 0) > stage_rank.get(want_stage, 0):
            want_stage = prev_stage
        next_true = float(self._derive_progression_sl_true(current, want_stage))
        prev_true = float(self._num_or(current.get("sl_true"), current.get("stop_loss")))
        if next_true <= 0:
            return None
        if (
            len(self._sorted_oco_legs(current)) >= 2
            and stage_rank.get(want_stage, 0) <= stage_rank.get(prev_stage, 0)
        ):
            return None  # leftover of a multi-lot trade; its own trail moves this stop
        sl_changed = next_true > prev_true + 1e-6
        stage_changed = want_stage != prev_stage
        if not sl_changed and not stage_changed:
            return None

        broker_sl = float(next_true)
        ids = self._active_leg_order_ids(current)
        live_ids = [
            oid for oid in ids
            if oid and oid != self.DRY_RUN_PLACEHOLDER_ORDER_ID
        ]
        if self.client is not None and live_ids and sl_changed:
            cache: dict[str, dict] = {}
            failed = False
            for oid in live_ids:
                try:
                    broker_sl = self._modify_oco_sl(resolved, oid, next_true, payload_cache=cache)
                except Exception as e:
                    if self._is_stale_oco_error(str(e)):
                        logger.info(f"[RUNNER] {resolved}: stale OCO skipped during trail lock (id={oid}).")
                        continue
                    failed = True
                    logger.warning(f"[RUNNER] SL lock failed for {resolved} id={oid}: {e}")
            if failed:
                return f"⚠️ 1-lot trail lock failed for {resolved}: broker SL was not updated."

        self._save_active_trade(
            resolved,
            str(current.get("smart_order_id") or ""),
            stop_loss=float(broker_sl),
            sl_progress_stage=want_stage,
            oco_legs=current.get("oco_legs"),
            signal_targets=current.get("signal_targets"),
            protection_plan_legs=current.get("protection_plan_legs"),
        )
        self._update_active_trade_levels(
            resolved,
            stop_loss=float(broker_sl),
            sl_true=float(next_true),
        )
        if want_stage == "T2_TOUCHED":
            msg = (
                f"🔐 1-lot trail for {resolved}: T2 reached, SL moved to T1 "
                f"({next_true:.2f}). Runner stays on T{len(targets)}."
            )
        else:
            msg = (
                f"🔐 1-lot trail for {resolved}: T1 reached, SL moved to entry "
                f"({next_true:.2f}). Runner stays on T{len(targets)}."
            )
        logger.info(f"[RUNNER] {msg}")
        return msg

    def run_single_lot_trail_tick(self) -> list[str]:
        """Poll LTP for open 1-lot runners and lock SL when T1 / T2 print."""
        alerts: list[str] = []
        if not Config.SINGLE_LOT_TRAIL_ENABLED or not Config.MULTI_TARGET_ENABLED:
            return alerts
        active = self._load_active_trades()
        if not active:
            return alerts
        for raw_key, raw_rec in list(active.items()):
            try:
                channel_id = channel_id_of(raw_key) if is_book_key(raw_key) else self.current_signal_channel()
                self.bind_signal_channel(channel_id)
                symbol = broker_symbol(raw_key)
                rec = self._normalize_active_trade_record(raw_rec)
                if not self._is_single_lot_runner(rec):
                    continue
                pos, broker_qty = self._get_open_position_for_symbol(
                    symbol, product=self._record_product(rec)
                )
                if broker_qty <= 0:
                    msg = self._journal_closed_active_trade(raw_key, rec, pos)
                    if msg:
                        alerts.append(msg)
                    continue
                msg = self.sync_single_lot_runner_for_symbol(symbol, rec=rec, position=pos)
                if msg:
                    alerts.append(msg)
            except Exception as e:
                logger.warning(f"[RUNNER] Trail tick failed for {raw_key}: {e}")
        return alerts

    def _update_active_trade_levels(
        self,
        symbol: str,
        *,
        stop_loss: float | None = None,
        target: float | None = None,
        sl_true: float | None = None,
        vol_sl_drop_done_for: str | None = None,
        vol_sl_rearm_done_for: str | None = None,
        runner_peak_ltp: float | None = None,
    ):
        trades = self._load_active_trades()
        key = self._lookup_key(symbol, trades)
        if key is None:
            return
        rec = self._normalize_active_trade_record(trades[key])
        if stop_loss is not None:
            rec["stop_loss"] = float(stop_loss)
        if target is not None:
            rec["target"] = float(target)
            if isinstance(rec.get("oco_legs"), list):
                for leg in rec["oco_legs"]:
                    if isinstance(leg, dict):
                        leg["target_signal"] = float(target)
            if isinstance(rec.get("protection_plan_legs"), list):
                for leg in rec["protection_plan_legs"]:
                    if not isinstance(leg, dict):
                        continue
                    state = str(leg.get("leg_state") or "").upper()
                    if state in ("FILLED", "CANCELLED"):
                        continue
                    leg["target_signal_current"] = float(target)
                    if float(self._num_or(leg.get("target_signal_original"), 0.0)) <= 0:
                        leg["target_signal_original"] = float(target)
        if sl_true is not None:
            rec["sl_true"] = float(sl_true)
            if isinstance(rec.get("protection_plan_legs"), list):
                for leg in rec["protection_plan_legs"]:
                    if not isinstance(leg, dict):
                        continue
                    state = str(leg.get("leg_state") or "").upper()
                    if state in ("FILLED", "CANCELLED"):
                        continue
                    leg["sl_true_current"] = float(sl_true)
        if vol_sl_drop_done_for is not None:
            rec["vol_sl_drop_done_for"] = str(vol_sl_drop_done_for or "").strip()
        if vol_sl_rearm_done_for is not None:
            rec["vol_sl_rearm_done_for"] = str(vol_sl_rearm_done_for or "").strip()
        if runner_peak_ltp is not None:
            rec["runner_peak_ltp"] = float(runner_peak_ltp)
        protection_changed = any(
            value is not None
            for value in (stop_loss, target, sl_true, vol_sl_drop_done_for, vol_sl_rearm_done_for)
        )
        if protection_changed and isinstance(rec.get("protection_plan_legs"), list):
            rec["protection_plan_version"] = max(1, int(self._num_or(rec.get("protection_plan_version"), 1))) + 1
            rec["protection_materialized_at"] = self._now_ist_iso()
        self._persist_active_trade_record(key, rec)

    def _broker_sl_for_target_modify(
        self,
        symbol: str,
        payload: dict,
        *,
        preferred_sl: float | None = None,
    ) -> float:
        """
        SL to send with a target-only OCO modify.

        Prefer the just-trailed local book (stop_loss / sl_true) over a freshly
        fetched payload: get_smart_order can still show the pre-trail stop, and
        writing that stale value back would revert TRAIL_SL.
        """
        pref = float(self._num_or(preferred_sl, 0.0))
        if pref > 0:
            return pref
        sym = str(symbol or "").strip()
        if sym:
            nrec = self._normalize_active_trade_record(self._get_active_trade_record(sym) or {})
            broker_sl = float(self._num_or(nrec.get("stop_loss"), 0.0))
            if broker_sl > 0:
                return broker_sl
            st = float(self._num_or(nrec.get("sl_true"), 0.0))
            if st > 0:
                return st
        sl_px = float(self._oco_payload_stop_trigger_price(payload))
        return sl_px if sl_px > 0 else 0.0

    def _require_live_oco_payload_for_modify(self, order_id: str, payload: dict) -> None:
        """
        Block modify_smart_order when the fetched smart-order payload shows expired
        session / terminal status. Empty payload skips (transient API failure — caller
        may still attempt modify). Message includes \"cannot be modified\" for
        _is_stale_oco_error routing on management paths.
        """
        oid = str(order_id or "").strip()
        if not oid or oid == self.DRY_RUN_PLACEHOLDER_ORDER_ID:
            return
        if not payload:
            return
        live_ok, live_rs = self._smart_order_payload_is_live_protection(payload)
        if live_ok:
            return
        raise RuntimeError(f"OCO id={oid} not live ({live_rs}); cannot be modified.")

    def _modify_oco_sl(
        self,
        symbol: str,
        order_id: str,
        new_sl: float,
        *,
        payload_cache: dict[str, dict] | None = None,
    ) -> float:
        """
        Modify OCO stop-loss on broker. Raises if smart order is expired/cancelled
        (same stale handling as broker \"cannot be modified\" errors).
        """
        if not self.client:
            raise RuntimeError("Groww client not initialized")
        sl = self._round_price_to_tick(new_sl, mode="nearest")
        if sl <= 0:
            raise RuntimeError(f"Invalid SL after tick-rounding: {new_sl}")

        payload: dict = {}
        oid = str(order_id or "")
        if oid and oid != self.DRY_RUN_PLACEHOLDER_ORDER_ID:
            try:
                payload = self._get_oco_order_payload_cached(oid, payload_cache)
            except Exception as e:
                logger.debug(f"[OCO] target preserve: get_smart_order failed for {oid}: {e}")

        self._require_live_oco_payload_for_modify(oid, payload)

        tgt_px = float(self._oco_payload_target_trigger_price(payload))
        if tgt_px <= 0 and symbol:
            rec_fb = self._get_active_trade_record(str(symbol).strip()) or {}
            for leg in self._sorted_oco_legs(rec_fb):
                if str(leg.get("smart_order_id") or "") != oid:
                    continue
                tb = float(self._num_or(leg.get("target_broker"), 0.0))
                if tb > 0:
                    tgt_px = tb
                    break
                ts = float(self._num_or(leg.get("target_signal"), 0.0))
                if ts > 0:
                    tgt_px = float(self._take_profit_order_price(ts))
                    break

        modify_kw: dict = {
            "smart_order_id": order_id,
            "smart_order_type": self.client.SMART_ORDER_TYPE_OCO,
            "segment": self.SMART_SEGMENT,
            "stop_loss": {
                "trigger_price": float(sl),
                "price": float(sl),
                "order_type": "SL",
            },
        }
        if tgt_px > 0:
            tgt_r = self._round_price_to_tick(tgt_px, mode="down")
            if tgt_r > 0:
                modify_kw["target"] = {
                    "trigger_price": float(tgt_r),
                    "price": None,
                    "order_type": "MARKET",
                }
                logger.debug(
                    f"[OCO] modify_smart_order {symbol} id={order_id}: SL={sl} + preserve target={tgt_r}"
                )

        try:
            self._groww_call(self.client.modify_smart_order, **modify_kw)
        except Exception as exc:
            self._alert_rms_reject(
                symbol=symbol,
                order_kind="TRAIL SL",
                remark=str(exc),
                order_id=str(order_id or ""),
            )
            raise
        finally:
            if payload_cache is not None and oid:
                payload_cache.pop(oid, None)
        return float(sl)

    def _modify_oco_target(
        self,
        order_id: str,
        new_target: float,
        *,
        symbol: str | None = None,
        preserve_sl: bool = True,
        preserve_sl_price: float | None = None,
        payload_cache: dict[str, dict] | None = None,
    ) -> float:
        """
        Modify OCO target on broker. Raises if smart order is expired/cancelled.
        """
        if not self.client:
            raise RuntimeError("Groww client not initialized")
        tgt = self._round_price_to_tick(new_target, mode="down")
        if tgt <= 0:
            raise RuntimeError(f"Invalid target after tick-rounding: {new_target}")

        oid = str(order_id or "")
        payload: dict = {}
        if oid and oid != self.DRY_RUN_PLACEHOLDER_ORDER_ID:
            try:
                payload = self._get_oco_order_payload_cached(oid, payload_cache)
            except Exception as e:
                logger.debug(f"[OCO] SL preserve: get_smart_order failed for {oid}: {e}")

        self._require_live_oco_payload_for_modify(oid, payload)

        sl_px = float(
            self._broker_sl_for_target_modify(
                str(symbol or "").strip(),
                payload,
                preferred_sl=preserve_sl_price,
            )
        )
        modify_kw: dict = {
            "smart_order_id": order_id,
            "smart_order_type": self.client.SMART_ORDER_TYPE_OCO,
            "segment": self.SMART_SEGMENT,
            "target": {
                "trigger_price": float(tgt),
                "price": None,
                "order_type": "MARKET",
            },
        }
        if preserve_sl and sl_px > 0:
            sl_r = self._round_price_to_tick(sl_px, mode="nearest")
            if sl_r > 0:
                modify_kw["stop_loss"] = {
                    "trigger_price": float(sl_r),
                    "price": float(sl_r),
                    "order_type": "SL",
                }
                logger.debug(
                    f"[OCO] modify_smart_order {symbol or '?'} id={order_id}: target={tgt} + preserve SL={sl_r}"
                )
        elif not preserve_sl:
            logger.debug(
                f"[OCO] modify_smart_order {symbol or '?'} id={order_id}: target={tgt} + clear SL"
            )

        try:
            self._groww_call(self.client.modify_smart_order, **modify_kw)
        except Exception as exc:
            self._alert_rms_reject(
                symbol=str(symbol or ""),
                order_kind="UPDATE TGT",
                remark=str(exc),
                order_id=str(order_id or ""),
            )
            raise
        finally:
            if payload_cache is not None and oid:
                payload_cache.pop(oid, None)
        return float(tgt)

    @staticmethod
    def _is_transient_update_tgt_error(err: str) -> bool:
        low = str(err or "").lower()
        return (
            "unexpected error occurred while processing your request" in low
            or "internal server error" in low
            or "service unavailable" in low
            or "gateway timeout" in low
            or "temporarily unavailable" in low
            or "try again" in low
        )

    @staticmethod
    def _is_stale_oco_error(err: str) -> bool:
        low = str(err or "").lower()
        return (
            "cannot be modified" in low
            or "does not exist" in low
            or "not exist" in low
            or "not found" in low
            or "placed today" in low
            or "not from today" in low
            or "order status is available only" in low
        )

    @serialized_protection
    def restore_channel_sl(self, symbol: str, *, source: str) -> str:
        """
        Set broker OCO SL to sl_true (channel source-of-truth).
        If OCO is stale/expired, creates fresh protection via re-arm.
        """
        fallback = self._pf_find(symbol)
        if fallback:
            return self._pf_manage(fallback, {"action": "RESTORE_SL"})
        rec = self._get_active_trade_record(symbol) or {}
        order_ids = self._oco_ids_from_record(rec)
        order_id = order_ids[0] if order_ids else None
        if not order_id:
            return f"⚠️ NO ACTIVE TRADE: Could not find an open Order ID for {symbol}.{self._ltp_suffix_for_symbol(symbol)}"
        if order_id == self.DRY_RUN_PLACEHOLDER_ORDER_ID:
            sl_true = float(rec.get("sl_true") or rec.get("stop_loss") or 0)
            if sl_true <= 0:
                return f"⚠️ RESTORE_SL skipped for {symbol}: missing sl_true in local book.{self._ltp_suffix_for_symbol(symbol)}"
            self._update_active_trade_levels(symbol, stop_loss=sl_true, sl_true=sl_true)
            return (
                f"🧪 [DRY RUN] RESTORE_SL for {symbol}: broker SL would be set to sl_true={sl_true} "
                f"(simulated; no OCO on broker)."
            )

        if not self.client:
            return f"⚠️ NO GROWW CLIENT: Cannot RESTORE_SL for {symbol}. Configure GROWW_ACCOUNTS_JSON account credentials.{self._ltp_suffix_for_symbol(symbol)}"

        sl_true = float(rec.get("sl_true") or rec.get("stop_loss") or 0)
        if sl_true <= 0:
            return f"⚠️ RESTORE_SL skipped for {symbol}: missing sl_true in local book.{self._ltp_suffix_for_symbol(symbol)}"

        logger.info(
            f"[STAGE 4] RESTORE_SL ({source}): modify_smart_order {symbol} "
            f"ids={order_ids} → sl_true={sl_true}."
        )
        restore_sl_cache: dict[str, dict] = {}
        attempted = 0
        success = 0
        skipped_stale = 0
        failed: list[str] = []
        last_sl_true = float(sl_true)
        for oid in order_ids:
            attempted += 1
            try:
                last_sl_true = self._modify_oco_sl(symbol, oid, last_sl_true, payload_cache=restore_sl_cache)
                success += 1
            except Exception as e:
                err = str(e or "")
                if self._is_stale_oco_error(err):
                    skipped_stale += 1
                    logger.warning(
                        f"[STAGE 4] RESTORE_SL skipped stale OCO leg for {symbol} id={oid}: {err}"
                    )
                    continue
                failed.append(f"{oid}: {err}")
                logger.warning(
                    f"[STAGE 4] RESTORE_SL leg modify failed for {symbol} id={oid}: {err}"
                )

        # Broker-side OCO can be cancelled/expired while position remains open.
        # If every attempted leg is stale/unmodifiable, create fresh OCO protection.
        if attempted > 0 and success == 0 and skipped_stale > 0 and not failed:
            product = self._record_product(rec)
            pos, qty = self._get_open_position_for_symbol(symbol, product=product)
            if self._owned_open_qty_for_protection(rec, qty) <= 0:
                return (
                    f"⚠️ RESTORE_SL failed for {symbol}: broker order is stale and no owned "
                    f"{product} position exists.{self._ltp_suffix_for_symbol(symbol)}"
                )
            rec_rearm = dict(rec)
            rec_rearm["stop_loss"] = float(last_sl_true)
            rec_rearm["protection_armed_date"] = ""
            ok, alert = self._rearm_oco_for_open_position(symbol, rec_rearm, pos or {})
            if ok:
                self._update_active_trade_levels(symbol, stop_loss=last_sl_true, sl_true=last_sl_true)
                return (
                    f"🔁 RESTORE_SL RE-ARMED: {symbol} had no modifiable OCO; "
                    f"created fresh protection at sl_true={last_sl_true} ({source}).{self._ltp_suffix_for_symbol(symbol)}"
                )
            if alert:
                return f"⚠️ RESTORE_SL re-arm attempt for {symbol}: {alert}{self._ltp_suffix_for_symbol(symbol)}"
            return (
                f"⚠️ RESTORE_SL failed for {symbol}: stale OCO and re-arm did not complete."
                f"{self._ltp_suffix_for_symbol(symbol)}"
            )

        if attempted > 0 and success == 0 and failed:
            return (
                f"⚠️ RESTORE_SL partial: broker SL restore failed for {symbol} "
                f"(attempted={attempted}, stale={skipped_stale}, failed={len(failed)}). "
                f"Last error: {failed[-1]}{self._ltp_suffix_for_symbol(symbol)}"
            )

        if attempted > 0 and success == 0:
            return (
                f"⚠️ RESTORE_SL skipped for {symbol}: no modifiable OCO legs found "
                f"(attempted={attempted}, stale={skipped_stale}, failed={len(failed)})."
                f"{self._ltp_suffix_for_symbol(symbol)}"
            )

        sl_true = float(last_sl_true)
        self._update_active_trade_levels(symbol, stop_loss=sl_true, sl_true=sl_true)
        return (
            f"🔁 RESTORE_SL SUCCESS: {symbol} broker SL set to sl_true={sl_true} "
            f"({source}; updated={success}/{attempted}, stale={skipped_stale}, failed={len(failed)})."
            f"{self._ltp_suffix_for_symbol(symbol)}"
        )

    @serialized_protection
    def run_volatility_sl_schedule_tick(
        self,
        *,
        admin_drop: bool = False,
        admin_rearm: bool = False,
    ) -> list[str]:
        """
        IST drop/rearm tick driven by Config.VOL_SL_*.

        Drop at VOL_SL_DROP_SL_TIME_IST: cancel all OCO legs before market open auction
        so no SL fires during the opening spike window.

        Re-arm at VOL_SL_REARM_SL_TIME_IST: recreate OCO with sl_true after the spike
        window has passed.

        admin_drop / admin_rearm bypass clock and idempotency for forced runs.
        Returns human-readable lines suitable for admin notifications/logging.
        """
        lines: list[str] = []
        now = self._now_ist()
        admin_any = bool(admin_drop or admin_rearm)

        if not admin_any and not Config.VOL_SL_SCHEDULE_ENABLED:
            return lines

        if Config.VOL_SL_SKIP_WEEKENDS and now.weekday() >= 5 and not admin_any:
            return lines

        drop_t = self._parse_hhmm_ist(Config.VOL_SL_DROP_SL_TIME_IST)
        rearm_t = self._parse_hhmm_ist(Config.VOL_SL_REARM_SL_TIME_IST)

        if admin_any:
            want_drop = bool(admin_drop)
            want_rearm = bool(admin_rearm)
        else:
            if not drop_t or not rearm_t:
                lines.append(
                    "⚠️ VOL_SL schedule: invalid VOL_SL_DROP_SL_TIME_IST / VOL_SL_REARM_SL_TIME_IST (expected HH:MM IST)."
                )
                return lines
            hm = now.strftime("%H:%M")
            want_drop = hm == f"{drop_t[0]:02d}:{drop_t[1]:02d}"
            want_rearm = hm == f"{rearm_t[0]:02d}:{rearm_t[1]:02d}"

        if not want_drop and not want_rearm:
            return lines

        today = now.date().isoformat()
        trades = self._load_active_trades()

        for symbol, raw in trades.items():
            rec = self._normalize_active_trade_record(raw)
            fallback = self._pf_get(symbol)
            if fallback and fallback.get("identity") == _protection_identity(rec):
                # Keep linked regular protection active through the opening window.
                if want_rearm:
                    with self._pf_channel(symbol):
                        self._pf_sync(fallback)
                continue

            if want_drop:
                if not admin_drop and str(rec.get("vol_sl_drop_done_for") or "") == today:
                    continue

                product = self._record_product(rec)
                pos, qty = self._get_open_position_for_symbol(symbol, product=product)
                if self._owned_open_qty_for_protection(rec, qty) <= 0:
                    continue

                order_ids = self._oco_ids_from_record(rec)
                if not order_ids or any(oid == self.DRY_RUN_PLACEHOLDER_ORDER_ID for oid in order_ids):
                    continue

                if not self.client:
                    lines.append("⚠️ VOL_SL drop skipped: Groww client not initialized.")
                    return lines

                logger.info(
                    f"[VOL_SL] Drop ({'admin' if admin_drop else 'schedule'}): {symbol} "
                    f"cancelling OCO legs {order_ids} (open auction window)."
                )
                cancelled, cancel_errors = self._cancel_oco_ids_for_symbol(symbol, rec)
                self._update_active_trade_levels(symbol, vol_sl_drop_done_for=today)
                if cancel_errors:
                    lines.append(
                        f"VOL_SL DROP: {symbol} cancelled {cancelled} OCO leg(s); "
                        f"errors: {' | '.join(cancel_errors[:3])}"
                    )
                else:
                    lines.append(f"VOL_SL DROP: {symbol} OCO cancelled ({cancelled} leg(s)).")
                rec = self._get_active_trade_record(symbol) or rec

            if want_rearm:
                if not admin_rearm and str(rec.get("vol_sl_rearm_done_for") or "") == today:
                    continue

                product = self._record_product(rec)
                pos, qty = self._get_open_position_for_symbol(symbol, product=product)
                if self._owned_open_qty_for_protection(rec, qty) <= 0:
                    continue

                sl_true = float(rec.get("sl_true") or rec.get("stop_loss") or 0)
                if sl_true <= 0:
                    lines.append(f"⚠️ VOL_SL rearm skipped for {symbol}: missing sl_true.")
                    continue

                if not self.client:
                    lines.append("⚠️ VOL_SL rearm skipped: Groww client not initialized.")
                    return lines

                drop_seen = str(rec.get("vol_sl_drop_done_for") or "") == today
                drop_warn = "" if drop_seen else " (WARN: drop step not seen today)"

                logger.info(
                    f"[VOL_SL] Re-arm ({'admin' if admin_rearm else 'schedule'}): {symbol} "
                    f"sl_true={sl_true} drop_seen={drop_seen}."
                )
                try:
                    rec_rearm = dict(rec)
                    rec_rearm["stop_loss"] = float(sl_true)
                    rec_rearm["protection_armed_date"] = ""
                    self._signal_channel.rearm_already_complete = False
                    ok, alert = self._rearm_oco_for_open_position(symbol, rec_rearm, pos or {}, force=True)
                    already = getattr(self._signal_channel, "rearm_already_complete", False)
                    self._signal_channel.rearm_already_complete = False
                    self._update_active_trade_levels(symbol, vol_sl_rearm_done_for=today)
                    if ok:
                        lines.append(
                            f"VOL_SL REARM: {symbol} OCO re-armed sl_true={sl_true}.{drop_warn}"
                        )
                    elif already and not alert:
                        lines.append(f"VOL_SL REARM: {symbol} OCO protection is already in place.")
                    else:
                        msg = alert or "re-arm did not complete"
                        lines.append(f"VOL_SL REARM failed for {symbol}: {msg}{drop_warn}")
                except Exception as e:
                    logger.error(f"[VOL_SL] Re-arm failed for {symbol}: {e}", exc_info=True)
                    lines.append(f"VOL_SL REARM failed for {symbol}: {e}{drop_warn}")

        return lines


    @staticmethod
    def _extract_smart_order_id(resp: dict, fallback: str | None = None) -> str | None:
        """
        Best-effort smart-order id extraction across SDK response shapes.
        """
        if not isinstance(resp, dict):
            return fallback
        for k in ("smart_order_id", "smartOrderId", "groww_order_id", "growwOrderId", "id"):
            v = resp.get(k)
            if v:
                return str(v)
        payload = resp.get("payload")
        if isinstance(payload, dict):
            for k in ("smart_order_id", "smartOrderId", "groww_order_id", "growwOrderId", "id"):
                v = payload.get(k)
                if v:
                    return str(v)
        return fallback

    def _get_oco_order_payload(self, smart_order_id: str) -> dict:
        if not self.client or not smart_order_id:
            return {}
        sid = str(smart_order_id)
        try:
            res = self.client.get_smart_order(
                segment=self.client.SEGMENT_FNO,
                smart_order_type=self.client.SMART_ORDER_TYPE_OCO,
                smart_order_id=sid,
            )
            out: dict = {}
            if isinstance(res, dict):
                inner = res.get("payload")
                if isinstance(inner, dict):
                    out = dict(inner)
                    for k in (
                        "expire_at",
                        "expireAt",
                        "status",
                        "smart_order_id",
                        "trading_symbol",
                        "quantity",
                        "updated_at",
                        "updatedAt",
                        "created_at",
                        "createdAt",
                    ):
                        if k in res and k not in out:
                            out[k] = res[k]
                else:
                    out = res
            else:
                logger.debug(
                    "[OCO_PAYLOAD] get_smart_order id=%s unexpected_response_type=%s",
                    sid,
                    type(res).__name__,
                )
                return {}

            live_ok, live_rs = self._smart_order_payload_is_live_protection(out)
            has_t = self._oco_payload_has_target(out)
            has_s = self._oco_payload_has_stop(out)
            tgt_trig = self._oco_payload_target_trigger_price(out)
            sl_trig = self._oco_payload_stop_trigger_price(out)
            tgt_node = out.get("target")
            sl_node = out.get("stop_loss") or out.get("stopLoss")
            tgt_blk = "dict" if isinstance(tgt_node, dict) else (
                type(tgt_node).__name__ if tgt_node is not None else "missing"
            )
            sl_blk = "dict" if isinstance(sl_node, dict) else (
                type(sl_node).__name__ if sl_node is not None else "missing"
            )
            logger.debug(
                "[OCO_PAYLOAD] get_smart_order id=%s status=%s expire_at=%s protection_live=%s "
                "live_reason=%s has_target=%s has_stop=%s target_trigger=%s stop_trigger=%s "
                "target_block=%s stop_block=%s",
                sid,
                out.get("status"),
                out.get("expire_at") or out.get("expireAt"),
                live_ok,
                live_rs,
                has_t,
                has_s,
                tgt_trig if tgt_trig > 0 else None,
                sl_trig if sl_trig > 0 else None,
                tgt_blk,
                sl_blk,
            )
            return out
        except Exception as e:
            logger.warning(f"OCO verify get_smart_order failed for id={sid}: {e}")
        return {}

    def _get_oco_order_payload_cached(self, smart_order_id: str, payload_cache: dict[str, dict] | None) -> dict:
        """
        Fetch OCO payload once and reuse within a maintenance/rearm cycle.
        """
        sid = str(smart_order_id or "")
        if not sid:
            return {}
        if payload_cache is None:
            return self._get_oco_order_payload(sid)
        if sid not in payload_cache:
            payload_cache[sid] = self._get_oco_order_payload(sid)
        return payload_cache.get(sid) or {}

    @staticmethod
    def _iter_dict_nodes(payload):
        if isinstance(payload, dict):
            yield payload
            for v in payload.values():
                yield from Trader._iter_dict_nodes(v)
        elif isinstance(payload, list):
            for item in payload:
                yield from Trader._iter_dict_nodes(item)

    @staticmethod
    def _extract_order_id_from_node(node: dict) -> str:
        if not isinstance(node, dict):
            return ""
        for key in (
            "groww_order_id",
            "growwOrderId",
            "order_id",
            "orderId",
            "id",
            "oms_order_id",
            "omsOrderId",
        ):
            val = node.get(key)
            if val:
                return str(val)
        return ""

    @classmethod
    def _extract_oco_leg_child_order_ids(cls, payload: dict) -> tuple[str, str]:
        """
        Best-effort extraction of target-leg and stop-leg broker order ids from
        smart-order payload. Field names can vary by API version.
        """
        target_id = ""
        stop_id = ""
        if not isinstance(payload, dict):
            return target_id, stop_id
        for node in cls._iter_dict_nodes(payload):
            text = cls._order_status_upper_blob(node)
            oid = cls._extract_order_id_from_node(node)
            if not oid:
                continue
            if not target_id and any(k in text for k in ("TARGET", "TAKE_PROFIT", "PROFIT", "LIMIT_EXIT")):
                target_id = oid
            if not stop_id and any(k in text for k in ("STOP", "SL", "STOPLOSS", "STOP_LOSS")):
                stop_id = oid
        return target_id, stop_id

    @classmethod
    def _extract_oco_fill_from_payload(cls, payload: dict) -> dict | None:
        """
        Extract executed fill info from OCO smart-order payload.
        Prefers filled/completed nodes and falls back to best-effort payload-level values.
        """
        if not isinstance(payload, dict):
            return None
        avg_keys = {
            "average_price",
            "avg_price",
            "avgprice",
            "traded_price",
            "trade_price",
            "executed_price",
            "fill_price",
            "price",
        }
        qty_keys = {
            "filled_quantity",
            "filled_qty",
            "traded_quantity",
            "traded_qty",
            "executed_quantity",
            "executed_qty",
            "quantity",
            "qty",
        }
        best: dict | None = None
        for node in cls._iter_dict_nodes(payload):
            text = cls._order_status_upper_blob(node)
            status_good = any(k in text for k in ("FILLED", "COMPLETE", "COMPLETED", "EXECUTED", "DONE"))
            if not status_good:
                continue
            avg = cls._walk_for_numeric_key(node, avg_keys) or 0.0
            qty = cls._walk_for_numeric_key(node, qty_keys) or 0.0
            if avg <= 0 or qty <= 0:
                continue
            cand = {
                "exit_price": float(avg),
                "exit_qty": int(abs(qty)),
                "source": "oco_payload",
                "order_id": cls._extract_order_id_from_node(node),
            }
            if best is None or int(cand["exit_qty"]) > int(best.get("exit_qty") or 0):
                best = cand
        if best:
            return best
        avg = cls._walk_for_numeric_key(payload, avg_keys) or 0.0
        qty = cls._walk_for_numeric_key(payload, qty_keys) or 0.0
        if avg > 0 and qty > 0:
            return {
                "exit_price": float(avg),
                "exit_qty": int(abs(qty)),
                "source": "oco_payload_fallback",
                "order_id": "",
            }
        return None

    def _infer_exit_fill_from_oco_legs(self, *, symbol: str, active_rec: dict | None) -> dict | None:
        """
        Query each saved OCO smart order id and aggregate any filled exit leg(s).
        """
        rec = self._normalize_active_trade_record(active_rec or {})
        oids = self._oco_ids_from_record(rec)
        if not oids or self.client is None:
            return None
        fills: list[dict] = []
        for oid in oids:
            payload = self._get_oco_order_payload(str(oid))
            fill = self._extract_oco_fill_from_payload(payload)
            if fill and float(fill.get("exit_price") or 0) > 0 and int(fill.get("exit_qty") or 0) > 0:
                fill["smart_order_id"] = str(oid)
                fills.append(fill)
        if not fills:
            return None
        total_qty = sum(int(f.get("exit_qty") or 0) for f in fills)
        if total_qty <= 0:
            return None
        weighted = sum(float(f.get("exit_price") or 0.0) * int(f.get("exit_qty") or 0) for f in fills) / float(total_qty)
        order_ids = [str(f.get("order_id") or "") for f in fills if str(f.get("order_id") or "")]
        return {
            "exit_price": float(weighted),
            "exit_qty": int(total_qty),
            "source": "oco_legs",
            "order_id": (order_ids[0] if order_ids else ""),
        }

    @staticmethod
    def _oco_payload_has_target(payload: dict) -> bool:
        if not isinstance(payload, dict):
            return False
        tgt = payload.get("target")
        if not isinstance(tgt, dict):
            return False
        trig = tgt.get("triggerPrice", tgt.get("trigger_price"))
        return trig not in (None, "", 0, "0", "0.0")

    @staticmethod
    def _oco_payload_has_stop(payload: dict) -> bool:
        if not isinstance(payload, dict):
            return False
        sl = payload.get("stop_loss", payload.get("stopLoss"))
        if not isinstance(sl, dict):
            return False
        trig = sl.get("triggerPrice", sl.get("trigger_price"))
        return trig not in (None, "", 0, "0", "0.0")

    @staticmethod
    def _oco_payload_target_trigger_price(payload: dict) -> float:
        """Broker-reported target trigger for an OCO payload (0 when unknown)."""
        if not isinstance(payload, dict):
            return 0.0
        tgt = payload.get("target")
        if not isinstance(tgt, dict):
            return 0.0
        for key in ("trigger_price", "triggerPrice"):
            v = tgt.get(key)
            if v in (None, "", 0, "0", "0.0"):
                continue
            try:
                f = float(v)
                if f > 0:
                    return f
            except (TypeError, ValueError):
                continue
        return 0.0

    @staticmethod
    def _oco_payload_stop_trigger_price(payload: dict) -> float:
        """Broker-reported stop trigger for an OCO payload (0 when unknown)."""
        if not isinstance(payload, dict):
            return 0.0
        sl = payload.get("stop_loss") or payload.get("stopLoss")
        if not isinstance(sl, dict):
            return 0.0
        for key in ("trigger_price", "triggerPrice", "price"):
            v = sl.get(key)
            if v in (None, "", 0, "0", "0.0"):
                continue
            try:
                f = float(v)
                if f > 0:
                    return f
            except (TypeError, ValueError):
                continue
        return 0.0

    @staticmethod
    def _parse_split_config(raw: str, expected_parts: int) -> list[int]:
        parts = [p.strip() for p in str(raw or "").split(":") if p.strip()]
        if len(parts) != expected_parts:
            raise ValueError(f"Expected {expected_parts} ratio parts, got {len(parts)}")
        vals = [int(p) for p in parts]
        if any(v < 0 for v in vals):
            raise ValueError("Ratio values must be non-negative")
        if sum(vals) != 100:
            raise ValueError("Ratio values must sum to 100")
        return vals

    @classmethod
    def _signal_targets(cls, trade_data: dict) -> list[float]:
        out: list[float] = []
        raw_many = trade_data.get("targets")
        if isinstance(raw_many, list):
            for x in raw_many:
                try:
                    v = float(x)
                except Exception:
                    continue
                if v > 0:
                    out.append(v)
        if not out:
            try:
                single = float(trade_data.get("target") or 0)
                if single > 0:
                    out = [single]
            except Exception:
                out = []
        return out[:4]

    @classmethod
    def _build_oco_legs_plan(
        cls,
        *,
        total_qty: int,
        lot_size: int,
        signal_targets: list[float],
    ) -> list[dict]:
        qty = int(total_qty or 0)
        if qty <= 0:
            return []
        targets = [float(t) for t in (signal_targets or []) if float(t or 0) > 0][:4]
        if not targets:
            return []
        if not Config.MULTI_TARGET_ENABLED or len(targets) == 1:
            return [{"qty": qty, "target_signal": float(targets[0]), "target_index": 1}]

        unit = int(lot_size or 0)
        if unit <= 0:
            unit = 1
        total_lots = max(1, qty // unit)
        # One lot cannot be split. With trail enabled, park the lot on the last
        # listed target and lock SL later when T1 / T2 print. Otherwise book T1.
        if total_lots == 1:
            runner_idx = len(targets) if Config.SINGLE_LOT_TRAIL_ENABLED and len(targets) >= 2 else 1
            runner_tgt = float(targets[runner_idx - 1])
            logger.info(
                f"[STAGE 4] Single-lot policy applied: total_lots=1, routing full qty={qty} "
                f"to T{runner_idx} ({runner_tgt:.2f})."
            )
            return [{"qty": qty, "target_signal": runner_tgt, "target_index": runner_idx}]
        if len(targets) == 2:
            ratios = cls._parse_split_config(Config.TARGET_SPLIT_2, 2)
            t1 = min(int(math.ceil(total_lots * ratios[0] / 100.0)), total_lots)
            t2 = total_lots - t1
            lot_splits = [t1, t2]
        else:
            ratios = cls._parse_split_config(Config.TARGET_SPLIT_3, 3)
            t1 = min(int(math.ceil(total_lots * ratios[0] / 100.0)), total_lots)
            rem = total_lots - t1
            t2 = min(int(math.ceil(total_lots * ratios[1] / 100.0)), rem)
            t3 = total_lots - (t1 + t2)
            lot_splits = [t1, t2, t3]

        plans: list[dict] = []
        used_qty = 0
        for i, lots in enumerate(lot_splits):
            q = int(lots) * unit
            if q <= 0:
                continue
            plans.append({"qty": q, "target_signal": float(targets[i]), "target_index": i + 1})
            used_qty += q
        if not plans:
            return [{"qty": qty, "target_signal": float(targets[0]), "target_index": 1}]
        if used_qty < qty:
            plans[0]["qty"] = int(plans[0]["qty"]) + int(qty - used_qty)
        elif used_qty > qty:
            overflow = used_qty - qty
            plans[-1]["qty"] = max(0, int(plans[-1]["qty"]) - int(overflow))
            plans = [p for p in plans if int(p.get("qty") or 0) > 0]
        return plans

    def _load_pending_management(self) -> list[dict]:
        return db.get_pending_management(account_id=self.account_id)

    def _save_pending_management(self, items: list[dict]) -> None:
        db.replace_pending_management(items, account_id=self.account_id)

    def _market_window_state_ist(self) -> str:
        now = self._now_ist()
        if now.weekday() >= 5:
            return "closed"
        ot = self._parse_hhmm_ist(Config.MARKET_OPEN_TIME_IST)
        ct = self._parse_hhmm_ist(Config.MARKET_CLOSE_TIME_IST)
        if not ot or not ct:
            return "open"
        open_dt = now.replace(hour=ot[0], minute=ot[1], second=0, microsecond=0)
        close_dt = now.replace(hour=ct[0], minute=ct[1], second=0, microsecond=0)
        if now < open_dt:
            return "preopen"
        if now > close_dt:
            return "closed"
        return "open"

    @staticmethod
    def _mgmt_priority(action: str) -> int:
        a = str(action or "").upper().strip()
        if a == "EXIT_ALL":
            return 0
        if a in ("TRAIL_SL", "RESTORE_SL"):
            return 1
        return 2

    @staticmethod
    def _is_transient_mgmt_error(err_msg: str) -> bool:
        t = str(err_msg or "").lower()
        signals = (
            "market",
            "session",
            "closed",
            "open",
            "pre-open",
            "preopen",
            "timed out",
            "timeout",
            "too many requests",
            "temporarily",
            "try again",
            "network",
            "connection",
            "502",
            "503",
            "504",
        )
        return any(s in t for s in signals)

    @staticmethod
    def _is_nonretryable_mgmt_error(err_msg: str) -> bool:
        t = str(err_msg or "").lower()
        hard = (
            "no active trade",
            "could not find an open order id",
            "missing",
            "invalid",
            "not found",
            "rejected",
            "insufficient",
        )
        return any(s in t for s in hard)

    def _build_mgmt_queue_item(self, *, symbol: str, action: str, payload: dict, reason: str) -> dict:
        now_ts = time.time()
        action_u = str(action or "").upper().strip()
        normalize_value = ""
        if action_u == "TRAIL_SL":
            normalize_value = f"sl:{self._num_or(payload.get('stop_loss'), 0.0):.4f}"
        elif action_u == "UPDATE_TGT":
            normalize_value = f"tgt:{self._num_or(payload.get('target'), 0.0):.4f}"
        dedupe_key = f"{symbol}|{action_u}|{normalize_value}|{self._today_ist_iso()}"
        return {
            "id": str(uuid.uuid4())[:12],
            "symbol": str(symbol),
            "action": action_u,
            "payload": copy.deepcopy(payload),
            "dedupe_key": dedupe_key,
            "priority": self._mgmt_priority(action_u),
            "attempt_count": 0,
            "created_at": now_ts,
            "next_attempt_at": now_ts,
            "expires_at": now_ts + (Config.MGMT_QUEUE_TTL_MIN * 60),
            "last_error": str(reason or ""),
        }

    def _enqueue_management_action(self, *, symbol: str, action: str, payload: dict, reason: str) -> str:
        if not Config.MGMT_QUEUE_ENABLED:
            return ""
        action_u = str(action or "").upper().strip()
        item = self._build_mgmt_queue_item(symbol=symbol, action=action_u, payload=payload, reason=reason)
        items = self._load_pending_management()
        for it in items:
            if str(it.get("dedupe_key") or "") == str(item.get("dedupe_key") or ""):
                return str(it.get("id") or "")

        # Supersession per symbol for mutable actions.
        filtered = []
        for it in items:
            same_symbol = str(it.get("symbol") or "") == str(symbol)
            ia = str(it.get("action") or "").upper()
            if same_symbol and action_u == "EXIT_ALL":
                # EXIT supersedes all other queued management intents for symbol.
                continue
            if same_symbol and action_u in ("TRAIL_SL", "UPDATE_TGT") and ia == action_u:
                continue
            filtered.append(it)
        filtered.append(item)
        filtered.sort(key=lambda x: (int(x.get("priority", 9)), float(x.get("created_at", 0))))
        self._save_pending_management(filtered)
        return item["id"]

    def process_management_queue(self) -> list[str]:
        out: list[str] = []
        if not Config.MGMT_QUEUE_ENABLED:
            return out
        items = self._load_pending_management()
        if not items:
            return out
        now_ts = time.time()
        state = self._market_window_state_ist()
        kept: list[dict] = []
        in_flight_symbols: set[str] = set()

        items.sort(key=lambda x: (int(x.get("priority", 9)), float(x.get("created_at", 0))))
        for it in items:
            symbol = str(it.get("symbol") or "")
            action = str(it.get("action") or "").upper()
            if not symbol or not action:
                continue
            if symbol in in_flight_symbols:
                kept.append(it)
                continue
            if now_ts < float(it.get("next_attempt_at", 0)):
                kept.append(it)
                continue
            if now_ts > float(it.get("expires_at", 0)):
                out.append(f"⌛ MGMT queue expired: {action} {symbol} (id={it.get('id')}).")
                continue
            if state != "open":
                # Keep waiting until open; do not consume retry budget.
                kept.append(it)
                continue

            in_flight_symbols.add(symbol)
            payload = dict(it.get("payload") or {})
            payload["action"] = action
            payload["stock"] = symbol
            payload["_from_mgmt_queue"] = True
            msg = self.execute_trade(payload)
            if isinstance(msg, str) and (" SUCCESS" in msg or "[DRY RUN]" in msg or "already flat" in msg.lower()):
                out.append(f"✅ MGMT queued action executed: {action} {symbol}.")
                continue

            err = str(msg or "unknown management execution error")
            attempt_count = int(it.get("attempt_count") or 0) + 1
            if attempt_count >= int(Config.MGMT_QUEUE_MAX_RETRIES) or self._is_nonretryable_mgmt_error(err):
                out.append(f"❌ MGMT queue dropped: {action} {symbol} after {attempt_count} attempts. Last: {err}")
                continue
            backoff = min(300, 2 ** min(attempt_count, 8))
            it["attempt_count"] = attempt_count
            it["last_error"] = err
            it["next_attempt_at"] = now_ts + backoff
            kept.append(it)
            out.append(f"⏳ MGMT queue retry scheduled: {action} {symbol} in {backoff}s (attempt {attempt_count}).")

        kept.sort(key=lambda x: (int(x.get("priority", 9)), float(x.get("created_at", 0))))
        self._save_pending_management(kept)
        return out


    def _load_pending(self) -> list:
        return db.get_pending_entries(account_id=self.account_id)

    def _save_pending(self, items: list) -> None:
        for item in items or []:
            if isinstance(item, dict) and isinstance(item.get("trade_data"), dict):
                merge_entry_data(item["trade_data"])
        db.replace_pending_entries(items, account_id=self.account_id)

    def _append_pending(self, item):
        if isinstance(item, dict) and not item.get("signal_channel_id"):
            channel = self.current_signal_channel()
            if channel:
                item["signal_channel_id"] = int(channel)
                trade_data = item.get("trade_data")
                if isinstance(trade_data, dict) and not trade_data.get("signal_channel_id"):
                    trade_data["signal_channel_id"] = int(channel)
        with self._pending_lock:
            items = self._load_pending()
            items.append(item)
            self._save_pending(items)

    def clear_pending_entries(self) -> int:
        """Clear pending entry queue and return number of removed items."""
        with protection_lock(self):
            with self._pending_lock:
                items = self._load_pending()
                self._pending_epoch = int(self._pending_epoch or 0) + 1
                self._save_pending([
                    item for item in items
                    if isinstance(item, dict) and item.get("kind") == "limit_single"
                ])
            removed = len(items)
            for item in items:
                if not isinstance(item, dict) or item.get("kind") != "limit_single":
                    continue
                outcome, note = self._cancel_pending_limit_order(item, reason="CLEAR PENDING")
                kid = str(item.get("id") or "")
                if note:
                    self._pf_alert({}, note)
                if outcome == "unconfirmed" and kid:
                    self._store_pending_item(item, kid)
                    removed -= 1
                    continue
                if kid:
                    self._store_pending_item(None, kid)
                else:
                    with self._pending_lock:
                        self._save_pending([r for r in self._load_pending() if r != item])
            return removed

    @serialized_protection
    def hold_pending_for_trigger(self, split_id: str, channel_id: int = 0) -> str | None:
        """Apply a late 'wait for trigger' to the entry created by one signal."""
        if not split_id:
            return None
        for item in self._load_pending():
            if not isinstance(item, dict):
                continue
            td = item.get("trade_data")
            if not isinstance(td, dict) or str(td.get("split_signal_id") or "") != split_id:
                continue
            if item.get("cancel_requested") or (td.get("action") or "BUY").upper() != "BUY":
                return None
            symbol = str(item.get("trading_symbol") or td.get("trading_symbol") or "")
            bounds = self._breakout_entry_bounds(td)
            if not bounds:
                return None
            merge_entry_data(td)
            kid = str(item.get("id") or "")
            if item.get("kind") == "limit_single":
                ltp = float(self._fetch_ltp(item.get("exchange"), symbol, item.get("segment")) or 0.0)
                if ltp >= bounds[0] or float(item.get("limit_price") or 0) < ltp:
                    self._store_pending_item(item, kid)
                    return None
                if ltp <= 0:
                    td["late_trigger"] = True
                    self._store_pending_item(item, kid)
                    return None
                outcome = self._convert_limit_to_trigger(item, "trigger hint")
                note = item.pop("_convert_note", "")
                self._store_pending_item(None if outcome == "filled" else item, kid)
                return note or None
            if item.get("kind") == "single":
                self._mark_trigger_entry(td)
                self._store_pending_item(item, kid)
        return None

    def _mark_trigger_entry(self, td: dict) -> None:
        td["entry_style"] = "BREAKOUT"
        td.pop("limit_price_override", None)
        bounds = self._breakout_entry_bounds(td)
        if bounds:
            td["entry_range"] = [bounds[0], bounds[1]]
            td["buy_range_min"], td["buy_range_max"] = bounds

    def _convert_limit_to_trigger(self, item: dict, reason: str) -> str:
        """Cancel a resting limit and, when nothing filled, queue it as a trigger."""
        previous_cancel = item.get("cancel_requested")
        outcome, note = self._cancel_pending_limit_order(item, reason=reason)
        if outcome == "cancelled":
            td = item.get("trade_data") or {}
            self._mark_trigger_entry(td)
            item["trade_data"] = td
            item["kind"] = "single"
            for key in ("groww_order_id", "limit_price", "marketable", "hold_for_trigger", "cancel_notified"):
                item.pop(key, None)
            note = (
                f"⏳ {item.get('trading_symbol')}: limit buy cancelled; "
                f"now waiting for trigger {self._range_low(td)}."
            )
        elif outcome == "unconfirmed" and not previous_cancel:
            item["hold_for_trigger"] = True
        item["_convert_note"] = note
        return outcome

    @staticmethod
    def _index_monthly_alpha_variant(symbol: str) -> str | None:
        """
        Derive NIFTY26MAY23850CE-style symbol from a weekly-style token.
        Used only when month-end / same-expiry promotion is confirmed — not as a
        blind resolve fallback for true weeklies.
        """
        p = Trader._parse_option_symbol_parts(symbol)
        if not p:
            return None
        u = str(p.get("underlying") or "").upper()
        if u not in Trader.INDEX_UNDERLYINGS:
            return None
        yy = str(p.get("yy") or "")
        mm = int(p.get("month_num") or 0)
        strike = str(p.get("strike") or "")
        ot = str(p.get("option_type") or "").upper()
        if len(yy) != 2 or mm < 1 or mm > 12 or not strike or ot not in ("CE", "PE"):
            return None
        monthly = build_index_monthly_symbol(u, yy, mm, strike, ot)
        if monthly.upper() == str(symbol).upper():
            return None
        return monthly

    def _index_weekly_symbol_encoding_variants(self, symbol: str) -> list[str]:
        """
        Emit canonical NSE weekly encoding (1-9 / O / N / D) plus legacy numeric
        forms (10/11/12 and zero-padded month) so older in-flight symbols still resolve.
        """
        p = self._parse_option_symbol_parts(symbol)
        if not p or not isinstance(p.get("expiry"), datetime.date):
            return []
        u = str(p.get("underlying") or "").upper()
        if u not in self.INDEX_UNDERLYINGS:
            return []
        yy = str(p.get("yy") or "")
        mm = int(p.get("month_num") or 0)
        day = int(p.get("day") or 0)
        strike = str(p.get("strike") or "")
        ot = str(p.get("option_type") or "").upper()
        if not u or len(yy) != 2 or mm < 1 or mm > 12 or day < 1 or day > 31 or not strike or ot not in ("CE", "PE"):
            return []
        dd = str(day).zfill(2)
        canonical = build_index_weekly_symbol(u, yy, mm, day, strike, ot)
        legacy_num = f"{u}{yy}{mm}{dd}{strike}{ot}"
        padded_m = f"{u}{yy}{str(mm).zfill(2)}{dd}{strike}{ot}"
        out = [canonical, legacy_num, padded_m]
        return [s for s in out if s and s.upper() != str(symbol).upper()]

    def _same_expiry_monthly_variant(self, symbol: str) -> str | None:
        """
        If the weekly request's calendar day is the monthly contract's expiry on Groww,
        return the monthly alpha symbol. Prevents blind weekly→monthly swaps (wrong LTP).
        """
        p = self._parse_option_symbol_parts(symbol)
        if not p or not isinstance(p.get("expiry"), datetime.date):
            return None
        monthly = self._index_monthly_alpha_variant(symbol)
        if not monthly:
            return None
        # Prefer live/API instrument row when available.
        for ex in ("NSE", "NFO", "BSE", "BFO"):
            try:
                row = self._get_instrument(exchange=ex, trading_symbol=monthly)
            except Exception:
                row = None
            if not row:
                continue
            exp = parse_expiry_date_field(row.get("expiry_date") or row.get("expiry"))
            if exp == p.get("expiry"):
                return monthly
            # Monthly exists but different expiry — do not promote.
            return None
        return None

    def _variant_list(self, symbol: str) -> list[str]:
        variants = [symbol]
        parsed = self._parse_option_symbol_parts(symbol)
        underlying = str(parsed.get("underlying") or "") if parsed else ""
        rest = ""
        if underlying and str(symbol).upper().startswith(underlying.upper()):
            rest = str(symbol)[len(underlying):]
        else:
            m = re.match(r"^(?P<underlying>[A-Z0-9&_\-]*[A-Z][A-Z0-9&_\-]*?)(?P<rest>\d.*)$", symbol)
            if m:
                underlying = m.group("underlying")
                rest = m.group("rest")
        if underlying and rest:
            underlying_variants = {underlying}
            underlying_variants.add(underlying.replace("&", ""))
            underlying_variants.add(underlying.replace("&", "_"))
            underlying_variants.add(underlying.replace("_", ""))
            underlying_variants.add(underlying.replace("-", ""))
            if underlying.endswith("H") and len(underlying) > 1:
                underlying_variants.add(underlying[:-1])
                underlying_variants.add(underlying.replace("&", "")[:-1])
                underlying_variants.add(underlying.replace("&", "_")[:-1])
                underlying_variants.add(underlying.replace("_", "")[:-1])
            for u in list(underlying_variants):
                if u:
                    variants.append(f"{u}{rest}")
        sc_variants = []
        for v in variants:
            if "&" in v:
                sc_variants.append(v.replace("&", "_"))
                sc_variants.append(v.replace("&", ""))
            if "_" in v:
                sc_variants.append(v.replace("_", "&"))
                sc_variants.append(v.replace("_", ""))
        variants.extend(sc_variants)
        if len(symbol) > 5:
            months = ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"]
            for i, mo in enumerate(months):
                if mo in symbol:
                    month_num = str(i + 1)
                    m_variants = []
                    for v in variants:
                        if mo in v:
                            m_variants.append(v.replace(mo, month_num))
                    variants.extend(m_variants)
                    break
        variants.extend(self._index_weekly_symbol_encoding_variants(symbol))
        # Only promote weekly → monthly when Groww monthly expiry matches the requested day.
        if parsed and isinstance(parsed.get("expiry"), datetime.date):
            same_exp_monthly = self._same_expiry_monthly_variant(symbol)
            if same_exp_monthly:
                variants.append(same_exp_monthly)
        else:
            monthly_alpha = self._index_monthly_alpha_variant(symbol)
            if monthly_alpha:
                variants.append(monthly_alpha)
        return list(dict.fromkeys(variants))

    @staticmethod
    def _parse_index_weekly_numeric(s: str) -> dict | None:
        """
        Index weekly after YY (NSE-style):
          - Jan–Sep: digit 1–9 + DD + strike
          - Oct–Dec: letter O/N/D + DD + strike
          - Legacy/mis-built: 10|11|12 or zero-padded 0M + DD + strike
        """
        m = re.match(
            r"^(?P<underlying>[A-Z&_\-]+)(?P<yy>\d{2})(?P<body>.+)(?P<option_type>CE|PE)$",
            s,
        )
        if not m:
            m = re.match(
                r"^(?P<underlying>\d+[A-Z][A-Z0-9&_\-]*)(?P<yy>\d{2})(?P<body>.+)(?P<option_type>CE|PE)$",
                s,
            )
        if not m:
            return None
        # Reject monthly-alpha bodies (handled by the other parser branch).
        body = m.group("body")
        if re.match(
            r"^(JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC)",
            body,
        ):
            return None

        yy_s = m.group("yy")
        mm: int | None = None
        dd: int | None = None
        strike: str = ""

        def _weekly_parts(month: int, day: int, strike_s: str):
            if month < 1 or month > 12 or day < 1 or day > 31 or not str(strike_s).isdigit():
                return None
            try:
                exp_date = datetime.date(2000 + int(yy_s), month, day)
            except ValueError:
                return None
            return month, day, strike_s, exp_date

        parsed_week = None
        # Letter codes O/N/D (Oct/Nov/Dec weeklies).
        if body and body[0] in "OND" and len(body) >= 3 and body[1:3].isdigit():
            parsed_week = _weekly_parts(weekly_token_to_month(body[0]), int(body[1:3]), body[3:])
        # Official NSE Jan–Sep: single digit month + DD + strike.
        # Prefer this over legacy 10/11/12 so NIFTY2710525400PE is 5 Jan, not Oct.
        if parsed_week is None and body and body[0] in "123456789" and len(body) >= 3 and body[1:3].isdigit():
            parsed_week = _weekly_parts(int(body[0]), int(body[1:3]), body[3:])
        if parsed_week is None and body.startswith(("10", "11", "12")) and len(body) >= 4 and body[2:4].isdigit():
            # Legacy numeric Oct–Dec (incorrect vs NSE, but parse for in-flight symbols).
            parsed_week = _weekly_parts(int(body[:2]), int(body[2:4]), body[4:])
        if parsed_week is None and body.startswith("0") and len(body) >= 4 and body[0:2].isdigit() and body[2:4].isdigit():
            parsed_week = _weekly_parts(int(body[0:2]), int(body[2:4]), body[4:])
        if parsed_week is None:
            return None
        mm, dd, strike, exp = parsed_week
        return {
            "underlying": m.group("underlying"),
            "yy": yy_s,
            "month_num": mm,
            "day": dd,
            "month_abbr": "",
            "strike": strike,
            "option_type": m.group("option_type"),
            "expiry": exp,
        }

    @staticmethod
    def _parse_option_symbol_parts(symbol: str) -> dict | None:
        """
        Parse Groww option trading symbols into comparable components.
        Supports:
          - Index weekly: NIFTY2650524200CE (yy + m + dd + strike + opt, padded or compact month)
          - Stock monthly: WIPRO26APR200PE, 360ONE26AUG1180CE (yy + MON + strike + opt)
        """
        s = broker_symbol(symbol).upper().strip()
        if not s:
            return None
        m = re.match(
            r"^(?P<underlying>[A-Z0-9&_\-]*[A-Z][A-Z0-9&_\-]*?)"
            r"(?P<yy>\d{2})"
            r"(?P<month_abbr>JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC)"
            r"(?P<strike>\d+)"
            r"(?P<option_type>CE|PE)$",
            s,
        )
        if m:
            month_map = {
                "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
                "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
            }
            month_num = month_map.get(m.group("month_abbr"), 0)
            return {
                "underlying": m.group("underlying"),
                "yy": m.group("yy"),
                "month_num": month_num,
                "day": None,
                "month_abbr": m.group("month_abbr"),
                "strike": m.group("strike"),
                "option_type": m.group("option_type"),
                "expiry": None,
            }

        return Trader._parse_index_weekly_numeric(s)

    def _fallback_option_candidates(self, symbol: str) -> list[str]:
        """
        Build nearest-match fallback symbols when direct lookup variants miss.
        Matches by underlying + strike + option_type, then prefers closest expiry.
        """
        target = self._parse_option_symbol_parts(symbol)
        if not target:
            return []

        self._load_local_instrument_cache()
        if not self._instrument_cache:
            return []

        candidates: list[tuple[int, str]] = []
        today = datetime.date.today()
        is_index = str(target.get("underlying") or "").upper() in self.INDEX_UNDERLYINGS
        for (_, trading_symbol), row in self._instrument_cache.items():
            if str(row.get("segment") or "").upper() != self.SMART_SEGMENT:
                continue
            parsed = self._parse_option_symbol_parts(trading_symbol)
            if not parsed:
                continue
            if (
                parsed["underlying"] != target["underlying"]
                or parsed["strike"] != target["strike"]
                or parsed["option_type"] != target["option_type"]
            ):
                continue

            score = 999999
            tgt_exp = target.get("expiry")
            got_exp = parsed.get("expiry")
            if is_index:
                # Index policy: only non-stale weeklies; prefer exact target expiry,
                # else nearest future active expiry available in broker instruments.
                if not isinstance(got_exp, datetime.date) or got_exp < today:
                    continue
                if isinstance(tgt_exp, datetime.date) and got_exp == tgt_exp:
                    score = 0
                else:
                    score = (got_exp - today).days
            else:
                # Stock policy: only current-month active contracts.
                if parsed.get("yy") != str(today.year)[-2:] or int(parsed.get("month_num") or 0) != int(today.month):
                    continue
                if isinstance(got_exp, datetime.date) and got_exp < today:
                    continue
                score = 1 if parsed.get("yy") == target.get("yy") else 2
            candidates.append((score, trading_symbol))

        candidates.sort(key=lambda x: (x[0], x[1]))
        return [sym for _, sym in candidates[:20]]

    @staticmethod
    def _underlying_match(a: str, b: str) -> bool:
        a0 = re.sub(r"[^A-Z0-9]", "", str(a or "").upper())
        b0 = re.sub(r"[^A-Z0-9]", "", str(b or "").upper())
        if not a0 or not b0:
            return False
        return a0 == b0 or a0.startswith(b0) or b0.startswith(a0)

    def _active_contract_candidates(self, trade_data: dict, requested_symbol: str) -> list[str]:
        """
        Resolve active contracts from instrument chain using contract keys:
        underlying + strike + option_type.
        """
        strike = re.sub(r"[^\d]", "", str(trade_data.get("strike") or ""))
        option_type = str(trade_data.get("option_type") or "").upper().strip()
        underlying_hint = str(
            trade_data.get("official_symbol")
            or trade_data.get("underlying")
            or trade_data.get("stock")
            or ""
        ).upper()

        req_parts = self._parse_option_symbol_parts(requested_symbol)
        if not strike and req_parts:
            strike = str(req_parts.get("strike") or "")
        if option_type not in ("CE", "PE") and req_parts:
            option_type = str(req_parts.get("option_type") or "").upper()
        if not underlying_hint and req_parts:
            underlying_hint = str(req_parts.get("underlying") or "")

        if not strike or option_type not in ("CE", "PE") or not underlying_hint:
            return []

        self._load_local_instrument_cache()
        if not self._instrument_cache:
            return []

        today = datetime.date.today()
        is_index = self._is_index_option_trade(
            {
                "official_symbol": underlying_hint,
                "stock": requested_symbol,
                "trading_symbol": requested_symbol,
            }
        )
        req_exp = req_parts.get("expiry") if req_parts else None

        ranked: list[tuple[int, str]] = []
        for (_, trading_symbol), row in self._instrument_cache.items():
            if str(row.get("segment") or "").upper() != self.SMART_SEGMENT:
                continue
            parsed = self._parse_option_symbol_parts(trading_symbol)
            if not parsed:
                continue
            if str(parsed.get("strike") or "") != strike:
                continue
            if str(parsed.get("option_type") or "") != option_type:
                continue
            if not self._underlying_match(parsed.get("underlying"), underlying_hint):
                continue

            exp = parsed.get("expiry")
            if is_index:
                # Index contracts can appear in two forms:
                # - Weekly numeric: NIFTY2650523800PE (has explicit date)
                # - Monthly alpha:   NIFTY26APR23800PE (month-only symbol)
                #
                # When the *requested* symbol is weekly (parsed calendar expiry), do not
                # substitute month-only or another week's contract from CSV — wrong LTP
                # and wrong fills (e.g. NIFTY26MAY24200CE vs NIFTY26050524200CE).
                if isinstance(req_exp, datetime.date):
                    if not isinstance(exp, datetime.date) or exp != req_exp:
                        continue
                if isinstance(exp, datetime.date):
                    if exp < today:
                        continue
                    if isinstance(req_exp, datetime.date) and exp == req_exp:
                        score = 0
                    else:
                        score = 10 + max((exp - today).days, 0)
                else:
                    # Month-only index contracts: accept current/next active months.
                    yy = str(parsed.get("yy") or "")
                    mm = int(parsed.get("month_num") or 0)
                    if not yy or mm <= 0:
                        continue
                    cur_yy = int(str(today.year)[-2:])
                    cur_mm = int(today.month)
                    cand_yy = int(yy)
                    month_delta = (cand_yy - cur_yy) * 12 + (mm - cur_mm)
                    if month_delta < 0 or month_delta > 2:
                        continue
                    # Prefer current month monthly over farther monthlies.
                    score = 40 + (month_delta * 31)
            else:
                # Stock monthly:
                # 1) If signal carries explicit month/year, honor it.
                # 2) If missing/invalid, fall back to current active month.
                req_yy = str(req_parts.get("yy") or "") if req_parts else ""
                req_mm = int(req_parts.get("month_num") or 0) if req_parts else 0
                cand_yy = str(parsed.get("yy") or "")
                cand_mm = int(parsed.get("month_num") or 0)

                if req_yy and req_mm > 0:
                    if cand_yy != req_yy or cand_mm != req_mm:
                        continue
                else:
                    if cand_yy != str(today.year)[-2:] or cand_mm != int(today.month):
                        continue
                if isinstance(exp, datetime.date) and exp < today:
                    continue
                score = 100 + (0 if str(trading_symbol).upper() == str(requested_symbol).upper() else 1)
            ranked.append((score, trading_symbol))

        ranked.sort(key=lambda x: (x[0], x[1]))
        return [sym for _, sym in ranked[:30]]

    def _resolution_reason(self, requested_symbol: str, resolved_symbol: str) -> str:
        req = self._parse_option_symbol_parts(requested_symbol)
        got = self._parse_option_symbol_parts(resolved_symbol)
        if not req or not got:
            return "fallback_unparsed"
        if str(requested_symbol).upper() == str(resolved_symbol).upper():
            return "exact_match"
        req_exp = req.get("expiry")
        got_exp = got.get("expiry")
        if isinstance(req_exp, datetime.date) and isinstance(got_exp, datetime.date):
            if got_exp == req_exp:
                return "same_expiry_variant"
            return "nearest_future_weekly"
        if isinstance(got_exp, datetime.date):
            return "weekly_selected"
        return "monthly_fallback_selected"

    def _is_policy_compatible_contract(self, *, requested: str, candidate: str, is_index: bool) -> bool:
        """
        Enforce active-contract policy for fallback substitutions:
          - Index options: candidate must be same expiry as requested and non-stale.
          - Stock options: candidate must be in current month/year and non-stale.
        """
        req = self._parse_option_symbol_parts(requested)
        got = self._parse_option_symbol_parts(candidate)
        if not req or not got:
            return False

        today = datetime.date.today()
        if is_index:
            req_exp = req.get("expiry")
            got_exp = got.get("expiry")
            if not isinstance(req_exp, datetime.date) or not isinstance(got_exp, datetime.date):
                return False
            if got_exp < today:
                return False
            # Same calendar expiry only (no other week / no monthly via this path).
            return got_exp == req_exp

        # Stock options are monthly; enforce current active month.
        year_now_2d = str(today.year)[-2:]
        month_now = int(today.month)
        got_month = int(got.get("month_num") or 0)
        if got.get("yy") != year_now_2d or got_month != month_now:
            return False
        # If a day exists (non-monthly format), do not allow stale.
        got_exp = got.get("expiry")
        if isinstance(got_exp, datetime.date) and got_exp < today:
            return False
        return True

    def _resolve_option_instrument(self, trade_data: dict):
        """
        Returns (exchange, trading_symbol, segment, instrument_dict) or
        (None, None, None, None).
        """
        symbol = trade_data.get("stock")
        if not symbol:
            return None, None, None, None
        self.warm_instruments_cache()
        is_index = self._is_index_option_trade(trade_data)

        tried: set[tuple[str, str]] = set()

        def exchanges_for_lookup() -> list[str]:
            # Options are listed in derivative exchanges; keep cash exchanges only as fallback.
            if is_index:
                return ["NFO", "BFO", "NSE", "BSE"]
            return ["NFO", "NSE", "BFO", "BSE"]

        def try_symbols(candidates: list[str]):
            exchanges = exchanges_for_lookup()
            for sym_variant in candidates:
                for ex in exchanges:
                    key = (ex, sym_variant)
                    if key in tried:
                        continue
                    tried.add(key)
                    try:
                        res = self._get_instrument(exchange=ex, trading_symbol=sym_variant)
                        if res and res.get("segment"):
                            return res["exchange"], sym_variant, res["segment"], res
                    except RecursionError:
                        raise
                    except Exception:
                        continue
            return None

        variants = self._variant_list(symbol)
        if str(trade_data.get("expiry_format") or "").lower() == "monthly":
            u = str(trade_data.get("official_symbol") or "").upper().strip()
            strike = re.sub(r"[^\d]", "", str(trade_data.get("strike") or ""))
            ot = str(trade_data.get("option_type") or "").upper().strip()
            mon = str(trade_data.get("expiry_month") or "").upper().strip()[:3]
            yy = str(trade_data.get("expiry_year") or "")[-2:]
            if u and strike and ot in ("CE", "PE") and mon and yy:
                monthly_sym = f"{u}{yy}{mon}{strike}{ot}"
                variants = list(dict.fromkeys([monthly_sym] + variants))
        active_candidates = self._active_contract_candidates(trade_data, symbol)
        # Resolve the exact constructed symbol (Groww API) before CSV chain matches.
        # Packaged instruments.csv can lag or omit a weekly while still listing monthlies;
        # trying active_candidates first used to pin LTP/orders to the wrong contract.
        hit = try_symbols(list(dict.fromkeys(variants)))
        if hit:
            reason = self._resolution_reason(symbol, hit[1])
            logger.info(
                f"[STAGE 4] Contract resolution: requested={symbol} resolved={hit[1]} "
                f"exchange={hit[0]} segment={hit[2]} reason={reason}"
            )
            return hit

        hit = try_symbols(active_candidates)
        if hit:
            reason = self._resolution_reason(symbol, hit[1])
            logger.info(
                f"[STAGE 4] Contract resolution: requested={symbol} resolved={hit[1]} "
                f"exchange={hit[0]} segment={hit[2]} reason={reason}"
            )
            return hit

        # Try broader, nearest-expiry candidates from local instruments fallback.
        fallback_variants = [
            s
            for s in self._fallback_option_candidates(symbol)
            if self._is_policy_compatible_contract(requested=symbol, candidate=s, is_index=is_index)
        ]
        hit = try_symbols(fallback_variants)
        if hit:
            logger.info(
                f"[STAGE 4] Instrument resolved via fallback candidate: requested={symbol} resolved={hit[1]}"
            )
            return hit

        # Last attempt: refresh Groww instrument dataframe and retry once.
        if self.client is not None:
            try:
                self.client.get_all_instruments()
            except Exception as e:
                logger.debug(f"Groww instrument refresh on miss failed: {e}")
            hit = try_symbols(variants + fallback_variants)
            if hit:
                logger.info(
                    f"[STAGE 4] Instrument resolved after refresh: requested={symbol} resolved={hit[1]}"
                )
                return hit
        return None, None, None, None

    @staticmethod
    def _extract_lot_size(instrument: dict | None) -> int | None:
        if not isinstance(instrument, dict):
            return None
        for key in ("lot_size", "lotSize", "quantity_lot_size", "qty_lot_size", "lot"):
            val = instrument.get(key)
            try:
                v = int(float(val))
                if v > 0:
                    return v
            except Exception:
                continue
        return None

    @classmethod
    def _is_index_option_trade(cls, trade_data: dict) -> bool:
        for k in ("official_symbol", "underlying", "stock", "trading_symbol"):
            if is_index_fno(str(trade_data.get(k) or "")):
                return True
        return False

    def _segment_lots_caps(self, trade_data: dict) -> tuple[int, int]:
        if self._is_index_option_trade(trade_data):
            return int(Config.INDEX_MIN_LOTS), int(Config.INDEX_MAX_LOTS)
        return int(Config.STOCK_MIN_LOTS), int(Config.STOCK_MAX_LOTS)

    @staticmethod
    def _optional_lot_override(raw) -> int | None:
        if raw is None or raw == "":
            return None
        try:
            lots = int(raw)
        except (TypeError, ValueError):
            return None
        return lots if lots >= 1 else None

    def _fixed_lots_count(self, is_index: bool) -> int:
        """Fixed-mode lots for this account, falling back to the global default."""
        override = getattr(
            self,
            "index_order_lots" if is_index else "stock_order_lots",
            None,
        )
        if override is not None:
            try:
                lots = int(override)
            except (TypeError, ValueError):
                lots = 0
            if lots >= 1:
                cap = int(Config.INDEX_MAX_LOTS if is_index else Config.STOCK_MAX_LOTS)
                return min(cap, lots)
        default = (
            Config.INDEX_ORDER_LOTS_COUNT if is_index else Config.STOCK_ORDER_LOTS_COUNT
        )
        return max(1, int(default))

    @staticmethod
    def _signal_lots_from_trade(trade_data: dict) -> int:
        try:
            n = int(float(trade_data.get("signal_lots") or 0))
        except Exception:
            return 0
        return n if n >= 1 else 0

    @staticmethod
    def _is_buy_entry_trade(trade_data: dict) -> bool:
        return str(trade_data.get("action") or "").upper().strip() == "BUY"

    def _entry_ref_for_risk(self, trade_data: dict) -> float:
        # Sizing reference for BUY: use range minimum (best-case entry).
        er = trade_data.get("entry_range") or [0, 0]
        if isinstance(er, list) and len(er) >= 2:
            try:
                lo = float(er[0])
                if lo > 0:
                    return lo
            except Exception:
                pass
        return self._num_or(trade_data.get("buy_range_min"), 0.0)

    def _open_portfolio_risk_inr(self) -> float:
        trades = self._load_active_trades()
        total = 0.0
        for _, raw in trades.items():
            rec = self._normalize_active_trade_record(raw)
            side = str(rec.get("entry_side") or "BUY").upper()
            if side != "BUY":
                continue
            entry = self._num_or(rec.get("entry_avg_price"), 0.0)
            sl = self._num_or(rec.get("sl_true"), self._num_or(rec.get("stop_loss"), 0.0))
            qty = int(self._num_or(rec.get("entry_qty"), 0))
            if entry <= 0 or sl <= 0 or qty <= 0:
                continue
            risk_pts = max(entry - sl, 0.0)
            total += risk_pts * qty
        return total

    def _risk_based_lots(self, trade_data: dict, instrument: dict | None) -> tuple[int, dict]:
        diag = {
            "mode": "risk",
            "reason": "",
            "risk_budget_inr": 0.0,
            "per_trade_budget_inr": 0.0,
            "portfolio_budget_inr": 0.0,
            "remaining_portfolio_budget_inr": 0.0,
            "risk_per_lot_inr": 0.0,
            "open_portfolio_risk_inr": 0.0,
            "entry_ref": 0.0,
            "sl": 0.0,
            "raw_lots": 0,
            "used_lots": 0,
        }
        lot_size = self._extract_lot_size(instrument) or int(self._num_or(trade_data.get("lot_size"), 0))
        if lot_size <= 0:
            diag["reason"] = "missing_lot_size"
            return 0, diag
        if not self._is_buy_entry_trade(trade_data):
            diag["reason"] = "non_buy_entry"
            return 0, diag
        entry_ref = self._entry_ref_for_risk(trade_data)
        sl = self._num_or(trade_data.get("stop_loss"), 0.0)
        if entry_ref <= 0 or sl <= 0 or entry_ref <= sl:
            diag["reason"] = "invalid_entry_or_sl"
            return 0, diag

        cap = float(self.account_capital_inr or 0.0)
        if cap <= 0:
            diag["reason"] = "missing_account_capital"
            return 0, diag
        per_trade_budget = cap * float(Config.RISK_PCT_PER_TRADE)
        portfolio_budget = cap * float(Config.MAX_TOTAL_OPEN_RISK_PCT)
        open_risk = self._open_portfolio_risk_inr()
        remaining = max(portfolio_budget - open_risk, 0.0)
        effective_budget = min(per_trade_budget, remaining)
        diag["per_trade_budget_inr"] = per_trade_budget
        diag["portfolio_budget_inr"] = portfolio_budget
        diag["remaining_portfolio_budget_inr"] = remaining

        risk_per_lot = (entry_ref - sl) * float(lot_size)
        if risk_per_lot <= 0 or effective_budget <= 0:
            diag["reason"] = "no_budget_or_invalid_risk"
            diag["risk_budget_inr"] = effective_budget
            diag["risk_per_lot_inr"] = risk_per_lot
            diag["open_portfolio_risk_inr"] = open_risk
            diag["entry_ref"] = entry_ref
            diag["sl"] = sl
            return 0, diag

        raw_lots = int(effective_budget // risk_per_lot)
        min_lots, max_lots = self._segment_lots_caps(trade_data)
        used_lots = raw_lots
        if used_lots > 0:
            used_lots = max(min_lots, min(max_lots, used_lots))

        diag.update(
            {
                "risk_budget_inr": effective_budget,
                "risk_per_lot_inr": risk_per_lot,
                "open_portfolio_risk_inr": open_risk,
                "entry_ref": entry_ref,
                "sl": sl,
                "raw_lots": raw_lots,
                "used_lots": used_lots,
            }
        )
        return used_lots, diag

    def _compute_order_quantity(self, trade_data: dict, instrument: dict | None = None) -> int:
        """
        quantity = lot_size * fixed lots (account override, else global default).
        A stated signal_lots count wins for that trade only.
        Falls back to trade_data.quantity, then Config.ORDER_QUANTITY.
        """
        explicit = trade_data.get("quantity")
        try:
            q = int(float(explicit))
            if q > 0:
                return q
        except Exception:
            pass

        lot_size = self._extract_lot_size(instrument)
        if not lot_size:
            try:
                stored_lot = int(float(trade_data.get("lot_size") or 0))
            except Exception:
                stored_lot = 0
            if stored_lot > 0:
                lot_size = stored_lot
        if lot_size:
            signal_lots = self._signal_lots_from_trade(trade_data)
            if signal_lots > 0:
                _min_lots, max_lots = self._segment_lots_caps(trade_data)
                used_lots = min(signal_lots, max(1, int(max_lots)))
                if used_lots != signal_lots:
                    logger.warning(
                        f"[STAGE 4] Signal lots {signal_lots} exceeds max {max_lots}; "
                        f"using {used_lots} lots for this trade."
                    )
                trade_data["sizing_mode_used"] = "signal"
                trade_data["signal_lots_used"] = used_lots
                return int(lot_size) * int(used_lots)
            is_index = self._is_index_option_trade(trade_data)
            force_fixed = str(trade_data.get("size_override_mode") or "").upper().strip() == "FIXED"
            sizing_mode = (
                str(Config.INDEX_POSITION_SIZING_MODE if is_index else Config.STOCK_POSITION_SIZING_MODE)
                .strip()
                .lower()
            )
            if force_fixed:
                sizing_mode = "fixed"
            if sizing_mode == "risk":
                lots, diag = self._risk_based_lots(trade_data, instrument)
                if lots > 0:
                    trade_data["sizing_mode_used"] = "risk"
                    trade_data["sizing_diag"] = diag
                    return int(lot_size) * int(lots)
                # Risk mode could not size; follow configured fallback.
                fallback = str(Config.RISK_MODE_ON_ZERO_LOTS or "fixed").strip().lower()
                if fallback != "fixed":
                    trade_data["sizing_mode_used"] = "risk_skip"
                    trade_data["sizing_diag"] = diag
                    return 0
                trade_data["sizing_mode_used"] = "fixed_fallback"
                trade_data["sizing_diag"] = diag
            lots = self._fixed_lots_count(is_index)
            trade_data.setdefault("sizing_mode_used", "fixed")
            return lot_size * lots

        return int(Config.ORDER_QUANTITY)

    def _fetch_ltp(self, exchange: str, trading_symbol: str, segment: str) -> float:
        if self.client is None:
            return 0.0
        exchanges = self._quote_exchanges_for_symbol(exchange, trading_symbol)
        last_error = None
        for quote_ex in exchanges:
            cache_key = (str(quote_ex or ""), str(trading_symbol or ""), str(segment or ""))
            now = time.time()
            with _LTP_CACHE_LOCK:
                cached = _LTP_CACHE.get(cache_key)
                if cached and cached[0] > 0 and (now - cached[1]) <= _LTP_CACHE_TTL_SEC:
                    return float(cached[0])
            rate_limited = False
            for attempt in range(2):
                try:
                    ltp_res = self.client.get_ltp(
                        exchange_trading_symbols=f"{quote_ex}_{trading_symbol}", segment=segment
                    )
                    v = ltp_res.get(f"{quote_ex}_{trading_symbol}", ltp_res.get("ltp", 0))
                    price = float(v) if v else 0.0
                    if price > 0:
                        with _LTP_CACHE_LOCK:
                            _LTP_CACHE[cache_key] = (price, time.time())
                        return price
                    break
                except Exception as e:
                    last_error = e
                    rate_limited = bool(_LTP_RATE_LIMIT_RE.search(str(e)))
                    logger.warning(f"get_ltp failed for {quote_ex}_{trading_symbol} ({segment}): {e}")
                    if rate_limited and attempt == 0:
                        time.sleep(0.4)
                        continue
                    break
            if rate_limited:
                with _LTP_CACHE_LOCK:
                    cached = _LTP_CACHE.get(cache_key)
                    if cached and cached[0] > 0 and (time.time() - cached[1]) <= _LTP_STALE_SEC:
                        logger.info(
                            f"get_ltp using shared cached quote for {quote_ex}_{trading_symbol} after rate limit."
                        )
                        return float(cached[0])
        if last_error is None:
            logger.warning(f"get_ltp returned 0 for {trading_symbol} ({segment})")
        return 0.0

    def _quote_exchanges_for_symbol(self, exchange: str, trading_symbol: str) -> list[str]:
        parsed = self._parse_option_symbol_parts(trading_symbol) or {}
        underlying = str(parsed.get("underlying") or "").upper()
        ordered: list[str] = []
        if underlying in ("SENSEX", "BANKEX"):
            ordered.extend(["BSE", "BFO"])
        raw = str(exchange or "").upper().strip()
        if raw and raw not in ordered:
            ordered.append(raw)
        if not ordered:
            ordered.append("NSE")
        return ordered

    def _ltp_suffix_for_symbol(self, symbol: str) -> str:
        """Best-effort LTP suffix for order-related user alerts."""
        symbol = broker_symbol(symbol)
        if not symbol or self.client is None:
            return ""
        try:
            pos, _ = self._get_open_position_for_symbol(symbol)
            exchange = str((pos or {}).get("exchange") or "")
            if not exchange:
                exchange = self._quote_exchanges_for_symbol("", symbol)[0]
            segment = str((pos or {}).get("segment") or self.SMART_SEGMENT)
            ltp = self._fetch_ltp(exchange, symbol, segment)
            if ltp > 0:
                return f" | LTP={ltp:.2f}"
        except Exception:
            return ""
        return ""

    def _ltp_in_range(self, trade_data: dict, ltp: float) -> bool:
        if not ltp:
            return False
        low, high = trade_data.get("entry_range", [0, 999999])
        return low <= ltp <= high

    @staticmethod
    def _range_high(trade_data: dict) -> float | None:
        er = trade_data.get("entry_range")
        if not er or len(er) < 2:
            return None
        try:
            return float(er[1])
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _range_low(trade_data: dict) -> float | None:
        er = trade_data.get("entry_range")
        if not er or len(er) < 2:
            return None
        try:
            return float(er[0])
        except (TypeError, ValueError):
            return None

    def _buy_ltp_above_range_max(self, trade_data: dict, ltp: float) -> bool:
        """BUY only: premium already above signal max."""
        if (trade_data.get("action") or "BUY").upper() != "BUY":
            return False
        high = self._range_high(trade_data)
        if high is None:
            return False
        return ltp > high

    def _sell_ltp_below_range_min(self, trade_data: dict, ltp: float) -> bool:
        """SELL only: premium below signal min — too little credit (no limit / no LTP queue)."""
        if (trade_data.get("action") or "BUY").upper() != "SELL":
            return False
        low = self._range_low(trade_data)
        if low is None:
            return False
        return ltp < low

    @staticmethod
    def _limit_price_for_single_entry(trade_data: dict) -> float | None:
        """BUY: max pay = range low (patient). SELL: min credit = range low."""
        override = trade_data.get("limit_price_override")
        if override is not None:
            try:
                ov = float(override)
                if ov > 0:
                    return ov
            except Exception:
                pass
        er = trade_data.get("entry_range") or [0, 0]
        if len(er) < 2:
            return None
        low, high = float(er[0]), float(er[1])
        action = (trade_data.get("action") or "BUY").upper()
        if action == "BUY":
            return low
        if action == "SELL":
            return low
        return None

    @staticmethod
    def _order_status_upper_blob(resp: dict) -> str:
        if not resp:
            return ""
        try:
            return json.dumps(resp).upper()
        except Exception:
            return str(resp).upper()

    @staticmethod
    def _walk_order_status(resp) -> str | None:
        """'good' = filled, 'bad' = terminal failure, None = still open / unknown."""
        bad_kw = ("REJECT", "CANCEL", "FAIL", "EXPIRE")
        good_kw = ("FILL", "COMPLETE", "EXECUTE", "DONE")

        def walk(o):
            if isinstance(o, dict):
                for k, v in o.items():
                    lk = str(k).lower()
                    if lk in (
                        "status",
                        "order_status",
                        "order_status_message",
                        "oms_order_status",
                        "order_state",
                    ) and isinstance(v, str):
                        u = v.upper()
                        if "CANCEL" in u and any(w in u for w in ("REQUEST", "PENDING", "INITIATED")):
                            return None
                        if "PARTIAL" in u and not any(b in u for b in bad_kw):
                            return None
                        if any(b in u for b in bad_kw):
                            return "bad"
                        if any(g in u for g in good_kw):
                            return "good"
                    r = walk(v)
                    if r:
                        return r
            elif isinstance(o, list):
                for x in o:
                    r = walk(x)
                    if r:
                        return r
            return None

        return walk(resp)

    def _order_status_filled(self, resp: dict) -> bool:
        return self._walk_order_status(resp) == "good"

    def _order_status_bad_terminal(self, resp: dict) -> bool:
        return self._walk_order_status(resp) == "bad"

    def _attach_oco_after_buy_safe(
        self,
        trade_data: dict,
        exchange: str,
        symbol: str,
        segment: str,
        product_type: str = "NRML",
        *,
        entry_order_id: str | None = None,
        entry_avg_price: float | None = None,
    ) -> str | None:
        try:
            return self._attach_oco_after_buy(
                trade_data,
                exchange,
                symbol,
                segment,
                product_type,
                entry_order_id=entry_order_id,
                entry_avg_price=entry_avg_price,
            )
        except Exception as e:
            logger.warning(
                f"[STAGE 4] OCO attach failed after fill for {symbol}: {e}. "
                "Entry stays filled; protection will retry without a new buy."
            )
            try:
                existing = self._pf_find(symbol)
                if existing:
                    return self._pf_summary(existing)
            except Exception as lookup_error:
                logger.warning(f"[PROTECTION] Could not read fallback state for {symbol}: {lookup_error}")
            retry = self._retry_protection_for_symbol(symbol, trade_data)
            if retry.startswith("🛡️") or "Position is not protected" in retry:
                return retry
            return None

    @serialized_protection
    @split_entry_context
    def _attach_oco_after_buy(
        self,
        trade_data: dict,
        exchange: str,
        symbol: str,
        segment: str,
        product_type: str = "NRML",
        *,
        entry_order_id: str | None = None,
        entry_avg_price: float | None = None,
    ) -> str | None:
        if not self._should_attach_oco(trade_data):
            return None
        signal_targets = self._signal_targets(trade_data)
        if not signal_targets:
            return None
        broker_sl = self._round_price_to_tick(float(trade_data["stop_loss"]), mode="nearest")
        if broker_sl <= 0:
            raise RuntimeError(f"Invalid stop loss after tick-rounding: {trade_data.get('stop_loss')}")
        quantity = int(trade_data.get("quantity") or self._compute_order_quantity(trade_data))
        lot_size = int(trade_data.get("lot_size") or 0)
        try:
            plan = self._build_oco_legs_plan(total_qty=quantity, lot_size=lot_size, signal_targets=signal_targets)
        except Exception as e:
            logger.warning(f"Multi-target split config invalid; falling back to single target OCO: {e}")
            plan = [{"qty": quantity, "target_signal": float(signal_targets[0]), "target_index": 1}]
        if not plan:
            return None

        existing_fallback = self._pf_find(symbol)
        if existing_fallback:
            # An additional fill on an already managed trade needs its own protection.
            if entry_order_id and str(entry_order_id) not in existing_fallback.setdefault("entry_ids", []):
                existing_fallback["entry_ids"].append(str(entry_order_id))
                added = [
                    {
                        "qty": int(l["qty"]),
                        "target_index": int(l.get("target_index") or 1),
                        "target_signal": float(l["target_signal"]),
                        "sl": float(broker_sl),
                    }
                    for l in plan
                ]
                if existing_fallback.get("initialized"):
                    existing_fallback.setdefault("added_legs", []).extend(added)
                self._pf_save(existing_fallback)
                self._pf_sync(existing_fallback)
            return self._pf_summary(self._pf_get(existing_fallback["key"]))

        if self.protection_mode() == "REGULAR":
            return self._pf_start(
                symbol,
                exchange=exchange,
                segment=segment,
                initial_plan=plan,
            )

        created_legs: list[dict] = []
        oco_warnings: list[str] = []
        _, broker_qty = self._get_open_position_for_symbol(symbol, product=product_type)
        for leg in plan:
            leg_qty = int(leg["qty"])
            live_sells = self._broker_open_sell_qty(symbol, product_type)
            if broker_qty > 0 and live_sells + leg_qty > abs(int(broker_qty)):
                warn = (
                    f"OCO create blocked for {symbol}: live sells {live_sells} + {leg_qty} "
                    f"would exceed position {broker_qty}."
                )
                logger.warning(f"[STAGE 4] {warn}")
                oco_warnings.append(warn)
                break
            leg_tgt_signal = float(leg["target_signal"])
            eff_tgt = self._take_profit_order_price(leg_tgt_signal)
            if eff_tgt <= 0:
                raise RuntimeError(f"Invalid buffered target for leg target={leg_tgt_signal}")
            oco_ref = str(uuid.uuid4())[:15]
            logger.info(
                f"OCO leg create {symbol}: qty={leg_qty}, target(signal={leg_tgt_signal}, broker={eff_tgt}), "
                f"sl={broker_sl}"
            )
            try:
                oco_resp = self._create_smart_order_logged(
                    _source="initial",
                    **self._pf_oco_request(
                        oco_ref, segment, symbol, leg_qty, product_type, exchange, eff_tgt, broker_sl
                    ),
                )
                self._pf_check_oco_response(oco_resp)
            except Exception as oco_error:
                return self._pf_handle_oco_failure(
                    symbol,
                    oco_error,
                    exchange=exchange,
                    segment=segment,
                    initial_plan=plan,
                    created_legs=created_legs,
                )
            logger.info(
                f"OCO leg response {symbol}: ref={oco_ref} target={eff_tgt} sl={broker_sl} "
                f"resp={(str(oco_resp) or '')[:500]}"
            )
            blob = self._order_status_upper_blob(oco_resp)
            if "TARGET" not in blob or "STOP" not in blob:
                logger.warning(
                    f"OCO leg response may be incomplete for {symbol}: ref={oco_ref} "
                    f"(target/sl fields not clearly present in response)"
                )
            smart_order_id = self._extract_smart_order_id(oco_resp, fallback=oco_ref)
            verify_payload = self._get_oco_order_payload(str(smart_order_id or ""))
            target_order_id, stop_order_id = self._extract_oco_leg_child_order_ids(verify_payload)
            has_target = self._oco_payload_has_target(verify_payload)
            has_stop = self._oco_payload_has_stop(verify_payload)
            if not (has_target and has_stop):
                logger.warning(
                    f"OCO leg verify failed for {symbol} id={smart_order_id} "
                    f"(target={has_target}, stop={has_stop}). Retrying once."
                )
                # Cancel potentially partial SL-only protection before re-create.
                try:
                    self.client.cancel_smart_order(
                        segment=self.client.SEGMENT_FNO,
                        smart_order_type=self.client.SMART_ORDER_TYPE_OCO,
                        smart_order_id=str(smart_order_id or ""),
                    )
                except Exception as ce:
                    logger.warning(f"OCO partial cancel failed for {symbol} id={smart_order_id}: {ce}")

                retry_ref = str(uuid.uuid4())[:15]
                try:
                    retry_resp = self._create_smart_order_logged(
                        _source="initial-verification-retry",
                        **self._pf_oco_request(
                            retry_ref, segment, symbol, leg_qty, product_type, exchange, eff_tgt, broker_sl
                        ),
                    )
                    self._pf_check_oco_response(retry_resp)
                except Exception as oco_error:
                    return self._pf_handle_oco_failure(
                        symbol,
                        oco_error,
                        exchange=exchange,
                        segment=segment,
                        initial_plan=plan,
                        created_legs=created_legs,
                    )
                logger.info(
                    f"OCO leg retry response {symbol}: ref={retry_ref} target={eff_tgt} sl={broker_sl} "
                    f"resp={(str(retry_resp) or '')[:500]}"
                )
                smart_order_id = self._extract_smart_order_id(retry_resp, fallback=retry_ref)
                verify_payload = self._get_oco_order_payload(str(smart_order_id or ""))
                target_order_id, stop_order_id = self._extract_oco_leg_child_order_ids(verify_payload)
                has_target = self._oco_payload_has_target(verify_payload)
                has_stop = self._oco_payload_has_stop(verify_payload)
                if not (has_target and has_stop):
                    warn = (
                        f"OCO leg incomplete on broker for {symbol} leg T{int(leg.get('target_index') or 1)} "
                        f"after create+retry (target={has_target}, stop={has_stop})."
                    )
                    logger.error(f"[STAGE 4] {warn}")
                    oco_warnings.append(warn)
            created_legs.append(
                {
                    "logical_leg_id": f"L{int(leg.get('target_index') or (len(created_legs) + 1))}",
                    "smart_order_id": str(smart_order_id or ""),
                    "qty": leg_qty,
                    "target_signal": leg_tgt_signal,
                    "target_broker": eff_tgt,
                    "target_index": int(leg.get("target_index") or 0),
                    "status": (
                        "ACTIVE"
                        if (has_target and has_stop)
                        else ("TARGET_ONLY" if has_target else "SL_ONLY" if has_stop else "BROKEN")
                    ),
                    "target_order_id": str(target_order_id or ""),
                    "stop_order_id": str(stop_order_id or ""),
                }
            )

        primary_order_id = str(created_legs[0]["smart_order_id"])
        protection_plan_legs: list[dict] = []
        for leg in created_legs:
            logical_leg_id = str(leg.get("logical_leg_id") or f"L{int(leg.get('target_index') or 1)}")
            protection_plan_legs.append(
                {
                    "logical_leg_id": logical_leg_id,
                    "target_index": int(self._num_or(leg.get("target_index"), 0)),
                    "allocated_qty": int(self._num_or(leg.get("qty"), 0)),
                    "target_signal_original": float(self._num_or(leg.get("target_signal"), 0.0)),
                    "target_signal_current": float(self._num_or(leg.get("target_signal"), 0.0)),
                    "target_broker_current": float(self._num_or(leg.get("target_broker"), 0.0)),
                    "sl_true_current": float(self._num_or(trade_data.get("stop_loss"), 0.0)),
                    "leg_state": (
                        "ACTIVE"
                        if str(leg.get("status") or "").upper() in ("ACTIVE", "TARGET_ONLY", "SL_ONLY")
                        else str(leg.get("status") or "STALE").upper()
                    ),
                    "current_smart_order_id": str(leg.get("smart_order_id") or ""),
                    "prior_smart_order_ids": [],
                    "last_broker_sync_at": self._now_ist_iso(),
                }
            )
        entry_qty_saved = int(trade_data.get("quantity") or 0)
        self._save_active_trade(
            symbol,
            primary_order_id,
            stop_loss=float(broker_sl),
            entry_side=str(trade_data.get("action") or "BUY").upper(),
            entry_qty=entry_qty_saved,
            remaining_qty=entry_qty_saved,
            product=str(product_type or self.DEFAULT_PRODUCT).upper(),
            lot_size=int(trade_data.get("lot_size") or 0),
            entry_avg_price=float(entry_avg_price or 0.0),
            opened_at_ist=self._now_ist_iso(),
            entry_order_id=str(entry_order_id or ""),
            spread_group_id=str(trade_data.get("spread_group_id") or ""),
            oco_legs=created_legs,
            signal_targets=list(signal_targets or []),
            sl_progress_stage="NONE",
            protection_plan_legs=protection_plan_legs,
            target=(
                float(created_legs[0].get("target_signal") or signal_targets[0])
                if len(created_legs) == 1
                else float(signal_targets[0])
            ),
        )
        # If broker accepted entry but protection is partial, immediately force a full
        # re-arm so the position ends up with complete multi-target OCO legs.
        all_legs_complete = all(str(l.get("status") or "").upper() == "ACTIVE" for l in created_legs)
        if not all_legs_complete:
            pos, pos_qty = self._get_open_position_for_symbol(
                symbol, product=str(product_type or self.DEFAULT_PRODUCT).upper()
            )
            if pos_qty > 0:
                try:
                    rec_now = self._get_active_trade_record(symbol) or {}
                    rec_now["protection_armed_date"] = ""
                    repaired, repair_alert = self._rearm_oco_for_open_position(
                        symbol, rec_now, pos or {}, force=True
                    )
                    if repaired:
                        refreshed = self._get_active_trade_record(symbol) or {}
                        created_legs = self._sorted_oco_legs(refreshed)
                        oco_warnings.append("Initial OCO attach was partial; auto re-arm completed.")
                    elif repair_alert:
                        oco_warnings.append(str(repair_alert))
                except Exception as e:
                    oco_warnings.append(f"Auto re-arm after partial OCO attach failed: {e}")
            else:
                oco_warnings.append(
                    f"Initial OCO attach partial for {symbol}; position not yet visible for immediate re-arm."
                )
        try:
            entry_basis = float(entry_avg_price or 0.0)
        except (TypeError, ValueError):
            entry_basis = 0.0
        try:
            sl_true = float(trade_data.get("stop_loss") or 0.0)
        except (TypeError, ValueError):
            sl_true = 0.0
        risk_pts = max(entry_basis - sl_true, 0.0)
        lot_size = int(trade_data.get("lot_size") or 0)

        leg_lines = []
        for i, l in enumerate(created_legs):
            tgt_signal = float(l["target_signal"])
            tgt_broker = float(l["target_broker"])
            leg_qty = int(l.get("qty") or 0)
            leg_lots = (float(leg_qty) / float(lot_size)) if lot_size > 0 else 0.0
            lots_text = f"{leg_lots:.2f}".rstrip("0").rstrip(".") if leg_lots > 0 else "n/a"
            if entry_basis > 0 and risk_pts > 0:
                reward_pts = max(tgt_signal - entry_basis, 0.0)
                rr = reward_pts / risk_pts
                risk_inr = risk_pts * float(leg_qty)
                reward_inr = reward_pts * float(leg_qty)
                rr_text = (
                    f" | risk ₹{risk_inr:.2f} ({risk_pts:.2f} pts)"
                    f", reward ₹{reward_inr:.2f} ({reward_pts:.2f} pts)"
                    f", R:R {rr:.2f}"
                )
            else:
                rr_text = " | R:R n/a"
            leg_lines.append(
                f"T{int(l.get('target_index') or (i + 1))} qty={leg_qty} (lots={lots_text}): signal {tgt_signal} → broker {tgt_broker}{rr_text}"
            )
        out = "Targets:\n" + "\n".join(leg_lines) + f"\nSL: {trade_data['stop_loss']}"
        if oco_warnings:
            out += "\n" + "\n".join([f"Warning: {w}" for w in oco_warnings])
        try:
            runner_msg = self.sync_single_lot_runner_for_symbol(symbol)
            if runner_msg:
                out += "\n" + runner_msg
        except Exception as e:
            logger.warning(f"[RUNNER] Immediate trail check failed for {symbol}: {e}")
        return out

    @serialized_protection
    @split_entry_context
    def _finalize_option_order(
        self,
        trade_data: dict,
        exchange: str,
        trading_symbol: str,
        segment: str,
        *,
        ltp: float | None = None,
    ) -> str:
        """Place MARKET order (+ optional OCO). Assumes range already OK or caller skipped check."""
        action = (trade_data.get("action") or "BUY").upper()
        ltp = self._fetch_ltp(exchange, trading_symbol, segment) if ltp is None else ltp
        symbol = trading_symbol

        if not self.place_entry_orders:
            if action == "BUY":
                dry_qty = int(trade_data.get("quantity") or 0)
                self._save_active_trade(
                    symbol,
                    self.DRY_RUN_PLACEHOLDER_ORDER_ID,
                    stop_loss=float(trade_data.get("stop_loss") or 0),
                    target=float(trade_data.get("target") or 0),
                    entry_side=action,
                    entry_qty=dry_qty,
                    remaining_qty=dry_qty,
                    product=self.DEFAULT_PRODUCT,
                    lot_size=int(trade_data.get("lot_size") or 0),
                    entry_avg_price=float(ltp or 0.0),
                    opened_at_ist=self._now_ist_iso(),
                    entry_order_id="",
                    spread_group_id=str(trade_data.get("spread_group_id") or ""),
                )
            low, high = trade_data.get("entry_range", [0, 0])
            return f"🧪 [DRY RUN] Validated {action} {symbol} @ {ltp} (range {low}-{high}). No entry order placed."

        product_type = "NRML"
        quantity = self._compute_order_quantity(trade_data)
        if quantity <= 0:
            diag = trade_data.get("sizing_diag") or {}
            return (
                f"⚠️ SKIP: computed quantity is 0 for {symbol}. "
                f"Sizing mode={trade_data.get('sizing_mode_used', 'unknown')} "
                f"reason={diag.get('reason', 'n/a')}."
            )
        trade_data["quantity"] = int(quantity)
        channel_id = int(trade_data.get("signal_channel_id") or self.current_signal_channel() or 0)
        if action == "BUY" and self.has_open_slice(channel_id, symbol):
            rec = self._get_active_trade_record(symbol) or {}
            if self._owned_remaining_qty(rec) > 0:
                logger.warning(
                    f"[STAGE 4] Refusing second MARKET buy for {symbol}: channel {channel_id} already open."
                )
                return self._retry_protection_for_symbol(symbol, trade_data)
        try:
            entry_response = self.client.place_order(
                validity="DAY",
                exchange=exchange,
                order_type="MARKET",
                product=product_type,
                quantity=quantity,
                segment=segment,
                trading_symbol=broker_symbol(symbol),
                transaction_type=action,
                price=0.0,
            )
        except Exception as entry_exc:
            self._alert_rms_reject(
                symbol=symbol,
                order_kind=f"{action} MARKET",
                qty=int(quantity),
                remark=str(entry_exc),
            )
            raise
        order_id = entry_response.get("groww_order_id")
        if not order_id:
            remark = str(
                (entry_response or {}).get("remark")
                or (entry_response or {}).get("message")
                or entry_response
            )
            self._alert_rms_reject(
                symbol=symbol,
                order_kind=f"{action} MARKET",
                qty=int(quantity),
                remark=remark,
            )
            logger.error(
                f"[STAGE 4] MARKET order rejected for {symbol}: no groww_order_id. "
                f"Broker response: {entry_response}"
            )
            return f"❌ FAILURE: {action} order for {symbol} failed. Broker rejected request."

        fill = self._fetch_order_fill(
            segment=segment,
            groww_order_id=str(order_id or ""),
            fallback_price=float(ltp or 0.0),
            fallback_qty=int(quantity),
        )
        # Persist the entry immediately even if OCO is not attached (e.g., SL=0).
        # This keeps `active_trades.json` consistent with broker state and enables later
        # management actions (EXIT/TRAIL/UPDATE_TGT) and reconciliation.
        try:
            self._save_active_trade(
                symbol,
                "",
                stop_loss=float(trade_data.get("stop_loss") or 0),
                target=float(trade_data.get("target") or 0),
                entry_side=action,
                entry_qty=int(quantity),
                remaining_qty=int(quantity),
                product=str(product_type or self.DEFAULT_PRODUCT).upper(),
                lot_size=int(trade_data.get("lot_size") or 0),
                entry_avg_price=float(fill.get("avg_price") or ltp or 0.0),
                opened_at_ist=self._now_ist_iso(),
                entry_order_id=str(order_id or ""),
                spread_group_id=str(trade_data.get("spread_group_id") or ""),
                oco_legs=[],
                signal_targets=list(self._signal_targets(trade_data) or []),
                sl_progress_stage="NONE",
            )
        except Exception as e:
            logger.warning(f"[STAGE 4] Failed to persist entry-only active trade for {symbol}: {e}")
        oco_line = self._attach_oco_after_buy_safe(
            trade_data,
            exchange,
            symbol,
            segment,
            product_type,
            entry_order_id=str(order_id or ""),
            entry_avg_price=float(fill.get("avg_price") or 0.0),
        )
        shown_price = fill.get("avg_price") if fill.get("price_confirmed") else ltp
        if oco_line:
            sizing_line = self._sizing_line(trade_data, qty=int(quantity))
            rr_line = self._risk_reward_line(trade_data, qty=quantity, entry_ref=float(shown_price or 0.0))
            return f"✅ SUCCESS: {action} {symbol} @ {shown_price}.\n{sizing_line}\n{oco_line}\n{rr_line}"
        # More explicit operator message for why OCO wasn't attached.
        reason = "OCO not attached"
        if trade_data.get("spread_leg"):
            reason = "spread leg"
        elif str(trade_data.get("action") or "").upper() != "BUY":
            reason = "non-BUY entry"
        else:
            try:
                sl = float(trade_data.get("stop_loss") or 0.0)
            except Exception:
                sl = 0.0
            try:
                tgt = float(trade_data.get("target") or 0.0)
            except Exception:
                tgt = 0.0
            if sl <= 0 and tgt <= 0:
                reason = "missing/zero SL and target"
            elif sl <= 0:
                reason = "missing/zero SL"
            elif tgt <= 0:
                reason = "missing/zero target"
        return f"✅ SUCCESS: {action} {symbol} @ {shown_price}. (No OCO — {reason}.)"

    @serialized_protection
    @split_entry_context
    def _after_limit_order_filled(
        self,
        trade_data: dict,
        exchange: str,
        symbol: str,
        segment: str,
        *,
        entry_order_id: str = "",
    ) -> str:
        """Entry already filled via LIMIT; attach OCO for BUY if configured."""
        action = (trade_data.get("action") or "BUY").upper()
        ltp = self._fetch_ltp(exchange, symbol, segment)
        if not self.place_entry_orders:
            return f"🧪 [DRY RUN] Limit would have filled for {symbol} @ ~{ltp}. (No OCO / entry writes.)"

        if action == "BUY":
            if self._entry_order_already_closed(entry_order_id):
                logger.warning(
                    f"[STAGE 4] Limit fill {entry_order_id} for {symbol} is already closed; not reopening."
                )
                return f"ℹ️ LIMIT fill for {symbol} already closed; skipped local reopen."
            rec_now = self._get_active_trade_record(symbol) or {}
            known_ids = {str(x or "").strip() for x in list(rec_now.get("entry_order_ids") or [])}
            known_ids.add(str(rec_now.get("entry_order_id") or "").strip())
            if rec_now and self._owned_remaining_qty(rec_now) > 0 and str(entry_order_id or "").strip() in known_ids:
                return self._retry_protection_for_symbol(symbol, trade_data)
            fill = self._fetch_order_fill(
                segment=segment,
                groww_order_id=entry_order_id,
                fallback_price=float(ltp or 0.0),
                fallback_qty=int(trade_data.get("quantity") or 0),
            )
            if trade_data.get("partial_limit_fill"):
                fill = dict(fill, filled_qty=int(trade_data.get("quantity") or 0))
            # Persist the filled LIMIT entry immediately even if OCO is not attached.
            try:
                lim_qty = int(fill.get("filled_qty") or trade_data.get("quantity") or 0)
                self._save_active_trade(
                    symbol,
                    "",
                    stop_loss=float(trade_data.get("stop_loss") or 0),
                    target=float(trade_data.get("target") or 0),
                    entry_side=action,
                    entry_qty=lim_qty,
                    remaining_qty=lim_qty,
                    product=self.DEFAULT_PRODUCT,
                    lot_size=int(trade_data.get("lot_size") or 0),
                    entry_avg_price=float(fill.get("avg_price") or ltp or 0.0),
                    opened_at_ist=self._now_ist_iso(),
                    entry_order_id=str(entry_order_id or ""),
                    spread_group_id=str(trade_data.get("spread_group_id") or ""),
                    oco_legs=[],
                    signal_targets=list(self._signal_targets(trade_data) or []),
                    sl_progress_stage="NONE",
                )
            except Exception as e:
                logger.warning(f"[STAGE 4] Failed to persist limit entry-only active trade for {symbol}: {e}")
            oco_line = self._attach_oco_after_buy_safe(
                trade_data,
                exchange,
                symbol,
                segment,
                entry_order_id=entry_order_id,
                entry_avg_price=float(fill.get("avg_price") or 0.0),
            )
            rr_line = self._risk_reward_line(
                trade_data,
                qty=int(fill.get("filled_qty") or trade_data.get("quantity") or 0),
                entry_ref=float(fill.get("avg_price") or ltp or 0.0),
            )
            shown_price = fill.get("avg_price") if fill.get("price_confirmed") else f"~{ltp}"
            if oco_line:
                sizing_line = self._sizing_line(
                    trade_data,
                    qty=int(fill.get("filled_qty") or trade_data.get("quantity") or 0),
                )
                return f"✅ LIMIT BUY filled {symbol} @ {shown_price}.\n{sizing_line}\n{oco_line}\n{rr_line}"
            return f"✅ LIMIT BUY filled {symbol} @ {shown_price}. (No OCO.)"
        return f"✅ LIMIT {action} filled {symbol} @ ~{ltp}."

    @serialized_protection
    @split_entry_context
    def _place_limit_and_queue(
        self,
        trade_data: dict,
        exchange: str,
        trading_symbol: str,
        segment: str,
        *,
        observed_ltp: float | None = None,
    ) -> str:
        """Resting LIMIT on broker; pending worker polls order status."""
        action = (trade_data.get("action") or "BUY").upper()
        lim = self._limit_price_for_single_entry(trade_data)
        low, high = trade_data.get("entry_range", [0, 0])
        if lim is None:
            if Config.ENTRY_QUEUE_ENABLED:
                return self._queue_single(trade_data, exchange, trading_symbol, segment)
            return f"⏳ SKIP: invalid entry range for limit ({low}-{high})."

        if not self.place_entry_orders:
            return self._queue_single(trade_data, exchange, trading_symbol, segment)

        qty = self._compute_order_quantity(trade_data)
        if qty <= 0:
            diag = trade_data.get("sizing_diag") or {}
            return (
                f"⚠️ SKIP: computed quantity is 0 for {trading_symbol}. "
                f"Sizing mode={trade_data.get('sizing_mode_used', 'unknown')} "
                f"reason={diag.get('reason', 'n/a')}."
            )
        trade_data["quantity"] = int(qty)
        sizing_line = self._sizing_line(trade_data, qty=int(qty))
        logger.info(f"[STAGE 4] {trading_symbol} limit sizing -> {sizing_line}")
        entry_response = None
        try:
            entry_response = self.client.place_order(
                validity="DAY",
                exchange=exchange,
                order_type="LIMIT",
                product="NRML",
                quantity=qty,
                segment=segment,
                trading_symbol=trading_symbol,
                transaction_type=action,
                price=float(lim),
            )
            oid = entry_response.get("groww_order_id")
            if not oid:
                logger.error(
                    f"[STAGE 4] LIMIT order rejected for {trading_symbol}: no groww_order_id. "
                    f"Broker response: {entry_response}"
                )
                raise RuntimeError("no groww_order_id")
        except Exception as e:
            self._alert_rms_reject(
                symbol=trading_symbol,
                order_kind=f"{action} LIMIT",
                qty=int(qty),
                remark=str(e) if not entry_response else str(
                    (entry_response or {}).get("remark") or e
                ),
            )
            logger.error(
                f"LIMIT order failed for {trading_symbol}: {e}. "
                f"Response snapshot: {entry_response}"
            )
            if Config.ENTRY_QUEUE_ENABLED:
                return (
                    f"⚠️ LIMIT placement failed ({e}). Falling back to LTP queue.\n"
                    + self._queue_single(
                        trade_data,
                        exchange,
                        trading_symbol,
                        segment,
                        observed_ltp=observed_ltp,
                    )
                )
            return f"❌ LIMIT order failed: {e}"

        channel_id = int(trade_data.get("signal_channel_id") or self.current_signal_channel() or 0)
        trade_data["signal_channel_id"] = channel_id
        item = {
            "id": str(uuid.uuid4())[:12],
            "kind": "limit_single",
            "created_at": time.time(),
            "expires_at": time.time() + Config.ENTRY_QUEUE_MAX_WAIT_MIN * 60,
            "trade_data": copy.deepcopy(trade_data),
            "exchange": exchange,
            "trading_symbol": trading_symbol,
            "segment": segment,
            "groww_order_id": oid,
            "limit_price": lim,
            "signal_channel_id": channel_id,
            "marketable": bool(action == "BUY" and observed_ltp and float(lim) >= float(observed_ltp)),
        }
        self._append_pending(item)
        ltp_text = f" | LTP={float(observed_ltp):.2f}" if observed_ltp is not None else ""
        return (
            f"📌 LIMIT {action} placed {trading_symbol} @ {lim} (range {low}-{high}{ltp_text}). "
            f"Polling order status every {Config.ENTRY_QUEUE_POLL_SEC}s; max {Config.ENTRY_QUEUE_MAX_WAIT_MIN} min.\n"
            f"{sizing_line}"
        )

    @staticmethod
    def _pending_item_display_symbol(p: dict) -> str | None:
        """Best-effort symbol for admin messages (single, limit_single, spread)."""
        sym = p.get("trading_symbol")
        if sym:
            return str(sym)
        td = p.get("trade_data") or {}
        sym = td.get("trading_symbol") or td.get("stock")
        if sym:
            return str(sym)
        if p.get("kind") == "spread":
            idx = int(p.get("leg_index", 0))
            resolved = p.get("resolved_legs") or []
            if 0 <= idx < len(resolved):
                s = resolved[idx].get("trading_symbol")
                if s:
                    return str(s)
        return None

    @staticmethod
    def _queue_minutes_left(expires_at) -> str:
        try:
            left = max(0, int(float(expires_at or 0) - time.time()))
        except (TypeError, ValueError):
            return "expiry unknown"
        mins, secs = divmod(left, 60)
        if mins:
            return f"expires in {mins} min"
        return f"expires in {secs}s"

    @staticmethod
    def _queue_price(value) -> str:
        try:
            price = float(value)
        except (TypeError, ValueError):
            return "-"
        if price <= 0:
            return "-"
        return f"{price:.2f}"

    def _pending_item_quote(self, item: dict) -> tuple[str, str, str, float]:
        """Return exchange, symbol, segment, and LTP for one queued entry."""
        kind = str(item.get("kind") or "")
        if kind == "spread":
            idx = int(item.get("leg_index") or 0)
            resolved = item.get("resolved_legs") or []
            leg = resolved[idx] if 0 <= idx < len(resolved) and isinstance(resolved[idx], dict) else {}
            exchange = str(leg.get("exchange") or "")
            symbol = str(leg.get("trading_symbol") or "")
            segment = str(leg.get("segment") or "")
        else:
            exchange = str(item.get("exchange") or "")
            symbol = str(item.get("trading_symbol") or self._pending_item_display_symbol(item) or "")
            segment = str(item.get("segment") or "")
        ltp = 0.0
        if exchange and symbol and segment:
            try:
                ltp = float(self._fetch_ltp(exchange, symbol, segment) or 0.0)
            except Exception as e:
                logger.warning(f"[QUEUE] LTP read failed for {symbol}: {e}")
        return exchange, symbol, segment, ltp

    def _describe_pending_entry(self, index: int, item: dict) -> str:
        kind = str(item.get("kind") or "single")
        td = item.get("trade_data") if isinstance(item.get("trade_data"), dict) else {}
        legs = item.get("legs") if isinstance(item.get("legs"), list) else []
        leg_index = int(item.get("leg_index") or 0)
        if kind == "spread" and 0 <= leg_index < len(legs) and isinstance(legs[leg_index], dict):
            td = legs[leg_index]
        symbol = self._pending_item_display_symbol(item) or str(td.get("trading_symbol") or td.get("stock") or "unknown")
        action = str(td.get("action") or "BUY").upper()
        _, _, _, ltp = self._pending_item_quote(item)
        low = td.get("buy_range_min") or (td.get("entry_range") or [0, 0])[0]
        high = td.get("buy_range_max") or ((td.get("entry_range") or [0, 0])[1] if len(td.get("entry_range") or []) > 1 else low)
        if kind == "limit_single":
            wait = f"resting LIMIT @ {self._queue_price(item.get('limit_price'))}"
            if item.get("groww_order_id"):
                wait += f" | order={item.get('groww_order_id')}"
        elif ltp > 0:
            wait = self._pending_wait_reason(td, ltp, low, high)
        elif self._is_breakout_entry(td) and action == "BUY":
            bounds = self._breakout_entry_bounds(td)
            trigger = bounds[0] if bounds else low
            wait = f"waiting for trigger {trigger}"
        else:
            wait = f"waiting for range {low}-{high}"
        if item.get("cancel_requested"):
            wait = f"cancel pending ({item.get('cancel_requested')}); {wait}"
        channel = item.get("signal_channel_id") or td.get("signal_channel_id") or ""
        qty = td.get("quantity") or item.get("quantity") or ""
        targets = self._signal_targets(td)
        t1 = self._queue_price(targets[0] if targets else td.get("target"))
        spread_note = ""
        if kind == "spread":
            spread_note = f" | spread leg {leg_index + 1}/{max(len(legs), 1)}"
        ltp_text = self._queue_price(ltp) if ltp > 0 else "unavailable"
        lines = [
            f"{index}. {symbol} | {action}{spread_note}",
            f"   {wait}",
            (
                f"   LTP={ltp_text} | range={self._queue_price(low)}-{self._queue_price(high)} | "
                f"SL={self._queue_price(td.get('stop_loss'))} | T1={t1}"
            ),
        ]
        extra = [self._queue_minutes_left(item.get("expires_at"))]
        if qty:
            extra.append(f"qty={qty}")
        if channel:
            extra.append(f"ch={channel}")
        if item.get("id"):
            extra.append(f"id={item.get('id')}")
        lines.append("   " + " | ".join(extra))
        return "\n".join(lines)

    def describe_pending_queue(self) -> str:
        """Admin view of entries and management actions that have not finished."""
        entries = [item for item in self._load_pending() if isinstance(item, dict)]
        retries = [item for item in self._load_pending_management() if isinstance(item, dict)]
        lines = [f"Pending entries ({len(entries)})"]
        if not entries:
            lines.append("No pending entries.")
        else:
            for index, item in enumerate(entries, start=1):
                lines.append(self._describe_pending_entry(index, item))
        lines.append("")
        lines.append(f"Management retries ({len(retries)})")
        if not retries:
            lines.append("No management retries.")
        else:
            for index, item in enumerate(retries, start=1):
                symbol = str(item.get("symbol") or "unknown")
                action = str(item.get("action") or "").upper() or "ACTION"
                attempts = int(item.get("attempt_count") or 0)
                err = str(item.get("last_error") or "").strip()
                detail = f"{index}. {symbol} | {action} | attempts={attempts} | {self._queue_minutes_left(item.get('expires_at'))}"
                if item.get("id"):
                    detail += f" | id={item.get('id')}"
                lines.append(detail)
                if err:
                    lines.append(f"   last error: {err[:180]}")
        return "\n".join(lines)

    def process_pending_queue(self) -> list[str]:
        """
        Poll queued entries; execute when LTP enters range. Returns admin-facing messages.
        """
        out = []
        start_epoch = int(self._pending_epoch or 0)
        items = self._load_pending()
        if not items:
            try:
                out.extend(self._retry_unprotected_open_trades())
            except Exception as e:
                logger.warning(f"[STAGE 4] Unprotected-trade retry failed: {e}")
            return out
        now = time.time()
        kept = []
        for p in items:
            if isinstance(p, dict) and isinstance(p.get("trade_data"), dict):
                merge_entry_data(p["trade_data"])
            try:
                pending_channel = int(
                    (p or {}).get("signal_channel_id")
                    or ((p or {}).get("trade_data") or {}).get("signal_channel_id")
                    or 0
                )
            except (TypeError, ValueError, AttributeError):
                pending_channel = 0
            self.bind_signal_channel(pending_channel)

            def drop(reason: str, message: str, p=p) -> None:
                if p.get("kind") != "limit_single" or not p.get("groww_order_id") or not self.place_entry_orders:
                    if message:
                        out.append(message)
                    return
                with protection_lock(self):
                    current = self._current_pending_item(p)
                    if current is None:
                        return
                    if p.get("hold_for_trigger") and reason == p.get("cancel_requested"):
                        outcome = self._convert_limit_to_trigger(p, reason)
                        note = p.pop("_convert_note", "")
                    else:
                        p.pop("hold_for_trigger", None)
                        outcome, note = self._cancel_pending_limit_order(p, reason=reason)
                        if outcome == "cancelled":
                            note = message
                    if outcome == "unconfirmed":
                        if note and not p.get("cancel_notified"):
                            out.append(note)
                            p["cancel_notified"] = True
                        self._store_pending_item(p, str(p.get("id") or ""))
                        kept.append(p)
                        return
                    if p.get("kind") == "single":
                        self._store_pending_item(p, str(p.get("id") or ""))
                        kept.append(p)
                    else:
                        self._store_pending_item(None, str(p.get("id") or ""))
                    if note:
                        out.append(note)

            blocked = self._pending_fno_block_reason(p) or Config.queued_entry_fill_block_reason(p)
            if blocked:
                kid = p.get("id", "?")
                psym = self._pending_item_display_symbol(p) or "pending entry"
                p.pop("hold_for_trigger", None)
                drop("entry gate", f"⏭️ {blocked} — dropped queued {psym} (queue id={kid}).")
                continue
            exp = float(p.get("expires_at", 0))
            if now > exp:
                kid = p.get("id", "?")
                psym = self._pending_item_display_symbol(p)
                p.pop("hold_for_trigger", None)
                if psym:
                    drop("expiry", f"⌛ Pending entry expired — symbol: {psym} (queue id={kid}).")
                else:
                    drop("expiry", f"⌛ Pending entry expired (queue id={kid}).")
                continue
            if p.get("cancel_requested"):
                why = str(p.get("cancel_requested"))
                psym = self._pending_item_display_symbol(p) or "pending entry"
                p["cancel_notified"] = True
                drop(why, f"⌛ Cancelled pending entry for {psym} ({why}).")
                continue
            kind = p.get("kind")
            try:
                if kind == "limit_single":
                    oid = p.get("groww_order_id")
                    seg = p.get("segment")
                    td = p.get("trade_data") or {}
                    ex, sym = p.get("exchange"), p.get("trading_symbol")
                    if not oid or not seg or not ex or not sym:
                        out.append("❌ Limit pending dropped (missing fields).")
                        continue
                    ltp = self._fetch_ltp(ex, sym, seg) if ex and sym and seg else 0.0
                    skip_reason = self._pending_skip_reason(td, str(sym), float(ltp or 0.0)) if ltp else None
                    if skip_reason:
                        logger.info(f"[PENDING] {skip_reason}")
                        drop("T1 passed", skip_reason)
                        continue
                    if not self.client:
                        kept.append(p)
                        continue
                    try:
                        st = self._read_order_payload(seg, oid)
                    except Exception as e:
                        logger.warning(f"Order status error: {e}")
                        kept.append(p)
                        continue
                    st = self._with_partial_fill(seg, oid, st) if isinstance(st, dict) else st
                    if self._order_status_filled(st) or (
                        self._order_status_bad_terminal(st) and self._order_filled_qty(st) > 0
                    ):
                        with protection_lock(self):
                            current = self._current_pending_item(p)
                            if current is None:
                                continue
                            msg = self._adopt_limit_fill(current, st)
                            self._store_pending_item(None, str(p.get("id") or ""))
                        out.append(msg)
                    elif self._order_status_bad_terminal(st):
                        blob = self._order_status_upper_blob(st)[:180]
                        out.append(f"❌ Limit order ended ({oid}): {blob}")
                    elif (td.get("action") or "BUY").upper() == "BUY" and (
                        (self._buy_at_or_below_stop(td, ltp) and float(self._range_low(td) or 0) > float(td.get("stop_loss") or 0))
                        or (td.get("late_trigger") and 0 < float(ltp or 0) < float(self._range_low(td) or 0))
                    ):
                        with protection_lock(self):
                            if self._current_pending_item(p) is None:
                                continue
                            outcome = self._convert_limit_to_trigger(p, "hold for trigger")
                            note = p.pop("_convert_note", "")
                            if outcome == "unconfirmed":
                                p["cancel_notified"] = True
                            if outcome != "filled":
                                self._store_pending_item(p, str(p.get("id") or ""))
                                kept.append(p)
                            else:
                                self._store_pending_item(None, str(p.get("id") or ""))
                        if note:
                            out.append(note)
                    else:
                        kept.append(p)
                elif kind == "single":
                    td = p.get("trade_data") or {}
                    ex, sym, seg = p.get("exchange"), p.get("trading_symbol"), p.get("segment")
                    if not ex or not sym or not seg:
                        out.append("❌ Pending entry dropped (missing resolution).")
                        continue
                    ltp = self._fetch_ltp(ex, sym, seg)
                    low = td.get("buy_range_min") or (td.get("entry_range") or [0])[0]
                    high = td.get("buy_range_max") or ((td.get("entry_range") or [0, 0])[1])
                    skip_reason = self._pending_skip_reason(td, str(sym), float(ltp or 0.0)) if ltp else None
                    if skip_reason:
                        logger.info(f"[PENDING] {skip_reason}")
                        out.append(skip_reason)
                        continue
                    if self._pending_entry_already_filled(p, str(sym)):
                        if str(sym) and self._pf_find(str(sym)):
                            continue
                        out.append(self._retry_protection_for_symbol(str(sym), td))
                        continue
                    if td.get("late_trigger") and not self._is_breakout_entry(td):
                        self._mark_trigger_entry(td)
                    if ltp and not self._is_breakout_entry(td) and self._buy_at_or_below_stop(td, ltp):
                        self._hold_as_breakout_below_stop(td, str(sym), float(ltp))
                    if ltp and self._ltp_ready_for_entry(td, ltp):
                        # A cancel or re-entry may have removed this item during the poll.
                        with protection_lock(self):
                            current = self._current_pending_item(p)
                            if current is None:
                                logger.info(f"[PENDING] {sym}: removed during poll; not entering.")
                                continue
                            if not self._is_breakout_entry(td) and (
                                td.get("late_trigger") or (current.get("trade_data") or {}).get("late_trigger")
                            ):
                                self._mark_trigger_entry(td)
                                if not self._ltp_ready_for_entry(td, ltp):
                                    kept.append(p)
                                    continue
                            if self._is_breakout_entry(td):
                                t1 = self._first_target_price(td)
                                logger.info(
                                    f"[PENDING] {sym}: triggered, LTP={ltp} < T1={t1} — entering."
                                )
                            msg = self._finalize_option_order(td, ex, sym, seg, ltp=ltp)
                            p["status"] = "FILLED_UNPROTECTED"
                            self._store_pending_item(None, str(p.get("id") or ""))
                        out.append(f"✅ Queued entry filled: {msg}")
                    elif not ltp:
                        logger.warning(
                            f"[PENDING] {sym}: LTP fetch returned 0 (no Groww client, bad symbol, or quote error). "
                            f"Skipping this poll. Expires in {max(0, int(exp - time.time()))}s."
                        )
                        kept.append(p)
                    else:
                        wait_reason = self._pending_wait_reason(td, ltp, low, high)
                        logger.info(
                            f"[PENDING] {sym}: {wait_reason}. "
                            f"Expires in {max(0, int(exp - time.time()))}s."
                        )
                        kept.append(p)
                elif kind == "spread":
                    legs = p.get("legs") or []
                    resolved = p.get("resolved_legs") or []
                    idx = int(p.get("leg_index", 0))
                    if idx >= len(legs) or len(resolved) != len(legs):
                        out.append("❌ Pending spread dropped (invalid state).")
                        continue
                    leg = legs[idx]
                    rex = resolved[idx]
                    ex, sym, seg = rex.get("exchange"), rex.get("trading_symbol"), rex.get("segment")
                    if not ex or not sym or not seg:
                        kept.append(p)
                        continue
                    ltp = self._fetch_ltp(ex, sym, seg)
                    if self._pending_entry_already_filled(p, str(sym)):
                        out.append(self._retry_protection_for_symbol(str(sym), leg))
                        idx += 1
                        if idx < len(legs):
                            p["leg_index"] = idx
                            kept.append(p)
                        continue
                    if ltp and self._ltp_in_range(leg, ltp):
                        msg = self._finalize_option_order(leg, ex, sym, seg, ltp=ltp)
                        out.append(f"✅ Spread leg {idx + 1}/{len(legs)} (queued): {msg}")
                        idx += 1
                        if idx < len(legs):
                            p["leg_index"] = idx
                            kept.append(p)
                    else:
                        s_low = (leg.get("entry_range") or [0, 0])[0]
                        s_high = (leg.get("entry_range") or [0, 0])[1]
                        logger.info(
                            f"[PENDING] Spread leg {idx + 1}/{len(legs)} {sym}: "
                            f"LTP={ltp} not in range {s_low}-{s_high} — still waiting. "
                            f"Expires in {max(0, int(exp - time.time()))}s."
                        )
                        kept.append(p)
                else:
                    kept.append(p)
            except Exception as e:
                psym = self._pending_item_display_symbol(p) or "pending entry"
                if self._pending_entry_already_filled(p, str(psym)):
                    logger.warning(
                        f"Pending protection error after fill for {psym}: {e}. "
                        "Dropping queued entry so the fill is not retried."
                    )
                    out.append(
                        f"⚠️ {psym}: fill already recorded; queued entry dropped after protection error ({e})."
                    )
                    continue
                logger.error(f"Pending queue item error: {e}")
                kept.append(p)
        try:
            out.extend(self._retry_unprotected_open_trades())
        except Exception as e:
            logger.warning(f"[STAGE 4] Unprotected-trade retry failed: {e}")
        with self._pending_lock:
            current = self._load_pending()
            started_ids = {str(item.get("id")) for item in items if isinstance(item, dict) and item.get("id")}
            if int(self._pending_epoch or 0) != start_epoch:
                # CLEAR PENDING ran during this poll. Do not resurrect started items.
                self._save_pending(current)
                return out
            current_ids = {
                str(item.get("id"))
                for item in current
                if isinstance(item, dict) and item.get("id")
            }
            current_map = {
                str(item.get("id")): item
                for item in current
                if isinstance(item, dict) and item.get("id")
            }
            # Keep cancellations or conversions made by another thread during this poll.
            kept_still = []
            for item in kept:
                kid = str(item.get("id") or "") if isinstance(item, dict) else ""
                if kid not in current_ids:
                    continue
                latest = current_map[kid]
                if (latest.get("cancel_requested") and not item.get("cancel_requested")) or (
                    item.get("kind") == "limit_single" and latest.get("kind") != "limit_single"
                ):
                    item = latest
                kept_still.append(item)
            newcomers = [
                item for item in current
                if isinstance(item, dict) and item.get("id") and str(item.get("id")) not in started_ids
            ]
            self._save_pending(kept_still + newcomers)
        return out

    @split_entry_context
    def _queue_single(
        self,
        trade_data: dict,
        exchange: str,
        trading_symbol: str,
        segment: str,
        *,
        observed_ltp: float | None = None,
    ) -> str:
        low, high = trade_data.get("entry_range", [0, 0])
        action = (trade_data.get("action") or "BUY").upper()
        qty = int(trade_data.get("quantity") or 0)
        if qty <= 0:
            qty = int(self._compute_order_quantity(trade_data))
            if qty > 0:
                trade_data["quantity"] = qty
        sizing_line = self._sizing_line(trade_data, qty=qty) if qty > 0 else "📦 Sizing: n/a"
        logger.info(f"[STAGE 4] {trading_symbol} queued sizing -> {sizing_line}")
        channel_id = int(trade_data.get("signal_channel_id") or self.current_signal_channel() or 0)
        trade_data["signal_channel_id"] = channel_id
        item = {
            "id": str(uuid.uuid4())[:12],
            "kind": "single",
            "created_at": time.time(),
            "expires_at": time.time() + (
                max(1, int(trade_data.get("queue_wait_min") or Config.ENTRY_QUEUE_MAX_WAIT_MIN))
                * 60
            ),
            "trade_data": copy.deepcopy(trade_data),
            "exchange": exchange,
            "trading_symbol": trading_symbol,
            "segment": segment,
            "signal_channel_id": channel_id,
        }
        self._append_pending(item)
        ltp_text = f" (LTP={float(observed_ltp):.2f})" if observed_ltp is not None else ""
        poll_sec = (
            int(getattr(Config, "ENTRY_BREAKOUT_POLL_SEC", 5) or 5)
            if self._is_breakout_entry(trade_data)
            else int(Config.ENTRY_QUEUE_POLL_SEC)
        )
        wait_min = max(1, int(trade_data.get("queue_wait_min") or Config.ENTRY_QUEUE_MAX_WAIT_MIN))
        if self._is_breakout_entry(trade_data):
            trigger = low
            wait_text = f"waiting for trigger {trigger}{ltp_text}"
        elif trade_data.get("pullback_wait"):
            wait_text = f"waiting for pullback to {low}-{high}{ltp_text}"
        else:
            wait_text = f"LTP not in range {low}-{high} yet{ltp_text}"
        return (
            f"⏳ Queued {action} {trading_symbol}: {wait_text}. "
            f"Will retry every {poll_sec}s for up to {wait_min} min.\n"
            f"{sizing_line}"
        )

    def _queue_spread(self, legs: list, start_index: int, resolved_legs: list) -> str:
        item = {
            "id": str(uuid.uuid4())[:12],
            "kind": "spread",
            "created_at": time.time(),
            "expires_at": time.time() + Config.ENTRY_QUEUE_MAX_WAIT_MIN * 60,
            "legs": copy.deepcopy(legs),
            "leg_index": start_index,
            "resolved_legs": copy.deepcopy(resolved_legs),
        }
        self._append_pending(item)
        return (
            f"⏳ Queued spread from leg {start_index + 1}/{len(legs)}: waiting for entry range. "
            f"Poll every {Config.ENTRY_QUEUE_POLL_SEC}s, max {Config.ENTRY_QUEUE_MAX_WAIT_MIN} min."
        )

    def _execute_spread(self, legs: list) -> str:
        if not legs:
            return "❌ No spread legs."
        spread_group_id = str(uuid.uuid4())[:12]
        for leg in legs:
            if isinstance(leg, dict):
                leg["spread_group_id"] = spread_group_id
        resolved = []
        for i, leg in enumerate(legs):
            ex, sym, seg, instrument = self._resolve_option_instrument(leg)
            if not ex:
                return f"❌ FAILURE: Could not resolve leg {i + 1} ({leg.get('stock')})."
            leg["lot_size"] = self._extract_lot_size(instrument) or leg.get("lot_size") or 0
            leg["quantity"] = self._compute_order_quantity(leg, instrument=instrument)
            resolved.append({"exchange": ex, "trading_symbol": sym, "segment": seg})
        parts = []
        for i, leg in enumerate(legs):
            ex, sym, seg = resolved[i]["exchange"], resolved[i]["trading_symbol"], resolved[i]["segment"]
            logger.info(f"Preparing spread leg {i + 1}: {leg.get('action')} {sym}")
            ltp = self._fetch_ltp(ex, sym, seg)
            if not ltp:
                parts.append(f"Leg {i + 1}: ⚠️ Could not read LTP — stopped spread here.")
                return "\n".join(parts)
            if self._buy_ltp_above_range_max(leg, ltp):
                rh = self._range_high(leg)
                parts.append(
                    f"Leg {i + 1}: ⏭️ SKIP (no chase): BUY {sym} @ {ltp} above max {rh}."
                )
                return "\n".join(parts)
            if self._sell_ltp_below_range_min(leg, ltp):
                rl = self._range_low(leg)
                parts.append(
                    f"Leg {i + 1}: ⏭️ SKIP (no chase): SELL {sym} @ {ltp} below min {rl}."
                )
                return "\n".join(parts)
            if not self._ltp_in_range(leg, ltp):
                if Config.ENTRY_QUEUE_ENABLED:
                    parts.append(self._queue_spread(legs, i, resolved))
                    return "\n".join(parts)
                low, high = leg.get("entry_range", [0, 999999])
                parts.append(f"Leg {i + 1}: ⏳ SKIP: {leg.get('action')} {sym} @ {ltp} outside {low}-{high}.")
                return "\n".join(parts)
            parts.append(f"Leg {i + 1}: {self._finalize_option_order(leg, ex, sym, seg, ltp=ltp)}")
        return "\n".join(parts)

    def _load_local_instrument_cache(self):
        """
        Loads the packaged Groww instruments list (CSV) from the installed growwapi package.
        This avoids network dependency on Groww's instruments download endpoint.
        """
        with self._instrument_cache_lock:
            if self._instrument_cache is not None:
                return
            cache = {}
            try:
                import growwapi  # type: ignore

                pkg_dir = os.path.dirname(growwapi.__file__)
                csv_path = os.path.join(pkg_dir, "instruments.csv")
                if not os.path.exists(csv_path):
                    self._instrument_cache = {}
                    return

                with open(csv_path, newline="", encoding="utf-8") as f:
                    reader = csv.DictReader(f)
                    for row in reader:
                        ex = row.get("exchange")
                        ts = row.get("trading_symbol")
                        if not ex or not ts:
                            continue
                        cache[(ex, ts)] = row

                self._instrument_cache = cache
            except Exception as e:
                logger.debug(f"Local instrument cache load failed: {e}")
                self._instrument_cache = {}

    def _get_instrument(self, exchange: str, trading_symbol: str):
        """
        Try GrowwAPI instrument lookup first; fall back to packaged instruments.csv cache.
        """
        if self.client is not None:
            try:
                return self.client.get_instrument_by_exchange_and_trading_symbol(
                    exchange=exchange, trading_symbol=trading_symbol
                )
            except RecursionError:
                raise
            except Exception as e:
                # Fall back to local cache (commonly fails when instruments CSV download is blocked)
                logger.debug(f"Instrument lookup via API failed for {exchange}:{trading_symbol}: {e}")

        self._load_local_instrument_cache()
        return self._instrument_cache.get((exchange, trading_symbol)) if self._instrument_cache else None

    def warm_instruments_cache(self):
        """
        Pre-load instrument metadata so future order placement doesn't block on downloads.
        Safe to call multiple times.
        """
        # 1) Warm GrowwAPI's in-memory dataframe (may download once per process)
        if self.client is not None:
            try:
                self.client.get_all_instruments()
            except Exception as e:
                logger.debug(f"GrowwAPI instruments warm-up failed: {e}")

        # 2) Warm our local fallback cache (reads packaged CSV once per process)
        self._load_local_instrument_cache()

    @staticmethod
    def _take_profit_order_price(raw_signal_target: float) -> float:
        """Broker OCO target = signal target reduced by TARGET_BUFFER_PCT."""
        try:
            raw = float(raw_signal_target)
        except (TypeError, ValueError):
            return 0.0
        if raw <= 0:
            return 0.0
        pct = max(0.0, float(Config.TARGET_BUFFER_PCT))
        reduced = max(raw * (1.0 - pct), 0.0)
        return Trader._round_price_to_tick(reduced, mode="down")

    @staticmethod
    def _round_price_to_tick(price: float, *, mode: str = "nearest") -> float:
        """
        Normalize broker prices to valid tick-size decimals.
        mode:
          - 'down': floor to tick (useful for profit target sell-limit).
          - 'up': ceil to tick.
          - 'nearest': nearest tick.
        """
        try:
            p = float(price)
        except (TypeError, ValueError):
            return 0.0
        if p <= 0:
            return 0.0
        tick = max(0.01, float(Config.TARGET_PRICE_TICK_SIZE))
        steps = p / tick
        if mode == "down":
            n = math.floor(steps + 1e-9)
        elif mode == "up":
            n = math.ceil(steps - 1e-9)
        else:
            n = round(steps)
        out = n * tick
        return max(round(out, 4), 0.0)

    @staticmethod
    def _risk_reward_line(trade_data: dict, *, qty: int, entry_ref: float) -> str:
        try:
            sl = float(trade_data.get("stop_loss") or 0)
            tgt = float(trade_data.get("target") or 0)
            lot_size = int(trade_data.get("lot_size") or 0)
            lots = (float(qty) / float(lot_size)) if lot_size > 0 else 0.0
            lots_text = f"{lots:.2f}".rstrip("0").rstrip(".") if lots > 0 else "n/a"
            er = trade_data.get("entry_range") or [0, 0]
            range_hi = float(er[1]) if isinstance(er, list) and len(er) > 1 else 0.0
            basis = float(entry_ref or range_hi or 0.0)
            if basis <= 0:
                basis = range_hi
            risk_pts = max(basis - sl, 0.0)
            reward_pts = max(tgt - basis, 0.0)
            risk_inr = risk_pts * float(qty or 0)
            reward_inr = reward_pts * float(qty or 0)
            rr = (reward_pts / risk_pts) if risk_pts > 0 else 0.0
            return (
                f"📐 Risk/Reward: qty={int(qty or 0)} (lots={lots_text}), "
                f"risk ₹{risk_inr:.2f} ({risk_pts:.2f} pts), "
                f"reward ₹{reward_inr:.2f} ({reward_pts:.2f} pts), R:R {rr:.2f}"
            )
        except Exception:
            return "📐 Risk/Reward: n/a"

    @staticmethod
    def _sizing_line(trade_data: dict, *, qty: int) -> str:
        """Human-readable sizing summary for logs and operator alerts."""
        mode = str(trade_data.get("sizing_mode_used") or "").upper() or "FIXED"
        override_reason = str(trade_data.get("size_override_reason") or "").strip()
        signal_lots = int(trade_data.get("signal_lots_used") or trade_data.get("signal_lots") or 0)
        if mode == "SIGNAL" and signal_lots > 0 and not override_reason:
            override_reason = f"LOTS {signal_lots}"
        lot_size = int(trade_data.get("lot_size") or 0)
        lots_text = "n/a"
        if lot_size > 0 and qty > 0:
            lots = float(qty) / float(lot_size)
            lots_text = f"{lots:.2f}".rstrip("0").rstrip(".")
        line = (
            f"📦 Sizing: {mode}"
            + (f" (override: {override_reason})" if override_reason else "")
            + f", qty={int(qty or 0)}, lot_size={lot_size if lot_size > 0 else 'n/a'}, lots={lots_text}"
        )
        diag = trade_data.get("sizing_diag") or {}
        try:
            if str(diag.get("mode") or "").lower() == "risk":
                per_trade_budget = float(diag.get("per_trade_budget_inr") or 0.0)
                portfolio_budget = float(diag.get("portfolio_budget_inr") or 0.0)
                remaining_budget = float(diag.get("remaining_portfolio_budget_inr") or 0.0)
                open_risk = float(diag.get("open_portfolio_risk_inr") or 0.0)
                notes: list[str] = []
                if per_trade_budget > 0:
                    notes.append(f"RISK_PCT_PER_TRADE cap ₹{per_trade_budget:.2f}")
                if portfolio_budget > 0:
                    if remaining_budget <= 0:
                        notes.append(
                            f"MAX_TOTAL_OPEN_RISK_PCT reached (open ₹{open_risk:.2f}/{portfolio_budget:.2f})"
                        )
                    else:
                        notes.append(
                            f"open risk ₹{open_risk:.2f}/{portfolio_budget:.2f} remaining ₹{remaining_budget:.2f}"
                        )
                if notes:
                    line += " | " + " | ".join(notes)
        except Exception:
            pass
        return line

    @classmethod
    def _chase_rr_target(cls, trade_data: dict) -> tuple[float, int]:
        """Return (target_price, target_index_used) for chase R:R math."""
        try:
            idx = int(getattr(Config, "CHASE_RR_TARGET_INDEX", 1) or 1)
        except Exception:
            idx = 1
        idx = max(1, min(3, idx))

        targets = cls._signal_targets(trade_data)
        if targets and len(targets) >= idx:
            chosen = float(targets[idx - 1] or 0.0)
            if chosen > 0:
                return chosen, idx

        # Fallback to first available target.
        if targets:
            first = float(targets[0] or 0.0)
            if first > 0:
                return first, 1

        try:
            t = float(trade_data.get("target") or 0.0)
        except Exception:
            t = 0.0
        return (t if t > 0 else 0.0), 1

    @classmethod
    def _rr_at_entry(cls, trade_data: dict, entry_price: float) -> float:
        try:
            sl = float(trade_data.get("stop_loss") or 0.0)
            tgt, _ = cls._chase_rr_target(trade_data)
            entry = float(entry_price or 0.0)
            if entry <= 0 or sl <= 0 or tgt <= 0 or entry <= sl:
                return 0.0
            risk = entry - sl
            reward = tgt - entry
            if risk <= 0:
                return 0.0
            return max(0.0, reward / risk)
        except Exception:
            return 0.0

    def _entry_price_for_rr(self, trade_data: dict, min_rr: float) -> float | None:
        """Solve entry price where reward:risk equals min_rr."""
        try:
            rr = max(0.0, float(min_rr))
            sl = float(trade_data.get("stop_loss") or 0.0)
            tgt, _ = self._chase_rr_target(trade_data)
            if sl <= 0 or tgt <= 0:
                return None
            # (tgt - e) / (e - sl) = rr  =>  e = (tgt + rr*sl) / (1+rr)
            e = (tgt + (rr * sl)) / (1.0 + rr)
            if e <= 0:
                return None
            return float(self._round_price_to_tick(e, mode="down"))
        except Exception:
            return None

    def _should_attach_oco(self, trade_data: dict) -> bool:
        if trade_data.get("spread_leg"):
            return False
        if trade_data.get("action") != "BUY":
            return False
        try:
            sl = float(trade_data.get("stop_loss") or 0)
            raw_tgt = float(trade_data.get("target") or 0)
            eff_tgt = Trader._take_profit_order_price(raw_tgt)
            return sl > 0 and raw_tgt > 0 and eff_tgt > 0
        except (TypeError, ValueError):
            return False

    def _execute_option_entry(self, trade_data: dict) -> str:
        """
        Resolve instrument, check LTP vs entry_range, queue or place BUY/SELL.
        """
        action = (trade_data.get("action") or "BUY").upper()
        symbol = trade_data.get("stock")
        if not symbol:
            return "❌ ERROR: missing symbol"

        if action not in ("BUY", "SELL"):
            return f"❌ ERROR: unsupported entry action {action}"

        logger.info(f"[STAGE 4] Resolving instrument for {action} {symbol}...")
        exchange, found_symbol, segment, instrument = self._resolve_option_instrument(trade_data)
        if not exchange:
            variants = self._variant_list(symbol)
            try:
                logger.warning(f"[STAGE 4] Instrument NOT found for {symbol}. Variants tried: {variants}")
            except RecursionError:
                pass
            return f"❌ FAILURE: Could not find instrument details for {symbol} (Variants tried: {variants}) on Groww."

        lot_size = self._extract_lot_size(instrument)
        trade_data["lot_size"] = lot_size or trade_data.get("lot_size") or 0
        merge_entry_data(trade_data)
        trade_data["quantity"] = self._compute_order_quantity(trade_data, instrument=instrument)

        logger.info(f"[STAGE 4] Instrument resolved: {found_symbol} | exchange={exchange} segment={segment}")
        ltp = self._fetch_ltp(exchange, found_symbol, segment)
        exchange, found_symbol, segment, ltp = self._maybe_correct_index_series_from_ltp(
            trade_data, exchange, found_symbol, segment, float(ltp or 0.0)
        )
        trade_data["stock"] = found_symbol
        trade_data["trading_symbol"] = found_symbol
        channel_id = int(trade_data.get("signal_channel_id") or self.current_signal_channel() or 0)
        reentry = bool(trade_data.get("reentry"))
        open_slice = action == "BUY" and self.has_open_slice(channel_id, found_symbol)
        pending_slice = action == "BUY" and self.has_pending_slice(channel_id, found_symbol)
        revised_pending = pending_slice and self._pending_buy_is_revision(channel_id, found_symbol, trade_data)
        if open_slice or (pending_slice and not reentry and not revised_pending):
            logger.info(
                f"[STAGE 4] DUPLICATE after series resolve: {found_symbol} already open or pending "
                f"on channel {channel_id}."
            )
            return (
                f"⚠️ DUPLICATE: {found_symbol} already has an open or pending position on channel {channel_id}. "
                "Signal ignored."
            )
        if pending_slice and (reentry or revised_pending):
            notes = self.cancel_pending_entries_for_symbol(
                found_symbol, reason="REENTRY", channel_id=channel_id
            ) or []
            if self.has_open_slice(channel_id, found_symbol) or self.has_pending_slice(channel_id, found_symbol):
                logger.warning(f"[STAGE 4] Re-entry for {found_symbol} blocked: earlier entry filled or is unconfirmed.")
                return "\n".join(
                    [f"⚠️ DUPLICATE: {found_symbol} earlier entry filled or its cancellation is unconfirmed. "
                     "Re-entry ignored."] + list(notes)
                )
            logger.info(
                f"[STAGE 4] {'Re-entry' if reentry else 'Revision'} replaced pending setup for "
                f"{found_symbol} on channel {channel_id}."
            )
        merge_entry_data(trade_data)
        low, high = trade_data.get("entry_range", [0, 0])
        logger.info(f"[STAGE 4] LTP={ltp} | entry_range={low}-{high}")

        if not ltp:
            logger.warning(f"[STAGE 4] LTP fetch failed for {found_symbol}.")
            return "⚠️ Could not read LTP — cannot verify entry range. Not queued."

        if action == "BUY" and self._buy_past_first_target(trade_data, float(ltp)):
            t1 = self._first_target_price(trade_data)
            logger.info(
                f"[STAGE 4] SKIP BUY {found_symbol}: LTP {ltp} already at/above T1 {t1}."
            )
            return (
                f"⏭️ SKIP BUY {found_symbol}: LTP={float(ltp):.2f} already at/above T1={t1:.2f}."
            )

        if action == "BUY" and not trade_data.get("spread_leg") and self._t1_reward_too_thin(trade_data, float(ltp)):
            t1 = self._first_target_price(trade_data)
            logger.info(
                f"[STAGE 4] {found_symbol}: LTP {ltp} leaves T1 {t1} with too little reward; waiting for a pullback."
            )
            if Config.ENTRY_QUEUE_ENABLED:
                trade_data["pullback_wait"] = True
                trade_data["queue_wait_min"] = int(getattr(Config, "ENTRY_PULLBACK_WAIT_MIN", 8) or 8)
                queued = self._queue_single(
                    trade_data, exchange, found_symbol, segment, observed_ltp=float(ltp)
                )
                return (
                    f"⏳ BUY {found_symbol}: LTP={float(ltp):.2f} leaves T1={t1:.2f} with almost no reward. "
                    f"Waiting for a pullback.\n{queued}"
                )
            return (
                f"⏭️ SKIP BUY {found_symbol}: LTP={float(ltp):.2f} leaves T1={t1:.2f} with almost no reward."
            )

        hold_note = ""
        if (
            action == "BUY"
            and self._buy_at_or_below_stop(trade_data, float(ltp))
            and not (
                self._is_breakout_entry(trade_data)
                and float(self._range_low(trade_data) or 0) > float(trade_data.get("stop_loss") or 0)
            )
        ):
            stop = float(trade_data.get("stop_loss") or 0.0)
            hold_note = f"⏭️ {found_symbol}: LTP={float(ltp):.2f} is at/below SL={stop:.2f}."
            if not Config.ENTRY_QUEUE_ENABLED or not self._hold_as_breakout_below_stop(
                trade_data, found_symbol, float(ltp)
            ):
                logger.info(f"[STAGE 4] SKIP BUY {found_symbol}: LTP {ltp} at/below SL {stop}.")
                return f"⏭️ SKIP BUY {found_symbol}: LTP={float(ltp):.2f} is at/below SL={stop:.2f}."

        # Channel rule: never buy below the given level. Wait for price to rise to it.
        if action == "BUY" and not trade_data.get("spread_leg"):
            if not self._is_breakout_entry(trade_data) and float(ltp) < float(self._range_low(trade_data) or 0):
                self._mark_trigger_entry(trade_data)
                logger.info(f"[STAGE 4] {found_symbol}: LTP {ltp} is below the buy level; waiting for {low}.")
            trade_data.pop("late_trigger", None)

        if action == "BUY" and self._is_breakout_entry(trade_data):
            bounds = self._breakout_entry_bounds(trade_data)
            if bounds:
                trigger, cap = bounds
                original_high = float(self._range_high(trade_data) or cap)
                trade_data["entry_range"] = [trigger, cap]
                trade_data["buy_range_min"] = trigger
                trade_data["buy_range_max"] = cap
                trade_data["breakout_band_high"] = max(original_high, cap)
                low, high = trigger, cap
                t1 = self._first_target_price(trade_data)
                logger.info(
                    f"[STAGE 4] BREAKOUT entry {found_symbol}: trigger={trigger} "
                    f"T1={t1} LTP={ltp}"
                )
                if float(ltp) < trigger:
                    logger.info(
                        f"[STAGE 4] LTP {ltp} is below breakout trigger {trigger} — waiting, no limit buy."
                    )
                    if Config.ENTRY_QUEUE_ENABLED:
                        queued = self._queue_single(
                            trade_data, exchange, found_symbol, segment, observed_ltp=float(ltp)
                        )
                        return f"{hold_note} Entry held until price reaches the trigger.\n{queued}" if hold_note else queued
                    return (
                        f"⏳ SKIP: BUY {found_symbol} @ {ltp} is below breakout trigger {trigger}."
                    )
                if self._buy_past_first_target(trade_data, float(ltp)):
                    logger.info(
                        f"[STAGE 4] SKIP BUY {found_symbol}: LTP {ltp} already at/above T1 {t1}."
                    )
                    return (
                        f"⏭️ SKIP BUY {found_symbol}: breakout printed, LTP={float(ltp):.2f} "
                        f"already at/above T1={t1:.2f}."
                    )
                if not self._breakout_clear_to_enter(trade_data, float(ltp)):
                    logger.info(
                        f"[STAGE 4] BREAKOUT {found_symbol}: LTP {ltp} is through {trigger} "
                        "but not a clear fill; waiting for Active or a pullback."
                    )
                    if Config.ENTRY_QUEUE_ENABLED:
                        queued = self._queue_single(
                            trade_data, exchange, found_symbol, segment, observed_ltp=float(ltp)
                        )
                        return (
                            f"⏳ BUY {found_symbol}: Buy-above is waiting for Active or a clear breakout "
                            f"near {trigger}. LTP={float(ltp):.2f}.\n{queued}"
                        )
                    return (
                        f"⏳ SKIP: BUY {found_symbol} @ {ltp} is not a clear breakout of {trigger}."
                    )
                trade_data["breakout_triggered"] = True
                logger.info(
                    f"[STAGE 4] BREAKOUT triggered for {found_symbol}: LTP {ltp} >= {trigger}"
                    + (f" and < T1 {t1}" if t1 > 0 else "")
                    + " — entering."
                )
                return self._finalize_option_order(
                    trade_data, exchange, found_symbol, segment, ltp=float(ltp)
                )

        if not trade_data.get("spread_leg") and self._buy_ltp_above_range_max(trade_data, ltp):
            # Channel rule: never buy a call that ran up and is coming back down,
            # so do not rest a limit below the market.
            high = float(self._range_high(trade_data) or 0)
            cap = high + max(0.0, float(getattr(Config, "ENTRY_BREAKOUT_BUFFER_PTS", 2.0) or 0.0))
            if high > 0 and float(ltp) <= cap:
                logger.info(f"[STAGE 4] LTP {ltp} is within the entry buffer ({high}-{cap}) — placing order.")
                return self._finalize_option_order(
                    trade_data, exchange, found_symbol, segment, ltp=float(ltp)
                )
            pullback_pts = float(getattr(Config, "ENTRY_PULLBACK_WAIT_PTS", 8.0) or 0.0)
            if high > 0 and float(ltp) <= cap + pullback_pts and Config.ENTRY_QUEUE_ENABLED:
                trade_data["pullback_wait"] = True
                trade_data["queue_wait_min"] = int(getattr(Config, "ENTRY_PULLBACK_WAIT_MIN", 8) or 8)
                logger.info(
                    f"[STAGE 4] {found_symbol}: LTP {ltp} is slightly above {cap}; waiting for a pullback."
                )
                queued = self._queue_single(
                    trade_data, exchange, found_symbol, segment, observed_ltp=float(ltp)
                )
                return (
                    f"⏳ BUY {found_symbol}: LTP={float(ltp):.2f} is slightly above the buy level "
                    f"{high:.2f}. Waiting for a pullback.\n{queued}"
                )
            logger.info(f"[STAGE 4] SKIP BUY {found_symbol}: LTP {ltp} is above {cap}; not waiting for a pullback.")
            return (
                f"⏭️ SKIP BUY {found_symbol}: LTP={float(ltp):.2f} is already above the buy level "
                f"{high:.2f} (max {cap:.2f}). Not waiting for a pullback."
            )

        if self._sell_ltp_below_range_min(trade_data, ltp):
            low = self._range_low(trade_data)
            logger.info(f"[STAGE 4] LTP {ltp} < min {low} — routing to pending flow (no chase).")
            if (
                Config.ENTRY_SINGLE_LIMIT_ORDER
                and not trade_data.get("spread_leg")
                and self.place_entry_orders
            ):
                return self._place_limit_and_queue(
                    trade_data, exchange, found_symbol, segment, observed_ltp=float(ltp)
                )
            if Config.ENTRY_QUEUE_ENABLED:
                return self._queue_single(
                    trade_data, exchange, found_symbol, segment, observed_ltp=float(ltp)
                )
            return (
                f"⏳ SKIP: SELL {found_symbol} @ {ltp} is below signal min {low}. "
                "Queue/limit disabled."
            )

        if not self._ltp_in_range(trade_data, ltp):
            logger.info(f"[STAGE 4] LTP {ltp} outside range {low}-{high} — checking queue/limit config.")
            if (
                Config.ENTRY_SINGLE_LIMIT_ORDER
                and not trade_data.get("spread_leg")
                and self.place_entry_orders
            ):
                return self._place_limit_and_queue(
                    trade_data, exchange, found_symbol, segment, observed_ltp=float(ltp)
                )
            if Config.ENTRY_QUEUE_ENABLED:
                return self._queue_single(
                    trade_data, exchange, found_symbol, segment, observed_ltp=float(ltp)
                )
            return f"⏳ SKIP: {action} {found_symbol} @ {ltp} is outside range ({low}-{high})."

        logger.info(f"[STAGE 4] LTP {ltp} is IN range {low}-{high} — placing order.")
        return self._finalize_option_order(trade_data, exchange, found_symbol, segment)

    @staticmethod
    def _pending_fno_block_reason(item: dict) -> str | None:
        names: list[str] = []
        td = item.get("trade_data") if isinstance(item.get("trade_data"), dict) else {}
        names.extend(
            [
                str(item.get("trading_symbol") or ""),
                str(td.get("trading_symbol") or ""),
                str(td.get("official_symbol") or ""),
                str(td.get("stock") or ""),
            ]
        )
        for leg in item.get("legs") or []:
            if not isinstance(leg, dict):
                continue
            names.append(str(leg.get("trading_symbol") or ""))
            names.append(str(leg.get("official_symbol") or ""))
            names.append(str(leg.get("stock") or ""))
        for rex in item.get("resolved_legs") or []:
            if isinstance(rex, dict):
                names.append(str(rex.get("trading_symbol") or ""))
        return Config.fno_entry_block_reason(*names, trade_data=td)

    @serialized_protection
    @split_entry_context
    def execute_trade(self, trade_data):
        """
        Main entry point for trade execution.
        Returns a string summary of the action taken.
        """
        if trade_data.get("signal_channel_id") not in (None, ""):
            try:
                self.bind_signal_channel(int(trade_data.get("signal_channel_id") or 0))
            except (TypeError, ValueError):
                self.bind_signal_channel(0)
        action_upper = str((trade_data or {}).get("action") or "").upper()
        is_spread_entry = bool((trade_data or {}).get("spread") and (trade_data or {}).get("legs"))
        if action_upper in ("BUY", "SELL") or is_spread_entry:
            reason = Config.new_entry_cutoff_reason() or Config.fno_entry_block_reason(
                trade_data=trade_data
            )
            if reason:
                symbol = (
                    str((trade_data or {}).get("trading_symbol") or "").strip()
                    or str((trade_data or {}).get("stock") or "").strip()
                    or "spread"
                )
                logger.info(f"[STAGE 4] {reason} — skipped {symbol}.")
                return f"⏭️ {reason} — skipped {symbol}."

        if trade_data.get("spread") and trade_data.get("legs"):
            logger.info(f"[STAGE 4] Executing SPREAD ({len(trade_data['legs'])} legs).")
            return self._execute_spread(trade_data["legs"])

        action = trade_data.get("action")
        symbol = trade_data.get("stock")
        if is_book_key(str(symbol or "")):
            self.bind_signal_channel(channel_id_of(symbol))
            symbol = broker_symbol(symbol)
            trade_data["stock"] = symbol
            trade_data["trading_symbol"] = symbol
        elif trade_data.get("signal_channel_id") not in (None, ""):
            try:
                self.bind_signal_channel(int(trade_data.get("signal_channel_id") or 0))
            except (TypeError, ValueError):
                self.bind_signal_channel(0)

        if not symbol:
            logger.warning("[STAGE 4] execute_trade called with no symbol — skipping.")
            return None

        logger.info(f"[STAGE 4] execute_trade: action={action} symbol={symbol} "
                    f"dry_run={self.dry_run} place_entry_orders={self.place_entry_orders} "
                    f"entry_range={trade_data.get('entry_range')} "
                    f"sl={trade_data.get('stop_loss')} tgt={trade_data.get('target')}")

        try:
            if action == "WATCHLIST":
                self.warm_instruments_cache()
                return f"👀 Added {symbol} to watchlist. Instruments cache warmed for faster execution."

            # EXIT, TRAIL or TARGET UPDATE (symbol already resolved by StateEngine before reaching here)
            if action in ["EXIT_ALL", "TRAIL_SL", "RESTORE_SL", "UPDATE_TGT"]:
                if action == "TRAIL_SL" and (
                    bool(trade_data.get("trail_policy"))
                    or float(self._num_or(trade_data.get("stop_loss"), 0.0)) <= 0
                ):
                    prog = self.sync_target_progression_for_symbol(symbol)
                    if prog:
                        return prog
                    return (
                        f"ℹ️ TRAIL policy for {symbol}: no explicit stop price; "
                        f"1-lot runner left unchanged.{self._ltp_suffix_for_symbol(symbol)}"
                    )
                from_queue = bool(trade_data.get("_from_mgmt_queue"))
                market_state = self._market_window_state_ist()
                if not from_queue and market_state != "open":
                    qid = self._enqueue_management_action(
                        symbol=symbol,
                        action=action,
                        payload=trade_data,
                        reason=f"market_{market_state}",
                    )
                    if qid:
                        return (
                            f"⏳ {action} queued for {symbol}: market is {market_state} (IST). "
                            f"Queue id={qid}.{self._ltp_suffix_for_symbol(symbol)}"
                        )
                rec_active = self._get_active_trade_record(symbol) or {}
                fallback = self._pf_find(symbol)
                if fallback:
                    return self._pf_manage(fallback, trade_data)
                order_ids = self._oco_ids_from_record(rec_active)
                order_id = order_ids[0] if order_ids else None
                no_oco_exit_fallback = False
                trail_create_protection = False
                logger.info(f"[STAGE 4] Order IDs for {symbol}: {order_ids}")
                if not order_id:
                    # EXIT_ALL can still flatten a live broker position even when
                    # this trade has no stored OCO id (e.g., entry came with SL=0
                    # so no protection order was attached).
                    if action == "EXIT_ALL":
                        no_oco_exit_fallback = True
                        logger.info(
                            f"[STAGE 4] No OCO order ID for {symbol}; proceeding with EXIT_ALL "
                            "position-flatten fallback."
                        )
                    elif action == "TRAIL_SL":
                        trail_create_protection = True
                        logger.info(
                            f"[STAGE 4] No OCO order ID for {symbol}; TRAIL_SL will create "
                            "first protection from trail price."
                        )
                    else:
                        logger.warning(f"[STAGE 4] No order ID found for {symbol} in active_trades.json.")
                        return f"⚠️ NO ACTIVE TRADE: Could not find an open Order ID for {symbol}.{self._ltp_suffix_for_symbol(symbol)}"

                # Simulated book row from dry-run entry — nothing exists on the broker to exit/modify.
                if order_id == self.DRY_RUN_PLACEHOLDER_ORDER_ID:
                    if action == "EXIT_ALL":
                        rec0 = self._get_active_trade_record(symbol) or {}
                        self._record_completed_trade(
                            symbol=symbol,
                            active_rec=rec0,
                            close_reason="EXIT_ALL_DRYRUN",
                            exit_price=self._num_or(rec0.get("entry_avg_price"), 0.0),
                            exit_qty=int(self._num_or(rec0.get("entry_qty"), 0)),
                        )
                        self._remove_active_trade(symbol)
                        self.cancel_pending_entries_for_symbol(
                            symbol,
                            reason="EXIT_ALL",
                            channel_id=int(rec0.get("signal_channel_id") or 0),
                        )
                        logger.info(f"[STAGE 4] DRY RUN book: EXIT_ALL {symbol} — cleared local book only.")
                        return (
                            f"🧪 [DRY RUN] EXIT_ALL for {symbol}: removed from local active book "
                            f"(no broker order was placed).{self._ltp_suffix_for_symbol(symbol)}"
                        )
                    if action == "TRAIL_SL":
                        new_sl = float(trade_data["stop_loss"])
                        self._update_active_trade_levels(
                            symbol,
                            stop_loss=float(new_sl),
                            sl_true=float(new_sl),
                        )
                        logger.info(
                            f"[STAGE 4] DRY RUN book: TRAIL_SL {symbol} sl_true={new_sl} "
                            f"(not sent to broker)."
                        )
                        return (
                            f"🧪 [DRY RUN] TRAIL_SL for {symbol}: sl_true={new_sl} "
                            f"(simulated; no OCO on broker for this symbol).{self._ltp_suffix_for_symbol(symbol)}"
                        )
                    if action == "RESTORE_SL":
                        return self.restore_channel_sl(symbol, source="signal")
                    raw_tgt = float(trade_data.get("target") or 0)
                    eff_tgt = self._take_profit_order_price(raw_tgt)
                    self._update_active_trade_levels(symbol, target=raw_tgt)
                    logger.info(
                        f"[STAGE 4] DRY RUN book: UPDATE_TGT {symbol} signal {raw_tgt} → broker {eff_tgt} "
                        f"(not sent to broker)."
                    )
                    return (
                        f"🧪 [DRY RUN] UPDATE_TGT for {symbol}: signal {raw_tgt} → would place {eff_tgt} "
                        f"(simulated; no OCO on broker for this symbol).{self._ltp_suffix_for_symbol(symbol)}"
                    )

                if trail_create_protection and action == "TRAIL_SL":
                    return self._trail_sl_create_protection(
                        symbol, float(trade_data.get("stop_loss") or 0), rec_active
                    )

                if not self.client:
                    return f"⚠️ NO GROWW CLIENT: Cannot {action} for {symbol}. Configure GROWW_ACCOUNTS_JSON account credentials.{self._ltp_suffix_for_symbol(symbol)}"

                if action == "EXIT_ALL":
                    fallback_note = (
                        " [mode=position-fallback:no-oco-id]" if no_oco_exit_fallback else ""
                    )
                    lock = self._get_exit_lock(symbol)
                    if lock.get("active") and lock.get("stale"):
                        logger.warning(
                            f"[STAGE 4] EXIT_ALL stale lock cleared for {symbol}: "
                            f"lock_id={lock.get('lock_id')} age={lock.get('age_seconds'):.1f}s"
                        )
                        self._clear_exit_lock(symbol)
                        lock = self._get_exit_lock(symbol)

                    if lock.get("active") and not from_queue:
                        return (
                            f"⏳ EXIT_ALL already in progress for {symbol} "
                            f"(lock={lock.get('lock_id')}, age={lock.get('age_seconds'):.0f}s). "
                            f"Skipping duplicate signal.{self._ltp_suffix_for_symbol(symbol)}"
                        )

                    if not lock.get("active"):
                        src = "queue" if from_queue else "signal"
                        new_lock_id = str(uuid.uuid4())[:12]
                        self._set_exit_lock(symbol, lock_id=new_lock_id, reason=src)
                        logger.info(
                            f"[STAGE 4] EXIT_ALL lock armed for {symbol}: id={new_lock_id} source={src}"
                        )

                    rec_before = self._get_active_trade_record(symbol) or {}
                    product = self._record_product(rec_before)
                    owned_before = self._owned_remaining_qty(rec_before)
                    # 1) Cancel OCO protection (best effort).
                    for oid in order_ids:
                        try:
                            logger.info(
                                f"[STAGE 4] Calling Groww cancel_smart_order for {symbol} "
                                f"(segment={self.SMART_SEGMENT}, smart_order_type=OCO, id={oid})."
                            )
                            self.client.cancel_smart_order(
                                segment=self.SMART_SEGMENT,
                                smart_order_type=self.client.SMART_ORDER_TYPE_OCO,
                                smart_order_id=oid,
                            )
                        except Exception as e:
                            logger.warning(
                                f"[STAGE 4] EXIT_ALL cancel_smart_order warning for {symbol} id={oid}: {e}"
                            )

                    # 2) Sell only this bot's remaining qty (product from local book),
                    # capped by broker qty for that product — never account net.
                    pos, broker_qty = self._get_open_position_for_symbol(symbol, product=product)
                    flat_qty = self._owned_open_qty_for_protection(rec_before, broker_qty)
                    if flat_qty <= 0:
                        # Owned already 0, or our product is flat (lots may remain for another bot).
                        self._record_completed_trade(
                            symbol=symbol,
                            active_rec=rec_before,
                            close_reason="EXIT_ALL_ALREADY_FLAT",
                            exit_price=self._num_or(rec_before.get("entry_avg_price"), 0.0),
                            exit_qty=int(
                                owned_before
                                or self._num_or(rec_before.get("entry_qty"), 0)
                            ),
                        )
                        self._remove_active_trade(symbol)
                        self.cancel_pending_entries_for_symbol(
                            symbol,
                            reason="EXIT_ALL",
                            channel_id=int(rec_before.get("signal_channel_id") or 0),
                        )
                        leftover_note = ""
                        if abs(int(broker_qty or 0)) > 0 and owned_before <= 0:
                            leftover_note = (
                                f" Broker still shows {broker_qty} {product} lot(s) "
                                f"(left for other bots / manual)."
                            )
                        elif owned_before > 0 and abs(int(broker_qty or 0)) == 0:
                            leftover_note = (
                                f" Owned remaining was {owned_before} but broker {product} is flat."
                            )
                        logger.info(
                            f"[STAGE 4] EXIT SUCCESS: {symbol} owned flat after cancel "
                            f"(owned={owned_before}, broker_{product}={broker_qty}); removed from active book."
                        )
                        return (
                            f"🚨 EXIT SUCCESS: {symbol} already flat for this bot; cleared local active trade."
                            f"{leftover_note}{fallback_note}{self._ltp_suffix_for_symbol(symbol)}"
                        )

                    if abs(int(broker_qty or 0)) < owned_before:
                        logger.warning(
                            f"[STAGE 4] EXIT_ALL {symbol}: broker {product} qty {broker_qty} < "
                            f"owned {owned_before}; capping sell to {flat_qty}."
                        )

                    tx = "SELL" if int(broker_qty) > 0 else "BUY"
                    seg = str((pos or {}).get("segment") or self.SMART_SEGMENT)
                    ex = str((pos or {}).get("exchange") or "NSE")
                    logger.info(
                        f"[STAGE 4] EXIT_ALL flatten: placing MARKET {tx} {symbol} qty={flat_qty} "
                        f"(owned={owned_before}, broker_{product}={broker_qty}, "
                        f"exchange={ex}, segment={seg}, product={product})."
                    )
                    try:
                        exit_resp = self.client.place_order(
                            validity="DAY",
                            exchange=ex,
                            order_type="MARKET",
                            product=product,
                            quantity=int(flat_qty),
                            segment=seg,
                            trading_symbol=broker_symbol(symbol),
                            transaction_type=tx,
                            price=0.0,
                        )
                    except Exception as exit_exc:
                        self._alert_rms_reject(
                            symbol=symbol,
                            order_kind=f"EXIT {tx}",
                            qty=int(flat_qty),
                            remark=str(exit_exc),
                        )
                        raise

                    # 3) Success = this bot's owned remaining is 0, not broker symbol flat.
                    exit_order_id = str((exit_resp or {}).get("groww_order_id") or "")
                    exit_fallback_price = self._num_or((pos or {}).get("ltp"), 0.0)
                    if exit_fallback_price <= 0:
                        exit_fallback_price = self._fetch_ltp(ex, symbol, seg)
                    fill = self._fetch_order_fill(
                        segment=seg,
                        groww_order_id=exit_order_id,
                        fallback_price=float(exit_fallback_price or 0.0),
                        fallback_qty=flat_qty,
                    )
                    filled = int(fill.get("filled_qty") or flat_qty)
                    _, qty_after = self._get_open_position_for_symbol(symbol, product=product)
                    owned_after = max(0, owned_before - max(0, filled))
                    # If broker shows fewer than owned_after, prefer broker (partial / external sell).
                    if abs(int(qty_after or 0)) < owned_after:
                        owned_after = abs(int(qty_after or 0))

                    if owned_after > 0:
                        rec_partial = dict(rec_before)
                        rec_partial["remaining_qty"] = int(owned_after)
                        self._persist_active_trade_record(symbol, rec_partial)
                        logger.warning(
                            f"[STAGE 4] EXIT_ALL partial for {symbol}: sold={filled}, "
                            f"owned_left={owned_after}, broker_{product}={qty_after}."
                        )
                        return (
                            f"⚠️ EXIT PARTIAL: Cancelled protection for {symbol}, sold {filled} "
                            f"of owned {owned_before} (owned left {owned_after}, "
                            f"broker {product} {qty_after})."
                            f"{fallback_note}{self._ltp_suffix_for_symbol(symbol)}"
                        )

                    self._remove_active_trade(symbol)
                    self._record_completed_trade(
                        symbol=symbol,
                        active_rec=rec_before,
                        close_reason="EXIT_ALL",
                        exit_price=float(fill.get("avg_price") or 0.0),
                        exit_qty=int(filled or flat_qty),
                        close_order_id=exit_order_id,
                    )
                    self.cancel_pending_entries_for_symbol(
                        symbol,
                        reason="EXIT_ALL",
                        channel_id=int(rec_before.get("signal_channel_id") or 0),
                    )
                    leftover = abs(int(qty_after or 0))
                    leftover_note = (
                        f" Broker still shows {leftover} {product} lot(s) (other bots / leftover)."
                        if leftover > 0
                        else ""
                    )
                    logger.info(
                        f"[STAGE 4] EXIT SUCCESS: {symbol} owned qty closed "
                        f"(sold={filled}, broker_{product}_after={qty_after}); removed from active book."
                    )
                    return (
                        f"🚨 EXIT SUCCESS: Closed {symbol} owned position and cleared active trade."
                        f"{leftover_note}{fallback_note}{self._ltp_suffix_for_symbol(symbol)}"
                    )
                
                elif action == "TRAIL_SL":
                    new_sl = float(trade_data["stop_loss"])
                    broker_sl = float(new_sl)
                    logger.info(
                        f"[STAGE 4] Calling Groww modify_smart_order for {symbol}: "
                        f"sl_true={new_sl} broker_sl={broker_sl}."
                    )
                    trail_sl_cache: dict[str, dict] = {}
                    attempted = 0
                    success = 0
                    skipped_stale = 0
                    failed: list[str] = []
                    last_broker_sl = float(broker_sl)
                    for oid in order_ids:
                        attempted += 1
                        try:
                            last_broker_sl = self._modify_oco_sl(
                                symbol, oid, last_broker_sl, payload_cache=trail_sl_cache
                            )
                            success += 1
                        except Exception as e:
                            err = str(e)
                            if self._is_stale_oco_error(err):
                                skipped_stale += 1
                                logger.warning(
                                    f"[STAGE 4] TRAIL_SL skipped stale OCO leg for {symbol} id={oid}: {err}"
                                )
                                continue
                            failed.append(f"{oid}: {err}")
                            logger.warning(
                                f"[STAGE 4] TRAIL_SL leg modify failed for {symbol} id={oid}: {err}"
                            )

                    if attempted > 0 and success == 0 and skipped_stale > 0 and not failed:
                        recovered = self._retry_management_after_stale_oco(
                            symbol,
                            trade_data,
                            rec_active,
                            reason="stale OCO detected during TRAIL_SL",
                        )
                        if recovered:
                            return recovered

                    if attempted > 0 and success == 0 and failed:
                        return (
                            f"⚠️ TRAIL_SL partial: broker SL update failed for {symbol} "
                            f"(attempted={attempted}, stale={skipped_stale}, failed={len(failed)}). "
                            f"Last error: {failed[-1]}{self._ltp_suffix_for_symbol(symbol)}"
                        )

                    if attempted > 0 and success == 0:
                        return (
                            f"⚠️ TRAIL_SL skipped for {symbol}: no modifiable OCO legs found "
                            f"(attempted={attempted}, stale={skipped_stale}, failed={len(failed)})."
                            f"{self._ltp_suffix_for_symbol(symbol)}"
                        )

                    broker_sl = float(last_broker_sl)
                    self._update_active_trade_levels(
                        symbol,
                        stop_loss=broker_sl,
                        sl_true=float(new_sl),
                    )
                    logger.info(
                        f"[STAGE 4] TRAIL SUCCESS: {symbol} sl_true={new_sl} broker_sl={broker_sl} "
                        f"(attempted={attempted}, success={success}, stale={skipped_stale}, failed={len(failed)})."
                    )
                    return (
                        f"📈 TRAIL SUCCESS: Updated {symbol} SL — sl_true={new_sl}, broker_sl={broker_sl} "
                        f"(updated={success}/{attempted}, stale={skipped_stale}, failed={len(failed)})."
                        f"{self._ltp_suffix_for_symbol(symbol)}"
                    )

                elif action == "RESTORE_SL":
                    return self.restore_channel_sl(symbol, source="signal")

                elif action == "UPDATE_TGT":
                    targets = self._signal_targets(trade_data)
                    raw_tgt = float(targets[0]) if targets else float(trade_data["target"])
                    eff_tgt = self._take_profit_order_price(raw_tgt)
                    target_leg_index = int(self._num_or(trade_data.get("target_leg_index"), 0))
                    clear_stop_loss = bool(trade_data.get("clear_stop_loss") or trade_data.get("clear_sl"))
                    if eff_tgt <= 0:
                        return (
                            f"⚠️ UPDATE_TGT skipped for {symbol}: buffered target must be > 0 "
                            f"(signal {raw_tgt}, TARGET_BUFFER_PCT={Config.TARGET_BUFFER_PCT}).{self._ltp_suffix_for_symbol(symbol)}"
                        )
                    logger.info(
                        f"[STAGE 4] Calling Groww modify_smart_order for {symbol}: "
                        f"target signal {raw_tgt} → broker {eff_tgt} (targets={targets})."
                    )
                    rec_live = self._get_active_trade_record(symbol) or {}
                    oco_tgt_modify_cache: dict[str, dict] = {}
                    preferred_sl = float(self._num_or(trade_data.get("stop_loss"), 0.0))
                    if preferred_sl <= 0:
                        preferred_sl = float(
                            self._num_or(rec_live.get("sl_true"), rec_live.get("stop_loss"))
                        )
                    preserve_sl_price = preferred_sl if preferred_sl > 0 else None
                    legs = rec_live.get("oco_legs")
                    attempted = 0
                    success = 0
                    skipped_stale = 0
                    failed: list[str] = []
                    if isinstance(legs, list) and legs:
                        # Multi-target update: map targets[] to legs by target_index when provided.
                        # Single-lot runners keep their live target index (T2 or T3).
                        # A leftover runner must not be pulled back to T1 by a ladder update.
                        for i, leg in enumerate(legs):
                            if not isinstance(leg, dict):
                                continue
                            oid = str(leg.get("smart_order_id") or "")
                            if not oid:
                                continue
                            leg_target_index = int(self._num_or(leg.get("target_index"), i + 1))
                            if target_leg_index > 0 and leg_target_index != target_leg_index:
                                continue
                            attempted += 1
                            if targets:
                                if target_leg_index > 0:
                                    # Explicit T1/T2/T3 update: pick that index if present, else fall back.
                                    idx = max(1, int(target_leg_index))
                                    leg_target_signal = float(targets[min(idx, len(targets)) - 1])
                                else:
                                    # Global ladder update: update each leg by its target_index (clamped).
                                    idx = max(1, int(leg_target_index))
                                    leg_target_signal = float(targets[min(idx, len(targets)) - 1])
                            else:
                                # Single target update: unify all active legs to the new channel target.
                                leg_target_signal = float(raw_tgt)
                            leg_target_broker = self._take_profit_order_price(leg_target_signal)
                            if leg_target_broker <= 0:
                                leg_target_broker = eff_tgt
                            try:
                                try:
                                    self._modify_oco_target(
                                        oid,
                                        leg_target_broker,
                                        symbol=symbol,
                                        preserve_sl=not clear_stop_loss,
                                        preserve_sl_price=preserve_sl_price,
                                        payload_cache=oco_tgt_modify_cache,
                                    )
                                except Exception as e1:
                                    em1 = str(e1)
                                    if self._is_transient_update_tgt_error(em1):
                                        logger.warning(
                                            f"[STAGE 4] UPDATE_TGT transient error for {symbol} id={oid}; retrying once: {em1}"
                                        )
                                        time.sleep(0.8)
                                        self._modify_oco_target(
                                            oid,
                                            leg_target_broker,
                                            symbol=symbol,
                                            preserve_sl=not clear_stop_loss,
                                            preserve_sl_price=preserve_sl_price,
                                            payload_cache=oco_tgt_modify_cache,
                                        )
                                    else:
                                        raise
                                leg["target_broker"] = float(leg_target_broker)
                                leg["target_signal"] = float(leg_target_signal)
                                success += 1
                            except Exception as e:
                                em = str(e)
                                if self._is_stale_oco_error(em):
                                    skipped_stale += 1
                                    logger.warning(
                                        f"[STAGE 4] UPDATE_TGT skipped stale OCO leg for {symbol} id={oid}: {em}"
                                    )
                                    continue
                                failed.append(f"{oid}: {em}")
                                logger.warning(
                                    f"[STAGE 4] UPDATE_TGT leg modify failed for {symbol} id={oid}: {em}"
                                )
                        if success > 0:
                            self._save_active_trade(
                                symbol,
                                order_id,
                                target=float(targets[0] if targets else raw_tgt),
                                signal_targets=list(targets or []),
                                oco_legs=legs,
                            )
                    else:
                        for oid in order_ids:
                            attempted += 1
                            try:
                                try:
                                    self._modify_oco_target(
                                        oid,
                                        eff_tgt,
                                        symbol=symbol,
                                        preserve_sl=not clear_stop_loss,
                                        preserve_sl_price=preserve_sl_price,
                                        payload_cache=oco_tgt_modify_cache,
                                    )
                                except Exception as e1:
                                    em1 = str(e1)
                                    if self._is_transient_update_tgt_error(em1):
                                        logger.warning(
                                            f"[STAGE 4] UPDATE_TGT transient error for {symbol} id={oid}; retrying once: {em1}"
                                        )
                                        time.sleep(0.8)
                                        self._modify_oco_target(
                                            oid,
                                            eff_tgt,
                                            symbol=symbol,
                                            preserve_sl=not clear_stop_loss,
                                            preserve_sl_price=preserve_sl_price,
                                            payload_cache=oco_tgt_modify_cache,
                                        )
                                    else:
                                        raise
                                success += 1
                            except Exception as e:
                                em = str(e)
                                if self._is_stale_oco_error(em):
                                    skipped_stale += 1
                                    logger.warning(
                                        f"[STAGE 4] UPDATE_TGT skipped stale OCO order for {symbol} id={oid}: {em}"
                                    )
                                    continue
                                failed.append(f"{oid}: {em}")
                                logger.warning(
                                    f"[STAGE 4] UPDATE_TGT order modify failed for {symbol} id={oid}: {em}"
                                )
                    if attempted > 0 and success == 0 and skipped_stale > 0 and not failed:
                        recovered = self._retry_management_after_stale_oco(
                            symbol,
                            trade_data,
                            rec_live,
                            reason="stale OCO detected during UPDATE_TGT",
                        )
                        if recovered:
                            return recovered
                    if attempted > 0 and success == 0 and failed:
                        return (
                            f"⚠️ UPDATE_TGT partial: broker target update failed for {symbol} "
                            f"(attempted={attempted}, stale={skipped_stale}, failed={len(failed)}). "
                            f"Last error: {failed[-1]}{self._ltp_suffix_for_symbol(symbol)}"
                        )
                    if isinstance(legs, list) and legs and success > 0:
                        if clear_stop_loss:
                            for leg in legs:
                                if isinstance(leg, dict):
                                    leg["stop_order_id"] = ""
                        self._save_active_trade(
                            symbol,
                            order_id,
                            target=float(targets[0] if targets else raw_tgt),
                            stop_loss=(0.0 if clear_stop_loss else None),
                            oco_legs=legs,
                            signal_targets=list(targets or []),
                        )
                    if target_leg_index <= 0 and success > 0:
                        self._update_active_trade_levels(
                            symbol,
                            target=float(targets[0] if targets else raw_tgt),
                            stop_loss=(0.0 if clear_stop_loss else None),
                            sl_true=(0.0 if clear_stop_loss else None),
                        )
                    logger.info(
                        f"[STAGE 4] UPDATE_TGT SUCCESS: {symbol} broker target {eff_tgt} "
                        f"(signal {raw_tgt}, target_leg_index={target_leg_index or 'ALL'}, "
                        f"clear_stop_loss={clear_stop_loss}, "
                        f"attempted={attempted}, success={success}, stale={skipped_stale}, failed={len(failed)})."
                    )
                    return (
                        f"🎯 UPDATE_TGT SUCCESS: {symbol} target {eff_tgt} (signal {raw_tgt}; "
                        f"target_leg={'ALL' if target_leg_index <= 0 else target_leg_index}; "
                        f"sl={'CLEARED' if clear_stop_loss else 'UNCHANGED'}; "
                        f"updated={success}/{attempted}, stale={skipped_stale}, failed={len(failed)})."
                        f"{self._ltp_suffix_for_symbol(symbol)}"
                    )

            # BUY / SELL option entry (single leg)
            logger.info(f"[STAGE 4] Routing to option entry executor for {action} {symbol}.")
            return self._execute_option_entry(trade_data)

        except RecursionError:
            return f"❌ ERROR for {symbol}: maximum recursion depth exceeded"
        except Exception as e:
            try:
                logger.error(f"[STAGE 4] Execution Error for {symbol}: {str(e)}", exc_info=True)
            except RecursionError:
                pass
            mgmt_actions = {"EXIT_ALL", "TRAIL_SL", "RESTORE_SL", "UPDATE_TGT"}
            from_queue = bool(trade_data.get("_from_mgmt_queue"))
            if action in mgmt_actions and not from_queue and Config.MGMT_QUEUE_ENABLED:
                err_text = str(e)
                if self._is_transient_mgmt_error(err_text) and not self._is_nonretryable_mgmt_error(err_text):
                    qid = self._enqueue_management_action(
                        symbol=symbol,
                        action=action,
                        payload=trade_data,
                        reason=err_text,
                    )
                    if qid:
                        return (
                            f"⏳ {action} queued for retry on {symbol} after broker/transient error. "
                            f"Queue id={qid}. Last error: {err_text}{self._ltp_suffix_for_symbol(symbol)}"
                        )
            return f"❌ ERROR for {symbol}: {str(e)}{self._ltp_suffix_for_symbol(symbol)}"
