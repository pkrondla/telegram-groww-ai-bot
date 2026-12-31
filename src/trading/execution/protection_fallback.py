"""Persistent regular stop-loss/target pairs used when Groww OCO creation fails."""
from __future__ import annotations

import copy
import functools
import json
import re
import threading
import time
import uuid
from contextlib import contextmanager

from src.core.logger import logger, redact_secrets
from src.trading.execution.book_key import broker_symbol, channel_id_of, is_book_key
from src.trading.execution.groww_egress import capture_groww_responses

TERMINAL = {
    "EXECUTED", "FILLED", "COMPLETED", "COMPLETE", "CANCELLED", "CANCELED",
    "REJECTED", "FAILED", "EXPIRED", "REJECT",
}
FILLED = {"EXECUTED", "FILLED", "COMPLETED", "COMPLETE"}
SMART_TERMINAL = TERMINAL
REMINDER_SECONDS = 600
CANCEL_POLL_DELAYS = (0.3, 0.5, 0.8, 1.0)
CANCEL_GRACE_SECONDS = 20
EXIT_INTENT_SECONDS = 60
MAX_TARGET_ATTEMPTS = 2
REJECTED = {"REJECTED", "FAILED", "REJECT"}
_MARGIN_REMARK = re.compile(r"margin|insufficient|shortfall|funds|balance", re.I)
_RMS_REJECT_RE = re.compile(r"\brms\b|margin\s*exceed|margin|insufficient|shortfall", re.I)
_DEAD_ORDER_RE = re.compile(
    r"placed today|not from today|order status is available only|does not exist|not exist|not found",
    re.I,
)
SYNC_ERROR_ALERT_AFTER = 3
_GUARD = threading.RLock()
_SENSITIVE = re.compile(
    r"authorization|token|secret|api[_-]?key|password|totp|cookie|credential", re.I
)


def _db():
    from src.trading.execution import trader

    return trader.db


def _f(value, default=0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return float(default)


def _i(value, default=0) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return int(default)


def _unwrap(value):
    if isinstance(value, dict) and isinstance(value.get("payload"), dict):
        return value["payload"]
    return value


def _status(payload: dict) -> str:
    return str(payload.get("order_status") or payload.get("status") or "").upper().strip()


def _backoff(attempts: int) -> int:
    steps = (5, 15, 30, 60, 120, 300)
    return steps[min(max(int(attempts), 1), len(steps)) - 1]


def is_dead_order_error(err: str) -> bool:
    return bool(_DEAD_ORDER_RE.search(str(err or "")))


def wait_for_broker(check, delays=None) -> bool:
    """Run check now and again after short delays until it returns True."""
    if check():
        return True
    for delay in (CANCEL_POLL_DELAYS if delays is None else delays):
        if delay > 0:
            time.sleep(delay)
        if check():
            return True
    return False


def _cancel_in_flight(order: dict | None) -> bool:
    if not order or _terminal(order):
        return False
    status = str(order.get("status") or "").upper()
    if "CANCEL" in status:
        return True
    return bool(order.get("cancel_accepted"))


def _identity(rec: dict) -> str:
    return str(
        rec.get("parent_trade_id")
        or rec.get("entry_order_id")
        or rec.get("opened_at_ist")
        or ""
    )


def _orders(pair: dict, history: bool = True) -> list[dict]:
    out = list(pair.get("history") or []) if history else []
    for side in ("sl", "target"):
        if pair.get(side):
            out.append(pair[side])
    return out


def _terminal(order: dict | None) -> bool:
    return order is None or str(order.get("status") or "").upper() in TERMINAL


def _live(order: dict | None) -> bool:
    return bool(order and order.get("id") and not _terminal(order))


def _filled(pair: dict) -> int:
    return sum(_i(o.get("filled")) for o in _orders(pair))


def _remaining(pair: dict) -> int:
    return max(0, _i(pair.get("qty")) - _filled(pair) - _i(pair.get("external_closed")))


def protection_lock(self):
    with _GUARD:
        lock = self.__dict__.get("_protection_rlock")
        if lock is None:
            lock = threading.RLock()
            self._protection_rlock = lock
        return lock


def serialized_protection(fn):
    """Serialize protection changes for one account."""

    @functools.wraps(fn)
    def wrapper(self, *args, **kwargs):
        with protection_lock(self):
            return fn(self, *args, **kwargs)

    return wrapper


class OcoFallbackRequired(Exception):
    def __init__(self, message: str, *, oco_failed: bool = True, details: dict | None = None):
        super().__init__(message)
        self.oco_failed = oco_failed
        self.details = details or {}


def fallback_rearm(fn):
    @functools.wraps(fn)
    def wrapper(self, symbol, rec, position, *, force=False, payload_cache=None):
        with protection_lock(self):
            key = self._lookup_key(symbol, self._load_active_trades()) or symbol
            with self._pf_channel(key):
                existing = self._pf_find(key)
                if existing:
                    self._pf_sync(existing, force=bool(force and getattr(self._signal_channel, "admin_rearm", False)))
                    current = self._pf_get(key)
                    protected = bool(current and self._pf_is_protected(current))
                    return protected, self._pf_summary(current) or None
                try:
                    return fn(self, symbol, rec, position, force=force, payload_cache=payload_cache)
                except OcoFallbackRequired as exc:
                    details = exc.details
                    if exc.oco_failed:
                        message = self._pf_handle_oco_failure(key, exc, **details)
                    else:
                        message = self._pf_start(key, **details)
                    current = self._pf_get(key)
                    protected = bool(current and self._pf_is_protected(current))
                    return protected, message or None

    return wrapper


class ProtectionFallbackMixin:
    def _pf_oco_request(self, ref, segment, symbol, qty, product, exchange, target, sl) -> dict:
        return dict(
            smart_order_type=self.client.SMART_ORDER_TYPE_OCO,
            reference_id=ref,
            segment=segment,
            trading_symbol=broker_symbol(symbol),
            quantity=int(qty),
            net_position_quantity=int(qty),
            transaction_type="SELL",
            product_type=product,
            exchange=exchange,
            duration="DAY",
            target={
                "trigger_price": float(target),
                "price": None,
                "order_type": "MARKET",
            },
            stop_loss={
                "trigger_price": float(sl),
                "price": float(sl),
                "order_type": "SL",
            },
        )

    @staticmethod
    def _pf_check_oco_response(response) -> None:
        payload = _unwrap(response)
        if isinstance(payload, dict):
            status = _status(payload)
            if status in ("REJECTED", "FAILED", "REJECT", "FAILURE"):
                raise RuntimeError(str(payload.get("remark") or payload.get("message") or f"OCO {status}"))

    def _pf_handle_oco_failure(
        self,
        symbol: str,
        error: Exception,
        *,
        exchange: str | None = None,
        segment: str | None = None,
        initial_plan: list[dict] | None = None,
        created_legs: list[dict] | None = None,
    ) -> str:
        self._alert_rms_reject(
            symbol=symbol,
            order_kind="OCO",
            remark=str(error),
        )
        self._pf_trip_account()
        return self._pf_start(
            symbol,
            error=str(error),
            exchange=exchange,
            segment=segment,
            initial_plan=initial_plan,
            created_legs=created_legs,
        )

    @contextmanager
    def _pf_channel(self, key: str):
        previous = self.current_signal_channel()
        if is_book_key(key):
            self.bind_signal_channel(channel_id_of(key))
        try:
            yield
        finally:
            self.bind_signal_channel(previous)

    def _pf_get(self, key: str) -> dict | None:
        return _db().get_protection_state(self.account_id, "trade:" + key)

    def _pf_save(self, state: dict) -> None:
        _db().set_protection_state(self.account_id, "trade:" + state["key"], state)

    def _pf_delete(self, key: str) -> None:
        _db().set_protection_state(self.account_id, "trade:" + key, None)

    def _pf_all(self) -> dict[str, dict]:
        return _db().list_protection_states(self.account_id, "trade:")

    def _pf_rebuild_fallback_plan(self, key: str, rec: dict, state: dict) -> None:
        """Replace a full-qty single pair with a lot-split plan once targets are known."""
        rec = self._normalize_active_trade_record(rec or {})
        targets = self._record_signal_targets(rec)
        if len(targets) < 2:
            return
        pairs = [p for p in (state.get("pairs") or []) if _remaining(p) > 0]
        if any(_i(p.get("filled")) > 0 or _i((p.get("sl") or {}).get("filled")) > 0 for p in pairs):
            return
        qty = sum(_remaining(p) for p in pairs) or self._owned_remaining_qty(rec)
        lot_size = max(1, int(self._num_or(rec.get("lot_size"), 0)))
        plan = self._build_oco_legs_plan(total_qty=qty, lot_size=lot_size, signal_targets=targets)
        if len(plan) <= 1 or len(pairs) == len(plan):
            same = len(pairs) == len(plan) and all(
                _i(pairs[i].get("qty")) == _i(plan[i].get("qty"))
                and abs(_f(pairs[i].get("target_signal")) - _f(plan[i].get("target_signal"))) < 0.01
                for i in range(len(plan))
            )
            if same or len(plan) <= 1:
                return
        if not self._pf_cancel_all(state):
            return
        sl = _f(rec.get("sl_true")) or _f(rec.get("stop_loss"))
        state["pairs"] = [
            self._pf_make_pair(
                _i(leg.get("qty")),
                _i(leg.get("target_index"), 1) or 1,
                _f(leg.get("target_signal")),
                sl,
            )
            for leg in plan
            if _i(leg.get("qty")) > 0
        ]
        state["initialized"] = True
        rec["signal_targets"] = list(targets)
        rec["target"] = float(targets[0])
        self._upsert_slice(key, rec)
        self._pf_save(state)

    def _pf_find(self, symbol: str) -> dict | None:
        trades = self._load_active_trades()
        key = self._lookup_key(symbol, trades)
        if key is None:
            return None
        state = self._pf_get(key)
        if state and state.get("identity") and _identity(trades[key]) not in ("", state["identity"]):
            return None
        return state

    # ------------------------------------------------------------------
    # Account mode
    # ------------------------------------------------------------------
    def protection_mode(self) -> str:
        account = _db().get_protection_state(self.account_id, "account") or {}
        today = self._today_ist_iso()
        if account.get("fallback_date") == today:
            return "REGULAR"
        manual = account.get("manual")
        if manual in ("OCO", "REGULAR"):
            return manual
        configured = str(getattr(self, "configured_protection_mode", "AUTO") or "AUTO").upper()
        return "REGULAR" if configured == "REGULAR" else "OCO"

    def set_protection_mode(self, mode: str) -> str:
        mode = str(mode or "").upper()
        if mode not in ("OCO", "REGULAR"):
            raise ValueError("Protection mode must be OCO or REGULAR.")
        with protection_lock(self):
            _db().set_protection_state(
                self.account_id, "account", {"manual": mode, "fallback_date": ""}
            )
            self._pf_monitor_targets_on = ""
        label = "native Groww OCO" if mode == "OCO" else "regular linked stop-loss and target orders"
        return (
            f"[{self.account_id}] New trades will use {label}. "
            "Existing open trades keep their current protection."
        )

    def _pf_trip_account(self) -> None:
        account = _db().get_protection_state(self.account_id, "account") or {}
        account["fallback_date"] = self._today_ist_iso()
        _db().set_protection_state(self.account_id, "account", account)

    # ------------------------------------------------------------------
    # Diagnostics and alerts
    # ------------------------------------------------------------------
    def _pf_redact(self, value):
        if isinstance(value, dict):
            return {
                str(k): ("***REDACTED***" if _SENSITIVE.search(str(k)) else self._pf_redact(v))
                for k, v in value.items()
            }
        if isinstance(value, (list, tuple)):
            return [self._pf_redact(v) for v in value]
        if isinstance(value, str):
            text = redact_secrets(value)
            text = re.sub(r"(?i)bearer\s+[A-Za-z0-9._~+/=-]+", "Bearer ***REDACTED***", text)
            text = re.sub(
                r'(?i)(["\']?(?:authorization|access_token|token|api_key|api_secret|totp_secret|password)["\']?\s*[:=]\s*)["\']?[^"\',\s}]+',
                r"\1***REDACTED***",
                text,
            )
            for secret in (
                getattr(self, "_access_token", None),
                getattr(self, "_api_key_override", None),
                getattr(self, "_totp_secret_override", None),
            ):
                if isinstance(secret, str) and len(secret) >= 4:
                    text = text.replace(secret, "***REDACTED***")
            return text
        if value is None or isinstance(value, (bool, int, float)):
            return value
        return self._pf_redact(str(value))

    def _pf_api(self, method: str, endpoint: str, source: str, **kwargs):
        """Call Groww and log shareable diagnostics when the request fails."""
        with capture_groww_responses() as captured:
            try:
                response = getattr(self.client, method)(**kwargs)
            except Exception as exc:
                self._pf_log_error(method, endpoint, source, kwargs, captured, exc=exc)
                raise
            payload = _unwrap(response)
            if isinstance(payload, dict) and _status(payload) in ("REJECTED", "FAILED", "REJECT"):
                self._pf_log_error(method, endpoint, source, kwargs, captured, response=response)
            return response

    def _pf_log_error(self, method, endpoint, source, kwargs, captured, *, exc=None, response=None):
        try:
            http = captured[-1] if captured else {}
            body = http.get("response", response)
            error = body.get("error") if isinstance(body, dict) else None
            error = error if isinstance(error, dict) else {}
            code = getattr(exc, "code", None) if exc is not None else None
            if code is None:
                code = error.get("code")
            message = (
                getattr(exc, "msg", None) or str(exc)
                if exc is not None
                else str(( _unwrap(response) or {}).get("remark") or "Order rejected")
            )
            data = {
                "timestamp_ist": self._now_ist_iso(),
                "account": self.account_id,
                "source": source,
                "endpoint": endpoint,
                "reference_id": kwargs.get("reference_id") or kwargs.get("order_reference_id"),
                "request": {k: v for k, v in kwargs.items() if k != "timeout"},
                "error_type": type(exc).__name__ if exc is not None else "BrokerRejection",
                "error_code": code,
                "error_message": message,
                "http_status": http.get("http_status"),
                "request_id": http.get("request_id"),
                "response_ids": http.get("response_ids") or {},
                "response": body,
            }
            tag = "[GROWW OCO API ERROR]" if "order-advance" in endpoint else "[GROWW ORDER API ERROR]"
            # WARNING keeps the diagnostic in the log; Telegram alerts are deduplicated separately.
            logger.warning("%s %s", tag, json.dumps(self._pf_redact(data), ensure_ascii=False, default=str))
        except Exception as log_exc:
            logger.warning(
                "[GROWW API ERROR] account=%s endpoint=%s diagnostic logging failed: %s",
                getattr(self, "account_id", ""),
                endpoint,
                type(log_exc).__name__,
            )

    def _create_smart_order_logged(self, *, _source: str, **kwargs):
        return self._pf_api(
            "create_smart_order", "POST /v1/order-advance/create", _source, **kwargs
        )

    def _alert_rms_reject(
        self,
        *,
        symbol: str,
        order_kind: str,
        qty: int = 0,
        remark: str = "",
        order_id: str = "",
        state: dict | None = None,
    ) -> None:
        """Queue a Telegram alert for an RMS / margin reject on this account."""
        text = str(remark or "")
        if not text or not _RMS_REJECT_RE.search(text):
            return
        key = f"rms:{order_id or ''}:{order_kind}:{symbol}:{text[:80]}"
        seen = self.__dict__.setdefault("_rms_alerted", set())
        if key in seen:
            return
        seen.add(key)
        qty_bit = f" qty={int(qty)}" if int(qty or 0) > 0 else ""
        oid_bit = f" order={order_id}" if order_id else ""
        self._pf_alert(
            state or {},
            f"🚨 RMS reject on {order_kind} {broker_symbol(symbol)}{qty_bit}{oid_bit}: {text}",
        )

    def _pf_alert(self, state: dict, message: str) -> None:
        with protection_lock(self):
            queue = _db().get_protection_state(self.account_id, "alerts") or {"items": []}
            text = f"[{self.account_id}] {self._pf_redact(message)}"
            queue["items"].append(text)
            _db().set_protection_state(self.account_id, "alerts", queue)
        logger.warning("[PROTECTION] [%s] %s", self.account_id, self._pf_redact(message))

    def _pf_event_alert(self, state: dict, event: str, message: str) -> None:
        events = state.setdefault("events", {})
        now = time.time()
        last = _f(events.get(event))
        if not last or now - last >= REMINDER_SECONDS:
            self._pf_alert(state, message)
            events[event] = now
            self._pf_save(state)

    def drain_protection_alerts(self) -> list[str]:
        with protection_lock(self):
            queue = _db().get_protection_state(self.account_id, "alerts") or {"items": []}
            items = list(queue.get("items") or [])
            if items:
                _db().set_protection_state(self.account_id, "alerts", None)
            return items

    def requeue_protection_alerts(self, items: list[str]) -> None:
        if not items:
            return
        with protection_lock(self):
            queue = _db().get_protection_state(self.account_id, "alerts") or {"items": []}
            queue["items"] = list(items) + list(queue.get("items") or [])
            _db().set_protection_state(self.account_id, "alerts", queue)

    # ------------------------------------------------------------------
    # Broker reads
    # ------------------------------------------------------------------
    def _pf_position(self, state: dict) -> tuple[dict, int]:
        if self.client is None:
            raise RuntimeError("Groww client is unavailable")
        positions = self._active_positions_map(product=state["product"])
        pos = positions.get(state["symbol"]) or {}
        return pos, (self._position_quantity(pos) if pos else 0)

    def _pf_list(self, kind: str, segment: str, status: str | None = None) -> list[dict]:
        rows: list[dict] = []
        seen_pages: set[str] = set()
        for page in range(100):
            if kind == "smart":
                response = self.client.get_smart_order_list(
                    smart_order_type="OCO",
                    segment=segment,
                    status=status or "ACTIVE",
                    page=page,
                    page_size=50,
                )
                names = ("orders", "smart_orders", "order_list")
            else:
                response = self.client.get_order_list(page=page, page_size=25, segment=segment)
                names = ("order_list", "orders")
            payload = _unwrap(response)
            batch = None
            if isinstance(payload, list):
                batch = payload
            elif isinstance(payload, dict):
                for name in names:
                    if name in payload:
                        batch = payload[name] or []
                        break
            if not isinstance(batch, list):
                raise RuntimeError(f"Unexpected Groww {kind} order list response")
            if not batch:
                return rows
            signature = json.dumps(batch, sort_keys=True, default=str)
            if signature in seen_pages:
                raise RuntimeError(f"Groww {kind} order list repeated a page")
            seen_pages.add(signature)
            rows.extend(r for r in batch if isinstance(r, dict))
            page_size = 50 if kind == "smart" else 25
            if len(batch) < page_size:
                return rows
        raise RuntimeError(f"Groww {kind} order list exceeded pagination limit")

    def _pf_matches(self, state: dict, order: dict) -> bool:
        if broker_symbol(str(order.get("trading_symbol") or "")) != state["symbol"]:
            return False
        product = str(order.get("product") or order.get("product_type") or "").upper()
        if product and product != state["product"]:
            return False
        side = str(order.get("transaction_type") or "SELL").upper()
        return side == "SELL"

    # ------------------------------------------------------------------
    # Start fallback
    # ------------------------------------------------------------------
    def _pf_start(
        self,
        symbol: str,
        *,
        error: str = "",
        exchange: str | None = None,
        segment: str | None = None,
        initial_plan: list[dict] | None = None,
        created_legs: list[dict] | None = None,
    ) -> str:
        with protection_lock(self):
            trades = self._load_active_trades()
            key = self._lookup_key(symbol, trades)
            if key is None:
                self._pf_alert(
                    {},
                    f"⚠️ Position is not protected: {broker_symbol(symbol)}. "
                    f"OCO failed ({error or 'OCO unavailable'}) and the local trade was not found.",
                )
                return ""
            rec = self._normalize_active_trade_record(trades[key])
            existing = self._pf_find(key)
            if existing:
                self._pf_sync(existing, force=False)
                return self._pf_summary(self._pf_get(key))

            # An older trade on the same key must finish cancelling before reuse.
            stale = self._pf_get(key)
            if stale:
                self._pf_cleanup_orphan(stale)
                if self._pf_get(key):
                    self._pf_alert(
                        stale,
                        f"⚠️ Position is not protected: {broker_symbol(key)}. "
                        "Previous protective orders are still awaiting cancellation.",
                    )
                    return ""

            state = {
                "key": key,
                "identity": _identity(rec),
                "symbol": broker_symbol(key),
                "exchange": str(exchange or rec.get("exchange") or "NSE"),
                "segment": str(segment or rec.get("segment") or "FNO"),
                "product": self._record_product(rec),
                "initialized": False,
                "native": [],
                "pairs": [],
                "initial_plan": copy.deepcopy(initial_plan or []),
                "known_native": copy.deepcopy(created_legs or []),
                "attempts": 0,
                "next_retry": 0,
                "last_error": self._pf_redact(str(error or "")),
                "oco_failed": bool(error),
                "entry_ids": [
                    str(x) for x in list(rec.get("entry_order_ids") or []) + [rec.get("entry_order_id")] if x
                ],
                "created_at": time.time(),
                "was_unprotected": False,
                "announced": False,
                "events": {},
            }
            self._pf_save(state)
            with self._pf_channel(key):
                self._pf_sync(state, force=True)
            return self._pf_summary(self._pf_get(key))

    def _pf_native_leg(self, payload: dict, rec: dict, known: dict | None = None) -> dict:
        known = known or {}
        sid = str(payload.get("smart_order_id") or known.get("smart_order_id") or "")
        target = self._oco_payload_target_trigger_price(payload) or _f(known.get("target_broker"))
        signal = _f(known.get("target_signal"))
        index = _i(known.get("target_index"))
        if not index:
            for i, t in enumerate(self._record_signal_targets(rec), start=1):
                if target and abs(self._take_profit_order_price(t) - target) < 0.051:
                    index, signal = i, float(t)
                    break
        return {
            "id": sid,
            "qty": _i(payload.get("quantity"), _i(known.get("qty"))),
            "target_index": index or 1,
            "target_signal": signal or target,
            "target_broker": target,
            "status": str(payload.get("status") or known.get("status") or "ACTIVE").upper(),
            "target_order_id": str(known.get("target_order_id") or ""),
            "stop_order_id": str(known.get("stop_order_id") or ""),
            "filled": 0,
        }

    def _pf_initialize(self, state: dict, rec: dict) -> bool:
        pos, broker_qty = self._pf_position(state)
        if broker_qty <= 0:
            raise RuntimeError("Broker position is not visible yet")
        if not pos.get("exchange") is None:
            state["exchange"] = str(pos.get("exchange") or state["exchange"])
        owned = self._owned_remaining_qty(rec)
        qty = min(owned, broker_qty)
        if qty <= 0:
            raise RuntimeError("No remaining owned quantity to protect")

        smart = self._pf_list("smart", state["segment"], "ACTIVE")
        regular = self._pf_list("regular", state["segment"])

        other_ids: set[str] = set()
        for other_key, other in self._load_active_trades().items():
            if other_key != state["key"]:
                other_ids.update(self._oco_ids_from_record(self._normalize_active_trade_record(other)))
        for other_key, other_state in self._pf_all().items():
            if other_key == state["key"]:
                continue
            for n in other_state.get("native") or []:
                other_ids.add(str(n.get("id") or ""))
            for pair in other_state.get("pairs") or []:
                for o in _orders(pair):
                    other_ids.add(str(o.get("id") or ""))

        known = {}
        for leg in list(rec.get("oco_legs") or []) + list(state.get("known_native") or []):
            if isinstance(leg, dict) and leg.get("smart_order_id"):
                known[str(leg["smart_order_id"])] = leg

        native: list[dict] = []
        seen: set[str] = set()
        for item in smart:
            sid = str(item.get("smart_order_id") or "")
            if not sid or sid in seen or sid in other_ids:
                continue
            seen.add(sid)
            if item.get("trading_symbol") and not self._pf_matches(state, item):
                continue
            detail = item
            if not item.get("trading_symbol") or not item.get("quantity"):
                detail = self.client.get_smart_order(
                    segment=state["segment"], smart_order_type="OCO", smart_order_id=sid
                )
                detail = _unwrap(detail)
                if not isinstance(detail, dict):
                    raise RuntimeError(f"Could not read existing OCO {sid}")
            if not self._pf_matches(state, detail):
                continue
            if _status(detail) in SMART_TERMINAL:
                continue
            native.append(self._pf_native_leg(detail, rec, known.get(sid)))

        # Locally known orders may lag in the broker list; verify each one directly.
        for sid in list(dict.fromkeys(list(known) + self._oco_ids_from_record(rec))):
            if not sid or sid in seen or sid in other_ids or sid == self.DRY_RUN_PLACEHOLDER_ORDER_ID:
                continue
            detail = _unwrap(
                self.client.get_smart_order(
                    segment=state["segment"], smart_order_type="OCO", smart_order_id=sid
                )
            )
            if not isinstance(detail, dict):
                raise RuntimeError(f"Could not read existing OCO {sid}")
            if _status(detail) not in SMART_TERMINAL:
                native.append(self._pf_native_leg(detail, rec, known.get(sid)))
            seen.add(sid)

        child_ids = set()
        for n in native:
            child_ids.update(x for x in (n.get("target_order_id"), n.get("stop_order_id")) if x)

        existing_regular = []
        for order in regular:
            oid = str(order.get("groww_order_id") or "")
            if not oid or oid in other_ids or oid in child_ids:
                continue
            if not self._pf_matches(state, order) or _status(order) in TERMINAL:
                continue
            existing_regular.append(order)

        sl = float(self._round_price_to_tick(
            _f(rec.get("sl_true"), _f(rec.get("stop_loss"))) or _f(rec.get("stop_loss")),
            mode="nearest",
        ))
        targets = self._record_signal_targets(rec)

        pairs: list[dict] = []

        def new_pair(q: int, index: int, signal: float) -> dict:
            return {
                "id": uuid.uuid4().hex[:10],
                "qty": int(q),
                "target_index": int(index or 1),
                "target_signal": float(signal),
                "target_price": float(self._take_profit_order_price(signal)) if signal > 0 else 0.0,
                "sl_price": sl,
                "sl": None,
                "target": None,
                "history": [],
                "external_closed": 0,
                "recorded": 0,
                "monitor_target": False,
                "attempts": 0,
                "next_retry": 0,
                "target_attempts": 0,
                "target_next_retry": 0,
            }

        # Preserve existing regular sell orders, including manually placed protection.
        adopted_stops = [o for o in existing_regular if str(o.get("order_type") or "").upper() in ("SL", "SL_M", "SL-M")]
        adopted_targets = [o for o in existing_regular if str(o.get("order_type") or "").upper() == "LIMIT"]
        other_sells = [o for o in existing_regular if o not in adopted_stops and o not in adopted_targets]
        if other_sells:
            raise RuntimeError("An existing broker sell order is pending for this position")

        def open_qty(o):
            return max(0, _i(o.get("quantity")) - _i(o.get("filled_quantity")))

        def adopted(o):
            return {
                "id": str(o["groww_order_id"]),
                "ref": str(o.get("order_reference_id") or ""),
                "type": str(o.get("order_type") or "").upper(),
                "qty": _i(o.get("quantity")),
                "filled": 0,
                "base_filled": _i(o.get("filled_quantity")),
                "avg_price": 0.0,
                "status": _status(o) or "OPEN",
                "price": _f(o.get("price")),
                "trigger": _f(o.get("trigger_price")),
                "day": self._today_ist_iso(),
                "created_at": time.time(),
            }

        while adopted_stops or adopted_targets:
            stop = adopted_stops.pop(0) if adopted_stops else None
            target = None
            if stop is not None:
                for candidate in adopted_targets:
                    if open_qty(candidate) == open_qty(stop):
                        target = candidate
                        adopted_targets.remove(candidate)
                        break
            elif adopted_targets:
                target = adopted_targets.pop(0)
            q = max(open_qty(stop) if stop else 0, open_qty(target) if target else 0)
            if q <= 0:
                continue
            signal = targets[0] if targets else 0.0
            pair = new_pair(q, 1, signal)
            if stop:
                pair["sl"] = adopted(stop)
                pair["sl_price"] = _f(stop.get("trigger_price")) or sl
            if target:
                pair["target"] = adopted(target)
                pair["target_price"] = _f(target.get("price")) or pair["target_price"]
            pair["adopted"] = True
            pairs.append(pair)

        covered = sum(_i(n["qty"]) for n in native) + sum(_i(p["qty"]) for p in pairs)
        uncovered = max(0, qty - covered)
        if covered > qty:
            state["conflict"] = True
            self._pf_alert(
                state,
                f"🚨 {state['symbol']}: duplicate sell orders cover {covered} units, "
                f"but the open position is {qty}. Check Groww immediately.",
            )

        if uncovered > 0:
            plan = []
            initial = copy.deepcopy(state.get("initial_plan") or [])
            if initial:
                # Remove portions already protected by native OCOs.
                for n in native:
                    left = _i(n["qty"])
                    ordered = sorted(
                        initial,
                        key=lambda l: 0 if _i(l.get("target_index")) == _i(n.get("target_index")) else 1,
                    )
                    for leg in ordered:
                        take = min(left, _i(leg.get("qty")))
                        leg["qty"] = _i(leg.get("qty")) - take
                        left -= take
                        if left <= 0:
                            break
                for p in pairs:
                    left = _i(p["qty"])
                    for leg in initial:
                        take = min(left, _i(leg.get("qty")))
                        leg["qty"] = _i(leg.get("qty")) - take
                        left -= take
                        if left <= 0:
                            break
                plan = [l for l in initial if _i(l.get("qty")) > 0]
            if sum(_i(l.get("qty")) for l in plan) != uncovered:
                plan = self._build_rearm_plan_for_open_position(rec, uncovered)
            if not plan:
                signal = targets[0] if targets else _f(rec.get("target"))
                plan = [{"qty": uncovered, "target_index": 1, "target_signal": signal}]
            for leg in plan:
                pairs.append(
                    new_pair(
                        _i(leg.get("qty")),
                        _i(leg.get("target_index"), 1) or 1,
                        _f(leg.get("target_signal"), _f(rec.get("target"))),
                    )
                )

        state["native"] = native
        state["pairs"] = pairs
        state["initial_qty"] = qty
        state["initialized"] = True
        self._pf_save(state)

        if native:
            current = self._load_active_trades().get(state["key"])
            if current is not None:
                current = dict(current)
                current["smart_order_id"] = native[0]["id"]
                current["oco_legs"] = [
                    {
                        "smart_order_id": n["id"],
                        "qty": n["qty"],
                        "target_signal": n["target_signal"],
                        "target_broker": n["target_broker"],
                        "target_index": n["target_index"],
                        "status": "ACTIVE",
                        "target_order_id": n.get("target_order_id", ""),
                        "stop_order_id": n.get("stop_order_id", ""),
                    }
                    for n in native
                ]
                self._upsert_slice(state["key"], current)
        return True

    # ------------------------------------------------------------------
    # Regular order lifecycle
    # ------------------------------------------------------------------
    def _pf_apply_order(self, order: dict, payload: dict) -> None:
        payload = _unwrap(payload)
        if not isinstance(payload, dict):
            raise RuntimeError("Unexpected Groww order response")
        oid = str(payload.get("groww_order_id") or "")
        if oid:
            order["id"] = oid
        status = _status(payload)
        if not status:
            raise RuntimeError(f"Groww returned no status for order {order.get('id') or order.get('ref')}")
        base = _i(order.get("base_filled"))
        raw_filled = _i(payload.get("filled_quantity"), _i(payload.get("filled_qty")))
        if status in FILLED:
            raw_filled = max(raw_filled, _i(payload.get("quantity"), _i(order.get("qty"))))
        order["filled"] = max(_i(order.get("filled")), max(0, raw_filled - base))
        if payload.get("quantity") is not None:
            order["qty"] = _i(payload.get("quantity"), _i(order.get("qty")))
        avg = _f(payload.get("average_fill_price"), 0) or _f(payload.get("average_price"), 0)
        if avg > 0:
            order["avg_price"] = avg
        order["status"] = status
        if payload.get("remark"):
            order["remark"] = self._pf_redact(str(payload.get("remark")))

    def _pf_resolve(self, state: dict, order: dict) -> bool:
        """Resolve an order whose submission result was ambiguous."""
        if order.get("id"):
            return True
        ref = str(order.get("ref") or "")
        found = None
        try:
            response = _unwrap(
                self.client.get_order_status_by_reference(
                    segment=state["segment"], order_reference_id=ref
                )
            )
            if isinstance(response, dict) and response.get("groww_order_id"):
                found = response
        except Exception:
            pass
        listed = False
        if found is None:
            try:
                for item in self._pf_list("regular", state["segment"]):
                    if str(item.get("order_reference_id") or "") == ref:
                        found = item
                        break
                listed = True
            except Exception as exc:
                logger.warning("[PROTECTION] Could not verify order reference %s: %s", ref, exc)
        if found is not None:
            self._pf_apply_order(order, found)
            self._pf_save(state)
            return True
        # Allow a retry only after a successful broker listing and a grace period.
        age = time.time() - _f(order.get("created_at"))
        previous_day = bool(order.get("day") and order.get("day") < self._today_ist_iso())
        if listed and (age >= 30 or previous_day):
            order["status"] = "FAILED"
            self._pf_save(state)
        return False

    def _pf_mark_dead_order(self, order: dict) -> None:
        order["status"] = "EXPIRED"
        order["expired_unverified"] = True
        order["dead"] = True

    def _pf_recover_from_today_list(self, state: dict, order: dict) -> bool:
        try:
            today_orders = self._pf_list("regular", state["segment"])
        except Exception:
            return False
        match = next(
            (
                o for o in today_orders
                if str(o.get("groww_order_id") or "") == str(order.get("id") or "")
            ),
            None,
        )
        if match is None:
            return False
        self._pf_apply_order(order, match)
        return True

    def _pf_refresh(self, state: dict, order: dict | None) -> None:
        if not order or _terminal(order):
            return
        if not order.get("id"):
            self._pf_resolve(state, order)
            return
        try:
            payload = self.client.get_order_detail(
                segment=state["segment"], groww_order_id=order["id"]
            )
            self._pf_apply_order(order, payload)
        except Exception as first:
            try:
                payload = self.client.get_order_status(
                    segment=state["segment"], groww_order_id=order["id"]
                )
                self._pf_apply_order(order, payload)
            except Exception as second:
                dead = is_dead_order_error(str(first)) or is_dead_order_error(str(second))
                previous_day = bool(order.get("day") and order["day"] < self._today_ist_iso())
                if dead or previous_day:
                    # DAY ids from a prior session, or Groww refusing a stale id, must not loop.
                    if self._pf_recover_from_today_list(state, order):
                        return
                    if dead or self._is_stale_oco_error(str(first)) or self._is_stale_oco_error(str(second)):
                        self._pf_mark_dead_order(order)
                        return
                raise second

    @staticmethod
    def _pf_cancel_grace(order: dict) -> bool:
        started = _f(order.get("cancel_started"))
        return _cancel_in_flight(order) and bool(started) and time.time() - started < CANCEL_GRACE_SECONDS

    def _pf_cancel(self, state: dict, order: dict | None, *, force: bool = False) -> bool:
        if _terminal(order):
            return True
        now = time.time()
        error = ""
        try:
            self._pf_refresh(state, order)
            if _terminal(order):
                self._pf_save(state)
                return True
            if order.get("dead"):
                self._pf_mark_dead_order(order)
                self._pf_save(state)
                return True
            if not order.get("id"):
                error = f"Order reference {order.get('ref')} is not yet confirmed"
            elif self._pf_cancel_grace(order) and now < _f(order.get("cancel_next")):
                return False
            elif force or now >= _f(order.get("cancel_next")):
                order["intentional_cancel"] = True
                order.setdefault("cancel_started", now)
                self._pf_save(state)
                try:
                    self._pf_api(
                        "cancel_order",
                        "POST /v1/order/cancel",
                        "fallback-cancel",
                        groww_order_id=order["id"],
                        segment=state["segment"],
                    )
                    order["cancel_accepted"] = True
                except Exception as exc:
                    error = str(exc)

                def settled() -> bool:
                    self._pf_refresh(state, order)
                    return _terminal(order)

                if (settled() if error else wait_for_broker(settled)):
                    self._pf_save(state)
                    return True
                if self._pf_cancel_grace(order):
                    order["cancel_next"] = time.time() + 10
                    self._pf_save(state)
                    logger.info(
                        "[PROTECTION] [%s] %s cancellation of %s still in progress (%s)",
                        self.account_id, state["symbol"], order.get("id"), order.get("status"),
                    )
                    return False
                if error and not _cancel_in_flight(order):
                    order.pop("cancel_started", None)
                    order["intentional_cancel"] = False
                order["cancel_attempts"] = _i(order.get("cancel_attempts")) + 1
                order["cancel_next"] = time.time() + _backoff(order["cancel_attempts"])
            else:
                return False
        except Exception as exc:
            error = str(exc)
        self._pf_event_alert(
            state,
            "cancel:" + str(order.get("id") or order.get("ref")),
            f"⚠️ {state['symbol']}: could not confirm cancellation of order "
            f"{order.get('id') or order.get('ref')}. "
            f"{error or 'Broker status: ' + str(order.get('status'))}. Check Groww.",
        )
        self._pf_save(state)
        return False

    def _pf_archive(self, pair: dict, side: str) -> None:
        order = pair.get(side)
        if order:
            pair.setdefault("history", []).append(order)
        pair[side] = None

    def _pf_place(self, state: dict, pair: dict, side: str, *, market: bool = False) -> dict | None:
        qty = _remaining(pair)
        if qty <= 0:
            return None
        existing = pair.get(side)
        if existing and not _terminal(existing):
            return existing
        if existing:
            self._pf_archive(pair, side)

        try:
            _, broker_qty = self._pf_position(state)
        except Exception:
            broker_qty = 0
        if broker_qty <= 0:
            state["last_error"] = "No open long position to cover with a sell"
            return None
        open_sells = self._pf_open_sell_qty(state)
        # Linked SL+target of this pair cover the same qty; count a new sell only when
        # live sells already exceed the long, which is the duplicate-cover case.
        if open_sells > broker_qty:
            state["conflict"] = True
            self._pf_event_alert(
                state,
                "duplicate-sells",
                f"⚠️ {state['symbol']}: sell orders already cover {open_sells} units "
                f"against a {broker_qty}-unit position. No additional covering sell was sent.",
            )
            return None
        qty = min(qty, broker_qty)

        if side == "sl":
            order_type = "SL"
            price = float(pair["sl_price"])
            trigger = price
        elif market:
            order_type = "MARKET"
            price = 0.0
            trigger = None
        else:
            order_type = "LIMIT"
            price = float(pair["target_price"])
            trigger = None

        ref = "FB" + uuid.uuid4().hex[:18]
        order = {
            "id": "",
            "ref": ref,
            "side": side,
            "type": order_type,
            "qty": qty,
            "filled": 0,
            "base_filled": 0,
            "avg_price": 0.0,
            "status": "SUBMITTING",
            "price": price,
            "trigger": trigger or 0.0,
            "day": self._today_ist_iso(),
            "created_at": time.time(),
        }
        pair[side] = order
        self._pf_save(state)

        def note_error(message) -> None:
            message = self._pf_redact(str(message or ""))
            order["remark"] = message
            if side == "sl" or market:
                state["last_error"] = message
            else:
                pair["target_error"] = message

        kwargs = dict(
            validity="DAY",
            exchange=state["exchange"],
            order_type=order_type,
            product=state["product"],
            quantity=int(qty),
            segment=state["segment"],
            trading_symbol=state["symbol"],
            transaction_type="SELL",
            order_reference_id=ref,
            price=price,
            trigger_price=trigger,
        )
        try:
            response = _unwrap(
                self._pf_api(
                    "place_order",
                    "POST /v1/order/create",
                    "fallback-stop-loss" if side == "sl" else "fallback-target",
                    **kwargs,
                )
            )
            if isinstance(response, dict) and response.get("groww_order_id"):
                order["id"] = str(response["groww_order_id"])
                initial_status = _status(response) or "NEW"
                order["status"] = "NEW"
                self._pf_save(state)
                try:
                    self._pf_refresh(state, order)
                except Exception as exc:
                    logger.warning(
                        "[PROTECTION] Order %s accepted; status check failed: %s",
                        order["id"], exc,
                    )
                    if initial_status in TERMINAL:
                        self._pf_apply_order(order, dict(response, order_status=initial_status))
                if order["status"] in REJECTED:
                    note_error(order.get("remark") or response.get("remark") or order["status"])
                    self._alert_rms_reject(
                        symbol=state["symbol"],
                        order_kind="SL" if side == "sl" else "TARGET",
                        qty=int(qty),
                        remark=order.get("remark") or "",
                        order_id=str(order.get("id") or ""),
                        state=state,
                    )
            elif isinstance(response, dict) and _status(response) in ("REJECTED", "FAILED", "REJECT"):
                order["status"] = "REJECTED"
                note_error(response.get("remark") or _status(response))
                self._alert_rms_reject(
                    symbol=state["symbol"],
                    order_kind="SL" if side == "sl" else "TARGET",
                    qty=int(qty),
                    remark=order.get("remark") or "",
                    order_id=str(order.get("id") or ""),
                    state=state,
                )
            else:
                order["status"] = "UNKNOWN"
                note_error("Groww returned no order ID")
                self._pf_resolve(state, order)
        except Exception as exc:
            note_error(exc)
            self._alert_rms_reject(
                symbol=state["symbol"],
                order_kind="SL" if side == "sl" else "TARGET",
                qty=int(qty),
                remark=str(exc),
                order_id=str(order.get("id") or ""),
                state=state,
            )
            order["status"] = "UNKNOWN"
            found = self._pf_resolve(state, order)
            if not found and not _terminal(order):
                code = str(getattr(exc, "code", "") or "")
                low = str(exc).lower()
                explicit = (
                    code in ("400", "401", "403", "404", "422", "429", "GA001", "GA002", "GA003")
                    or any(
                        word in low
                        for word in (
                            "rejected", "invalid", "bad request", "insufficient",
                            "not allowed", "unauthorized", "forbidden", "rate limit",
                            "too many requests", "trigger price", "cannot exceed",
                        )
                    )
                )
                if explicit:
                    order["status"] = "REJECTED"
        self._pf_save(state)
        logger.info(
            "[PROTECTION] [%s] %s %s order=%s ref=%s type=%s price=%s qty=%s status=%s%s",
            self.account_id, state["symbol"], side, order.get("id"), ref, order_type, price, qty,
            order.get("status"), f" remark={order['remark']}" if order.get("remark") else "",
        )
        return order

    def _pf_modify(self, state: dict, pair: dict, side: str) -> bool:
        order = pair.get(side)
        if not _live(order):
            return False
        remaining = _remaining(pair)
        if remaining <= 0:
            return self._pf_cancel(state, order)
        desired_qty = _i(order.get("base_filled")) + _i(order.get("filled")) + remaining
        if side == "sl":
            price = float(pair["sl_price"])
            trigger = price
        else:
            if order.get("type") == "MARKET":
                price = 0.0
                trigger = None
            else:
                price = float(pair["target_price"])
                trigger = None
        qty_ok = _i(order.get("qty")) == desired_qty
        price_ok = abs(_f(order.get("price")) - price) < 0.001
        trigger_ok = side != "sl" or abs(_f(order.get("trigger")) - float(trigger or 0)) < 0.001
        if qty_ok and price_ok and trigger_ok:
            return True
        now = time.time()
        if now < _f(order.get("modify_next")):
            return False
        try:
            response = _unwrap(
                self._pf_api(
                    "modify_order",
                    "POST /v1/order/modify",
                    "fallback-modify",
                    order_type=str(order.get("type") or ("SL" if side == "sl" else "LIMIT")),
                    segment=state["segment"],
                    groww_order_id=order["id"],
                    quantity=int(desired_qty),
                    price=price,
                    trigger_price=trigger,
                )
            )
            if isinstance(response, dict) and _status(response) in ("REJECTED", "FAILED", "REJECT"):
                raise RuntimeError(str(response.get("remark") or "Modification rejected"))
            order["qty"] = int(desired_qty)
            order["price"] = price
            order["trigger"] = float(trigger or 0)
            order["modify_attempts"] = 0
            order["modify_next"] = 0
            self._pf_save(state)
            return True
        except Exception as exc:
            order["modify_attempts"] = _i(order.get("modify_attempts")) + 1
            order["modify_next"] = now + _backoff(order["modify_attempts"])
            try:
                self._pf_refresh(state, order)
            except Exception:
                pass
            if _terminal(order):
                self._pf_save(state)
                return True
            self._alert_rms_reject(
                symbol=state["symbol"],
                order_kind=f"MODIFY {side.upper()}",
                qty=_i(order.get("qty")),
                remark=str(exc),
                order_id=str(order.get("id") or ""),
                state=state,
            )
            self._pf_event_alert(
                state,
                f"modify:{order.get('id')}",
                f"⚠️ {state['symbol']}: failed to update {side} order {order.get('id')}: {exc}. Check Groww.",
            )
            self._pf_save(state)
            return False

    def _pf_native_refresh(self, state: dict, native: dict) -> None:
        if native.get("done"):
            return
        try:
            payload = _unwrap(
                self.client.get_smart_order(
                    segment=state["segment"],
                    smart_order_type="OCO",
                    smart_order_id=native["id"],
                )
            )
        except Exception as exc:
            if is_dead_order_error(str(exc)) or self._is_stale_oco_error(str(exc)):
                native["done"] = True
                native["cancelled"] = True
                native["dead"] = True
                logger.warning(
                    "[PROTECTION] [%s] Marked dead OCO %s for %s: %s",
                    self.account_id, native.get("id"), state.get("symbol"), exc,
                )
                return
            raise
        if not isinstance(payload, dict):
            raise RuntimeError(f"Could not read OCO {native['id']}")
        status = _status(payload)
        native["status"] = status or native.get("status", "ACTIVE")
        target_id, stop_id = self._extract_oco_leg_child_order_ids(payload)
        if target_id:
            native["target_order_id"] = target_id
        if stop_id:
            native["stop_order_id"] = stop_id

        child_filled = 0
        child_live = False
        child_price = 0.0
        child_reason = ""
        seen = set()
        for side, cid in (
            ("target", native.get("target_order_id")),
            ("sl", native.get("stop_order_id")),
        ):
            if not cid or cid in seen or cid == native["id"]:
                continue
            seen.add(cid)
            try:
                child = _unwrap(
                    self.client.get_order_detail(segment=state["segment"], groww_order_id=cid)
                )
            except Exception:
                if status in ("TRIGGERED",):
                    raise
                continue
            if not isinstance(child, dict):
                continue
            cs = _status(child)
            filled = _i(child.get("filled_quantity"))
            if cs in FILLED and filled <= 0:
                filled = _i(child.get("quantity"), _i(native.get("qty")))
            if filled > 0:
                child_filled += filled
                child_price = _f(child.get("average_fill_price")) or child_price
                child_reason = "TARGET_HIT" if side == "target" else "STOP_LOSS"
            if cs and cs not in TERMINAL:
                child_live = True

        native["child_live"] = child_live
        if child_filled:
            native["filled"] = max(_i(native.get("filled")), min(_i(native["qty"]), child_filled))
            native["exit_price"] = child_price
            native["reason"] = child_reason
        if status in FILLED and not child_live:
            native["filled"] = _i(native["qty"])
            native["done"] = True
            if not native.get("exit_price"):
                fill = self._extract_oco_fill_from_payload(payload) or {}
                native["exit_price"] = _f(fill.get("exit_price"))
        elif _i(native.get("filled")) >= _i(native["qty"]) and not child_live:
            native["done"] = True
        elif status in TERMINAL and not child_live:
            native["done"] = True
            native["cancelled"] = True

    def _pf_cancel_native(self, state: dict, native: dict) -> bool:
        if native.get("done"):
            return True
        error = ""
        try:
            self._pf_native_refresh(state, native)
            if native.get("done"):
                return True
            try:
                self._pf_api(
                    "cancel_smart_order",
                    "POST /v1/order-advance/cancel",
                    "fallback-exit",
                    segment=state["segment"],
                    smart_order_type="OCO",
                    smart_order_id=native["id"],
                )
            except Exception as exc:
                error = str(exc)
            for cid in dict.fromkeys(
                [native.get("target_order_id"), native.get("stop_order_id")]
            ):
                if not cid or cid == native["id"]:
                    continue
                try:
                    child = _unwrap(
                        self.client.get_order_detail(
                            segment=state["segment"], groww_order_id=cid
                        )
                    )
                except Exception:
                    continue
                if isinstance(child, dict) and _status(child) and _status(child) not in TERMINAL:
                    try:
                        self._pf_api(
                            "cancel_order",
                            "POST /v1/order/cancel",
                            "fallback-exit",
                            groww_order_id=cid,
                            segment=state["segment"],
                        )
                    except Exception as exc:
                        error = str(exc)
            def settled() -> bool:
                self._pf_native_refresh(state, native)
                return bool(native.get("done"))

            if (settled() if error else wait_for_broker(settled)):
                self._pf_save(state)
                return True
        except Exception as exc:
            error = str(exc)
        self._pf_event_alert(
            state,
            "cancel-native:" + native["id"],
            f"⚠️ {state['symbol']}: could not confirm cancellation of OCO {native['id']}. "
            f"{error or 'Broker status: ' + str(native.get('status'))}. Check Groww.",
        )
        self._pf_save(state)
        return False

    @staticmethod
    def _pf_native_remaining(native: dict) -> int:
        if native.get("converted"):
            return 0
        return max(
            0,
            _i(native.get("qty")) - _i(native.get("filled")) - _i(native.get("external_closed")),
        )

    def _pf_total_remaining(self, state: dict) -> int:
        return sum(_remaining(p) for p in state.get("pairs") or []) + sum(
            self._pf_native_remaining(n) for n in state.get("pairs_native", state.get("native")) or []
        )

    def _pf_make_pair(self, qty: int, index: int, signal: float, sl: float, target_price: float = 0) -> dict:
        return {
            "id": uuid.uuid4().hex[:10],
            "qty": int(qty),
            "target_index": int(index or 1),
            "target_signal": float(signal),
            "target_price": float(target_price or (self._take_profit_order_price(signal) if signal > 0 else 0)),
            "sl_price": float(sl),
            "sl": None,
            "target": None,
            "history": [],
            "external_closed": 0,
            "recorded": 0,
            "monitor_target": False,
            "attempts": 0,
            "next_retry": 0,
            "target_attempts": 0,
            "target_next_retry": 0,
        }

    def _pf_refresh_all(self, state: dict, rec: dict | None = None) -> None:
        errors = []
        for pair in state.get("pairs") or []:
            for side in ("sl", "target"):
                order = pair.get(side)
                try:
                    was_open = not _terminal(order)
                    self._pf_refresh(state, order)
                    if was_open and str(order.get("status")) in REJECTED:
                        remark = order.get("remark") or order.get("status")
                        logger.warning(
                            "[PROTECTION] [%s] %s %s order=%s price=%s rejected later: %s",
                            self.account_id, state["symbol"], side, order.get("id"),
                            order.get("price"), remark,
                        )
                        self._alert_rms_reject(
                            symbol=state["symbol"],
                            order_kind="SL" if side == "sl" else "TARGET",
                            qty=_i(order.get("qty")),
                            remark=str(remark or ""),
                            order_id=str(order.get("id") or ""),
                            state=state,
                        )
                except Exception as exc:
                    errors.append(exc)
        for native in state.get("native") or []:
            try:
                self._pf_native_refresh(state, native)
            except Exception as exc:
                errors.append(exc)
            if native.get("cancelled") and not native.get("converted"):
                left = self._pf_native_remaining(native)
                native["converted"] = True
                if left > 0:
                    rec = rec or state.get("snapshot") or {}
                    sl = _f(rec.get("sl_true")) or _f(rec.get("stop_loss"))
                    state["pairs"].append(
                        self._pf_make_pair(
                            left,
                            _i(native.get("target_index"), 1),
                            _f(native.get("target_signal")),
                            float(self._round_price_to_tick(sl, mode="nearest")),
                            _f(native.get("target_broker")),
                        )
                    )
        self._pf_save(state)
        live_errors = [
            err for err in errors
            if not (is_dead_order_error(str(err)) or self._is_stale_oco_error(str(err)))
        ]
        if live_errors:
            raise live_errors[0]
        if errors:
            self._pf_recover_dead_ids(state, rec)

    def _pf_recover_dead_ids(self, state: dict, rec: dict | None = None) -> bool:
        """Drop stale order ids and rebuild protection from today's live book."""
        changed = False
        for pair in state.get("pairs") or []:
            for side in ("sl", "target"):
                order = pair.get(side)
                if not order:
                    continue
                if order.get("dead") or (
                    _terminal(order) and order.get("expired_unverified")
                ):
                    self._pf_archive(pair, side)
                    changed = True
        for native in state.get("native") or []:
            if native.get("dead") and not native.get("converted"):
                native["done"] = True
                native["cancelled"] = True
                changed = True
        try:
            self._pf_position(state)
            self._pf_list("regular", state["segment"])
            self._pf_list("smart", state["segment"])
        except Exception as exc:
            logger.warning(
                "[PROTECTION] [%s] Dead-id recovery could not reload today's book for %s: %s",
                self.account_id, state.get("symbol"), exc,
            )
        if changed:
            logger.warning(
                "[PROTECTION] [%s] Recovered dead protective order ids for %s from the live book.",
                self.account_id, state.get("symbol"),
            )
        return changed

    def _pf_open_sell_qty(self, state: dict) -> int:
        total = 0
        try:
            rows = self._pf_list("regular", state["segment"])
        except Exception:
            rows = []
        for order in rows:
            if not self._pf_matches(state, order):
                continue
            status = _status(order)
            if status in TERMINAL:
                continue
            total += max(0, _i(order.get("quantity")) - _i(order.get("filled_quantity")))
        try:
            smart = self._pf_list("smart", state["segment"], status="ACTIVE")
        except Exception:
            smart = []
        for order in smart:
            if broker_symbol(str(order.get("trading_symbol") or "")) != state["symbol"]:
                continue
            total += max(0, _i(order.get("quantity")))
        return total

    def _pf_cancel_all(self, state: dict, *, force: bool = False) -> bool:
        ok = True
        for pair in state.get("pairs") or []:
            for side in ("sl", "target"):
                if not self._pf_cancel(state, pair.get(side), force=force):
                    ok = False
        for native in state.get("native") or []:
            if not self._pf_cancel_native(state, native):
                ok = False
        self._pf_save(state)
        return ok

    # ------------------------------------------------------------------
    # Journal and trade book
    # ------------------------------------------------------------------
    def _pf_journal(self, state: dict, rec: dict, *, final: bool = False) -> None:
        for pair in state.get("pairs") or []:
            filled = _filled(pair)
            recorded = _i(pair.get("recorded"))
            delta = filled - recorded
            if delta <= 0:
                continue
            if not final and _remaining(pair) > 0:
                continue
            orders = [o for o in _orders(pair) if _i(o.get("filled")) > 0]
            total_value = 0.0
            total_qty = 0
            for o in orders:
                if _f(o.get("avg_price")) <= 0 and o.get("id"):
                    try:
                        detail = _unwrap(self.client.get_order_detail(
                            segment=state["segment"], groww_order_id=o["id"]))
                        o["avg_price"] = _f(detail.get("average_fill_price"))
                    except Exception:
                        pass
                side = o.get("side")
                if not side:
                    side = "sl" if str(o.get("type")).upper().startswith("SL") else "target"
                px = _f(o.get("avg_price")) or (
                    _f(pair.get("sl_price")) if side == "sl" else _f(pair.get("target_price"))
                )
                total_value += px * _i(o.get("filled"))
                total_qty += _i(o.get("filled"))
            price = total_value / total_qty if total_qty else 0.0
            last = orders[-1] if orders else {}
            last_side = last.get("side") or (
                "sl" if str(last.get("type") or "").upper().startswith("SL") else "target"
            )
            reason = "STOP_LOSS" if last_side == "sl" else "TARGET_HIT"
            seq = _i(state.get("journal_seq")) + 1
            state["journal_seq"] = seq
            self._record_leg_exit(
                symbol=state["symbol"],
                active_rec=rec,
                target_index=100 + seq,
                exit_price=price,
                qty=delta,
                close_reason=reason,
                exit_fill_source="regular_fallback_fill",
                data={
                    "exit_order_id": str(last.get("id") or ""),
                    "target_index": _i(pair.get("target_index")),
                    "protection_mode": "REGULAR",
                },
            )
            pair["recorded"] = filled
            self._pf_save(state)

        for native in state.get("native") or []:
            filled = _i(native.get("filled"))
            delta = filled - _i(native.get("recorded"))
            if delta <= 0 or (not final and not native.get("done")):
                continue
            seq = _i(state.get("journal_seq")) + 1
            state["journal_seq"] = seq
            price = _f(native.get("exit_price"))
            self._record_leg_exit(
                symbol=state["symbol"],
                active_rec=rec,
                target_index=100 + seq,
                exit_price=price,
                qty=delta,
                close_reason=str(native.get("reason") or "RECONCILE_OCO_FILL"),
                exit_pending=price <= 0,
                exit_fill_source="oco_leg_fill",
                data={"smart_order_id": native["id"]},
            )
            native["recorded"] = filled
            self._pf_save(state)

    def _pf_mark_closed(self, rec: dict) -> None:
        for oid in list(rec.get("entry_order_ids") or []) + [rec.get("entry_order_id")]:
            if oid:
                self._closed_entry_order_ids.add(str(oid))

    def _pf_external_fill(self, state: dict, qty: int) -> tuple[float, str]:
        """Find the broker sells, outside this trade's own orders, that closed qty."""
        try:
            known = set(state.get("entry_ids") or []) | set(state.get("exit_ids") or [])
            for pair in state.get("pairs") or []:
                known.update(str(o.get("id") or "") for o in _orders(pair))
            for n in state.get("native") or []:
                known.update(str(n.get(k) or "") for k in ("id", "target_order_id", "stop_order_id"))
            for other in self._pf_all().values():
                for pair in other.get("pairs") or []:
                    known.update(str(o.get("id") or "") for o in _orders(pair))
            rows = []
            for o in self._pf_list("regular", state["segment"]):
                oid = str(o.get("groww_order_id") or "")
                if not oid or oid in known or str(o.get("order_reference_id") or "")[:2] in ("FB", "FX"):
                    continue
                if str(o.get("transaction_type") or "").upper() != "SELL" or not self._pf_matches(state, o):
                    continue
                filled = _i(o.get("filled_quantity"))
                price = _f(o.get("average_fill_price"))
                stamp = str(o.get("exchange_time") or o.get("created_at") or o.get("trade_date") or "")
                if filled > 0 and price > 0 and stamp:
                    rows.append((stamp, oid, filled, price))
            rows.sort(reverse=True)
            left, value, first = qty, 0.0, ""
            for _stamp, oid, filled, price in rows:
                take = min(left, filled)
                value += take * price
                left -= take
                first = first or oid
                if left <= 0:
                    return value / qty, first
        except Exception as exc:
            logger.warning("[PROTECTION] Could not find external exit for %s: %s", state.get("symbol"), exc)
        return 0.0, ""

    def _pf_finish(self, state: dict, rec: dict, *, notify: bool = True) -> bool:
        if not self._pf_cancel_all(state):
            state["closing"] = True
            self._pf_save(state)
            return False
        self._pf_journal(state, rec, final=True)
        external = sum(_i(p.get("external_closed")) for p in state.get("pairs") or [])
        external += sum(_i(n.get("external_closed")) for n in state.get("native") or [])
        external -= _i(state.get("external_recorded"))
        if external > 0:
            price, oid = self._pf_external_fill(state, external)
            self._record_completed_trade(
                symbol=state["symbol"],
                active_rec=rec,
                close_reason="RECONCILE_BROKER_FILL" if price > 0 else "RECONCILE_FLAT",
                exit_price=price,
                exit_qty=external,
                close_order_id=oid,
                exit_pending=price <= 0,
                exit_fill_source="broker_history" if price > 0 else "",
            )
        self._pf_mark_closed(rec)
        current = self._load_active_trades().get(state["key"])
        if current is not None and (
            not state.get("identity") or _identity(current) == state.get("identity")
        ):
            self._delete_slice(state["key"])
        self._pf_delete(state["key"])
        if notify:
            self._pf_alert(
                state,
                f"✅ {state['symbol']}: position closed; linked protective orders are no longer active.",
            )
        return True

    def _pf_cleanup_orphan(self, state: dict) -> bool:
        try:
            if state.get("initialized"):
                self._pf_refresh_all(state, state.get("snapshot") or {})
            if not self._pf_cancel_all(state):
                return False
            # The existing reconciliation path may already have journaled this trade.
            self._pf_delete(state["key"])
            return True
        except Exception as exc:
            self._pf_event_alert(
                state,
                "orphan",
                f"⚠️ {state['symbol']}: could not clean up protective orders for a closed trade: {exc}.",
            )
            return False

    def _pf_write_book(self, state: dict, rec: dict) -> dict:
        current = self._load_active_trades().get(state["key"])
        if current is None:
            return rec
        out = dict(current)
        remaining = self._pf_total_remaining(state)
        out["remaining_qty"] = remaining
        out["protection_mode"] = "REGULAR"
        state["snapshot"] = copy.deepcopy(out)
        if out != current:
            self._upsert_slice(state["key"], out)
        return out

    # ------------------------------------------------------------------
    # Synchronization
    # ------------------------------------------------------------------
    def _pf_is_protected(self, state: dict) -> bool:
        if not state.get("initialized"):
            return False
        if state.get("conflict"):
            return False
        for pair in state.get("pairs") or []:
            remaining = _remaining(pair)
            if remaining <= 0:
                continue
            sl = pair.get("sl")
            if pair.get("software_target_exit") and _live(pair.get("target")):
                continue
            if not _live(sl):
                return False
            if str(sl.get("status")).upper() in ("UNKNOWN", "SUBMITTING"):
                return False
            open_qty = _i(sl.get("qty")) - _i(sl.get("base_filled")) - _i(sl.get("filled"))
            if open_qty < remaining:
                return False
        return True

    def _pf_report_status(self, state: dict) -> None:
        protected = self._pf_is_protected(state)
        now = time.time()
        if not protected:
            last = _f(state.get("unprotected_alert_at"))
            if not state.get("unprotected") or now - last >= REMINDER_SECONDS:
                reason = str(state.get("last_error") or "")
                prefix = "⚠️ Position is not protected" if not state.get("unprotected") else "⚠️ Reminder: Position is not protected"
                self._pf_alert(
                    state,
                    f"{prefix}: {state['symbol']}. "
                    + (
                        "OCO and regular stop-loss orders failed."
                        if state.get("oco_failed")
                        else "Protective stop-loss order is unavailable."
                    )
                    + (f" Reason: {reason}." if reason else "")
                    + " Position remains open.",
                )
                state["unprotected_alert_at"] = now
            state["unprotected"] = True
        else:
            if state.get("unprotected"):
                self._pf_alert(state, f"✅ Protection restored: {state['symbol']}.")
            elif not state.get("announced"):
                self._pf_alert(state, self._pf_summary(state))
            state["unprotected"] = False
            state["unprotected_alert_at"] = 0
            state["last_error"] = ""
            state["announced"] = True
        self._pf_save(state)

    def _pf_summary(self, state: dict | None) -> str:
        if not state:
            return ""
        if not self._pf_is_protected(state):
            return f"⚠️ Position is not protected: {state['symbol']}. Position remains open."
        lines = [f"🛡️ {state['symbol']}: protected with linked regular orders."]
        for n in state.get("native") or []:
            if self._pf_native_remaining(n) > 0:
                lines.append(f"Existing OCO {n['id']}: qty={self._pf_native_remaining(n)}")
        for p in state.get("pairs") or []:
            if _remaining(p) <= 0:
                continue
            sl = p.get("sl") or {}
            target = p.get("target") or {}
            target_text = (
                f"Target {p['target_price']} (order {target.get('id')})"
                if _live(target)
                else f"Target {p['target_price']} (monitored by bot)"
            )
            lines.append(
                f"Qty {_remaining(p)} | SL {p['sl_price']} (order {sl.get('id')}) | {target_text}"
            )
        return "\n".join(lines)

    def _pf_resting_targets_allowed(self, pair: dict) -> bool:
        from src.core.config import Config

        if not getattr(Config, "FALLBACK_RESTING_TARGETS", True):
            return False
        if _i(pair.get("target_attempts")) >= MAX_TARGET_ATTEMPTS:
            return False
        return self.__dict__.get("_pf_monitor_targets_on") != self._today_ist_iso()

    def _pf_target_failed(self, state: dict, pair: dict, order: dict | None) -> None:
        order = order or {}
        status = str(order.get("status") or "")
        reason = str(order.get("remark") or pair.get("target_error") or status or "")
        pair["monitor_target"] = True
        pair["target_attempts"] = _i(pair.get("target_attempts")) + 1
        pair["target_next_retry"] = time.time() + _backoff(pair["target_attempts"] + 2)
        if order and _terminal(order):
            order["retry_scheduled"] = True
        scope = ""
        if status in REJECTED and _MARGIN_REMARK.search(reason):
            # Groww margins a second sell on the same quantity as a fresh short.
            # Retry the covering target as a position-reducing market exit once price is there.
            pair["target_as_exit"] = True
            self._pf_monitor_targets_on = self._today_ist_iso()
            scope = " The bot will exit this quantity as a covering sell when the target prints."
            event = "target-margin:" + str(order.get("id") or pair["id"])
            self._alert_rms_reject(
                symbol=state["symbol"],
                order_kind="TARGET",
                qty=_i(pair.get("qty")),
                remark=reason,
                order_id=str(order.get("id") or ""),
                state=state,
            )
        else:
            event = "target:" + pair["id"]
        events = state.setdefault("events", {})
        if event in events:
            return
        events[event] = time.time()
        self._pf_alert(
            state,
            f"⚠️ {state['symbol']}: target order failed" + (f" ({reason})" if reason else "")
            + f". Stop loss remains active; the bot is monitoring target {pair.get('target_price')}.{scope}",
        )

    def _pf_target_recovered(self, pair: dict, target: dict) -> bool:
        # A resting target the bot cancelled itself should simply be replaced.
        if target.get("intentional_cancel"):
            pair["target_next_retry"] = 0
            return True
        return False

    def _pf_channel_touch(self, state: dict, touch: int) -> None:
        with protection_lock(self):
            current = self._pf_get(state["key"])
            if current and touch > _i(current.get("channel_touch")):
                current["channel_touch"] = int(touch)
                self._pf_save(current)
            self._pf_sync(state)

    def _pf_sync(self, state: dict, *, force: bool = False) -> None:
        with protection_lock(self):
            key = state["key"]
            stored = self._pf_get(key)
            if stored is None:
                return
            state = stored
            trades = self._load_active_trades()
            raw = trades.get(key)
            if raw is None or (
                state.get("identity")
                and _identity(raw) not in ("", state.get("identity"))
            ):
                self._pf_cleanup_orphan(state)
                return
            rec = self._normalize_active_trade_record(raw)
            state["snapshot"] = copy.deepcopy(rec)
            now = time.time()

            if state.get("exit_order"):
                if self._pf_check_manual_exit(state, rec):
                    return
            if state.get("exit_requested"):
                result = self._pf_exit(state, resume=True)
                current = self._pf_get(key)
                if current is None or not current.get("exit_requested"):
                    self._pf_alert(state, result)
                return

            try:
                if not force and now < _f(state.get("next_retry")):
                    if not state.get("initialized") or state.get("last_error"):
                        if not state.get("initialized"):
                            self._pf_report_status(state)
                        return
                if not state.get("initialized"):
                    _, broker_qty = self._pf_position(state)
                    if broker_qty <= 0:
                        # Initial position visibility can lag immediately after a fill.
                        if now - _f(state.get("created_at")) >= 30:
                            flat_since = _f(state.get("flat_since"))
                            if not flat_since:
                                state["flat_since"] = now
                            elif now - flat_since >= 10:
                                self._pf_finish(state, rec)
                                return
                        raise RuntimeError("Broker position is not visible")
                    state["flat_since"] = 0
                    self._pf_initialize(state, rec)
                    rec = self._normalize_active_trade_record(
                        self._load_active_trades().get(key) or rec
                    )
                else:
                    self._pf_refresh_all(state, rec)

                # Handle additional entry fills recorded on the same trade.
                self._pf_include_added_quantity(state, rec)

                pos, broker_qty = self._pf_position(state)
                expected = self._pf_total_remaining(state)
                other_slices = [
                    k for k, r in self._load_active_trades().items()
                    if k != key
                    and broker_symbol(k) == state["symbol"]
                    and self._record_product(self._normalize_active_trade_record(r)) == state["product"]
                ]
                available = max(0, broker_qty)
                if other_slices and broker_qty > 0:
                    available = expected

                if available < expected:
                    # Refresh once more in case a protective order filled between reads.
                    self._pf_refresh_all(state, rec)
                    pos, broker_qty = self._pf_position(state)
                    expected = self._pf_total_remaining(state)
                    available = max(0, broker_qty)
                    if other_slices and broker_qty > 0:
                        available = expected

                if available < expected:
                    mismatch = state.get("mismatch") or {}
                    if _i(mismatch.get("available"), -1) != available:
                        state["mismatch"] = {"available": available, "since": now}
                    elif now - _f(mismatch.get("since")) >= 5:
                        excess = expected - available
                        for pair in reversed(state.get("pairs") or []):
                            take = min(excess, _remaining(pair))
                            pair["external_closed"] = _i(pair.get("external_closed")) + take
                            excess -= take
                            if excess <= 0:
                                break
                        if excess > 0:
                            for native in reversed(state.get("native") or []):
                                take = min(excess, self._pf_native_remaining(native))
                                native["external_closed"] = _i(native.get("external_closed")) + take
                                excess -= take
                                if excess <= 0:
                                    break
                        state["mismatch"] = {}
                    self._pf_save(state)
                else:
                    state["mismatch"] = {}

                # Cancel linked opposite orders before placing or resizing anything.
                blocked_pairs = set()
                for pair in state.get("pairs") or []:
                    remaining = _remaining(pair)
                    if remaining <= 0:
                        for side in ("sl", "target"):
                            if not self._pf_cancel(state, pair.get(side)):
                                blocked_pairs.add(pair["id"])
                    else:
                        for side in ("sl", "target"):
                            order = pair.get(side)
                            if order and not order.get("id") and not _terminal(order):
                                blocked_pairs.add(pair["id"])

                for native in state.get("native") or []:
                    if not native.get("done") and self._pf_native_remaining(native) <= 0:
                        self._pf_cancel_native(state, native)

                if self._pf_total_remaining(state) <= 0:
                    self._pf_finish(state, rec)
                    return

                rec = self._pf_write_book(state, rec)
                self._pf_journal(state, rec)
                self._pf_auto_trail(state, rec, pos)

                ltp_cache: list[float] = []

                def ltp() -> float:
                    if not ltp_cache:
                        ltp_cache.append(
                            float(self._fetch_ltp(state["exchange"], state["symbol"], state["segment"]) or 0)
                        )
                    return ltp_cache[0]

                # Do not create new protection while an unexplained broker reduction
                # is awaiting confirmation.
                mismatch_pending = bool(state.get("mismatch"))

                # Place every missing stop loss before placing target orders.
                for pair in state.get("pairs") or []:
                    remaining = _remaining(pair)
                    if remaining <= 0:
                        continue
                    sl = pair.get("sl")
                    target = pair.get("target")

                    if pair.get("software_cancel_pending"):
                        self._pf_resume_software_target(state, pair, mismatch_pending)
                        continue

                    if pair.get("software_target_exit"):
                        if _live(target) or (target and not _terminal(target)):
                            continue
                        pair["software_target_exit"] = False

                    if _live(sl):
                        self._pf_modify(state, pair, "sl")
                        continue
                    if sl and not _terminal(sl):
                        continue
                    if mismatch_pending or state.get("conflict"):
                        continue

                    if sl and _terminal(sl):
                        if not sl.get("retry_scheduled"):
                            sl["retry_scheduled"] = True
                            if str(sl.get("status")) in ("REJECTED", "FAILED", "REJECT"):
                                state["last_error"] = str(
                                    sl.get("remark") or state.get("last_error") or sl.get("status")
                                )
                                pair["attempts"] = _i(pair.get("attempts")) + 1
                                pair["next_retry"] = now + _backoff(pair["attempts"])
                            elif str(sl.get("status")) in ("CANCELLED", "CANCELED") and not sl.get("intentional_cancel"):
                                state["last_error"] = "Stop-loss order was cancelled outside the bot"
                                pair["attempts"] = _i(pair.get("attempts")) + 1
                                pair["next_retry"] = now + _backoff(pair["attempts"])
                        self._pf_save(state)

                    if not force and now < _f(pair.get("next_retry")):
                        continue

                    stop = _f(pair.get("sl_price"))
                    current_price = ltp()
                    if stop <= 0:
                        state["last_error"] = "Invalid stop-loss price"
                    elif current_price <= 0:
                        state["last_error"] = "Current market price is unavailable"
                    elif current_price <= stop:
                        state["last_error"] = (
                            f"Current price {current_price:.2f} is at or below stop loss {stop:.2f}"
                        )
                    else:
                        placed = self._pf_place(state, pair, "sl")
                        if _live(placed):
                            pair["attempts"] = 0
                            pair["next_retry"] = 0
                            continue
                        if placed and _remaining(pair) <= 0:
                            continue

                    pair["attempts"] = _i(pair.get("attempts")) + 1
                    pair["next_retry"] = now + _backoff(pair["attempts"])
                    if pair.get("sl") and _terminal(pair.get("sl")):
                        pair["sl"]["retry_scheduled"] = True
                    self._pf_save(state)

                for pair in state.get("pairs") or []:
                    remaining = _remaining(pair)
                    if remaining <= 0:
                        for side in ("sl", "target"):
                            self._pf_cancel(state, pair.get(side))
                        continue
                    sl = pair.get("sl")
                    target = pair.get("target")

                    if pair.get("software_target_exit"):
                        continue

                    if _live(target):
                        self._pf_modify(state, pair, "target")
                        pair["monitor_target"] = False
                        # An initial NEW is not acceptance; reset only once it has rested.
                        if _i(pair.get("target_attempts")) and now - _f(target.get("created_at")) >= 60:
                            pair["target_attempts"] = 0
                        continue
                    if target and not _terminal(target):
                        continue

                    if mismatch_pending or state.get("conflict"):
                        continue
                    if not _live(sl) and not (target and str(target.get("status")) in REJECTED):
                        continue

                    if target and _terminal(target) and not target.get("retry_scheduled"):
                        target["retry_scheduled"] = True
                        if str(target.get("status")) != "EXPIRED":
                            if not self._pf_target_recovered(pair, target):
                                self._pf_target_failed(state, pair, target)

                    if not _live(sl):
                        continue

                    target_price = _f(pair.get("target_price"))
                    if target_price <= 0:
                        continue

                    resting = self._pf_resting_targets_allowed(pair)
                    if not resting:
                        pair["monitor_target"] = True
                    if pair.get("monitor_target") or pair.get("target_as_exit"):
                        current_price = ltp()
                        if current_price > 0 and current_price >= target_price:
                            if force or now >= _f(pair.get("software_next_retry")):
                                self._pf_software_target(state, pair)
                            continue
                        if pair.get("target_as_exit"):
                            continue

                    if not resting:
                        continue
                    if not force and now < _f(pair.get("target_next_retry")):
                        continue

                    # The stop may have filled while earlier orders were being placed.
                    self._pf_refresh(state, sl)
                    if _remaining(pair) <= 0:
                        self._pf_cancel(state, pair.get("target"))
                        continue
                    if not _live(sl):
                        continue

                    placed = self._pf_place(state, pair, "target")
                    if placed and (_live(placed) or str(placed.get("status")) in FILLED):
                        pair["monitor_target"] = False
                        pair["target_next_retry"] = 0
                        pair.pop("target_error", None)
                    else:
                        self._pf_target_failed(state, pair, placed)

                    if _remaining(pair) <= 0:
                        for side in ("sl", "target"):
                            self._pf_cancel(state, pair.get(side))

                self._pf_save(state)
                if self._pf_total_remaining(state) <= 0:
                    self._pf_finish(state, rec)
                    return
                rec = self._pf_write_book(state, rec)
                self._pf_journal(state, rec)
                if mismatch_pending:
                    # Wait to learn whether the position was closed before alerting.
                    logger.info(
                        "[PROTECTION] [%s] %s: broker qty %s below expected; confirming.",
                        self.account_id, state["symbol"], (state.get("mismatch") or {}).get("available"),
                    )
                    return
                state["attempts"] = 0
                state["next_retry"] = 0
                self._pf_report_status(state)
            except Exception as exc:
                err = self._pf_redact(str(exc))
                if is_dead_order_error(err) or self._is_stale_oco_error(err):
                    recovered = self._pf_recover_dead_ids(state, rec)
                    if recovered:
                        state["last_error"] = ""
                        state["attempts"] = 0
                        state["next_retry"] = 0
                        self._pf_save(state)
                        self._pf_sync(state, force=True)
                        return
                previous = str(state.get("last_error") or "")
                state["last_error"] = err
                state["attempts"] = _i(state.get("attempts")) + 1
                state["next_retry"] = time.time() + _backoff(state["attempts"])
                if previous != err or _i(state.get("attempts")) <= 1:
                    logger.warning(
                        "[PROTECTION] [%s] Sync failed for %s: %s",
                        self.account_id, state["symbol"], state["last_error"],
                    )
                if _i(state.get("attempts")) >= SYNC_ERROR_ALERT_AFTER:
                    self._pf_event_alert(
                        state,
                        "sync-error:" + err[:80],
                        f"⚠️ {state['symbol']}: repeated protective-order API errors: {state['last_error']}.",
                    )
                if not self._pf_is_protected(state):
                    self._pf_report_status(state)
                else:
                    self._pf_event_alert(
                        state,
                        "sync-error",
                        f"⚠️ {state['symbol']}: could not verify protective orders: {state['last_error']}.",
                    )
                self._pf_save(state)

    def _pf_resume_software_target(self, state: dict, pair: dict, mismatch_pending: bool) -> None:
        started = _f(pair.get("software_cancel_pending"))
        sl = pair.get("sl")
        if _terminal(sl):
            if mismatch_pending:
                return
            pair.pop("software_cancel_pending", None)
            self._pf_execute_software_target(state, pair)
            return
        if time.time() - started < EXIT_INTENT_SECONDS:
            return
        pair.pop("software_cancel_pending", None)
        pair["software_target_exit"] = False
        pair["software_next_retry"] = time.time() + 15
        self._pf_alert(
            state,
            f"⚠️ {state['symbol']}: target exit abandoned because cancellation of stop "
            f"{sl.get('id')} was not confirmed. Check Groww.",
        )
        self._pf_save(state)

    def _pf_software_target(self, state: dict, pair: dict) -> None:
        """Execute a monitored target after confirming cancellation of its stop."""
        pair["software_target_exit"] = True
        sl = pair.get("sl")
        if sl:
            sl["intentional_cancel"] = True
        self._pf_save(state)
        if not self._pf_cancel(state, sl):
            if _cancel_in_flight(sl):
                # Groww accepted the cancel; finish the exit once it confirms.
                sl["intentional_cancel"] = True
                pair["software_cancel_pending"] = time.time()
            else:
                pair["software_target_exit"] = False
                pair["software_next_retry"] = time.time() + 5
                if sl:
                    sl["intentional_cancel"] = False
            self._pf_save(state)
            return
        if _remaining(pair) <= 0:
            pair["software_target_exit"] = False
            self._pf_save(state)
            return
        self._pf_execute_software_target(state, pair)

    def _pf_execute_software_target(self, state: dict, pair: dict) -> None:
        placed = self._pf_place(state, pair, "target", market=True)
        if not placed or (_terminal(placed) and _remaining(pair) > 0):
            pair["software_target_exit"] = False
            pair["software_next_retry"] = time.time() + 15
            pair["next_retry"] = 0
            if pair.get("sl") and _terminal(pair.get("sl")):
                pair["sl"]["retry_scheduled"] = True
            current_price = float(
                self._fetch_ltp(state["exchange"], state["symbol"], state["segment"]) or 0
            )
            if current_price > _f(pair.get("sl_price")) > 0:
                self._pf_place(state, pair, "sl")
        self._pf_save(state)

    def _pf_include_added_quantity(self, state: dict, rec: dict) -> None:
        added = state.pop("added_legs", None)
        if not added:
            return
        for leg in added:
            qty = _i(leg.get("qty"))
            if qty > 0:
                state["pairs"].append(
                    self._pf_make_pair(
                        qty,
                        _i(leg.get("target_index"), 1),
                        _f(leg.get("target_signal")),
                        _f(leg.get("sl")),
                    )
                )
        self._pf_save(state)

    def _pf_auto_trail(self, state: dict, rec: dict, pos: dict) -> None:
        from src.core.config import Config

        if not getattr(Config, "MULTI_TARGET_ENABLED", False):
            return
        targets = self._record_signal_targets(rec)
        if len(targets) < 2:
            return
        hit = 0
        for pair in state.get("pairs") or []:
            if _remaining(pair) == 0:
                target_filled = sum(
                    _i(o.get("filled"))
                    for o in _orders(pair)
                    if o.get("side") == "target" or o.get("type") == "LIMIT"
                )
                if target_filled > 0:
                    hit = max(hit, _i(pair.get("target_index")))
        for native in state.get("native") or []:
            if native.get("done") and _i(native.get("filled")) > 0 and native.get("reason") == "TARGET_HIT":
                hit = max(hit, _i(native.get("target_index")))

        stage = ""
        if hit >= 2:
            stage = "T2_HIT"
        elif hit == 1:
            stage = "T1_HIT"

        active_pairs = [p for p in state.get("pairs") or [] if _remaining(p) > 0]
        lot = _i(rec.get("lot_size"))
        forced = _i(state.get("channel_touch"))
        rank = {"T1_HIT": 1, "T1_TOUCHED": 1, "T2_HIT": 2, "T2_TOUCHED": 2}
        if (
            (not stage or forced) and rank.get(stage, 0) < 2
            and getattr(Config, "SINGLE_LOT_TRAIL_ENABLED", False)
            and len(active_pairs) == 1
            and not state.get("native")
            and _i(active_pairs[0].get("target_index")) >= 2
            and (lot <= 0 or _remaining(active_pairs[0]) <= lot)
        ):
            price = float(self._fetch_ltp(state["exchange"], state["symbol"], state["segment"]) or 0)
            touch = forced
            if price >= targets[0]:
                touch = max(touch, 1)
            if len(targets) >= 3 and price >= targets[1]:
                touch = max(touch, 2)
            touched = ""
            if touch >= 2 and len(targets) >= 3:
                touched = "T2_TOUCHED"
            elif touch >= 1:
                touched = "T1_TOUCHED"
            if rank.get(touched, 0) > rank.get(stage, 0):
                stage = touched
        if not stage or rank.get(stage, 0) <= rank.get(str(state.get("trail_stage") or ""), 0):
            return
        desired = float(self._derive_progression_sl_true(rec, stage))
        desired = float(self._round_price_to_tick(desired, mode="nearest"))
        if desired <= 0:
            return
        if stage.endswith("TOUCHED") and forced:
            price = float(self._fetch_ltp(state["exchange"], state["symbol"], state["segment"]) or 0)
            if price <= 0:
                return
            if desired >= price:
                # The channel's report is stale relative to the market; keep the existing stop.
                state["channel_touch"] = 0
                self._pf_save(state)
                logger.info("[PROTECTION] %s: skipped %s lock at %s with price %s", state["symbol"], stage, desired, price)
                return
        moved = False
        for pair in active_pairs:
            if desired > _f(pair.get("sl_price")) + 1e-6:
                pair["sl_price"] = desired
                moved = True
        previous = _f(rec.get("sl_true")) or _f(rec.get("stop_loss"))
        for native in state.get("native") or []:
            if not native.get("done") and self._pf_native_remaining(native) > 0 and desired > previous + 1e-6:
                try:
                    self._modify_oco_sl(state["key"], native["id"], desired)
                    moved = True
                except Exception as exc:
                    self._pf_event_alert(
                        state, "native-trail",
                        f"⚠️ {state['symbol']}: could not trail OCO {native['id']}: {exc}.",
                    )
        state["trail_stage"] = stage
        self._pf_save(state)
        current = self._load_active_trades().get(state["key"])
        if current is not None:
            current = dict(current)
            if moved and desired > previous:
                current["sl_true"] = desired
                current["stop_loss"] = desired
            current["sl_progress_stage"] = stage
            self._upsert_slice(state["key"], current)
        if moved:
            self._pf_alert(state, f"🔐 {state['symbol']}: {stage}; stop loss moved to {desired}.")
        else:
            logger.info("[PROTECTION] %s: %s; existing stop loss is already at or above %s", state["symbol"], stage, desired)

    def monitor_protection_fallbacks(self) -> None:
        if self.client is None:
            return
        with protection_lock(self):
            for key, state in self._pf_all().items():
                with self._pf_channel(key):
                    try:
                        self._pf_sync(state)
                    except Exception as exc:
                        logger.warning(
                            "[PROTECTION] [%s] Monitor failed for %s: %s",
                            self.account_id, key, exc,
                        )

    # ------------------------------------------------------------------
    # User management
    # ------------------------------------------------------------------
    def _pf_manage(self, state: dict, trade_data: dict) -> str:
        with protection_lock(self):
            state = self._pf_get(state["key"]) or state
            action = str(trade_data.get("action") or "").upper()
            symbol = state["symbol"]
            if not self.client:
                return f"⚠️ NO GROWW CLIENT: Cannot {action} for {symbol}."
            if action == "EXIT_ALL":
                return self._pf_exit(state)

            rec = self._normalize_active_trade_record(
                self._load_active_trades().get(state["key"]) or {}
            )
            if action in ("TRAIL_SL", "RESTORE_SL"):
                if action == "RESTORE_SL":
                    raw = _f(rec.get("sl_true")) or _f(rec.get("stop_loss"))
                else:
                    raw = _f(trade_data.get("stop_loss"))
                sl = float(self._round_price_to_tick(raw, mode="nearest"))
                if sl <= 0:
                    return f"⚠️ {action} skipped for {symbol}: stop loss must be > 0."
                price = float(self._fetch_ltp(state["exchange"], symbol, state["segment"]) or 0)
                if price > 0 and sl >= price:
                    return (
                        f"⚠️ {action} skipped for {symbol}: requested stop {sl} is at or above "
                        f"current price {price}. Existing protection was kept."
                    )
                failures = []
                for pair in state.get("pairs") or []:
                    if _remaining(pair) <= 0:
                        continue
                    previous = pair["sl_price"]
                    pair["sl_price"] = sl
                    if _live(pair.get("sl")):
                        pair["sl"]["modify_next"] = 0
                        if not self._pf_modify(state, pair, "sl"):
                            pair["sl_price"] = previous
                            failures.append(str(pair["sl"].get("id")))
                    else:
                        pair["next_retry"] = 0
                for native in state.get("native") or []:
                    if not native.get("done") and self._pf_native_remaining(native) > 0:
                        try:
                            self._modify_oco_sl(state["key"], native["id"], sl)
                        except Exception as exc:
                            failures.append(f"{native['id']}: {exc}")
                self._pf_save(state)
                if not failures:
                    self._update_active_trade_levels(state["key"], stop_loss=sl, sl_true=raw)
                self._pf_sync(state)
                if failures:
                    return f"⚠️ {action} failed for {symbol}: {', '.join(failures)}."
                return f"📈 {action} SUCCESS: {symbol} stop loss {sl}."

            if action == "UPDATE_TGT":
                targets = self._signal_targets(trade_data)
                if not targets:
                    return f"⚠️ UPDATE_TGT skipped for {symbol}: invalid target."
                selected = _i(trade_data.get("target_leg_index"))
                if trade_data.get("clear_stop_loss") or trade_data.get("clear_sl"):
                    return (
                        f"⚠️ UPDATE_TGT skipped for {symbol}: linked regular protection "
                        "requires a stop loss."
                    )
                failures = []

                def chosen(index: int) -> float:
                    return float(targets[min(max(index, 1), len(targets)) - 1])

                for pair in state.get("pairs") or []:
                    index = _i(pair.get("target_index"), 1)
                    if _remaining(pair) <= 0 or (selected > 0 and selected != index):
                        continue
                    previous = (pair["target_signal"], pair["target_price"])
                    signal = chosen(index)
                    pair["target_signal"] = signal
                    pair["target_price"] = float(self._take_profit_order_price(signal))
                    if _live(pair.get("target")):
                        pair["target"]["modify_next"] = 0
                        if not self._pf_modify(state, pair, "target"):
                            pair["target_signal"], pair["target_price"] = previous
                            failures.append(str(pair["target"].get("id")))
                for native in state.get("native") or []:
                    index = _i(native.get("target_index"), 1)
                    if native.get("done") or (selected > 0 and selected != index):
                        continue
                    signal = chosen(index)
                    try:
                        price = self._modify_oco_target(
                            native["id"],
                            float(self._take_profit_order_price(signal)),
                            symbol=state["key"],
                        )
                        native["target_signal"] = signal
                        native["target_broker"] = float(price)
                    except Exception as exc:
                        failures.append(f"{native['id']}: {exc}")
                self._pf_save(state)
                if not failures and selected <= 0:
                    current = self._load_active_trades().get(state["key"])
                    if current is not None:
                        current = dict(current)
                        ladder = self._record_signal_targets(current)
                        if len(targets) == 1 and len(ladder) > 1:
                            # Keep earlier milestones so trailing still works after "HOLD FOR X".
                            open_idx = [
                                _i(x.get("target_index"), 1) for x in state.get("pairs") or [] if _remaining(x) > 0
                            ] + [
                                _i(n.get("target_index"), 1) for n in state.get("native") or []
                                if self._pf_native_remaining(n) > 0
                            ]
                            first = min(open_idx) if open_idx else len(ladder)
                            if first > 1:
                                current["signal_targets"] = (
                                    [t for t in ladder[:first - 1] if t < targets[0]] + [float(targets[0])]
                                )
                            else:
                                current["target"] = float(targets[0])
                                current["signal_targets"] = list(targets)
                        else:
                            current["target"] = float(targets[0])
                            current["signal_targets"] = list(targets)
                        self._upsert_slice(state["key"], current)
                if failures:
                    return f"⚠️ UPDATE_TGT failed for {symbol}: {', '.join(failures)}."
                return f"🎯 UPDATE_TGT SUCCESS: {symbol} target {targets[0]}."
            return f"⚠️ Unsupported action {action} for {symbol}."

    def _pf_exit(self, state: dict, resume: bool = False) -> str:
        key = state["key"]
        symbol = state["symbol"]
        rec = self._normalize_active_trade_record(self._load_active_trades().get(key) or {})
        if not rec:
            return f"ℹ️ {symbol}: no open trade to exit."

        if state.get("exit_order"):
            self._pf_check_manual_exit(state, rec)
            state = self._pf_get(key)
            if state is None:
                return f"🚨 EXIT SUCCESS: {symbol} is closed."
            if state.get("exit_order"):
                return f"⏳ EXIT_ALL for {symbol}: exit order is still pending."

        try:
            if not state.get("initialized"):
                _, broker_qty = self._pf_position(state)
                if broker_qty > 0:
                    self._pf_initialize(state, rec)
            self._pf_refresh_all(state, rec)
        except Exception as exc:
            try:
                _, broker_qty = self._pf_position(state)
            except Exception:
                broker_qty = 0
            if broker_qty > 0:
                logger.warning(
                    "[PROTECTION] [%s] EXIT_ALL for %s continuing after protective-order lookup failed: %s",
                    self.account_id, symbol, exc,
                )
                self._pf_recover_dead_ids(state, rec)
                self._pf_cancel_all(state, force=True)
            else:
                if resume and time.time() - _f(state.get("exit_requested")) < EXIT_INTENT_SECONDS:
                    return ""
                if resume:
                    self._pf_restore_after_exit(state)
                return f"⚠️ EXIT_ALL stopped for {symbol}: could not verify protective orders ({exc})."

        if not self._pf_cancel_all(state, force=not resume):
            started = _f(state.get("exit_requested")) or time.time()
            waiting = [
                o for pair in state.get("pairs") or [] for o in _orders(pair, history=False)
                if not _terminal(o)
            ]
            native_live = any(not n.get("done") for n in state.get("native") or [])
            if (waiting and not native_live and all(_cancel_in_flight(o) for o in waiting)
                    and time.time() - started < EXIT_INTENT_SECONDS):
                state["exit_requested"] = started
                self._pf_save(state)
                return (
                    f"⏳ EXIT_ALL for {symbol}: waiting for cancellation of protective orders. "
                    "The exit will be sent once it is confirmed."
                )
            self._pf_restore_after_exit(state)
            return (
                f"⚠️ EXIT_ALL stopped for {symbol}: cancellation of protective orders "
                "was not confirmed. No exit sell order was sent."
            )

        state.pop("exit_requested", None)
        try:
            pos, broker_qty = self._pf_position(state)
        except Exception as exc:
            self._pf_restore_after_exit(state)
            return f"⚠️ EXIT_ALL stopped for {symbol}: could not read broker position ({exc})."

        self._pf_journal(state, rec, final=True)
        if state.get("initialized"):
            remaining = self._pf_total_remaining(state)
        else:
            remaining = self._owned_remaining_qty(rec)
        qty = min(remaining, max(0, broker_qty))

        if qty <= 0:
            if state.get("initialized"):
                left = remaining
                for pair in state.get("pairs") or []:
                    take = min(left, _remaining(pair))
                    pair["external_closed"] = _i(pair.get("external_closed")) + take
                    left -= take
                for native in state.get("native") or []:
                    take = min(left, self._pf_native_remaining(native))
                    native["external_closed"] = _i(native.get("external_closed")) + take
                    left -= take
            self._pf_finish(state, rec, notify=False)
            self.cancel_pending_entries_for_symbol(
                symbol, reason="EXIT_ALL", channel_id=_i(rec.get("signal_channel_id"))
            )
            return f"🚨 EXIT SUCCESS: {symbol} already closed for this trade."

        ref = "FX" + uuid.uuid4().hex[:18]
        order = {
            "id": "",
            "ref": ref,
            "side": "exit",
            "type": "MARKET",
            "qty": qty,
            "filled": 0,
            "base_filled": 0,
            "avg_price": 0.0,
            "status": "SUBMITTING",
            "day": self._today_ist_iso(),
            "created_at": time.time(),
        }
        state["exit_order"] = order
        self._pf_save(state)
        error = ""
        initial_exit_response = None
        try:
            response = _unwrap(
                self._pf_api(
                    "place_order",
                    "POST /v1/order/create",
                    "user-exit",
                    validity="DAY",
                    exchange=str(pos.get("exchange") or state["exchange"]),
                    order_type="MARKET",
                    product=state["product"],
                    quantity=int(qty),
                    segment=state["segment"],
                    trading_symbol=symbol,
                    transaction_type="SELL",
                    order_reference_id=ref,
                    price=0.0,
                )
            )
            if isinstance(response, dict) and response.get("groww_order_id"):
                order["id"] = str(response["groww_order_id"])
                order["status"] = "NEW"
                initial_exit_response = response
            else:
                order["status"] = "UNKNOWN"
        except Exception as exc:
            error = str(exc)
            order["status"] = "UNKNOWN"
        self._pf_save(state)
        try:
            self._pf_refresh(state, order)
        except Exception as exc:
            logger.warning("[PROTECTION] Exit status check failed for %s: %s", symbol, exc)
            if initial_exit_response and _status(initial_exit_response) in FILLED:
                self._pf_apply_order(order, initial_exit_response)
        self._pf_save(state)
        self._pf_check_manual_exit(state, rec)

        current = self._pf_get(key)
        if current is None:
            return f"🚨 EXIT SUCCESS: Closed {symbol} owned position and cleared active trade."
        if current.get("exit_order"):
            return (
                f"⏳ EXIT_ALL submitted for {symbol}: order "
                f"{order.get('id') or ref}; waiting for broker confirmation."
            )
        return (
            f"⚠️ EXIT_ALL for {symbol} did not fully close the position."
            + (f" {error}." if error else "")
            + "\n"
            + self._pf_summary(current)
        )

    def _pf_restore_after_exit(self, state: dict) -> None:
        state.pop("exit_requested", None)
        for pair in state.get("pairs") or []:
            pair["next_retry"] = 0
            pair["target_next_retry"] = 0
            if pair.pop("software_cancel_pending", None):
                pair["software_target_exit"] = False
            for side in ("sl", "target"):
                order = pair.get(side)
                if order and _terminal(order):
                    order["retry_scheduled"] = True
        self._pf_save(state)
        self._pf_sync(state, force=True)

    def _pf_check_manual_exit(self, state: dict, rec: dict) -> bool:
        """Return True when the monitor should stop processing this trade for now."""
        order = state.get("exit_order")
        if not order:
            return False
        try:
            self._pf_refresh(state, order)
        except Exception as exc:
            self._pf_event_alert(
                state,
                "exit-status",
                f"⚠️ {state['symbol']}: could not verify exit order "
                f"{order.get('id') or order.get('ref')}: {exc}.",
            )
            return True
        if not _terminal(order):
            self._pf_save(state)
            if time.time() - _f(order.get("created_at")) >= 15:
                self._pf_event_alert(
                    state,
                    "exit-pending",
                    f"⚠️ Position is not protected: {state['symbol']}. "
                    f"Exit order {order.get('id') or order.get('ref')} is still pending.",
                )
            return True

        filled = _i(order.get("filled"))
        if filled > 0:
            price = _f(order.get("avg_price"))
            if price <= 0:
                price = float(
                    self._fetch_ltp(state["exchange"], state["symbol"], state["segment"]) or 0
                )
            self._record_completed_trade(
                symbol=state["symbol"],
                active_rec=rec,
                close_reason="EXIT_ALL",
                exit_price=price,
                exit_qty=filled,
                close_order_id=str(order.get("id") or ""),
            )

        left = filled
        for pair in state.get("pairs") or []:
            take = min(left, _remaining(pair))
            pair["external_closed"] = _i(pair.get("external_closed")) + take
            state["external_recorded"] = _i(state.get("external_recorded")) + take
            left -= take
        for native in state.get("native") or []:
            take = min(left, self._pf_native_remaining(native))
            native["external_closed"] = _i(native.get("external_closed")) + take
            state["external_recorded"] = _i(state.get("external_recorded")) + take
            left -= take

        state.pop("exit_order", None)
        if order.get("id"):
            state.setdefault("exit_ids", []).append(str(order["id"]))
        self._pf_save(state)
        if state.get("initialized"):
            remaining = self._pf_total_remaining(state)
        else:
            remaining = max(0, self._owned_remaining_qty(rec) - filled)

        if remaining <= 0:
            self._pf_finish(state, rec, notify=False)
            self.cancel_pending_entries_for_symbol(
                state["symbol"],
                reason="EXIT_ALL",
                channel_id=_i(rec.get("signal_channel_id")),
            )
            return True

        current = self._load_active_trades().get(state["key"])
        if current is not None:
            current = dict(current)
            current["remaining_qty"] = remaining
            self._upsert_slice(state["key"], current)
        for pair in state.get("pairs") or []:
            pair["next_retry"] = 0
            pair["target_next_retry"] = 0
            for side in ("sl", "target"):
                o = pair.get(side)
                if o and _terminal(o):
                    o["retry_scheduled"] = True
        self._pf_save(state)
        return False
