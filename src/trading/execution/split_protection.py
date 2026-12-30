"""Correlate separately posted stop-loss and target levels with one buy signal."""
from __future__ import annotations

import contextvars
import copy
import functools
import threading
import time

from src.core.logger import logger
from src.trading.execution.book_key import broker_symbol, channel_id_of, is_book_key
from src.trading.execution.protection_fallback import protection_lock, serialized_protection

_LOCK = threading.RLock()
_LEVELS: dict[str, dict] = {}
_CONTEXT: contextvars.ContextVar = contextvars.ContextVar("split_entry_context", default=None)
_RETENTION_SEC = 24 * 60 * 60


def num(value) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def publish_levels(split_id: str, stop_loss: float, targets: list[float]) -> None:
    now = time.time()
    with _LOCK:
        for key in list(_LEVELS):
            if now - _LEVELS[key]["updated"] > _RETENTION_SEC:
                _LEVELS.pop(key, None)
        current = _LEVELS.setdefault(
            split_id, {"stop_loss": 0.0, "targets": [], "version": 0, "updated": now}
        )
        changed = False
        if stop_loss > 0 and current["stop_loss"] <= 0:
            current["stop_loss"] = float(stop_loss)
            changed = True
        if targets and not current["targets"]:
            current["targets"] = [float(t) for t in targets[:4]]
            changed = True
        if changed:
            current["version"] += 1
            current["updated"] = now


def publish_trigger(split_id: str) -> None:
    """Remember a separate 'wait for trigger' message for one entry."""
    publish_levels(split_id, 0.0, [])
    with _LOCK:
        current = _LEVELS.get(split_id)
        if current is not None:
            current["trigger"] = True


def get_levels(split_id: str) -> dict | None:
    if not split_id:
        return None
    with _LOCK:
        value = _LEVELS.get(split_id)
        return copy.deepcopy(value) if value else None


def fill_missing(data: dict, levels: dict | None, *, active: bool = False) -> bool:
    """Fill only absent levels, preserving explicit values and later updates."""
    if not levels:
        return False
    changed = False
    target_key = "signal_targets" if active else "targets"
    sl = num(data.get("sl_true")) or num(data.get("stop_loss")) if active else num(data.get("stop_loss"))
    if sl <= 0 and num(levels.get("stop_loss")) > 0:
        data["stop_loss"] = float(levels["stop_loss"])
        if active:
            data["sl_true"] = float(levels["stop_loss"])
        changed = True
    existing_targets = [num(t) for t in (data.get(target_key) or []) if num(t) > 0]
    if num(data.get("target")) <= 0 and not existing_targets and levels.get("targets"):
        data[target_key] = list(levels["targets"])
        data["target"] = float(levels["targets"][0])
        changed = True
    return changed


def merge_entry_data(trade_data: dict) -> None:
    if not isinstance(trade_data, dict):
        return
    split_id = str(trade_data.get("split_signal_id") or "")
    levels = get_levels(split_id)
    if not levels:
        return
    if levels.get("trigger") and not trade_data.get("trigger_hint_seen"):
        trade_data["trigger_hint_seen"] = True
        trade_data["late_trigger"] = True
    applied = int(trade_data.get("split_applied_version") or 0)
    if applied >= int(levels["version"]):
        return
    fill_missing(trade_data, levels)
    trade_data["split_applied_version"] = int(levels["version"])


def split_entry_context(fn):
    """Carry the originating signal ID through entry persistence and protection."""

    @functools.wraps(fn)
    def wrapper(self, trade_data, *args, **kwargs):
        if not isinstance(trade_data, dict):
            return fn(self, trade_data, *args, **kwargs)
        split_id = str(trade_data.get("split_signal_id") or "")
        if not split_id or str(trade_data.get("action") or "BUY").upper() != "BUY":
            return fn(self, trade_data, *args, **kwargs)
        merge_entry_data(trade_data)
        token = _CONTEXT.set((id(self), split_id))
        try:
            return fn(self, trade_data, *args, **kwargs)
        finally:
            _CONTEXT.reset(token)

    return wrapper


def current_split_id(trader) -> str:
    ctx = _CONTEXT.get()
    if ctx and ctx[0] == id(trader):
        return str(ctx[1])
    return ""


class SplitProtectionMixin:
    @serialized_protection
    def apply_split_protection(self, split_id: str, channel_id: int) -> str | None:
        """Apply late levels only to the entry created by the matching signal."""
        levels = get_levels(split_id)
        if not levels:
            return None
        version = int(levels["version"])
        messages: list[str] = []
        pending_symbols: list[str] = []

        with self._pending_lock:
            pending = self._load_pending()
            pending_changed = False
            for item in pending:
                if not isinstance(item, dict):
                    continue
                td = item.get("trade_data")
                if not isinstance(td, dict) or str(td.get("split_signal_id") or "") != split_id:
                    continue
                if int(td.get("split_applied_version") or 0) < version:
                    merge_entry_data(td)
                    pending_changed = True
                    pending_symbols.append(
                        broker_symbol(str(item.get("trading_symbol") or td.get("trading_symbol") or ""))
                    )
            if pending_changed:
                self._save_pending(pending)

        trades = self._load_active_trades()
        for key, raw in trades.items():
            if not isinstance(raw, dict) or str(raw.get("split_signal_id") or "") != split_id:
                continue
            rec_channel = channel_id_of(key) if is_book_key(key) else int(raw.get("signal_channel_id") or 0)
            if rec_channel != int(channel_id):
                continue
            rec = self._normalize_active_trade_record(raw)
            if int(rec.get("split_applied_version") or 0) >= version:
                continue
            symbol = broker_symbol(key)
            with self._pf_channel(key):
                if (
                    self._owned_remaining_qty(rec) <= 0
                    or rec.get("exit_in_progress")
                    or str(rec.get("fsm_state") or "").upper() in ("EXITING", "CLOSED")
                    or str(rec.get("entry_side") or "BUY").upper() != "BUY"
                ):
                    continue

                before_sl = num(rec.get("sl_true")) or num(rec.get("stop_loss"))
                before_target = num(rec.get("target"))
                if before_target <= 0:
                    before_target = next(
                        (num(t) for t in (rec.get("signal_targets") or []) if num(t) > 0), 0.0
                    )
                changed = fill_missing(rec, levels, active=True)
                rec["split_applied_version"] = version
                self._upsert_slice(key, rec)
                if not changed:
                    continue

                sl = num(rec.get("sl_true")) or num(rec.get("stop_loss"))
                targets = [num(t) for t in (rec.get("signal_targets") or []) if num(t) > 0]
                if not targets and num(rec.get("target")) > 0:
                    targets = [num(rec.get("target"))]
                target_text = "/".join(f"{t:g}" for t in targets) if targets else "none"
                prefix = f"{symbol}: SL={sl:g}, targets={target_text}."
                logger.info(f"[SPLIT][{self.account_id}] Applied separate protection levels to {prefix}")

                if not self.place_entry_orders or str(rec.get("smart_order_id") or "") == self.DRY_RUN_PLACEHOLDER_ORDER_ID:
                    messages.append(f"🧪 [DRY RUN] {prefix} Protection simulated.")
                    continue

                try:
                    fallback = self._pf_find(key)
                    if fallback and sl > 0 and targets and self.protection_mode() != "REGULAR":
                        if self._pf_cancel_all(fallback):
                            self._pf_delete(fallback["key"])
                            rec["protection_armed_date"] = ""
                            rec["smart_order_id"] = ""
                            rec["oco_legs"] = []
                            self._upsert_slice(key, rec)
                            pos, qty = self._get_open_position_for_symbol(
                                symbol, product=self._record_product(rec)
                            )
                            ok, alert = self._rearm_oco_for_open_position(
                                key, rec, pos or {}, force=True
                            )
                            fallback = self._pf_find(key)
                            if fallback:
                                status = self._pf_summary(fallback)
                                messages.append(
                                    f"{'🛡️' if self._pf_is_protected(fallback) else '⚠️'} {prefix}\n{status}"
                                )
                            elif ok:
                                messages.append(f"🛡️ Protection created. {prefix}")
                            else:
                                messages.append(
                                    f"⚠️ {prefix} Position is not protected. {alert or ''}".strip()
                                )
                            continue
                    if fallback:
                        results = []
                        if before_sl <= 0 and sl > 0:
                            results.append(
                                self._pf_manage(
                                    fallback,
                                    {"action": "TRAIL_SL", "stock": key, "stop_loss": sl},
                                )
                            )
                        if before_target <= 0 and targets:
                            fallback = self._pf_find(key) or fallback
                            results.append(
                                self._pf_manage(
                                    fallback,
                                    {
                                        "action": "UPDATE_TGT",
                                        "stock": key,
                                        "target": targets[0],
                                        "targets": targets,
                                    },
                                )
                            )
                            fallback = self._pf_find(key)
                            if fallback:
                                self._pf_rebuild_fallback_plan(key, rec, fallback)
                                fallback = self._pf_find(key)
                            if fallback:
                                self._pf_sync(fallback, force=True)
                        elif targets and fallback:
                            self._pf_rebuild_fallback_plan(key, rec, fallback)
                            fallback = self._pf_find(key)
                            if fallback:
                                self._pf_sync(fallback, force=True)
                        messages.append(f"{prefix}\n" + "\n".join(r for r in results if r))
                        continue

                    if sl <= 0:
                        messages.append(
                            f"⚠️ {prefix} Position is not protected: stop loss is missing."
                        )
                        continue
                    if self.client is None:
                        messages.append(
                            f"⚠️ {prefix} Position is not protected: Groww client is unavailable."
                        )
                        continue

                    pos, qty = self._get_open_position_for_symbol(
                        symbol, product=self._record_product(rec)
                    )
                    if self._owned_open_qty_for_protection(rec, qty) <= 0:
                        messages.append(
                            f"⚠️ {prefix} Levels saved, but no open broker position was found. "
                            "Position is not protected; check Groww."
                        )
                        continue

                    if not targets and not self._record_has_live_oco_id(rec):
                        result = self._pf_start(key)
                        messages.append(f"{prefix}\n{result}")
                        continue

                    rec["protection_armed_date"] = ""
                    ok, alert = self._rearm_oco_for_open_position(
                        key, rec, pos or {}, force=True
                    )
                    fallback = self._pf_find(key)
                    if fallback:
                        protected = self._pf_is_protected(fallback)
                        status = self._pf_summary(fallback)
                        if protected:
                            messages.append(f"🛡️ {prefix}\n{status}")
                        else:
                            messages.append(f"⚠️ {prefix} Position is not protected.\n{status}")
                    elif ok:
                        messages.append(f"🛡️ Protection created. {prefix}")
                    else:
                        current = self._load_active_trades().get(key) or {}
                        if self._record_has_live_oco_id(current):
                            messages.append(f"ℹ️ {prefix} {alert or 'Existing protection retained.'}")
                        else:
                            messages.append(
                                f"⚠️ {prefix} Position is not protected. {alert or ''}".strip()
                            )
                except Exception as exc:
                    logger.error(
                        f"[SPLIT][{self.account_id}] Protection failed for {symbol}: {exc}",
                        exc_info=True,
                    )
                    messages.append(
                        f"⚠️ {prefix} Position is not protected: {exc}"
                    )

        for symbol in dict.fromkeys(pending_symbols):
            sl = num(levels.get("stop_loss"))
            targets = "/".join(f"{num(t):g}" for t in levels.get("targets") or []) or "none"
            messages.append(
                f"⏳ Saved protection for pending entry {symbol}: SL={sl:g}, targets={targets}."
            )
        return "\n".join(messages) if messages else None
