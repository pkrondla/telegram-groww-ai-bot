from __future__ import annotations
import contextlib
from src.core.models import TradeSignal
from src.core.logger import logger
from src.core.config import Config
from src.core.metrics import metrics
from src.trading.execution.book_key import broker_symbol, channel_id_of, is_book_key
from src.trading.state.trade_fsm import TradeState, can_transition, state_from_record


class StateEngine:
    """
    Trade state engine: the decision layer between the AI parser and the broker executor.

    Responsibilities:
    - Decide whether a parsed signal should be acted on.
    - Enforce idempotency (no duplicate entries for same symbol).
    - Reconcile exit/trail symbols against the active trade book.
    - Enforce bot-level pause/kill switch.
    - Enrich signal with resolved active-book symbol before passing to executor.

    Does NOT touch the broker or Telegram directly.
    """

    def __init__(self, trader):
        self._trader = trader
        self._account_id = str(getattr(trader, "account_id", "") or "").strip()
        if not self._account_id:
            raise ValueError("StateEngine requires trader.account_id")
        self._paused = False
        self._killed = False

    # ------------------------------------------------------------------
    # Runtime control
    # ------------------------------------------------------------------

    def pause(self):
        self._paused = True
        logger.info("StateEngine: bot PAUSED. Signals will be ignored.")

    def resume(self):
        self._paused = False
        logger.info("StateEngine: bot RESUMED.")

    def kill(self):
        self._killed = True
        logger.info("StateEngine: KILL SWITCH activated. No further orders will be placed.")

    def is_active(self) -> bool:
        return not self._killed and not self._paused

    @property
    def status(self) -> str:
        if self._killed:
            return "KILLED"
        if self._paused:
            return "PAUSED"
        return "ACTIVE"

    # ------------------------------------------------------------------
    # Main entry point
    # ------------------------------------------------------------------

    def process(self, signal: TradeSignal) -> str | None:
        """
        Evaluate a parsed TradeSignal and decide what to execute.
        Returns a result message string, or None if signal was suppressed.
        """
        metrics.increment("signals_received")
        self._bind_channel(int(getattr(signal, "signal_channel_id", 0) or 0))
        logger.info(
            f"[STAGE 3][{self._account_id}] StateEngine.process: action={signal.action} "
            f"symbol={signal.trading_symbol} channel={getattr(signal, 'signal_channel_id', 0)} "
            f"bot_status={self.status}"
        )

        if self._killed:
            logger.info("[STAGE 3] Signal suppressed — bot is KILLED.")
            return "🔴 Bot is KILLED. Signal ignored."

        if self._paused:
            logger.info("[STAGE 3] Signal suppressed — bot is PAUSED.")
            return "⏸️ Bot is PAUSED. Signal ignored."

        action = signal.action

        if action == "SPREAD":
            return self._handle_spread(signal)

        if action in ("EXIT_ALL", "TRAIL_SL", "RESTORE_SL"):
            self._refresh_broker_book()
            return self._handle_management(signal)

        if action == "RESTORE_ALL":
            return self._handle_restore_all(int(getattr(signal, "signal_channel_id", 0) or 0))

        if action == "RECONCILE":
            self._refresh_broker_book()
            return self._handle_reconcile_only(signal)

        if action in ("BUY", "SELL"):
            blocked = self._blocked_entry_message(signal)
            if blocked:
                return blocked
            return self._handle_entry(signal)

        if action == "EXTEND_RANGE":
            return self._handle_extend_range(signal)

        if action == "UPDATE_TGT":
            return self._handle_update_tgt(signal)

        if action == "CANCEL_PENDING":
            return self._handle_cancel_pending(signal)

        logger.info(f"[STAGE 3] Unhandled action '{action}' — suppressing.")
        return None

    # ------------------------------------------------------------------
    # Entry
    # ------------------------------------------------------------------

    def _handle_entry(self, signal: TradeSignal) -> str | None:
        symbol = signal.trading_symbol
        if not symbol:
            logger.warning("[STAGE 3] BUY/SELL signal has no trading symbol.")
            return "❌ Signal missing trading symbol."

        channel_id = int(getattr(signal, "signal_channel_id", 0) or 0)
        logger.info(
            f"[STAGE 3] Active book channel={channel_id} symbol={symbol}"
        )

        with self._slice_lock(channel_id, symbol):
            reentry = bool(getattr(signal, "reentry", False))
            open_slice = self._has_open_slice(channel_id, symbol)
            pending_slice = self._has_pending_slice(channel_id, symbol)
            revised = False
            checker = getattr(self._trader, "_pending_buy_is_revision", None)
            if pending_slice and callable(checker):
                revised = bool(checker(channel_id, symbol, signal.to_legacy_dict()))
            if open_slice or (pending_slice and not reentry and not revised):
                logger.info(
                    f"[STAGE 3] DUPLICATE: {symbol} already open or pending on channel {channel_id} — skipping."
                )
                return (
                    f"⚠️ DUPLICATE: {symbol} already has an open or pending position on channel {channel_id}. "
                    "Signal ignored."
                )
            if pending_slice and (reentry or revised):
                cancel = getattr(self._trader, "cancel_pending_entries_for_symbol", None)
                reason = "REENTRY" if reentry else "REVISION"
                if callable(cancel):
                    notes = cancel(symbol, reason=reason, channel_id=channel_id) or []
                    if self._has_open_slice(channel_id, symbol) or self._has_pending_slice(channel_id, symbol):
                        logger.warning(
                            f"[STAGE 3] {reason.title()} for {symbol} blocked: earlier entry filled or is unconfirmed."
                        )
                        return "\n".join(
                            [f"⚠️ DUPLICATE: {symbol} earlier entry filled or its cancellation is unconfirmed. "
                             f"{reason.title()} ignored."] + [str(n) for n in notes]
                        )
                    logger.info(
                        f"[STAGE 3] {reason.title()} replaced pending setup for {symbol} on channel {channel_id}: {notes}"
                    )

            remember = getattr(self._trader, "remember_channel_parent", None)
            if callable(remember):
                remember(channel_id, symbol)
            logger.info(f"[STAGE 3] Forwarding {signal.action} {symbol} to executor.")
            metrics.increment("trades_entered")
            return self._trader.execute_trade(signal.to_legacy_dict())

    # ------------------------------------------------------------------
    # Entry range extension
    # ------------------------------------------------------------------

    def _handle_extend_range(self, signal: TradeSignal) -> str | None:
        """
        Handle EXTEND_RANGE: the admin has widened the acceptable buy entry ceiling.

        Rules:
        - If the symbol already has an ACTIVE trade (order placed) → acknowledge only,
          no new order, no modification (position is already open).
        - If the symbol is in the PENDING queue (waiting for LTP to enter range) →
          update the pending item's entry_range max so the queue poll can now fill it.
        - If neither active nor pending → treat as a fresh BUY signal so the trade
          can be entered at the extended range.
        """
        symbol = signal.trading_symbol
        new_max = signal.entry_range[1] if signal.entry_range and len(signal.entry_range) > 1 else None

        if not symbol:
            logger.warning("[STAGE 3] EXTEND_RANGE signal has no trading symbol.")
            return "❌ EXTEND_RANGE: missing trading symbol."

        if new_max is None or new_max <= 0:
            logger.warning("[STAGE 3] EXTEND_RANGE: no valid new max price extracted.")
            return "❌ EXTEND_RANGE: could not extract a valid upper price."

        logger.info(f"[STAGE 3] EXTEND_RANGE requested for {symbol} — new max entry: {new_max}")

        # 1. Already an active (filled) trade — no action needed.
        active = self._trader._load_active_trades()
        logger.info(f"[STAGE 3] Active book: {list(active.keys())}")
        resolved = self._resolve_active_symbol(symbol)
        if resolved:
            logger.info(
                f"[STAGE 3] EXTEND_RANGE: {resolved} already has an active trade — no new order placed."
            )
            return (
                f"ℹ️ EXTEND_RANGE noted for {resolved} (new ceiling: {new_max}), "
                f"but trade is already active — no action taken."
            )

        blocked = self._blocked_entry_message(signal)
        if blocked:
            return blocked

        # 2. Symbol is in the pending queue — update the range ceiling.
        channel_id = int(getattr(signal, "signal_channel_id", 0) or 0)
        pending = self._trader._load_pending()
        updated = False
        for item in pending:
            item_symbol = item.get("trading_symbol", "")
            if item_symbol != symbol or not self._pending_item_in_channel(item, channel_id):
                continue
            td = item.get("trade_data") or {}
            old_max = (td.get("entry_range") or [0, 0])[1] if td.get("entry_range") else td.get("buy_range_max", 0)
            td["entry_range"] = [td.get("entry_range", [0, new_max])[0], new_max]
            td["buy_range_max"] = new_max
            item["trade_data"] = td
            updated = True
            logger.info(
                f"[STAGE 3] EXTEND_RANGE: updated pending queue for {symbol}: "
                f"max {old_max} → {new_max}"
            )
        if updated:
            self._trader._save_pending(pending)
            return f"✅ EXTEND_RANGE: pending entry for {symbol} updated — new ceiling: {new_max}."

        # 3. No active trade and not in pending queue.
        if not Config.EXTEND_RANGE_ALLOWS_ENTRY:
            logger.warning(
                f"[STAGE 3] EXTEND_RANGE: no active/pending trade for {symbol} — "
                f"rejected (set EXTEND_RANGE_ALLOWS_ENTRY=true to allow new BUY entries)."
            )
            return (
                f"⚠️ EXTEND_RANGE: no active or pending trade found for {symbol}. "
                f"Signal ignored. (Set EXTEND_RANGE_ALLOWS_ENTRY=true to allow entry.)"
            )
        logger.info(
            f"[STAGE 3] EXTEND_RANGE: no active/pending trade for {symbol} — "
            f"forwarding as fresh BUY with extended range (EXTEND_RANGE_ALLOWS_ENTRY=true)."
        )
        signal.action = "BUY"
        return self._handle_entry(signal)

    # ------------------------------------------------------------------
    # Target update
    # ------------------------------------------------------------------

    def _handle_update_tgt(self, signal: TradeSignal) -> str | None:
        """
        Handle UPDATE_TGT: the admin has changed the profit target for an existing trade.

        Rules:
        - If the symbol has an ACTIVE trade → forward to executor to modify the OCO target.
        - If the symbol is in the PENDING queue (not yet entered) → update the stored
          target so the OCO is placed with the correct value when the entry fills.
        - If neither → acknowledge but take no action (trade may have already exited).
        """
        symbol = signal.trading_symbol
        new_tgt = signal.target
        new_targets = list(signal.targets or [])
        clear_sl = bool(signal.clear_stop_loss)

        if not symbol:
            logger.warning("[STAGE 3] UPDATE_TGT signal has no trading symbol.")
            return "❌ UPDATE_TGT: missing trading symbol."

        if (not new_tgt or new_tgt <= 0) and new_targets:
            try:
                new_tgt = float(new_targets[0])
            except Exception:
                new_tgt = 0.0

        if not new_tgt or new_tgt <= 0:
            logger.warning("[STAGE 3] UPDATE_TGT: no valid new target price.")
            return "❌ UPDATE_TGT: could not extract a valid target price."

        logger.info(
            f"[STAGE 3] UPDATE_TGT requested for {symbol} — new target: {new_tgt}, "
            f"clear_stop_loss={clear_sl}"
        )

        # 1. Active trade — resolve symbol and forward to executor.
        logger.info(f"[STAGE 3] Active book: {list(self._trader._load_active_trades().keys())}")
        resolved = self._resolve_active_symbol(symbol)
        if resolved:
            if resolved != symbol:
                logger.info(f"[STAGE 3] Symbol reconciled: '{symbol}' → '{resolved}'")
                signal.trading_symbol = resolved
            else:
                logger.info(f"[STAGE 3] Symbol matched exactly: {resolved}")
            legacy = signal.to_legacy_dict()
            legacy["stock"] = resolved
            legacy["action"] = "UPDATE_TGT"
            legacy["target"] = new_tgt
            if new_targets:
                legacy["targets"] = new_targets[:4]
            legacy["target_leg_index"] = int(signal.target_leg_index or 0)
            legacy["clear_stop_loss"] = bool(clear_sl)
            logger.info(f"[STAGE 3] Forwarding UPDATE_TGT {resolved} to executor.")
            return self._trader.execute_trade(legacy)

        # 2. Symbol in pending queue — update stored target for when entry fills.
        channel_id = int(getattr(signal, "signal_channel_id", 0) or 0)
        pending = self._trader._load_pending()
        updated = False
        for item in pending:
            item_symbol = str(
                item.get("trading_symbol")
                or (item.get("trade_data") or {}).get("trading_symbol")
                or ""
            )
            same = getattr(self._trader, "_same_channel_contract", None)
            matched = (
                same(item_symbol, symbol)
                if callable(same)
                else broker_symbol(item_symbol) == broker_symbol(symbol)
            )
            if not matched or not self._pending_item_in_channel(item, channel_id):
                continue
            td = item.get("trade_data") or {}
            old_tgt = td.get("target", 0)
            td["target"] = new_tgt
            if new_targets:
                td["targets"] = new_targets[:4]
            if clear_sl:
                td["stop_loss"] = 0.0
            item["trade_data"] = td
            updated = True
            logger.info(
                f"[STAGE 3] UPDATE_TGT: updated pending queue for {symbol}: "
                f"target {old_tgt} → {new_tgt}"
                + (" and cleared SL" if clear_sl else "")
            )
        if updated:
            self._trader._save_pending(pending)
            return f"✅ UPDATE_TGT: pending entry for {symbol} updated — new target: {new_tgt}."

        # 3. No active or pending trade found.
        logger.info(f"[STAGE 3] UPDATE_TGT: no active/pending trade found for {symbol} — ignoring.")
        return f"⚠️ UPDATE_TGT: no active or pending trade found for {symbol}. Signal ignored."

    def _pending_symbols_for_channel(self, channel_id: int) -> list[str]:
        symbols: list[str] = []
        seen: set[str] = set()
        loader = getattr(self._trader, "_load_pending", None)
        pending = loader() if callable(loader) else []
        for item in pending or []:
            if not isinstance(item, dict):
                continue
            if not self._pending_item_in_channel(item, channel_id):
                continue
            display = ""
            getter = getattr(self._trader, "_pending_item_display_symbol", None)
            if callable(getter):
                display = str(getter(item) or "")
            if not display:
                display = str(
                    item.get("trading_symbol")
                    or (item.get("trade_data") or {}).get("trading_symbol")
                    or (item.get("trade_data") or {}).get("stock")
                    or ""
                )
            broker = broker_symbol(display).upper().strip()
            if broker and broker not in seen:
                seen.add(broker)
                symbols.append(broker)
        return symbols

    def _handle_cancel_pending(self, signal: TradeSignal) -> str | None:
        """Drop a queued entry. Never flatten a filled position from an avoid/cancel post."""
        channel_id = int(getattr(signal, "signal_channel_id", 0) or 0)
        symbol = str(signal.trading_symbol or "").strip()
        pending_symbols = self._pending_symbols_for_channel(channel_id)

        resolved = ""
        if symbol:
            want = broker_symbol(symbol).upper().strip()
            if want in pending_symbols:
                resolved = want
            else:
                for pending_sym in pending_symbols:
                    if pending_sym == want or want in pending_sym or pending_sym in want:
                        resolved = pending_sym
                        break
                if not resolved:
                    resolved = want
        elif len(pending_symbols) == 1:
            resolved = pending_symbols[0]
            logger.info(
                f"[STAGE 3] Unique pending bind: '(empty)' → '{resolved}'"
            )
        elif len(pending_symbols) > 1:
            return (
                "⚠️ CANCEL_PENDING: more than one queued entry is waiting. "
                "Reply to the original signal so the bot can cancel the right contract."
            )

        cancel_pending = getattr(self._trader, "cancel_pending_entries_for_symbol", None)
        notes: list[str] = []
        if resolved and callable(cancel_pending):
            notes = list(
                cancel_pending(resolved, reason="AVOID/CANCEL", channel_id=channel_id) or []
            )
        if notes:
            logger.info(f"[STAGE 3] CANCEL_PENDING removed queued entry for {resolved}.")
            return "\n".join(notes)

        active = self._resolve_active_symbol(resolved or symbol) if (resolved or symbol) else None
        if active:
            return (
                f"ℹ️ {active} is already filled. Avoid/cancel does not exit an open trade — "
                "send EXIT to close."
            )
        if resolved or symbol:
            return f"ℹ️ No queued entry found for {resolved or symbol}."
        return "ℹ️ CANCEL_PENDING: no queued entry to cancel."

    # ------------------------------------------------------------------
    # Exit / Trail
    # ------------------------------------------------------------------

    def _handle_reconcile_only(self, signal: TradeSignal) -> str | None:
        symbol = signal.trading_symbol
        resolved = self._resolve_management_symbol(symbol, action="RECONCILE")
        cancel_pending = getattr(self._trader, "cancel_pending_entries_for_symbol", None)
        pending_notes: list[str] = []
        if callable(cancel_pending):
            target = resolved or symbol
            if str(target or "").strip():
                channel_id = int(getattr(signal, "signal_channel_id", 0) or 0)
                scope = {"channel_id": channel_id} if channel_id else {}
                pending_notes = list(cancel_pending(str(target), reason="T1/RECONCILE", **scope) or [])
                if not resolved and pending_notes:
                    # The cancelled limit may already have filled.
                    resolved = self._resolve_active_symbol(str(target))
        if not resolved:
            if pending_notes:
                return "\n".join(pending_notes)
            if not str(symbol or "").strip():
                return self._unresolved_management_message("RECONCILE")
            return f"⚠️ NO ACTIVE TRADE: Could not find an open position for {symbol}."

        logger.info(f"[STAGE 3] RECONCILE requested for: {resolved}")

        # Immediate broker-validated progression sync for target-hit messages.
        hit_text = " ".join(
            part for part in (
                str(getattr(signal, "raw_child_text", "") or ""),
                str(getattr(signal, "raw_parent_text", "") or ""),
            ) if part
        )
        forced_touch = 0
        hit_index = getattr(self._trader, "_channel_target_hit_index", None)
        if callable(hit_index):
            # Prefer the reply itself; an ancestor may mention another target.
            child = str(getattr(signal, "raw_child_text", "") or "")
            forced_touch = int(hit_index(child) or 0) if child else 0
            if not forced_touch:
                forced_touch = int(hit_index(hit_text) or 0)
        prog_msg = self._trader.sync_target_progression_for_symbol(resolved, forced_touch=forced_touch)
        if prog_msg:
            logger.info(f"[STAGE 3] RECONCILE progression sync: {prog_msg}")

        still_active = self._trader.reconcile_trade_symbol(resolved)
        extra = ("\n" + "\n".join(pending_notes)) if pending_notes else ""
        if still_active:
            if prog_msg:
                return f"{prog_msg}\nℹ️ RECONCILE: {resolved} still active on broker.{extra}"
            return f"ℹ️ RECONCILE: {resolved} still active on broker.{extra}"
        return f"✅ RECONCILE: {resolved} no longer active on broker; removed from local active book.{extra}"

    def _settle_pending_before_exit(self, signal: TradeSignal) -> list[str]:
        """An exit for a queued entry must cancel it and surface any hidden fill."""
        symbol = str(signal.trading_symbol or "").strip()
        if signal.action != "EXIT_ALL" or not symbol:
            return []
        cancel = getattr(self._trader, "cancel_pending_entries_for_symbol", None)
        if not callable(cancel):
            return []
        channel_id = int(getattr(signal, "signal_channel_id", 0) or 0)
        try:
            if not self._pending_symbols_for_channel(channel_id):
                return []
            return [str(n) for n in (cancel(symbol, reason="EXIT", channel_id=channel_id) or [])]
        except Exception as e:
            logger.warning(f"[STAGE 3] Could not cancel pending {symbol} before exit: {e}")
            return []

    def _handle_management(self, signal: TradeSignal) -> str | None:
        notes = self._settle_pending_before_exit(signal)
        if notes:
            if not self._resolve_active_symbol(signal.trading_symbol):
                return "\n".join(notes)
            result = self._apply_management(signal)
            return "\n".join([*notes, str(result or "")]).strip()
        return self._apply_management(signal)

    def _apply_management(self, signal: TradeSignal) -> str | None:
        symbol = signal.trading_symbol
        active = self._trader._load_active_trades()
        logger.info(f"[STAGE 3] {signal.action} requested for: {symbol}")
        logger.info(f"[STAGE 3] Active book: {list(active.keys())}")

        resolved = self._resolve_management_symbol(symbol, action=signal.action)

        if not resolved:
            logger.info(f"[STAGE 3] No active trade matched for '{symbol}' — cannot exit/trail.")
            if not str(symbol or "").strip():
                return self._unresolved_management_message(signal.action)
            return f"⚠️ NO ACTIVE TRADE: Could not find an open position for {symbol}."

        # FSM guard — validate the action is permitted for the current trade state.
        getter = getattr(self._trader, "_get_active_trade_record", None)
        rec = getter(resolved) if callable(getter) else None
        if not isinstance(rec, dict):
            rec = active.get(resolved) or {}
            if not rec:
                for key, raw in (active or {}).items():
                    if broker_symbol(key) == broker_symbol(resolved):
                        rec = raw if isinstance(raw, dict) else {}
                        break
        trade_state = state_from_record(rec if isinstance(rec, dict) else {})
        if not can_transition(trade_state, signal.action):
            logger.warning(
                "[STAGE 3] FSM: action '%s' rejected for %s in state %s.",
                signal.action, resolved, trade_state.value,
            )
            return (
                f"⚠️ {signal.action} rejected for {resolved}: "
                f"trade is in state {trade_state.value}."
            )

        if resolved != symbol:
            logger.info(f"[STAGE 3] Symbol reconciled: '{symbol}' → '{resolved}'")
            signal.trading_symbol = resolved
        else:
            logger.info(f"[STAGE 3] Symbol matched exactly: {resolved}")

        still_active = self._trader.reconcile_trade_symbol(resolved)
        if not still_active:
            logger.info(
                f"[STAGE 3] Reconcile-before-{signal.action}: {resolved} not active on broker; "
                "dropping management action."
            )
            return f"ℹ️ {resolved} is already closed on broker. Removed from local active book."

        legacy = signal.to_legacy_dict()
        legacy["stock"] = resolved
        legacy["action"] = signal.action
        if signal.action == "TRAIL_SL":
            if bool(getattr(signal, "trail_policy", False)) and float(signal.stop_loss or 0) <= 0:
                logger.info(f"[STAGE 3] TRAIL_SL policy (no price) for {resolved}.")
                prog = None
                sync = getattr(self._trader, "sync_target_progression_for_symbol", None)
                if callable(sync):
                    prog = sync(resolved)
                if prog:
                    return prog
                return self._trader.execute_trade(legacy)
            legacy["stop_loss"] = signal.stop_loss
            logger.info(f"[STAGE 3] Trail SL price: {signal.stop_loss}")
            logger.info(f"[STAGE 3] Forwarding TRAIL_SL {resolved} to executor.")
            trail_msg = self._trader.execute_trade(legacy)
            trail_text = str(trail_msg or "")
            trail_ok = trail_text.startswith(("📈 TRAIL SUCCESS", "📈 TRAIL_SL SUCCESS")) or trail_text.startswith("🧪 [DRY RUN] TRAIL_SL")

            # Same reply can carry a runner target hint ("HOLD FOR X").
            # Apply target update only when trail SL succeeded.
            if signal.target and signal.target > 0 and trail_ok:
                update_payload = dict(legacy)
                update_payload["action"] = "UPDATE_TGT"
                update_payload["target"] = signal.target
                logger.info(
                    f"[STAGE 3] TRAIL_SL companion target detected for {resolved}: {signal.target}. "
                    "Forwarding UPDATE_TGT."
                )
                tgt_msg = self._trader.execute_trade(update_payload)
                if trail_msg and tgt_msg:
                    return f"{trail_msg}\n{tgt_msg}"
                return tgt_msg or trail_msg
            if signal.target and signal.target > 0 and not trail_ok:
                logger.info(
                    f"[STAGE 3] TRAIL_SL companion target skipped for {resolved}: "
                    f"trail did not succeed. trail_msg={trail_text!r}"
                )
            return trail_msg

        logger.info(f"[STAGE 3] Forwarding {signal.action} {resolved} to executor.")
        return self._trader.execute_trade(legacy)

    def _handle_restore_all(self, channel_id: int = 0) -> str | None:
        active = self._trader._load_active_trades()
        symbols = []
        for key in active:
            if channel_id and is_book_key(key) and channel_id_of(key) not in (0, int(channel_id)):
                continue
            symbols.append(str(key))
        if not symbols:
            logger.info("[STAGE 3] RESTORE_ALL requested but active book is empty.")
            return "ℹ️ RESTORE_ALL: no active trades to re-arm."

        logger.info(f"[STAGE 3] RESTORE_ALL requested for {len(symbols)} active trade(s).")
        out = []
        for symbol in symbols:
            payload = {
                "action": "RESTORE_SL",
                "stock": symbol,
                "trading_symbol": symbol,
                "entry_range": [0, 0],
                "buy_range_min": 0.0,
                "buy_range_max": 0.0,
                "stop_loss": 0,
                "target": 0,
                "is_trade": True,
            }
            try:
                msg = self._trader.execute_trade(payload)
                if msg:
                    out.append(f"{symbol}: {msg}")
            except Exception as e:
                logger.error(f"[STAGE 3] RESTORE_ALL failed for {symbol}: {e}")
                out.append(f"{symbol}: ❌ restore failed ({e})")
        if not out:
            return "ℹ️ RESTORE_ALL: no actionable result."
        return "🔁 RESTORE_ALL completed:\n" + "\n".join(out)

    # ------------------------------------------------------------------
    # Spread
    # ------------------------------------------------------------------

    def _handle_spread(self, signal: TradeSignal) -> str | None:
        if not signal.legs:
            return "❌ Spread signal has no legs."

        leg_actions = {leg.action.upper() for leg in signal.legs}
        logger.info(f"[STAGE 3] SPREAD: {len(signal.legs)} legs, actions={leg_actions}")

        # Spread exit/trail: route each leg as a management action
        if leg_actions.issubset({"EXIT_ALL", "TRAIL_SL", "RESTORE_SL"}):
            out = []
            for i, leg in enumerate(signal.legs):
                logger.info(f"[STAGE 3] Spread management leg {i+1}: {leg.action} {leg.trading_symbol}")
                leg_signal = TradeSignal(
                    action=leg.action,
                    trading_symbol=leg.trading_symbol,
                    official_symbol=leg.official_symbol,
                    strike=leg.strike,
                    option_type=leg.option_type,
                    expiry_day=leg.expiry_day,
                    expiry_month=leg.expiry_month,
                    expiry_year=leg.expiry_year,
                    entry_range=leg.entry_range,
                    stop_loss=leg.stop_loss,
                    target=leg.target,
                    signal_channel_id=int(getattr(signal, "signal_channel_id", 0) or 0),
                )
                msg = self._handle_management(leg_signal)
                if msg:
                    out.append(f"Leg {i + 1}: {msg}")
            return "\n".join(out) if out else "⚠️ Spread management had no actionable legs."

        # Normal spread entry: forward to trader
        blocked = self._blocked_entry_message(signal)
        if blocked:
            return blocked
        leg_summary = ", ".join(f"{l.action} {l.trading_symbol}" for l in signal.legs)
        logger.info(f"[STAGE 3] Forwarding SPREAD entry ({len(signal.legs)} legs): {leg_summary}")
        return self._trader.execute_trade(signal.to_legacy_dict())

    def _bind_channel(self, channel_id: int) -> None:
        bind = getattr(self._trader, "bind_signal_channel", None)
        if callable(bind):
            bind(int(channel_id or 0))

    def _current_channel(self) -> int:
        current = getattr(self._trader, "current_signal_channel", None)
        if not callable(current):
            return 0
        try:
            return int(current() or 0)
        except (TypeError, ValueError):
            return 0

    def _slice_lock(self, channel_id: int, symbol: str):
        locker = getattr(self._trader, "slice_lock", None)
        if callable(locker):
            return locker(int(channel_id or 0), symbol)
        return contextlib.nullcontext()

    def _has_open_slice(self, channel_id: int, symbol: str) -> bool:
        has = getattr(self._trader, "has_open_slice", None)
        if callable(has):
            return bool(has(int(channel_id or 0), symbol))
        return symbol in (self._trader._load_active_trades() or {})

    def _has_pending_slice(self, channel_id: int, symbol: str) -> bool:
        has = getattr(self._trader, "has_pending_slice", None)
        if callable(has):
            return bool(has(int(channel_id or 0), symbol))
        pending = []
        loader = getattr(self._trader, "_load_pending", None)
        if callable(loader):
            pending = loader() or []
        broker = broker_symbol(symbol)
        for item in pending:
            if not isinstance(item, dict):
                continue
            item_symbol = broker_symbol(
                item.get("trading_symbol") or (item.get("trade_data") or {}).get("trading_symbol") or ""
            )
            if item_symbol == broker:
                return True
        return False

    def _resolve_active_symbol(self, symbol: str) -> str | None:
        return self._trader.resolve_active_symbol(symbol)

    @staticmethod
    def unique_filled_active_symbol(active: dict | None, channel_id: int = 0) -> str | None:
        """Return the sole filled symbol on this channel, else None."""
        filled: list[str] = []
        for sym, rec in (active or {}).items():
            name = str(sym or "").strip()
            if not name:
                continue
            if channel_id and is_book_key(name) and channel_id_of(name) not in (0, int(channel_id)):
                continue
            st = state_from_record(rec if isinstance(rec, dict) else {})
            if st in (TradeState.ACTIVE, TradeState.EXITING):
                filled.append(broker_symbol(name) if is_book_key(name) else name)
        if len(filled) == 1:
            return filled[0]
        return None

    @staticmethod
    def _pending_item_in_channel(item: dict, channel_id: int) -> bool:
        try:
            item_channel = int((item or {}).get("signal_channel_id") or 0)
        except (TypeError, ValueError):
            item_channel = 0
        if not channel_id or not item_channel:
            return True
        return item_channel == int(channel_id)

    def _refresh_broker_book(self) -> None:
        """Drop locally stale rows using broker truth before unique-bind decisions."""
        maintain = getattr(self._trader, "maintain_active_trades", None)
        if not callable(maintain):
            return
        try:
            maintain(include_rearm=False)
        except Exception as e:
            logger.warning(f"[STAGE 3] Broker-truth refresh failed: {e}")

    @staticmethod
    def _filled_active_rows(active: dict | None, channel_id: int = 0) -> list[tuple[str, dict]]:
        rows: list[tuple[str, dict]] = []
        for sym, rec in (active or {}).items():
            name = str(sym or "").strip()
            if not name:
                continue
            if channel_id and is_book_key(name) and channel_id_of(name) not in (0, int(channel_id)):
                continue
            rec_dict = rec if isinstance(rec, dict) else {}
            st = state_from_record(rec_dict)
            if st in (TradeState.ACTIVE, TradeState.EXITING):
                rows.append((broker_symbol(name) if is_book_key(name) else name, rec_dict))
        return rows

    @classmethod
    def most_recent_filled_active_symbol(cls, active: dict | None, channel_id: int = 0) -> str | None:
        rows = cls._filled_active_rows(active, channel_id)
        if not rows:
            return None
        rows.sort(key=lambda item: str(item[1].get("opened_at_ist") or item[1].get("opened_at") or ""))
        return rows[-1][0]

    def _resolve_management_symbol(self, symbol: str, action: str = "") -> str | None:
        resolved = self._resolve_active_symbol(symbol)
        if resolved:
            return resolved
        # Only bind to the unique book when the parser could not name a contract.
        # A concrete unmatched symbol must not silently retarget the sole open trade.
        if str(symbol or "").strip():
            return None
        active = self._trader._load_active_trades()
        channel_id = self._current_channel()
        last_parent = ""
        getter = getattr(self._trader, "last_channel_parent", None)
        if callable(getter):
            last_parent = str(getter(channel_id) or "")
        if last_parent:
            resolved_parent = self._resolve_active_symbol(last_parent)
            if resolved_parent:
                logger.info(
                    f"[STAGE 3] Latest channel parent bind: '{symbol or '(empty)'}' → '{resolved_parent}'"
                )
                return resolved_parent
            logger.info(
                f"[STAGE 3] Latest channel parent {last_parent} is not the open book; "
                "not binding a leftover trade."
            )
            return None
        unique = self.unique_filled_active_symbol(active, channel_id)
        if unique:
            logger.info(
                f"[STAGE 3] Unique active-book bind: '{symbol or '(empty)'}' → '{unique}'"
            )
            return unique
        if str(action or "").upper() == "EXIT_ALL":
            recent = self.most_recent_filled_active_symbol(active, channel_id)
            if recent:
                logger.info(
                    f"[STAGE 3] EXIT_ALL recency bind: unresolved instrument → '{recent}'"
                )
                return recent
        return None

    def _blocked_entry_message(self, signal: TradeSignal) -> str | None:
        """Skip new entries after the IST cutoff or when that F&O segment is disabled."""
        cutoff_reason = Config.new_entry_cutoff_reason()
        if cutoff_reason:
            label = str(signal.trading_symbol or "").strip()
            if not label and signal.legs:
                label = str(getattr(signal.legs[0], "trading_symbol", "") or "").strip()
            if not label:
                label = "signal"
            logger.info(f"[STAGE 3] {cutoff_reason} — skipped {label}.")
            return f"⏭️ {cutoff_reason} — skipped {label}."
        symbols: list[str] = []
        if signal.is_spread:
            for leg in signal.legs or []:
                symbols.append(str(getattr(leg, "trading_symbol", "") or ""))
                symbols.append(str(getattr(leg, "official_symbol", "") or ""))
        else:
            symbols.append(str(signal.trading_symbol or ""))
            symbols.append(str(signal.official_symbol or ""))
        reason = Config.fno_entry_block_reason(*symbols)
        if not reason:
            return None
        label = str(signal.trading_symbol or "").strip()
        if not label and signal.legs:
            label = str(getattr(signal.legs[0], "trading_symbol", "") or "").strip()
        if not label:
            label = "signal"
        logger.info(f"[STAGE 3] {reason} — skipped {label}.")
        return f"⏭️ {reason} — skipped {label}."

    def _unresolved_management_message(self, action: str) -> str:
        active = self._trader._load_active_trades()
        channel = self._current_channel()
        keys = [
            str(k) for k in (active or {}).keys()
            if str(k) and not (channel and is_book_key(str(k)) and channel_id_of(str(k)) not in (0, channel))
        ]
        if not keys:
            return f"⚠️ {action}: no active trade to bind (instrument unresolved)."
        return (
            f"⚠️ {action}: instrument unresolved and {len(keys)} active trades exist "
            f"({', '.join(keys)}); not guessing."
        )
