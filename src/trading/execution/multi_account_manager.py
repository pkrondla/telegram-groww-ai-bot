from __future__ import annotations

import copy
from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor, as_completed

from src.trading.execution.accounts import AccountConfig, parse_accounts_json
from src.core.config import Config
from src.core import env_file
from src.persistence.db import db
from src.core.logger import logger
from src.core.metrics import metrics
from src.trading.state.state_engine import StateEngine
from src.trading.execution.trader import Trader


@dataclass
class AccountRuntime:
    config: AccountConfig
    trader: Trader
    state_engine: StateEngine


_ENTRY_ACTIONS = {"BUY", "SELL", "SPREAD", "EXTEND_RANGE"}


class MultiAccountExecutionManager:
    def __init__(self, accounts: list[AccountConfig]):
        self._accounts: dict[str, AccountConfig] = {acc.account_id: acc for acc in accounts}
        self._runtimes: dict[str, AccountRuntime] = {}
        for acc in accounts:
            if not acc.enabled:
                continue
            self._runtimes[acc.account_id] = self._build_runtime(acc)
        if not self._runtimes:
            raise ValueError("No enabled Groww accounts configured.")

    def _build_runtime(self, acc: AccountConfig) -> AccountRuntime:
        eff_dry_run = Config.DRY_RUN if acc.dry_run is None else bool(acc.dry_run)
        trader = Trader(
            dry_run=eff_dry_run,
            account_id=acc.account_id,
            account_name=acc.display_name,
            api_key=acc.api_key,
            totp_secret=acc.totp_secret,
            account_capital_inr=acc.account_capital_inr,
            index_order_lots=acc.index_order_lots,
            stock_order_lots=acc.stock_order_lots,
            source_ip=acc.source_ip,
            static_ip=acc.static_ip,
        )
        return AccountRuntime(
            config=acc,
            trader=trader,
            state_engine=StateEngine(trader),
        )

    def runtimes(self) -> dict[str, AccountRuntime]:
        return dict(self._runtimes)

    def enabled_runtimes(self) -> dict[str, AccountRuntime]:
        return {
            account_id: rt
            for account_id, rt in self._runtimes.items()
            if rt.config.enabled
        }

    def _find_account(self, account_id: str) -> AccountConfig:
        target = str(account_id or "").strip().lower()
        for acc in self._accounts.values():
            if acc.account_id.lower() == target:
                return acc
        raise ValueError(f"Unknown account_id '{account_id}'.")

    # ------------------------------------------------------------------
    # Global control (applies to all accounts)
    # ------------------------------------------------------------------

    def pause_all(self) -> None:
        for rt in self._runtimes.values():
            rt.state_engine.pause()

    def resume_all(self) -> None:
        for rt in self._runtimes.values():
            rt.state_engine.resume()

    def kill_all(self) -> None:
        for rt in self._runtimes.values():
            rt.state_engine.kill()

    def any_active(self) -> bool:
        return any(rt.state_engine.is_active() for rt in self._runtimes.values())

    def status_summary(self) -> str:
        # Derive a single global status: KILLED > PAUSED > ACTIVE
        statuses = {rt.state_engine.status for rt in self._runtimes.values()}
        if "KILLED" in statuses:
            return "KILLED"
        if "PAUSED" in statuses:
            return "PAUSED"
        return "ACTIVE"

    def investment_summary(self) -> str:
        lines = ["Account investment (account_capital_inr)"]
        for account_id, rt in sorted(self._runtimes.items()):
            cap = float(rt.trader.account_capital_inr or 0.0)
            per_trade = cap * float(Config.RISK_PCT_PER_TRADE)
            portfolio = cap * float(Config.MAX_TOTAL_OPEN_RISK_PCT)
            lines.append(
                f"[{account_id}] {rt.config.display_name}\n"
                f"  capital: INR {cap:,.0f}\n"
                f"  per-trade budget: INR {per_trade:,.0f} "
                f"({float(Config.RISK_PCT_PER_TRADE):.2%})\n"
                f"  portfolio budget: INR {portfolio:,.0f} "
                f"({float(Config.MAX_TOTAL_OPEN_RISK_PCT):.2%})"
            )
        lines.append(
            "\nUpdate with INVESTMENT <AMOUNT> (all accounts) or "
            "INVESTMENT <ACCOUNT_ID> <AMOUNT>."
        )
        return "\n\n".join(lines)

    def update_investment(
        self,
        capital_inr: float,
        account_id: str | None = None,
    ) -> str:
        new_json, changed_ids, env_file_written = env_file.persist_account_capital(
            Config.GROWW_ACCOUNTS_JSON,
            capital_inr,
            account_id,
        )
        Config.GROWW_ACCOUNTS_JSON = new_json
        cap = max(0.0, float(capital_inr))
        targets = {aid.lower() for aid in changed_ids}
        for aid, acc in self._accounts.items():
            if aid.lower() in targets:
                acc.account_capital_inr = cap
        for aid, rt in self._runtimes.items():
            if aid.lower() in targets:
                rt.config.account_capital_inr = cap
                rt.trader.account_capital_inr = cap

        scope = account_id or "all accounts"
        persist_note = (
            f"Saved to {env_file.dotenv_path()}."
            if env_file_written
            else f"No .env file at {env_file.dotenv_path()} — applied for this process only."
        )
        changed_text = ", ".join(changed_ids)
        return (
            "Investment updated\n"
            f"Scope: {scope}\n"
            f"New capital: INR {cap:,.0f}\n"
            f"Accounts: {changed_text}\n"
            f"{persist_note}\n"
            "Applies immediately to risk-based sizing for new entries."
        )

    def _effective_fixed_lots(self, acc: AccountConfig, *, is_index: bool) -> tuple[int, bool]:
        override = acc.index_order_lots if is_index else acc.stock_order_lots
        default = (
            int(Config.INDEX_ORDER_LOTS_COUNT)
            if is_index
            else int(Config.STOCK_ORDER_LOTS_COUNT)
        )
        cap = int(Config.INDEX_MAX_LOTS if is_index else Config.STOCK_MAX_LOTS)
        if override is None:
            return max(1, default), False
        return min(cap, max(1, int(override))), True

    def _fixed_lots_line(self, acc: AccountConfig) -> str:
        index_lots, index_override = self._effective_fixed_lots(acc, is_index=True)
        stock_lots, stock_override = self._effective_fixed_lots(acc, is_index=False)
        state = "ENABLED" if acc.enabled else "DISABLED"
        return (
            f"[{acc.account_id}] {acc.display_name} | {state}\n"
            f"  index: {index_lots} ({'override' if index_override else 'default'})\n"
            f"  stock: {stock_lots} ({'override' if stock_override else 'default'})"
        )

    def accounts_with_fixed_lot_overrides(self) -> list[str]:
        return [
            acc.account_id
            for acc in self._accounts.values()
            if acc.index_order_lots is not None or acc.stock_order_lots is not None
        ]

    def fixed_lots_summary(self, account_id: str | None = None) -> str:
        lines = [
            "Per-account fixed lots",
            (
                f"Defaults: index {int(Config.INDEX_ORDER_LOTS_COUNT)} "
                f"(max {int(Config.INDEX_MAX_LOTS)}), "
                f"stock {int(Config.STOCK_ORDER_LOTS_COUNT)} "
                f"(max {int(Config.STOCK_MAX_LOTS)})"
            ),
        ]
        if account_id:
            acc = self._find_account(account_id)
            lines.append(self._fixed_lots_line(acc))
        else:
            for acc in self._accounts.values():
                lines.append(self._fixed_lots_line(acc))
        lines.append(
            "\nAccounts without an override use the defaults.\n"
            "Set with SIZING <ACCOUNT_ID> INDEX|STOCK LOTS <n> or "
            "SIZING <ACCOUNT_ID> LOTS <n>.\n"
            "Clear with SIZING <ACCOUNT_ID> INDEX|STOCK LOTS DEFAULT or "
            "SIZING <ACCOUNT_ID> LOTS DEFAULT."
        )
        return "\n".join(lines)

    def update_fixed_lots(
        self,
        account_id: str,
        *,
        index: int | None = None,
        stock: int | None = None,
        clear_index: bool = False,
        clear_stock: bool = False,
    ) -> str:
        if index is None and stock is None and not clear_index and not clear_stock:
            raise ValueError("No fixed lot count to update.")

        errors: list[str] = []
        parsed_index = None
        parsed_stock = None
        if index is not None and not clear_index:
            parsed_index = env_file.parse_fixed_lots(index, cap=int(Config.INDEX_MAX_LOTS))
            if parsed_index is None:
                errors.append(
                    f"Index fixed lots must be a whole number from 1 to {int(Config.INDEX_MAX_LOTS)}."
                )
        if stock is not None and not clear_stock:
            parsed_stock = env_file.parse_fixed_lots(stock, cap=int(Config.STOCK_MAX_LOTS))
            if parsed_stock is None:
                errors.append(
                    f"Stock fixed lots must be a whole number from 1 to {int(Config.STOCK_MAX_LOTS)}."
                )
        if errors:
            raise ValueError(" ".join(errors))

        new_json, matched_id, env_file_written = env_file.persist_account_fixed_lots(
            Config.GROWW_ACCOUNTS_JSON,
            account_id,
            index_lots=parsed_index,
            stock_lots=parsed_stock,
            clear_index=clear_index,
            clear_stock=clear_stock,
        )
        Config.GROWW_ACCOUNTS_JSON = new_json
        parsed = {item.account_id: item for item in parse_accounts_json(new_json)}
        updated = parsed[matched_id]
        self._accounts[matched_id] = updated
        runtime = self._runtimes.get(matched_id)
        if runtime is not None:
            runtime.config = updated
            runtime.trader.index_order_lots = updated.index_order_lots
            runtime.trader.stock_order_lots = updated.stock_order_lots

        persist_note = (
            f"Saved to {env_file.dotenv_path()}."
            if env_file_written
            else f"No .env file at {env_file.dotenv_path()} — applied for this process only."
        )
        return (
            "Account fixed lots\n"
            f"{self._fixed_lots_line(updated)}\n\n"
            f"{persist_note} Applies immediately for new entries and on restart.\n"
            "Open trades and queued orders keep their current quantity.\n"
            "A later CD deploy rewrites .env from GROWW_ACCOUNTS_JSON, so keep the "
            "same per-account lots in that GitHub variable if they should survive."
        )

    def accounts_summary(self) -> str:
        lines = ["Groww accounts"]
        for acc in self._accounts.values():
            loaded = acc.account_id in self._runtimes
            state = "ENABLED" if acc.enabled else "DISABLED"
            runtime_note = "loaded" if loaded else "not loaded"
            lines.append(
                f"[{acc.account_id}] {acc.display_name} | {state} | {runtime_note}"
            )
        lines.append(
            "\nUse ACCOUNT ENABLE <ACCOUNT_ID> or ACCOUNT DISABLE <ACCOUNT_ID>."
        )
        return "\n".join(lines)

    def configured_accounts(self) -> list[AccountConfig]:
        return list(self._accounts.values())

    def set_account_enabled(self, account_id: str, enabled: bool) -> str:
        acc = self._find_account(account_id)
        if bool(acc.enabled) == bool(enabled):
            state = "enabled" if enabled else "disabled"
            return f"[{acc.account_id}] is already {state}."

        proposed_json, matched_id = env_file.update_account_enabled_in_json(
            Config.GROWW_ACCOUNTS_JSON,
            acc.account_id,
            enabled,
        )
        parsed = {item.account_id: item for item in parse_accounts_json(proposed_json)}
        updated = parsed[matched_id]
        if enabled:
            if not str(updated.api_key or "").strip() or not str(updated.totp_secret or "").strip():
                raise ValueError(
                    f"Account '{updated.account_id}' is missing api_key or totp_secret."
                )

        prior_status = self.status_summary()
        new_json, matched_id, env_file_written = env_file.persist_account_enabled(
            Config.GROWW_ACCOUNTS_JSON,
            acc.account_id,
            enabled,
        )
        Config.GROWW_ACCOUNTS_JSON = new_json
        self._accounts[updated.account_id] = updated

        if enabled:
            if updated.account_id not in self._runtimes:
                runtime = self._build_runtime(updated)
                if prior_status == "KILLED":
                    runtime.state_engine.kill()
                elif prior_status == "PAUSED":
                    runtime.state_engine.pause()
                self._runtimes[updated.account_id] = runtime
            else:
                self._runtimes[updated.account_id].config = updated
        else:
            if updated.account_id in self._runtimes:
                self._runtimes[updated.account_id].config = updated

        persist_note = (
            f"Saved to {env_file.dotenv_path()}."
            if env_file_written
            else f"No .env file at {env_file.dotenv_path()} — applied for this process only."
        )
        if enabled:
            action = (
                f"[{acc.account_id}] enabled. New signals will be traded on this account."
            )
        else:
            action = (
                f"[{acc.account_id}] disabled. New entries are skipped. "
                "Open trades on this account are still managed."
            )
        return f"{action}\n{persist_note}"

    def channel_has_open_or_pending(self, channel_id: int) -> bool:
        return any(
            rt.trader.channel_has_open_or_pending(channel_id)
            for rt in self._runtimes.values()
        )

    def process_signal(self, signal, *, signal_id: str = "") -> dict[str, str]:
        """
        Fan-out one parsed signal to all enabled account state engines.
        Returns account_id -> result text.
        """
        out: dict[str, str] = {}
        max_workers = max(1, min(4, len(self._runtimes)))
        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futures = {}
            for account_id, rt in self._runtimes.items():
                action = str(getattr(signal, "action", "") or "").upper()
                if not rt.config.enabled and action in _ENTRY_ACTIONS:
                    out[account_id] = (
                        f"⏭️ [{account_id}] disabled — skipped new {action or 'entry'}."
                    )
                    continue
                if signal_id and action and db.has_execution(signal_id, account_id, action):
                    metrics.increment_labeled("signals_deduped", label=account_id)
                    out[account_id] = f"↩️ Duplicate suppressed for {action} ({signal_id})."
                    continue
                sig_copy = copy.deepcopy(signal)
                futures[pool.submit(rt.state_engine.process, sig_copy)] = (account_id, action)
            for fut in as_completed(futures):
                account_id, action = futures[fut]
                try:
                    res = fut.result() or "No action."
                    metrics.increment_labeled("signals_processed", label=account_id)
                except Exception as e:
                    logger.error("Account %s processing failed: %s", account_id, e, exc_info=True)
                    metrics.increment_labeled("signals_failed", label=account_id)
                    res = f"❌ Execution error: {e}"
                out[account_id] = str(res)
                if signal_id and action and not str(res).startswith("↩️ Duplicate suppressed"):
                    db.record_execution(signal_id, account_id, action)
        return out

    def check_connections(self) -> dict[str, tuple[bool, bool]]:
        out: dict[str, tuple[bool, bool]] = {}
        for account_id, rt in self._runtimes.items():
            conn = rt.trader.check_connection(log_fail=True)
            trading = rt.trader.check_trading_access(log_fail=True) if conn else False
            out[account_id] = (bool(conn), bool(trading))
        return out
