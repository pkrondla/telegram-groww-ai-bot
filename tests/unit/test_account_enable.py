"""Admin enable/disable of Groww accounts."""
from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

os.environ.setdefault("TELEGRAM_API_ID", "1")
os.environ.setdefault("TELEGRAM_API_HASH", "x")
os.environ.setdefault("TELEGRAM_SIGNAL_CHAT_IDS", "1")
os.environ.setdefault("TELEGRAM_ADMIN_ID", "1")
os.environ.setdefault("OPENAI_API_KEY", "x")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from src.core.config import Config  # noqa: E402
from src.core.env_file import (  # noqa: E402
    persist_account_enabled,
    update_account_enabled_in_json,
)
from src.integrations.telegram.listener import BotListener  # noqa: E402
from src.trading.execution.accounts import parse_accounts_json  # noqa: E402
from src.trading.execution.multi_account_manager import (  # noqa: E402
    MultiAccountExecutionManager,
)

SECRET = "JBSWY3DPEHPK3PXP"


def _account(**overrides):
    row = {
        "account_id": "acc1",
        "display_name": "Account 1",
        "api_key": "tok",
        "totp_secret": SECRET,
        "enabled": True,
        "account_capital_inr": 100000,
        "source_ip": "10.0.1.10",
        "static_ip": "3.110.1.10",
    }
    row.update(overrides)
    return row


class FakeTrader:
    def __init__(self, dry_run=True, **kwargs):
        self.account_id = kwargs["account_id"]
        self.account_capital_inr = float(kwargs.get("account_capital_inr") or 0.0)
        self.execute_orders = not dry_run
        self.dry_run = dry_run

    def _load_pending(self):
        return {}

    def _load_active_trades(self):
        return {}

    def _load_pending_management(self):
        return {}


class FakeEngine:
    def __init__(self, trader):
        self.trader = trader
        self.processed: list[str] = []
        self._paused = False
        self._killed = False

    def process(self, signal):
        self.processed.append(str(getattr(signal, "action", "") or ""))
        return f"ok {getattr(signal, 'action', '')}"

    def pause(self):
        self._paused = True

    def resume(self):
        self._paused = False

    def kill(self):
        self._killed = True

    def is_active(self) -> bool:
        return not self._killed and not self._paused

    @property
    def status(self) -> str:
        if self._killed:
            return "KILLED"
        if self._paused:
            return "PAUSED"
        return "ACTIVE"


class TestAccountEnabledJson(unittest.TestCase):
    def test_disable_one_of_two_accounts(self):
        raw = json.dumps(
            [
                _account(account_id="acc1"),
                _account(
                    account_id="acc2",
                    api_key="tok2",
                    source_ip="10.0.1.11",
                    static_ip="3.110.1.11",
                ),
            ]
        )
        new_json, matched = update_account_enabled_in_json(raw, "ACC2", False)
        self.assertEqual(matched, "acc2")
        saved = {row["account_id"]: row for row in json.loads(new_json)}
        self.assertTrue(saved["acc1"]["enabled"])
        self.assertFalse(saved["acc2"]["enabled"])
        self.assertEqual(saved["acc2"]["source_ip"], "10.0.1.11")

    def test_cannot_disable_last_enabled_account(self):
        raw = json.dumps([_account()])
        with self.assertRaises(ValueError) as ctx:
            update_account_enabled_in_json(raw, "acc1", False)
        self.assertIn("last enabled", str(ctx.exception))

    def test_unknown_account_is_rejected(self):
        raw = json.dumps([_account()])
        with self.assertRaises(ValueError) as ctx:
            update_account_enabled_in_json(raw, "missing", False)
        self.assertIn("Unknown account_id", str(ctx.exception))

    def test_persist_writes_env_file(self):
        raw = json.dumps(
            [
                _account(account_id="acc1"),
                _account(
                    account_id="acc2",
                    api_key="tok2",
                    source_ip="10.0.1.11",
                    static_ip="3.110.1.11",
                ),
            ]
        )
        with tempfile.TemporaryDirectory() as tmp:
            env_path = Path(tmp) / ".env"
            env_path.write_text(f"GROWW_ACCOUNTS_JSON={raw}\n", encoding="utf-8")
            with patch.dict(
                os.environ,
                {"DOTENV_PATH": str(env_path), "DB_PATH": str(Path(tmp) / "trading_bot.db")},
                clear=False,
            ):
                new_json, matched, written = persist_account_enabled(raw, "acc2", False)
            self.assertTrue(written)
            self.assertEqual(matched, "acc2")
            text = env_path.read_text(encoding="utf-8")
            saved_line = next(
                line for line in text.splitlines() if line.startswith("GROWW_ACCOUNTS_JSON=")
            )
            saved_raw = saved_line.split("=", 1)[1]
            if saved_raw.startswith('"') and saved_raw.endswith('"'):
                saved_raw = json.loads(saved_raw)
            saved = {row["account_id"]: row for row in json.loads(saved_raw)}
            self.assertFalse(saved["acc2"]["enabled"])
            self.assertFalse(json.loads(new_json)[1]["enabled"])


class TestAccountAdminCommands(unittest.TestCase):
    def test_account_commands_parse(self):
        parse = BotListener._parse_override
        dummy = object()
        self.assertEqual(parse(dummy, "ACCOUNTS"), "accounts_status")
        self.assertEqual(parse(dummy, "ACCOUNT"), "accounts_status")
        self.assertEqual(
            parse(dummy, "ACCOUNT ENABLE praveen-groww"),
            "account_enable:PRAVEEN-GROWW",
        )
        self.assertEqual(
            parse(dummy, "account disable supraja-groww"),
            "account_disable:SUPRAJA-GROWW",
        )
        self.assertEqual(parse(dummy, "ACCOUNT ON acc1"), "account_enable:ACC1")
        self.assertEqual(parse(dummy, "/account off acc2"), "account_disable:ACC2")


class TestAccountRuntimeToggle(unittest.TestCase):
    def setUp(self):
        self._old_json = Config.GROWW_ACCOUNTS_JSON
        self.raw = json.dumps(
            [
                _account(account_id="acc1"),
                _account(
                    account_id="acc2",
                    api_key="tok2",
                    source_ip="10.0.1.11",
                    static_ip="3.110.1.11",
                ),
            ]
        )
        Config.GROWW_ACCOUNTS_JSON = self.raw
        os.environ["GROWW_ACCOUNTS_JSON"] = self.raw
        self.tmp = tempfile.TemporaryDirectory()
        self.env_path = Path(self.tmp.name) / ".env"
        self.env_path.write_text(f"GROWW_ACCOUNTS_JSON={self.raw}\n", encoding="utf-8")
        self.env_patch = patch.dict(
            os.environ,
            {
                "DOTENV_PATH": str(self.env_path),
                "DB_PATH": str(Path(self.tmp.name) / "trading_bot.db"),
            },
            clear=False,
        )
        self.env_patch.start()
        self.trader_patch = patch(
            "src.trading.execution.multi_account_manager.Trader",
            FakeTrader,
        )
        self.engine_patch = patch(
            "src.trading.execution.multi_account_manager.StateEngine",
            FakeEngine,
        )
        self.db_has = patch(
            "src.trading.execution.multi_account_manager.db.has_execution",
            return_value=False,
        )
        self.db_record = patch(
            "src.trading.execution.multi_account_manager.db.record_execution",
        )
        self.trader_patch.start()
        self.engine_patch.start()
        self.db_has.start()
        self.db_record.start()
        self.manager = MultiAccountExecutionManager(parse_accounts_json(self.raw))

    def tearDown(self):
        self.db_record.stop()
        self.db_has.stop()
        self.engine_patch.stop()
        self.trader_patch.stop()
        self.env_patch.stop()
        self.tmp.cleanup()
        Config.GROWW_ACCOUNTS_JSON = self._old_json

    def test_disable_skips_new_buy_and_keeps_exit(self):
        msg = self.manager.set_account_enabled("acc2", False)
        self.assertIn("disabled", msg)
        self.assertNotIn("acc2", self.manager.enabled_runtimes())
        self.assertIn("acc2", self.manager.runtimes())

        buy = SimpleNamespace(action="BUY")
        buy_out = self.manager.process_signal(buy)
        self.assertIn("disabled", buy_out["acc2"])
        self.assertEqual(self.manager.runtimes()["acc2"].state_engine.processed, [])
        self.assertEqual(self.manager.runtimes()["acc1"].state_engine.processed, ["BUY"])

        exit_sig = SimpleNamespace(action="EXIT_ALL")
        exit_out = self.manager.process_signal(exit_sig)
        self.assertEqual(exit_out["acc2"], "ok EXIT_ALL")
        self.assertEqual(
            self.manager.runtimes()["acc2"].state_engine.processed,
            ["EXIT_ALL"],
        )

    def test_enable_loads_account_disabled_at_startup(self):
        raw = json.dumps(
            [
                _account(account_id="acc1"),
                _account(
                    account_id="acc2",
                    api_key="tok2",
                    enabled=False,
                    source_ip="10.0.1.11",
                    static_ip="3.110.1.11",
                ),
            ]
        )
        Config.GROWW_ACCOUNTS_JSON = raw
        manager = MultiAccountExecutionManager(parse_accounts_json(raw))
        self.assertNotIn("acc2", manager.runtimes())
        msg = manager.set_account_enabled("ACC2", True)
        self.assertIn("enabled", msg)
        self.assertIn("acc2", manager.enabled_runtimes())
        saved = {row["account_id"]: row for row in json.loads(Config.GROWW_ACCOUNTS_JSON)}
        self.assertTrue(saved["acc2"]["enabled"])

    def test_enable_requires_unique_ips_for_two_accounts(self):
        raw = json.dumps(
            [
                _account(account_id="acc1", source_ip="", static_ip=""),
                _account(
                    account_id="acc2",
                    api_key="tok2",
                    enabled=False,
                    source_ip="",
                    static_ip="",
                ),
            ]
        )
        Config.GROWW_ACCOUNTS_JSON = raw
        manager = MultiAccountExecutionManager(parse_accounts_json(raw))
        with self.assertRaises(ValueError) as ctx:
            manager.set_account_enabled("acc2", True)
        self.assertIn("source_ip", str(ctx.exception))
        self.assertNotIn("acc2", manager.runtimes())
        saved = {row["account_id"]: row for row in json.loads(Config.GROWW_ACCOUNTS_JSON)}
        self.assertFalse(saved["acc2"]["enabled"])
