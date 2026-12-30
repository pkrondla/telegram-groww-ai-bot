"""Admin settings saved beside the database survive a deploy rewrite."""
from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

os.environ.setdefault("TELEGRAM_API_ID", "1")
os.environ.setdefault("TELEGRAM_API_HASH", "x")
os.environ.setdefault("TELEGRAM_SIGNAL_CHAT_IDS", "-100123")
os.environ.setdefault("TELEGRAM_ADMIN_ID", "42")
os.environ.setdefault("OPENAI_API_KEY", "x")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from src.core.config import Config  # noqa: E402
from src.core.env_file import (  # noqa: E402
    apply_account_settings,
    load_account_settings_overrides,
    load_entry_gate_overrides,
    persist_account_enabled,
    persist_account_fixed_lots,
    save_account_settings_from_json,
    save_entry_gates,
)
from src.trading.execution.accounts import parse_accounts_json  # noqa: E402

SECRET = "JBSWY3DPEHPK3PXP"


def _account(**overrides):
    row = {
        "account_id": "acc1",
        "display_name": "Account 1",
        "api_key": "deploy-key",
        "totp_secret": SECRET,
        "enabled": True,
        "account_capital_inr": 100000,
        "source_ip": "10.0.1.10",
        "static_ip": "3.110.1.10",
    }
    row.update(overrides)
    return row


class TestDeploySettings(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = str(Path(self.tmp.name) / "trading_bot.db")
        self._saved = {
            "db": os.environ.get("DB_PATH"),
            "dotenv": os.environ.get("DOTENV_PATH"),
            "json": os.environ.get("GROWW_ACCOUNTS_JSON"),
            "index_fno": os.environ.get("INDEX_FNO_ENABLED"),
            "cutoff": os.environ.get("NEW_ENTRY_CUTOFF_IST"),
            "config_json": Config.GROWW_ACCOUNTS_JSON,
            "config_index_fno": Config.INDEX_FNO_ENABLED,
            "config_cutoff": Config.NEW_ENTRY_CUTOFF_IST,
        }
        os.environ["DB_PATH"] = self.db
        os.environ["DOTENV_PATH"] = str(Path(self.tmp.name) / "missing.env")

    def tearDown(self):
        self.tmp.cleanup()
        for key, env_key in (
            ("db", "DB_PATH"),
            ("dotenv", "DOTENV_PATH"),
            ("json", "GROWW_ACCOUNTS_JSON"),
            ("index_fno", "INDEX_FNO_ENABLED"),
            ("cutoff", "NEW_ENTRY_CUTOFF_IST"),
        ):
            value = self._saved[key]
            if value is None:
                os.environ.pop(env_key, None)
            else:
                os.environ[env_key] = value
        Config.GROWW_ACCOUNTS_JSON = self._saved["config_json"]
        Config.INDEX_FNO_ENABLED = self._saved["config_index_fno"]
        Config.NEW_ENTRY_CUTOFF_IST = self._saved["config_cutoff"]

    def test_saved_lots_survive_a_deploy_json_rewrite(self):
        live = json.dumps([_account(index_order_lots=4, account_capital_inr=250000, enabled=True)])
        save_account_settings_from_json(live, self.db)

        deployed = json.dumps([_account(api_key="new-key", index_order_lots=1, account_capital_inr=100000)])
        merged = json.loads(apply_account_settings(deployed, self.db))[0]
        self.assertEqual(merged["api_key"], "new-key")
        self.assertEqual(merged["index_order_lots"], 4)
        self.assertEqual(merged["account_capital_inr"], 250000)
        self.assertTrue(merged["enabled"])
        parsed = parse_accounts_json(json.dumps([merged]))[0]
        self.assertEqual(parsed.index_order_lots, 4)
        self.assertEqual(parsed.api_key, "new-key")

    def test_cleared_lots_stay_cleared_after_deploy(self):
        save_account_settings_from_json(json.dumps([_account()]), self.db)
        deployed = json.dumps([_account(index_order_lots=3)])
        merged = json.loads(apply_account_settings(deployed, self.db))[0]
        self.assertNotIn("index_order_lots", merged)

    def test_new_github_account_keeps_its_deploy_values(self):
        save_account_settings_from_json(json.dumps([_account(index_order_lots=2)]), self.db)
        deployed = json.dumps(
            [
                _account(),
                _account(
                    account_id="acc2",
                    api_key="tok2",
                    index_order_lots=5,
                    source_ip="10.0.1.11",
                    static_ip="3.110.1.11",
                ),
            ]
        )
        merged = {row["account_id"]: row for row in json.loads(apply_account_settings(deployed, self.db))}
        self.assertEqual(merged["acc1"]["index_order_lots"], 2)
        self.assertEqual(merged["acc2"]["index_order_lots"], 5)
        self.assertEqual(merged["acc2"]["api_key"], "tok2")

    def test_admin_disable_is_restored_after_deploy_json(self):
        raw = json.dumps(
            [
                _account(),
                _account(account_id="acc2", api_key="tok2", source_ip="10.0.1.11", static_ip="3.110.1.11"),
            ]
        )
        persist_account_enabled(raw, "acc2", False)
        os.environ["GROWW_ACCOUNTS_JSON"] = raw
        load_account_settings_overrides(self.db)
        saved = {row["account_id"]: row for row in json.loads(os.environ["GROWW_ACCOUNTS_JSON"])}
        self.assertFalse(saved["acc2"]["enabled"])
        self.assertEqual(saved["acc2"]["api_key"], "tok2")

    def test_persist_lots_writes_the_runtime_file(self):
        raw = json.dumps([_account()])
        persist_account_fixed_lots(raw, "acc1", index_lots=2)
        stored = json.loads((Path(self.tmp.name) / "account_settings.json").read_text(encoding="utf-8"))
        self.assertEqual(stored["accounts"]["acc1"]["index_order_lots"], 2)

    def test_entry_gates_survive_deploy_env(self):
        save_entry_gates(
            index_fno_enabled=False,
            stock_fno_enabled=True,
            cutoff_enabled=True,
            cutoff_ist="14:45",
            fill_deadline_ist="14:50",
            db_path=self.db,
        )
        os.environ["INDEX_FNO_ENABLED"] = "true"
        os.environ["NEW_ENTRY_CUTOFF_IST"] = "15:15"
        load_entry_gate_overrides(self.db)
        self.assertEqual(os.environ["INDEX_FNO_ENABLED"], "false")
        self.assertEqual(os.environ["NEW_ENTRY_CUTOFF_IST"], "14:45")

    def test_cutoff_command_writes_the_gate_file(self):
        previous = (
            Config.NEW_ENTRY_CUTOFF_ENABLED,
            Config.NEW_ENTRY_CUTOFF_IST,
            Config.NEW_ENTRY_FILL_DEADLINE_IST,
            Config.INDEX_FNO_ENABLED,
            Config.STOCK_FNO_ENABLED,
        )
        try:
            Config.set_new_entry_cutoff(cutoff_ist="14:30", fill_deadline_ist="14:40")
            stored = json.loads((Path(self.tmp.name) / "entry_gates.json").read_text(encoding="utf-8"))
            self.assertEqual(stored["new_entry_cutoff_ist"], "14:30")
            self.assertEqual(stored["new_entry_fill_deadline_ist"], "14:40")
        finally:
            (
                Config.NEW_ENTRY_CUTOFF_ENABLED,
                Config.NEW_ENTRY_CUTOFF_IST,
                Config.NEW_ENTRY_FILL_DEADLINE_IST,
                Config.INDEX_FNO_ENABLED,
                Config.STOCK_FNO_ENABLED,
            ) = previous


if __name__ == "__main__":
    unittest.main()
