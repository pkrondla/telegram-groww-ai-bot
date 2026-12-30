"""Admin commands that change fixed-mode lot counts."""
from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

os.environ.setdefault("TELEGRAM_API_ID", "1")
os.environ.setdefault("TELEGRAM_API_HASH", "x")
os.environ.setdefault("TELEGRAM_SIGNAL_CHAT_IDS", "-100123")
os.environ.setdefault("TELEGRAM_ADMIN_ID", "42")
os.environ.setdefault("OPENAI_API_KEY", "x")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from src.core.config import Config  # noqa: E402
from src.core.env_file import (  # noqa: E402
    load_fixed_lots_overrides,
    parse_fixed_lots,
    persist_account_fixed_lots,
    update_account_fixed_lots_in_json,
)
from src.integrations.telegram.listener import BotListener  # noqa: E402
from src.trading.execution.accounts import parse_accounts_json  # noqa: E402
from src.trading.execution.multi_account_manager import (  # noqa: E402
    MultiAccountExecutionManager,
)
from src.trading.execution.trader import Trader  # noqa: E402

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
        self.index_order_lots = kwargs.get("index_order_lots")
        self.stock_order_lots = kwargs.get("stock_order_lots")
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


class TestFixedLotsParsing(unittest.TestCase):
    def test_parse_accepts_whole_lots_inside_the_cap(self):
        self.assertEqual(parse_fixed_lots(2, cap=15), 2)
        self.assertEqual(parse_fixed_lots("10", cap=10), 10)
        self.assertEqual(parse_fixed_lots(1.0, cap=15), 1)

    def test_parse_rejects_out_of_range_and_fractions(self):
        self.assertIsNone(parse_fixed_lots(0, cap=15))
        self.assertIsNone(parse_fixed_lots(16, cap=15))
        self.assertIsNone(parse_fixed_lots(1.5, cap=15))
        self.assertIsNone(parse_fixed_lots("2.0", cap=15))
        self.assertIsNone(parse_fixed_lots(True, cap=15))
        self.assertIsNone(parse_fixed_lots(None, cap=15))


class TestFixedLotsCommands(unittest.TestCase):
    def test_sizing_lots_commands_parse(self):
        parse = BotListener._parse_override
        dummy = object()
        self.assertEqual(parse(dummy, "SIZING"), "sizing_status")
        self.assertEqual(parse(dummy, "SIZING INDEX LOTS 2"), "sizing_lots:index:2")
        self.assertEqual(parse(dummy, "sizing stock lots 4"), "sizing_lots:stock:4")
        self.assertEqual(parse(dummy, "/sizing lots 3"), "sizing_lots:all:3")
        self.assertEqual(parse(dummy, "POSITION SIZING INDEX LOTS 1"), "sizing_lots:index:1")
        self.assertEqual(parse(dummy, "SIZING INDEX FIXED"), "sizing_index_fixed")
        self.assertEqual(parse(dummy, "SIZING RISK"), "sizing_all_risk")
        self.assertEqual(
            parse(dummy, "SIZING acc1 INDEX LOTS 2"),
            "sizing_acct_lots:ACC1:index:2",
        )
        self.assertEqual(
            parse(dummy, "sizing supraja-groww stock lots 4"),
            "sizing_acct_lots:SUPRAJA-GROWW:stock:4",
        )
        self.assertEqual(
            parse(dummy, "SIZING acc1 LOTS 3"),
            "sizing_acct_lots:ACC1:all:3",
        )
        self.assertEqual(
            parse(dummy, "SIZING acc1 INDEX LOTS DEFAULT"),
            "sizing_acct_lots:ACC1:index:DEFAULT",
        )
        self.assertEqual(
            parse(dummy, "/sizing acc1 lots default"),
            "sizing_acct_lots:ACC1:all:DEFAULT",
        )
        self.assertIsNone(parse(dummy, "SIZING LOTS"))
        self.assertIsNone(parse(dummy, "SIZING INDEX LOTS"))
        self.assertIsNone(parse(dummy, "SIZING LOTS 1.5"))
        self.assertIsNone(parse(dummy, "SIZING INDEX LOTS DEFAULT"))

    def test_status_includes_fixed_lots(self):
        text = BotListener._sizing_status_text()
        self.assertIn(f"fixed lots {int(Config.INDEX_ORDER_LOTS_COUNT)}", text)
        self.assertIn(f"max {int(Config.INDEX_MAX_LOTS)}", text)
        self.assertIn("SIZING LOTS <n>", text)
        self.assertIn("SIZING <ACCOUNT_ID> LOTS <n>", text)
        self.assertIn("resets on restart", BotListener._sizing_mode_note())


class TestSetFixedLots(unittest.TestCase):
    def setUp(self):
        self._saved = {
            "index": Config.INDEX_ORDER_LOTS_COUNT,
            "stock": Config.STOCK_ORDER_LOTS_COUNT,
            "index_max": Config.INDEX_MAX_LOTS,
            "stock_max": Config.STOCK_MAX_LOTS,
            "index_mode": Config.INDEX_POSITION_SIZING_MODE,
            "env_index": os.environ.get("INDEX_ORDER_LOTS_COUNT"),
            "env_stock": os.environ.get("STOCK_ORDER_LOTS_COUNT"),
            "env_index_max": os.environ.get("INDEX_MAX_LOTS"),
            "env_stock_max": os.environ.get("STOCK_MAX_LOTS"),
            "db": os.environ.get("DB_PATH"),
            "dotenv": os.environ.get("DOTENV_PATH"),
        }
        Config.INDEX_MAX_LOTS = 15
        Config.STOCK_MAX_LOTS = 10
        Config.INDEX_ORDER_LOTS_COUNT = 1
        Config.STOCK_ORDER_LOTS_COUNT = 1
        os.environ["INDEX_MAX_LOTS"] = "15"
        os.environ["STOCK_MAX_LOTS"] = "10"
        os.environ["INDEX_ORDER_LOTS_COUNT"] = "1"
        os.environ["STOCK_ORDER_LOTS_COUNT"] = "1"

    def tearDown(self):
        Config.INDEX_ORDER_LOTS_COUNT = self._saved["index"]
        Config.STOCK_ORDER_LOTS_COUNT = self._saved["stock"]
        Config.INDEX_MAX_LOTS = self._saved["index_max"]
        Config.STOCK_MAX_LOTS = self._saved["stock_max"]
        Config.INDEX_POSITION_SIZING_MODE = self._saved["index_mode"]
        self._restore_env("INDEX_ORDER_LOTS_COUNT", self._saved["env_index"])
        self._restore_env("STOCK_ORDER_LOTS_COUNT", self._saved["env_stock"])
        self._restore_env("INDEX_MAX_LOTS", self._saved["env_index_max"])
        self._restore_env("STOCK_MAX_LOTS", self._saved["env_stock_max"])
        self._restore_env("DB_PATH", self._saved["db"])
        self._restore_env("DOTENV_PATH", self._saved["dotenv"])

    @staticmethod
    def _restore_env(key: str, value: str | None):
        if value is None:
            os.environ.pop(key, None)
        else:
            os.environ[key] = value

    def test_updates_memory_dotenv_and_runtime_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            env_path = Path(tmp) / ".env"
            env_path.write_text(
                "INDEX_ORDER_LOTS_COUNT=1\nSTOCK_ORDER_LOTS_COUNT=1\n",
                encoding="utf-8",
            )
            os.environ["DOTENV_PATH"] = str(env_path)
            os.environ["DB_PATH"] = str(Path(tmp) / "trading_bot.db")

            note = Config.set_fixed_lots(index=2)
            self.assertEqual(Config.INDEX_ORDER_LOTS_COUNT, 2)
            self.assertEqual(Config.STOCK_ORDER_LOTS_COUNT, 1)
            self.assertEqual(os.environ["INDEX_ORDER_LOTS_COUNT"], "2")
            self.assertIn("fixed_lots.json", note)
            self.assertIn(".env", note)
            text = env_path.read_text(encoding="utf-8")
            self.assertIn("INDEX_ORDER_LOTS_COUNT=2", text)
            self.assertIn("STOCK_ORDER_LOTS_COUNT=1", text)
            stored = json.loads((Path(tmp) / "fixed_lots.json").read_text(encoding="utf-8"))
            self.assertEqual(stored["index_order_lots"], 2)
            self.assertEqual(stored["stock_order_lots"], 1)

            os.environ["INDEX_ORDER_LOTS_COUNT"] = "1"
            load_fixed_lots_overrides(os.environ["DB_PATH"])
            self.assertEqual(os.environ["INDEX_ORDER_LOTS_COUNT"], "2")

            Config.INDEX_POSITION_SIZING_MODE = "fixed"
            trader = Trader.__new__(Trader)
            qty = trader._compute_order_quantity(
                {"action": "BUY", "official_symbol": "NIFTY", "stock": "NIFTY"},
                {"lot_size": 75},
            )
            self.assertEqual(qty, 150)

    def test_both_segments_reject_when_one_exceeds_its_max(self):
        with tempfile.TemporaryDirectory() as tmp:
            os.environ["DOTENV_PATH"] = str(Path(tmp) / "missing.env")
            os.environ["DB_PATH"] = str(Path(tmp) / "trading_bot.db")
            with self.assertRaises(ValueError) as caught:
                Config.set_fixed_lots(index=12, stock=12)
            self.assertIn("Stock fixed lots", str(caught.exception))
            self.assertEqual(Config.INDEX_ORDER_LOTS_COUNT, 1)
            self.assertEqual(Config.STOCK_ORDER_LOTS_COUNT, 1)
            self.assertFalse((Path(tmp) / "fixed_lots.json").exists())

    def test_runtime_file_ignores_values_above_the_current_max(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "trading_bot.db")
            path = Path(tmp) / "fixed_lots.json"
            path.write_text(
                json.dumps({"index_order_lots": 50, "stock_order_lots": 3}) + "\n",
                encoding="utf-8",
            )
            os.environ["INDEX_ORDER_LOTS_COUNT"] = "1"
            os.environ["STOCK_ORDER_LOTS_COUNT"] = "1"
            load_fixed_lots_overrides(db)
            self.assertEqual(os.environ["INDEX_ORDER_LOTS_COUNT"], "1")
            self.assertEqual(os.environ["STOCK_ORDER_LOTS_COUNT"], "3")

    def test_missing_dotenv_still_writes_the_runtime_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            os.environ["DOTENV_PATH"] = str(Path(tmp) / "missing.env")
            os.environ["DB_PATH"] = str(Path(tmp) / "trading_bot.db")
            note = Config.set_fixed_lots(index=3, stock=4)
            self.assertIn("fixed_lots.json", note)
            self.assertNotIn(".env", note)
            stored = json.loads((Path(tmp) / "fixed_lots.json").read_text(encoding="utf-8"))
            self.assertEqual(stored["index_order_lots"], 3)
            self.assertEqual(stored["stock_order_lots"], 4)


class TestAccountFixedLotsParse(unittest.TestCase):
    def test_optional_lots_are_parsed(self):
        raw = json.dumps([_account(index_order_lots=2, stock_order_lots="3")])
        acc = parse_accounts_json(raw)[0]
        self.assertEqual(acc.index_order_lots, 2)
        self.assertEqual(acc.stock_order_lots, 3)

    def test_missing_lots_stay_unset(self):
        acc = parse_accounts_json(json.dumps([_account()]))[0]
        self.assertIsNone(acc.index_order_lots)
        self.assertIsNone(acc.stock_order_lots)

    def test_invalid_lots_are_rejected(self):
        raw = json.dumps([_account(index_order_lots=0)])
        with self.assertRaises(ValueError) as ctx:
            parse_accounts_json(raw)
        self.assertIn("index_order_lots", str(ctx.exception))


class TestAccountFixedLotSizing(unittest.TestCase):
    def setUp(self):
        self._saved = {
            "index": Config.INDEX_ORDER_LOTS_COUNT,
            "stock": Config.STOCK_ORDER_LOTS_COUNT,
            "index_max": Config.INDEX_MAX_LOTS,
            "stock_max": Config.STOCK_MAX_LOTS,
            "index_mode": Config.INDEX_POSITION_SIZING_MODE,
            "stock_mode": Config.STOCK_POSITION_SIZING_MODE,
            "fallback": Config.RISK_MODE_ON_ZERO_LOTS,
        }
        Config.INDEX_ORDER_LOTS_COUNT = 1
        Config.STOCK_ORDER_LOTS_COUNT = 1
        Config.INDEX_MAX_LOTS = 15
        Config.STOCK_MAX_LOTS = 10
        Config.INDEX_POSITION_SIZING_MODE = "fixed"
        Config.STOCK_POSITION_SIZING_MODE = "fixed"
        Config.RISK_MODE_ON_ZERO_LOTS = "fixed"
        self.trader = Trader.__new__(Trader)
        self.trader.index_order_lots = None
        self.trader.stock_order_lots = None
        self.trader.account_capital_inr = 100000

    def tearDown(self):
        Config.INDEX_ORDER_LOTS_COUNT = self._saved["index"]
        Config.STOCK_ORDER_LOTS_COUNT = self._saved["stock"]
        Config.INDEX_MAX_LOTS = self._saved["index_max"]
        Config.STOCK_MAX_LOTS = self._saved["stock_max"]
        Config.INDEX_POSITION_SIZING_MODE = self._saved["index_mode"]
        Config.STOCK_POSITION_SIZING_MODE = self._saved["stock_mode"]
        Config.RISK_MODE_ON_ZERO_LOTS = self._saved["fallback"]

    def test_account_override_wins_over_global_default(self):
        self.trader.index_order_lots = 3
        qty = self.trader._compute_order_quantity(
            {"action": "BUY", "official_symbol": "NIFTY", "stock": "NIFTY"},
            {"lot_size": 65},
        )
        self.assertEqual(qty, 195)

    def test_missing_override_uses_global_default(self):
        Config.STOCK_ORDER_LOTS_COUNT = 2
        qty = self.trader._compute_order_quantity(
            {"action": "BUY", "official_symbol": "RELIANCE", "stock": "RELIANCE"},
            {"lot_size": 250},
        )
        self.assertEqual(qty, 500)

    def test_risk_fallback_uses_account_fixed_lots(self):
        Config.INDEX_POSITION_SIZING_MODE = "risk"
        self.trader.index_order_lots = 4
        trade = {
            "action": "BUY",
            "official_symbol": "NIFTY",
            "stock": "NIFTY",
            "stop_loss": 0,
        }
        qty = self.trader._compute_order_quantity(trade, {"lot_size": 65})
        self.assertEqual(trade["sizing_mode_used"], "fixed_fallback")
        self.assertEqual(qty, 260)

    def test_override_is_capped_at_segment_max(self):
        self.trader.index_order_lots = 40
        qty = self.trader._compute_order_quantity(
            {"action": "BUY", "official_symbol": "NIFTY", "stock": "NIFTY"},
            {"lot_size": 65},
        )
        self.assertEqual(qty, 15 * 65)


class TestAccountFixedLotsAdmin(unittest.TestCase):
    def setUp(self):
        self._saved = {
            "json": Config.GROWW_ACCOUNTS_JSON,
            "index": Config.INDEX_ORDER_LOTS_COUNT,
            "stock": Config.STOCK_ORDER_LOTS_COUNT,
            "index_max": Config.INDEX_MAX_LOTS,
            "stock_max": Config.STOCK_MAX_LOTS,
            "env_json": os.environ.get("GROWW_ACCOUNTS_JSON"),
            "dotenv": os.environ.get("DOTENV_PATH"),
        }
        Config.INDEX_ORDER_LOTS_COUNT = 1
        Config.STOCK_ORDER_LOTS_COUNT = 1
        Config.INDEX_MAX_LOTS = 15
        Config.STOCK_MAX_LOTS = 10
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
        self.trader_patch.start()
        self.engine_patch.start()
        self.manager = MultiAccountExecutionManager(parse_accounts_json(self.raw))

    def tearDown(self):
        self.engine_patch.stop()
        self.trader_patch.stop()
        self.env_patch.stop()
        self.tmp.cleanup()
        Config.GROWW_ACCOUNTS_JSON = self._saved["json"]
        Config.INDEX_ORDER_LOTS_COUNT = self._saved["index"]
        Config.STOCK_ORDER_LOTS_COUNT = self._saved["stock"]
        Config.INDEX_MAX_LOTS = self._saved["index_max"]
        Config.STOCK_MAX_LOTS = self._saved["stock_max"]
        if self._saved["env_json"] is None:
            os.environ.pop("GROWW_ACCOUNTS_JSON", None)
        else:
            os.environ["GROWW_ACCOUNTS_JSON"] = self._saved["env_json"]
        if self._saved["dotenv"] is None:
            os.environ.pop("DOTENV_PATH", None)
        else:
            os.environ["DOTENV_PATH"] = self._saved["dotenv"]

    def test_json_update_sets_and_clears_overrides(self):
        new_json, matched = update_account_fixed_lots_in_json(
            self.raw,
            "ACC2",
            index_lots=2,
            stock_lots=3,
        )
        self.assertEqual(matched, "acc2")
        saved = {row["account_id"]: row for row in json.loads(new_json)}
        self.assertEqual(saved["acc2"]["index_order_lots"], 2)
        self.assertEqual(saved["acc2"]["stock_order_lots"], 3)
        self.assertNotIn("index_order_lots", saved["acc1"])

        cleared, _ = update_account_fixed_lots_in_json(
            new_json,
            "acc2",
            clear_index=True,
            clear_stock=True,
        )
        saved = {row["account_id"]: row for row in json.loads(cleared)}
        self.assertNotIn("index_order_lots", saved["acc2"])
        self.assertNotIn("stock_order_lots", saved["acc2"])

    def test_manager_update_applies_to_runtime_and_env(self):
        note = self.manager.update_fixed_lots("acc1", index=2)
        self.assertIn("[acc1]", note)
        self.assertEqual(self.manager.runtimes()["acc1"].trader.index_order_lots, 2)
        self.assertIsNone(self.manager.runtimes()["acc1"].trader.stock_order_lots)
        self.assertIsNone(self.manager.runtimes()["acc2"].trader.index_order_lots)
        saved = {row["account_id"]: row for row in json.loads(Config.GROWW_ACCOUNTS_JSON)}
        self.assertEqual(saved["acc1"]["index_order_lots"], 2)
        env_text = self.env_path.read_text(encoding="utf-8")
        self.assertIn("index_order_lots", env_text)
        summary = self.manager.fixed_lots_summary()
        self.assertIn("index: 2 (override)", summary)
        self.assertIn("index: 1 (default)", summary)

        self.manager.update_fixed_lots("acc1", clear_index=True)
        self.assertIsNone(self.manager.runtimes()["acc1"].trader.index_order_lots)
        saved = {row["account_id"]: row for row in json.loads(Config.GROWW_ACCOUNTS_JSON)}
        self.assertNotIn("index_order_lots", saved["acc1"])

    def test_manager_rejects_lots_above_max(self):
        with self.assertRaises(ValueError) as ctx:
            self.manager.update_fixed_lots("acc2", stock=12)
        self.assertIn("Stock fixed lots", str(ctx.exception))
        self.assertIsNone(self.manager.runtimes()["acc2"].trader.stock_order_lots)

    def test_persist_unknown_account_is_rejected(self):
        with self.assertRaises(ValueError) as ctx:
            persist_account_fixed_lots(self.raw, "missing", index_lots=2)
        self.assertIn("Unknown account_id", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
