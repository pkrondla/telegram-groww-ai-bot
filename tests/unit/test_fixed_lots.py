"""Admin commands that change fixed-mode lot counts."""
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
from src.core.env_file import load_fixed_lots_overrides, parse_fixed_lots  # noqa: E402
from src.integrations.telegram.listener import BotListener  # noqa: E402
from src.trading.execution.trader import Trader  # noqa: E402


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
        self.assertIsNone(parse(dummy, "SIZING LOTS"))
        self.assertIsNone(parse(dummy, "SIZING INDEX LOTS"))
        self.assertIsNone(parse(dummy, "SIZING LOTS 1.5"))

    def test_status_includes_fixed_lots(self):
        text = BotListener._sizing_status_text()
        self.assertIn(f"fixed lots {int(Config.INDEX_ORDER_LOTS_COUNT)}", text)
        self.assertIn(f"max {int(Config.INDEX_MAX_LOTS)}", text)
        self.assertIn("SIZING LOTS <n>", text)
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


if __name__ == "__main__":
    unittest.main()
