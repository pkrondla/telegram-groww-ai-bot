"""Admin commands that change the 1-lot trail flag and target split ratios."""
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
from src.core.env_file import load_target_policy_overrides, parse_target_split  # noqa: E402
from src.integrations.telegram.listener import BotListener  # noqa: E402
from src.trading.execution.trader import Trader  # noqa: E402


class TestTargetSplitParsing(unittest.TestCase):
    def test_accepts_colon_or_space_ratios_that_sum_to_100(self):
        self.assertEqual(parse_target_split("20:80", 2), "20:80")
        self.assertEqual(parse_target_split("20 80", 2), "20:80")
        self.assertEqual(parse_target_split("10:20:70", 3), "10:20:70")
        self.assertEqual(parse_target_split("0:100", 2), "0:100")

    def test_rejects_wrong_count_or_sum(self):
        self.assertIsNone(parse_target_split("20:70", 2))
        self.assertIsNone(parse_target_split("20:80", 3))
        self.assertIsNone(parse_target_split("10:20:60", 3))
        self.assertIsNone(parse_target_split("20.5:79.5", 2))
        self.assertIsNone(parse_target_split("", 2))


class TestTargetPolicyCommands(unittest.TestCase):
    def test_trail_and_split_commands_parse(self):
        parse = BotListener._parse_override
        dummy = object()
        self.assertEqual(parse(dummy, "TRAIL"), "target_policy_status")
        self.assertEqual(parse(dummy, "SPLIT"), "target_policy_status")
        self.assertEqual(parse(dummy, "TARGET SPLIT"), "target_policy_status")
        self.assertEqual(parse(dummy, "TRAIL ON"), "trail_on")
        self.assertEqual(parse(dummy, "trail off"), "trail_off")
        self.assertEqual(parse(dummy, "/trail disable"), "trail_off")
        self.assertEqual(parse(dummy, "1 LOT TRAIL ON"), "trail_on")
        self.assertEqual(parse(dummy, "SPLIT 2 20:80"), "split_set:2:20:80")
        self.assertEqual(parse(dummy, "SPLIT 2 20 80"), "split_set:2:20:80")
        self.assertEqual(parse(dummy, "TARGET SPLIT 3 10:20:70"), "split_set:3:10:20:70")
        self.assertEqual(parse(dummy, "SPLIT 9 20:80"), "target_policy_usage")
        self.assertEqual(parse(dummy, "TARGET 50 NIFTY"), "admin_target:NIFTY:50")

    def test_status_text_includes_current_policy(self):
        text = BotListener._target_policy_status_text()
        self.assertIn("1-lot trail:", text)
        self.assertIn(str(Config.TARGET_SPLIT_2), text)
        self.assertIn(str(Config.TARGET_SPLIT_3), text)
        self.assertIn("SPLIT 2", text)


class TestSetTargetPolicy(unittest.TestCase):
    def setUp(self):
        self._saved = {
            "trail": Config.SINGLE_LOT_TRAIL_ENABLED,
            "split_2": Config.TARGET_SPLIT_2,
            "split_3": Config.TARGET_SPLIT_3,
            "env_trail": os.environ.get("SINGLE_LOT_TRAIL_ENABLED"),
            "env_split_2": os.environ.get("TARGET_SPLIT_2"),
            "env_split_3": os.environ.get("TARGET_SPLIT_3"),
            "db": os.environ.get("DB_PATH"),
            "dotenv": os.environ.get("DOTENV_PATH"),
            "multi": Config.MULTI_TARGET_ENABLED,
        }
        Config.SINGLE_LOT_TRAIL_ENABLED = True
        Config.TARGET_SPLIT_2 = "20:80"
        Config.TARGET_SPLIT_3 = "10:20:70"
        os.environ["SINGLE_LOT_TRAIL_ENABLED"] = "true"
        os.environ["TARGET_SPLIT_2"] = "20:80"
        os.environ["TARGET_SPLIT_3"] = "10:20:70"

    def tearDown(self):
        Config.SINGLE_LOT_TRAIL_ENABLED = self._saved["trail"]
        Config.TARGET_SPLIT_2 = self._saved["split_2"]
        Config.TARGET_SPLIT_3 = self._saved["split_3"]
        self._restore_env("SINGLE_LOT_TRAIL_ENABLED", self._saved["env_trail"])
        self._restore_env("TARGET_SPLIT_2", self._saved["env_split_2"])
        self._restore_env("TARGET_SPLIT_3", self._saved["env_split_3"])
        self._restore_env("DB_PATH", self._saved["db"])
        self._restore_env("DOTENV_PATH", self._saved["dotenv"])
        Config.MULTI_TARGET_ENABLED = self._saved["multi"]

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
                "SINGLE_LOT_TRAIL_ENABLED=true\nTARGET_SPLIT_2=20:80\nTARGET_SPLIT_3=10:20:70\n",
                encoding="utf-8",
            )
            os.environ["DOTENV_PATH"] = str(env_path)
            os.environ["DB_PATH"] = str(Path(tmp) / "trading_bot.db")

            note = Config.set_target_policy(single_lot_trail_enabled=False, target_split_2="30:70")
            self.assertFalse(Config.SINGLE_LOT_TRAIL_ENABLED)
            self.assertEqual(Config.TARGET_SPLIT_2, "30:70")
            self.assertEqual(Config.TARGET_SPLIT_3, "10:20:70")
            self.assertIn("target_policy.json", note)
            self.assertIn(".env", note)
            text = env_path.read_text(encoding="utf-8")
            self.assertIn("SINGLE_LOT_TRAIL_ENABLED=false", text)
            self.assertIn("TARGET_SPLIT_2=30:70", text)
            stored = json.loads((Path(tmp) / "target_policy.json").read_text(encoding="utf-8"))
            self.assertFalse(stored["single_lot_trail_enabled"])
            self.assertEqual(stored["target_split_2"], "30:70")
            self.assertEqual(stored["target_split_3"], "10:20:70")

            os.environ["SINGLE_LOT_TRAIL_ENABLED"] = "true"
            os.environ["TARGET_SPLIT_2"] = "20:80"
            load_target_policy_overrides(os.environ["DB_PATH"])
            self.assertEqual(os.environ["SINGLE_LOT_TRAIL_ENABLED"], "false")
            self.assertEqual(os.environ["TARGET_SPLIT_2"], "30:70")

            Config.SINGLE_LOT_TRAIL_ENABLED = False
            Config.TARGET_SPLIT_2 = "30:70"
            Config.MULTI_TARGET_ENABLED = True
            plan = Trader._build_oco_legs_plan(
                total_qty=65, lot_size=65, signal_targets=[68.0, 88.0]
            )
            self.assertEqual(plan[0]["target_index"], 1)
            split_plan = Trader._build_oco_legs_plan(
                total_qty=650, lot_size=65, signal_targets=[68.0, 88.0]
            )
            self.assertEqual([leg["qty"] for leg in split_plan], [195, 455])

    def test_invalid_split_leaves_current_values(self):
        with tempfile.TemporaryDirectory() as tmp:
            os.environ["DOTENV_PATH"] = str(Path(tmp) / "missing.env")
            os.environ["DB_PATH"] = str(Path(tmp) / "trading_bot.db")
            with self.assertRaises(ValueError) as caught:
                Config.set_target_policy(target_split_3="10:20:60")
            self.assertIn("Three-target split", str(caught.exception))
            self.assertEqual(Config.TARGET_SPLIT_3, "10:20:70")
            self.assertFalse((Path(tmp) / "target_policy.json").exists())

    def test_runtime_file_ignores_invalid_values(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "trading_bot.db")
            path = Path(tmp) / "target_policy.json"
            path.write_text(
                json.dumps(
                    {
                        "single_lot_trail_enabled": "maybe",
                        "target_split_2": "20:70",
                        "target_split_3": "15:25:60",
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            os.environ["SINGLE_LOT_TRAIL_ENABLED"] = "true"
            os.environ["TARGET_SPLIT_2"] = "20:80"
            os.environ["TARGET_SPLIT_3"] = "10:20:70"
            load_target_policy_overrides(db)
            self.assertEqual(os.environ["SINGLE_LOT_TRAIL_ENABLED"], "true")
            self.assertEqual(os.environ["TARGET_SPLIT_2"], "20:80")
            self.assertEqual(os.environ["TARGET_SPLIT_3"], "15:25:60")


if __name__ == "__main__":
    unittest.main()
