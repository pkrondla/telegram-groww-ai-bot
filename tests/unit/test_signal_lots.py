"""Per-signal LOTS/QTY overrides. QTY always means lots."""
from __future__ import annotations

import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import MagicMock

os.environ.setdefault("TELEGRAM_API_ID", "1")
os.environ.setdefault("TELEGRAM_API_HASH", "x")
os.environ.setdefault("TELEGRAM_SIGNAL_CHAT_IDS", "-100111")
os.environ.setdefault("TELEGRAM_ADMIN_ID", "1")
os.environ.setdefault("OPENAI_API_KEY", "x")
_TEST_DB_DIR = tempfile.mkdtemp(prefix="signal-lots-tests-")
os.environ["DB_PATH"] = str(Path(_TEST_DB_DIR) / "trading_bot.db")

growwapi_stub = types.ModuleType("growwapi")


class _FakeAPI:
    SMART_ORDER_TYPE_OCO = "OCO"


growwapi_stub.GrowwAPI = _FakeAPI
sys.modules.setdefault("growwapi", growwapi_stub)
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from src.core.config import Config  # noqa: E402
from src.core.models import TradeSignal  # noqa: E402
from src.integrations.ai.assistant import Assistant  # noqa: E402
from src.persistence import db as db_module  # noqa: E402
from src.persistence.db import Database  # noqa: E402
from src.trading.execution import multi_account_manager as mam_module  # noqa: E402
from src.trading.execution import trader as trader_module  # noqa: E402
from src.trading.execution.trader import Trader  # noqa: E402

Config.DB_PATH = os.environ["DB_PATH"]
_ISOLATED_DB = Database(Config.DB_PATH)
db_module.db = _ISOLATED_DB
trader_module.db = _ISOLATED_DB
mam_module.db = _ISOLATED_DB

NIFTY_SIGNAL = (
    "BUY #NIFTY 25400 PE DEC AT 115-125\n\n"
    "SL : 100\n\n"
    "TARGETS : 140, 165"
)

LLM_BUY = {
    "is_trade": True,
    "action": "BUY",
    "official_symbol": "NIFTY",
    "stock": "NIFTY",
    "strike": "25400",
    "option_type": "PE",
    "expiry_day": "01",
    "expiry_month": "DEC",
    "expiry_year": "2026",
    "entry_range": [115.0, 125.0],
    "stop_loss": 100.0,
    "target": 140.0,
}


def _parse(text: str) -> dict:
    assistant = Assistant()
    assistant._call_openai = MagicMock(return_value=dict(LLM_BUY))
    parsed = assistant.parse_signal(
        {
            "is_reply": False,
            "parent_text": "",
            "child_text": text,
            "full_text": text,
        }
    )
    return parsed


class TestExtractSignalLots(unittest.TestCase):
    def test_common_lot_and_qty_formats(self):
        cases = {
            "LOTS: 2": 2,
            "LOTS 2": 2,
            "LOT 2": 2,
            "QTY:2": 2,
            "QTY 2": 2,
            "QTY = 3": 3,
            "QUANTITY: 4": 4,
            "2 LOTS": 2,
            "2 QTY": 2,
            "NO OF LOTS: 5": 5,
        }
        for text, expected in cases.items():
            with self.subTest(text=text):
                self.assertEqual(Assistant._extract_signal_lots(f"{NIFTY_SIGNAL}\n{text}"), expected)

    def test_ignores_lot_size_and_per_lot_recaps(self):
        self.assertEqual(Assistant._extract_signal_lots("LOT SIZE 65"), 0)
        self.assertEqual(Assistant._extract_signal_lots("GAINS : Rs. 4035/ LOT"), 0)
        self.assertEqual(Assistant._extract_signal_lots("LESS QTY"), 0)
        self.assertEqual(Assistant._extract_signal_lots(NIFTY_SIGNAL), 0)
        self.assertEqual(
            Assistant._extract_signal_lots(f"{NIFTY_SIGNAL}\nLOTS: 2"),
            2,
        )

    def test_last_stated_count_wins(self):
        self.assertEqual(Assistant._extract_signal_lots("LOTS: 2\nQTY 4"), 4)


class TestParseSignalLots(unittest.TestCase):
    def test_buy_signal_keeps_mentioned_lots(self):
        parsed = _parse(f"{NIFTY_SIGNAL}\nLOTS: 2")
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["action"], "BUY")
        self.assertEqual(int(parsed["signal_lots"]), 2)

    def test_qty_is_treated_as_lots(self):
        parsed = _parse(f"{NIFTY_SIGNAL}\nQTY:2")
        self.assertEqual(int(parsed["signal_lots"]), 2)

    def test_signal_without_lots_has_no_override(self):
        parsed = _parse(NIFTY_SIGNAL)
        self.assertFalse(int(parsed.get("signal_lots") or 0))

    def test_event_and_legacy_dict_carry_lots(self):
        assistant = Assistant()
        assistant._call_openai = MagicMock(return_value=dict(LLM_BUY))
        text = f"{NIFTY_SIGNAL}\nLOTS 2"
        signal = assistant.parse_signal_as_event(
            {
                "is_reply": False,
                "parent_text": "",
                "child_text": text,
                "full_text": text,
            }
        )
        self.assertIsNotNone(signal)
        self.assertEqual(signal.signal_lots, 2)
        legacy = signal.to_legacy_dict()
        self.assertEqual(legacy["signal_lots"], 2)

    def test_spread_legs_inherit_signal_lots(self):
        signal = TradeSignal.from_dict(
            {
                "spread": True,
                "signal_lots": 3,
                "legs": [
                    {
                        "action": "BUY",
                        "official_symbol": "SENSEX",
                        "stock": "SENSEX26DEC82800CE",
                        "strike": "82800",
                        "option_type": "CE",
                        "expiry_day": "01",
                        "expiry_month": "DEC",
                        "expiry_year": "2026",
                        "entry_range": [280, 300],
                    }
                ],
            }
        )
        self.assertEqual(signal.signal_lots, 3)
        self.assertEqual(signal.legs[0].signal_lots, 3)
        legacy = signal.to_legacy_dict()
        self.assertEqual(legacy["legs"][0]["signal_lots"], 3)


class TestSignalLotsSizing(unittest.TestCase):
    def setUp(self):
        self._saved = {
            "index_lots": Config.INDEX_ORDER_LOTS_COUNT,
            "index_mode": Config.INDEX_POSITION_SIZING_MODE,
            "index_max": Config.INDEX_MAX_LOTS,
        }
        Config.INDEX_ORDER_LOTS_COUNT = 1
        Config.INDEX_POSITION_SIZING_MODE = "fixed"
        Config.INDEX_MAX_LOTS = 15
        self.trader = Trader.__new__(Trader)

    def tearDown(self):
        Config.INDEX_ORDER_LOTS_COUNT = self._saved["index_lots"]
        Config.INDEX_POSITION_SIZING_MODE = self._saved["index_mode"]
        Config.INDEX_MAX_LOTS = self._saved["index_max"]

    def _trade(self, **extra) -> dict:
        data = {
            "action": "BUY",
            "official_symbol": "NIFTY",
            "stock": "NIFTY",
        }
        data.update(extra)
        return data

    def test_signal_lots_override_fixed_sizing(self):
        trade = self._trade(signal_lots=2)
        qty = self.trader._compute_order_quantity(trade, {"lot_size": 65})
        self.assertEqual(qty, 130)
        self.assertEqual(trade["sizing_mode_used"], "signal")

    def test_signal_lots_override_risk_sizing(self):
        Config.INDEX_POSITION_SIZING_MODE = "risk"
        trade = self._trade(signal_lots=2, stop_loss=100, entry_range=[115, 125])
        qty = self.trader._compute_order_quantity(trade, {"lot_size": 65})
        self.assertEqual(qty, 130)
        self.assertEqual(trade["sizing_mode_used"], "signal")

    def test_missing_signal_lots_keeps_fixed_sizing(self):
        trade = self._trade()
        qty = self.trader._compute_order_quantity(trade, {"lot_size": 65})
        self.assertEqual(qty, 65)
        self.assertEqual(trade["sizing_mode_used"], "fixed")

    def test_signal_lots_are_capped_at_segment_max(self):
        trade = self._trade(signal_lots=20)
        qty = self.trader._compute_order_quantity(trade, {"lot_size": 65})
        self.assertEqual(qty, 15 * 65)
        self.assertEqual(trade["signal_lots_used"], 15)

    def test_sizing_line_marks_signal_lots(self):
        trade = self._trade(signal_lots=2, lot_size=65)
        qty = self.trader._compute_order_quantity(trade, {"lot_size": 65})
        line = Trader._sizing_line(trade, qty=qty)
        self.assertIn("SIGNAL", line)
        self.assertIn("LOTS 2", line)


if __name__ == "__main__":
    unittest.main()
