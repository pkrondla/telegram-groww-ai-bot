"""Parser / protection / bookkeeping fixes from the 30 Dec 2026 session."""
from __future__ import annotations

import datetime
import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

os.environ.setdefault("TELEGRAM_API_ID", "1")
os.environ.setdefault("TELEGRAM_API_HASH", "x")
os.environ.setdefault("TELEGRAM_SIGNAL_CHAT_IDS", "-100111")
os.environ.setdefault("TELEGRAM_ADMIN_ID", "1")
os.environ.setdefault("OPENAI_API_KEY", "x")
_TEST_DB_DIR = tempfile.mkdtemp(prefix="dec30-fix-tests-")
os.environ["DB_PATH"] = str(Path(_TEST_DB_DIR) / "trading_bot.db")

growwapi_stub = types.ModuleType("growwapi")


class _FakeAPI:
    SMART_ORDER_TYPE_OCO = "OCO"


growwapi_stub.GrowwAPI = _FakeAPI
sys.modules.setdefault("growwapi", growwapi_stub)
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from src.core.config import Config  # noqa: E402

Config.NEW_ENTRY_CUTOFF_ENABLED = False
from src.integrations.ai.assistant import Assistant  # noqa: E402
from src.trading.execution.trader import Trader  # noqa: E402
from src.trading.reference.symbol_manager import SymbolManager  # noqa: E402


class TestDec30ParserFixes(unittest.TestCase):
    def test_sl_price_before_shift_is_trail(self):
        a = Assistant()
        text = "Sl 45 shift krna"
        self.assertEqual(Assistant._extract_trail_sl_price(text), 45.0)
        self.assertEqual(a._detect_forced_intent(text, text), ("TRAIL_SL", 45.0))
        self.assertTrue(Assistant._tail_has_explicit_exit_or_trail(text))
        self.assertEqual(a._detect_forced_intent("Sl shift 160", "Sl shift 160"), ("TRAIL_SL", 160.0))

    @patch.object(Assistant, "_today_ist", return_value=datetime.date(2026, 12, 30))
    def test_stale_jan_stock_rolls_to_next_january(self, _mock_today):
        data = {
            "official_symbol": "IDFCFIRSTB",
            "stock": "IDFCFIRSTB",
            "strike": "82",
            "option_type": "CE",
            "expiry_day": "01",
            "expiry_month": "JAN",
            "expiry_year": "2026",
            "entry_range": [1.0, 1.2],
        }
        out = Assistant()._apply_symbol_factory(data)
        self.assertEqual(out["expiry_month"], "JAN")
        self.assertEqual(out["expiry_year"], "2027")
        self.assertEqual(out["trading_symbol"], "IDFCFIRSTB27JAN82CE")

    @patch.object(Assistant, "_today_ist", return_value=datetime.date(2026, 12, 30))
    def test_december_month_only_stock_stays_in_december(self, _mock_today):
        data = {
            "official_symbol": "IDFCFIRSTB",
            "stock": "IDFCFIRSTB",
            "strike": "82",
            "option_type": "CE",
            "expiry_day": "01",
            "expiry_month": "DEC",
            "expiry_year": "2026",
            "entry_range": [1.0, 1.2],
        }
        out = Assistant()._apply_symbol_factory(data)
        self.assertEqual(out["trading_symbol"], "IDFCFIRSTB26DEC82CE")

    def test_addon_buy_reuses_parent_sl_and_targets(self):
        a = Assistant()
        parent = "NIFTY 25400 PE\nBuy 180\nSl 160\nTgt 200/220/240"
        child = "450 near also buy with same sl and target"
        raw = a.parse_signal(
            {
                "is_reply": True,
                "parent_text": parent,
                "child_text": child,
                "full_text": f"[CONTEXT: {parent}] {child}",
            }
        )
        self.assertIsNotNone(raw)
        self.assertEqual(raw["action"], "BUY")
        self.assertEqual(raw["entry_range"], [450.0, 450.0])
        self.assertEqual(float(raw["stop_loss"]), 160.0)
        self.assertEqual(raw["targets"][:3], [200.0, 220.0, 240.0])
        self.assertIn("25400PE", str(raw.get("trading_symbol") or raw.get("stock") or ""))

    def test_four_level_ladder_is_kept(self):
        text = "Sensex 82000 pe Buy 35 Tgt 45/60/80/120 Sl 15"
        self.assertEqual(Assistant._extract_signal_targets(text), [45.0, 60.0, 80.0, 120.0])
        data = {"action": "BUY", "target": 45.0}
        targets = Assistant._extract_signal_targets(text)
        data["targets"] = targets[: Assistant.MAX_SIGNAL_TARGETS]
        self.assertEqual(data["targets"], [45.0, 60.0, 80.0, 120.0])

    def test_hindi_abb_is_not_stock_abb(self):
        mgr = SymbolManager()
        mgr._aliases = {"ABB": "ABB"}
        mgr._symbol_keys = {"ABB"}
        self.assertEqual(mgr.hint_for_message("Abb entry krne par"), "")
        self.assertIn("ABB", mgr.hint_for_message("BUY ABB 5000 CE"))


class TestDec30SymbolAndBookFixes(unittest.TestCase):
    def test_nifty_jan_weekly_numeric_parses(self):
        parsed = Trader._parse_option_symbol_parts("NIFTY2710525400PE")
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["month_num"], 1)
        self.assertEqual(parsed["day"], 5)
        self.assertEqual(parsed["strike"], "25400")
        self.assertEqual(parsed["expiry"], datetime.date(2027, 1, 5))

    def test_legacy_oct_weekly_still_parses(self):
        parsed = Trader._parse_option_symbol_parts("NIFTY26100622800CE")
        self.assertEqual(parsed["expiry"], datetime.date(2026, 10, 6))

    def test_reconcile_qty_caps_to_remaining_owned(self):
        t = Trader(dry_run=True, account_id="test", api_key="x")
        rec = {
            "entry_qty": 130,
            "remaining_qty": 65,
            "entry_avg_price": 192.0,
            "entry_side": "BUY",
            "lot_size": 65,
            "signal_targets": [210.0, 230.0, 250.0],
        }
        t._record_completed_trade = MagicMock()
        t._reconcile_exit_fill_from_positions = MagicMock(
            return_value={"exit_price": 194.0, "exit_qty": 130, "source": "broker_positions"}
        )
        t.cancel_pending_entries_for_symbol = MagicMock()
        t._journal_reconciled_close("NIFTY2710525400PE", rec, 65, 0, "NRML", {})
        self.assertEqual(t._record_completed_trade.call_args.kwargs["exit_qty"], 65)

    def test_rms_reject_queues_account_alert(self):
        t = Trader(dry_run=True, account_id="supraja-groww", api_key="x")
        t.drain_protection_alerts()
        t._alert_rms_reject(
            symbol="SENSEX26D3083000PE",
            order_kind="TARGET",
            qty=20,
            remark="RMS:Margin Exceeds,Required:422000",
            order_id="ord1",
        )
        alerts = t.drain_protection_alerts()
        self.assertTrue(any("RMS reject" in a and "supraja-groww" in a for a in alerts))
        t._alert_rms_reject(
            symbol="SENSEX26D3083000PE",
            order_kind="TARGET",
            qty=20,
            remark="Order rejected by exchange",
            order_id="ord2",
        )
        self.assertEqual(t.drain_protection_alerts(), [])
