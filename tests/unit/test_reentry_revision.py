"""Follow-up re-entry messages replace the original entry, SL, and targets."""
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
_TEST_DB_DIR = tempfile.mkdtemp(prefix="reentry-revision-tests-")
os.environ["DB_PATH"] = str(Path(_TEST_DB_DIR) / "trading_bot.db")

growwapi_stub = types.ModuleType("growwapi")


class _FakeAPI:
    SMART_ORDER_TYPE_OCO = "OCO"


growwapi_stub.GrowwAPI = _FakeAPI
sys.modules.setdefault("growwapi", growwapi_stub)
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from src.core.config import Config  # noqa: E402

Config.NEW_ENTRY_CUTOFF_ENABLED = False
from src.core.models import TradeSignal  # noqa: E402
from src.integrations.ai.assistant import Assistant  # noqa: E402
from src.persistence import db as db_module  # noqa: E402
from src.persistence.db import Database  # noqa: E402
from src.trading.execution import multi_account_manager as mam_module  # noqa: E402
from src.trading.execution import trader as trader_module  # noqa: E402
from src.trading.execution.trader import Trader  # noqa: E402
from src.trading.state.state_engine import StateEngine  # noqa: E402

Config.DB_PATH = os.environ["DB_PATH"]
_ISOLATED_DB = Database(Config.DB_PATH)
db_module.db = _ISOLATED_DB
trader_module.db = _ISOLATED_DB
mam_module.db = _ISOLATED_DB

CHANNEL = -1002747285349
WEEKLY_PE = "SENSEX26D3182000PE"
PARENT = "Sensex 82000 pe  Buy 35 Tgt 45/60/80/120 Sl 15"
CHILD = "Above 46 take new entry  with sl 30 target 55/80/120"
COMBINED = f"{PARENT}\n{CHILD}"

LLM_PARENT_LEVELS = {
    "is_trade": True,
    "action": "BUY",
    "official_symbol": "SENSEX",
    "stock": "SENSEX",
    "strike": "82000",
    "option_type": "PE",
    "expiry_day": "01",
    "expiry_month": "DEC",
    "expiry_year": "2026",
    "entry_range": [35.0, 35.0],
    "stop_loss": 15.0,
    "target": 45.0,
}


def _trader() -> Trader:
    trader = Trader(dry_run=True, account_id="test-account", api_key="x")
    trader._save_all_trades({})
    trader.clear_pending_entries()
    trader._closed_entry_order_ids.clear()
    trader.bind_signal_channel(CHANNEL)
    trader._market_window_state_ist = MagicMock(return_value="open")
    trader._resolve_option_instrument = MagicMock(
        return_value=("BSE", WEEKLY_PE, "FNO", {"lot_size": 20})
    )
    trader._extract_lot_size = MagicMock(return_value=20)
    trader._compute_order_quantity = MagicMock(return_value=20)
    trader._fetch_ltp = MagicMock(return_value=40.0)
    return trader


def _reentry_signal(**overrides) -> TradeSignal:
    payload = dict(
        action="BUY",
        trading_symbol=WEEKLY_PE,
        official_symbol="SENSEX",
        strike="82000",
        option_type="PE",
        expiry_day="31",
        expiry_month="DEC",
        expiry_year="2026",
        entry_range=[46.0, 46.0],
        stop_loss=30.0,
        target=55.0,
        targets=[55.0, 80.0, 120.0],
        entry_style="BREAKOUT",
        signal_channel_id=CHANNEL,
        reentry=True,
    )
    payload.update(overrides)
    return TradeSignal(**payload)


class TestReentryRevisionParser(unittest.TestCase):
    def test_latest_helpers_prefer_follow_up_levels(self):
        self.assertEqual(Assistant._extract_latest_entry_price(COMBINED), 46.0)
        self.assertEqual(Assistant._extract_latest_signal_stop_loss(COMBINED), 30.0)
        self.assertEqual(Assistant._extract_latest_signal_targets(COMBINED), [55.0, 80.0, 120.0])
        self.assertEqual(Assistant._extract_signal_stop_loss(CHILD), 30.0)
        self.assertEqual(Assistant._extract_signal_targets(CHILD), [55.0, 80.0, 120.0])

    @patch.object(Assistant, "_today_ist", return_value=datetime.date(2026, 12, 25))
    @patch.object(Assistant, "_now_ist")
    def test_reply_reentry_uses_child_entry_sl_and_targets(self, mock_now, _mock_today):
        mock_now.return_value = datetime.datetime(2026, 12, 25, 13, 43, tzinfo=Assistant._IST_TZ)
        a = Assistant()
        a._llm_parse_forced = MagicMock(return_value=dict(LLM_PARENT_LEVELS))
        parsed = a.parse_signal(
            {
                "is_reply": True,
                "parent_text": PARENT,
                "child_text": CHILD,
                "full_text": f"[CONTEXT: {PARENT}] {CHILD}",
            }
        )
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["action"], "BUY")
        self.assertTrue(parsed.get("reentry"))
        self.assertEqual(float(parsed["buy_range_min"]), 46.0)
        self.assertEqual(float(parsed["stop_loss"]), 30.0)
        self.assertEqual(float(parsed["target"]), 55.0)
        self.assertEqual(list(parsed.get("targets") or []), [55.0, 80.0, 120.0])
        self.assertEqual(parsed["entry_style"], "BREAKOUT")
        self.assertIn("82000PE", str(parsed.get("trading_symbol") or parsed.get("stock") or ""))

    @patch.object(Assistant, "_today_ist", return_value=datetime.date(2026, 12, 25))
    @patch.object(Assistant, "_now_ist")
    def test_standalone_combined_follow_up_uses_new_levels(self, mock_now, _mock_today):
        mock_now.return_value = datetime.datetime(2026, 12, 25, 13, 43, tzinfo=Assistant._IST_TZ)
        a = Assistant()
        a._call_openai = MagicMock(return_value=dict(LLM_PARENT_LEVELS))
        parsed = a.parse_signal(
            {
                "is_reply": False,
                "parent_text": "",
                "child_text": COMBINED,
                "full_text": COMBINED,
            }
        )
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["action"], "BUY")
        self.assertTrue(parsed.get("reentry"))
        self.assertEqual(float(parsed["buy_range_min"]), 46.0)
        self.assertEqual(float(parsed["stop_loss"]), 30.0)
        self.assertEqual(float(parsed["target"]), 55.0)
        self.assertEqual(list(parsed.get("targets") or []), [55.0, 80.0, 120.0])

    @patch.object(Assistant, "_today_ist", return_value=datetime.date(2026, 12, 29))
    @patch.object(Assistant, "_now_ist")
    def test_again_focus_buy_above_uses_child_levels(self, mock_now, _mock_today):
        mock_now.return_value = datetime.datetime(2026, 12, 29, 14, 8, tzinfo=Assistant._IST_TZ)
        a = Assistant()
        a._llm_parse_forced = MagicMock(
            return_value={
                "is_trade": True,
                "action": "EXTEND_RANGE",
                "official_symbol": "BANKNIFTY",
                "stock": "BANKNIFTY",
                "strike": "62600",
                "option_type": "CE",
                "expiry_day": "01",
                "expiry_month": "DEC",
                "expiry_year": "2026",
                "entry_range": [260.0, 290.0],
                "stop_loss": 220.0,
                "target": 310.0,
            }
        )
        parent = (
            "Banknifty  62600 CE\n\n"
            "Buy above  260\n\n"
            "TARGET: 280/360/420\n"
            "SL: 220"
        )
        child = "AGAIN FOCUS FROM BUY ABOVE 290 TGT 310 / 350/430 SL 250"
        parsed = a.parse_signal(
            {
                "is_reply": True,
                "parent_text": parent,
                "child_text": child,
                "full_text": f"[CONTEXT: {parent}] {child}",
            }
        )
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["action"], "BUY")
        self.assertTrue(parsed.get("reentry"))
        self.assertEqual(float(parsed["buy_range_min"]), 290.0)
        self.assertEqual(float(parsed["buy_range_max"]), 290.0)
        self.assertEqual(float(parsed["stop_loss"]), 250.0)
        self.assertEqual(float(parsed["target"]), 310.0)
        self.assertEqual(list(parsed.get("targets") or []), [310.0, 350.0, 430.0])
        self.assertEqual(parsed["entry_style"], "BREAKOUT")
        self.assertIn("62600CE", str(parsed.get("trading_symbol") or parsed.get("stock") or ""))

    def test_revised_setup_reply_is_not_range_extend_or_recap(self):
        a = Assistant()
        self.assertTrue(
            a._is_revised_setup_reply(
                "AGAIN FOCUS FROM BUY ABOVE 290 TGT 310 / 350/430 SL 250"
            )
        )
        self.assertFalse(a._is_revised_setup_reply("CAN BUY TILL 290"))
        self.assertFalse(a._is_revised_setup_reply("155 to 180"))
        self.assertFalse(
            a._is_revised_setup_reply("keep watching this if it goes above 150")
        )

    def test_recap_or_negated_buy_reply_does_not_trade(self):
        parent = "Banknifty  62600 CE\n\nBuy above  260\n\nTARGET: 280/360/420\nSL: 220"
        for child in (
            "Buy 260 now 310",
            "BUY 260 to 310 +50 points",
            "Buy above 260 given, now 330 running",
            "Our buy above 260 call made high of 345",
            "Dont buy above 290",
            "Don't buy above 290 TGT 310/350 SL 250",
            "focus from tomorrow on banknifty",
        ):
            with self.subTest(child=child):
                a = Assistant()
                a._llm_parse_forced = MagicMock(return_value=dict(LLM_PARENT_LEVELS))
                a._call_openai = MagicMock(return_value={"is_trade": False})
                parsed = a.parse_signal(
                    {
                        "is_reply": True,
                        "parent_text": parent,
                        "child_text": child,
                        "full_text": f"[CONTEXT: {parent}] {child}",
                    }
                )
                self.assertIsNone(parsed)

    @patch.object(Assistant, "_today_ist", return_value=datetime.date(2026, 12, 29))
    @patch.object(Assistant, "_now_ist")
    def test_standalone_fresh_buy_is_not_marked_reentry(self, mock_now, _mock_today):
        mock_now.return_value = datetime.datetime(2026, 12, 29, 14, 8, tzinfo=Assistant._IST_TZ)
        a = Assistant()
        a._call_openai = MagicMock(
            return_value={
                "is_trade": True,
                "action": "BUY",
                "official_symbol": "BANKNIFTY",
                "stock": "BANKNIFTY",
                "strike": "62600",
                "option_type": "CE",
                "expiry_day": "01",
                "expiry_month": "DEC",
                "expiry_year": "2026",
                "entry_range": [260.0, 260.0],
                "stop_loss": 220.0,
                "target": 280.0,
            }
        )
        text = (
            "Banknifty  62600 CE\n\n"
            "Buy above  260\n\n"
            "TARGET: 280/360/420\n"
            "SL: 220"
        )
        parsed = a.parse_signal(
            {"is_reply": False, "parent_text": "", "child_text": text, "full_text": text}
        )
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["action"], "BUY")
        self.assertFalse(parsed.get("reentry"))
        self.assertEqual(float(parsed["buy_range_min"]), 260.0)
        self.assertEqual(float(parsed["stop_loss"]), 220.0)

    @patch.object(Assistant, "_today_ist", return_value=datetime.date(2026, 12, 25))
    @patch.object(Assistant, "_now_ist")
    def test_same_level_reentry_still_inherits_parent_exits(self, mock_now, _mock_today):
        mock_now.return_value = datetime.datetime(2026, 12, 25, 10, 12, tzinfo=Assistant._IST_TZ)
        a = Assistant()
        a._llm_parse_forced = MagicMock(
            return_value={
                "is_trade": True,
                "action": "BUY",
                "official_symbol": "NIFTY",
                "stock": "NIFTY",
                "strike": "25500",
                "option_type": "CE",
                "expiry_day": "22",
                "expiry_month": "DEC",
                "expiry_year": "2026",
                "entry_range": [0, 0],
                "stop_loss": 0,
                "target": 0,
            }
        )
        parent = "NIFTY 25500 CE BUY 140 SL 125 TARGET 160"
        child = "We again buy in same level"
        parsed = a.parse_signal(
            {
                "is_reply": True,
                "parent_text": parent,
                "child_text": child,
                "full_text": f"[CONTEXT: {parent}] {child}",
            }
        )
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["action"], "BUY")
        self.assertEqual(float(parsed["buy_range_min"]), 140.0)
        self.assertEqual(float(parsed["stop_loss"]), 125.0)
        self.assertEqual(float(parsed["target"]), 160.0)


class TestReentryRevisionExecution(unittest.TestCase):
    def test_reentry_replaces_queued_setup(self):
        t = _trader()
        Config.ENTRY_QUEUE_ENABLED = True
        t._queue_single(
            {
                "action": "BUY",
                "stock": WEEKLY_PE,
                "trading_symbol": WEEKLY_PE,
                "entry_range": [35.0, 35.0],
                "entry_style": "BREAKOUT",
                "stop_loss": 15.0,
                "target": 45.0,
                "targets": [45.0, 60.0, 80.0],
                "signal_channel_id": CHANNEL,
            },
            "BSE",
            WEEKLY_PE,
            "FNO",
            observed_ltp=29.9,
        )
        self.assertEqual(len(t._load_pending()), 1)
        engine = StateEngine(t)
        msg = engine.process(_reentry_signal())
        self.assertNotIn("DUPLICATE", str(msg))
        pending = t._load_pending()
        self.assertEqual(len(pending), 1)
        trade_data = pending[0].get("trade_data") or {}
        entry_range = list(trade_data.get("entry_range") or [])
        self.assertEqual(float(entry_range[0]), 46.0)
        self.assertEqual(float(trade_data.get("stop_loss") or 0), 30.0)
        self.assertEqual(float(trade_data.get("target") or 0), 55.0)
        self.assertEqual(list(trade_data.get("targets") or []), [55.0, 80.0, 120.0])

    def test_reentry_still_blocked_when_position_is_open(self):
        t = _trader()
        t._save_active_trade(
            WEEKLY_PE,
            "oco-1",
            stop_loss=15.0,
            target=45.0,
            entry_side="BUY",
            entry_qty=20,
            remaining_qty=20,
            entry_avg_price=35.0,
            entry_order_id="entry-1",
        )
        engine = StateEngine(t)
        msg = engine.process(_reentry_signal())
        self.assertIn("DUPLICATE", str(msg))
        self.assertEqual(t._load_pending(), [])
        self.assertTrue(t._load_active_trades())

    def test_fresh_buy_without_reentry_flag_still_blocks_pending(self):
        t = _trader()
        t._queue_single(
            {
                "action": "BUY",
                "stock": WEEKLY_PE,
                "trading_symbol": WEEKLY_PE,
                "entry_range": [35.0, 35.0],
                "entry_style": "BREAKOUT",
                "stop_loss": 15.0,
                "target": 45.0,
                "signal_channel_id": CHANNEL,
            },
            "BSE",
            WEEKLY_PE,
            "FNO",
            observed_ltp=29.9,
        )
        engine = StateEngine(t)
        msg = engine.process(
            _reentry_signal(
                reentry=False,
                entry_range=[35.0, 35.0],
                stop_loss=15.0,
                target=45.0,
                targets=[45.0],
            )
        )
        self.assertIn("DUPLICATE", str(msg))
        pending = t._load_pending()
        self.assertEqual(len(pending), 1)
        trade_data = pending[0].get("trade_data") or {}
        self.assertEqual(list(trade_data.get("entry_range") or []), [35.0, 35.0])

    def test_revised_buy_replaces_pending_setup(self):
        t = _trader()
        t._queue_single(
            {
                "action": "BUY",
                "stock": WEEKLY_PE,
                "trading_symbol": WEEKLY_PE,
                "entry_range": [35.0, 35.0],
                "entry_style": "BREAKOUT",
                "stop_loss": 15.0,
                "target": 45.0,
                "signal_channel_id": CHANNEL,
            },
            "BSE",
            WEEKLY_PE,
            "FNO",
            observed_ltp=29.9,
        )
        engine = StateEngine(t)
        msg = engine.process(_reentry_signal(reentry=False, entry_range=[46.0, 46.0]))
        self.assertNotIn("DUPLICATE", str(msg))
        pending = t._load_pending()
        self.assertEqual(len(pending), 1)
        trade_data = pending[0].get("trade_data") or {}
        self.assertEqual(float((trade_data.get("entry_range") or [0])[0]), 46.0)


if __name__ == "__main__":
    unittest.main()
