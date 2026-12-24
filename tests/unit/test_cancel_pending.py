"""Avoid/cancel posts drop queued entries without flattening filled trades."""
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
_TEST_DB_DIR = tempfile.mkdtemp(prefix="cancel-pending-tests-")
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
from src.trading.state.trade_fsm import TradeState, can_transition  # noqa: E402

Config.DB_PATH = os.environ["DB_PATH"]
_ISOLATED_DB = Database(Config.DB_PATH)
db_module.db = _ISOLATED_DB
trader_module.db = _ISOLATED_DB
mam_module.db = _ISOLATED_DB

CHANNEL = -1002747285349
PE_SYMBOL = "SENSEX26D2482700PE"
CE_SYMBOL = "SENSEX26D2482500CE"
PE_PARENT = "SENSEX 24 DEC 82700 PE\nBuy above 400\nTARGET: 430/460/500"


def _trader() -> Trader:
    trader = Trader(dry_run=True, account_id="test-account", api_key="x")
    trader._save_all_trades({})
    trader.clear_pending_entries()
    return trader


def _queue(trader: Trader, symbol: str, *, channel: int = CHANNEL, ltp: float = 376.10) -> None:
    trader.bind_signal_channel(channel)
    trader._queue_single(
        {
            "action": "BUY",
            "stock": symbol,
            "trading_symbol": symbol,
            "entry_range": [400.0, 400.0],
            "entry_style": "BREAKOUT",
            "stop_loss": 0.0,
            "target": 430.0,
            "targets": [430.0, 460.0, 500.0],
            "signal_channel_id": channel,
        },
        "BSE",
        symbol,
        "FNO",
        observed_ltp=ltp,
    )


class TestCancelPendingParser(unittest.TestCase):
    def test_avoid_typo_and_fresh_trade_are_cancel(self):
        text = "AVOIDE THIS TRADE, WAIT FOR FRESH TRADE"
        self.assertTrue(Assistant._is_cancel_pending_instruction(text))

    def test_standard_avoid_phrases_are_cancel(self):
        for text in (
            "AVOID THIS TRADE",
            "CANCEL THIS TRADE",
            "SKIP THIS TRADE",
            "DONT BUY THIS",
            "IGNORE THIS TRADE",
        ):
            self.assertTrue(Assistant._is_cancel_pending_instruction(text), text)

    def test_dont_buy_before_active_is_not_cancel(self):
        self.assertFalse(
            Assistant._is_cancel_pending_instruction("Wait for level / Don't buy before active")
        )
        self.assertFalse(Assistant._is_cancel_pending_instruction("Don't buy before active"))
        self.assertFalse(Assistant._is_cancel_pending_instruction("Wait for level"))

    def test_standalone_avoid_returns_cancel_pending_without_instrument(self):
        a = Assistant()
        a._call_openai = MagicMock(return_value=None)
        parsed = a.parse_signal(
            {
                "is_reply": False,
                "parent_text": "",
                "child_text": "AVOIDE THIS TRADE, WAIT FOR FRESH TRADE",
                "full_text": "AVOIDE THIS TRADE, WAIT FOR FRESH TRADE",
            }
        )
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["action"], "CANCEL_PENDING")
        self.assertFalse(str(parsed.get("trading_symbol") or parsed.get("stock") or "").strip())
        a._call_openai.assert_not_called()

    def test_dont_buy_before_active_parse_is_not_cancel_pending(self):
        a = Assistant()
        a._call_openai = MagicMock(return_value=None)
        parsed = a.parse_signal(
            {
                "is_reply": False,
                "parent_text": "",
                "child_text": "Wait for level / Don't buy before active",
                "full_text": "Wait for level / Don't buy before active",
            }
        )
        if parsed is not None:
            self.assertNotEqual(parsed.get("action"), "CANCEL_PENDING")

    def test_reply_avoid_resolves_parent_instrument(self):
        a = Assistant()
        a._llm_parse_forced = MagicMock(
            return_value={
                "is_trade": True,
                "action": "CANCEL_PENDING",
                "official_symbol": "SENSEX",
                "stock": "SENSEX",
                "strike": "82700",
                "option_type": "PE",
                "expiry_day": "24",
                "expiry_month": "DEC",
                "expiry_year": "2026",
                "entry_range": [0, 0],
                "stop_loss": 0,
                "target": 0,
            }
        )
        parsed = a.parse_signal(
            {
                "is_reply": True,
                "parent_text": PE_PARENT,
                "child_text": "AVOIDE THIS TRADE, WAIT FOR FRESH TRADE",
                "full_text": f"[CONTEXT: {PE_PARENT}] AVOIDE THIS TRADE, WAIT FOR FRESH TRADE",
            }
        )
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["action"], "CANCEL_PENDING")
        self.assertIn("82700", str(parsed.get("trading_symbol") or parsed.get("stock")))
        self.assertIn("PE", str(parsed.get("trading_symbol") or parsed.get("stock")))


class TestCancelPendingExecution(unittest.TestCase):
    def test_unique_pending_bind_cancels_queued_entry(self):
        t = _trader()
        _queue(t, PE_SYMBOL)
        self.assertEqual(len(t._load_pending()), 1)
        engine = StateEngine(t)
        t.bind_signal_channel(CHANNEL)
        msg = engine.process(
            TradeSignal(
                action="CANCEL_PENDING",
                trading_symbol="",
                signal_channel_id=CHANNEL,
                raw_child_text="AVOIDE THIS TRADE, WAIT FOR FRESH TRADE",
            )
        )
        self.assertEqual(t._load_pending(), [])
        self.assertIn("Cancelled pending entry", msg)
        self.assertIn(PE_SYMBOL, msg)

    def test_filled_ce_stays_open_when_standalone_avoid_cancels_pending_pe(self):
        t = _trader()
        t.bind_signal_channel(CHANNEL)
        t._save_active_trade(
            CE_SYMBOL,
            "OCO-CE",
            stop_loss=450.0,
            target=541.4,
            entry_qty=20,
            remaining_qty=20,
            entry_avg_price=462.75,
            opened_at_ist="2026-12-23T12:20:00+05:30",
            entry_order_id="ENTRY-CE",
        )
        _queue(t, PE_SYMBOL)
        engine = StateEngine(t)
        msg = engine.process(
            TradeSignal(
                action="CANCEL_PENDING",
                trading_symbol="",
                signal_channel_id=CHANNEL,
                raw_child_text="AVOIDE THIS TRADE, WAIT FOR FRESH TRADE",
            )
        )
        self.assertEqual(t._load_pending(), [])
        self.assertIn("Cancelled pending entry", msg)
        active = t._load_active_trades()
        self.assertTrue(any(CE_SYMBOL in str(key) for key in active))

    def test_avoid_does_not_exit_filled_trade(self):
        t = _trader()
        t.bind_signal_channel(CHANNEL)
        t._save_active_trade(
            CE_SYMBOL,
            "OCO-CE",
            stop_loss=480.0,
            target=541.4,
            entry_qty=20,
            remaining_qty=20,
            entry_avg_price=462.75,
            opened_at_ist="2026-12-23T12:20:00+05:30",
            entry_order_id="ENTRY-CE",
        )
        engine = StateEngine(t)
        msg = engine.process(
            TradeSignal(
                action="CANCEL_PENDING",
                trading_symbol=CE_SYMBOL,
                signal_channel_id=CHANNEL,
                raw_child_text="AVOID THIS TRADE",
            )
        )
        self.assertIn("already filled", msg)
        self.assertIn("EXIT", msg)
        active = t._load_active_trades()
        self.assertTrue(any(CE_SYMBOL in str(key) for key in active))
        rec = next(v for k, v in active.items() if CE_SYMBOL in str(k))
        self.assertEqual(str(rec.get("smart_order_id") or ""), "OCO-CE")

    def test_two_pendings_without_symbol_are_refused(self):
        t = _trader()
        _queue(t, PE_SYMBOL)
        _queue(t, "SENSEX26D2482800PE", ltp=350.0)
        self.assertEqual(len(t._load_pending()), 2)
        engine = StateEngine(t)
        t.bind_signal_channel(CHANNEL)
        msg = engine.process(
            TradeSignal(
                action="CANCEL_PENDING",
                trading_symbol="",
                signal_channel_id=CHANNEL,
                raw_child_text="AVOID THIS TRADE",
            )
        )
        self.assertEqual(len(t._load_pending()), 2)
        self.assertIn("more than one queued entry", msg)

    def test_named_symbol_cancels_only_that_pending(self):
        t = _trader()
        _queue(t, PE_SYMBOL)
        _queue(t, "SENSEX26D2482800PE", ltp=350.0)
        engine = StateEngine(t)
        t.bind_signal_channel(CHANNEL)
        msg = engine.process(
            TradeSignal(
                action="CANCEL_PENDING",
                trading_symbol=PE_SYMBOL,
                signal_channel_id=CHANNEL,
                raw_child_text="CANCEL THIS TRADE",
            )
        )
        pending = t._load_pending()
        self.assertEqual(len(pending), 1)
        remaining = str(pending[0].get("trading_symbol") or "")
        self.assertIn("82800", remaining)
        self.assertIn("Cancelled pending entry", msg)

    def test_channel_filter_leaves_other_channel_queue(self):
        t = _trader()
        _queue(t, PE_SYMBOL, channel=CHANNEL)
        _queue(t, PE_SYMBOL, channel=-100999)
        notes = t.cancel_pending_entries_for_symbol(
            PE_SYMBOL, reason="AVOID/CANCEL", channel_id=CHANNEL
        )
        self.assertTrue(notes)
        pending = t._load_pending()
        self.assertEqual(len(pending), 1)
        self.assertEqual(int(pending[0].get("signal_channel_id") or 0), -100999)

    def test_pending_fsm_allows_cancel_pending(self):
        self.assertTrue(can_transition(TradeState.PENDING, "CANCEL_PENDING"))
        self.assertFalse(can_transition(TradeState.ACTIVE, "CANCEL_PENDING"))


if __name__ == "__main__":
    unittest.main()
