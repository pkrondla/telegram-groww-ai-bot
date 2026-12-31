"""Parser / protection / entry fixes from the 31 Dec 2026 session."""
from __future__ import annotations

import datetime
import os
import sys
import tempfile
import time
import types
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

os.environ.setdefault("TELEGRAM_API_ID", "1")
os.environ.setdefault("TELEGRAM_API_HASH", "x")
os.environ.setdefault("TELEGRAM_SIGNAL_CHAT_IDS", "-100111")
os.environ.setdefault("TELEGRAM_ADMIN_ID", "1")
os.environ.setdefault("OPENAI_API_KEY", "x")
_TEST_DB_DIR = tempfile.mkdtemp(prefix="dec31-fix-tests-")
os.environ["DB_PATH"] = str(Path(_TEST_DB_DIR) / "trading_bot.db")

growwapi_stub = types.ModuleType("growwapi")


class _FakeAPI:
    SMART_ORDER_TYPE_OCO = "OCO"


growwapi_stub.GrowwAPI = _FakeAPI
sys.modules.setdefault("growwapi", growwapi_stub)
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from src.core.config import Config  # noqa: E402

Config.NEW_ENTRY_CUTOFF_ENABLED = False
Config.SIGNAL_REORDER_WINDOW_SEC = 0
from src.core.models import TradeSignal  # noqa: E402
from src.integrations.ai.assistant import Assistant  # noqa: E402
from src.integrations.telegram.listener import BotListener  # noqa: E402
from src.integrations.telegram.split_signals import SplitSignalCoordinator, Turn  # noqa: E402
from src.persistence import db as db_module  # noqa: E402
from src.persistence.db import Database  # noqa: E402
from src.trading.execution import multi_account_manager as mam_module  # noqa: E402
from src.trading.execution import trader as trader_module  # noqa: E402
from src.trading.execution.protection_fallback import is_dead_order_error  # noqa: E402
from src.trading.execution.trader import Trader  # noqa: E402
from src.trading.state.state_engine import StateEngine  # noqa: E402

Config.DB_PATH = os.environ["DB_PATH"]
_ISOLATED_DB = Database(Config.DB_PATH)
db_module.db = _ISOLATED_DB
trader_module.db = _ISOLATED_DB
mam_module.db = _ISOLATED_DB

CHANNEL = -1002747285349
SYMBOL = "SENSEX26DEC82000CE"


def _trader() -> Trader:
    trader = Trader(dry_run=True, account_id="test-account", api_key="x")
    trader._save_all_trades({})
    trader.clear_pending_entries()
    trader._closed_entry_order_ids.clear()
    trader.bind_signal_channel(CHANNEL)
    trader._market_window_state_ist = MagicMock(return_value="open")
    trader._resolve_option_instrument = MagicMock(
        return_value=("BSE", SYMBOL, "FNO", {"lot_size": 20})
    )
    trader._extract_lot_size = MagicMock(return_value=20)
    trader._compute_order_quantity = MagicMock(return_value=20)
    trader.place_entry_orders = True
    return trader


class TestDec31ParserFixes(unittest.TestCase):
    def test_touch_sl_is_exit_not_reentry(self):
        a = Assistant()
        text = "New entry touch sl"
        self.assertTrue(Assistant._is_sl_hit_management_text(text))
        self.assertFalse(Assistant._is_reentry_instruction(text))
        self.assertFalse(a._is_revised_setup_reply(text))
        self.assertEqual(a._detect_forced_intent(text, text), ("EXIT_ALL", None))

    def test_parent_contract_accepts_sensex_at_strike(self):
        contract = Assistant()._parent_contract("Sensex at 82000 pe\nBuy 360")
        self.assertIsNotNone(contract)
        self.assertEqual(contract["strike"], "82000")
        self.assertEqual(contract["option_type"], "PE")

    def test_premium_strike_is_replaced_from_parent(self):
        a = Assistant()
        data = {
            "action": "BUY",
            "official_symbol": "SENSEX",
            "stock": "SENSEX",
            "strike": "360",
            "option_type": "PE",
            "expiry_day": "31",
            "expiry_month": "DEC",
            "expiry_year": "2026",
        }
        repaired = a._reject_premium_as_strike(data, "Sensex at 82000 pe\nBuy 360")
        self.assertIsNotNone(repaired)
        self.assertEqual(str(repaired.get("strike")), "82000")

    def test_premium_strike_without_parent_is_rejected(self):
        data = {
            "action": "BUY",
            "official_symbol": "SENSEX",
            "stock": "SENSEX26DEC360PE",
            "trading_symbol": "SENSEX26DEC360PE",
            "strike": "360",
            "option_type": "PE",
        }
        self.assertIsNone(Assistant()._reject_premium_as_strike(data, ""))


class TestDec31EntryFixes(unittest.TestCase):
    def test_slight_overshoot_queues_pullback(self):
        t = _trader()
        t._fetch_ltp = MagicMock(return_value=74.3)
        t._finalize_option_order = MagicMock(return_value="FILLED")
        Config.ENTRY_QUEUE_ENABLED = True
        msg = t._execute_option_entry(
            {
                "action": "BUY",
                "stock": SYMBOL,
                "trading_symbol": SYMBOL,
                "entry_style": "RANGE",
                "entry_range": [70.0, 70.0],
                "stop_loss": 50.0,
                "target": 90.0,
                "targets": [90.0, 110.0],
                "signal_channel_id": CHANNEL,
            }
        )
        self.assertIn("Waiting for a pullback", str(msg))
        t._finalize_option_order.assert_not_called()
        self.assertEqual(len(t._load_pending()), 1)
        self.assertTrue((t._load_pending()[0].get("trade_data") or {}).get("pullback_wait"))

    def test_far_overshoot_still_skips(self):
        t = _trader()
        t._fetch_ltp = MagicMock(return_value=95.0)
        t._finalize_option_order = MagicMock(return_value="FILLED")
        msg = t._execute_option_entry(
            {
                "action": "BUY",
                "stock": SYMBOL,
                "trading_symbol": SYMBOL,
                "entry_style": "RANGE",
                "entry_range": [70.0, 70.0],
                "stop_loss": 50.0,
                "target": 150.0,
                "targets": [150.0],
                "signal_channel_id": CHANNEL,
            }
        )
        self.assertIn("Not waiting for a pullback", str(msg))
        self.assertEqual(t._load_pending(), [])

    def test_thin_t1_reward_waits(self):
        t = _trader()
        t._fetch_ltp = MagicMock(return_value=412.0)
        t._finalize_option_order = MagicMock(return_value="FILLED")
        Config.ENTRY_QUEUE_ENABLED = True
        msg = t._execute_option_entry(
            {
                "action": "BUY",
                "stock": "SENSEX26DEC81500CE",
                "trading_symbol": "SENSEX26DEC81500CE",
                "entry_style": "BREAKOUT",
                "entry_range": [400.0, 400.0],
                "stop_loss": 360.0,
                "target": 420.0,
                "targets": [420.0, 460.0],
                "signal_channel_id": CHANNEL,
            }
        )
        self.assertIn("almost no reward", str(msg))
        t._finalize_option_order.assert_not_called()

    def test_breakout_spike_waits_for_clear_fill(self):
        t = _trader()
        trade = {
            "action": "BUY",
            "entry_style": "BREAKOUT",
            "entry_range": [400.0, 402.0],
            "stop_loss": 360.0,
            "target": 450.0,
            "targets": [450.0],
        }
        self.assertFalse(t._breakout_clear_to_enter(trade, 412.0))
        self.assertTrue(t._breakout_clear_to_enter(trade, 403.0))
        trade["channel_active"] = True
        self.assertTrue(t._breakout_clear_to_enter(trade, 412.0))
        thin = dict(trade, channel_active=True, target=420.0, targets=[420.0])
        self.assertFalse(t._breakout_clear_to_enter(thin, 412.0))


class TestDec31ProtectionAndBind(unittest.TestCase):
    def test_dead_order_error_matches_groww_today_message(self):
        self.assertTrue(is_dead_order_error("Order status is available only for orders placed today"))
        self.assertTrue(Trader._is_stale_oco_error("Order status is available only for orders placed today"))

    def test_blank_trail_binds_latest_parent_not_leftover(self):
        t = _trader()
        t._save_active_trade(
            "SENSEX26DEC81500CE",
            "oco-old",
            stop_loss=360.0,
            target=420.0,
            entry_side="BUY",
            entry_qty=20,
            remaining_qty=20,
            entry_avg_price=415.0,
            entry_order_id="entry-old",
        )
        t.remember_channel_parent(CHANNEL, SYMBOL)
        engine = StateEngine(t)
        engine._bind_channel(CHANNEL)
        resolved = engine._resolve_management_symbol("", action="TRAIL_SL")
        self.assertIsNone(resolved)

        t._save_active_trade(
            SYMBOL,
            "oco-new",
            stop_loss=30.0,
            target=90.0,
            entry_side="BUY",
            entry_qty=20,
            remaining_qty=20,
            entry_avg_price=40.0,
            entry_order_id="entry-new",
        )
        resolved = engine._resolve_management_symbol("", action="TRAIL_SL")
        self.assertEqual(resolved, SYMBOL)

    def test_sync_honors_backoff_after_initialize(self):
        t = _trader()
        state = {
            "key": SYMBOL,
            "symbol": SYMBOL,
            "initialized": True,
            "last_error": "Order status is available only for orders placed today",
            "next_retry": time.time() + 60,
            "pairs": [],
            "native": [],
        }
        t._pf_get = MagicMock(return_value=state)
        t._load_active_trades = MagicMock(return_value={SYMBOL: {"identity": ""}})
        t._normalize_active_trade_record = MagicMock(side_effect=lambda rec: rec or {})
        t._pf_refresh_all = MagicMock()
        t._pf_sync(state)
        t._pf_refresh_all.assert_not_called()


class TestDec31ListenerHelpers(unittest.TestCase):
    def test_caution_and_active_phrases(self):
        self.assertTrue(BotListener._is_breakout_caution_text("Don't take on spike wait for clear breakout"))
        self.assertTrue(BotListener._is_breakout_caution_text("Wait for level"))
        self.assertTrue(BotListener._is_channel_active_text("Active"))
        self.assertFalse(BotListener._is_channel_active_text("Active book"))

    def test_send_time_orders_turns(self):
        first = Turn(order=10, seq=1, text="BUY", reply=False, sent=100.0)
        second = Turn(order=11, seq=2, text="WAIT", reply=False, sent=90.0)
        self.assertLess(
            SplitSignalCoordinator.position(second, first),
            SplitSignalCoordinator.position(first, second),
        )


if __name__ == "__main__":
    unittest.main()
