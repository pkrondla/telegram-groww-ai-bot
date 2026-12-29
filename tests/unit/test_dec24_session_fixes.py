"""Fixes from the 24 Dec 2026 session: fill/OCO split, series identity, parser guards."""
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
_TEST_DB_DIR = tempfile.mkdtemp(prefix="dec24-fix-tests-")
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
WEEKLY_PE = "SENSEX26D2482000PE"
MONTHLY_PE = "SENSEX26DEC82000PE"
SIGNAL_82000 = (
    "SENSEX 82000 PE\n"
    "Buy 35\n"
    "Wait for trigger\n"
    "TARGET: 45/60/80/120\n"
    "SL: 15"
)


def _trader() -> Trader:
    trader = Trader(dry_run=True, account_id="test-account", api_key="x")
    trader._save_all_trades({})
    trader.clear_pending_entries()
    trader._closed_entry_order_ids.clear()
    return trader


class TestDec24Parser(unittest.TestCase):
    def test_target_ladder_is_not_expiry(self):
        self.assertFalse(Assistant._message_states_expiry(SIGNAL_82000))
        self.assertTrue(Assistant._message_states_expiry("SENSEX 82000 PE 24 DEC"))
        self.assertTrue(Assistant._message_states_expiry("SENSEX 82000 PE 24/12"))

    @patch.object(Assistant, "_today_ist", return_value=datetime.date(2026, 12, 24))
    @patch.object(Assistant, "_now_ist")
    def test_undated_82000_pe_with_slash_targets_uses_weekly(self, mock_now, _mock_today):
        mock_now.return_value = datetime.datetime(2026, 12, 24, 13, 38, tzinfo=Assistant._IST_TZ)
        a = Assistant()
        a._call_openai = MagicMock(
            return_value={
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
        )
        parsed = a.parse_signal(
            {
                "is_reply": False,
                "parent_text": "",
                "child_text": SIGNAL_82000,
                "full_text": SIGNAL_82000,
            }
        )
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["expiry_format"], "weekly")
        self.assertEqual(parsed["trading_symbol"], WEEKLY_PE)
        self.assertEqual(parsed["entry_style"], "BREAKOUT")
        self.assertEqual(float(parsed["buy_range_min"]), 35.0)

    def test_wait_for_trigger_is_breakout(self):
        self.assertTrue(Assistant._is_breakout_entry_text(SIGNAL_82000))
        self.assertEqual(Assistant._extract_breakout_trigger(SIGNAL_82000), 35.0)
        self.assertFalse(Assistant._is_breakout_entry_text("NIFTY 25500 PE\nBuy 160\nSource 145"))

    def test_keep_target_2_keeps_158(self):
        self.assertEqual(Assistant._detect_update_tgt("KEEP TARGET 2 : 158 HERE"), 158.0)
        self.assertEqual(Assistant._extract_update_tgt_price("KEEP TARGET 2 : 158 HERE"), 158.0)
        self.assertEqual(Assistant._extract_update_tgt_leg_index("KEEP TARGET 2 : 158 HERE"), 2)

    def test_update_tgt_does_not_take_parent_ladder(self):
        a = Assistant()
        parent = "NIFTY 25400 PE\nBuy 120\nTARGETS : 140, 165\nSL: 100"
        child = "KEEP TARGET 2 : 158 HERE"
        a._call_openai = MagicMock(
            return_value={
                "is_trade": True,
                "action": "BUY",
                "official_symbol": "NIFTY",
                "stock": "NIFTY",
                "strike": "25400",
                "option_type": "PE",
                "expiry_day": "24",
                "expiry_month": "DEC",
                "expiry_year": "2026",
                "entry_range": [0, 0],
                "stop_loss": 0,
                "target": 158.0,
            }
        )
        parsed = a.parse_signal(
            {
                "is_reply": True,
                "parent_text": parent,
                "child_text": child,
                "full_text": f"[CONTEXT: {parent}] {child}",
            }
        )
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["action"], "UPDATE_TGT")
        self.assertEqual(float(parsed["target"]), 158.0)
        self.assertEqual(int(parsed.get("target_leg_index") or 0), 2)


class TestDec24Execution(unittest.TestCase):
    def test_monthly_and_weekly_are_same_channel_contract(self):
        t = _trader()
        self.assertTrue(t._same_channel_contract(MONTHLY_PE, WEEKLY_PE))
        self.assertFalse(t._same_channel_contract(WEEKLY_PE, "SENSEX26D2482500PE"))

    def test_duplicate_blocks_monthly_reentry_against_weekly_book(self):
        t = _trader()
        t.bind_signal_channel(CHANNEL)
        t._save_active_trade(
            WEEKLY_PE,
            "oco-1",
            stop_loss=15.0,
            target=45.0,
            entry_side="BUY",
            entry_qty=20,
            remaining_qty=20,
            entry_avg_price=29.9,
            entry_order_id="entry-1",
        )
        engine = StateEngine(t)
        signal = TradeSignal(
            action="BUY",
            trading_symbol=MONTHLY_PE,
            official_symbol="SENSEX",
            strike="82000",
            option_type="PE",
            expiry_day="01",
            expiry_month="DEC",
            expiry_year="2026",
            entry_range=[46.0, 46.0],
            stop_loss=15.0,
            target=60.0,
            signal_channel_id=CHANNEL,
        )
        msg = engine.process(signal)
        self.assertIn("DUPLICATE", str(msg))

    def test_sensex_quotes_prefer_bse(self):
        t = _trader()
        self.assertEqual(t._quote_exchanges_for_symbol("NSE", WEEKLY_PE)[0], "BSE")

    def test_clear_pending_is_locked_and_cancels_limits(self):
        t = _trader()
        t.place_entry_orders = True
        t.client = MagicMock()
        t.client.get_order_status.return_value = {"order_status": "ACKED"}
        t.client.cancel_order.side_effect = lambda **kw: setattr(
            t.client.get_order_status, "return_value", {"order_status": "CANCELLED"}
        )
        t._append_pending(
            {
                "id": "lim1",
                "kind": "limit_single",
                "groww_order_id": "g1",
                "segment": "FNO",
                "trading_symbol": WEEKLY_PE,
                "trade_data": {"trading_symbol": WEEKLY_PE},
            }
        )
        removed = t.clear_pending_entries()
        self.assertEqual(removed, 1)
        self.assertEqual(t._load_pending(), [])
        t.client.cancel_order.assert_called_once()
        self.assertGreaterEqual(t._pending_epoch, 1)

    def test_inflight_poll_does_not_resurrect_cleared_items(self):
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
        original_load = t._load_pending
        calls = {"n": 0}

        def _load_then_clear():
            calls["n"] += 1
            items = original_load()
            if calls["n"] == 1:
                t.clear_pending_entries()
            return items

        t._load_pending = _load_then_clear
        t._fetch_ltp = MagicMock(return_value=29.9)
        t.process_pending_queue()
        t._load_pending = original_load
        self.assertEqual(t._load_pending(), [])

    def test_filled_pending_is_not_rebought_after_oco_error(self):
        t = _trader()
        t.place_entry_orders = True
        t.client = MagicMock()
        t.client.place_order.return_value = {"groww_order_id": "mkt-1"}
        t._fetch_order_fill = MagicMock(return_value={"avg_price": 202.8, "filled_qty": 20})
        t._attach_oco_after_buy = MagicMock(side_effect=RuntimeError("Internal Server Error"))
        t._retry_protection_for_symbol = MagicMock(return_value="⚠️ unprotected")
        t._compute_order_quantity = MagicMock(return_value=20)
        t._queue_single(
            {
                "action": "BUY",
                "stock": "SENSEX26D2482500PE",
                "trading_symbol": "SENSEX26D2482500PE",
                "entry_range": [200.0, 202.0],
                "entry_style": "BREAKOUT",
                "stop_loss": 180.0,
                "target": 225.0,
                "targets": [225.0, 250.0],
                "quantity": 20,
                "signal_channel_id": CHANNEL,
            },
            "BSE",
            "SENSEX26D2482500PE",
            "FNO",
            observed_ltp=198.0,
        )
        t._fetch_ltp = MagicMock(return_value=202.8)
        first = t.process_pending_queue()
        self.assertTrue(any("Queued entry filled" in msg for msg in first))
        self.assertEqual(t._load_pending(), [])
        self.assertEqual(t.client.place_order.call_count, 1)
        second = t.process_pending_queue()
        self.assertEqual(t.client.place_order.call_count, 1)
        self.assertEqual(t._load_pending(), [])
        self.assertIsInstance(second, list)

    def test_closed_limit_fill_does_not_reopen_local_trade(self):
        t = _trader()
        t.place_entry_orders = True
        t.client = MagicMock()
        t._closed_entry_order_ids.add("lim-closed")
        msg = t._after_limit_order_filled(
            {
                "action": "BUY",
                "quantity": 20,
                "stop_loss": 15.0,
                "target": 45.0,
            },
            "BSE",
            WEEKLY_PE,
            "FNO",
            entry_order_id="lim-closed",
        )
        self.assertIn("already closed", msg)
        self.assertEqual(t._load_active_trades(), {})

    def test_exit_cancels_pending_for_same_contract(self):
        t = _trader()
        t.bind_signal_channel(CHANNEL)
        # EXIT_ALL is queued when IST market is closed (weekends / off hours).
        t._market_window_state_ist = MagicMock(return_value="open")
        t._save_active_trade(
            WEEKLY_PE,
            t.DRY_RUN_PLACEHOLDER_ORDER_ID,
            stop_loss=15.0,
            target=45.0,
            entry_side="BUY",
            entry_qty=20,
            remaining_qty=20,
            entry_avg_price=29.9,
        )
        t._queue_single(
            {
                "action": "BUY",
                "stock": WEEKLY_PE,
                "trading_symbol": WEEKLY_PE,
                "entry_range": [46.0, 46.0],
                "entry_style": "BREAKOUT",
                "stop_loss": 15.0,
                "target": 60.0,
                "signal_channel_id": CHANNEL,
            },
            "BSE",
            WEEKLY_PE,
            "FNO",
            observed_ltp=22.0,
        )
        msg = t.execute_trade(
            {
                "action": "EXIT_ALL",
                "stock": WEEKLY_PE,
                "trading_symbol": WEEKLY_PE,
                "signal_channel_id": CHANNEL,
            }
        )
        self.assertIn("DRY RUN", str(msg))
        self.assertEqual(t._load_pending(), [])
        self.assertEqual(t._load_active_trades(), {})

    def test_target_hit_cancels_queued_breakout(self):
        t = _trader()
        t.bind_signal_channel(CHANNEL)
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
        signal = TradeSignal(
            action="RECONCILE",
            trading_symbol=WEEKLY_PE,
            official_symbol="SENSEX",
            strike="82000",
            option_type="PE",
            signal_channel_id=CHANNEL,
        )
        msg = engine.process(signal)
        self.assertEqual(t._load_pending(), [])
        self.assertTrue("Cancelled pending" in str(msg) or "no longer active" in str(msg).lower() or "RECONCILE" in str(msg))

    def test_wait_for_trigger_queues_instead_of_marketable_limit(self):
        t = _trader()
        t.place_entry_orders = True
        t._resolve_option_instrument = MagicMock(
            return_value=("BSE", WEEKLY_PE, "FNO", {"lot_size": 20})
        )
        t._extract_lot_size = MagicMock(return_value=20)
        t._compute_order_quantity = MagicMock(return_value=20)
        t._fetch_ltp = MagicMock(return_value=29.9)
        t._queue_single = MagicMock(return_value="QUEUED")
        t._place_limit_and_queue = MagicMock(return_value="LIMIT")
        t._finalize_option_order = MagicMock(return_value="FILLED")
        Config.ENTRY_QUEUE_ENABLED = True
        Config.ENTRY_SINGLE_LIMIT_ORDER = True
        msg = t._execute_option_entry(
            {
                "action": "BUY",
                "stock": WEEKLY_PE,
                "trading_symbol": WEEKLY_PE,
                "entry_style": "BREAKOUT",
                "entry_range": [35.0, 35.0],
                "stop_loss": 15.0,
                "target": 45.0,
                "targets": [45.0, 60.0, 80.0],
                "signal_channel_id": CHANNEL,
                "raw_child_text": SIGNAL_82000,
            }
        )
        self.assertEqual(msg, "QUEUED")
        t._place_limit_and_queue.assert_not_called()
        t._finalize_option_order.assert_not_called()
