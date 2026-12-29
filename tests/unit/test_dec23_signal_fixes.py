"""Parser / execution / bind fixes from the 23 Dec 2026 session."""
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
_TEST_DB_DIR = tempfile.mkdtemp(prefix="dec23-fix-tests-")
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
NIFTY_PE_PARENT = (
    "NIFTY 25500 PE\nBuy 160\nSource 145\nTARGET: 180/200/220"
)
SENSEX_PE_PARENT = "SENSEX 83000 PE\nbuy above 480\nTARGET: 500/530/560\nSL: 450"


def _trader() -> Trader:
    trader = Trader(dry_run=True, account_id="test-account", api_key="x")
    trader._save_all_trades({})
    trader.clear_pending_entries()
    return trader


class TestDec23Parser(unittest.TestCase):
    def test_source_alias_is_stop_loss(self):
        self.assertEqual(Assistant._extract_signal_stop_loss(NIFTY_PE_PARENT), 145.0)

    def test_parse_repairs_source_sl_when_llm_returns_zero(self):
        a = Assistant()
        a._call_openai = MagicMock(
            return_value={
                "is_trade": True,
                "action": "BUY",
                "official_symbol": "NIFTY",
                "stock": "NIFTY",
                "strike": "25500",
                "option_type": "PE",
                "expiry_day": "22",
                "expiry_month": "DEC",
                "expiry_year": "2026",
                "entry_range": [160.0, 160.0],
                "stop_loss": 0,
                "target": 180.0,
            }
        )
        parsed = a.parse_signal(
            {
                "is_reply": False,
                "parent_text": "",
                "child_text": NIFTY_PE_PARENT,
                "full_text": NIFTY_PE_PARENT,
            }
        )
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["action"], "BUY")
        self.assertEqual(float(parsed["stop_loss"]), 145.0)

    def test_sl_shift_is_trail_with_price(self):
        a = Assistant()
        self.assertEqual(Assistant._extract_trail_sl_price("Sl shift 160"), 160.0)
        self.assertEqual(Assistant._extract_trail_sl_price("SL SHIFTED TO 180"), 180.0)
        self.assertEqual(a._detect_forced_intent("Sl shift 160", "Sl shift 160"), ("TRAIL_SL", 160.0))
        self.assertEqual(a._detect_forced_intent("SL SHIFTED TO 180", "SL SHIFTED TO 180"), ("TRAIL_SL", 180.0))

    def test_booked_early_recap_is_not_exit(self):
        text = "we booked early profit"
        a = Assistant()
        self.assertTrue(Assistant._is_non_instruction_exit_text(text))
        self.assertIsNone(a._detect_forced_intent(text, text))
        self.assertIsNone(
            a.parse_signal(
                {
                    "is_reply": True,
                    "parent_text": "NIFTY 25500 CE BUY 140 SL 125",
                    "child_text": text,
                    "full_text": f"[CONTEXT: NIFTY 25500 CE BUY 140 SL 125] {text}",
                }
            )
        )

    def test_book_profit_instruction_still_exits(self):
        a = Assistant()
        self.assertEqual(a._detect_forced_intent("BOOK PROFIT", "BOOK PROFIT"), ("EXIT_ALL", None))
        self.assertEqual(a._detect_forced_intent("BOOKED PROFIT", "BOOKED PROFIT"), ("EXIT_ALL", None))

    def test_strategy_post_is_not_trail(self):
        text = "TRADING RULES\nTRAIL SL MUST BE USED\nGOLDEN RULE"
        a = Assistant()
        self.assertTrue(Assistant._is_non_actionable_strategy_text(text))
        self.assertIsNone(a._detect_forced_intent(text, text))
        self.assertIsNone(
            a.parse_signal(
                {"is_reply": False, "parent_text": "", "child_text": text, "full_text": text}
            )
        )

    def test_no_price_trail_sets_policy(self):
        a = Assistant()
        a._llm_parse_forced = MagicMock(
            return_value={
                "is_trade": True,
                "action": "TRAIL_SL",
                "official_symbol": "NIFTY",
                "stock": "NIFTY",
                "strike": "25500",
                "option_type": "PE",
                "expiry_day": "22",
                "expiry_month": "DEC",
                "expiry_year": "2026",
                "entry_range": [0, 0],
                "stop_loss": 0,
                "target": 0,
            }
        )
        raw = a.parse_signal(
            {
                "is_reply": True,
                "parent_text": NIFTY_PE_PARENT,
                "child_text": "trail sl",
                "full_text": f"[CONTEXT: {NIFTY_PE_PARENT}] trail sl",
            }
        )
        self.assertIsNotNone(raw)
        self.assertEqual(raw["action"], "TRAIL_SL")
        self.assertTrue(raw.get("trail_policy"))
        self.assertEqual(float(raw.get("stop_loss") or 0), 0.0)

    def test_reentry_above_price_is_buy(self):
        a = Assistant()
        a._llm_parse_forced = MagicMock(
            return_value={
                "is_trade": True,
                "action": "EXTEND_RANGE",
                "official_symbol": "SENSEX",
                "stock": "SENSEX",
                "strike": "83000",
                "option_type": "PE",
                "expiry_day": "01",
                "expiry_month": "DEC",
                "expiry_year": "2026",
                "entry_range": [480.0, 505.0],
                "stop_loss": 450.0,
                "target": 500.0,
            }
        )
        child = "Above 505 again take new entry"
        raw = a.parse_signal(
            {
                "is_reply": True,
                "parent_text": SENSEX_PE_PARENT,
                "child_text": child,
                "full_text": f"[CONTEXT: {SENSEX_PE_PARENT}] {child}",
            }
        )
        self.assertIsNotNone(raw)
        self.assertEqual(raw["action"], "BUY")
        self.assertEqual(float(raw["buy_range_min"]), 505.0)
        self.assertEqual(raw["entry_style"], "BREAKOUT")

    def test_same_level_reentry_uses_parent_range(self):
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
        self.assertEqual(float(raw["buy_range_min"]), 140.0)
        self.assertEqual(float(raw["stop_loss"]), 125.0)

    @patch.object(Assistant, "_today_ist", return_value=datetime.date(2026, 12, 23))
    @patch.object(Assistant, "_now_ist")
    def test_undated_index_buy_uses_current_week(self, mock_now, _mock_today):
        mock_now.return_value = datetime.datetime(2026, 12, 23, 10, 12, tzinfo=Assistant._IST_TZ)
        a = Assistant()
        a._call_openai = MagicMock(
            return_value={
                "is_trade": True,
                "action": "BUY",
                "official_symbol": "SENSEX",
                "stock": "SENSEX",
                "strike": "82500",
                "option_type": "CE",
                "expiry_day": "01",
                "expiry_month": "DEC",
                "expiry_year": "2026",
                "entry_range": [335.0, 335.0],
                "stop_loss": 300.0,
                "target": 380.0,
            }
        )
        text = "SENSEX 82500 CE BUY 335"
        parsed = a.parse_signal(
            {"is_reply": False, "parent_text": "", "child_text": text, "full_text": text}
        )
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["expiry_day"], "24")
        self.assertEqual(parsed["expiry_format"], "weekly")
        self.assertIn("26D24", str(parsed["trading_symbol"]))

    def test_month_only_factory_still_monthly(self):
        data = {
            "official_symbol": "SENSEX",
            "stock": "SENSEX",
            "strike": "82500",
            "option_type": "CE",
            "expiry_day": "01",
            "expiry_month": "DEC",
            "expiry_year": "2026",
            "entry_range": [335.0, 335.0],
        }
        with patch.object(Assistant, "_expiry_is_stale", return_value=False):
            out = Assistant()._apply_symbol_factory(data)
        self.assertEqual(out["expiry_format"], "monthly")
        self.assertEqual(out["trading_symbol"], "SENSEX26DEC82500CE")


class TestDec23ExecutionAndBind(unittest.TestCase):
    def test_pending_limit_cancelled_when_ltp_past_t1(self):
        t = _trader()
        t.client = MagicMock()
        t.place_entry_orders = True
        t.client.get_order_status.return_value = {"status": "OPEN"}
        t.client.cancel_order.side_effect = lambda **kw: setattr(
            t.client.get_order_status, "return_value", {"status": "CANCELLED"}
        )
        t._order_status_filled = MagicMock(return_value=False)
        t._order_status_bad_terminal = MagicMock(return_value=False)
        t._append_pending(
            {
                "id": "lim1",
                "kind": "limit_single",
                "expires_at": 9e12,
                "exchange": "NSE",
                "trading_symbol": "NIFTY26D2225500PE",
                "segment": "FNO",
                "groww_order_id": "OID-1",
                "trade_data": {
                    "action": "BUY",
                    "entry_range": [160.0, 160.0],
                    "stop_loss": 145.0,
                    "target": 180.0,
                    "targets": [180.0, 200.0, 220.0],
                },
                "signal_channel_id": CHANNEL,
            }
        )
        t._fetch_ltp = MagicMock(return_value=185.0)
        msgs = t.process_pending_queue()
        self.assertTrue(any("SKIP BUY" in m for m in msgs))
        self.assertEqual(t._load_pending(), [])
        t.client.cancel_order.assert_called()

    def test_reconcile_cancels_pending_entry(self):
        t = _trader()
        t._queue_single(
            {
                "action": "BUY",
                "stock": "NIFTY26D2225500PE",
                "trading_symbol": "NIFTY26D2225500PE",
                "entry_range": [160.0, 160.0],
                "stop_loss": 145.0,
                "target": 180.0,
                "targets": [180.0],
                "signal_channel_id": CHANNEL,
            },
            "NSE",
            "NIFTY26D2225500PE",
            "FNO",
            observed_ltp=150.0,
        )
        self.assertEqual(len(t._load_pending()), 1)
        engine = StateEngine(t)
        t.bind_signal_channel(CHANNEL)
        msg = engine.process(
            TradeSignal(
                action="RECONCILE",
                trading_symbol="NIFTY26D2225500PE",
                signal_channel_id=CHANNEL,
                raw_child_text="TARGET 1 DONE",
            )
        )
        self.assertEqual(t._load_pending(), [])
        self.assertTrue(msg)

    def test_exit_all_recency_bind_when_multiple_open(self):
        active = {
            "NIFTY26D2225500PE": {
                "smart_order_id": "OCO-1",
                "fsm_state": "ACTIVE",
                "entry_qty": 65,
                "remaining_qty": 65,
                "opened_at_ist": "2026-12-23T09:31:00+05:30",
            },
            "NIFTY26D2225500CE": {
                "smart_order_id": "OCO-2",
                "fsm_state": "ACTIVE",
                "entry_qty": 65,
                "remaining_qty": 65,
                "opened_at_ist": "2026-12-23T09:49:00+05:30",
            },
        }
        self.assertIsNone(StateEngine.unique_filled_active_symbol(active, CHANNEL))
        self.assertEqual(
            StateEngine.most_recent_filled_active_symbol(active, CHANNEL),
            "NIFTY26D2225500CE",
        )

    def test_history_fill_matches_exchange_prefixed_symbol(self):
        inferred = Trader._infer_exit_fill_from_history_payload(
            symbol="NIFTY26D2225500CE",
            entry_side="BUY",
            payload={
                "orders": [
                    {
                        "trading_symbol": "NSE_NIFTY26D2225500CE",
                        "transaction_type": "SELL",
                        "status": "FILLED",
                        "average_price": 124.25,
                        "filled_quantity": 65,
                    }
                ]
            },
        )
        self.assertIsNotNone(inferred)
        self.assertAlmostEqual(float(inferred["exit_price"]), 124.25)
        self.assertEqual(int(inferred["exit_qty"]), 65)

    def test_trail_policy_survives_trade_signal_roundtrip(self):
        signal = TradeSignal.from_dict(
            {
                "action": "TRAIL_SL",
                "stock": "NIFTY26D2225500PE",
                "trading_symbol": "NIFTY26D2225500PE",
                "stop_loss": 0,
                "trail_policy": True,
            }
        )
        self.assertTrue(signal.trail_policy)
        self.assertTrue(signal.to_legacy_dict()["trail_policy"])


if __name__ == "__main__":
    unittest.main()
