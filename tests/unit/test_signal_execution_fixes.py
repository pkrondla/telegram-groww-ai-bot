"""Fixes from the 21 Dec 2026 session: breakout wait, channel-0 fills, parser guards."""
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
_TEST_DB_DIR = tempfile.mkdtemp(prefix="signal-fix-tests-")
os.environ["DB_PATH"] = str(Path(_TEST_DB_DIR) / "trading_bot.db")

growwapi_stub = types.ModuleType("growwapi")


class _FakeAPI:
    SMART_ORDER_TYPE_OCO = "OCO"


growwapi_stub.GrowwAPI = _FakeAPI
sys.modules.setdefault("growwapi", growwapi_stub)
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from src.core.config import Config  # noqa: E402
from src.core.logger import redact_secrets  # noqa: E402
from src.core.models import TradeSignal  # noqa: E402
from src.integrations.ai.assistant import Assistant  # noqa: E402
from src.persistence import db as db_module  # noqa: E402
from src.persistence.db import Database  # noqa: E402
from src.trading.execution.book_key import book_key  # noqa: E402
from src.trading.execution import multi_account_manager as mam_module  # noqa: E402
from src.trading.execution import trader as trader_module  # noqa: E402
from src.trading.execution.trader import Trader  # noqa: E402
from src.trading.state.state_engine import StateEngine  # noqa: E402

# Discover may import Config/db before this module sets DB_PATH. Rebind so
# these tests never write the live trading_bot.db.
Config.DB_PATH = os.environ["DB_PATH"]
_ISOLATED_DB = Database(Config.DB_PATH)
db_module.db = _ISOLATED_DB
trader_module.db = _ISOLATED_DB
mam_module.db = _ISOLATED_DB
_queue_module = sys.modules.get("src.trading.state.queue_manager")
if _queue_module is not None:
    _queue_module.db = _ISOLATED_DB

CHANNEL = -1002747285349
SYMBOL = "NIFTY26D2225700PE"


def _trader() -> Trader:
    trader = Trader(dry_run=True, account_id="test-account", api_key="x")
    trader._save_all_trades({})
    trader.clear_pending_entries()
    return trader


class TestParserGuards(unittest.TestCase):
    def test_buy_above_is_breakout(self):
        self.assertTrue(Assistant._is_breakout_entry_text("NIFTY 22 DEC 25700 PE\nBuy above 170"))
        self.assertFalse(Assistant._is_breakout_entry_text("CMP 38-42\nSL 22"))

    def test_scoreboard_question_is_not_exit(self):
        text = "How many traders booked profit in 25500 ce trade\n\n@Anyqueries"
        self.assertTrue(Assistant._is_non_instruction_exit_text(text))
        a = Assistant()
        self.assertIsNone(a._detect_forced_intent(text, text))
        raw = a.parse_signal(
            {
                "is_reply": False,
                "parent_text": "",
                "child_text": text,
                "full_text": text,
            }
        )
        self.assertIsNone(raw)

    def test_book_profit_instruction_still_exits(self):
        a = Assistant()
        self.assertEqual(a._detect_forced_intent("BOOK PROFIT", "BOOK PROFIT"), ("EXIT_ALL", None))

    def test_extend_range_requires_ceiling_phrase(self):
        a = Assistant()
        a._call_openai = MagicMock(
            return_value={
                "is_trade": True,
                "action": "EXTEND_RANGE",
                "official_symbol": "NIFTY",
                "stock": "NIFTY",
                "strike": "25500",
                "option_type": "CE",
                "expiry_day": "22",
                "expiry_month": "DEC",
                "expiry_year": "2026",
                "entry_range": [155.0, 180.0],
                "stop_loss": 140.0,
                "target": 165.0,
            }
        )
        raw = a.parse_signal(
            {
                "is_reply": True,
                "parent_text": "NIFTY 22 DEC 25500 ce\nBuy above 155\nSL 140",
                "child_text": "155 to 180",
                "full_text": "[CONTEXT: NIFTY 22 DEC 25500 ce] 155 to 180",
            }
        )
        self.assertIsNone(raw)
        data, reason = a._validate_intent(
            {
                "is_trade": True,
                "action": "EXTEND_RANGE",
                "official_symbol": "NIFTY",
                "stock": "NIFTY",
                "strike": "25500",
                "option_type": "CE",
                "entry_range": [155.0, 180.0],
            },
            child_text="155 to 180",
            parent_text="NIFTY 22 DEC 25500 ce",
            is_reply=True,
        )
        self.assertIsNone(data)
        self.assertEqual(reason, "extend_range_without_ceiling_phrase")

    def test_apply_entry_style_sets_breakout(self):
        a = Assistant()
        data = a._apply_entry_style({"action": "BUY"}, "Buy above 155")
        self.assertEqual(data["entry_style"], "BREAKOUT")


class TestBreakoutEntry(unittest.TestCase):
    def test_below_trigger_queues_and_does_not_limit(self):
        t = _trader()
        t.place_entry_orders = True
        t._queue_single = MagicMock(return_value="QUEUED")
        t._place_limit_and_queue = MagicMock(return_value="LIMIT")
        t._finalize_option_order = MagicMock(return_value="FILLED")
        ready = t._ltp_ready_for_entry(
            {"action": "BUY", "entry_style": "BREAKOUT", "entry_range": [170.0, 170.0], "stop_loss": 155, "target": 180},
            151.8,
        )
        self.assertFalse(ready)
        self.assertTrue(
            t._ltp_ready_for_entry(
                {
                    "action": "BUY",
                    "entry_style": "BREAKOUT",
                    "entry_range": [170.0, 170.0],
                    "stop_loss": 155,
                    "target": 180,
                },
                171.0,
            )
        )

    def test_execute_breakout_below_trigger_queues(self):
        t = _trader()
        t.place_entry_orders = True
        t._resolve_option_instrument = MagicMock(
            return_value=("NSE", SYMBOL, "FNO", {"lot_size": 65})
        )
        t._extract_lot_size = MagicMock(return_value=65)
        t._compute_order_quantity = MagicMock(return_value=65)
        t._fetch_ltp = MagicMock(return_value=151.8)
        t._queue_single = MagicMock(return_value="QUEUED")
        t._place_limit_and_queue = MagicMock(return_value="LIMIT")
        Config.ENTRY_QUEUE_ENABLED = True
        msg = t._execute_option_entry(
            {
                "action": "BUY",
                "stock": SYMBOL,
                "trading_symbol": SYMBOL,
                "entry_style": "BREAKOUT",
                "entry_range": [170.0, 170.0],
                "stop_loss": 155.0,
                "target": 180.0,
                "signal_channel_id": CHANNEL,
            }
        )
        self.assertEqual(msg, "QUEUED")
        t._queue_single.assert_called_once()
        t._place_limit_and_queue.assert_not_called()


class TestChannelZeroLookup(unittest.TestCase):
    def test_channel_zero_slice_matches_live_channel(self):
        t = _trader()
        t.bind_signal_channel(CHANNEL)
        t._save_all_trades(
            {
                book_key(0, SYMBOL): {
                    "smart_order_id": "OCO1",
                    "entry_qty": 65,
                    "remaining_qty": 65,
                    "fsm_state": "ACTIVE",
                    "signal_channel_id": 0,
                }
            }
        )
        self.assertTrue(t.has_open_slice(CHANNEL, SYMBOL))
        self.assertEqual(t.resolve_active_symbol(SYMBOL), SYMBOL)
        self.assertEqual(t._lookup_key(SYMBOL), book_key(0, SYMBOL))

    def test_pending_fill_persists_signal_channel(self):
        t = _trader()
        t.bind_signal_channel(0)
        t._queue_single(
            {
                "action": "BUY",
                "stock": SYMBOL,
                "trading_symbol": SYMBOL,
                "signal_channel_id": CHANNEL,
                "entry_range": [170.0, 172.0],
                "quantity": 65,
            },
            "NSE",
            SYMBOL,
            "FNO",
            observed_ltp=151.8,
        )
        pending = t._load_pending()
        self.assertEqual(int(pending[0]["signal_channel_id"]), CHANNEL)
        t.bind_signal_channel(int(pending[0]["signal_channel_id"]))
        t._save_active_trade(
            SYMBOL,
            "OCO2",
            stop_loss=155,
            target=180,
            entry_side="BUY",
            entry_qty=65,
            remaining_qty=65,
            entry_avg_price=171.0,
            entry_order_id="OID1",
        )
        book = t._load_active_trades()
        self.assertIn(book_key(CHANNEL, SYMBOL), book)
        self.assertNotIn(book_key(0, SYMBOL), book)


class TestDuplicatePendingGuard(unittest.TestCase):
    def test_pending_symbol_blocks_second_buy(self):
        class _T:
            account_id = "acc"

            def __init__(self):
                self.active = {}
                self.pending = [
                    {
                        "trading_symbol": SYMBOL,
                        "signal_channel_id": CHANNEL,
                        "trade_data": {"trading_symbol": SYMBOL, "signal_channel_id": CHANNEL},
                    }
                ]
                self.executed = []
                self._channel = 0

            def bind_signal_channel(self, channel_id):
                self._channel = int(channel_id or 0)

            def current_signal_channel(self):
                return self._channel

            def slice_lock(self, channel_id, symbol):
                from contextlib import nullcontext
                return nullcontext()

            def has_open_slice(self, channel_id, symbol):
                return False

            def has_pending_slice(self, channel_id, symbol):
                return True

            def _load_active_trades(self):
                return self.active

            def execute_trade(self, data):
                self.executed.append(data)
                return "OK"

        engine = StateEngine(_T())
        result = engine.process(
            TradeSignal(
                action="BUY",
                official_symbol="NIFTY",
                trading_symbol=SYMBOL,
                strike="25700",
                option_type="PE",
                expiry_day="22",
                expiry_month="DEC",
                expiry_year="2026",
                entry_range=[170.0, 170.0],
                stop_loss=155.0,
                target=180.0,
                signal_channel_id=CHANNEL,
                entry_style="BREAKOUT",
            )
        )
        self.assertIn("DUPLICATE", result)


class TestAdditionalFillQty(unittest.TestCase):
    def test_second_fill_adds_quantity(self):
        t = _trader()
        t.bind_signal_channel(CHANNEL)
        t._save_active_trade(
            SYMBOL,
            "",
            entry_side="BUY",
            entry_qty=65,
            remaining_qty=65,
            entry_avg_price=151.85,
            entry_order_id="OID1",
            stop_loss=155,
            target=180,
        )
        t._save_active_trade(
            SYMBOL,
            "",
            entry_side="BUY",
            entry_qty=65,
            remaining_qty=65,
            entry_avg_price=147.45,
            entry_order_id="OID2",
            stop_loss=155,
            target=180,
        )
        rec = t._get_active_trade_record(SYMBOL)
        self.assertEqual(int(rec["remaining_qty"]), 130)
        self.assertEqual(int(rec["entry_qty"]), 130)


class TestRedactSecrets(unittest.TestCase):
    def test_bot_url_and_raw_token_are_stripped(self):
        sample = "url=/bot123456789:AAHxxxxxxxxxxxxxxxxxxxxxxxxxxx/getUpdates token 123456789:AAHxxxxxxxxxxxxxxxxxxxxxxxxxxx"
        redacted = redact_secrets(sample)
        self.assertNotIn("AAHxxxxxxxxxxxxxxxxxxxxxxxxxxx", redacted)
        self.assertIn("REDACTED", redacted)


class TestActiveBookRoundTrip(unittest.TestCase):
    def test_db_keeps_channel_zero_row(self):
        with tempfile.TemporaryDirectory() as tmp:
            database = Database(str(Path(tmp) / "book.db"))
            database.upsert_active_trade(SYMBOL, {"stop_loss": 155}, "acc", channel_id=0)
            book = database.get_active_trades("acc")
            self.assertIn(book_key(0, SYMBOL), book)
            database.close()


if __name__ == "__main__":
    unittest.main()
