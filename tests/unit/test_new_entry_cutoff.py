"""New-entry cutoff: 15:15 IST skip, queued fills until 15:20, management still runs."""
from __future__ import annotations

import datetime
import os
import sys
import threading
import time
import unittest
from unittest.mock import patch

import pytz

os.environ.setdefault("TELEGRAM_API_ID", "1")
os.environ.setdefault("TELEGRAM_API_HASH", "x")
os.environ.setdefault("TELEGRAM_SIGNAL_CHAT_IDS", "-100123")
os.environ.setdefault("TELEGRAM_ADMIN_ID", "42")
os.environ.setdefault("OPENAI_API_KEY", "x")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from src.core.config import Config  # noqa: E402
from src.core.models import TradeLeg, TradeSignal  # noqa: E402
from src.integrations.telegram.listener import BotListener  # noqa: E402
from src.trading.execution.trader import Trader  # noqa: E402
from src.trading.state.state_engine import StateEngine  # noqa: E402

IST = pytz.timezone("Asia/Kolkata")


def _ist(hour: int, minute: int) -> datetime.datetime:
    return IST.localize(datetime.datetime(2026, 12, 24, hour, minute, 0))


def _buy(symbol: str = "NIFTY26O0622800CE") -> TradeSignal:
    return TradeSignal(
        action="BUY",
        official_symbol="NIFTY",
        trading_symbol=symbol,
        strike="22800",
        option_type="CE",
        expiry_day="06",
        expiry_month="OCT",
        expiry_year="2026",
        entry_range=[10.0, 12.0],
        stop_loss=8.0,
        target=20.0,
    )


class _FakeTrader:
    def __init__(self):
        self.account_id = "test"
        self.active: dict = {}
        self.pending: list = []
        self.executed: list = []

    def _load_active_trades(self):
        return self.active

    def _load_pending(self):
        return self.pending

    def _save_pending(self, items):
        self.pending = list(items)

    def execute_trade(self, data):
        self.executed.append(data)
        return f"OK {data.get('action')} {data.get('trading_symbol') or data.get('stock')}"

    def resolve_active_symbol(self, symbol):
        return symbol if symbol in self.active else None

    def reconcile_trade_symbol(self, symbol):
        return symbol in self.active


class TestCutoffHelpers(unittest.TestCase):
    def setUp(self):
        self._saved = {
            "enabled": Config.NEW_ENTRY_CUTOFF_ENABLED,
            "cutoff": Config.NEW_ENTRY_CUTOFF_IST,
            "fill": Config.NEW_ENTRY_FILL_DEADLINE_IST,
        }
        Config.NEW_ENTRY_CUTOFF_ENABLED = True
        Config.NEW_ENTRY_CUTOFF_IST = "15:15"
        Config.NEW_ENTRY_FILL_DEADLINE_IST = "15:20"

    def tearDown(self):
        Config.NEW_ENTRY_CUTOFF_ENABLED = self._saved["enabled"]
        Config.NEW_ENTRY_CUTOFF_IST = self._saved["cutoff"]
        Config.NEW_ENTRY_FILL_DEADLINE_IST = self._saved["fill"]

    def test_allows_new_entry_before_cutoff(self):
        self.assertIsNone(Config.new_entry_cutoff_reason(now=_ist(15, 14)))

    def test_blocks_new_entry_at_cutoff(self):
        self.assertEqual(
            Config.new_entry_cutoff_reason(now=_ist(15, 15)),
            "New entries closed after 15:15 IST",
        )

    def test_disabled_cutoff_allows_late_entry(self):
        Config.NEW_ENTRY_CUTOFF_ENABLED = False
        self.assertIsNone(Config.new_entry_cutoff_reason(now=_ist(15, 25)))

    def test_pre_cutoff_queue_can_fill_until_deadline(self):
        created = _ist(15, 10).timestamp()
        self.assertIsNone(
            Config.queued_entry_fill_block_reason(
                {"created_at": created},
                now=_ist(15, 18),
            )
        )

    def test_queue_dropped_at_fill_deadline(self):
        created = _ist(15, 10).timestamp()
        self.assertEqual(
            Config.queued_entry_fill_block_reason(
                {"created_at": created},
                now=_ist(15, 20),
            ),
            "Queued entry fill window closed at 15:20 IST",
        )

    def test_queue_created_after_cutoff_is_dropped(self):
        created = _ist(15, 16).timestamp()
        self.assertEqual(
            Config.queued_entry_fill_block_reason(
                {"created_at": created},
                now=_ist(15, 16),
            ),
            "New entries closed after 15:15 IST",
        )


class TestCutoffStateEngine(unittest.TestCase):
    def setUp(self):
        self._saved = Config.NEW_ENTRY_CUTOFF_ENABLED
        Config.NEW_ENTRY_CUTOFF_ENABLED = True
        Config.NEW_ENTRY_CUTOFF_IST = "15:15"
        self.trader = _FakeTrader()
        self.engine = StateEngine(self.trader)

    def tearDown(self):
        Config.NEW_ENTRY_CUTOFF_ENABLED = self._saved

    def test_buy_before_cutoff_is_forwarded(self):
        with patch.object(Config, "_now_ist", return_value=_ist(15, 14)):
            msg = self.engine.process(_buy())
        self.assertTrue(str(msg).startswith("OK BUY"))
        self.assertEqual(len(self.trader.executed), 1)

    def test_buy_at_cutoff_is_skipped(self):
        with patch.object(Config, "_now_ist", return_value=_ist(15, 15)):
            msg = self.engine.process(_buy())
        self.assertIn("New entries closed after 15:15 IST", msg)
        self.assertEqual(self.trader.executed, [])

    def test_spread_entry_is_skipped_after_cutoff(self):
        signal = TradeSignal(
            action="SPREAD",
            is_spread=True,
            legs=[
                TradeLeg(
                    action="BUY",
                    official_symbol="NIFTY",
                    trading_symbol="NIFTY26O0622800CE",
                    strike="22800",
                    option_type="CE",
                    expiry_day="06",
                    expiry_month="OCT",
                    expiry_year="2026",
                ),
                TradeLeg(
                    action="SELL",
                    official_symbol="NIFTY",
                    trading_symbol="NIFTY26O0622900CE",
                    strike="22900",
                    option_type="CE",
                    expiry_day="06",
                    expiry_month="OCT",
                    expiry_year="2026",
                ),
            ],
        )
        with patch.object(Config, "_now_ist", return_value=_ist(15, 16)):
            msg = self.engine.process(signal)
        self.assertIn("New entries closed after 15:15 IST", msg)
        self.assertEqual(self.trader.executed, [])

    def test_exit_still_runs_after_cutoff(self):
        self.trader.active["NIFTY26O0622800CE"] = {
            "fsm_state": "ACTIVE",
            "smart_order_id": "abc",
        }
        with patch.object(Config, "_now_ist", return_value=_ist(15, 20)):
            msg = self.engine.process(
                TradeSignal(
                    action="EXIT_ALL",
                    official_symbol="NIFTY",
                    trading_symbol="NIFTY26O0622800CE",
                    strike="22800",
                    option_type="CE",
                    expiry_day="06",
                    expiry_month="OCT",
                    expiry_year="2026",
                )
            )
        self.assertTrue(str(msg).startswith("OK EXIT_ALL"))
        self.assertEqual(self.trader.executed[0]["action"], "EXIT_ALL")


class TestCutoffExecuteAndQueue(unittest.TestCase):
    def setUp(self):
        self._saved = {
            "enabled": Config.NEW_ENTRY_CUTOFF_ENABLED,
            "cutoff": Config.NEW_ENTRY_CUTOFF_IST,
            "fill": Config.NEW_ENTRY_FILL_DEADLINE_IST,
        }
        Config.NEW_ENTRY_CUTOFF_ENABLED = True
        Config.NEW_ENTRY_CUTOFF_IST = "15:15"
        Config.NEW_ENTRY_FILL_DEADLINE_IST = "15:20"

    def tearDown(self):
        Config.NEW_ENTRY_CUTOFF_ENABLED = self._saved["enabled"]
        Config.NEW_ENTRY_CUTOFF_IST = self._saved["cutoff"]
        Config.NEW_ENTRY_FILL_DEADLINE_IST = self._saved["fill"]

    def test_execute_trade_skips_new_buy_after_cutoff(self):
        trader = Trader.__new__(Trader)
        trader.bind_signal_channel = lambda *_a, **_k: None
        with patch.object(Config, "_now_ist", return_value=_ist(15, 16)):
            msg = trader.execute_trade(
                {
                    "action": "BUY",
                    "trading_symbol": "NIFTY26O0622800CE",
                    "stock": "NIFTY26O0622800CE",
                }
            )
        self.assertIn("New entries closed after 15:15 IST", msg)

    def test_pending_queue_drops_after_fill_deadline(self):
        trader = Trader.__new__(Trader)
        trader.account_id = "test"
        trader._pending_epoch = 0
        trader._pending_lock = threading.Lock()
        trader.place_entry_orders = False
        trader.client = None
        pending = [
            {
                "id": "q1",
                "kind": "single",
                "created_at": _ist(15, 10).timestamp(),
                "expires_at": time.time() + 3600,
                "trading_symbol": "NIFTY26O0622800CE",
                "trade_data": {"official_symbol": "NIFTY"},
            }
        ]
        saved: list = []
        trader._load_pending = lambda: list(pending)
        trader._save_pending = lambda items: saved.append(list(items))
        trader.bind_signal_channel = lambda *_a, **_k: None
        trader._retry_unprotected_open_trades = lambda: []
        trader.current_signal_channel = lambda: 0
        with patch.object(Config, "_now_ist", return_value=_ist(15, 20)):
            msgs = trader.process_pending_queue()
        self.assertTrue(any("fill window closed" in str(msg) for msg in msgs))
        self.assertEqual(saved[-1], [])


class TestCutoffCommands(unittest.TestCase):
    def test_parse_cutoff_commands(self):
        parse = BotListener._parse_override
        dummy = object()
        self.assertEqual(parse(dummy, "CUTOFF"), "cutoff_status")
        self.assertEqual(parse(dummy, "CUTOFF ON"), "cutoff_on")
        self.assertEqual(parse(dummy, "cutoff off"), "cutoff_off")
        self.assertEqual(parse(dummy, "CUTOFF 15:15"), "cutoff_set:15:15")
        self.assertEqual(parse(dummy, "CUTOFF FILL 15:20"), "cutoff_fill:15:20")
        self.assertEqual(parse(dummy, "CUTOFF 25:00"), "cutoff_set:25:00")

    def test_status_text_mentions_management(self):
        text = BotListener._cutoff_status_text()
        self.assertIn("Running trades are still managed", text)
        self.assertIn(Config.cutoff_hhmm(), text)


if __name__ == "__main__":
    unittest.main()
