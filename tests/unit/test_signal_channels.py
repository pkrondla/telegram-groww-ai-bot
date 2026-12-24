"""Multi-channel signal list, per-channel slices, and admin channel commands."""
from __future__ import annotations

import os
import sys
import tempfile
import threading
import unittest
from pathlib import Path

os.environ.setdefault("TELEGRAM_API_ID", "1")
os.environ.setdefault("TELEGRAM_API_HASH", "x")
os.environ.setdefault("TELEGRAM_SIGNAL_CHAT_IDS", "-100111")
os.environ.setdefault("TELEGRAM_ADMIN_ID", "42")
os.environ.setdefault("OPENAI_API_KEY", "x")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from src.core.config import Config  # noqa: E402

Config.NEW_ENTRY_CUTOFF_ENABLED = False
from src.core.env_file import format_signal_channels, parse_signal_channels  # noqa: E402
from src.core.models import TradeSignal  # noqa: E402
from src.persistence.db import Database  # noqa: E402
from src.trading.execution.book_key import book_key  # noqa: E402
from src.trading.state.state_engine import StateEngine  # noqa: E402


CHANNEL_A = -100111
CHANNEL_B = -100222
SYMBOL = "NIFTY26OCT24000CE"


class TestSignalChannelList(unittest.TestCase):
    def setUp(self):
        self._env = {
            key: os.environ.get(key)
            for key in ("TELEGRAM_SIGNAL_CHAT_IDS", "DB_PATH", "DOTENV_PATH")
        }

    def tearDown(self):
        for key, value in self._env.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value

    def test_parse_enabled_and_disabled(self):
        channels = parse_signal_channels(f"{CHANNEL_A},{CHANNEL_B}:disabled")
        self.assertEqual([(c.chat_id, c.enabled) for c in channels], [(CHANNEL_A, True), (CHANNEL_B, False)])
        self.assertEqual(format_signal_channels(channels), f"{CHANNEL_A},{CHANNEL_B}:disabled")

    def test_add_disable_remove_round_trip(self):
        with tempfile.TemporaryDirectory() as tmp:
            os.environ["DOTENV_PATH"] = str(Path(tmp) / ".env")
            os.environ["DB_PATH"] = str(Path(tmp) / "trading_bot.db")
            os.environ["TELEGRAM_SIGNAL_CHAT_IDS"] = str(CHANNEL_A)
            Config.add_signal_channel(CHANNEL_B)
            self.assertEqual(Config.enabled_signal_chat_ids(), [CHANNEL_A, CHANNEL_B])
            Config.set_signal_channel_enabled(CHANNEL_B, False)
            self.assertEqual(Config.enabled_signal_chat_ids(), [CHANNEL_A])
            self.assertFalse(Config.is_enabled_signal_chat(CHANNEL_B))
            Config.remove_signal_channel(CHANNEL_B)
            self.assertEqual(Config.enabled_signal_chat_ids(), [CHANNEL_A])
            with self.assertRaises(ValueError):
                Config.remove_signal_channel(CHANNEL_A)


class _SliceTrader:
    def __init__(self):
        self.account_id = "acc"
        self.active = {}
        self.executed = []
        self._channel = 0
        self._locks = {}

    def bind_signal_channel(self, channel_id):
        self._channel = int(channel_id or 0)

    def current_signal_channel(self):
        return self._channel

    def slice_lock(self, channel_id, symbol):
        key = book_key(channel_id, symbol)
        lock = self._locks.get(key)
        if lock is None:
            lock = threading.Lock()
            self._locks[key] = lock
        return lock

    def has_open_slice(self, channel_id, symbol):
        return book_key(channel_id, symbol) in self.active

    def _load_active_trades(self):
        return self.active

    def _load_pending(self):
        return []

    def execute_trade(self, data):
        key = book_key(self._channel, data.get("trading_symbol") or data.get("stock"))
        self.active[key] = {"fsm_state": "ACTIVE", "signal_channel_id": self._channel, "stop_loss": data.get("stop_loss")}
        self.executed.append(data)
        return f"OK {data.get('trading_symbol')}"


def _buy(channel_id: int, stop: float) -> TradeSignal:
    return TradeSignal(
        action="BUY",
        official_symbol="NIFTY",
        trading_symbol=SYMBOL,
        strike="24000",
        option_type="CE",
        expiry_day="29",
        expiry_month="OCT",
        expiry_year="2026",
        entry_range=[10.0, 12.0],
        stop_loss=stop,
        target=20.0,
        signal_channel_id=channel_id,
    )


class TestPerChannelEntries(unittest.TestCase):
    def test_same_symbol_opens_once_per_channel(self):
        trader = _SliceTrader()
        engine = StateEngine(trader)
        first = engine.process(_buy(CHANNEL_A, 8.0))
        second = engine.process(_buy(CHANNEL_B, 6.0))
        duplicate = engine.process(_buy(CHANNEL_A, 9.0))
        self.assertIn("OK", first)
        self.assertIn("OK", second)
        self.assertIn("DUPLICATE", duplicate)
        self.assertEqual(len(trader.executed), 2)
        self.assertEqual(trader.executed[0]["stop_loss"], 8.0)
        self.assertEqual(trader.executed[1]["stop_loss"], 6.0)
        self.assertEqual(trader.executed[0]["signal_channel_id"], CHANNEL_A)
        self.assertEqual(trader.executed[1]["signal_channel_id"], CHANNEL_B)


class TestActiveBookChannels(unittest.TestCase):
    def test_two_channels_keep_separate_rows(self):
        with tempfile.TemporaryDirectory() as tmp:
            database = Database(str(Path(tmp) / "book.db"))
            database.upsert_active_trade(SYMBOL, {"stop_loss": 8, "target": 20}, "acc", channel_id=CHANNEL_A)
            database.upsert_active_trade(SYMBOL, {"stop_loss": 6, "target": 18}, "acc", channel_id=CHANNEL_B)
            book = database.get_active_trades("acc")
            self.assertEqual(book[book_key(CHANNEL_A, SYMBOL)]["stop_loss"], 8)
            self.assertEqual(book[book_key(CHANNEL_B, SYMBOL)]["target"], 18)
            database.close()


if __name__ == "__main__":
    unittest.main()
