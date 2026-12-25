"""Compact multi-account profit replies and Telegram length splitting."""
from __future__ import annotations

import datetime
import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch

os.environ.setdefault("TELEGRAM_API_ID", "1")
os.environ.setdefault("TELEGRAM_API_HASH", "x")
os.environ.setdefault("TELEGRAM_SIGNAL_CHAT_IDS", "-100111")
os.environ.setdefault("TELEGRAM_ADMIN_ID", "1")
os.environ.setdefault("OPENAI_API_KEY", "x")
_TEST_DB_DIR = tempfile.mkdtemp(prefix="profit-compact-tests-")
os.environ["DB_PATH"] = str(Path(_TEST_DB_DIR) / "trading_bot.db")

growwapi_stub = types.ModuleType("growwapi")


class _FakeAPI:
    SMART_ORDER_TYPE_OCO = "OCO"


growwapi_stub.GrowwAPI = _FakeAPI
sys.modules.setdefault("growwapi", growwapi_stub)
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from src.core.config import Config  # noqa: E402
from src.persistence import db as db_module  # noqa: E402
from src.persistence.db import Database  # noqa: E402
from src.trading.execution import multi_account_manager as mam_module  # noqa: E402
from src.trading.execution import trader as trader_module  # noqa: E402
from src.trading.execution.trader import Trader  # noqa: E402
from src.integrations.telegram.notifier import Notifier  # noqa: E402

Config.DB_PATH = os.environ["DB_PATH"]
_ISOLATED_DB = Database(Config.DB_PATH)
db_module.db = _ISOLATED_DB
trader_module.db = _ISOLATED_DB
mam_module.db = _ISOLATED_DB

IST = datetime.timezone(datetime.timedelta(hours=5, minutes=30))
TODAY = datetime.datetime(2026, 12, 25, 9, 44, tzinfo=IST)


def _trader(account_id: str) -> Trader:
    trader = Trader(dry_run=True, account_id=account_id, api_key="x")
    trader._now_ist = lambda: TODAY
    return trader


def _insert_leg(account_id: str, symbol: str, pnl: float, idx: int) -> None:
    db_module.db.insert_leg_exit(
        account_id,
        "2026-12-24",
        {
            "parent_trade_id": f"{account_id}-{symbol}-{idx}",
            "symbol": symbol,
            "target_index": 1,
            "side": "SELL",
            "entry_price": 35.0,
            "exit_price": 45.0,
            "qty": 20,
            "lot_size": 20,
            "pnl_inr": pnl,
            "pnl_points": 10.0,
            "close_reason": "TARGET",
        },
    )


class TestCompactProfitSummary(unittest.TestCase):
    def test_compact_week_omits_per_leg_lines(self):
        trader = _trader("acc-compact")
        _insert_leg("acc-compact", "SENSEX26DEC82000PE", 200.0, 1)
        _insert_leg("acc-compact", "SENSEX26DEC82000PE", 220.0, 2)
        detailed = trader._build_profit_summary_text("week")
        compact = trader._build_profit_summary_text("week", compact=True, include_header=False)
        self.assertIn("T1 (2026-12-24)", detailed)
        self.assertNotIn("T1 (2026-12-24)", compact)
        self.assertIn("SENSEX26DEC82000PE: INR +420.00", compact)
        self.assertTrue(compact.startswith("Total: INR +420.00"))
        self.assertLess(len(compact), len(detailed))

    def test_four_account_week_alert_fits_telegram(self):
        parts = []
        for i in range(4):
            account_id = f"groww-{i+1}"
            trader = _trader(account_id)
            for n in range(12):
                _insert_leg(account_id, f"NIFTY26DEC{24000 + n}CE", 50.0 + n, n + 1)
            body = trader._build_profit_summary_text("week", compact=True, include_header=False)
            parts.append(f"[{account_id}]\n{body}")
        alert = "🔔 Trading P&L — Week\n\n" + "\n\n".join(parts)
        self.assertLessEqual(len(alert), 4096)
        self.assertEqual(alert.count("Total:"), 4)


class TestTelegramSplit(unittest.TestCase):
    def test_short_message_is_unchanged(self):
        self.assertEqual(Notifier.split_telegram_text("hello"), ["hello"])

    def test_long_message_splits_on_newlines(self):
        lines = [f"account-{i} " + ("x" * 80) for i in range(80)]
        text = "\n".join(lines)
        chunks = Notifier.split_telegram_text(text, limit=400)
        self.assertGreater(len(chunks), 1)
        self.assertTrue(all(len(chunk) <= 400 for chunk in chunks))
        self.assertEqual("\n".join(chunks), text)


if __name__ == "__main__":
    unittest.main()
