"""Grouped admin HELP text stays complete and within Telegram's message limit."""
from __future__ import annotations

import os
import sys
import unittest

os.environ.setdefault("TELEGRAM_API_ID", "1")
os.environ.setdefault("TELEGRAM_API_HASH", "x")
os.environ.setdefault("TELEGRAM_SIGNAL_CHAT_IDS", "-100123")
os.environ.setdefault("TELEGRAM_ADMIN_ID", "42")
os.environ.setdefault("OPENAI_API_KEY", "x")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from src.integrations.telegram.listener import BotListener, _help_command_texts  # noqa: E402


TELEGRAM_TEXT_LIMIT = 4096


class TestHelpCommandText(unittest.TestCase):
    def test_help_is_grouped_and_fits_telegram(self):
        trading, setup = _help_command_texts()
        self.assertLessEqual(len(trading), TELEGRAM_TEXT_LIMIT)
        self.assertLessEqual(len(setup), TELEGRAM_TEXT_LIMIT)
        self.assertIn("Everyday", trading)
        self.assertIn("Trades", trading)
        self.assertIn("P&L", trading)
        self.assertIn("Safety", trading)
        self.assertIn("Channels", setup)
        self.assertIn("Accounts and capital", setup)
        self.assertIn("Sizing", setup)
        self.assertIn("Trail and splits", setup)
        self.assertIn("Entry gates", setup)

    def test_help_lists_current_admin_commands(self):
        combined = "\n".join(_help_command_texts())
        for snippet in (
            "STATUS",
            "TRADES",
            "EXIT ALL",
            "TSL <PRICE> <TRADING_SYMBOL>",
            "TARGET <PRICE> <TRADING_SYMBOL>",
            "RESTORE SL <TRADING_SYMBOL>",
            "VOLSL DROP",
            "VOLSL REARM",
            "PROFIT SIGNAL <TRADING_SYMBOL>",
            "PNL DIFF WEEK",
            "CHANNEL SIGNAL ADD <id>",
            "CHANNEL ALERTS <id>",
            "CHANNEL COMMANDS <id>",
            "ACCOUNT DISABLE <ACCOUNT_ID>",
            "INVESTMENT <ACCOUNT_ID> <AMOUNT>",
            "SIZING <ACCOUNT_ID> LOTS DEFAULT",
            "SPLIT 3 <T1:T2:T3>",
            "FNO NONE",
            "QUEUE",
            "CLEAR QUEUE / CLEAR PENDING",
            "CUTOFF FILL HH:MM",
            "DRYRUN ON",
            "KILL",
            "RESTART / REBOOT",
        ):
            self.assertIn(snippet, combined)

    def test_help_command_still_parses(self):
        parse = BotListener._parse_override
        dummy = object()
        self.assertEqual(parse(dummy, "HELP"), "help")
        self.assertEqual(parse(dummy, "/help"), "help")
        self.assertEqual(parse(dummy, "HELP COMMANDS"), "help")
        self.assertEqual(parse(dummy, "QUEUE"), "queue")
        self.assertEqual(parse(dummy, "/queue"), "queue")
        self.assertEqual(parse(dummy, "CLEAR QUEUE"), "clear_pending")
        self.assertEqual(parse(dummy, "CLEAR PENDING"), "clear_pending")
