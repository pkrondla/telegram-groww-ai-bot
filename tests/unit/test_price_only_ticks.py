"""Channel CMP ticks such as '510' must skip the LLM parser."""
from __future__ import annotations

import os
import sys
import unittest
from unittest.mock import MagicMock

os.environ.setdefault("TELEGRAM_API_ID", "1")
os.environ.setdefault("TELEGRAM_API_HASH", "x")
os.environ.setdefault("TELEGRAM_SIGNAL_CHAT_IDS", "-100111")
os.environ.setdefault("TELEGRAM_ADMIN_ID", "1")
os.environ.setdefault("OPENAI_API_KEY", "x")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from src.integrations.ai.assistant import Assistant  # noqa: E402


class TestPriceOnlyTicks(unittest.TestCase):
    def test_detects_channel_price_ticks(self):
        for text in ("510", " 555 ", "45.5", "₹560", "Rs 1,250", "INR 99.25"):
            self.assertTrue(Assistant.is_price_only_text(text), text)

    def test_keeps_trade_language(self):
        for text in (
            "BUY 510",
            "TARGET 540",
            "SL 510",
            "CMP 510",
            "Sensex 82000 pe Buy 35",
            "510 CE",
            "45/60/80",
        ):
            self.assertFalse(Assistant.is_price_only_text(text), text)

    def test_parser_skips_llm_for_price_tick(self):
        a = Assistant()
        a._call_openai = MagicMock(return_value={"is_trade": False})
        parsed = a.parse_signal(
            {
                "is_reply": False,
                "parent_text": "",
                "child_text": "510",
                "full_text": "510",
            }
        )
        self.assertIsNone(parsed)
        a._call_openai.assert_not_called()

    def test_parser_skips_llm_for_price_tick_reply(self):
        a = Assistant()
        a._call_openai = MagicMock(return_value={"is_trade": True, "action": "BUY"})
        a._llm_parse_forced = MagicMock(return_value={"is_trade": True, "action": "BUY"})
        parent = "Sensex 82000 pe Buy 35 Tgt 45/60/80/120 Sl 15"
        parsed = a.parse_signal(
            {
                "is_reply": True,
                "parent_text": parent,
                "child_text": "540",
                "full_text": f"[CONTEXT: {parent}] 540",
            }
        )
        self.assertIsNone(parsed)
        a._call_openai.assert_not_called()
        a._llm_parse_forced.assert_not_called()


if __name__ == "__main__":
    unittest.main()
