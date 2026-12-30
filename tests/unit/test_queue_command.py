"""Admin QUEUE view and CLEAR QUEUE for entries waiting to execute."""
from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

from src.integrations.telegram.listener import BotListener
from tests.unit.test_dec29_session_fixes import entry, fast, trader  # noqa: F401
from tests.unit.test_protection_fallback import SYMBOL, env  # noqa: F401


def test_queue_view_lists_a_waiting_buy(trader):
    trader.price = 100.0
    trader._execute_option_entry(entry())
    text = trader.describe_pending_queue()
    assert "Pending entries (1)" in text
    assert SYMBOL in text
    assert "waiting for trigger 105" in text
    assert "LTP=100.00" in text
    assert "SL=90.00" in text
    assert "T1=120.00" in text
    assert "Management retries (0)" in text


def test_queue_view_is_empty_when_nothing_is_waiting(trader):
    text = trader.describe_pending_queue()
    assert "Pending entries (0)" in text
    assert "No pending entries." in text
    assert "No management retries." in text


def test_queue_command_sends_the_waiting_entry(trader):
    trader.price = 100.0
    trader._execute_option_entry(entry())
    listener = BotListener.__new__(BotListener)
    listener.multi_account = SimpleNamespace(
        runtimes=lambda: {"acc": SimpleNamespace(trader=trader)}
    )
    listener.notifier = SimpleNamespace(send=AsyncMock())
    asyncio.run(listener._handle_override("queue"))
    sent = listener.notifier.send.await_args.args[0]
    assert sent.startswith("Queue")
    assert "[acc]" in sent
    assert SYMBOL in sent
    assert "waiting for trigger 105" in sent


def test_clear_queue_removes_waiting_entries_and_names_them(trader):
    trader.price = 100.0
    trader._execute_option_entry(entry())
    assert trader._load_pending()
    listener = BotListener.__new__(BotListener)
    listener.multi_account = SimpleNamespace(
        runtimes=lambda: {"acc": SimpleNamespace(trader=trader)}
    )
    listener.notifier = SimpleNamespace(send=AsyncMock())
    asyncio.run(listener._handle_override("clear_pending"))
    sent = listener.notifier.send.await_args.args[0]
    assert "Pending entry queue cleared" in sent
    assert "removed=1" in sent
    assert SYMBOL in sent
    assert "Management retries were left in place." in sent
    assert trader._load_pending() == []
    assert "No pending entries." in trader.describe_pending_queue()
