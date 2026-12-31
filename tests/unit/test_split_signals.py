from __future__ import annotations

import asyncio
import copy
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.core.config import Config
from src.core.models import TradeSignal
from src.integrations.telegram.listener import BotListener
from src.integrations.telegram.split_signals import parse_protection_levels
from tests.unit.test_protection_fallback import SYMBOL, env  # noqa: F401


BUY = "Nifty 25150 pe\nBuy 95-105"
LEVELS = "Tgt 120/140/160\nSl 80"


def event(text, mid, channel=-100111, reply=False):
    return SimpleNamespace(
        raw_text=text,
        id=mid,
        chat_id=channel,
        sender_id=12345,
        is_reply=reply,
        is_private=False,
        is_group=False,
        is_channel=True,
        chat=None,
        via_bot_id=None,
    )


@pytest.fixture
def setup(env, monkeypatch):
    make, _ = env
    first = make("praveen-groww", qty=150)
    second = make("supraja-groww", qty=150)
    first.client.fail_oco = False
    second.client.fail_oco = True
    traders = {"praveen-groww": first, "supraja-groww": second}

    monkeypatch.setattr(Config, "BOT_TOKEN", "", raising=False)
    monkeypatch.setattr(Config, "SIGNAL_REORDER_WINDOW_SEC", 0, raising=False)
    monkeypatch.setattr(Config, "is_enabled_signal_chat", classmethod(lambda cls, cid: True))
    monkeypatch.setattr(Config, "signal_channels", classmethod(lambda cls: []))
    monkeypatch.setattr("src.integrations.telegram.listener.should_forward_signal_message", lambda *a: False)
    monkeypatch.setattr("src.integrations.telegram.listener.is_foreign_bot_private_chat", lambda **kw: False)

    listener = BotListener.__new__(BotListener)
    listener.notifier = MagicMock()
    listener.notifier.is_recent_outgoing.return_value = False
    listener.notifier.send_signal_result = AsyncMock()
    listener._seen_message_ids = set()
    listener._recent_signal_texts = {}
    listener._pending_size_override = {}
    listener._dispatch_admin_text = AsyncMock(return_value=False)
    listener._run_single_lot_trail_now = AsyncMock()
    listener._collect_reply_chain_parent_text = AsyncMock(return_value=BUY)

    state = SimpleNamespace(
        listener=listener,
        traders=traders,
        parsed=[],
        executed=[],
        queued=False,
        before_execute=None,
        parse_gate=None,
        complete=False,
    )

    def parse(message):
        text = message["child_text"]
        state.parsed.append(text)
        if "Buy" not in text:
            return None
        if state.parse_gate is not None:
            state.parse_gate.wait(timeout=5)
        return TradeSignal(
            action="BUY",
            official_symbol="NIFTY",
            trading_symbol=SYMBOL,
            entry_range=[95.0, 105.0],
            stop_loss=85.0 if state.complete else 0.0,
            target=130.0 if state.complete else 0.0,
            targets=[130.0] if state.complete else [],
            raw_child_text=text,
        )

    listener.assistant = SimpleNamespace(parse_signal_as_event=parse)

    def process(signal, signal_id=""):
        data = signal.to_legacy_dict()
        state.executed.append(copy.deepcopy(data))
        if state.before_execute is not None:
            state.before_execute()
        results = {}
        for account, trader in traders.items():
            trader.bind_signal_channel(signal.signal_channel_id)
            td = copy.deepcopy(data)
            td.update(quantity=75, lot_size=75)

            # Run through the same context decorator used by execute_trade.
            from src.trading.execution.split_protection import split_entry_context

            def execute(self, trade_data):
                if state.queued:
                    return self._queue_single(trade_data, "NSE", SYMBOL, "FNO")
                if self.has_open_slice(signal.signal_channel_id, SYMBOL):
                    return "DUPLICATE"
                return self._finalize_option_order(trade_data, "NSE", SYMBOL, "FNO", ltp=100.0)

            results[account] = split_entry_context(execute)(trader, td)
        return results

    listener.multi_account = SimpleNamespace(
        process_signal=process,
        runtimes=lambda: {
            account: SimpleNamespace(trader=trader) for account, trader in traders.items()
        },
    )
    return state


def records(setup):
    return [t._load_active_trades().get(f"-100111|{SYMBOL}") for t in setup.traders.values()]


@pytest.mark.parametrize("order", ["levels_first", "buy_first"])
def test_split_messages_in_either_order(setup, order):
    async def run():
        if order == "levels_first":
            await setup.listener._handle_message(event(LEVELS, 1))
            await setup.listener._handle_message(event(BUY, 2))
        else:
            await setup.listener._handle_message(event(BUY, 1))
            await setup.listener._handle_message(event(LEVELS, 2))

    asyncio.run(run())
    assert len(setup.executed) == 1
    assert LEVELS not in setup.parsed
    for rec in records(setup):
        assert rec["sl_true"] == 80
        assert rec["signal_targets"] == [120, 140, 160]
    first = setup.traders["praveen-groww"]
    second = setup.traders["supraja-groww"]
    assert len(first.client.smart) == 1
    assert second.client.live("SL")
    assert second.client.live("LIMIT")
    if order == "levels_first":
        assert setup.executed[0]["stop_loss"] == 80
        assert setup.executed[0]["targets"] == [120, 140, 160]


def test_concurrent_messages_are_combined_before_entry(setup):
    async def run():
        setup.parse_gate = threading.Event()
        levels = asyncio.create_task(setup.listener._handle_message(event(LEVELS, 1)))
        buy = asyncio.create_task(setup.listener._handle_message(event(BUY, 2)))
        await asyncio.sleep(0.05)
        setup.parse_gate.set()
        await asyncio.gather(levels, buy)

    asyncio.run(run())
    assert len(setup.executed) == 1
    assert setup.executed[0]["stop_loss"] == 80
    assert setup.executed[0]["target"] == 120
    assert all(rec["sl_true"] == 80 for rec in records(setup))


def test_levels_arriving_during_execution(setup):
    started = threading.Event()
    release = threading.Event()

    def block():
        started.set()
        release.wait(timeout=5)

    setup.before_execute = block

    async def run():
        buy = asyncio.create_task(setup.listener._handle_message(event(BUY, 1)))
        await asyncio.to_thread(started.wait, 5)
        await setup.listener._handle_message(event(LEVELS, 2))
        release.set()
        await buy

    asyncio.run(run())
    assert all(rec["sl_true"] == 80 for rec in records(setup))
    assert len(setup.traders["praveen-groww"].client.smart) == 1


def test_pending_entry_receives_late_levels(setup):
    setup.queued = True

    async def run():
        await setup.listener._handle_message(event(BUY, 1))
        stale = {
            account: trader._load_pending() for account, trader in setup.traders.items()
        }
        await setup.listener._handle_message(event(LEVELS, 2))
        for account, trader in setup.traders.items():
            pending = trader._load_pending()
            assert pending[0]["trade_data"]["stop_loss"] == 80
            assert pending[0]["trade_data"]["targets"] == [120, 140, 160]
            trader._save_pending(stale[account])
            assert trader._load_pending()[0]["trade_data"]["stop_loss"] == 80

    asyncio.run(run())


def test_other_channel_and_expired_levels_are_not_combined(setup):
    async def run():
        await setup.listener._handle_message(event(LEVELS, 1, channel=-100222))
        await setup.listener._handle_message(event(BUY, 2, channel=-100111))

    asyncio.run(run())
    assert setup.executed[0]["stop_loss"] == 0

    coordinator = setup.listener._split_coordinator()
    for item in coordinator.channels[-100111]:
        item.received -= 120

    asyncio.run(setup.listener._handle_message(event(LEVELS, 3, channel=-100111)))
    assert all(rec["sl_true"] == 0 for rec in records(setup))


def test_explicit_levels_are_preserved(setup):
    setup.complete = True

    async def run():
        await setup.listener._handle_message(event(BUY, 1))
        await setup.listener._handle_message(event(LEVELS, 2))

    asyncio.run(run())
    assert all(rec["sl_true"] == 85 for rec in records(setup))
    assert all(rec["target"] == 130 for rec in records(setup))


def test_duplicate_buy_does_not_change_existing_position(setup):
    async def run():
        await setup.listener._handle_message(event(BUY, 1))
        original = [rec["split_signal_id"] for rec in records(setup)]
        await setup.listener._handle_message(event(BUY + " ", 2))
        # Different text avoids the listener's duplicate-text filter.
        await setup.listener._handle_message(event("Nifty 25150 pe Buy 95-105 again", 3))
        assert [rec["split_signal_id"] for rec in records(setup)] == original

    asyncio.run(run())


def test_separate_stop_and_target_messages_after_fill(setup):
    async def run():
        await setup.listener._handle_message(event(BUY, 1))
        await setup.listener._handle_message(event("Sl 80", 2))
        await setup.listener._handle_message(event("Tgt 120/140/160", 3))

    asyncio.run(run())
    for account, trader in setup.traders.items():
        rec = trader._load_active_trades()[f"-100111|{SYMBOL}"]
        assert rec["sl_true"] == 80
        assert rec["target"] == 120
        if account == "praveen-groww":
            assert trader.client.smart
        else:
            assert trader.client.live("SL")
            assert trader.client.live("LIMIT")


@pytest.mark.parametrize(
    "text",
    ["SL HIT", "Target 1 hit", "TSL 100", "SL to 100", "New SL 90", "SL 10%", BUY],
)
def test_non_split_messages(text):
    assert parse_protection_levels(text) is None
