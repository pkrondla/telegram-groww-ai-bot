"""Channel trading rules: wait for the given level, a short pullback if price overshoots a little, and SL trailing on multi-lot trades."""
from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.core.config import Config
from src.integrations.telegram.listener import BotListener
from tests.unit.test_dec29_session_fixes import entry, fast, trader  # noqa: F401
from tests.unit.test_protection_fallback import SYMBOL, attach, env  # noqa: F401


def buys(t):
    return [o for o in t.client.orders.values() if o["transaction_type"] == "BUY"]


# ---- entries (level 105, SL 90, T1 120)

def test_plain_buy_below_level_waits_then_enters(trader):
    trader.price = 100.0
    assert "waiting for trigger 105" in trader._execute_option_entry(entry())
    assert not trader.client.orders
    trader.price = 104.0
    trader.process_pending_queue()
    assert not trader.client.orders
    trader.price = 106.0
    trader.process_pending_queue()
    assert [o["order_type"] for o in buys(trader)] == ["MARKET"]
    assert not trader._load_pending()


def test_range_buy_below_band_waits(trader):
    trader.price = 100.0
    trader._execute_option_entry(entry(entry_range=[105.0, 110.0]))
    assert not trader.client.orders
    assert trader._load_pending()[0]["kind"] == "single"


@pytest.mark.parametrize("price", [105.0, 107.0])
def test_plain_buy_at_level_or_in_buffer_enters(trader, price):
    trader.price = price
    trader._execute_option_entry(entry())
    assert [o["order_type"] for o in buys(trader)] == ["MARKET"]


def test_plain_buy_slightly_above_level_waits_then_enters_on_pullback(trader):
    trader.price = 112.0
    msg = trader._execute_option_entry(entry())
    assert "Waiting for a pullback" in msg
    assert trader._load_pending()
    assert not trader.client.orders
    trader.price = 106.0
    trader.process_pending_queue()
    assert [o["order_type"] for o in buys(trader)] == ["MARKET"]
    assert not trader._load_pending()


def test_plain_buy_far_above_level_does_not_wait_for_pullback(trader):
    trader.price = 130.0
    msg = trader._execute_option_entry(entry(target=150.0, targets=[150.0, 180.0]))
    assert "SKIP BUY" in msg and "Not waiting for a pullback" in msg
    trader.price = 105.0
    trader.process_pending_queue()
    assert not trader.client.orders
    assert not trader._load_pending()


# ---- multi-lot trail (entry 100, SL 80)

@pytest.fixture
def multi(env, monkeypatch):
    monkeypatch.setattr(Config, "TARGET_SPLIT_3", "33:33:34")
    make, _ = env

    def build(targets=(120, 140, 160)):
        t = make(qty=75 * len(targets))
        t.client.fail_oco = False
        attach(t, qty=75 * len(targets), targets=targets)
        return t

    return build


def hit(t, index, price):
    leg = next(x for x in t._get_active_trade_record(SYMBOL)["oco_legs"] if x["target_index"] == index)
    t.client.smart[leg["smart_order_id"]]["status"] = "COMPLETED"
    t.client.qty -= leg["qty"]
    t.price = price


def stops(t):
    return [o["stop_loss"]["trigger_price"] for o in t.client.smart.values() if o["status"] == "ACTIVE"]


def test_multi_lot_trails_at_the_broker(multi):
    t = multi()
    assert t.run_multi_target_trail_tick() == []
    assert stops(t) == [80.0, 80.0, 80.0]

    hit(t, 1, 121.0)
    assert "T1 filled" in t.run_multi_target_trail_tick()[0]
    assert stops(t) == [100.0, 100.0]
    assert t._get_active_trade_record(SYMBOL)["remaining_qty"] == 150
    assert t.run_multi_target_trail_tick() == []

    hit(t, 2, 141.0)
    assert "T2 filled" in t.run_multi_target_trail_tick()[0]
    assert stops(t) == [120.0]


def test_trail_repairs_stop_marked_locally_only(multi):
    t = multi()
    hit(t, 1, 121.0)
    rec = t._get_active_trade_record(SYMBOL)
    rec["remaining_qty"] = 150
    rec = t._sync_protection_plan_from_progress(rec, 150)
    t._persist_active_trade_record(SYMBOL, rec)
    assert rec["sl_true"] == 100.0 and stops(t) == [80.0, 80.0]
    t.run_multi_target_trail_tick()
    assert stops(t) == [100.0, 100.0]


def test_stop_is_not_raised_above_market_and_retries(multi):
    t = multi()
    hit(t, 1, 97.0)
    assert "SL is not yet at 100.00" in t.run_multi_target_trail_tick()[0]
    assert stops(t) == [80.0, 80.0]
    assert t._get_active_trade_record(SYMBOL)["sl_true"] == 80.0
    assert t.run_multi_target_trail_tick() == []
    # The channel's "T1 done" message must not bypass the check either.
    t.sync_target_progression_for_symbol(SYMBOL, forced_touch=1)
    assert stops(t) == [80.0, 80.0]
    t.price = 108.0
    assert "SL moved to entry" in t.run_multi_target_trail_tick()[0]
    assert stops(t) == [100.0, 100.0]


def test_broker_failure_keeps_old_stop_in_book_and_retries(multi):
    t = multi()
    modify = t.client.modify_smart_order
    t.client.modify_smart_order = MagicMock(side_effect=RuntimeError("rejected"))
    hit(t, 1, 121.0)
    assert "broker update failed" in t.run_multi_target_trail_tick()[0]
    assert t._get_active_trade_record(SYMBOL)["sl_true"] == 80.0
    t.client.modify_smart_order = modify
    t.run_multi_target_trail_tick()
    assert stops(t) == [100.0, 100.0]


def test_manual_partial_exit_is_not_a_target_hit(multi):
    t = multi()
    t.client.qty -= 75
    t.price = 110.0
    assert t.run_multi_target_trail_tick() == []
    assert stops(t) == [80.0, 80.0, 80.0]


def test_manual_stop_after_trail_is_kept(multi):
    t = multi()
    hit(t, 1, 121.0)
    t.run_multi_target_trail_tick()
    t._update_active_trade_levels(SYMBOL, stop_loss=95.0, sl_true=95.0)
    assert t.run_multi_target_trail_tick() == []
    assert t._get_active_trade_record(SYMBOL)["sl_true"] == 95.0


def test_two_lot_trade_trails_after_t1(multi):
    t = multi(targets=(120, 140))
    hit(t, 1, 121.0)
    t.run_multi_target_trail_tick()
    assert stops(t) == [100.0]


def test_multi_lot_trail_runs_with_one_lot_trail_off(monkeypatch):
    monkeypatch.setattr(Config, "SINGLE_LOT_TRAIL_ENABLED", False)
    tick = MagicMock(return_value=["moved"])
    listener = BotListener.__new__(BotListener)
    listener.multi_account = SimpleNamespace(
        runtimes=lambda: {"acc": SimpleNamespace(trader=SimpleNamespace(run_multi_target_trail_tick=tick))}
    )
    listener.notifier = SimpleNamespace(send=AsyncMock())
    asyncio.run(listener._run_multi_target_trail_now())
    tick.assert_called_once()
    assert "moved" in listener.notifier.send.await_args.args[0]
