from __future__ import annotations

import asyncio
import datetime
import threading
import time
from unittest.mock import MagicMock

import pytest

from src.core.config import Config
from src.core.models import TradeSignal
from src.integrations.ai.assistant import Assistant
from src.integrations.telegram.split_signals import is_trigger_hint
from src.trading.execution import protection_fallback
from src.trading.execution.split_protection import publish_trigger
from src.trading.execution.trader import Trader
from src.trading.state.state_engine import StateEngine
from tests.unit.test_protection_fallback import SYMBOL, attach, env  # noqa: F401
from tests.unit.test_split_signals import BUY, event, setup  # noqa: F401

CHANNEL = -100111
PARENT = "Nifty 25200 ce \nBuy near 150\nTgt 160/180/200\nSl 135"


@pytest.fixture(autouse=True)
def fast(monkeypatch):
    monkeypatch.setattr(protection_fallback, "CANCEL_POLL_DELAYS", (0, 0))
    monkeypatch.setattr(Config, "ENTRY_QUEUE_ENABLED", True)
    monkeypatch.setattr(Config, "ENTRY_SINGLE_LIMIT_ORDER", True)
    monkeypatch.setattr(Config, "FALLBACK_RESTING_TARGETS", True)
    monkeypatch.setattr(Config, "SIGNAL_LIVE_ENTRY_MAX_AGE_MIN", 10)
    monkeypatch.setattr(Config, "new_entry_cutoff_reason", classmethod(lambda cls, *a, **kw: None))
    monkeypatch.setattr(Config, "fno_entry_block_reason", classmethod(lambda cls, *a, **kw: None))
    monkeypatch.setattr(Config, "queued_entry_fill_block_reason", classmethod(lambda cls, *a, **kw: None))


@pytest.fixture
def trader(env):
    make, _ = env
    t = make(qty=0)
    b = t.client
    sell_fill = b.fill

    def fill(oid, qty=None):
        before = b.qty
        sell_fill(oid, qty)
        if b.orders[oid]["transaction_type"] == "BUY":
            b.qty = before + (before - b.qty)

    b.fill = fill
    t._compute_order_quantity = lambda *a, **kw: 75
    t._resolve_option_instrument = lambda td: ("NSE", SYMBOL, "FNO", {"lot_size": 75})
    t._extract_lot_size = lambda i: 75
    t._maybe_correct_index_series_from_ltp = lambda td, ex, s, seg, ltp: (ex, s, seg, ltp)
    t._retry_unprotected_open_trades = lambda: []
    return t


def entry(**kw):
    data = dict(
        action="BUY", stock=SYMBOL, trading_symbol=SYMBOL, entry_range=[105.0, 105.0],
        buy_range_min=105.0, buy_range_max=105.0, entry_style="RANGE",
        stop_loss=90.0, target=120.0, targets=[120.0, 140.0], lot_size=75,
        signal_channel_id=CHANNEL,
    )
    data.update(kw)
    return data


def rest_limit(t, **kw):
    t._place_limit_and_queue(entry(**kw), "NSE", SYMBOL, "FNO", observed_ltp=t.price)
    return t._load_pending()[0]["groww_order_id"]


def signal(action, **kw):
    return TradeSignal(action=action, trading_symbol=SYMBOL, signal_channel_id=CHANNEL, **kw)


def state_of(t):
    return next(iter(t._pf_all().values()))


# ---- cancelling pending limits

def test_reentry_adopts_hidden_fill(trader):
    oid = rest_limit(trader)
    trader.client.fill(oid)
    msg = StateEngine(trader).process(signal("BUY", reentry=True, entry_range=[105.0, 105.0]))
    assert "DUPLICATE" in msg
    assert trader.client.qty == 75
    assert len([o for o in trader.client.orders.values() if o["transaction_type"] == "BUY"]) == 1
    assert trader.client.live("SL")
    assert not trader._load_pending()
    assert trader._get_active_trade_record(SYMBOL)["entry_avg_price"] == 105


def test_unconfirmed_cancel_stays_queued(trader):
    oid = rest_limit(trader)
    trader.client.fail_cancel = True
    notes = trader.cancel_pending_entries_for_symbol(SYMBOL, "AVOID/CANCEL", CHANNEL)
    assert "not confirmed" in notes[0]
    assert trader._load_pending()[0]["cancel_requested"]
    trader.client.fail_cancel = False
    trader.process_pending_queue()
    assert trader.client.orders[oid]["order_status"] == "CANCELLED"
    assert not trader._load_pending()


def test_partial_fill_on_cancel_is_recorded(trader):
    trader._compute_order_quantity = lambda *a, **kw: 150
    oid = rest_limit(trader)
    trader.client.fill(oid, 75)
    trader.cancel_pending_entries_for_symbol(SYMBOL, "AVOID/CANCEL", CHANNEL)
    assert trader._get_active_trade_record(SYMBOL)["entry_qty"] == 75


def test_exit_closes_hidden_fill(trader):
    oid = rest_limit(trader)
    trader.client.fill(oid)
    msg = StateEngine(trader).process(signal("EXIT_ALL"))
    assert "EXIT SUCCESS" in msg
    assert trader.client.qty == 0


def test_delayed_limit_cancel_is_polled(trader):
    oid = rest_limit(trader)
    b = trader.client
    b.cancel_order = lambda **kw: b.orders[oid].update(order_status="CANCELLATION_REQUESTED")
    reads = []

    def status(**kw):
        detail = b.get_order_detail(**kw)
        if detail["order_status"] == "CANCELLATION_REQUESTED":
            reads.append(1)
            if len(reads) > 1:
                b.orders[oid]["order_status"] = detail["order_status"] = "CANCELLED"
        return detail

    b.get_order_status = status
    assert "Cancelled pending" in trader.cancel_pending_entries_for_symbol(SYMBOL, "X", CHANNEL)[0]


# ---- entries below the stop and trigger messages

def test_entry_below_stop_waits_for_trigger(trader):
    trader.price = 85.0
    msg = trader._execute_option_entry(entry())
    assert "at/below SL" in msg
    assert not trader.client.orders
    assert trader._load_pending()[0]["trade_data"]["entry_style"] == "BREAKOUT"


def test_resting_limit_becomes_trigger_below_stop(trader):
    trader.price = 110.0
    oid = rest_limit(trader)
    trader.price = 85.0
    trader.process_pending_queue()
    assert trader.client.orders[oid]["order_status"] == "CANCELLED"
    item = trader._load_pending()[0]
    assert item["kind"] == "single" and item["trade_data"]["entry_style"] == "BREAKOUT"


def test_trigger_hint_before_and_after_entry(trader):
    publish_trigger("hint-before")
    trader._execute_option_entry(entry(split_signal_id="hint-before"))
    assert not trader.client.orders
    trader._save_pending([])

    oid = rest_limit(trader, split_signal_id="hint-after")
    publish_trigger("hint-after")
    assert "waiting for trigger" in trader.hold_pending_for_trigger("hint-after", CHANNEL)
    assert trader.client.orders[oid]["order_status"] == "CANCELLED"


@pytest.mark.parametrize("text,expected", [
    ("Wait for trigger", True),
    ("wait for the trigger ⏳", True),
    ("Take entry after break 25400", True),
    ("Now wait for new level", False),
    ("25400 breakout done", False),
    ("Till nifty not break 25300 wait for pe side level", False),
    ("Nifty 25250 ce Buy 170 wait for trigger", False),
])
def test_trigger_hint_wording(text, expected):
    assert is_trigger_hint(text) is expected


@pytest.mark.parametrize("hint_first", [True, False])
def test_listener_pairs_trigger_hint(setup, hint_first):
    setup.queued = True
    messages = ["Wait for trigger", BUY] if hint_first else [BUY, "Wait for trigger"]

    async def run():
        for i, text in enumerate(messages, 1):
            await setup.listener._handle_message(event(text, i))

    asyncio.run(run())
    assert setup.parsed == [BUY]
    for t in setup.traders.values():
        td = t._load_pending()[0]["trade_data"]
        assert td["late_trigger"] if hint_first else td["entry_style"] == "BREAKOUT"


# ---- ordering and stale entries

def test_stale_live_entry_is_skipped(setup):
    ev = event(BUY, 1)
    ev.date = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(minutes=30)
    asyncio.run(setup.listener._handle_message(ev))
    assert not setup.executed


def test_reply_waits_for_earlier_message_and_can_supersede(setup):
    gate = threading.Event()

    def parse(message):
        if message["child_text"] == BUY:
            gate.wait(5)
            return signal("BUY", entry_range=[95.0, 105.0])
        return signal("EXIT_ALL")

    done = []
    setup.listener.assistant.parse_signal_as_event = parse
    setup.listener.multi_account.process_signal = lambda s, signal_id="": done.append(s.action) or {}

    async def run():
        first = asyncio.create_task(setup.listener._handle_message(event(BUY, 1)))
        await asyncio.sleep(0.05)
        second = asyncio.create_task(setup.listener._handle_message(event("Exit now", 2, reply=True)))
        await asyncio.sleep(0.1)
        assert not done
        gate.set()
        await asyncio.wait_for(asyncio.gather(first, second), 5)

    asyncio.run(run())
    assert done == ["EXIT_ALL"]


# ---- failover

def slow_cancel(b):
    def cancel(**kw):
        b.orders[kw["groww_order_id"]]["order_status"] = "CANCELLATION_REQUESTED"
    b.cancel_order = cancel

    def finish():
        for o in b.orders.values():
            if o["order_status"] == "CANCELLATION_REQUESTED":
                o["order_status"] = "CANCELLED"
    return finish


def test_delayed_stop_cancel_still_takes_target(env):
    t = env[0]()
    t.client.fail_target = True
    attach(t)
    t.drain_protection_alerts()
    finish = slow_cancel(t.client)
    t.price = 121
    t.monitor_protection_fallbacks()
    t.monitor_protection_fallbacks()
    assert t.client.qty == 75
    finish()
    t.monitor_protection_fallbacks()
    t.monitor_protection_fallbacks()
    assert t.client.qty == 0
    assert not any("not protected" in a for a in t.drain_protection_alerts())


def test_delayed_cancel_resumes_exit(env):
    t = env[0]()
    attach(t)
    finish = slow_cancel(t.client)
    assert "waiting for cancellation" in t.execute_trade({"action": "EXIT_ALL", "stock": SYMBOL})
    assert t.client.qty == 75
    finish()
    t.monitor_protection_fallbacks()
    assert t.client.qty == 0
    assert any("EXIT SUCCESS" in a for a in t.drain_protection_alerts())


def reject_targets(b, remark, calls):
    original = b.place_order

    def place(**kw):
        resp = original(**kw)
        if kw["order_type"] == "LIMIT":
            calls.append(resp["groww_order_id"])
        return resp
    b.place_order = place
    return lambda: [b.orders[o].update(order_status="REJECTED", remark=remark) for o in calls]


@pytest.mark.parametrize("remark,expected", [
    ("RMS:Margin Exceeds,Required:153674.05", 1),
    ("Order rejected by exchange", 2),
])
def test_rejected_targets_are_capped(env, remark, expected):
    t = env[0]()
    calls = []
    reject = reject_targets(t.client, remark, calls)
    attach(t)
    for _ in range(5):
        reject()
        t.monitor_protection_fallbacks()
        state = state_of(t)
        state["pairs"][0]["target_next_retry"] = 0
        t._pf_save(state)
    assert len(calls) == expected
    alerts = t.drain_protection_alerts()
    assert sum("target order failed" in a for a in alerts) == 1
    assert any(remark in a for a in alerts)
    assert not state_of(t).get("last_error")
    t.price = 121
    t.monitor_protection_fallbacks()
    assert t.client.qty == 0


def test_targets_can_be_monitor_only(env, monkeypatch):
    monkeypatch.setattr(Config, "FALLBACK_RESTING_TARGETS", False)
    t = env[0]()
    attach(t)
    assert not t.client.live("LIMIT")
    t.price = 121
    t.monitor_protection_fallbacks()
    assert t.client.qty == 0


def test_external_close_is_quiet_and_priced(env):
    t = env[0]()
    attach(t)
    t.drain_protection_alerts()
    b = t.client
    b.fill(b.place_order(order_type="LIMIT", quantity=75, price=97.0, trading_symbol=SYMBOL,
                         transaction_type="SELL", product="NRML", created_at="2026-12-29T10:02:00")["groww_order_id"])
    for o in b.live():
        o["order_status"] = "CANCELLED"
    t._record_completed_trade = MagicMock(wraps=t._record_completed_trade)
    t.monitor_protection_fallbacks()
    assert not t.drain_protection_alerts()
    state = state_of(t)
    state["mismatch"]["since"] = time.time() - 10
    t._pf_save(state)
    t.monitor_protection_fallbacks()
    assert t._record_completed_trade.call_args.kwargs["exit_price"] == 97


def test_hold_for_target_applies_after_failover_trail(env):
    t = env[0]()
    attach(t)
    msg = StateEngine(t).process(signal("TRAIL_SL", stop_loss=90.0, target=130.0, targets=[130.0]))
    assert "UPDATE_TGT SUCCESS" in msg


def test_channel_touch_trails_single_lot(env, monkeypatch):
    monkeypatch.setattr(Config, "SINGLE_LOT_TRAIL_ENABLED", True)
    t = env[0]()
    attach(t, targets=(120, 150))
    t.price = 115
    t.sync_target_progression_for_symbol(SYMBOL, forced_touch=1)
    t.monitor_protection_fallbacks()
    assert t.client.live("SL")[0]["trigger_price"] > 80


# ---- parsing and bookkeeping

def reply(child, parent=PARENT):
    return {"is_reply": True, "parent_text": parent, "child_text": child,
            "full_text": f"[CONTEXT: {parent}] {child}"}


def test_reentry_keeps_ladder():
    data = Assistant()._apply_revised_entry_levels(
        {"entry_range": [150, 150], "stop_loss": 135, "target": 160},
        revision_text="In premium decay its tocuh sl ..but keep focus on same level if it go above 150",
        fallback_text=PARENT,
    )
    assert data["targets"] == [160, 180, 200]


def test_reply_reuses_parent_contract():
    a = Assistant()
    a.api_key = "x"
    a._llm_parse_forced = MagicMock(return_value={"is_trade": False})
    raw = a.parse_signal(reply("All targets achieved."))
    assert raw["action"] == "RECONCILE" and raw["trading_symbol"].endswith("25200CE")
    assert not raw.get("bind_unique_active")

    stock = "BUY RELIANCE 1400 CE AT 20 SL 15"
    a._reuse_parent_contract({"action": "BUY", "official_symbol": "RELIANCE", "strike": "1400",
                              "option_type": "CE", "trading_symbol": "RELIANCE26DEC1400CE",
                              "stock": "RELIANCE26DEC1400CE"}, stock)
    raw = a.parse_signal(reply("All targets achieved.", stock))
    assert raw["trading_symbol"] == "RELIANCE26DEC1400CE"


def test_ambiguous_profit_text_is_not_forced():
    a = Assistant()
    text = "Once all book profit \n\nOur trade running in profit"
    assert a._detect_forced_intent(text, text) is None
    assert a._detect_forced_intent("Book profit now", "Book profit now")[0] == "EXIT_ALL"


def test_spaced_ordinal_target():
    assert Trader._channel_target_hit_index("2 nd tgt done ✅") == 2
    assert Trader._channel_target_hit_index("1 St tgt done ✅") == 1


def test_fill_price_from_order_detail(env):
    t = env[0]()
    t.client.get_order_status = lambda **kw: {"groww_order_id": "o", "order_status": "EXECUTED", "filled_quantity": 75}
    t.client.get_order_detail = lambda **kw: {"order_status": "EXECUTED", "filled_quantity": 75, "average_fill_price": 98.5}
    fill = t._fetch_order_fill(segment="FNO", groww_order_id="o", fallback_price=100, fallback_qty=75)
    assert fill["avg_price"] == 98.5 and fill["filled_qty"] == 75


def test_filled_oco_leg_stays_filled(env):
    t = env[0](qty=150)
    t.client.fail_oco = False
    attach(t, qty=150, targets=(120, 140))
    rec = t._get_active_trade_record(SYMBOL)
    legs = sorted(rec["oco_legs"], key=lambda leg: leg["target_index"])
    t.client.smart[legs[0]["smart_order_id"]]["status"] = "COMPLETED"
    t.client.qty = 75
    rec["remaining_qty"] = 75
    t._persist_active_trade_record(SYMBOL, rec)
    t._rearm_oco_for_open_position(SYMBOL, rec, t.client.get_positions_for_user()["positions"][0], force=True)
    after = t._get_active_trade_record(SYMBOL)
    assert after["remaining_qty"] == 75
    assert t._refresh_remaining_qty(after, from_filled_legs=True)["remaining_qty"] == 75
