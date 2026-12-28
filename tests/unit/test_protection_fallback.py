from __future__ import annotations

import copy
import json
import logging
import time
from unittest.mock import patch

import pytest

from src.core.config import Config
from src.persistence.db import Database
from src.trading.execution import trader as trader_module
from src.trading.execution.trader import Trader

SYMBOL = "NIFTY26DEC25150PE"


class BrokerError(Exception):
    def __init__(self, msg, code="500"):
        super().__init__(msg)
        self.msg = msg
        self.code = code


class Broker:
    SMART_ORDER_TYPE_OCO = "OCO"
    SEGMENT_FNO = "FNO"

    def __init__(self, qty=75):
        self.qty = qty
        self.orders = {}
        self.smart = {}
        self.oco_calls = 0
        self.fail_oco = True
        self.fail_oco_after = 0
        self.fail_sl = False
        self.fail_target = False
        self.fail_cancel = False
        self.seq = 0

    def next_id(self, prefix):
        self.seq += 1
        return f"{prefix}{self.seq}"

    def create_smart_order(self, **kw):
        self.oco_calls += 1
        if self.fail_oco and self.oco_calls > self.fail_oco_after:
            raise BrokerError("Internal Server Error")
        sid = self.next_id("oco")
        self.smart[sid] = dict(kw, smart_order_id=sid, status="ACTIVE")
        return copy.deepcopy(self.smart[sid])

    def get_smart_order(self, **kw):
        return copy.deepcopy(self.smart[kw["smart_order_id"]])

    def get_smart_order_list(self, **kw):
        if kw.get("page", 0):
            return {"orders": []}
        return {
            "orders": [
                copy.deepcopy(o)
                for o in self.smart.values()
                if o["status"] == kw.get("status", "ACTIVE")
            ]
        }

    def cancel_smart_order(self, **kw):
        o = self.smart[kw["smart_order_id"]]
        if o["status"] == "ACTIVE":
            o["status"] = "CANCELLED"
        return copy.deepcopy(o)

    def modify_smart_order(self, **kw):
        o = self.smart[kw["smart_order_id"]]
        for k in ("target", "stop_loss", "quantity"):
            if kw.get(k) is not None:
                o[k] = kw[k]
        return copy.deepcopy(o)

    def get_positions_for_user(self, **kw):
        return {
            "positions": [
                {
                    "trading_symbol": SYMBOL,
                    "net_quantity": self.qty,
                    "product": "NRML",
                    "exchange": "NSE",
                    "segment": "FNO",
                }
            ]
        }

    def place_order(self, **kw):
        if kw["order_type"] == "SL" and self.fail_sl:
            raise BrokerError("Stop order rejected", "400")
        if kw["order_type"] == "LIMIT" and self.fail_target:
            raise BrokerError("Target order rejected", "400")
        oid = self.next_id("ord")
        self.orders[oid] = dict(
            kw,
            groww_order_id=oid,
            order_status="OPEN",
            filled_quantity=0,
            average_fill_price=0,
        )
        if kw["order_type"] == "MARKET":
            self.fill(oid)
        return {"groww_order_id": oid, "order_status": self.orders[oid]["order_status"]}

    def fill(self, oid, qty=None):
        o = self.orders[oid]
        qty = o["quantity"] - o["filled_quantity"] if qty is None else qty
        o["filled_quantity"] += qty
        o["average_fill_price"] = o["price"] or 100
        o["order_status"] = "EXECUTED" if o["filled_quantity"] >= o["quantity"] else "OPEN"
        self.qty -= qty

    def get_order_detail(self, **kw):
        return copy.deepcopy(self.orders[kw["groww_order_id"]])

    def get_order_status(self, **kw):
        return self.get_order_detail(**kw)

    def get_order_status_by_reference(self, **kw):
        for o in self.orders.values():
            if o.get("order_reference_id") == kw["order_reference_id"]:
                return copy.deepcopy(o)
        raise BrokerError("Order not found", "404")

    def get_order_list(self, **kw):
        page = kw.get("page", 0)
        rows = list(self.orders.values())
        return {"order_list": copy.deepcopy(rows[page * 25:(page + 1) * 25])}

    def cancel_order(self, **kw):
        if self.fail_cancel:
            raise BrokerError("Cancel failed")
        o = self.orders[kw["groww_order_id"]]
        if o["order_status"] not in ("EXECUTED", "CANCELLED"):
            o["order_status"] = "CANCELLED"
        return copy.deepcopy(o)

    def modify_order(self, **kw):
        o = self.orders[kw["groww_order_id"]]
        o["quantity"] = kw["quantity"]
        o["price"] = kw["price"]
        o["trigger_price"] = kw["trigger_price"]
        return copy.deepcopy(o)

    def live(self, kind=None):
        return [
            o for o in self.orders.values()
            if o["order_status"] == "OPEN" and (kind is None or o["order_type"] == kind)
        ]


@pytest.fixture
def env(tmp_path, monkeypatch):
    database = Database(str(tmp_path / "test.db"))
    monkeypatch.setattr(trader_module, "db", database)
    monkeypatch.setattr(Config, "MULTI_TARGET_ENABLED", True)
    monkeypatch.setattr(Config, "SINGLE_LOT_TRAIL_ENABLED", False)
    monkeypatch.setattr(Config, "TARGET_SPLIT_2", "50:50")
    monkeypatch.setattr(Config, "NEW_ENTRY_CUTOFF_ENABLED", False, raising=False)

    def make(account="supraja-groww", qty=75):
        t = Trader(dry_run=True, account_id=account)
        t.client = Broker(qty)
        t.place_entry_orders = True
        t.dry_run = False
        t.price = 100.0
        t._fetch_ltp = lambda *a, **kw: t.price
        t._market_window_state_ist = lambda: "open"
        t.bind_signal_channel(-100111)
        return t

    yield make, database
    database._conn.close()


def attach(t, qty=75, targets=(120,)):
    targets = list(targets)
    t._save_active_trade(
        SYMBOL,
        "",
        stop_loss=80.0,
        target=float(targets[0]),
        entry_side="BUY",
        entry_qty=qty,
        remaining_qty=qty,
        product="NRML",
        lot_size=75,
        entry_avg_price=100.0,
        opened_at_ist=t._now_ist_iso(),
        entry_order_id="entry-" + t.account_id,
        signal_targets=[float(x) for x in targets],
    )
    return t._attach_oco_after_buy_safe(
        {
            "action": "BUY",
            "quantity": qty,
            "lot_size": 75,
            "stop_loss": 80.0,
            "target": float(targets[0]),
            "targets": [float(x) for x in targets],
        },
        "NSE",
        SYMBOL,
        "FNO",
        entry_order_id="entry-" + t.account_id,
        entry_avg_price=100.0,
    )


@pytest.mark.parametrize("filled_side,other", [("SL", "LIMIT"), ("LIMIT", "SL")])
def test_execution_cancels_linked_order(env, filled_side, other):
    make, _ = env
    t = make()
    result = attach(t)
    assert "protected with linked regular orders" in result
    b = t.client
    assert [o["order_type"] for o in b.orders.values()] == ["SL", "LIMIT"]
    b.fill(b.live(filled_side)[0]["groww_order_id"])
    t.monitor_protection_fallbacks()
    assert not b.live(other)
    assert not t._load_active_trades()
    assert not t._pf_all()


def test_partial_fill_resizes_opposite_order(env):
    make, _ = env
    t = make(qty=150)
    attach(t, qty=150)
    b = t.client
    target = b.live("LIMIT")[0]
    b.fill(target["groww_order_id"], 75)
    t.monitor_protection_fallbacks()
    assert b.live("SL")[0]["quantity"] == 75
    assert t._get_active_trade_record(SYMBOL)["remaining_qty"] == 75


def test_failed_stop_keeps_position_and_allows_new_entries(env):
    make, _ = env
    t = make()
    t.client.fail_sl = True
    attach(t)
    assert t.client.qty == 75
    assert all(o["order_type"] != "MARKET" for o in t.client.orders.values())
    alerts = t.drain_protection_alerts()
    assert sum("Position is not protected" in a for a in alerts) == 1
    with patch.object(Config, "new_entry_cutoff_reason", return_value=None), \
         patch.object(Config, "fno_entry_block_reason", return_value=None), \
         patch.object(t, "_execute_option_entry", return_value="entry accepted") as entry:
        result = t.execute_trade({"action": "BUY", "stock": "NIFTY26DEC25250CE"})
    assert result == "entry accepted"
    entry.assert_called_once()

    calls = len(t.client.orders)
    t.monitor_protection_fallbacks()
    assert len(t.client.orders) == calls
    assert not t.drain_protection_alerts()

    state = next(iter(t._pf_all().values()))
    state["unprotected_alert_at"] = time.time() - 601
    for p in state["pairs"]:
        p["next_retry"] = 0
    t._pf_save(state)
    t.monitor_protection_fallbacks()
    assert any("Reminder: Position is not protected" in a for a in t.drain_protection_alerts())

    state = next(iter(t._pf_all().values()))
    for p in state["pairs"]:
        p["next_retry"] = 0
    t._pf_save(state)
    t.client.fail_sl = False
    t.monitor_protection_fallbacks()
    assert any("Protection restored" in a for a in t.drain_protection_alerts())


def test_price_below_stop_does_not_close_position(env):
    make, _ = env
    t = make()
    t.price = 70
    attach(t)
    assert not t.client.orders
    assert t.client.qty == 75
    assert any("Position is not protected" in a for a in t.drain_protection_alerts())


def test_target_failure_keeps_stop_and_monitors_target(env):
    make, _ = env
    t = make()
    attach(t)
    # Recreate the target failure on a separate account.
    t2 = make("senthil-groww")
    t2.client.fail_target = True
    attach(t2)
    assert len(t2.client.live("SL")) == 1
    assert not t2.client.live("LIMIT")
    t2.price = 121
    t2.monitor_protection_fallbacks()
    assert t2.client.qty == 0
    assert not t2.client.live()


def test_account_mode_restart_and_rearm(env):
    make, _ = env
    t = make()
    attach(t)
    assert t.protection_mode() == "REGULAR"
    assert t.client.oco_calls == 1

    restarted = make()
    restarted.client = t.client
    restarted.monitor_protection_fallbacks()
    rec = restarted._get_active_trade_record(SYMBOL)
    restarted._rearm_oco_for_open_position(
        SYMBOL, rec, restarted.client.get_positions_for_user()["positions"][0], force=True
    )
    assert len(restarted.client.orders) == 2
    assert restarted.client.oco_calls == 1

    restarted.set_protection_mode("OCO")
    assert restarted.protection_mode() == "OCO"
    assert len(restarted.client.live()) == 2


def test_partial_oco_success_is_preserved(env):
    make, _ = env
    t = make(qty=150)
    t.client.fail_oco_after = 1
    attach(t, qty=150, targets=(120, 140))
    assert len(t.client.smart) == 1
    assert len(t.client.live("SL")) == 1
    assert t.client.live("SL")[0]["quantity"] == 75
    assert t.client.live("LIMIT")[0]["price"] == t._take_profit_order_price(140)


def test_trail_and_user_exit(env):
    make, _ = env
    t = make()
    attach(t)
    result = t.execute_trade({"action": "TRAIL_SL", "stock": SYMBOL, "stop_loss": 90})
    assert "SUCCESS" in result
    assert t.client.live("SL")[0]["trigger_price"] == 90

    t.client.fail_cancel = True
    result = t.execute_trade({"action": "EXIT_ALL", "stock": SYMBOL})
    assert "EXIT_ALL stopped" in result
    assert t.client.qty == 75

    t.client.fail_cancel = False
    result = t.execute_trade({"action": "EXIT_ALL", "stock": SYMBOL})
    assert "EXIT SUCCESS" in result
    assert t.client.qty == 0
    assert not t.client.live()
    assert not t._load_active_trades()


def test_cancellation_failure_alerts_and_retries(env):
    make, _ = env
    t = make()
    attach(t)
    t.drain_protection_alerts()
    t.client.fill(t.client.live("SL")[0]["groww_order_id"])
    t.client.fail_cancel = True
    t.monitor_protection_fallbacks()
    assert any("could not confirm cancellation" in a for a in t.drain_protection_alerts())
    t.client.fail_cancel = False
    state = next(iter(t._pf_all().values()))
    for p in state["pairs"]:
        for side in ("sl", "target"):
            if p.get(side):
                p[side]["cancel_next"] = 0
    t._pf_save(state)
    t.monitor_protection_fallbacks()
    assert not t.client.live()
    assert not t._pf_all()


def test_oco_error_log_contains_shareable_diagnostics(env, caplog):
    from src.trading.execution import groww_egress

    make, _ = env
    t = make()
    t._access_token = "secret-access-token"

    class Response:
        status_code = 500
        headers = {"x-request-id": "response-123"}

        def json(self):
            return {
                "status": "FAILURE",
                "error": {"code": "GA500", "message": "Internal Server Error"},
                "token": "secret-access-token",
            }

    original = t.client.create_smart_order

    def create(**kw):
        groww_egress._capture_response(Response(), {"headers": {"x-request-id": "request-123"}})
        return original(**kw)

    t.client.create_smart_order = create
    with caplog.at_level(logging.WARNING):
        attach(t)
    logs = [r.getMessage() for r in caplog.records if "[GROWW OCO API ERROR]" in r.getMessage()]
    assert len(logs) == 1
    data = json.loads(logs[0].split("] ", 1)[1])
    assert data["account"] == "supraja-groww"
    assert data["endpoint"] == "POST /v1/order-advance/create"
    assert data["http_status"] == 500
    assert data["error_code"] == "500"
    assert data["error_message"] == "Internal Server Error"
    assert data["request_id"] == "request-123"
    assert data["reference_id"]
    assert "secret-access-token" not in logs[0]
from tests.unit.test_protection_fallback import *

def test_rearm_failure_switches_to_regular_orders(env):
    make, _ = env
    t = make()
    t.client.fail_oco = False
    attach(t)
    assert len(t.client.smart) == 1
    for o in t.client.smart.values():
        o["status"] = "EXPIRED"
    t.client.fail_oco = True
    rec = t._get_active_trade_record(SYMBOL)
    pos = t.client.get_positions_for_user()["positions"][0]
    ok, msg = t._rearm_oco_for_open_position(SYMBOL, rec, pos, force=True)
    assert ok, msg
    assert len(t.client.live("SL")) == 1
    assert len(t.client.live("LIMIT")) == 1
    assert t.protection_mode() == "REGULAR"

def test_later_trade_uses_regular_orders_directly(env):
    make, _ = env
    t = make()
    attach(t)
    t.client.fill(t.client.live("SL")[0]["groww_order_id"])
    t.monitor_protection_fallbacks()
    t.client.qty = 75
    # Allow the test fixture to reuse the previous entry id.
    t._closed_entry_order_ids.clear()
    attach(t)
    assert t.client.oco_calls == 1
    assert len(t.client.live("SL")) == 1
