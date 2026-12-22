"""One-lot runner: last-target OCO plus T1/T2 stop locks."""
from __future__ import annotations

import os
import sys
import types
from unittest.mock import MagicMock

os.environ.setdefault("TELEGRAM_API_ID", "1")
os.environ.setdefault("TELEGRAM_API_HASH", "x")
os.environ.setdefault("TELEGRAM_SIGNAL_CHAT_IDS", "1")
os.environ.setdefault("TELEGRAM_ADMIN_ID", "1")
os.environ.setdefault("OPENAI_API_KEY", "x")

growwapi_stub = types.ModuleType("growwapi")


class _FakeAPI:
    SMART_ORDER_TYPE_OCO = "OCO"


growwapi_stub.GrowwAPI = _FakeAPI
sys.modules.setdefault("growwapi", growwapi_stub)
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from src.core.config import Config  # noqa: E402
from src.trading.execution.trader import Trader  # noqa: E402


SYMBOL = "NIFTY26D2225400CE"


def _runner_rec(*, targets, stage="NONE", sl=180.0, entry=201.3, target_index=None):
    idx = int(target_index or len(targets))
    return {
        "smart_order_id": "OCO-RUN",
        "entry_side": "BUY",
        "entry_qty": 65,
        "remaining_qty": 65,
        "lot_size": 65,
        "entry_avg_price": entry,
        "stop_loss": sl,
        "sl_true": sl,
        "target": float(targets[-1]),
        "signal_targets": list(targets),
        "sl_progress_stage": stage,
        "oco_legs": [
            {
                "smart_order_id": "OCO-RUN",
                "qty": 65,
                "target_index": idx,
                "target_signal": float(targets[idx - 1]),
                "target_broker": float(targets[idx - 1]),
                "status": "ACTIVE",
            }
        ],
        "protection_plan_legs": [
            {
                "logical_leg_id": f"L{idx}",
                "target_index": idx,
                "allocated_qty": 65,
                "target_signal_original": float(targets[idx - 1]),
                "target_signal_current": float(targets[idx - 1]),
                "leg_state": "ACTIVE",
            }
        ],
    }


def _trader_with_book(rec: dict) -> Trader:
    t = Trader(dry_run=True, account_id="test-account", api_key="x")
    t.client = None
    book = {SYMBOL: dict(rec)}

    t._load_active_trades = lambda: book
    t._get_active_trade_record = lambda symbol: dict(book.get(SYMBOL) or {})
    t.resolve_active_symbol = lambda symbol, channel_id=None: SYMBOL

    def _save(symbol, order_id, **kwargs):
        current = dict(book.get(SYMBOL) or {})
        if kwargs.get("stop_loss") is not None:
            current["stop_loss"] = float(kwargs["stop_loss"])
        if kwargs.get("sl_progress_stage") is not None:
            current["sl_progress_stage"] = kwargs["sl_progress_stage"]
        if kwargs.get("oco_legs") is not None:
            current["oco_legs"] = kwargs["oco_legs"]
        book[SYMBOL] = current

    def _levels(symbol, stop_loss=None, target=None, sl_true=None, runner_peak_ltp=None, **_kwargs):
        current = dict(book.get(SYMBOL) or {})
        if stop_loss is not None:
            current["stop_loss"] = float(stop_loss)
        if sl_true is not None:
            current["sl_true"] = float(sl_true)
        if runner_peak_ltp is not None:
            current["runner_peak_ltp"] = float(runner_peak_ltp)
        book[SYMBOL] = current

    t._save_active_trade = _save
    t._update_active_trade_levels = _levels
    t._book = book
    return t


class TestChannelHitIndex:
    def test_t1_hit(self):
        assert Trader._channel_target_hit_index("TARGET 1 : 213 HITS") == 1

    def test_t2_hit(self):
        assert Trader._channel_target_hit_index("TARGET 2 : 230 HITS") == 2

    def test_first_target_done(self):
        assert Trader._channel_target_hit_index("1st tgt done") == 1

    def test_target_1_done_channel_wording(self):
        assert Trader._channel_target_hit_index("TARGET 1 DONE 🎯🎯🎯") == 1

    def test_plain_ladder_is_not_a_hit(self):
        assert Trader._channel_target_hit_index("TARGET: 213 / 230 / 255") == 0


class TestSingleLotRunnerLock:
    def setup_method(self):
        self._trail = Config.SINGLE_LOT_TRAIL_ENABLED
        self._multi = Config.MULTI_TARGET_ENABLED
        Config.SINGLE_LOT_TRAIL_ENABLED = True
        Config.MULTI_TARGET_ENABLED = True

    def teardown_method(self):
        Config.SINGLE_LOT_TRAIL_ENABLED = self._trail
        Config.MULTI_TARGET_ENABLED = self._multi

    def test_normalize_keeps_touch_stage(self):
        t = Trader(dry_run=True, account_id="test-account", api_key="x")
        out = t._normalize_active_trade_record({"sl_progress_stage": "T1_TOUCHED"})
        assert out["sl_progress_stage"] == "T1_TOUCHED"

    def test_ltp_below_t1_does_nothing(self):
        rec = _runner_rec(targets=[213.0, 230.0, 255.0])
        t = _trader_with_book(rec)
        assert t.sync_single_lot_runner_for_symbol(SYMBOL, rec=rec, ltp=210.0) is None
        assert t._book[SYMBOL]["sl_progress_stage"] == "NONE"
        assert t._book[SYMBOL]["sl_true"] == 180.0

    def test_t1_touch_moves_sl_to_entry(self):
        rec = _runner_rec(targets=[213.0, 230.0])
        t = _trader_with_book(rec)
        msg = t.sync_single_lot_runner_for_symbol(SYMBOL, rec=rec, ltp=213.0)
        assert msg and "T1 reached" in msg
        assert t._book[SYMBOL]["sl_progress_stage"] == "T1_TOUCHED"
        assert t._book[SYMBOL]["sl_true"] == 201.3
        assert t._book[SYMBOL]["oco_legs"][0]["target_index"] == 2

    def test_t2_touch_on_three_targets_moves_sl_to_t1(self):
        rec = _runner_rec(targets=[213.0, 230.0, 255.0], stage="T1_TOUCHED", sl=201.3)
        t = _trader_with_book(rec)
        msg = t.sync_single_lot_runner_for_symbol(SYMBOL, rec=rec, ltp=230.0)
        assert msg and "T2 reached" in msg
        assert t._book[SYMBOL]["sl_progress_stage"] == "T2_TOUCHED"
        assert t._book[SYMBOL]["sl_true"] == 213.0
        assert t._book[SYMBOL]["oco_legs"][0]["target_index"] == 3

    def test_channel_t1_hit_locks_without_ltp(self):
        rec = _runner_rec(targets=[213.0, 230.0])
        t = _trader_with_book(rec)
        t._fetch_ltp = MagicMock(return_value=0.0)
        msg = t.sync_single_lot_runner_for_symbol(SYMBOL, rec=rec, forced_touch=1)
        assert msg and "T1 reached" in msg
        assert t._book[SYMBOL]["sl_true"] == 201.3

    def test_legacy_t1_leg_is_not_a_runner(self):
        rec = _runner_rec(targets=[213.0, 230.0], target_index=1)
        t = _trader_with_book(rec)
        assert t._is_single_lot_runner(rec) is False
        assert t.sync_single_lot_runner_for_symbol(SYMBOL, rec=rec, ltp=220.0) is None

    def test_peak_ltp_locks_after_t1_retraces(self):
        rec = _runner_rec(targets=[75.0, 95.0, 105.0], sl=45.0, entry=65.0)
        rec["runner_peak_ltp"] = 75.0
        t = _trader_with_book(rec)
        msg = t.sync_single_lot_runner_for_symbol(SYMBOL, rec=rec, ltp=70.0)
        assert msg and "T1 reached" in msg
        assert t._book[SYMBOL]["sl_progress_stage"] == "T1_TOUCHED"
        assert t._book[SYMBOL]["sl_true"] == 65.0

    def test_below_t1_records_peak_without_locking(self):
        rec = _runner_rec(targets=[75.0, 95.0, 105.0], sl=45.0, entry=65.0)
        t = _trader_with_book(rec)
        assert t.sync_single_lot_runner_for_symbol(SYMBOL, rec=rec, ltp=72.0) is None
        assert t._book[SYMBOL]["runner_peak_ltp"] == 72.0
        assert t._book[SYMBOL]["sl_progress_stage"] == "NONE"
