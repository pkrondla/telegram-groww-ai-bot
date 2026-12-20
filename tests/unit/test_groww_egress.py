"""Per-account Groww source_ip / static_ip egress binding."""
from __future__ import annotations

import json
import os
import sys
import types
import unittest
from unittest.mock import patch

os.environ.setdefault("TELEGRAM_API_ID", "1")
os.environ.setdefault("TELEGRAM_API_HASH", "x")
os.environ.setdefault("TELEGRAM_SIGNAL_CHAT_IDS", "1")
os.environ.setdefault("TELEGRAM_ADMIN_ID", "1")
os.environ.setdefault("OPENAI_API_KEY", "x")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from src.core.env_file import update_account_capital_in_json  # noqa: E402
from src.trading.execution.accounts import parse_accounts_json  # noqa: E402
from src.trading.execution.groww_egress import (  # noqa: E402
    GrowwClientProxy,
    bind_groww_client,
    current_source_ip,
    groww_egress,
    normalize_ipv4,
    verify_account_egress,
)
from src.trading.execution.trader import Trader  # noqa: E402

SECRET = "JBSWY3DPEHPK3PXP"


def _account(**overrides):
    row = {
        "account_id": "acc1",
        "api_key": "tok",
        "totp_secret": SECRET,
        "enabled": True,
    }
    row.update(overrides)
    return row


class TestAccountIpConfig(unittest.TestCase):
    def test_single_account_ips_are_optional(self):
        acc = parse_accounts_json(json.dumps([_account()]))[0]
        self.assertEqual(acc.source_ip, "")
        self.assertEqual(acc.static_ip, "")

    def test_source_and_static_ip_are_parsed(self):
        acc = parse_accounts_json(
            json.dumps([_account(source_ip="10.0.1.10", static_ip="3.110.1.10")])
        )[0]
        self.assertEqual(acc.source_ip, "10.0.1.10")
        self.assertEqual(acc.static_ip, "3.110.1.10")

    def test_partial_ip_pair_is_rejected(self):
        with self.assertRaises(ValueError) as ctx:
            parse_accounts_json(json.dumps([_account(source_ip="10.0.1.10")]))
        self.assertIn("both source_ip and static_ip", str(ctx.exception))

    def test_ipv6_is_rejected(self):
        with self.assertRaises(ValueError):
            parse_accounts_json(
                json.dumps([_account(source_ip="::1", static_ip="3.110.1.10")])
            )

    def test_multi_account_requires_unique_ips(self):
        raw = json.dumps(
            [
                _account(account_id="acc1"),
                _account(account_id="acc2", api_key="tok2"),
            ]
        )
        with self.assertRaises(ValueError) as ctx:
            parse_accounts_json(raw)
        self.assertIn("source_ip", str(ctx.exception))

    def test_duplicate_static_ip_is_rejected(self):
        raw = json.dumps(
            [
                _account(account_id="acc1", source_ip="10.0.1.10", static_ip="3.110.1.10"),
                _account(
                    account_id="acc2",
                    api_key="tok2",
                    source_ip="10.0.1.11",
                    static_ip="3.110.1.10",
                ),
            ]
        )
        with self.assertRaises(ValueError) as ctx:
            parse_accounts_json(raw)
        self.assertIn("Duplicate static_ip", str(ctx.exception))

    def test_capital_update_preserves_ip_fields(self):
        raw = json.dumps(
            [_account(source_ip="10.0.1.10", static_ip="3.110.1.10", account_capital_inr=1)]
        )
        new_json, changed = update_account_capital_in_json(raw, 500000, "acc1")
        self.assertEqual(changed, ["acc1"])
        saved = json.loads(new_json)[0]
        self.assertEqual(saved["source_ip"], "10.0.1.10")
        self.assertEqual(saved["static_ip"], "3.110.1.10")
        self.assertEqual(saved["account_capital_inr"], 500000)


class TestGrowwEgressHelpers(unittest.TestCase):
    def test_normalize_ipv4(self):
        self.assertEqual(normalize_ipv4(" 3.110.1.10 "), "3.110.1.10")
        self.assertEqual(normalize_ipv4(""), "")

    def test_groww_egress_sets_thread_source_ip(self):
        self.assertEqual(current_source_ip(), "")
        with groww_egress("10.0.1.11"):
            self.assertEqual(current_source_ip(), "10.0.1.11")
        self.assertEqual(current_source_ip(), "")

    def test_proxy_pins_source_ip_during_client_call(self):
        seen: list[str] = []

        class _Client:
            MARKER = "OCO"

            def ping(self):
                seen.append(current_source_ip())
                return "pong"

        proxy = bind_groww_client(_Client(), "10.0.1.12")
        self.assertIsInstance(proxy, GrowwClientProxy)
        self.assertEqual(proxy.MARKER, "OCO")
        self.assertEqual(proxy.ping(), "pong")
        self.assertEqual(seen, ["10.0.1.12"])
        self.assertEqual(current_source_ip(), "")

    def test_verify_account_egress_detects_mismatch(self):
        with patch(
            "src.trading.execution.groww_egress.discover_public_ip",
            return_value="3.110.1.99",
        ):
            ok, observed, error = verify_account_egress("10.0.1.10", "3.110.1.10")
        self.assertFalse(ok)
        self.assertEqual(observed, "3.110.1.99")
        self.assertIn("mismatch", error)


class TestTraderEgressFailClosed(unittest.TestCase):
    def setUp(self):
        Trader._token_cooldown_until = 0.0

    def _fake_growwapi(self, calls):
        mod = types.ModuleType("growwapi")

        class GrowwAPI:
            def __init__(self, token):
                self.token = token

            @staticmethod
            def get_access_token(**kwargs):
                calls.append(kwargs)
                return "tok1"

        mod.GrowwAPI = GrowwAPI
        return mod

    def test_failed_egress_blocks_login(self):
        calls: list = []
        with patch.dict(sys.modules, {"growwapi": self._fake_growwapi(calls)}):
            with patch(
                "src.trading.execution.trader.verify_account_egress",
                return_value=(False, "1.2.3.4", "mismatch"),
            ):
                trader = Trader(
                    dry_run=True,
                    account_id="acc1",
                    api_key="tok",
                    totp_secret=SECRET,
                    source_ip="10.0.1.10",
                    static_ip="3.110.1.10",
                )
        self.assertIsNone(trader.client)
        self.assertEqual(calls, [])
        self.assertFalse(trader._egress_ok)
        self.assertFalse(trader.check_trading_access(log_fail=False))

    def test_verified_egress_wraps_client(self):
        calls: list = []
        with patch.dict(sys.modules, {"growwapi": self._fake_growwapi(calls)}):
            with patch(
                "src.trading.execution.trader.verify_account_egress",
                return_value=(True, "3.110.1.10", ""),
            ):
                trader = Trader(
                    dry_run=True,
                    account_id="acc1",
                    api_key="tok",
                    totp_secret=SECRET,
                    source_ip="10.0.1.10",
                    static_ip="3.110.1.10",
                )
        self.assertIsInstance(trader.client, GrowwClientProxy)
        self.assertEqual(len(calls), 1)
        self.assertTrue(trader._egress_ok)


if __name__ == "__main__":
    unittest.main()
