from __future__ import annotations

import base64
import binascii
import json
from dataclasses import dataclass, field
from typing import Any

from src.core.env_file import parse_fixed_lots
from src.trading.execution.groww_egress import normalize_ipv4


@dataclass
class AccountConfig:
    account_id: str
    display_name: str
    enabled: bool = True
    # Groww "TOTP token" (Groww Cloud API Keys > Generate TOTP token). Sent as the bearer
    # credential when exchanging a TOTP code for the daily access token.
    api_key: str = ""
    # Base32 secret that goes with the TOTP token (shown once by Groww; or the QR secret).
    totp_secret: str = ""
    dry_run: bool | None = None
    account_capital_inr: float = 0.0
    # Optional fixed-mode lot overrides. None means use the global INDEX/STOCK counts.
    index_order_lots: int | None = None
    stock_order_lots: int | None = None
    # Private IPv4 on the bot host NIC. Groww calls for this account bind to it.
    source_ip: str = ""
    # Public Elastic IP registered on this Groww account. Must match egress from source_ip.
    static_ip: str = ""

    @property
    def safe_name(self) -> str:
        return self.display_name or self.account_id


def _to_bool(value: Any, default: bool = False) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    s = str(value).strip().lower()
    if s in ("1", "true", "yes", "y", "on"):
        return True
    if s in ("0", "false", "no", "n", "off"):
        return False
    return default


def normalize_totp_secret(value: Any) -> str:
    """Strip whitespace/dashes and upper-case a base32 TOTP secret."""
    return "".join(str(value or "").split()).replace("-", "").upper()


def is_valid_totp_secret(secret: str) -> bool:
    """True when *secret* is non-empty, valid base32 (what pyotp expects)."""
    s = normalize_totp_secret(secret)
    if not s:
        return False
    try:
        base64.b32decode(s + "=" * (-len(s) % 8), casefold=True)
    except (binascii.Error, ValueError):
        return False
    return True


def _optional_account_lots(item: dict, key: str, account_id: str) -> int | None:
    """Parse an optional per-account fixed lot count. Missing/blank means unset."""
    if key not in item or item.get(key) is None:
        return None
    raw = item.get(key)
    if isinstance(raw, str) and not raw.strip():
        return None
    parsed = parse_fixed_lots(raw, cap=10**6)
    if parsed is None:
        raise ValueError(
            f"Account '{account_id}': {key} must be a whole number of lots >= 1."
        )
    return parsed


def parse_accounts_json(raw: str) -> list[AccountConfig]:
    payload = str(raw or "").strip()
    if not payload:
        return []
    data = json.loads(payload)
    if not isinstance(data, list):
        raise ValueError("GROWW_ACCOUNTS_JSON must be a JSON array.")
    out: list[AccountConfig] = []
    seen: set[str] = set()
    for i, item in enumerate(data):
        if not isinstance(item, dict):
            raise ValueError(f"Account entry at index {i} is not an object.")
        account_id = str(item.get("account_id") or "").strip()
        if not account_id:
            raise ValueError(f"Missing account_id at index {i}.")
        if account_id in seen:
            raise ValueError(f"Duplicate account_id '{account_id}'.")
        seen.add(account_id)
        display_name = str(item.get("display_name") or account_id).strip()
        try:
            cap = float(item.get("account_capital_inr") or 0)
        except Exception:
            cap = 0.0
        index_order_lots = _optional_account_lots(item, "index_order_lots", account_id)
        stock_order_lots = _optional_account_lots(item, "stock_order_lots", account_id)
        enabled = _to_bool(item.get("enabled"), True)
        totp_secret = normalize_totp_secret(item.get("totp_secret"))
        try:
            source_ip = normalize_ipv4(item.get("source_ip"), field_name="source_ip")
            static_ip = normalize_ipv4(item.get("static_ip"), field_name="static_ip")
        except ValueError as exc:
            raise ValueError(f"Account '{account_id}': {exc}") from exc
        if bool(source_ip) != bool(static_ip):
            raise ValueError(
                f"Account '{account_id}' must set both source_ip and static_ip, or neither."
            )
        if enabled:
            if str(item.get("api_secret") or "").strip() and not totp_secret:
                raise ValueError(
                    f"Account '{account_id}' uses the old api_key/api_secret login, which is no "
                    "longer supported (it needed a daily manual approval). In Groww Cloud API Keys "
                    "use 'Generate TOTP token', then set \"api_key\" to the TOTP token and add "
                    "\"totp_secret\" with its secret; remove \"api_secret\"."
                )
            if totp_secret and not is_valid_totp_secret(totp_secret):
                raise ValueError(
                    f"Account '{account_id}' has an invalid totp_secret (expected a base32 string)."
                )
        out.append(
            AccountConfig(
                account_id=account_id,
                display_name=display_name,
                enabled=enabled,
                api_key=str(item.get("api_key") or "").strip(),
                totp_secret=totp_secret,
                dry_run=(
                    _to_bool(item.get("dry_run"), False)
                    if item.get("dry_run") is not None
                    else None
                ),
                account_capital_inr=max(0.0, cap),
                index_order_lots=index_order_lots,
                stock_order_lots=stock_order_lots,
                source_ip=source_ip,
                static_ip=static_ip,
            )
        )
    validate_account_egress(out)
    return out


def validate_account_egress(accounts: list[AccountConfig]) -> None:
    """Require unique per-account IPs when more than one account is enabled."""
    enabled = [a for a in accounts if a.enabled]
    require_ips = len(enabled) > 1
    seen_source: dict[str, str] = {}
    seen_static: dict[str, str] = {}
    for acc in enabled:
        if require_ips and (not acc.source_ip or not acc.static_ip):
            raise ValueError(
                f"Account '{acc.account_id}' needs source_ip (EC2 private IPv4) and "
                "static_ip (Groww-registered Elastic IP) when multiple Groww accounts "
                "are enabled. Each non-family account must use its own public IP."
            )
        if acc.source_ip:
            owner = seen_source.get(acc.source_ip)
            if owner:
                raise ValueError(
                    f"Duplicate source_ip '{acc.source_ip}' on accounts '{owner}' and "
                    f"'{acc.account_id}'."
                )
            seen_source[acc.source_ip] = acc.account_id
        if acc.static_ip:
            owner = seen_static.get(acc.static_ip)
            if owner:
                raise ValueError(
                    f"Duplicate static_ip '{acc.static_ip}' on accounts '{owner}' and "
                    f"'{acc.account_id}'."
                )
            seen_static[acc.static_ip] = acc.account_id
