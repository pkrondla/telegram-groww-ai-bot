from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass
from pathlib import Path

from app.bootstrap import repo_root


def dotenv_path() -> Path:
    custom = os.getenv("DOTENV_PATH", "").strip()
    if custom:
        return Path(custom)
    return repo_root() / ".env"


def _quote_env_value(value: str) -> str:
    if not value:
        return '""'
    if re.fullmatch(r"[\w.\-/+%@:,]+", value):
        return value
    escaped = value.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def remove_env_var(key: str, path: Path | None = None) -> bool:
    """Drop KEY= lines from a dotenv file. Returns True when the file exists."""
    env_path = path or dotenv_path()
    if not env_path.exists():
        return False
    key_pattern = re.compile(rf"^{re.escape(key)}=")
    lines = env_path.read_text(encoding="utf-8").splitlines(keepends=True)
    kept = []
    for line in lines:
        stripped = line.lstrip()
        if stripped and not stripped.startswith("#") and key_pattern.match(stripped):
            continue
        kept.append(line)
    env_path.write_text("".join(kept), encoding="utf-8")
    return True


def update_env_var(key: str, value: str, path: Path | None = None) -> bool:
    """Update or append KEY=VALUE in a dotenv file. Returns True if the file was written."""
    env_path = path or dotenv_path()
    key_pattern = re.compile(rf"^{re.escape(key)}=")
    new_line = f"{key}={_quote_env_value(value)}\n"
    lines: list[str] = []

    if env_path.exists():
        lines = env_path.read_text(encoding="utf-8").splitlines(keepends=True)

    found = False
    for index, line in enumerate(lines):
        stripped = line.lstrip()
        if not stripped or stripped.startswith("#"):
            continue
        if key_pattern.match(stripped):
            lines[index] = new_line
            found = True
            break

    if not found:
        if lines and not lines[-1].endswith("\n"):
            lines[-1] += "\n"
        lines.append(new_line)

    env_path.parent.mkdir(parents=True, exist_ok=True)
    env_path.write_text("".join(lines), encoding="utf-8")
    return True


def update_account_capital_in_json(
    raw_json: str,
    capital_inr: float,
    account_id: str | None = None,
) -> tuple[str, list[str]]:
    """Return compact JSON and the account_ids that were updated."""
    data = json.loads(str(raw_json or "").strip())
    if not isinstance(data, list):
        raise ValueError("GROWW_ACCOUNTS_JSON must be a JSON array.")

    cap = max(0.0, float(capital_inr))
    changed: list[str] = []
    target = str(account_id or "").strip().lower()

    for item in data:
        if not isinstance(item, dict):
            continue
        aid = str(item.get("account_id") or "").strip()
        if not aid:
            continue
        if target and aid.lower() != target:
            continue
        item["account_capital_inr"] = cap
        changed.append(aid)

    if target and not changed:
        raise ValueError(f"Unknown account_id '{account_id}'.")

    return json.dumps(data, separators=(",", ":")), changed


def update_account_enabled_in_json(
    raw_json: str,
    account_id: str,
    enabled: bool,
) -> tuple[str, str]:
    """Return compact JSON and the canonical account_id that was updated."""
    data = json.loads(str(raw_json or "").strip())
    if not isinstance(data, list):
        raise ValueError("GROWW_ACCOUNTS_JSON must be a JSON array.")

    target = str(account_id or "").strip().lower()
    if not target:
        raise ValueError("account_id is required.")

    matched_id = ""
    enabled_count = 0
    for item in data:
        if not isinstance(item, dict):
            continue
        aid = str(item.get("account_id") or "").strip()
        if not aid:
            continue
        currently_enabled = item.get("enabled", True)
        if isinstance(currently_enabled, str):
            currently_enabled = currently_enabled.strip().lower() not in ("0", "false", "no", "off")
        else:
            currently_enabled = bool(currently_enabled)
        if currently_enabled:
            enabled_count += 1
        if aid.lower() == target:
            matched_id = aid

    if not matched_id:
        raise ValueError(f"Unknown account_id '{account_id}'.")

    for item in data:
        if not isinstance(item, dict):
            continue
        aid = str(item.get("account_id") or "").strip()
        if aid.lower() != target:
            continue
        currently_enabled = item.get("enabled", True)
        if isinstance(currently_enabled, str):
            currently_enabled = currently_enabled.strip().lower() not in ("0", "false", "no", "off")
        else:
            currently_enabled = bool(currently_enabled)
        if currently_enabled and not enabled and enabled_count <= 1:
            raise ValueError("Cannot disable the last enabled Groww account.")
        item["enabled"] = bool(enabled)
        break

    return json.dumps(data, separators=(",", ":")), matched_id


def persist_env_bool(key: str, value: bool, path: Path | None = None) -> bool:
    """
    Update a boolean env var in os.environ and in .env when that file exists.

    Returns True when the dotenv file was written.
    """
    return persist_env_value(key, "true" if value else "false", path)


def persist_env_value(key: str, value: str, path: Path | None = None) -> bool:
    """
    Update an env var in os.environ and in .env when that file exists.

    Returns True when the dotenv file was written.
    """
    text = str(value)
    os.environ[str(key)] = text
    env_path = path or dotenv_path()
    if env_path.exists():
        update_env_var(str(key), text, env_path)
        return True
    return False


def _env_positive_int(key: str, default: int) -> int:
    try:
        value = int(os.getenv(key, str(default)))
    except (TypeError, ValueError):
        return default
    return value if value >= 1 else default


def parse_fixed_lots(raw, *, cap: int) -> int | None:
    """Whole number of lots in ``1..cap``. Rejects anything else."""
    if isinstance(raw, bool) or raw is None:
        return None
    if isinstance(raw, int):
        value = raw
    elif isinstance(raw, float):
        if not raw.is_integer():
            return None
        value = int(raw)
    else:
        text = str(raw).strip()
        if not re.fullmatch(r"\d+", text):
            return None
        value = int(text)
    if value < 1 or value > int(cap):
        return None
    return value


def fixed_lots_path(db_path: str | None = None) -> Path:
    """Runtime override file beside the SQLite database."""
    raw = str(db_path if db_path is not None else (os.getenv("DB_PATH") or "trading_bot.db"))
    return Path(raw).expanduser().parent / "fixed_lots.json"


def load_fixed_lots_overrides(db_path: str | None = None) -> None:
    """
    Apply admin-command fixed lot counts over process env.

    The file lives next to the database so a restart keeps SIZING LOTS changes.
    Values outside 1..INDEX_MAX_LOTS / STOCK_MAX_LOTS are ignored.
    """
    path = fixed_lots_path(db_path)
    if not path.exists():
        return
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return
    if not isinstance(data, dict):
        return
    index = parse_fixed_lots(
        data.get("index_order_lots"),
        cap=_env_positive_int("INDEX_MAX_LOTS", 999),
    )
    stock = parse_fixed_lots(
        data.get("stock_order_lots"),
        cap=_env_positive_int("STOCK_MAX_LOTS", 999),
    )
    if index is not None:
        os.environ["INDEX_ORDER_LOTS_COUNT"] = str(index)
    if stock is not None:
        os.environ["STOCK_ORDER_LOTS_COUNT"] = str(stock)


def save_fixed_lots(
    *,
    index_lots: int,
    stock_lots: int,
    db_path: str | None = None,
) -> Path:
    path = fixed_lots_path(db_path)
    payload = {
        "index_order_lots": int(index_lots),
        "stock_order_lots": int(stock_lots),
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return path


def parse_env_bool(raw) -> bool | None:
    """Accept common on/off spellings. Anything else is rejected."""
    if isinstance(raw, bool):
        return raw
    text = str(raw or "").strip().lower()
    if text in ("1", "true", "yes", "on"):
        return True
    if text in ("0", "false", "no", "off"):
        return False
    return None


def parse_target_split(raw, expected_parts: int) -> str | None:
    """
    Canonical ``a:b`` or ``a:b:c`` when each part is a whole number and the
    parts sum to 100. Colons or spaces are accepted.
    """
    text = str(raw or "").strip()
    if not text or expected_parts not in (2, 3):
        return None
    if ":" in text:
        parts = [p.strip() for p in text.split(":") if p.strip()]
    else:
        parts = [p for p in text.split() if p]
    if len(parts) != int(expected_parts):
        return None
    vals: list[int] = []
    for part in parts:
        if not re.fullmatch(r"\d+", part):
            return None
        vals.append(int(part))
    if sum(vals) != 100:
        return None
    return ":".join(str(v) for v in vals)


def target_policy_path(db_path: str | None = None) -> Path:
    """Runtime override file beside the SQLite database."""
    raw = str(db_path if db_path is not None else (os.getenv("DB_PATH") or "trading_bot.db"))
    return Path(raw).expanduser().parent / "target_policy.json"


def load_target_policy_overrides(db_path: str | None = None) -> None:
    """
    Apply admin-command trail and split settings over process env.

    The file lives next to the database so a restart keeps TRAIL / SPLIT changes.
    Invalid values are ignored.
    """
    path = target_policy_path(db_path)
    if not path.exists():
        return
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return
    if not isinstance(data, dict):
        return
    trail = parse_env_bool(data.get("single_lot_trail_enabled"))
    split_2 = parse_target_split(data.get("target_split_2"), 2)
    split_3 = parse_target_split(data.get("target_split_3"), 3)
    if trail is not None:
        os.environ["SINGLE_LOT_TRAIL_ENABLED"] = "true" if trail else "false"
    if split_2 is not None:
        os.environ["TARGET_SPLIT_2"] = split_2
    if split_3 is not None:
        os.environ["TARGET_SPLIT_3"] = split_3


def save_target_policy(
    *,
    single_lot_trail_enabled: bool,
    target_split_2: str,
    target_split_3: str,
    db_path: str | None = None,
) -> Path:
    path = target_policy_path(db_path)
    payload = {
        "single_lot_trail_enabled": bool(single_lot_trail_enabled),
        "target_split_2": str(target_split_2),
        "target_split_3": str(target_split_3),
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return path


def telegram_chats_path(db_path: str | None = None) -> Path:
    """Runtime override file beside the SQLite database."""
    raw = str(db_path if db_path is not None else (os.getenv("DB_PATH") or "trading_bot.db"))
    return Path(raw).expanduser().parent / "telegram_chats.json"


def parse_chat_id(raw) -> int | None:
    """Telegram chat ids are non-zero integers. Channel ids are negative."""
    if isinstance(raw, bool) or raw is None:
        return None
    if isinstance(raw, int):
        return raw if raw != 0 else None
    text = str(raw).strip()
    if not text:
        return None
    try:
        value = int(text)
    except ValueError:
        return None
    return value if value != 0 else None


_DISABLED_FLAGS = {"disabled", "off", "false", "0"}


@dataclass(frozen=True)
class SignalChannel:
    chat_id: int
    enabled: bool = True


def parse_signal_channels(raw) -> list[SignalChannel]:
    """Parse ``-1001,-1002:disabled`` or a list of ``{chat_id, enabled}`` objects."""
    if raw is None:
        return []
    if isinstance(raw, (list, tuple)):
        channels: list[SignalChannel] = []
        seen: set[int] = set()
        for item in raw:
            if isinstance(item, SignalChannel):
                parsed = [item]
            elif isinstance(item, dict):
                chat_id = parse_chat_id(item.get("chat_id"))
                if chat_id is None:
                    continue
                enabled = item.get("enabled", True)
                if isinstance(enabled, str):
                    enabled = enabled.strip().lower() not in _DISABLED_FLAGS
                parsed = [SignalChannel(chat_id, bool(enabled))]
            else:
                parsed = parse_signal_channels(item)
            for channel in parsed:
                if channel.chat_id in seen:
                    continue
                seen.add(channel.chat_id)
                channels.append(channel)
        return channels

    text = str(raw).strip()
    if not text:
        return []
    channels = []
    seen = set()
    for part in re.split(r"[\s,;]+", text):
        token = part.strip()
        if not token:
            continue
        enabled = True
        id_text = token
        if ":" in token:
            id_text, flag = token.split(":", 1)
            enabled = flag.strip().lower() not in _DISABLED_FLAGS
        chat_id = parse_chat_id(id_text)
        if chat_id is None or chat_id in seen:
            continue
        seen.add(chat_id)
        channels.append(SignalChannel(chat_id, enabled))
    return channels


def format_signal_channels(channels) -> str:
    parts: list[str] = []
    for channel in channels or []:
        chat_id = parse_chat_id(getattr(channel, "chat_id", None))
        if chat_id is None:
            continue
        if getattr(channel, "enabled", True):
            parts.append(str(chat_id))
        else:
            parts.append(f"{chat_id}:disabled")
    return ",".join(parts)


_CHAT_FILE_KEYS = {
    "alerts_chat_id": ("TELEGRAM_ALERTS_CHAT_ID",),
    "command_chat_id": ("TELEGRAM_COMMAND_CHAT_ID",),
}


def load_telegram_chat_overrides(db_path: str | None = None) -> None:
    """
    Apply admin-command chat ids over process env.

    The file lives next to the database so a restart keeps CHANNEL SIGNAL /
    ALERTS / COMMANDS changes, including on the Azure Files mount.
    """
    path = telegram_chats_path(db_path)
    if not path.exists():
        return
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return
    if not isinstance(data, dict):
        return
    channels = parse_signal_channels(data.get("signal_channels"))
    if channels:
        os.environ["TELEGRAM_SIGNAL_CHAT_IDS"] = format_signal_channels(channels)
    for json_key, env_keys in _CHAT_FILE_KEYS.items():
        chat_id = parse_chat_id(data.get(json_key))
        if chat_id is None:
            continue
        for env_key in env_keys:
            os.environ[env_key] = str(chat_id)


def save_telegram_chats(
    *,
    signal_channels,
    alerts_chat_id: int | None,
    command_chat_id: int | None,
    db_path: str | None = None,
) -> Path:
    path = telegram_chats_path(db_path)
    payload = {
        "signal_channels": [
            {"chat_id": int(channel.chat_id), "enabled": bool(channel.enabled)}
            for channel in parse_signal_channels(signal_channels)
        ],
        "alerts_chat_id": alerts_chat_id,
        "command_chat_id": command_chat_id,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return path


def persist_account_capital(
    raw_json: str,
    capital_inr: float,
    account_id: str | None = None,
) -> tuple[str, list[str], bool]:
    """
    Update account_capital_inr in JSON, os.environ, and .env when available.

    Returns (new_json, changed_account_ids, env_file_written).
    """
    new_json, changed = update_account_capital_in_json(raw_json, capital_inr, account_id)
    os.environ["GROWW_ACCOUNTS_JSON"] = new_json

    env_file_written = False
    env_path = dotenv_path()
    if env_path.exists():
        update_env_var("GROWW_ACCOUNTS_JSON", new_json, env_path)
        env_file_written = True

    return new_json, changed, env_file_written


def update_account_fixed_lots_in_json(
    raw_json: str,
    account_id: str,
    *,
    index_lots: int | None = None,
    stock_lots: int | None = None,
    clear_index: bool = False,
    clear_stock: bool = False,
) -> tuple[str, str]:
    """
    Set or clear per-account fixed lot overrides in GROWW_ACCOUNTS_JSON.

    Returns compact JSON and the canonical account_id that was updated.
    """
    data = json.loads(str(raw_json or "").strip())
    if not isinstance(data, list):
        raise ValueError("GROWW_ACCOUNTS_JSON must be a JSON array.")

    target = str(account_id or "").strip().lower()
    if not target:
        raise ValueError("account_id is required.")
    if (
        index_lots is None
        and stock_lots is None
        and not clear_index
        and not clear_stock
    ):
        raise ValueError("No fixed lot count to update.")

    matched_id = ""
    for item in data:
        if not isinstance(item, dict):
            continue
        aid = str(item.get("account_id") or "").strip()
        if aid.lower() != target:
            continue
        matched_id = aid
        if clear_index:
            item.pop("index_order_lots", None)
        elif index_lots is not None:
            item["index_order_lots"] = int(index_lots)
        if clear_stock:
            item.pop("stock_order_lots", None)
        elif stock_lots is not None:
            item["stock_order_lots"] = int(stock_lots)
        break

    if not matched_id:
        raise ValueError(f"Unknown account_id '{account_id}'.")

    return json.dumps(data, separators=(",", ":")), matched_id


def persist_account_fixed_lots(
    raw_json: str,
    account_id: str,
    *,
    index_lots: int | None = None,
    stock_lots: int | None = None,
    clear_index: bool = False,
    clear_stock: bool = False,
) -> tuple[str, str, bool]:
    """
    Update per-account fixed lots in JSON, os.environ, and .env when available.

    Returns (new_json, canonical_account_id, env_file_written).
    """
    new_json, matched_id = update_account_fixed_lots_in_json(
        raw_json,
        account_id,
        index_lots=index_lots,
        stock_lots=stock_lots,
        clear_index=clear_index,
        clear_stock=clear_stock,
    )
    os.environ["GROWW_ACCOUNTS_JSON"] = new_json

    env_file_written = False
    env_path = dotenv_path()
    if env_path.exists():
        update_env_var("GROWW_ACCOUNTS_JSON", new_json, env_path)
        env_file_written = True

    return new_json, matched_id, env_file_written


def persist_account_enabled(
    raw_json: str,
    account_id: str,
    enabled: bool,
) -> tuple[str, str, bool]:
    """
    Update enabled in GROWW_ACCOUNTS_JSON, os.environ, and .env when available.

    Returns (new_json, canonical_account_id, env_file_written).
    """
    new_json, matched_id = update_account_enabled_in_json(raw_json, account_id, enabled)
    os.environ["GROWW_ACCOUNTS_JSON"] = new_json

    env_file_written = False
    env_path = dotenv_path()
    if env_path.exists():
        update_env_var("GROWW_ACCOUNTS_JSON", new_json, env_path)
        env_file_written = True

    return new_json, matched_id, env_file_written
