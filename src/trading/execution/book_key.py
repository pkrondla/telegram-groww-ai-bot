"""Active-book identity: one slice per signal channel and broker symbol."""
from __future__ import annotations

import re

_BOOK_KEY = re.compile(r"^(-?\d+)\|(.+)$")


def book_key(channel_id: int, symbol: str) -> str:
    return f"{int(channel_id)}|{broker_symbol(symbol)}"


def is_book_key(value) -> bool:
    return bool(_BOOK_KEY.match(str(value or "").strip()))


def broker_symbol(value) -> str:
    text = str(value or "").strip()
    match = _BOOK_KEY.match(text)
    if match:
        return match.group(2)
    return text


def channel_id_of(value, default: int = 0) -> int:
    match = _BOOK_KEY.match(str(value or "").strip())
    if not match:
        return int(default)
    return int(match.group(1))
