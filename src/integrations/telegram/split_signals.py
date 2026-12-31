"""Pair standalone target/stop-loss posts with nearby buy signals in one channel."""
from __future__ import annotations

import asyncio
import contextvars
import datetime
import functools
import math
import re
import time
import uuid
from dataclasses import dataclass, field

SPLIT_WINDOW_SEC = 60.0

_NUM = r"\d+(?:\.\d+)?"
_PRICE = rf"(?:₹|RS\.?|INR)?\s*({_NUM})\+?"
_SEP = r"\s*(?:[:=\-–—@]\s*)?"

_SL = re.compile(rf"(?:STOP\s*LOSS|STOPLOSS|S\.L\.?|SL)(?![A-Z]){_SEP}{_PRICE}")
_INDEXED = re.compile(
    rf"(?:T(?:GT|ARGET)?\s*[1-5])\s*[:=\-–—@]?\s*{_PRICE}"
)
_TARGET = re.compile(rf"(?:TARGETS|TARGET|TGTS|TGT|TP)(?![A-Z]){_SEP}{_PRICE}")
_MORE = re.compile(rf"\s*(?:/|,|\||&|\bAND\b|\s)\s*(?:/|,)?\s*{_PRICE}")
_GAP = re.compile(r"(?:\s|[,;|&]|\bAND\b)+")

current_message: contextvars.ContextVar = contextvars.ContextVar(
    "split_listener_message", default=None
)


@dataclass
class Levels:
    stop_loss: float = 0.0
    targets: list[float] = field(default_factory=list)

    @property
    def combined(self) -> bool:
        return self.stop_loss > 0 and bool(self.targets)


def parse_protection_levels(text: str) -> Levels | None:
    """Parse a message consisting solely of numeric stop-loss and/or target levels."""
    raw = str(text or "").upper()
    if not raw.strip() or len(raw) > 300 or "%" in raw:
        return None
    # Remove decorative characters while retaining numeric and label syntax.
    cleaned = []
    for ch in raw:
        if ch.isalnum() or ch.isspace() or ch in "₹:=-–—@/+,.|&":
            cleaned.append(ch)
        elif ch in "*_`":
            continue
        else:
            cleaned.append(" ")
    s = "".join(cleaned).strip()
    pos = 0
    sl = 0.0
    targets: list[float] = []
    indexed: dict[int, float] = {}

    while pos < len(s):
        gap = _GAP.match(s, pos)
        if gap:
            pos = gap.end()
            if pos >= len(s):
                break

        m = _SL.match(s, pos)
        if m:
            value = float(m.group(1))
            if sl > 0 or value <= 0:
                return None
            sl = value
            pos = m.end()
        else:
            # T1 190, TGT1: 190, TARGET 1 - 190. A plain "TARGET 190"
            # remains a single target because 190 is not a one-digit index.
            idx = re.match(
                rf"(?:T|TGT|TARGET)\s*([1-5])(?!\d|\.\d)\s*(?:[:=\-–—@]\s*|\s+){_PRICE}",
                s[pos:],
            )
            if idx and not re.match(r"(?:TARGETS|TGTS)", s[pos:]):
                index = int(idx.group(1))
                value = float(idx.group(2))
                if index in indexed or value <= 0:
                    return None
                indexed[index] = value
                pos += idx.end()
            else:
                m = _TARGET.match(s, pos)
                if not m:
                    return None
                value = float(m.group(1))
                if value <= 0:
                    return None
                targets.append(value)
                pos = m.end()
                while pos < len(s):
                    more = _MORE.match(s, pos)
                    if not more:
                        break
                    value = float(more.group(1))
                    if value <= 0:
                        return None
                    targets.append(value)
                    pos = more.end()

        # Labels must be separated from the preceding number.
        if pos < len(s) and s[pos].isalnum():
            return None

    if indexed:
        if targets:
            return None
        targets = [indexed[i] for i in sorted(indexed)]
    targets = list(dict.fromkeys(targets))
    if not sl and not targets:
        return None
    if any(not math.isfinite(v) for v in [sl, *targets]):
        return None
    return Levels(stop_loss=sl, targets=targets[:4])


def looks_like_buy_candidate(text: str) -> bool:
    u = str(text or "").upper()
    if re.search(r"\b(?:EXIT|CANCEL|AVOID|SQUARE\s*OFF)\b", u):
        return False
    return bool(
        re.search(r"\bBUY\b", u)
        or re.search(r"(?:\d|\b)\s*(?:CE|PE)\b", u)
    )


_TRIGGER_HINT = re.compile(
    r"(?:(?:PLEASE|PLS|PLZ|NOW)\s+)?(?:"
    r"(?:WAIT|WAITING)\s+(?:FOR\s+)?(?:THE\s+)?(?:TRIGGER|BREAK\s*OUT|ENTRY\s+TRIGGER)"
    r"|(?:TAKE\s+)?(?:ENTRY|BUY|ENTER)\s+(?:ONLY\s+)?AFTER\s+(?:THE\s+)?"
    r"(?:TRIGGER|BREAK\s*OUT|BREAKING|BREAK)(?:\s+(?:OF\s+)?\d{4,6})?(?:\s+LEVEL)?"
    r")(?:\s+(?:PLEASE|PLS|PLZ|ONLY))?"
)


def is_trigger_hint(text: str) -> bool:
    """A short standalone instruction to wait for the entry trigger."""
    raw = str(text or "").upper()
    if len(raw) > 60 or "?" in raw:
        return False
    words = " ".join(re.sub(r"[^A-Z0-9]+", " ", raw).split())
    return bool(words and _TRIGGER_HINT.fullmatch(words))


def is_barrier(text: str) -> bool:
    return bool(
        re.search(
            r"\b(?:EXIT|CANCEL|AVOID|SQUARE\s*OFF|TRAIL|TSL)\b",
            str(text or "").upper(),
        )
    )


@dataclass(eq=False)
class Entry:
    order: int
    seq: int
    received: float
    sent: float | None
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    parsed: asyncio.Event = field(default_factory=asyncio.Event)
    signal: object = None
    eligible: bool = True
    valid: bool | None = None
    barrier: bool = False
    dispatched: bool = False
    finished: bool = False
    stop_loss: float = 0.0
    targets: list[float] = field(default_factory=list)
    late: bool = False
    trigger: bool = False
    trigger_applied: bool = False
    late_trigger: bool = False
    text: str = ""
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)


@dataclass(eq=False)
class Fragment:
    order: int
    seq: int
    received: float
    sent: float | None
    levels: Levels
    owner: Entry | None = None
    discarded: bool = False


def _norm(text) -> str:
    return " ".join(str(text or "").upper().split())


@dataclass(eq=False)
class TriggerHint:
    order: int
    seq: int
    received: float
    sent: float | None
    owner: Entry | None = None


@dataclass(eq=False)
class Turn:
    """One channel message in that channel's execution order."""
    order: int
    seq: int
    text: str
    reply: bool
    ancestors: list[str] = field(default_factory=list)
    signal: object = None
    sent: float | None = None
    parsed: asyncio.Event = field(default_factory=asyncio.Event)
    done: asyncio.Event = field(default_factory=asyncio.Event)

    def release(self) -> None:
        self.parsed.set()
        self.done.set()


def _f(value) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def signal_targets(signal) -> list[float]:
    values = [_f(t) for t in (getattr(signal, "targets", None) or []) if _f(t) > 0]
    if not values and _f(getattr(signal, "target", 0)) > 0:
        values = [_f(signal.target)]
    return values


def compatible(entry: Entry, levels: Levels) -> bool:
    if entry.valid is not True or not entry.eligible or entry.signal is None:
        return False
    sig = entry.signal
    existing_sl = _f(sig.stop_loss) or entry.stop_loss
    existing_targets = signal_targets(sig) or entry.targets
    adds_sl = levels.stop_loss > 0 and existing_sl <= 0
    adds_targets = bool(levels.targets) and not existing_targets
    if not (adds_sl or adds_targets):
        return False
    sl = existing_sl or levels.stop_loss
    targets = existing_targets or levels.targets
    low = _f(sig.buy_range_min)
    high = _f(sig.buy_range_max)
    if sl > 0 and low > 0 and sl >= low:
        return False
    if targets and high > 0 and any(t <= high for t in targets):
        return False
    if sl > 0 and targets and any(t <= sl for t in targets):
        return False
    return True


def event_timestamp(event) -> float | None:
    date = getattr(event, "date", None)
    if not isinstance(date, datetime.datetime):
        message = getattr(event, "message", None)
        date = getattr(message, "date", None)
    if not isinstance(date, datetime.datetime):
        return None
    if date.tzinfo is None:
        date = date.replace(tzinfo=datetime.timezone.utc)
    return date.timestamp()


class SplitSignalCoordinator:
    def __init__(self):
        self.channels: dict[int, list] = {}
        self.seq = 0
        self.turns: dict[int, list[Turn]] = {}

    def add_turn(self, event) -> Turn:
        self.seq += 1
        turn = Turn(
            order=int(getattr(event, "id", 0) or 0),
            seq=self.seq,
            text=_norm(getattr(event, "raw_text", "") or ""),
            reply=bool(getattr(event, "is_reply", False)),
        )
        turn.sent = event_timestamp(event)
        turns = [t for t in self.turns.get(int(event.chat_id), []) if not t.done.is_set()]
        turns.append(turn)
        self.turns[int(event.chat_id)] = turns
        return turn

    def _in_flight(self, channel: int, turn: Turn, *, earlier: bool) -> list[Turn]:
        out = []
        for other in self.turns.get(int(channel), []):
            if other is turn or other.done.is_set():
                continue
            a, b = self.position(other, turn)
            if (a < b) == earlier:
                out.append(other)
        return out

    async def wait_turn(self, channel: int, turn: Turn, timeout: float = 90.0) -> bool:
        """Let earlier messages from the same channel execute first."""
        pending = [t.done.wait() for t in self._in_flight(channel, turn, earlier=True)]
        if not pending:
            return True
        try:
            await asyncio.wait_for(asyncio.gather(*pending), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False

    async def superseding_reply(self, channel: int, turn: Turn, timeout: float = 15.0):
        """Find an already received reply that closes or replaces this unexecuted entry."""
        later = [t for t in self._in_flight(channel, turn, earlier=False) if t.reply]
        pending = [t.parsed.wait() for t in later if not t.parsed.is_set()]
        if pending:
            try:
                await asyncio.wait_for(asyncio.gather(*pending), timeout=timeout)
            except asyncio.TimeoutError:
                pass
        for other in later:
            sig = other.signal
            if sig is None or not any(f" {turn.text} " in f" {_norm(a)} " for a in other.ancestors):
                continue
            action = str(getattr(sig, "action", "") or "").upper()
            if action in ("EXIT_ALL", "CANCEL_PENDING", "RECONCILE") or (
                action == "BUY" and getattr(sig, "reentry", False)
            ):
                return sig
        return None

    def _add(self, channel: int, item):
        now = time.monotonic()
        items = self.channels.setdefault(int(channel), [])
        # Keep in-flight entries until their handlers finish.
        items[:] = [
            x
            for x in items
            if now - x.received <= SPLIT_WINDOW_SEC * 3
            or (isinstance(x, Entry) and not x.finished)
        ]
        items.append(item)
        return item

    def _base(self, event) -> dict:
        self.seq += 1
        return dict(
            order=int(getattr(event, "id", 0) or 0),
            seq=self.seq,
            received=time.monotonic(),
            sent=event_timestamp(event),
        )

    def add_entry(self, event, *, eligible: bool = True, barrier: bool = False) -> Entry:
        entry = Entry(
            **self._base(event), eligible=eligible, barrier=barrier,
            text=_norm(getattr(event, "raw_text", "") or ""),
        )
        if barrier:
            entry.valid = False
            entry.parsed.set()
            entry.finished = True
        return self._add(int(event.chat_id), entry)

    def add_fragment(self, event, levels: Levels) -> Fragment:
        return self._add(int(event.chat_id), Fragment(**self._base(event), levels=levels))

    def add_trigger_hint(self, event) -> TriggerHint:
        return self._add(int(event.chat_id), TriggerHint(**self._base(event)))

    def claim_trigger(self, channel: int, hint: TriggerHint) -> Entry | None:
        """Give the hint to the nearest valid buy signal."""
        if hint.owner is not None:
            return hint.owner
        for entry in self.neighbors(channel, hint):
            if entry.barrier or not entry.eligible or entry.valid is not True or entry.signal is None:
                continue
            hint.owner = entry
            entry.trigger = True
            return entry
        return None

    def claim_waiting_triggers(self, channel: int, entry: Entry) -> None:
        for item in list(self.channels.get(int(channel), [])):
            if isinstance(item, TriggerHint) and item.owner is None:
                nearest = [e for e in self.neighbors(channel, item) if e.eligible]
                if nearest and nearest[0] is entry:
                    self.claim_trigger(channel, item)

    def entry_by_text(self, channel: int, ancestors: list[str]) -> Entry | None:
        wanted = " | ".join(f" {_norm(a)} " for a in ancestors)
        for item in reversed(self.channels.get(int(channel), [])):
            if (
                isinstance(item, Entry) and item.eligible and item.valid is not False
                and item.text and f" {item.text} " in wanted
            ):
                return item
        return None

    @staticmethod
    def position(a, b) -> tuple:
        if getattr(a, "sent", None) is not None and getattr(b, "sent", None) is not None:
            if a.sent != b.sent:
                return a.sent, b.sent
        if a.order and b.order:
            return a.order, b.order
        return a.seq, b.seq

    def nearby(self, a, b) -> bool:
        if a.sent is not None and b.sent is not None:
            return abs(a.sent - b.sent) <= SPLIT_WINDOW_SEC
        return abs(a.received - b.received) <= SPLIT_WINDOW_SEC

    def neighbors(self, channel: int, fragment: Fragment) -> list[Entry]:
        """Nearest entry or barrier on each side of the protection message."""
        before = None
        after = None
        for item in self.channels.get(int(channel), []):
            if not isinstance(item, Entry):
                continue
            if item.valid is False and not item.barrier:
                continue
            if not self.nearby(item, fragment):
                continue
            p_item, p_frag = self.position(item, fragment)
            distance = abs(p_item - p_frag)
            if p_item < p_frag:
                if before is None or distance < before[0]:
                    before = (distance, item)
            else:
                if after is None or distance < after[0]:
                    after = (distance, item)
        out = [x for x in (before, after) if x is not None]
        # Stable: on equal distance prefer the preceding buy.
        out.sort(key=lambda x: x[0])
        return [item for _, item in out]

    def choose(self, channel: int, fragment: Fragment) -> Entry | None:
        for entry in self.neighbors(channel, fragment):
            if entry.barrier:
                continue
            if compatible(entry, fragment.levels):
                return entry
        return None

    def attach(self, entry: Entry, fragment: Fragment) -> bool:
        if fragment.owner is not None or fragment.discarded:
            return False
        if not compatible(entry, fragment.levels):
            return False
        sig = entry.signal
        if fragment.levels.stop_loss > 0 and _f(sig.stop_loss) <= 0 and entry.stop_loss <= 0:
            entry.stop_loss = fragment.levels.stop_loss
        if fragment.levels.targets and not signal_targets(sig) and not entry.targets:
            entry.targets = list(fragment.levels.targets)
        fragment.owner = entry
        return True

    def attach_waiting(self, channel: int, entry: Entry) -> None:
        fragments = [
            x
            for x in self.channels.get(int(channel), [])
            if isinstance(x, Fragment) and x.owner is None and not x.discarded
        ]
        fragments.sort(key=lambda x: abs(self.position(x, entry)[0] - self.position(x, entry)[1]))
        for fragment in fragments:
            if self.choose(channel, fragment) is entry:
                self.attach(entry, fragment)


def merge_into_signal(entry: Entry) -> bool:
    sig = entry.signal
    changed = False
    if entry.stop_loss > 0 and _f(sig.stop_loss) <= 0:
        sig.stop_loss = entry.stop_loss
        changed = True
    if entry.targets and not signal_targets(sig):
        sig.targets = list(entry.targets)
        sig.target = float(entry.targets[0])
        changed = True
    return changed


def track_listener_message(fn):
    """Release waiting protection messages if a listener handler exits early."""

    @functools.wraps(fn)
    async def wrapper(self, event):
        holder: list = []
        token = current_message.set(holder)
        try:
            return await fn(self, event)
        finally:
            for entry in holder:
                if isinstance(entry, Turn):
                    entry.release()
                    continue
                if entry.valid is None:
                    entry.valid = False
                entry.parsed.set()
                entry.finished = True
            current_message.reset(token)

    return wrapper
