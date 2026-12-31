from __future__ import annotations
from dataclasses import dataclass, field
from typing import Optional

def _to_positive_float_list(values) -> list[float]:
    out: list[float] = []
    if not isinstance(values, list):
        return out
    for item in values:
        try:
            v = float(item)
        except Exception:
            continue
        if v > 0:
            out.append(v)
    return out


def _to_positive_int(value) -> int:
    try:
        n = int(float(value))
    except Exception:
        return 0
    return n if n > 0 else 0


@dataclass
class TradeLeg:
    """Single leg of an option trade (entry or spread leg)."""
    action: str                        # BUY | SELL | EXIT_ALL | TRAIL_SL | RESTORE_SL | CANCEL_PENDING
    official_symbol: str               # Underlying root e.g. SENSEX, WAAREEENER
    trading_symbol: str                # Full broker symbol e.g. SENSEX2640976500CE
    strike: str
    option_type: str                   # CE | PE
    expiry_day: str
    expiry_month: str
    expiry_year: str
    entry_range: list[float] = field(default_factory=lambda: [0.0, 0.0])
    stop_loss: float = 0.0
    target: float = 0.0
    size_override_mode: str = ""
    size_override_reason: str = ""
    signal_lots: int = 0
    spread_leg: bool = False

    @property
    def buy_range_min(self) -> float:
        return self.entry_range[0] if self.entry_range else 0.0

    @property
    def buy_range_max(self) -> float:
        return self.entry_range[1] if len(self.entry_range) > 1 else 0.0


@dataclass
class TradeSignal:
    """
    Canonical event object produced by the AI parser and consumed by the state engine.
    Represents a single parsed intent from a Telegram message.
    """
    action: str                                    # BUY | SELL | EXIT_ALL | TRAIL_SL | RESTORE_SL | CANCEL_PENDING
    is_spread: bool = False
    legs: list[TradeLeg] = field(default_factory=list)

    # Single-leg fields (populated when is_spread=False)
    official_symbol: str = ""
    trading_symbol: str = ""
    strike: str = ""
    option_type: str = ""
    expiry_day: str = ""
    expiry_month: str = ""
    expiry_year: str = ""
    entry_range: list[float] = field(default_factory=lambda: [0.0, 0.0])
    stop_loss: float = 0.0
    target: float = 0.0
    targets: list[float] = field(default_factory=list)
    size_override_mode: str = ""
    size_override_reason: str = ""
    signal_lots: int = 0
    target_leg_index: int = 0
    clear_stop_loss: bool = False
    signal_channel_id: int = 0
    entry_style: str = ""
    trail_policy: bool = False
    reentry: bool = False
    hold_for_active: bool = False
    split_signal_id: str = ""

    # Parser metadata
    raw_child_text: str = ""
    raw_parent_text: str = ""
    is_reply: bool = False
    intent_reason: str = ""            # Why this intent was chosen (for logs)

    @property
    def buy_range_min(self) -> float:
        return self.entry_range[0] if self.entry_range else 0.0

    @property
    def buy_range_max(self) -> float:
        return self.entry_range[1] if len(self.entry_range) > 1 else 0.0

    @classmethod
    def from_dict(cls, data: dict, *, raw_child: str = "", raw_parent: str = "", is_reply: bool = False) -> "TradeSignal":
        """Build a TradeSignal from the legacy dict format returned by assistant."""
        if data.get("spread") and data.get("legs"):
            legs = []
            for leg_dict in data["legs"]:
                legs.append(TradeLeg(
                    action=str(leg_dict.get("action", "BUY")).upper(),
                    official_symbol=str(leg_dict.get("official_symbol", leg_dict.get("stock", ""))),
                    trading_symbol=str(leg_dict.get("stock", leg_dict.get("trading_symbol", ""))),
                    strike=str(leg_dict.get("strike", "")),
                    option_type=str(leg_dict.get("option_type", "")).upper(),
                    expiry_day=str(leg_dict.get("expiry_day", "")),
                    expiry_month=str(leg_dict.get("expiry_month", "")),
                    expiry_year=str(leg_dict.get("expiry_year", "")),
                    entry_range=list(leg_dict.get("entry_range", [0.0, 0.0])),
                    stop_loss=float(leg_dict.get("stop_loss", 0) or 0),
                    target=float(leg_dict.get("target", 0) or 0),
                    size_override_mode=str(leg_dict.get("size_override_mode", data.get("size_override_mode", "")) or ""),
                    size_override_reason=str(leg_dict.get("size_override_reason", data.get("size_override_reason", "")) or ""),
                    signal_lots=_to_positive_int(leg_dict.get("signal_lots", data.get("signal_lots", 0))),
                    spread_leg=True,
                ))
            spread_lots = _to_positive_int(data.get("signal_lots", 0))
            if spread_lots <= 0:
                for leg in legs:
                    if int(leg.signal_lots or 0) > 0:
                        spread_lots = int(leg.signal_lots)
                        break
            return cls(
                action="SPREAD",
                is_spread=True,
                legs=legs,
                signal_lots=spread_lots,
                raw_child_text=raw_child,
                raw_parent_text=raw_parent,
                is_reply=is_reply,
            )

        return cls(
            action=str(data.get("action", "BUY")).upper(),
            is_spread=False,
            official_symbol=str(data.get("official_symbol", data.get("stock", ""))),
            trading_symbol=str(data.get("stock", data.get("trading_symbol", ""))),
            strike=str(data.get("strike", "")),
            option_type=str(data.get("option_type", "")).upper(),
            expiry_day=str(data.get("expiry_day", "")),
            expiry_month=str(data.get("expiry_month", "")),
            expiry_year=str(data.get("expiry_year", "")),
            entry_range=list(data.get("entry_range", [0.0, 0.0])),
            stop_loss=float(data.get("stop_loss", 0) or 0),
            target=float(data.get("target", 0) or 0),
            targets=_to_positive_float_list(data.get("targets") or []),
            size_override_mode=str(data.get("size_override_mode", "") or ""),
            size_override_reason=str(data.get("size_override_reason", "") or ""),
            signal_lots=_to_positive_int(data.get("signal_lots", 0)),
            target_leg_index=int(float(data.get("target_leg_index", 0) or 0)),
            clear_stop_loss=bool(data.get("clear_stop_loss") or data.get("clear_sl")),
            signal_channel_id=int(float(data.get("signal_channel_id", 0) or 0)),
            entry_style=str(data.get("entry_style", "") or "").upper(),
            trail_policy=bool(data.get("trail_policy")),
            reentry=bool(data.get("reentry")),
            hold_for_active=bool(data.get("hold_for_active")),
            raw_child_text=raw_child,
            raw_parent_text=raw_parent,
            is_reply=is_reply,
        )

    def to_legacy_dict(self) -> dict:
        """Convert back to the dict format expected by Trader for backward compatibility."""
        if self.is_spread:
            spread_lots = int(self.signal_lots or 0)
            return {
                "spread": True,
                "signal_channel_id": int(self.signal_channel_id or 0),
                "signal_lots": spread_lots,
                "legs": [
                    {
                        "action": leg.action,
                        "official_symbol": leg.official_symbol,
                        "stock": leg.trading_symbol,
                        "trading_symbol": leg.trading_symbol,
                        "strike": leg.strike,
                        "option_type": leg.option_type,
                        "expiry_day": leg.expiry_day,
                        "expiry_month": leg.expiry_month,
                        "expiry_year": leg.expiry_year,
                        "entry_range": leg.entry_range,
                        "stop_loss": leg.stop_loss,
                        "target": leg.target,
                        "spread_leg": leg.spread_leg,
                        "buy_range_min": leg.buy_range_min,
                        "buy_range_max": leg.buy_range_max,
                        "is_trade": True,
                        "size_override_mode": self.size_override_mode,
                        "size_override_reason": self.size_override_reason,
                        "signal_lots": int(leg.signal_lots or spread_lots or 0),
                    }
                    for leg in self.legs
                ],
            }
        return {
            "action": self.action,
            "official_symbol": self.official_symbol,
            "stock": self.trading_symbol,
            "trading_symbol": self.trading_symbol,
            "strike": self.strike,
            "option_type": self.option_type,
            "expiry_day": self.expiry_day,
            "expiry_month": self.expiry_month,
            "expiry_year": self.expiry_year,
            "entry_range": self.entry_range,
            "buy_range_min": self.buy_range_min,
            "buy_range_max": self.buy_range_max,
            "stop_loss": self.stop_loss,
            "target": self.target,
            "targets": list(self.targets or []),
            "is_trade": True,
            "size_override_mode": self.size_override_mode,
            "size_override_reason": self.size_override_reason,
            "signal_lots": int(self.signal_lots or 0),
            "target_leg_index": int(self.target_leg_index or 0),
            "clear_stop_loss": bool(self.clear_stop_loss),
            "signal_channel_id": int(self.signal_channel_id or 0),
            "entry_style": str(self.entry_style or "").upper(),
            "trail_policy": bool(self.trail_policy),
            "reentry": bool(self.reentry),
            "hold_for_active": bool(self.hold_for_active),
            "raw_child_text": str(self.raw_child_text or ""),
            "raw_parent_text": str(self.raw_parent_text or ""),
            **({"split_signal_id": self.split_signal_id} if self.split_signal_id else {}),
        }
