from __future__ import annotations
import asyncio
from collections import deque
from contextlib import contextmanager
import time
import requests
from src.core.config import Config
from src.core.logger import logger, redact_secrets


def _telegram_post_with_retry(url: str, payload: dict, timeout: float):
    retries = max(1, int(getattr(Config, "TELEGRAM_HTTP_RETRIES", 3) or 3))
    last_exc = None
    for attempt in range(1, retries + 1):
        try:
            return requests.post(url, data=payload, timeout=timeout)
        except (requests.Timeout, requests.ConnectionError) as exc:
            last_exc = exc
            if attempt >= retries:
                break
            time.sleep(min(8.0, 1.5 * attempt))
    raise last_exc


def _same_chat_id(left, right) -> bool:
    try:
        if left is None or right is None:
            return False
        return int(left) == int(right)
    except (TypeError, ValueError):
        return False


class Notifier:
    """
    Centralized notification service.

    Sends alerts to the alerts channel via:
    - Telegram Bot API (the admin bot must be an administrator of that channel)
    - Telegram user session fallback (when no bot token, or the Bot API call fails)

    Admin-command replies go to the command chat and the alerts chat.
    Regular alerts go only to the alerts chat. A signal channel receives
    alerts only when that same id is also the alerts chat.

    All modules call Notifier instead of making raw HTTP/Telegram calls directly.
    """

    _CHANNEL_ECHO_MAX = 3500
    _TELEGRAM_TEXT_MAX = 4000
    _OUTGOING_LIMIT = 50

    def __init__(self, telegram_client=None):
        self._client = telegram_client  # Telethon client; injected after connection
        self._outgoing: deque[str] = deque()
        self._outgoing_set: set[str] = set()
        self._mirror_to_command_chat = False

    def set_client(self, client):
        self._client = client

    @contextmanager
    def mirror_command_replies(self):
        """While active, every send is treated as an admin-command reply."""
        previous = self._mirror_to_command_chat
        self._mirror_to_command_chat = True
        try:
            yield
        finally:
            self._mirror_to_command_chat = previous

    def remember_outgoing(self, message: str) -> None:
        """Remember text we posted so the signal listener can ignore our own alerts."""
        body = str(message or "").strip()
        if not body or body in self._outgoing_set:
            return
        self._outgoing.append(body)
        self._outgoing_set.add(body)
        while len(self._outgoing) > self._OUTGOING_LIMIT:
            old = self._outgoing.popleft()
            self._outgoing_set.discard(old)

    def is_recent_outgoing(self, text: str) -> bool:
        return str(text or "").strip() in self._outgoing_set

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @staticmethod
    def split_telegram_text(message: str, limit: int | None = None) -> list[str]:
        """Split text so each Telegram send stays under the 4096-character cap."""
        text = str(message or "")
        max_len = int(limit or Notifier._TELEGRAM_TEXT_MAX)
        if not text:
            return []
        if len(text) <= max_len:
            return [text]
        chunks: list[str] = []
        current = ""
        for line in text.splitlines(keepends=True):
            if len(line) > max_len:
                if current:
                    chunks.append(current.rstrip("\n"))
                    current = ""
                for start in range(0, len(line), max_len):
                    piece = line[start : start + max_len].rstrip("\n")
                    if piece:
                        chunks.append(piece)
                continue
            if current and len(current) + len(line) > max_len:
                chunks.append(current.rstrip("\n"))
                current = line
            else:
                current += line
        if current:
            chunks.append(current.rstrip("\n"))
        return chunks or [text[:max_len]]

    async def send(self, message: str, *, parse_mode: str | None = None):
        """Send a notification to the alerts channel, or to command-reply chats."""
        chunks = self.split_telegram_text(message)
        if not chunks:
            return
        for chunk in chunks:
            self.remember_outgoing(chunk)
            if self._mirror_to_command_chat:
                for chat_id in self._command_reply_chat_ids():
                    await self._deliver(chat_id, chunk, parse_mode=parse_mode)
            else:
                await self._deliver(Config.alerts_chat_id(), chunk, parse_mode=parse_mode)

    async def send_signal_result(self, action: str, symbol: str, result: str):
        """Formatted trade action result notification."""
        icon = {
            "BUY": "📈",
            "SELL": "📉",
            "EXIT_ALL": "🚨",
            "TRAIL_SL": "📌",
            "RESTORE_SL": "🔁",
            "RESTORE_ALL": "🔁",
            "UPDATE_TGT": "🎯",
            "EXTEND_RANGE": "📶",
            "RECONCILE": "🧾",
            "CANCEL_PENDING": "🚫",
            "SPREAD": "🔀",
        }.get(action.upper(), "🤖")
        symbol_text = str(symbol or "").strip()
        action_text = str(action or "").upper().strip()
        if symbol_text and symbol_text.upper() != "NONE":
            # Send high-churn trade results as plain text to avoid Telegram entity parse failures.
            msg = f"{icon} BOT ACTION: {action_text}\nSYMBOL: {symbol_text}\n\n{result}"
        else:
            msg = f"{icon} BOT ACTION: {action_text}\n\n{result}"
        await self.send(msg, parse_mode=None)

    async def send_status(self, status: str, detail: str = ""):
        """Send a bot status update (pause/resume/kill/startup)."""
        icons = {
            "ACTIVE": "🟢",
            "PAUSED": "⏸️",
            "KILLED": "🔴",
            "STARTED": "🚀",
            "STOPPED": "🛑",
        }
        icon = icons.get(status.upper(), "ℹ️")
        msg = f"{icon} Bot Status: {status}"
        if detail:
            msg += f"\n{detail}"
        await self.send(msg, parse_mode=None)

    async def send_alert(self, title: str, body: str):
        """Generic scheduled alert (e.g. market close warnings)."""
        msg = f"🔔 {title}\n\n{body}"
        await self.send(msg, parse_mode=None)

    async def send_error(self, context: str, error: str):
        """Send an error notification."""
        msg = f"❌ Error in {context}\n\n{error}"
        await self.send(msg, parse_mode=None)

    @staticmethod
    def channel_echo_header(channel_name: str = "", chat_id=None) -> str:
        """Use the Telegram channel title when known, otherwise CHANNEL(id)."""
        name = str(channel_name or "").strip()
        if name:
            return name
        if chat_id is not None and str(chat_id).strip() != "":
            try:
                return f"CHANNEL({int(chat_id)})"
            except (TypeError, ValueError):
                return f"CHANNEL({chat_id})"
        return "CHANNEL"

    async def send_channel_echo(self, text: str, *, channel_name: str = "", chat_id=None):
        """Forward a raw source-channel message verbatim to the admin as a plain alert."""
        body = (text or "").strip()
        if not body:
            return
        if len(body) > self._CHANNEL_ECHO_MAX:
            body = body[: self._CHANNEL_ECHO_MAX] + "\n… [truncated]"
        msg = f"📩 {self.channel_echo_header(channel_name, chat_id)}\n\n{body}"
        await self.send(msg, parse_mode=None)

    # ------------------------------------------------------------------
    # Internal delivery
    # ------------------------------------------------------------------

    def _command_reply_chat_ids(self) -> list[int]:
        """Command chat and alerts chat. The same id is posted once."""
        command_id = Config.command_chat_id()
        alerts_id = Config.alerts_chat_id()
        destinations: list[int] = []
        if command_id is not None:
            destinations.append(int(command_id))
        if alerts_id is None:
            return destinations
        alerts_id = int(alerts_id)
        if any(_same_chat_id(alerts_id, chat_id) for chat_id in destinations):
            return destinations
        destinations.append(alerts_id)
        return destinations

    async def _deliver(self, chat_id, message: str, *, parse_mode: str | None = None):
        if Config.BOT_TOKEN:
            ok = await self._send_via_bot_to(chat_id, message, parse_mode=parse_mode)
            if ok:
                return
            await self._send_via_session_to(chat_id, message)
            return
        await self._send_via_session_to(chat_id, message)

    async def _send_via_bot_to(
        self, chat_id, message: str, *, parse_mode: str | None = "Markdown"
    ) -> bool:
        if chat_id is None:
            logger.warning("Notifier: No chat id configured for Bot API send.")
            return False
        try:
            url = f"https://api.telegram.org/bot{Config.BOT_TOKEN}/sendMessage"
            payload = {"chat_id": chat_id, "text": message}
            if parse_mode:
                payload["parse_mode"] = str(parse_mode)
            resp = await asyncio.to_thread(
                _telegram_post_with_retry,
                url,
                payload,
                10,
            )
            if resp.ok:
                return True
            body = (resp.text or "")[:500]
            logger.warning(
                f"Notifier: Bot API returned {resp.status_code} for chat {chat_id}: {body[:200]}"
            )
            # Some runtime messages contain Markdown-sensitive characters
            # (e.g. underscores in [VOL_SL]). Retry as plain text.
            if "can't parse entities" in body.lower():
                plain_resp = await asyncio.to_thread(
                    _telegram_post_with_retry,
                    url,
                    {"chat_id": chat_id, "text": message},
                    10,
                )
                if plain_resp.ok:
                    return True
                logger.warning(
                    f"Notifier: Plain-text retry failed {plain_resp.status_code}: "
                    f"{(plain_resp.text or '')[:200]}"
                )
            return False
        except Exception as e:
            logger.error(f"Notifier: Bot API send to {chat_id} failed: {redact_secrets(str(e))}")
            return False

    async def _send_via_session_to(self, chat_id, message: str):
        if self._client is None:
            logger.warning("Notifier: No Telegram client available for session send.")
            return
        try:
            if chat_id is not None:
                await self._client.send_message(chat_id, message)
                return
        except Exception as e:
            logger.error(f"Notifier: Session send to chat {chat_id} failed: {e}")
        if chat_id is not None and not _same_chat_id(chat_id, Config.alerts_chat_id()):
            # Do not fall back to Saved Messages for a secondary mirror target.
            return
        try:
            await self._client.send_message("me", message)
        except Exception as e:
            logger.error(f"Notifier: Session send failed: {e}")
