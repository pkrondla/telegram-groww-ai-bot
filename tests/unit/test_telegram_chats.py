"""Signal, alerts, and command chat ids."""
from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

os.environ.setdefault("TELEGRAM_API_ID", "1")
os.environ.setdefault("TELEGRAM_API_HASH", "x")
os.environ.setdefault("TELEGRAM_SIGNAL_CHAT_IDS", "-1001")
os.environ.setdefault("TELEGRAM_ADMIN_ID", "42")
os.environ.setdefault("OPENAI_API_KEY", "x")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from src.core.config import Config  # noqa: E402
from src.core.env_file import load_telegram_chat_overrides, parse_chat_id  # noqa: E402
from src.integrations.telegram.listener import (  # noqa: E402
    BotListener,
    _CatchupEvent,
    authorized_bot_command_text,
    is_bot_generated_text,
    is_own_bot_sender,
    same_chat_id,
    should_forward_signal_message,
)
from src.integrations.telegram.notifier import Notifier  # noqa: E402


SIGNAL = -100111
ALERTS = -100222
COMMANDS = 42
ADMIN = 42


class TestChatIdParsing(unittest.TestCase):
    def test_parse_allows_negative_channel_ids(self):
        self.assertEqual(parse_chat_id("-100123"), -100123)
        self.assertEqual(parse_chat_id(42), 42)
        self.assertIsNone(parse_chat_id(""))
        self.assertIsNone(parse_chat_id("0"))
        self.assertIsNone(parse_chat_id("abc"))
        self.assertIsNone(parse_chat_id(None))

    def test_same_chat_id(self):
        self.assertTrue(same_chat_id(-100, "-100"))
        self.assertFalse(same_chat_id(-100, -200))
        self.assertFalse(same_chat_id(None, -100))


class TestChatRouting(unittest.TestCase):
    def setUp(self):
        self._env = {
            key: os.environ.get(key)
            for key in (
                "TELEGRAM_SIGNAL_CHAT_IDS",
                "TELEGRAM_ALERTS_CHAT_ID",
                "TELEGRAM_COMMAND_CHAT_ID",
                "TELEGRAM_ADMIN_ID",
                "DB_PATH",
                "DOTENV_PATH",
            )
        }
        self._admin = Config.ADMIN_ID

    def tearDown(self):
        for key, value in self._env.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        Config.ADMIN_ID = self._admin

    def _use(self, **ids):
        os.environ["TELEGRAM_SIGNAL_CHAT_IDS"] = str(ids.get("signals", SIGNAL))
        os.environ.pop("TELEGRAM_ALERTS_CHAT_ID", None)
        os.environ.pop("TELEGRAM_COMMAND_CHAT_ID", None)
        if "alerts" in ids:
            os.environ["TELEGRAM_ALERTS_CHAT_ID"] = str(ids["alerts"])
        if "commands" in ids:
            os.environ["TELEGRAM_COMMAND_CHAT_ID"] = str(ids["commands"])
        Config.ADMIN_ID = ADMIN

    def test_defaults_keep_alerts_and_commands_on_the_admin(self):
        self._use()
        self.assertEqual(Config.enabled_signal_chat_ids(), [SIGNAL])
        self.assertEqual(Config.alerts_chat_id(), ADMIN)
        self.assertEqual(Config.command_chat_id(), ADMIN)

    def test_explicit_ids_and_shared_signal_alerts_channel(self):
        self._use(alerts=SIGNAL, commands=COMMANDS)
        self.assertEqual(Config.enabled_signal_chat_ids(), [SIGNAL])
        self.assertEqual(Config.alerts_chat_id(), SIGNAL)
        self.assertFalse(
            should_forward_signal_message(Config.enabled_signal_chat_ids()[0], Config.alerts_chat_id())
        )

    def test_different_alerts_channel_is_forwarded(self):
        self._use(alerts=ALERTS)
        self.assertTrue(should_forward_signal_message(SIGNAL, ALERTS))
        self.assertFalse(should_forward_signal_message(SIGNAL, SIGNAL))

    def test_disabled_channel_stays_in_the_list(self):
        self._use(signals=f"{SIGNAL},{ALERTS}:disabled")
        self.assertEqual(Config.enabled_signal_chat_ids(), [SIGNAL])
        self.assertEqual([channel.chat_id for channel in Config.signal_channels()], [SIGNAL, ALERTS])
        self.assertFalse(Config.is_enabled_signal_chat(ALERTS))

    def test_admin_command_updates_and_persists(self):
        self._use()
        with tempfile.TemporaryDirectory() as tmp:
            env_path = Path(tmp) / ".env"
            env_path.write_text("TELEGRAM_SIGNAL_CHAT_IDS=-100111\n", encoding="utf-8")
            os.environ["DOTENV_PATH"] = str(env_path)
            os.environ["DB_PATH"] = str(Path(tmp) / "trading_bot.db")
            note = Config.set_telegram_chat("alerts", SIGNAL)
            self.assertIn("telegram_chats.json", note)
            self.assertEqual(Config.alerts_chat_id(), SIGNAL)
            self.assertEqual(Config.enabled_signal_chat_ids(), [SIGNAL])
            self.assertFalse(
                should_forward_signal_message(Config.enabled_signal_chat_ids()[0], Config.alerts_chat_id())
            )
            stored = json.loads((Path(tmp) / "telegram_chats.json").read_text(encoding="utf-8"))
            self.assertEqual(stored["alerts_chat_id"], SIGNAL)
            self.assertEqual(stored["signal_channels"], [{"chat_id": SIGNAL, "enabled": True}])
            text = env_path.read_text(encoding="utf-8")
            self.assertIn(f"TELEGRAM_ALERTS_CHAT_ID={SIGNAL}", text)

            os.environ["TELEGRAM_ALERTS_CHAT_ID"] = "-1"
            load_telegram_chat_overrides(os.environ["DB_PATH"])
            self.assertEqual(Config.alerts_chat_id(), SIGNAL)

    def test_runtime_file_overrides_env(self):
        self._use(alerts=ALERTS, commands=-100333)
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "trading_bot.db")
            os.environ["DB_PATH"] = db
            os.environ["DOTENV_PATH"] = str(Path(tmp) / "missing.env")
            Config.set_telegram_chat("commands", -100333)
            os.environ["TELEGRAM_COMMAND_CHAT_ID"] = "1"
            load_telegram_chat_overrides(db)
            self.assertEqual(Config.command_chat_id(), -100333)


class TestAdminCommands(unittest.TestCase):
    def test_channel_commands_parse(self):
        parse = BotListener._parse_override
        dummy = object()
        self.assertEqual(parse(dummy, "CHANNELS"), "channels_status")
        self.assertEqual(parse(dummy, "/channel"), "channels_status")
        self.assertEqual(parse(dummy, "CHANNEL SIGNAL -100111"), "channel_signal_add:-100111")
        self.assertEqual(parse(dummy, "CHANNEL SIGNAL ADD -100222"), "channel_signal_add:-100222")
        self.assertEqual(parse(dummy, "CHANNEL SIGNAL REMOVE -100222"), "channel_signal_remove:-100222")
        self.assertEqual(parse(dummy, "CHANNEL SIGNAL DISABLE -100222"), "channel_signal_disable:-100222")
        self.assertEqual(parse(dummy, "channel signal enable -100222"), "channel_signal_enable:-100222")
        self.assertEqual(parse(dummy, "channel alerts -100222"), "channel_set:alerts:-100222")
        self.assertEqual(parse(dummy, "/channel commands 42"), "channel_set:commands:42")
        self.assertEqual(parse(dummy, "STATUS"), "status")

    def test_bot_update_is_limited_to_admin_in_command_chat(self):
        update = {
            "message": {
                "message_id": 1,
                "text": "STATUS",
                "chat": {"id": COMMANDS, "type": "private"},
                "from": {"id": ADMIN},
            }
        }
        self.assertEqual(
            authorized_bot_command_text(update, command_chat_id=COMMANDS, admin_id=ADMIN),
            "STATUS",
        )
        other_chat = {
            "message": {
                "text": "STATUS",
                "chat": {"id": SIGNAL, "type": "channel"},
                "from": {"id": ADMIN},
            }
        }
        self.assertIsNone(
            authorized_bot_command_text(other_chat, command_chat_id=COMMANDS, admin_id=ADMIN)
        )
        other_user = {
            "message": {
                "text": "KILL",
                "chat": {"id": COMMANDS, "type": "private"},
                "from": {"id": 99},
            }
        }
        self.assertIsNone(
            authorized_bot_command_text(other_user, command_chat_id=COMMANDS, admin_id=ADMIN)
        )

    def test_own_bot_posts_are_ignored(self):
        self.assertTrue(is_own_bot_sender(8111111111, "8111111111:secret"))
        self.assertFalse(is_own_bot_sender(ADMIN, "8111111111:secret"))
        self.assertTrue(is_bot_generated_text("❌ BOT ERROR ALERT\nLevel: ERROR"))
        self.assertFalse(is_bot_generated_text("NIFTY 24000 CE buy"))
        notifier = Notifier()
        notifier.remember_outgoing("Bot Status: STARTED")
        self.assertTrue(notifier.is_recent_outgoing("Bot Status: STARTED"))
        self.assertFalse(notifier.is_recent_outgoing("buy now"))


class TestChannelEchoHeader(unittest.TestCase):
    def test_uses_channel_name_when_available(self):
        self.assertEqual(
            Notifier.channel_echo_header("CHARTIANS FNO PREMIUM", -1002153367077),
            "CHARTIANS FNO PREMIUM",
        )

    def test_falls_back_to_channel_id(self):
        self.assertEqual(
            Notifier.channel_echo_header("", -1001488098286),
            "CHANNEL(-1001488098286)",
        )
        self.assertEqual(Notifier.channel_echo_header("  ", None), "CHANNEL")


class TestResolveSignalChannelTitle(unittest.TestCase):
    def test_uses_live_event_chat_title(self):
        import asyncio
        from types import SimpleNamespace

        listener = SimpleNamespace(_channel_titles={}, client=None)
        event = SimpleNamespace(
            chat_id=-1002153367077,
            chat=SimpleNamespace(title="CHARTIANS [ FNO ] PREMIUM CHAN"),
        )

        title = asyncio.run(BotListener._resolve_signal_channel_title(listener, event))
        self.assertEqual(title, "CHARTIANS [ FNO ] PREMIUM CHAN")
        self.assertEqual(
            listener._channel_titles[-1002153367077],
            "CHARTIANS [ FNO ] PREMIUM CHAN",
        )

    def test_catchup_event_looks_up_title_by_id(self):
        import asyncio
        from types import SimpleNamespace

        class _Client:
            async def get_entity(self, chat_id):
                self.chat_id = chat_id
                return SimpleNamespace(title="Money Purse")

        client = _Client()
        listener = SimpleNamespace(_channel_titles={}, client=client)
        event = _CatchupEvent(SimpleNamespace(raw_text="BUY", id=1), -1001488098286)

        title = asyncio.run(BotListener._resolve_signal_channel_title(listener, event))
        self.assertEqual(title, "Money Purse")
        self.assertEqual(client.chat_id, -1001488098286)

    def test_returns_empty_when_name_cannot_be_resolved(self):
        import asyncio
        from types import SimpleNamespace

        listener = SimpleNamespace(_channel_titles={}, client=None)
        event = SimpleNamespace(chat_id=-1001, chat=None)
        title = asyncio.run(BotListener._resolve_signal_channel_title(listener, event))
        self.assertEqual(title, "")
        self.assertEqual(Notifier.channel_echo_header(title, event.chat_id), "CHANNEL(-1001)")


class TestCommandReplyMirror(unittest.TestCase):
    def setUp(self):
        self._env = {
            key: os.environ.get(key)
            for key in (
                "TELEGRAM_SIGNAL_CHAT_IDS",
                "TELEGRAM_ALERTS_CHAT_ID",
                "TELEGRAM_COMMAND_CHAT_ID",
                "TELEGRAM_ADMIN_ID",
                "TELEGRAM_BOT_TOKEN",
            )
        }
        self._admin = Config.ADMIN_ID
        os.environ["TELEGRAM_ADMIN_ID"] = str(ADMIN)
        Config.ADMIN_ID = ADMIN
        Config.BOT_TOKEN = "1:test"
        os.environ["TELEGRAM_BOT_TOKEN"] = "1:test"

    def tearDown(self):
        for key, value in self._env.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        Config.ADMIN_ID = self._admin
        Config.BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN")

    def test_command_reply_mirrors_when_chats_differ(self):
        os.environ["TELEGRAM_SIGNAL_CHAT_IDS"] = str(SIGNAL)
        os.environ["TELEGRAM_ALERTS_CHAT_ID"] = str(ALERTS)
        os.environ["TELEGRAM_COMMAND_CHAT_ID"] = str(COMMANDS)
        notifier = Notifier()
        sent: list[int | None] = []

        async def fake_deliver(chat_id, message, *, parse_mode=None):
            sent.append(chat_id)

        notifier._deliver = fake_deliver  # type: ignore[method-assign]

        async def run():
            with notifier.mirror_command_replies():
                await notifier.send("STATUS ok")

        import asyncio

        asyncio.run(run())
        self.assertEqual(sent, [COMMANDS, ALERTS])

    def test_shared_signal_and_alerts_channel_gets_command_reply(self):
        os.environ["TELEGRAM_SIGNAL_CHAT_IDS"] = f"{SIGNAL},-100333"
        os.environ["TELEGRAM_ALERTS_CHAT_ID"] = str(SIGNAL)
        os.environ["TELEGRAM_COMMAND_CHAT_ID"] = str(COMMANDS)
        notifier = Notifier()
        sent: list[int | None] = []

        async def fake_deliver(chat_id, message, *, parse_mode=None):
            sent.append(chat_id)

        notifier._deliver = fake_deliver  # type: ignore[method-assign]

        async def run():
            with notifier.mirror_command_replies():
                await notifier.send("STATUS ok")

        import asyncio

        asyncio.run(run())
        self.assertEqual(sent, [COMMANDS, SIGNAL])

    def test_regular_alert_goes_only_to_alerts_chat(self):
        os.environ["TELEGRAM_SIGNAL_CHAT_IDS"] = f"{SIGNAL},-100333"
        os.environ["TELEGRAM_ALERTS_CHAT_ID"] = str(ALERTS)
        os.environ["TELEGRAM_COMMAND_CHAT_ID"] = str(COMMANDS)
        notifier = Notifier()
        sent: list[int | None] = []

        async def fake_deliver(chat_id, message, *, parse_mode=None):
            sent.append(chat_id)

        notifier._deliver = fake_deliver  # type: ignore[method-assign]

        import asyncio

        asyncio.run(notifier.send("BOT ACTION"))
        self.assertEqual(sent, [ALERTS])

    def test_shared_signal_and_alerts_channel_gets_regular_alert(self):
        os.environ["TELEGRAM_SIGNAL_CHAT_IDS"] = f"{SIGNAL},-100333"
        os.environ["TELEGRAM_ALERTS_CHAT_ID"] = str(SIGNAL)
        os.environ["TELEGRAM_COMMAND_CHAT_ID"] = str(COMMANDS)
        notifier = Notifier()
        sent: list[int | None] = []

        async def fake_deliver(chat_id, message, *, parse_mode=None):
            sent.append(chat_id)

        notifier._deliver = fake_deliver  # type: ignore[method-assign]

        import asyncio

        asyncio.run(notifier.send("BOT ACTION"))
        self.assertEqual(sent, [SIGNAL])

    def test_command_reply_does_not_duplicate_same_chat(self):
        os.environ["TELEGRAM_ALERTS_CHAT_ID"] = str(ADMIN)
        os.environ["TELEGRAM_COMMAND_CHAT_ID"] = str(ADMIN)
        notifier = Notifier()
        sent: list[int | None] = []

        async def fake_deliver(chat_id, message, *, parse_mode=None):
            sent.append(chat_id)

        notifier._deliver = fake_deliver  # type: ignore[method-assign]

        async def run():
            with notifier.mirror_command_replies():
                await notifier.send("STATUS ok")

        import asyncio

        asyncio.run(run())
        self.assertEqual(sent, [ADMIN])


if __name__ == "__main__":
    unittest.main()
