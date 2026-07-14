import asyncio
import importlib
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch


class TestProtonMailAdapter(unittest.TestCase):
    def setUp(self):
        self.adapter_module = importlib.import_module("adapter")
        from gateway.config import PlatformConfig
        from gateway.platform_registry import PlatformEntry, platform_registry

        # This mirrors PluginContext.register_platform(). Dynamic Platform
        # members intentionally exist only after a plugin name is registered.
        class Context:
            def register_platform(_, **kwargs):
                platform_registry.register(PlatformEntry(source="plugin", **kwargs))

        self.adapter_module.register(Context())
        self.PlatformConfig = PlatformConfig

    def _environment(self, mailbox: Path, seen: Path) -> dict[str, str]:
        return {
            "PROTON_ADDRESS": "agent@example.com",
            "PROTON_MAILBOX": str(mailbox),
            "PROTON_SEEN_PATH": str(seen),
            "PROTON_ALLOWED_USERS": "owner@example.com",
            "PROTON_POLL_INTERVAL": "15",
        }

    def _mailbox(self, root: Path) -> Path:
        mailbox = root / "mailbox.json"
        mailbox.write_text(json.dumps({
            "events": [{"Action": 1, "Message": {"ID": "m-1", "Sender": {}}}],
            "messages": [{
                "ID": "m-1",
                "Sender": {"Name": "Owner", "Address": "owner@example.com"},
                "Subject": "Smoke test",
                "Body": "Reply with exactly toto.",
                "ConversationID": "thread-1",
            }],
        }), encoding="utf-8")
        return mailbox

    def test_hydrates_dispatches_and_persists_dedupe(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            mailbox, seen = self._mailbox(root), root / "seen.json"
            with patch.dict(os.environ, self._environment(mailbox, seen), clear=False):
                adapter = self.adapter_module.ProtonMailAdapter(self.PlatformConfig(enabled=True))
                adapter._client = self.adapter_module._load_client()
                captured = []

                async def capture(event):
                    captured.append(event)

                adapter.handle_message = capture
                messages = adapter._fetch_new_messages()
                self.assertEqual(1, len(messages))
                asyncio.run(adapter._dispatch_message(messages[0]))
                self.assertEqual(1, len(captured))
                self.assertIn("[Subject: Smoke test]", captured[0].text)
                self.assertEqual("owner@example.com", captured[0].source.user_id)
                self.assertTrue(seen.exists())

                restarted = self.adapter_module.ProtonMailAdapter(self.PlatformConfig(enabled=True))
                restarted._client = self.adapter_module._load_client()
                restarted._load_seen()
                self.assertEqual([], restarted._fetch_new_messages())

    def test_outbound_reply_uses_thread_context_and_allowlist(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            mailbox, seen = self._mailbox(root), root / "seen.json"
            with patch.dict(os.environ, self._environment(mailbox, seen), clear=False):
                adapter = self.adapter_module.ProtonMailAdapter(self.PlatformConfig(enabled=True))
                adapter._client = self.adapter_module._load_client()
                adapter._thread_context["owner@example.com"] = {"subject": "Smoke test", "message_id": "m-1", "thread_id": "thread-1"}
                result = asyncio.run(adapter.send("owner@example.com", "toto"))
                self.assertTrue(result.success)
                payload = json.loads(mailbox.read_text(encoding="utf-8"))
                self.assertEqual("owner@example.com", payload["sent"][0]["to"])
                self.assertEqual("Re: Smoke test", payload["sent"][0]["subject"])
                self.assertEqual("toto", payload["sent"][0]["body"])

                denied = asyncio.run(adapter.send("outsider@example.com", "nope"))
                self.assertFalse(denied.success)
                self.assertIn("not approved", denied.error)

    def test_registers_as_a_true_platform_plugin_and_accepts_config_only_setup(self):
        recorded = {}

        class Context:
            def register_platform(self, **kwargs):
                recorded.update(kwargs)

        self.adapter_module.register(Context())
        self.assertEqual("proton", recorded["name"])
        self.assertEqual("PROTON_HOME_ADDRESS", recorded["cron_deliver_env_var"])
        configured = self.PlatformConfig(enabled=True, extra={"address": "agent@example.com", "mailbox": "/tmp/mailbox.json"})
        self.assertTrue(self.adapter_module.check_requirements())
        self.assertTrue(self.adapter_module.validate_config(configured))


if __name__ == "__main__":
    unittest.main()
