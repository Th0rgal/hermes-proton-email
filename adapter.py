"""Standalone Proton Mail gateway platform adapter for Hermes Agent.

The plugin deliberately owns all Proton-specific behavior. Hermes only provides
its stable platform-plugin ABI: ``BasePlatformAdapter`` and
``ctx.register_platform``.  A production client is injected through
``PROTON_CLIENT_FACTORY=package.module:create_client`` so this package does not
pretend that an unofficial client is a supported Proton API.
"""

from __future__ import annotations

import asyncio
import importlib
import json
import logging
import os
import time
import uuid
from collections.abc import Iterable, Mapping
from email.utils import parseaddr
from pathlib import Path
from typing import Any, Protocol

from gateway.config import Platform
from gateway.platforms.base import BasePlatformAdapter, MessageEvent, MessageType, SendResult

logger = logging.getLogger(__name__)

_PLATFORM_NAME = "proton"
_DEFAULT_POLL_INTERVAL = 15
_INITIAL_RECONNECT_DELAY = 5
_MAX_RECONNECT_DELAY = 300
_MAX_SEEN_IDS = 2_000


class ProtonClient(Protocol):
    """Minimal Proton client contract.

    Required inbound methods:
    - ``event_polling() -> iterable[dict]``
    - ``get_message(message_id) -> dict``

    For outbound mail, implement one of ``send_reply``, ``reply_message``,
    ``send_email``, or ``send_message``.  The adapter passes ``to``, ``subject``,
    ``body``, plus message/thread identifiers where the selected method accepts
    them.
    """

    def event_polling(self) -> Iterable[dict[str, Any]]: ...

    def get_message(self, message_id: str) -> dict[str, Any]: ...


class JsonProtonMailboxClient:
    """Small local Proton-shaped mailbox used only by tests and dry runs."""

    def __init__(self, path: Path):
        self.path = path
        self.data = json.loads(path.read_text(encoding="utf-8"))
        self.sent: list[dict[str, Any]] = self.data.setdefault("sent", [])

    def event_polling(self) -> Iterable[dict[str, Any]]:
        return self.data.get("events", [])

    def get_message(self, message_id: str) -> dict[str, Any]:
        for item in self.data.get("messages", []):
            if _message_id(item) == message_id:
                return item
        raise KeyError(f"unknown message id: {message_id}")

    def send_reply(self, *, message_id: str | None, to: str, subject: str, body: str, **_: Any) -> dict[str, Any]:
        sent_id = f"json-proton-{uuid.uuid4().hex[:12]}"
        self.sent.append({"id": sent_id, "message_id": message_id, "to": to, "subject": subject, "body": body})
        self.path.write_text(json.dumps(self.data, indent=2), encoding="utf-8")
        return {"sent": True, "id": sent_id}

    def send_email(self, *, to: str, subject: str, body: str, **kwargs: Any) -> dict[str, Any]:
        return self.send_reply(message_id=kwargs.get("message_id"), to=to, subject=subject, body=body)


def _value(value: Any, *names: str) -> Any:
    for name in names:
        if isinstance(value, Mapping) and name in value:
            return value[name]
        if hasattr(value, name):
            return getattr(value, name)
        lowered = name[:1].lower() + name[1:]
        if hasattr(value, lowered):
            return getattr(value, lowered)
    return None


def _mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _message_id(message: Mapping[str, Any]) -> str:
    return str(_value(message, "id", "ID", "message_id", "MessageID") or "")


def _thread_id(message: Mapping[str, Any]) -> str:
    return str(_value(message, "thread_id", "ThreadID", "conversation_id", "ConversationID") or "")


def _subject(message: Mapping[str, Any]) -> str:
    return str(_value(message, "subject", "Subject") or "(no subject)")


def _body(message: Mapping[str, Any]) -> str:
    return str(_value(message, "body_text", "BodyText", "text", "Text", "body", "Body") or "")


def _sender_from(value: Any) -> tuple[str, str]:
    sender = _mapping(value)
    if sender:
        return (
            str(sender.get("Name") or sender.get("name") or "").strip(),
            str(sender.get("Address") or sender.get("address") or sender.get("Email") or sender.get("email") or "").strip(),
        )
    parsed_name, parsed_address = parseaddr(str(value or ""))
    return parsed_name, parsed_address


def _sender(message: Any) -> tuple[str, str]:
    for field in ("sender", "Sender", "from", "From", "from_", "FromAddress"):
        name, address = _sender_from(_value(message, field))
        if address:
            return name, address
    headers = _mapping(_value(message, "headers", "Headers"))
    for field in ("From", "from", "Reply-To", "reply-to"):
        name, address = _sender_from(headers.get(field))
        if address:
            return name, address
    return (
        str(_value(message, "SenderName", "sender_name", "FromName") or "").strip(),
        str(_value(message, "SenderAddress", "sender_address", "Address", "Email", "FromEmail") or "").strip(),
    )


def _event_message(event: Mapping[str, Any]) -> dict[str, Any] | None:
    action = event.get("Action", event.get("action"))
    if action is not None and str(action) != "1":
        return None
    payload = event.get("message") or event.get("Message") or event.get("mail") or event.get("Mail") or event.get("payload")
    if isinstance(payload, Mapping):
        return dict(payload)
    return dict(event) if _message_id(event) else None


def _redacted(address: str) -> str:
    local, sep, domain = address.partition("@")
    return f"{local[:2]}***@{domain}" if sep else "[redacted]"


def _split_csv(value: str | None) -> set[str]:
    return {part.strip().lower() for part in (value or "").split(",") if part.strip()}


def _truthy(value: str | None) -> bool:
    return str(value or "").strip().lower() in {"1", "true", "yes", "on"}


def _load_client(extra: Mapping[str, Any] | None = None) -> ProtonClient:
    extra = extra or {}
    mailbox = os.getenv("PROTON_MAILBOX") or str(extra.get("mailbox") or "")
    if mailbox:
        return JsonProtonMailboxClient(Path(mailbox).expanduser())
    factory_spec = os.getenv("PROTON_CLIENT_FACTORY") or str(extra.get("client_factory") or "")
    if not factory_spec or ":" not in factory_spec:
        raise RuntimeError("set PROTON_CLIENT_FACTORY=module:function (or PROTON_MAILBOX for a local dry run)")
    module_name, function_name = factory_spec.split(":", 1)
    factory = getattr(importlib.import_module(module_name), function_name)
    return factory()


def _call_outbound(client: Any, *, to: str, subject: str, body: str, message_id: str | None, thread_id: str | None) -> str:
    candidates = ("send_reply", "reply_message", "send_email", "send_message")
    attempts = (
        {"message_id": message_id, "thread_id": thread_id, "to": to, "subject": subject, "body": body},
        {"message_id": message_id, "to": to, "subject": subject, "body": body},
        {"email_id": message_id, "thread_id": thread_id, "to": to, "subject": subject, "body": body},
        {"to": to, "subject": subject, "body": body},
    )
    for name in candidates:
        method = getattr(client, name, None)
        if not callable(method):
            continue
        last_type_error: TypeError | None = None
        for kwargs in attempts:
            try:
                result = method(**kwargs)
                if isinstance(result, Mapping):
                    if result.get("sent") is False:
                        raise RuntimeError(str(result.get("failure_reason") or "Proton client rejected the message"))
                    result_id = result.get("id") or result.get("message_id") or result.get("MessageID")
                    if result_id:
                        return str(result_id)
                    raise RuntimeError("Proton client returned no message id")
                if result:
                    return str(result)
                raise RuntimeError("Proton client returned an empty send result")
            except TypeError as exc:
                last_type_error = exc
        if last_type_error is not None:
            raise last_type_error
    raise RuntimeError("Proton client exposes no supported outbound method")


def _env_enablement() -> dict[str, Any] | None:
    address = os.getenv("PROTON_ADDRESS", "").strip()
    if not address or not (os.getenv("PROTON_CLIENT_FACTORY") or os.getenv("PROTON_MAILBOX")):
        return None
    result: dict[str, Any] = {"address": address}
    if os.getenv("PROTON_HOME_ADDRESS"):
        result["home_channel"] = {"chat_id": os.environ["PROTON_HOME_ADDRESS"], "name": "Proton Mail"}
    return result


def _apply_yaml_config(_: dict[str, Any], platform_cfg: dict[str, Any]) -> dict[str, Any] | None:
    """Keep Proton-specific YAML fields outside Hermes core configuration."""
    allowed = {"address", "client_factory", "mailbox", "poll_interval", "seen_path", "allowed_users"}
    return {key: value for key, value in platform_cfg.items() if key in allowed}


def check_requirements() -> bool:
    """The plugin has no mandatory import-time SDK dependency.

    A client factory can come from ``PlatformConfig.extra`` as well as the
    environment, so configuration validation belongs in ``validate_config``.
    """
    return True


def validate_config(config: Any) -> bool:
    extra = getattr(config, "extra", {}) or {}
    return bool((os.getenv("PROTON_ADDRESS") or extra.get("address")) and (os.getenv("PROTON_CLIENT_FACTORY") or os.getenv("PROTON_MAILBOX") or extra.get("client_factory") or extra.get("mailbox")))


def _is_connected(config: Any) -> bool:
    extra = getattr(config, "extra", {}) or {}
    return bool(os.getenv("PROTON_ADDRESS") or extra.get("address"))


class ProtonMailAdapter(BasePlatformAdapter):
    """Long-polling Proton Mail adapter with durable message-id deduplication."""

    def __init__(self, config: Any):
        super().__init__(config, Platform(_PLATFORM_NAME))
        self._extra = getattr(config, "extra", {}) or {}
        self._address = (os.getenv("PROTON_ADDRESS") or self._extra.get("address") or "").strip().lower()
        self._allowed_users = _split_csv(os.getenv("PROTON_ALLOWED_USERS")) | {str(v).lower() for v in self._extra.get("allowed_users", []) if v}
        self._allow_all = _truthy(os.getenv("PROTON_ALLOW_ALL_USERS"))
        self._poll_interval = max(1, int(os.getenv("PROTON_POLL_INTERVAL") or self._extra.get("poll_interval") or _DEFAULT_POLL_INTERVAL))
        self._seen_path = Path(os.getenv("PROTON_SEEN_PATH") or self._extra.get("seen_path") or "~/.cache/hermes/proton-email-seen.json").expanduser()
        self._seen_ids: set[str] = set()
        self._client: ProtonClient | None = None
        self._poll_task: asyncio.Task | None = None
        self._running = False
        self._thread_context: dict[str, dict[str, str]] = {}

    @property
    def name(self) -> str:
        return "Proton Mail"

    def _load_seen(self) -> None:
        try:
            if self._seen_path.exists():
                payload = json.loads(self._seen_path.read_text(encoding="utf-8"))
                ids = payload.get("seen_ids", []) if isinstance(payload, Mapping) else payload
                self._seen_ids.update(str(item) for item in ids if item)
                self._trim_seen()
        except Exception as exc:
            logger.warning("Proton Mail: unable to load dedupe state: %s", type(exc).__name__)

    def _save_seen(self) -> None:
        try:
            self._seen_path.parent.mkdir(parents=True, exist_ok=True)
            self._seen_path.write_text(json.dumps({"seen_ids": sorted(self._seen_ids)[-_MAX_SEEN_IDS:]}, indent=2), encoding="utf-8")
        except Exception as exc:
            logger.warning("Proton Mail: unable to persist dedupe state: %s", type(exc).__name__)

    def _trim_seen(self) -> None:
        if len(self._seen_ids) > _MAX_SEEN_IDS:
            self._seen_ids = set(sorted(self._seen_ids)[-_MAX_SEEN_IDS:])

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        try:
            self._client = _load_client(self._extra)
            self._load_seen()
        except Exception as exc:
            self._set_fatal_error("proton_configuration", str(exc), retryable=False)
            return False
        self._running = True
        self._poll_task = asyncio.create_task(self._poll_loop(), name="proton-mail-poll")
        self._mark_connected()
        logger.info("Proton Mail: connected as %s", self._address)
        return True

    async def disconnect(self) -> None:
        self._running = False
        if self._poll_task:
            self._poll_task.cancel()
            try:
                await self._poll_task
            except asyncio.CancelledError:
                pass
            self._poll_task = None
        self._mark_disconnected()

    async def _poll_loop(self) -> None:
        backoff = _INITIAL_RECONNECT_DELAY
        while self._running:
            try:
                await asyncio.wait_for(self._check_inbox(), timeout=max(120, self._poll_interval * 4))
                backoff = _INITIAL_RECONNECT_DELAY
                await asyncio.sleep(self._poll_interval)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("Proton Mail: poll failed (%s); retrying in %ss", type(exc).__name__, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, _MAX_RECONNECT_DELAY)

    async def _check_inbox(self) -> None:
        loop = asyncio.get_running_loop()
        for message in await loop.run_in_executor(None, self._fetch_new_messages):
            await self._dispatch_message(message)

    def _fetch_new_messages(self) -> list[dict[str, Any]]:
        if self._client is None:
            raise RuntimeError("Proton client is not initialized")
        result: list[dict[str, Any]] = []
        for event in self._client.event_polling():
            message = _event_message(_mapping(event))
            if not message:
                continue
            message_id = _message_id(message)
            if not message_id or message_id in self._seen_ids:
                continue
            raw = dict(message)
            sender_name, sender_raw = _sender(raw)
            parsed_name, parsed_address = parseaddr(sender_raw)
            sender_address = (parsed_address or sender_raw).strip().lower()
            body = _body(raw)
            if not sender_address or not body:
                try:
                    hydrated = self._client.get_message(message_id)
                    raw = {**raw, **_mapping(hydrated), "id": message_id}
                    hydrated_name, hydrated_raw = _sender(raw)
                    parsed_name, parsed_address = parseaddr(hydrated_raw)
                    sender_name = hydrated_name or sender_name or parsed_name
                    sender_address = (parsed_address or hydrated_raw or sender_address).strip().lower()
                    body = _body(raw)
                except Exception as exc:
                    logger.warning("Proton Mail: hydration failed for %s (%s)", message_id, type(exc).__name__)
            self._seen_ids.add(message_id)
            self._trim_seen()
            self._save_seen()
            if not sender_address:
                logger.warning("Proton Mail: dropping message without sender id=%s", message_id)
                continue
            result.append({"message_id": message_id, "thread_id": _thread_id(raw), "sender_name": sender_name or parsed_name, "sender_address": sender_address, "subject": _subject(raw), "body": body, "raw": raw})
        return result

    async def _dispatch_message(self, message: Mapping[str, Any]) -> None:
        sender = str(message["sender_address"]).lower()
        if sender == self._address:
            return
        if not self._allow_all and (not self._allowed_users or sender not in self._allowed_users):
            logger.info("Proton Mail: ignoring unauthorized sender %s", _redacted(sender))
            return
        subject = str(message["subject"])
        text = str(message["body"]).strip()
        if subject and not subject.lower().startswith("re:"):
            text = f"[Subject: {subject}]\n\n{text}"
        self._thread_context[sender] = {"subject": subject, "message_id": str(message["message_id"]), "thread_id": str(message.get("thread_id") or "")}
        source = self.build_source(chat_id=sender, chat_name=str(message.get("sender_name") or sender), chat_type="dm", user_id=sender, user_name=str(message.get("sender_name") or sender))
        event = MessageEvent(text=text or "(empty email)", message_type=MessageType.TEXT, source=source, message_id=str(message["message_id"]), raw_message=message.get("raw"))
        await self.handle_message(event)

    async def send(self, chat_id: str, content: str, reply_to: str | None = None, metadata: dict[str, Any] | None = None) -> SendResult:
        recipient = str(chat_id).strip().lower()
        if not recipient:
            return SendResult(success=False, error="recipient is empty")
        if not self._allow_all and recipient not in self._allowed_users:
            return SendResult(success=False, error="recipient is not approved by PROTON_ALLOWED_USERS")
        context = self._thread_context.get(recipient, {})
        subject = context.get("subject") or "Hermes Agent"
        if not subject.lower().startswith("re:"):
            subject = f"Re: {subject}"
        try:
            client = self._client or _load_client(self._extra)
            loop = asyncio.get_running_loop()
            message_id = await loop.run_in_executor(None, lambda: _call_outbound(client, to=recipient, subject=subject, body=content, message_id=reply_to or context.get("message_id"), thread_id=context.get("thread_id") or None))
            return SendResult(success=True, message_id=message_id)
        except Exception as exc:
            logger.warning("Proton Mail: send failed to %s (%s)", _redacted(recipient), type(exc).__name__)
            return SendResult(success=False, error=str(exc))

    async def send_typing(self, chat_id: str, metadata: dict[str, Any] | None = None) -> None:
        return None

    async def get_chat_info(self, chat_id: str) -> dict[str, Any]:
        return {"name": chat_id, "type": "dm", "chat_id": chat_id, "subject": self._thread_context.get(chat_id, {}).get("subject", "")}


async def _standalone_send(pconfig: Any, chat_id: str, message: str, *, thread_id: str | None = None, media_files: Any = None, force_document: bool = False) -> dict[str, Any]:
    extra = getattr(pconfig, "extra", {}) or {}
    recipient = str(chat_id).strip().lower()
    allowed = _split_csv(os.getenv("PROTON_ALLOWED_USERS")) | {str(v).lower() for v in extra.get("allowed_users", []) if v}
    if not recipient or (not _truthy(os.getenv("PROTON_ALLOW_ALL_USERS")) and recipient not in allowed):
        return {"error": "recipient is not approved by PROTON_ALLOWED_USERS"}
    try:
        client = _load_client(extra)
        message_id = await asyncio.get_running_loop().run_in_executor(None, lambda: _call_outbound(client, to=recipient, subject="Hermes Agent", body=message, message_id=None, thread_id=thread_id))
        return {"success": True, "platform": _PLATFORM_NAME, "chat_id": recipient, "message_id": message_id}
    except Exception as exc:
        return {"error": f"Proton Mail send failed: {exc}"}


def register(ctx: Any) -> None:
    """Register the standalone platform through Hermes's public plugin ABI."""
    ctx.register_platform(name=_PLATFORM_NAME, label="Proton Mail", adapter_factory=ProtonMailAdapter, check_fn=check_requirements, validate_config=validate_config, is_connected=_is_connected, required_env=["PROTON_ADDRESS", "PROTON_CLIENT_FACTORY"], install_hint="Install and configure a Proton-compatible client runtime, then set PROTON_CLIENT_FACTORY=module:function", env_enablement_fn=_env_enablement, apply_yaml_config_fn=_apply_yaml_config, cron_deliver_env_var="PROTON_HOME_ADDRESS", allowed_users_env="PROTON_ALLOWED_USERS", allow_all_env="PROTON_ALLOW_ALL_USERS", standalone_sender_fn=_standalone_send, max_message_length=50_000, pii_safe=True, emoji="📧", platform_hint="You are communicating through Proton Mail. Keep replies concise and email-appropriate.")
