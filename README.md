# Hermes Proton Mail Platform Plugin

A standalone [Hermes Agent](https://github.com/NousResearch/hermes-agent) gateway platform plugin for Proton-compatible mail clients. It keeps Proton-specific event polling, sender hydration, durable deduplication, reply threading, and outbound delivery **outside the Hermes core repository**.

## Status and transport contract

This plugin is deliberately transport-agnostic. It does **not** claim an official Proton Mail API or bundle an unofficial SDK.

For production, provide a Python factory through:

```bash
PROTON_CLIENT_FACTORY=your_package.proton_client:create_client
```

The factory returns an object with:

```python
class Client:
    def event_polling(self):
        # iterable of Proton-shaped event dictionaries
        ...

    def get_message(self, message_id: str):
        # full Proton-shaped message dictionary
        ...

    def send_reply(self, *, message_id, to, subject, body, **kwargs):
        # return {"sent": True, "id": "..."}
        ...
```

For outbound-only clients, one of `send_reply`, `reply_message`, `send_email`, or `send_message` is enough. The adapter tries each supported shape in that order.

`PROTON_MAILBOX=/path/to/mailbox.json` is provided only for tests and dry runs. It is not a production transport.

## Install

```bash
hermes plugins install Th0rgal/hermes-proton-email --enable
```

Restart Hermes after installation. User-installed platform plugins are opt-in; `--enable` adds it to `plugins.enabled`.

## Configure

Keep credentials out of `config.yaml`; use Hermes's configured secrets manager or the local environment file.

```bash
PROTON_ADDRESS=agent@example.com
PROTON_CLIENT_FACTORY=your_package.proton_client:create_client
PROTON_ALLOWED_USERS=you@example.com
PROTON_HOME_ADDRESS=you@example.com
```

The allowlist is deny-by-default. Set `PROTON_ALLOW_ALL_USERS=true` only for a deliberately open development environment.

Optional YAML configuration stays plugin-owned:

```yaml
gateway:
  platforms:
    proton:
      enabled: true
      extra:
        address: agent@example.com
        client_factory: your_package.proton_client:create_client
        allowed_users:
          - you@example.com
        poll_interval: 15
        seen_path: ~/.cache/hermes/proton-email-seen.json
```

Environment variables take precedence. `PROTON_SEEN_PATH` stores a bounded persistent set of processed message IDs, so restarts do not re-deliver the same inbound messages.

## What Hermes handles

The plugin registers `proton` through the public `ctx.register_platform()` ABI. Current Hermes versions automatically provide:

- dynamic `gateway.platforms.proton` config parsing;
- gateway adapter construction and authorization integration;
- `send_message` routing through the live Proton adapter;
- standalone cron delivery via `deliver=proton` and `PROTON_HOME_ADDRESS`;
- plugin configuration UI entries and channel-directory/status support.

No Hermes fork, `gateway/config.py` patch, or `tools/send_message_tool.py` patch is required.

## Development

```bash
PYTHONPATH=/path/to/hermes-agent python -m pytest
```

The tests use only the local JSON mailbox fixture; they do not contact Proton or require credentials.

## Security notes

- Inbound messages are delivered only from `PROTON_ALLOWED_USERS` unless explicit open access is enabled.
- Outbound sends use the same allowlist, including cron delivery.
- Sender addresses are redacted in operational logs.
- This first release handles text mail only. Attachment support should be added only together with a concrete client-runtime contract and end-to-end tests.

## License

MIT.
