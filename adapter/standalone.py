"""Standalone module — thin out-of-process ingress for cron/system messages.

Docking point: ``Standalone(...).deliver(chat_id, message, ...)``.

Standalone only forwards the message into the system; the commands module
owns command parsing, execution, unified state loading (fail-closed),
routing/fan-out and persistence.
"""

from __future__ import annotations

from .commands import run_system_message


class Standalone:
    """Out-of-process cron/system ingress (no state, no execution)."""

    def __init__(self, bridge_dir_or_host, extra: dict | None = None):
        self._target = bridge_dir_or_host
        self._extra = dict(extra or {})

    async def deliver(self, chat_id, message, thread_id=None,
                      media_files=None, force_document=False,
                      idempotency_key: str | None = None) -> dict:
        """Forward one cron/system message into the command execution."""
        return await run_system_message(
            self._target, self._extra, chat_id, message,
            thread_id=thread_id, media_files=media_files,
            force_document=force_document,
            idempotency_key=idempotency_key,
        )
