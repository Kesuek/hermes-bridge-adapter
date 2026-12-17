"""Adapter contracts — value types, ports and errors shared across modules.

Layer 0: this module imports nothing from the adapter package and nothing
outside the standard library. Every boundary between adapter modules speaks
through the dataclasses and protocols defined here.

Docking points
--------------
* Value types: ``Envelope``, ``Target``, ``Copy``, ``Command``,
  ``InboundRow``, ``GateDecision``, ``DeliveryReceipt``, ``OutboundMessage``,
  ``RouteDecision``, ``RowContext``.
* Ports: ``AtomicStore``, ``Clock``, ``LedgerPort``, ``JournalPort``,
  ``OutboxPort``, ``GatewaySink``, ``FunnelHost``.
* Error: ``CorruptStateError`` (fail-closed state read/write failures).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, Protocol, runtime_checkable

# Entries restored by a journal replay open their digest window for this
# many seconds when the record carried no usable window of its own.
DEFAULT_WINDOW = 25.0

DropReason = Literal[
    "echo_rule",
    "duplicate",
    "already_seen",
    "group_no_mention",
    "unauthorized",
    "empty",
    "parse_error",
    "unified_command",
    "missing_sender",
    "duplicate_id",
    "dedupe_key_seen",
    "mode_off",
    "mode_reactive_no_mention",
    "silent_buffered",
    "adaptive_digest_buffered",
    "adaptive_frequency_buffered",
    "protokoll_collected",
    "already_buffered",
]


@dataclass(frozen=True)
class InboundRow:
    """One parsed inbox row crossing the inbound boundary."""

    bridge: str
    filepath: Path
    data: dict
    message_id: str | None = None
    sender: str = ""
    chat_id: str = ""
    chat_type: str = "direct"
    text: str = ""


@dataclass(frozen=True)
class GateDecision:
    """Result of one pipeline gate: pass or terminal drop with a receipt."""

    drop_reason: str | None = None
    receipt: dict | None = None
    text: str | None = None

    @property
    def passed(self) -> bool:
        return self.drop_reason is None


@dataclass(frozen=True)
class DeliveryReceipt:
    """Delivery evidence for one inbox row (wire keys kept byte-compatible)."""

    delivered_to_agent: bool
    reason: str | None = None
    row_id: str | None = None
    dedupe_key: str | None = None
    bridge: str | None = None
    file: str | None = None
    ts: str | None = None
    extra: dict = field(default_factory=dict)

    def as_dict(self) -> dict:
        out: dict[str, Any] = {
            "delivered_to_agent": bool(self.delivered_to_agent),
        }
        if self.reason is not None:
            out["reason"] = self.reason
        if self.row_id is not None:
            out["row_id"] = self.row_id
        if self.dedupe_key is not None:
            out["dedupe_key"] = self.dedupe_key
        if self.bridge is not None:
            out["bridge"] = self.bridge
        if self.file is not None:
            out["file"] = self.file
        if self.ts is not None:
            out["ts"] = self.ts
        out.update(self.extra)
        return out


@dataclass(frozen=True)
class OutboundMessage:
    """One outbound message addressed to a bridge target."""

    bridge: str
    target: str
    text: str
    attachments: list[dict] = field(default_factory=list)
    reply_to: str | None = None
    thread_id: str | None = None
    metadata: dict = field(default_factory=dict)


@dataclass(frozen=True)
class Envelope:
    """Immutable message envelope produced once by the parsing edge.

    ``raw`` keeps the opaque wrapper JSON for the few modules that need to
    hand it on verbatim (the gateway event and delivery evidence). Every
    other module reads only the typed fields.
    """

    id: str = ""
    origin: Literal["bridge", "llm", "cron", "unified"] = "bridge"
    bridge: str = ""
    chat_id: str = ""
    chat_type: str = "direct"
    sender: str = ""
    sender_name: str = ""
    text: str = ""
    attachments: tuple = ()
    reply_to: str | None = None
    thread_id: str | None = None
    metadata: dict = field(default_factory=dict)
    received_at: str = ""
    raw: dict = field(default_factory=dict)

    @classmethod
    def from_wrapper(
        cls,
        bridge: str,
        data: dict,
        *,
        origin: Literal["bridge", "llm", "cron", "unified"] = "bridge",
    ) -> "Envelope":
        """Build an envelope from one parsed wrapper JSON document."""
        chat = data.get("chat", {}) or {}
        sender = data.get("sender", "") or ""
        return cls(
            id=str(data.get("id") or data.get("message_id") or ""),
            origin=origin,
            bridge=bridge,
            chat_id=str(chat.get("id", "") or sender),
            chat_type=str(chat.get("type", "direct") or "direct"),
            sender=sender,
            sender_name=str(data.get("sender_name") or sender),
            text=str(data.get("text", "") or ""),
            attachments=tuple(data.get("attachments") or ()),
            reply_to=data.get("reply_to"),
            thread_id=data.get("thread_id") or data.get("thread_root"),
            metadata=dict(data.get("metadata") or {}),
            received_at=str(data.get("timestamp") or ""),
            raw=data,
        )


@dataclass(frozen=True)
class Target:
    """Resolved destination address (grammar owned by the router module)."""

    scope: Literal["bridge", "unified", "llm", "system", "drop"]
    bridge: str | None = None
    recipient: str | None = None
    thread: str | None = None
    module: str | None = None
    session: str | None = None
    drop_reason: str | None = None
    detail: str | None = None


@dataclass(frozen=True)
class Copy:
    """One fan-out copy: its own key, resolved target and envelope."""

    copy_key: str
    target: Target
    envelope: Envelope


@dataclass(frozen=True)
class Command:
    """Parsed adapter control command (pure parse result)."""

    name: str
    args: tuple[str, ...] = ()


@dataclass(frozen=True)
class RouteDecision:
    """Routing outcome for one message or fan-out copy."""

    kind: Literal["user", "llm", "unified", "system", "drop"]
    unified_thread: str | None = None
    chat_type: str = "direct"
    bridge: str | None = None
    target: str | None = None
    drop_reason: str | None = None
    detail: str | None = None


@dataclass
class RowContext:
    """Per-row pipeline context handed to every gate function."""

    bridge: str
    data: dict
    filepath: Path
    sender: str = ""
    text: str = ""
    chat_id: str = ""
    chat_type: str = "direct"
    chat_name: str | None = None
    thread_id: str | None = None
    unified_name: str | None = None
    gateway_msg_id: str = ""
    inbound_dedupe_key: str = ""
    receipt_key: str = ""
    source: Any = None
    routing_ctx: str = ""
    event: Any = None
    terminal: Any = None
    services: Any = None
    txn: Any = None


class AtomicStore(Protocol):
    """Atomic JSON persistence port."""

    def read(self, path: Path) -> Any: ...
    def write_atomic(self, path: Path, value: Any) -> bool: ...
    def create_atomic(self, path: Path, value: Any) -> bool: ...
    def unlink(self, path: Path) -> None: ...


class Clock(Protocol):
    """Time source port."""

    def now(self) -> float: ...
    def now_iso(self) -> str: ...


class LedgerPort(Protocol):
    """Dedup ledger docking point."""

    def is_seen(self, key: str) -> bool: ...
    def is_duplicate(self, bridge: str, data: dict) -> bool: ...
    def stamp_pending(self, key: str) -> None: ...
    def record_dispatched(self, bridge: str, mid: str) -> None: ...


class JournalPort(Protocol):
    """Durable flush journal docking point."""

    def load(self) -> Any: ...
    def add(self, name: str, entries: list, window: float, bridge: str) -> str | None: ...
    def mark_delivered(self, bid: str | None) -> bool: ...
    def pop(self, bid: str | None) -> Any: ...


class OutboxPort(Protocol):
    """Outbound hand-off docking point."""

    def send(self, msg: OutboundMessage) -> str | None: ...


@runtime_checkable
class GatewaySink(Protocol):
    """Gateway side of the hand-off."""

    async def handle_message(self, event: Any) -> None: ...


class FunnelHost(Protocol):
    """The three host hooks the funnel transaction needs."""

    def _rearm_batch(self, ctx: dict) -> bool: ...
    def _pop_journal(self, bid: str | None) -> None: ...
    def _unlink_inbox_file(self, filepath: Path) -> None: ...


class CorruptStateError(RuntimeError):
    """Raised when a durable state file does not satisfy its schema."""


__all__ = [
    "AtomicStore",
    "Copy",
    "Command",
    "DEFAULT_WINDOW",
    "Clock",
    "CorruptStateError",
    "DeliveryReceipt",
    "DropReason",
    "Envelope",
    "FunnelHost",
    "GateDecision",
    "GatewaySink",
    "InboundRow",
    "JournalPort",
    "LedgerPort",
    "OutboundMessage",
    "OutboxPort",
    "RouteDecision",
    "RowContext",
    "Target",
]
