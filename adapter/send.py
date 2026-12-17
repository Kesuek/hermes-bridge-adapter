"""Send module — outbox write/staging/idempotency/promote and platform send API.

Docking point: constructor takes the host collaborator; public methods
are the module API, private names stay for the compatibility facade.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import uuid
from pathlib import Path
from typing import Any, Callable, Optional
from gateway.platforms.base import SendResult
from .config import CLEANUP_INTERVAL, STATUS_POLL_INTERVAL
from .contracts import Target
from .log import get_logger
from .storage import mkdir_private as _mkdir_private

_log = get_logger("send")


class Outbox:
    """Outbox — see module docstring."""

    OUTBOX_ENTRY_FIELDS = frozenset({
        "bridge", "id", "target", "text", "attachments",
        "typing", "reply_to", "thread_id", "metadata",
    })
    OUTBOX_STAGED_SUFFIX = ".staged"
    def __init__(self, host):
        self._host = host

    def _outbox_idempotency_path(self, bridge: str,
                                 idempotency_key: str) -> Path:
        """Deterministic outbox path for one logical delivery."""
        digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
        return self._host._bridge_dir / "outbox" / bridge / f"relay-{digest}.json"

    def _outbox_staged_path(self, bridge: str,
                            idempotency_key: str) -> Path:
        """Deterministic STAGED path for one logical delivery.

        Deliberately NOT ``*.json``: wrappers scan ``*.json`` and the 1h
        cleanup only sweeps ``*.json``, so a staged entry is invisible to both
        until it is promoted atomically to the visible path.
        """
        digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
        return (self._host._bridge_dir / "outbox" / bridge
                / f"relay-{digest}{self._host.OUTBOX_STAGED_SUFFIX}")

    def _build_outbox_entry(
        self, bridge: str, chat_id: str, text: str = "",
        attachments: list | None = None, typing: bool = False,
        reply_to: str | None = None, thread_id: str | None = None,
        metadata: dict | None = None, idempotency_key: str | None = None,
    ) -> tuple[dict, Path]:
        """Build the deterministic outbox payload and its visible path.

        Single source of truth for the payload shape, id derivation and path
        used by ``_write_outbox`` (visible and staged) and the staged promoter.
        """
        outbox_dir = self._host._bridge_dir / "outbox" / bridge
        if idempotency_key:
            filepath = self._host._outbox_idempotency_path(bridge, idempotency_key)
            msg_id = filepath.stem
            digest = msg_id[len("relay-"):]
            entry_id = f"out_{digest[:8]}"
        else:
            msg_id = str(uuid.uuid4())
            entry_id = f"out_{msg_id[:8]}"
            filepath = outbox_dir / f"{msg_id}.json"
        outbox = {
            "bridge": bridge,
            "id": entry_id,
            "target": chat_id,
            "text": text,
            "attachments": attachments or [],
            "typing": typing,
            "reply_to": reply_to,
            "thread_id": thread_id,
            "metadata": dict(metadata or {}),
        }
        return outbox, filepath

    @staticmethod
    def _outbox_entry_matches(path: Path, expected: dict) -> bool:
        """Validate an existing idempotent entry against the expected row.

        Fail closed on any damage or identity mismatch: the entry is the
        durable hand-off evidence for one logical delivery, so an empty,
        truncated, schema-incomplete or mismatching file must never be
        acknowledged as delivered.
        """
        try:
            data = json.loads(path.read_text("utf-8"))
        except (OSError, ValueError):
            return False
        if not isinstance(data, dict):
            return False
        if set(data) != Outbox.OUTBOX_ENTRY_FIELDS:
            return False
        if not isinstance(data.get("metadata"), dict):
            return False
        if not isinstance(data.get("attachments"), list):
            return False
        if not isinstance(data.get("typing"), bool):
            return False
        for field in ("bridge", "id", "target", "text",
                      "attachments", "typing", "reply_to", "thread_id",
                      "metadata"):
            if data.get(field) != expected.get(field):
                return False
        return True

    async def _write_outbox(
        self, bridge: str, chat_id: str, text: str = "",
        attachments: list = None, typing: bool = False,
        reply_to: str = None, thread_id: str = None,
        metadata: dict = None, idempotency_key: str = None,
        staged: bool = False,
    ) -> SendResult:
        """Write a JSON file to the outbox directory.

        ``metadata`` rides the outbox JSON's ``metadata`` field —
        mirror copies pass a ``{"dedupe_key": ...}``; plain sends keep ``{}``.

        ``idempotency_key`` names one logical delivery to ``chat_id``: the
        file name and payload id are derived deterministically from it and
        an existing entry is never replaced, so a repeated call (row retry,
        restart, crash between outbox write and progress note) leaves
        exactly one outbox file. Callers without a logical identity keep
        the random uuid name and their independence (plain replies, command
        replies, silent-digest batches).

        ``staged=True`` (requires ``idempotency_key``) writes the same
        validated payload to the invisible ``.staged`` path: wrappers and
        cleanup never see it until ``_promote_staged_outbox`` renames it into
        place after the durable ``created`` marker landed (F10 fix 3).
        """
        if staged and not idempotency_key:
            return SendResult(success=False, message_id="",
                              error="staged outbox write needs idempotency_key")
        outbox, filepath = self._host._build_outbox_entry(
            bridge, chat_id, text=text, attachments=attachments,
            typing=typing, reply_to=reply_to, thread_id=thread_id,
            metadata=metadata, idempotency_key=idempotency_key)
        outbox_dir = filepath.parent
        _mkdir_private(outbox_dir)  # S-F3: owner-only, umask-independent

        if idempotency_key:
            if staged:
                filepath = self._host._outbox_staged_path(bridge, idempotency_key)
            if filepath.exists():
                if self._host._outbox_entry_matches(filepath, outbox):
                    _log.debug("Outbox entry already present: %s", filepath)
                    return SendResult(success=True, message_id=outbox["id"])
                _log.error(
                    "Existing outbox entry is damaged or mismatches the "
                    "expected delivery: %s", filepath)
                return SendResult(
                    success=False, message_id="",
                    error=f"outbox entry mismatch: {filepath}")
            if not self._host._atomic_create_json(filepath, outbox):
                _log.error("Failed to write outbox %s", filepath)
                return SendResult(success=False, message_id="",
                                  error=f"outbox row not written: {filepath}")
            _log.debug("Wrote outbox: %s", filepath)
            return SendResult(success=True, message_id=outbox["id"])
        # Atomic write — a wrapper reading the outbox sees either the
        # old or the new file, never a torn write. The bool return is
        # the delivery verdict: a swallowed OSError must NOT read as a
        # delivered message (the row simply doesn't exist on disk).
        if not self._host._atomic_write_json(filepath, outbox):
            _log.error("Failed to write outbox %s", filepath)
            return SendResult(success=False, message_id="",
                              error=f"outbox row not written: {filepath}")
        _log.debug("Wrote outbox: %s", filepath)
        return SendResult(success=True, message_id=outbox["id"])

    def _promote_staged_outbox(
        self, bridge: str, chat_id: str, text: str,
        metadata: dict | None, idempotency_key: str,
        attachments: list | None = None,
    ) -> bool:
        """Atomically promote the staged entry to the wrapper-visible path.

        Crash-safe: the staged file is moved with ``os.replace`` (the entry
        exists either at the staged path or at the visible path, never both,
        never torn). A concurrent promoter that already won is tolerated after
        validating its visible entry; a damaged/mismatching visible entry is
        fail-closed.
        """
        staged = self._host._outbox_staged_path(bridge, idempotency_key)
        expected, visible = self._host._build_outbox_entry(
            bridge, chat_id, text=text, attachments=attachments,
            metadata=metadata, idempotency_key=idempotency_key)
        _mkdir_private(visible.parent)
        if visible.exists():
            if not self._host._outbox_entry_matches(visible, expected):
                _log.error(
                    "Existing promoted outbox entry mismatches: %s", visible)
                return False
            try:
                staged.unlink(missing_ok=True)
            except OSError:
                pass
            return True
        if not staged.exists():
            return False
        if not self._host._outbox_entry_matches(staged, expected):
            _log.error("Staged outbox entry mismatches: %s", staged)
            return False
        try:
            os.replace(staged, visible)
        except OSError as e:
            # a concurrent promoter may have moved it already
            if visible.exists() and self._host._outbox_entry_matches(visible, expected):
                try:
                    staged.unlink(missing_ok=True)
                except OSError:
                    pass
                return True
            _log.error("Failed to promote staged outbox %s: %s", staged, e)
            return False
        return True

    async def send(self, msg) -> bool:
        """OutboxPort docking point: write one OutboundMessage to the outbox."""
        return await self._write_outbox(
            msg.bridge, msg.target, msg.text,
            attachments=list(msg.attachments or []),
            reply_to=msg.reply_to, thread_id=msg.thread_id,
            metadata=dict(msg.metadata or {}),
        )



class SendService:
    """SendService — see module docstring."""

    def __init__(self, host):
        self._host = host
        host._reaction_handler = None

    async def _process_reaction(
        self, bridge: str, data: dict, filepath: Path
    ) -> None:
        """Handle a reaction event from the inbox."""
        if not self._host._reaction_handler:
            _log.debug("No reaction handler set, skipping reaction")
            self._host._unlink_inbox_file(filepath)
            return

        reaction_event = {
            "platform": "bridge-adapter",
            "event_name": data.get("event", "reaction:added"),
            "reaction": data.get("reaction", ""),
            "user_id": data.get("sender", ""),
            "item_user_id": data.get("item_user_id", ""),
            "channel_id": data.get("chat", {}).get("id", ""),
            "message_ts": data.get("message_id", ""),
            "event_ts": data.get("timestamp", ""),
            "raw_event": data,
        }
        try:
            await self._host._reaction_handler(reaction_event)
        except Exception as e:
            _log.warning("Reaction handler failed: %s", e)

        self._host._unlink_inbox_file(filepath)

    @staticmethod
    def _resolved_bridge(target):
        if (isinstance(target, Target) and target.scope == "bridge"
                and target.bridge and target.recipient):
            return target.bridge, target.session or f"{target.bridge}~{target.recipient}"
        return None, None

    async def send(self, target, content, reply_to=None, metadata=None):
        """USER delivery for one resolved bridge target.

        The caller (router) already validated the destination; this method
        never parses addresses, never multicasts and never validates a
        target format.
        """
        bridge, chat_id = self._resolved_bridge(target)
        if bridge is None:
            return SendResult(
                success=False, message_id="",
                error="send requires a resolved bridge target",
                error_kind="routing",
            )
        if isinstance(content, list):
            text = " ".join(str(c) for c in content if c)
        else:
            text = str(content)
        thread_id = (metadata or {}).get("thread_id")
        resolved_reply_to = self._host._resolve_reply_to(reply_to)
        return await self._host._write_outbox(
            bridge, chat_id, text=text, reply_to=resolved_reply_to,
            thread_id=thread_id)

    async def send_typing(self, target):
        """Write a typing indicator to the outbox for a resolved target."""
        bridge, chat_id = self._resolved_bridge(target)
        if bridge is None:
            return SendResult(success=False, message_id="",
                              error="send_typing requires a resolved target",
                              error_kind="routing")
        return await self._host._write_outbox(bridge, chat_id, typing=True)

    async def send_image(self, target, image_url, caption=None, reply_to=None):
        """Write an image message to the outbox for a resolved target."""
        bridge, chat_id = self._resolved_bridge(target)
        if bridge is None:
            return SendResult(success=False, message_id="",
                              error="send_image requires a resolved target",
                              error_kind="routing")
        out_id = str(uuid.uuid4())[:8]
        rel_path = self._host._copy_to_media_dir(bridge, image_url, out_id, "outgoing")
        if not rel_path:
            rel_path = image_url
        attachment = {
            "type": "image",
            "path": rel_path,
            "caption": caption or "",
        }
        resolved_reply_to = self._host._resolve_reply_to(reply_to)
        return await self._host._write_outbox(
            bridge, chat_id, text=caption or "", attachments=[attachment],
            reply_to=resolved_reply_to,
        )

    async def send_document(self, target, path, caption=None, reply_to=None):
        """Write a document message to the outbox for a resolved target."""
        bridge, chat_id = self._resolved_bridge(target)
        if bridge is None:
            return SendResult(success=False, message_id="",
                              error="send_document requires a resolved target",
                              error_kind="routing")
        out_id = str(uuid.uuid4())[:8]
        rel_path = self._host._copy_to_media_dir(bridge, path, out_id, "outgoing")
        if not rel_path:
            rel_path = path
        attachment = {
            "type": "document",
            "path": rel_path,
            "caption": caption or "",
        }
        resolved_reply_to = self._host._resolve_reply_to(reply_to)
        return await self._host._write_outbox(
            bridge, chat_id, text=caption or "", attachments=[attachment],
            reply_to=resolved_reply_to,
        )

    async def get_chat_info(self, chat_id):
        target = str(chat_id or "")
        chat_type = "thread" if target.startswith("unified~") else "dm"
        return {"name": target, "type": chat_type, "chat_id": target}

    def set_reaction_handler(
        self, handler: Optional[Callable[[dict], Any]]
    ) -> None:
        """Register a handler for reaction events from the inbox."""
        self._host._reaction_handler = handler

    async def _status_loop(self) -> None:
        """Periodically read status/ files and log bridge health."""
        while self._host._running:
            try:
                await self._host._poll_status()
            except asyncio.CancelledError:
                break
            except Exception as e:
                _log.debug("Status poll error: %s", e)
            await asyncio.sleep(STATUS_POLL_INTERVAL)

    async def _poll_status(self) -> None:
        """Read status/<bridge>/ files and log health info."""
        for bridge in self._host._bridges:
            status_dir = self._host._bridge_dir / "status" / bridge
            if not status_dir.exists():
                continue
            try:
                for f in sorted(status_dir.glob("*.json")):
                    try:
                        data = json.loads(f.read_text("utf-8"))
                        connected = data.get("connected", False)
                        error = data.get("error")
                        if error:
                            _log.warning(
                                "Bridge '%s' reports error: %s", bridge, error
                            )
                        elif not connected:
                            _log.info("Bridge '%s' is disconnected", bridge)
                        else:
                            _log.debug(
                                "Bridge '%s' healthy (last_seen: %s)",
                                bridge, data.get("last_seen", "?"),
                            )
                    except (json.JSONDecodeError, OSError):
                        continue
            except OSError:
                continue

    async def _cleanup_loop(self) -> None:
        """Periodically clean up old media and stale outbox files."""
        while self._host._running:
            try:
                await self._host._run_cleanup()
            except asyncio.CancelledError:
                break
            except Exception as e:
                _log.debug("Cleanup error: %s", e)
            await asyncio.sleep(CLEANUP_INTERVAL)

    def _agent_instructions_footer(self, bridge: str) -> str | None:
        """Labeled agent-instructions line from the manifest.

        Returns ``[Instructions (bridge <name>): line1 · line2]`` or None.
        Rides ONLY on the normal per-bridge dispatch footer (unified
        threads are exempt — operator decision 2026-12-08). Wrapper-owned
        context in the same trust class as the sender claim; no grant
        semantics.
        """
        manifest = self._host._manifests.get(bridge)
        lines = getattr(manifest, "agent_instructions", None) if manifest else None
        if not lines:
            return None
        return f"[Instructions (bridge {bridge}): " + " · ".join(lines) + "]"

