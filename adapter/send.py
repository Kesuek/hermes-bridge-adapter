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
from gateway.platforms.base import SendResult
from .config import BridgeConfig, CLEANUP_INTERVAL, STATUS_POLL_INTERVAL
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

    def _validate_target(self, bridge: str, target: str) -> bool:
        """Validate a target against a bridge's declared target_format.

        Permissive by design: if the bridge has no manifest or declares no
        ``target_format``, we accept anything (the full routing fallback —
        decides what happens when validation fails).
        """
        manifest = self._host._manifests.get(bridge)
        if manifest is None:
            return True  # unknown bridge → permissive
        return manifest.accepts_target(target)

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
            bridge, chat_id, text=text, metadata=metadata,
            idempotency_key=idempotency_key)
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

    async def send(self, chat_id, content, reply_to=None, metadata=None):
        """Write an outgoing text message to the outbox.

        Routing fallback: if the target isn't routable — the bridge
        prefix isn't registered, or the target doesn't match the bridge's
        ``target_format`` — no outbox file is written. Instead a
        ``SendResult(success=False, error=...)`` is returned with a clear
        message so the caller (agent) can correct the addressing instead of
        silently dropping or misrouting the message.

        Unified threads: a target of the form ``unified~<name>`` is
        special-cased *before* bridge resolution — the message is multicast
        to every member's own routable address (one outbox JSON per member
        bridge), so a single agent reply reaches all bridges sharing the
        thread.
        """
        if isinstance(content, list):
            text = " ".join(str(c) for c in content if c)
        else:
            text = str(content)

        # Unified multicast: must run before _resolve_bridge_or_none,
        # since "unified" is not a registered bridge prefix and would
        # otherwise trigger the routing fallback.
        if chat_id.startswith("unified~"):
            name = chat_id.split("~", 1)[1]
            thread = self._host._unified_threads.get(name)
            if not thread:
                return SendResult(
                    success=False,
                    message_id="",
                    error=f"Unified thread '{name}' not found",
                    error_kind="routing",
                )
            members = thread.get("members", {})
            if not members:
                return SendResult(
                    success=False,
                    message_id="",
                    error=f"Unified thread '{name}' has no members",
                    error_kind="routing",
                )
            results = []
            resolved_reply_to = self._host._resolve_reply_to(reply_to)
            # Agent replies into a unified thread are prefixed with the
            # agent's handle so recipients see the handle, not an
            # anonymous message.
            agent_text = f"[{self._host._agent_handle}] {text}" if text else text
            for member in members.values():
                # A member may have multiple bridge addresses (the
                # same person joined from several bridges). Multicast to
                # the primary address AND every merged address, deduping
                # so a duplicate address (shouldn't happen, but defensive)
                # isn't sent twice.
                addrs = [(member.get("bridge"), member.get("chat_id"))]
                for a in member.get("addresses", []):
                    addrs.append((a.get("bridge"), a.get("chat_id")))
                seen: set[tuple] = set()
                for mb, mc in addrs:
                    if not mb or not mc:
                        continue
                    if (mb, mc) in seen:
                        continue
                    seen.add((mb, mc))
                    r = await self._host._write_outbox(
                        mb, f"{mb}~{mc}", text=agent_text, reply_to=resolved_reply_to,
                    )
                    results.append(r)
            ok = bool(results) and all(r.success for r in results)
            return SendResult(
                success=ok,
                message_id=",".join(r.message_id for r in results if r.message_id),
                error="" if ok else "one or more member sends failed",
            )

        bridge = self._host._resolve_bridge_or_none(chat_id)
        if bridge is None:
            return SendResult(
                success=False,
                message_id="",
                error=(
                    f"Target '{chat_id}' is not routable: bridge prefix "
                    f"unknown. Registered bridges: "
                    f"{', '.join(self._host._bridges) or '(none)'}. "
                    f"Address as <bridge>~<target>, e.g. imsg~user@example.com."
                ),
                error_kind="routing",
            )

        # Extract the target portion (after "<bridge>~") for format validation.
        # The ~ separator keeps the bridge prefix out of the target
        # so it can't mask an invalid target (e.g. a digit in the prefix
        # satisfying the ``phone`` digit check).
        target_part = chat_id.split("~", 1)[1] if "~" in chat_id else chat_id
        if not self._host._validate_target(bridge, target_part):
            manifest = self._host._manifests.get(bridge)
            formats = ", ".join(manifest.target_format) if manifest else "any"
            return SendResult(
                success=False,
                message_id="",
                error=(
                    f"Target '{chat_id}' is not routable: '{target_part}' does "
                    f"not match bridge '{bridge}' target_format ({formats}). "
                    f"Use a valid target for this bridge."
                ),
                error_kind="routing",
            )

        thread_id = (metadata or {}).get("thread_id")
        resolved_reply_to = self._host._resolve_reply_to(reply_to)
        return await self._host._write_outbox(bridge, chat_id, text=text, reply_to=resolved_reply_to, thread_id=thread_id)

    async def send_typing(self, chat_id):
        """Write a typing indicator to the outbox."""
        bridge = self._host._resolve_bridge(chat_id)
        return await self._host._write_outbox(bridge, chat_id, typing=True)

    async def send_image(self, chat_id, image_url, caption=None, reply_to=None):
        """Write an image message to the outbox."""
        bridge = self._host._resolve_bridge(chat_id)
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

    async def send_document(self, chat_id, path, caption=None, reply_to=None):
        """Write a document message to the outbox."""
        bridge = self._host._resolve_bridge(chat_id)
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
        return {"name": chat_id, "type": "dm"}

    def set_reaction_handler(
        self, handler: Optional[callable]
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

    def _resolve_bridge(self, chat_id: str) -> str:
        """Determine which bridge a chat_id belongs to (defaults to first).

        The bridge-target separator is ``~``: a chat_id of the form
        ``<bridge>~<target>`` routes to that bridge if its prefix is
        registered. ``~`` was chosen so it does not collide with any target
        format (email, phone, chat_id) or the platform separator ``:`` used
        by the cron scheduler.
        """
        if "~" in chat_id:
            prefix, _, _ = chat_id.partition("~")
            if prefix in self._host._bridges:
                return prefix
        return self._host._bridges[0] if self._host._bridges else "default"

    def _resolve_bridge_or_none(self, chat_id: str) -> str | None:
        """Resolve the bridge for a chat_id, or ``None`` if not routable.

        Unlike :meth:`_resolve_bridge`, this does NOT fall back to a default
        bridge. Returns the bridge only when the ``<bridge>~`` prefix is an
        actually registered bridge (routing fallback). The bridge-
        target separator is ``~``.
        """
        if "~" in chat_id:
            prefix, _, _ = chat_id.partition("~")
            if prefix in self._host._bridges:
                return prefix
        # Bare chat_id without a registered bridge prefix is unroutable
        if not self._host._bridges:
            return None
        # A bare target with no '~' and exactly one bridge → route to it
        if "~" not in chat_id and len(self._host._bridges) == 1:
            return self._host._bridges[0]
        return None

    def _is_user_allowed(self, bridge: str, user_id: str) -> bool:
        """Authorization check for a sender on a given bridge.

        Delegates to the per-bridge ``BridgeConfig.is_user_allowed`` so the
        allow-list semantics match what the gateway framework uses for
        normal messages. If no ``BridgeConfig`` is registered for this
        bridge yet (e.g. the registry was reconciled out-of-band), fall
        back to a temporary ``BridgeConfig`` built from the global extra
        dict so the test-suite and ad-hoc setups without a manifest still
        honour ``allow_all`` / ``allowed_users``.

        This is intentionally separate from the framework authz that runs
        inside ``handle_message``: ``/unified`` commands are dispatched
        *before* ``handle_message`` (Z.1733) and have outbound side effects
        (identity-claim sends a code to an arbitrary target; protokoll
        writes artifacts). They must be gated at the dispatch point, not
        rely on the framework gate that never runs for them.
        """
        bc = self._host._bridge_configs.get(bridge) if bridge else None
        if bc is None:
            bc = BridgeConfig(bridge or "", self._host._extra)
        return bc.is_user_allowed(user_id)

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

