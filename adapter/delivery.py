"""Delivery mixin: receipts, reply map, outbox writes, reactions.

Carries the DeliveryMixin methods: delivery receipts, reply map,
``_atomic_write_json``, agent instructions footer, send family,
reaction/status handling, cleanup + media and bridge helpers.
Pure mixin — state stays in ``BridgeAdapter.__init__``.
"""



import asyncio
import hashlib
import json
import logging
import os
import re
import shutil
import time
import uuid
from pathlib import Path
from typing import Optional
from gateway.platforms.base import SendResult
from .config import (
    BridgeConfig,
    CLEANUP_INTERVAL,
    DEFAULT_MENTION_PATTERNS,
    MEDIA_CLEANUP_MAX_AGE,
    OUTBOX_CLEANUP_MAX_AGE,
    STATUS_POLL_INTERVAL,
    _WARNED_BAD_PATTERNS,
    _mkdir_private,
    _now_iso,
    _parse_list_option,
)




# Pinned channel: the split modules share the former flat-module
# logger name so log records keep the ``adapter`` identity.
logger = logging.getLogger("adapter")

class DeliveryMixin:
    # ── Reply map ────────────────────────────────────────────────────────

    # Entries older than the TTL are pruned on save so the map
    # doesn't grow unbounded (each inbound appends, each save rewrites the
    # whole file → O(n²) over time). A hard cap drops the oldest entries
    # if the map still exceeds CAP after pruning (second safety net).
    REPLY_MAP_TTL = 7 * 86400  # 7 days
    REPLY_MAP_CAP = 5000

    # ── Deliver receipts ─────────────────────────────────────────────
    #
    # Every inbound MESSAGE path either dispatches a turn or drops. The
    # outcome is returned by ``_process_incoming`` and appended to
    # ``delivery_receipts/<bridge>.jsonl`` so the wrapper side can read
    # back what happened to a message: regular turn →
    # ``delivered_to_agent: true`` (``drop_reason`` null); every adapter-
    # level drop → ``false`` plus a ``drop_reason``.
    #
    # Receipt reasons: dedupe_key_seen | duplicate_id |
    # missing_sender | mode_reactive_no_mention | mode_off |
    # silent_buffered | protokoll_collected |
    # adaptive_digest_buffered | adaptive_frequency_buffered |
    # group_no_mention. Reactions and /unified commands have their own
    # reply/ack semantics → no receipt (documented, returns None).
    # (a2a_digest_buffered is gone with the core-side a2a
    # digest — the wrapper coalesces BEFORE the inbox write, so the core
    # sees only single-message or bundle files and always receipts the
    # generic outcome.)
    DELIVERY_RECEIPT_CAP = 500

    def delivery_receipts_path(self, bridge: str) -> Path:
        """Path to the per-bridge delivery receipt JSONL file."""
        return (
            self._bridge_dir / "delivery_receipts" / f"{bridge}.jsonl"
            if self._bridge_dir else Path()
        )

    def _write_delivery_receipt(
        self, bridge: str, data: dict, filepath: Path, *,
        delivered: bool, reason: str | None = None,
        dedupe_key: str = "",
    ) -> dict:
        """Append one receipt line to ``delivery_receipts/<bridge>.jsonl``.

        Best-effort (a receipt failure must never break dispatch) and
        bounded (keeps the last ``DELIVERY_RECEIPT_CAP`` lines). Returns
        the receipt dict — this is the Task-Result shape the wrapper side
        (and callers of ``_process_incoming``) see.
        """
        receipt = {
            "ts": _now_iso(),
            "bridge": bridge,
            "file": filepath.name,
            "message_id": data.get("id") or data.get("message_id") or "",
            "dedupe_key": dedupe_key or self._inbound_dedupe_key(data),
            "delivered_to_agent": bool(delivered),
            "drop_reason": reason,
        }
        p = self.delivery_receipts_path(bridge)
        if p:
            lines: list[str] = []
            try:
                if p.exists():
                    lines = p.read_text("utf-8").splitlines()
            except OSError:
                lines = []
            lines.append(json.dumps(receipt, ensure_ascii=False))
            del lines[:-self.DELIVERY_RECEIPT_CAP]
            try:
                _mkdir_private(p.parent)  # S-F3: owner-only, umask-independent
                tmp = p.with_suffix(".jsonl.tmp")
                tmp.write_text(
                    "\n".join(lines) + "\n", encoding="utf-8")
                os.replace(tmp, p)
            except OSError as e:
                logger.warning(
                    "Delivery receipt write failed for %s: %s", p, e)
        return receipt

    def _reply_map_path(self) -> Path:
        """Path to the ``reply_map.json`` persistence file."""
        return self._bridge_dir / "reply_map.json" if self._bridge_dir else Path()

    def _load_reply_map(self) -> None:
        """Load the gateway→local reply map from ``reply_map.json`` (best-effort).

        Missing or unreadable files reset ``_reply_map`` to an empty dict
        so the adapter keeps running instead of crashing on a bad file.
        """
        self._reply_map = {}
        p = self._reply_map_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
            if isinstance(data, dict):
                self._reply_map = data
        except (json.JSONDecodeError, OSError) as e:
            logger.warning("Bad reply_map.json: %s", e)

    def _save_reply_map(self) -> None:
        """Persist the reply map to ``reply_map.json`` (atomic write).

        prune entries older than ``REPLY_MAP_TTL`` (default 7 days)
        so the map doesn't grow unbounded — each inbound appends an entry
        and each save rewrites the whole file, so an unbounded map is
        O(n²) over time. A hard cap (``REPLY_MAP_CAP``) drops the oldest
        entries if the map still exceeds the cap after pruning (defence
        in depth: a flood of inbound within the TTL can't exhaust memory).
        """
        p = self._reply_map_path()
        if not p:
            return
        now = time.time()
        ttl = self.REPLY_MAP_TTL
        # Prune entries older than the TTL. Entries without a ``ts``
        # stamp (legacy data written before the TTL prune) are kept as-is —
        # pruning them would silently drop pre-existing reply chains. New
        # inbound
        # registrations always stamp ``ts`` (see _process_incoming).
        pruned = {
            k: v for k, v in self._reply_map.items()
            if "ts" not in v or now - float(v.get("ts", 0)) < ttl
        }
        # Hard cap: if still over the limit, keep the newest CAP entries.
        cap = self.REPLY_MAP_CAP
        if len(pruned) > cap:
            kept = sorted(
                pruned.items(),
                key=lambda kv: float(kv[1].get("ts", 0)),
                reverse=True,
            )[:cap]
            pruned = dict(kept)
        self._reply_map = pruned
        self._atomic_write_json(p, self._reply_map)

    def _atomic_write_json(self, path: Path, data: dict) -> bool:
        """Write a JSON dict atomically: temp file + rename.

        ``os.replace`` is atomic on POSIX — a concurrent reader sees either
        the old or the new file, never a torn write. This guards the three
        mutating persistence files (unified_threads/reply_map/identity_map)
        against near-simultaneous writes from multiple bridges.

        The temp name includes a uuid component so two concurrent
        bridges writing the same persistence file never collide on a shared
        ``<path>.tmp`` path (the old predictable suffix meant a second write
        could ``os.replace`` over the first writer's temp, or the losing
        writer could unlink the winner's temp in its error path).

        Returns ``True`` on success, ``False`` when the write failed (the
        error is logged, not raised — callers that ignore the return keep
        the fail-soft behavior; ``_write_outbox`` checks it to avoid
        reporting delivery success for a row that was never written).
        """
        tmp = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
        try:
            tmp.write_text(
                json.dumps(data, ensure_ascii=False, indent=2), "utf-8"
            )
            os.replace(tmp, path)
            return True
        except OSError as e:
            logger.error("Failed to save %s: %s", path, e)
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
            return False

    def _resolve_reply_to(self, reply_to: str | None) -> str | None:
        """Resolve a gateway_msg_id reply_to to the bridge-local id.

        If ``reply_to`` is a known gateway_msg_id in the reply map, return
        the stored ``local_msg_id`` (the bridge-local message id the wrapper
        understands). Otherwise return ``reply_to`` unchanged so
        bridge-local reply chains still work transparently.
        """
        if reply_to and reply_to in self._reply_map:
            return self._reply_map[reply_to]["local_msg_id"]
        return reply_to

    def _agent_instructions_footer(self, bridge: str) -> str | None:
        """Labeled agent-instructions line from the manifest.

        Returns ``[Instructions (bridge <name>): line1 · line2]`` or None.
        Rides ONLY on the normal per-bridge dispatch footer (unified
        threads are exempt — operator decision 2026-12-08). Wrapper-owned
        context in the same trust class as the sender claim; no grant
        semantics.
        """
        manifest = self._manifests.get(bridge)
        lines = getattr(manifest, "agent_instructions", None) if manifest else None
        if not lines:
            return None
        return f"[Instructions (bridge {bridge}): " + " · ".join(lines) + "]"

    async def _process_reaction(
        self, bridge: str, data: dict, filepath: Path
    ) -> None:
        """Handle a reaction event from the inbox."""
        if not self._reaction_handler:
            logger.debug("No reaction handler set, skipping reaction")
            self._unlink_inbox_file(filepath)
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
            await self._reaction_handler(reaction_event)
        except Exception as e:
            logger.warning("Reaction handler failed: %s", e)

        self._unlink_inbox_file(filepath)

    # ── Sending ──────────────────────────────────────────────────────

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
            thread = self._unified_threads.get(name)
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
            resolved_reply_to = self._resolve_reply_to(reply_to)
            # Agent replies into a unified thread are prefixed with the
            # agent's handle so recipients see the handle, not an
            # anonymous message.
            agent_text = f"[{self._agent_handle}] {text}" if text else text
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
                    r = await self._write_outbox(
                        mb, f"{mb}~{mc}", text=agent_text, reply_to=resolved_reply_to,
                    )
                    results.append(r)
            ok = bool(results) and all(r.success for r in results)
            return SendResult(
                success=ok,
                message_id=",".join(r.message_id for r in results if r.message_id),
                error="" if ok else "one or more member sends failed",
            )

        bridge = self._resolve_bridge_or_none(chat_id)
        if bridge is None:
            return SendResult(
                success=False,
                message_id="",
                error=(
                    f"Target '{chat_id}' is not routable: bridge prefix "
                    f"unknown. Registered bridges: "
                    f"{', '.join(self._bridges) or '(none)'}. "
                    f"Address as <bridge>~<target>, e.g. imsg~user@example.com."
                ),
                error_kind="routing",
            )

        # Extract the target portion (after "<bridge>~") for format validation.
        # The ~ separator keeps the bridge prefix out of the target
        # so it can't mask an invalid target (e.g. a digit in the prefix
        # satisfying the ``phone`` digit check).
        target_part = chat_id.split("~", 1)[1] if "~" in chat_id else chat_id
        if not self._validate_target(bridge, target_part):
            manifest = self._manifests.get(bridge)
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
        resolved_reply_to = self._resolve_reply_to(reply_to)
        return await self._write_outbox(bridge, chat_id, text=text, reply_to=resolved_reply_to, thread_id=thread_id)

    async def send_typing(self, chat_id):
        """Write a typing indicator to the outbox."""
        bridge = self._resolve_bridge(chat_id)
        return await self._write_outbox(bridge, chat_id, typing=True)

    async def send_image(self, chat_id, image_url, caption=None, reply_to=None):
        """Write an image message to the outbox."""
        bridge = self._resolve_bridge(chat_id)
        out_id = str(uuid.uuid4())[:8]
        rel_path = self._copy_to_media_dir(bridge, image_url, out_id, "outgoing")
        if not rel_path:
            rel_path = image_url
        attachment = {
            "type": "image",
            "path": rel_path,
            "caption": caption or "",
        }
        resolved_reply_to = self._resolve_reply_to(reply_to)
        return await self._write_outbox(
            bridge, chat_id, text=caption or "", attachments=[attachment],
            reply_to=resolved_reply_to,
        )

    async def send_document(self, chat_id, path, caption=None, reply_to=None):
        """Write a document message to the outbox."""
        bridge = self._resolve_bridge(chat_id)
        out_id = str(uuid.uuid4())[:8]
        rel_path = self._copy_to_media_dir(bridge, path, out_id, "outgoing")
        if not rel_path:
            rel_path = path
        attachment = {
            "type": "document",
            "path": rel_path,
            "caption": caption or "",
        }
        resolved_reply_to = self._resolve_reply_to(reply_to)
        return await self._write_outbox(
            bridge, chat_id, text=caption or "", attachments=[attachment],
            reply_to=resolved_reply_to,
        )

    async def get_chat_info(self, chat_id):
        return {"name": chat_id, "type": "dm"}

    # ── Reaction handler registration ────────────────────────────────

    def set_reaction_handler(
        self, handler: Optional[callable]
    ) -> None:
        """Register a handler for reaction events from the inbox."""
        self._reaction_handler = handler

    # ── Status polling ──────────────────────────────────────────────

    async def _status_loop(self) -> None:
        """Periodically read status/ files and log bridge health."""
        while self._running:
            try:
                await self._poll_status()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.debug("Status poll error: %s", e)
            await asyncio.sleep(STATUS_POLL_INTERVAL)

    async def _poll_status(self) -> None:
        """Read status/<bridge>/ files and log health info."""
        for bridge in self._bridges:
            status_dir = self._bridge_dir / "status" / bridge
            if not status_dir.exists():
                continue
            try:
                for f in sorted(status_dir.glob("*.json")):
                    try:
                        data = json.loads(f.read_text("utf-8"))
                        connected = data.get("connected", False)
                        error = data.get("error")
                        if error:
                            logger.warning(
                                "Bridge '%s' reports error: %s", bridge, error
                            )
                        elif not connected:
                            logger.info("Bridge '%s' is disconnected", bridge)
                        else:
                            logger.debug(
                                "Bridge '%s' healthy (last_seen: %s)",
                                bridge, data.get("last_seen", "?"),
                            )
                    except (json.JSONDecodeError, OSError):
                        continue
            except OSError:
                continue

    # ── Cleanup ─────────────────────────────────────────────────────

    async def _cleanup_loop(self) -> None:
        """Periodically clean up old media and stale outbox files."""
        while self._running:
            try:
                await self._run_cleanup()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.debug("Cleanup error: %s", e)
            await asyncio.sleep(CLEANUP_INTERVAL)

    async def _run_cleanup(self) -> None:
        """Remove expired claims, old media and stale outbox files.

        The rglob/stat sweep over media/ and outbox/ is blocking I/O — it
        runs in a worker thread via ``asyncio.to_thread`` so the event loop
        is never stalled. The claim sweep itself is dict work on
        already-loaded state plus one atomic JSON write; keeping it in the
        coroutine preserves the exact ordering with concurrent
        ``_save_pending_claims()`` writers.
        """
        now = time.time()
        if not self._bridge_dir:
            return

        # Sweep expired pending identity claims. Previously expired
        # claims lingered in the dict (and pending_claims.json) until the
        # next confirm attempt happened to touch them; the periodic cleanup
        # purges them proactively so the persistence file does not grow with
        # dead entries.
        expired = [
            claim_id
            for claim_id, claim in self._pending_claims.items()
            if now > claim["expires"]
        ]
        if expired:
            for claim_id in expired:
                del self._pending_claims[claim_id]
            self._save_pending_claims()
            logger.debug("Purged %d expired identity claims", len(expired))

        await asyncio.to_thread(self._run_cleanup_sync)

    def _run_cleanup_sync(self) -> None:
        """Blocking part of the cleanup — runs in a worker thread.

        The rglob/stat/unlink sweep over media/ and outbox/ is identical to
        the former inline ``_run_cleanup`` body; it has no ordering
        dependency
        on the event loop, so running it in a worker thread is equivalent.
        """
        now = time.time()

        # Cleanup media/ files older than MEDIA_CLEANUP_MAX_AGE
        media_root = self._bridge_dir / "media"
        if media_root.exists():
            for f in media_root.rglob("*"):
                if f.is_file():
                    age = now - f.stat().st_mtime
                    if age > MEDIA_CLEANUP_MAX_AGE:
                        try:
                            f.unlink()
                            logger.debug("Cleaned up old media: %s", f)
                        except OSError:
                            pass

        # Cleanup stale outbox JSON files (no wrapper reading them)
        outbox_root = self._bridge_dir / "outbox"
        if outbox_root.exists():
            for f in outbox_root.rglob("*.json"):
                age = now - f.stat().st_mtime
                if age > OUTBOX_CLEANUP_MAX_AGE:
                    try:
                        f.unlink()
                        logger.debug("Cleaned up stale outbox: %s", f)
                    except OSError:
                        pass

    # ── Media helpers ────────────────────────────────────────────────

    def _ensure_media_dirs(self) -> None:
        """Create media/ subdirectory structure for all bridges."""
        if not self._bridge_dir:
            return
        for bridge in self._bridges:
            # S-F3: owner-only, umask-independent (re-tightens pre-existing
            # dirs created by older adapter versions).
            _mkdir_private(self._bridge_dir / "media" / bridge / "incoming")
            _mkdir_private(self._bridge_dir / "media" / bridge / "outgoing")

    def _resolve_media_path(self, raw_path: str) -> Path | None:
        """Resolve a (possibly relative) attachment path to an absolute path.

        Security: the resolved path is canonicalized and must stay
        under ``bridge_dir``. Absolute paths and ``../``-traversal that escape
        the bridge directory are rejected (return None) so a crafted
        ``attachments.path`` like ``../../etc/passwd`` cannot be read.
        """
        if not self._bridge_dir:
            return None
        bridge_root = self._bridge_dir.resolve()
        p = Path(raw_path)
        if p.is_absolute():
            resolved = p.resolve()
        else:
            resolved = (self._bridge_dir / raw_path).resolve()
        # Reject anything that escapes the bridge directory (traversal,
        # absolute path pointing elsewhere, symlink out of the tree).
        if not resolved.is_relative_to(bridge_root):
            logger.warning(
                "Rejecting attachment path outside bridge dir: %s (resolved: %s)",
                raw_path, resolved,
            )
            return None
        return resolved

    def _copy_to_media_dir(
        self, bridge: str, source_path: str, msg_id: str, direction: str
    ) -> str | None:
        """Copy a file to ``media/<bridge>/<direction>/<msg_id>-<filename>``.

        Returns the **relative** path (from bridge dir) on success, or None
        if the source file doesn't exist or can't be copied.

        Security: the source path is canonicalized and must stay under
        ``bridge_dir`` — a crafted ``source_path`` (e.g. from an outbox
        message) cannot copy arbitrary files from outside the bridge tree.
        """
        if not self._bridge_dir:
            return None
        bridge_root = self._bridge_dir.resolve()
        source = Path(source_path)
        if source.is_absolute():
            source_resolved = source.resolve()
        else:
            source_resolved = (self._bridge_dir / source_path).resolve()
        if not source_resolved.is_relative_to(bridge_root):
            logger.warning(
                "Rejecting copy source outside bridge dir: %s (resolved: %s)",
                source_path, source_resolved,
            )
            return None
        if not source_resolved.exists():
            logger.warning("Cannot copy attachment: %s does not exist", source_path)
            return None

        target_dir = self._bridge_dir / "media" / bridge / direction
        _mkdir_private(target_dir)  # S-F3: owner-only, umask-independent

        ext = source_resolved.suffix or ""
        target_name = f"{msg_id}-{source_resolved.stem}{ext}"
        target = target_dir / target_name

        try:
            shutil.copy2(str(source_resolved), str(target))
            rel = target.relative_to(self._bridge_dir)
            logger.debug("Copied attachment: %s → %s", source_resolved, target)
            return str(rel)
        except OSError as e:
            logger.error("Failed to copy attachment %s: %s", source_resolved, e)
            return None

    # ── Bridge helpers ───────────────────────────────────────────────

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
            if prefix in self._bridges:
                return prefix
        return self._bridges[0] if self._bridges else "default"

    def _resolve_bridge_or_none(self, chat_id: str) -> str | None:
        """Resolve the bridge for a chat_id, or ``None`` if not routable.

        Unlike :meth:`_resolve_bridge`, this does NOT fall back to a default
        bridge. Returns the bridge only when the ``<bridge>~`` prefix is an
        actually registered bridge (routing fallback). The bridge-
        target separator is ``~``.
        """
        if "~" in chat_id:
            prefix, _, _ = chat_id.partition("~")
            if prefix in self._bridges:
                return prefix
        # Bare chat_id without a registered bridge prefix is unroutable
        if not self._bridges:
            return None
        # A bare target with no '~' and exactly one bridge → route to it
        if "~" not in chat_id and len(self._bridges) == 1:
            return self._bridges[0]
        return None

    def _validate_target(self, bridge: str, target: str) -> bool:
        """Validate a target against a bridge's declared target_format.

        Permissive by design: if the bridge has no manifest or declares no
        ``target_format``, we accept anything (the full routing fallback —
        decides what happens when validation fails).
        """
        manifest = self._manifests.get(bridge)
        if manifest is None:
            return True  # unknown bridge → permissive
        return manifest.accepts_target(target)

    OUTBOX_ENTRY_FIELDS = frozenset({
        "bridge", "id", "target", "text", "attachments",
        "typing", "reply_to", "thread_id", "metadata",
    })

    OUTBOX_STAGED_SUFFIX = ".staged"

    def _outbox_idempotency_path(self, bridge: str,
                                 idempotency_key: str) -> Path:
        """Deterministic outbox path for one logical delivery."""
        digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
        return self._bridge_dir / "outbox" / bridge / f"relay-{digest}.json"

    def _outbox_staged_path(self, bridge: str,
                            idempotency_key: str) -> Path:
        """Deterministic STAGED path for one logical delivery.

        Deliberately NOT ``*.json``: wrappers scan ``*.json`` and the 1h
        cleanup only sweeps ``*.json``, so a staged entry is invisible to both
        until it is promoted atomically to the visible path.
        """
        digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()
        return (self._bridge_dir / "outbox" / bridge
                / f"relay-{digest}{self.OUTBOX_STAGED_SUFFIX}")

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
        outbox_dir = self._bridge_dir / "outbox" / bridge
        if idempotency_key:
            filepath = self._outbox_idempotency_path(bridge, idempotency_key)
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
        if set(data) != DeliveryMixin.OUTBOX_ENTRY_FIELDS:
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

    def _atomic_create_json(self, path: Path, data: dict) -> bool:
        """Atomically create ``path`` only if it does not exist yet.

        Writes the JSON into a unique temp file and hard-links it into
        place: a wrapper scanning ``*.json`` never sees a torn file, and
        a concurrent second writer hits ``FileExistsError`` instead of
        replacing the first entry. On ``FileExistsError`` the existing
        entry is validated against ``data``; a damaged or mismatching
        entry is fail-closed (``False``, never overwritten). Returns
        ``True`` only when the entry exists and matches.
        """
        tmp = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
        try:
            tmp.write_text(
                json.dumps(data, ensure_ascii=False, indent=2), "utf-8"
            )
            try:
                os.link(tmp, path)
            except FileExistsError:
                if not self._outbox_entry_matches(path, data):
                    logger.error(
                        "Existing outbox entry is damaged or mismatches the "
                        "expected delivery: %s", path)
                    return False
            return True
        except OSError as e:
            logger.error("Failed to create %s: %s", path, e)
            return False
        finally:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass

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
        outbox, filepath = self._build_outbox_entry(
            bridge, chat_id, text=text, attachments=attachments,
            typing=typing, reply_to=reply_to, thread_id=thread_id,
            metadata=metadata, idempotency_key=idempotency_key)
        outbox_dir = filepath.parent
        _mkdir_private(outbox_dir)  # S-F3: owner-only, umask-independent

        if idempotency_key:
            if staged:
                filepath = self._outbox_staged_path(bridge, idempotency_key)
            if filepath.exists():
                if self._outbox_entry_matches(filepath, outbox):
                    logger.debug("Outbox entry already present: %s", filepath)
                    return SendResult(success=True, message_id=outbox["id"])
                logger.error(
                    "Existing outbox entry is damaged or mismatches the "
                    "expected delivery: %s", filepath)
                return SendResult(
                    success=False, message_id="",
                    error=f"outbox entry mismatch: {filepath}")
            if not self._atomic_create_json(filepath, outbox):
                logger.error("Failed to write outbox %s", filepath)
                return SendResult(success=False, message_id="",
                                  error=f"outbox row not written: {filepath}")
            logger.debug("Wrote outbox: %s", filepath)
            return SendResult(success=True, message_id=outbox["id"])
        # Atomic write — a wrapper reading the outbox sees either the
        # old or the new file, never a torn write. The bool return is
        # the delivery verdict: a swallowed OSError must NOT read as a
        # delivered message (the row simply doesn't exist on disk).
        if not self._atomic_write_json(filepath, outbox):
            logger.error("Failed to write outbox %s", filepath)
            return SendResult(success=False, message_id="",
                              error=f"outbox row not written: {filepath}")
        logger.debug("Wrote outbox: %s", filepath)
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
        staged = self._outbox_staged_path(bridge, idempotency_key)
        expected, visible = self._build_outbox_entry(
            bridge, chat_id, text=text, metadata=metadata,
            idempotency_key=idempotency_key)
        _mkdir_private(visible.parent)
        if visible.exists():
            if not self._outbox_entry_matches(visible, expected):
                logger.error(
                    "Existing promoted outbox entry mismatches: %s", visible)
                return False
            try:
                staged.unlink(missing_ok=True)
            except OSError:
                pass
            return True
        if not staged.exists():
            return False
        if not self._outbox_entry_matches(staged, expected):
            logger.error("Staged outbox entry mismatches: %s", staged)
            return False
        try:
            os.replace(staged, visible)
        except OSError as e:
            # a concurrent promoter may have moved it already
            if visible.exists() and self._outbox_entry_matches(visible, expected):
                try:
                    staged.unlink(missing_ok=True)
                except OSError:
                    pass
                return True
            logger.error("Failed to promote staged outbox %s: %s", staged, e)
            return False
        return True

    def _is_mentioned(self, text: str, bridge: str = "") -> bool:
        """Check if the agent is mentioned, using bridge-specific patterns if available."""
        if not text:
            return False
        bc = self._bridge_configs.get(bridge) if bridge else None
        if bc and bc.mention_patterns:
            patterns = self._compile_mention_patterns(bc.mention_patterns)
        else:
            patterns = self._compile_mention_patterns(None)
        return any(p.search(text) for p in patterns)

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
        bc = self._bridge_configs.get(bridge) if bridge else None
        if bc is None:
            bc = BridgeConfig(bridge or "", self._extra)
        return bc.is_user_allowed(user_id)

    @staticmethod
    def _compile_mention_patterns(raw) -> list[re.Pattern]:
        if raw is None or not isinstance(raw, (str, list, tuple)):
            patterns = list(DEFAULT_MENTION_PATTERNS)
        else:
            patterns = _parse_list_option(raw)
        compiled = []
        for p in patterns:
            try:
                compiled.append(re.compile(p, re.IGNORECASE))
            except re.error as exc:
                # One bad pattern must not abort polling for every bridge.
                if p not in _WARNED_BAD_PATTERNS:
                    _WARNED_BAD_PATTERNS.add(p)
                    logger.warning("Ignoring invalid mention pattern %r: %s", p, exc)
        return compiled

