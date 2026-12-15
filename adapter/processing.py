"""Bridge Adapter — Hermes Gateway Platform Plugin.

Polls JSON files from inbox/ directories (written by external services),
dispatches them as MessageEvents to the Gateway, and writes outgoing
messages as JSON files to outbox/ directories.

Attachments are stored in a shared media/ directory under the bridge dir,
so both adapter and wrapper use consistent relative paths.

Directory structure::

    <bridge_dir>/
    ├── inbox/<bridge>/       ← written by external service, read by adapter
    ├── outbox/<bridge>/      ← written by adapter, read by external service
    ├── status/<bridge>/      ← written by external service, read by adapter
    └── media/
        ├── <bridge>/incoming/  ← incoming attachments (wrapper → adapter)
        └── <bridge>/outgoing/  ← outgoing attachments (adapter → wrapper)
"""



import asyncio
import json
import logging
import os
import time
import uuid
from pathlib import Path
from typing import Optional
from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import BasePlatformAdapter, MessageEvent, MessageType
from gateway.session import SessionSource
from .config import (
    A2A_AGENT_SERVICE,
    BridgeConfig,
    BridgeManifest,
    DEFAULT_POLL_INTERVAL,
    MAX_MESSAGE_LENGTH,
    REGISTRY_DIR_NAME,
    _mkdir_private,
    _now_iso,
    _qualified_user_id,
    _safe_manifest_field,
    read_manifest,
)




# Pinned channel: the split modules share the former flat-module
# logger name so log records keep the ``adapter`` identity.
logger = logging.getLogger("adapter")



# Pipeline sentinel: /unified commands are handled inside the gate
# phase; the _process_incoming caller returns None without a receipt
# for them.
_UNIFIED_CMD_HANDLED = object()


from .ingress import IngressMixin
from .buffers import BuffersMixin
from .unified import UnifiedMixin
from .delivery import DeliveryMixin



def _adaptive_snapshot(st: dict) -> dict:
    """Deep-enough copy of an adaptive state dict for a persist-failure
    rollback (buffer lists and scalar knobs)."""
    snap = {}
    for k, v in st.items():
        if isinstance(v, list):
            snap[k] = [dict(e) if isinstance(e, dict) else e for e in v]
        elif isinstance(v, dict):
            snap[k] = dict(v)
        else:
            snap[k] = v
    return snap

def _adaptive_restore(st: dict, snap: dict) -> None:
    """Restore an adaptive state dict from a snapshot (RAM == disk again)."""
    st.clear()
    for k, v in snap.items():
        if isinstance(v, list):
            st[k] = [dict(e) if isinstance(e, dict) else e for e in v]
        elif isinstance(v, dict):
            st[k] = dict(v)
        else:
            st[k] = v

class BridgeAdapter(IngressMixin, BuffersMixin, UnifiedMixin, DeliveryMixin, BasePlatformAdapter):
    """Gateway platform adapter that polls JSON files from a bridge directory.

    Directory structure::

        <bridge_dir>/
        ├── inbox/<bridge>/       ← written by external service, read by adapter
        ├── outbox/<bridge>/      ← written by adapter, read by external service
        ├── status/<bridge>/      ← written by external service, read by adapter
        └── media/
            ├── <bridge>/incoming/  ← incoming attachments
            └── <bridge>/outgoing/  ← outgoing attachments

    Attachment paths in JSON are **relative** to ``<bridge_dir>``. Both the
    adapter and the wrapper resolve them to absolute paths when reading.
    """

    SUPPORTS_MESSAGE_EDITING = False
    MAX_MESSAGE_LENGTH = MAX_MESSAGE_LENGTH
    splits_long_messages = True

    # Identity-claim confirm: a wrong-code counter that invalidates the
    # claim after N attempts (review finding 2026-08-10 — brute-force guard).
    IDENTITY_CONFIRM_MAX_ATTEMPTS = 5

    def __init__(self, config: PlatformConfig):
        platform = Platform("bridge-adapter")
        super().__init__(config, platform)
        self.platform = platform
        extra = config.extra or {}
        self._extra = extra

        # Bridge directory
        bridge_dir = (
            extra.get("bridge_dir")
            or os.getenv("BRIDGE_DIR", "")
        ).strip()
        self._bridge_dir = Path(bridge_dir) if bridge_dir else None

        # Polling interval (global default)
        try:
            self._poll_interval = float(
                extra.get("poll_interval")
                or os.getenv("BRIDGE_POLL_INTERVAL", str(DEFAULT_POLL_INTERVAL))
            )
        except (ValueError, TypeError):
            self._poll_interval = DEFAULT_POLL_INTERVAL

        # Bridges to monitor (populated dynamically from registry/)
        self._bridges: list[str] = list(extra.get("bridges", []) or [])
        self._bridge_configs: dict[str, BridgeConfig] = {}
        self._manifests: dict[str, BridgeManifest] = {}

        # Registry directory (single source of truth for bridge identity)
        self._registry_dir = (
            self._bridge_dir / REGISTRY_DIR_NAME if self._bridge_dir else None
        )

        # Internal state
        self._poll_task: asyncio.Task | None = None
        self._cleanup_task: asyncio.Task | None = None
        self._status_task: asyncio.Task | None = None
        self._registry_task: asyncio.Task | None = None
        self._buffer_flush_task: asyncio.Task | None = None
        self._running = False
        self._seen_files: set[str] = set()
        self._parse_failures: dict[str, int] = {}  # quarantine counter
        self._reaction_handler: Optional[callable] = None

        # Unified threads : {name → thread dict} loaded from disk.
        self._unified_threads: dict[str, dict] = {}

        # Reply map : gateway_msg_id → {bridge, local_msg_id}.
        # Lets reply chains resolve across bridges (the gateway msg id is
        # bridge-agnostic, the local id is bridge-specific).
        self._reply_map: dict[str, dict] = {}

        # Inbound dedup : {bridge~local_id → {ts}} of dispatched ids.
        self._dedup_map: dict[str, dict] = {}

        # Identity map : canonical person → [alias, ...]. Maps a
        # bridge-local user_id to a canonical identity so the same person
        # appearing on two bridges is treated as one member.
        self._identity_map: dict[str, list] = {}

        # Active thread per canonical person : {person → thread_name}.
        # Set by ``/unified switch <name>``; the inbound mapper falls back
        # to it so a user's messages route to their active thread even when
        # ``_find_unified_for_member`` finds no membership match.
        self._active_threads: dict[str, str] = {}

        # Paused unified threads : {person → {thread_name}}. Set by
        # ``/unified exit`` to stop routing a member chat into its unified
        # thread (the user stays a member but writes a normal DM with the
        # agent). Cleared by ``/unified switch`` / ``join``.
        self._paused_threads: dict[str, set[str]] = {}

        # Pending identity claims : {claim_id → {code, source, target,
        # expires}}. A ``/unified identity claim <bridge>~<target>`` creates an
        # entry and sends a code to the target bridge; ``/unified identity
        # confirm <code>`` from the target merges the two identities.
        self._pending_claims: dict[str, dict] = {}

        # Display names per canonical person : {person → display_name}.
        # Set by ``/unified set username <name>``; the status command shows it
        # alongside the person's addresses.
        self._usernames: dict[str, str] = {}

        # Agent handle : the handle the agent uses in unified threads.
        # Defaults to "hermes"; configurable via config.extra["agent_handle"]
        # or BRIDGE_AGENT_HANDLE. Shown in relay messages and the routing
        # context so the agent has one consistent identity across bridges.
        self._agent_handle = (
            extra.get("agent_handle")
            or os.getenv("BRIDGE_AGENT_HANDLE", "hermes")
        ).strip() or "hermes"

    # ── Lifecycle ────────────────────────────────────────────────────

    async def connect(self, **kwargs) -> bool:
        """Start polling inbox directories.

        Bridges are discovered from ``registry/<name>.yaml`` manifests —
        presence = registered, ``rm`` = unregistered. An initial
        :meth:`_reconcile_registry` runs synchronously so the first poll
        cycle sees all registered bridges, then a background
        :meth:`_registry_loop` picks up manifests added/removed at runtime.
        Returns ``False`` if no bridge directory exists or no bridges are
        registered yet (the latter is not fatal in itself, but there is
        nothing to poll).
        """
        if not self._bridge_dir or not self._bridge_dir.exists():
            logger.error("Bridge directory does not exist: %s", self._bridge_dir)
            return False

        self._ensure_media_dirs()

        # Registry-based discovery (replaces the old one-shot inbox scan).
        self._reconcile_registry_sync()

        # Load persisted unified threads  so the inbound mapper and
        # multicast sender see the same view across restarts.
        self._load_unified_threads()

        # Load the reply map  so cross-bridge reply chains resolve
        # across restarts.
        self._load_reply_map()

        # Load the inbound dedup map  so a crash between dispatch
        # and unlink can't re-dispatch a wrapper-id-carrying message
        # across a restart.
        self._load_dedup_map()

        # Load the identity map  so member dedup works across
        # restarts.
        self._load_identity_map()

        # Load the active_thread map  so /unified switch persists
        # across restarts.
        self._load_active_threads()

        # Load paused threads  so /unified exit persists across
        # restarts.
        self._load_paused_threads()

        # Load pending identity claims  so an in-flight challenge-
        # response survives an adapter restart.
        self._load_pending_claims()

        # Load usernames  so /unified set username persists across
        # restarts.
        self._load_usernames()

        # Whether or not any bridges are registered yet, the adapter boots
        # and the registry loop keeps watching for manifests to appear at
        # runtime. Zero bridges now is NOT a failure — the new registry
        # design is "wait for manifests", not a one-shot scan.
        self._running = True
        self._registry_task = asyncio.create_task(self._registry_loop())
        self._poll_task = asyncio.create_task(self._poll_loop())
        self._cleanup_task = asyncio.create_task(self._cleanup_loop())
        self._status_task = asyncio.create_task(self._status_loop())
        # ONE flush task for all adaptive buffers (merged from
        # the silent flush loop and the a2a flush loop; since it
        # sweeps the silent-mode threads only — the a2a digest runs in
        # the wrapper's own engine).
        self._buffer_flush_task = asyncio.create_task(self._buffer_flush_loop())
        self._mark_connected()

        if not self._bridges:
            logger.warning(
                "No bridges registered in %s — adapter running, waiting for manifests",
                self._registry_dir,
            )
        else:
            logger.info(
                "Bridge adapter connected — %d bridge(s) from registry, polling %s every %.1fs",
                len(self._bridges),
                self._bridge_dir,
                self._poll_interval,
            )
        return True

    async def disconnect(self) -> None:
        """Stop polling and cleanup tasks."""
        self._running = False
        for task in (
            self._poll_task,
            self._cleanup_task,
            self._status_task,
            self._registry_task,
            self._buffer_flush_task,
        ):
            if task:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._poll_task = None
        self._cleanup_task = None
        self._status_task = None
        self._registry_task = None
        self._buffer_flush_task = None
        self._mark_disconnected()
        logger.info("Bridge adapter disconnected")

    async def _process_incoming(
        self, bridge: str, data: dict, filepath: Path
    ) -> dict | None:
        """Funnel wrapper: two-phase dedupe ledger completion.

        On any non-exception completion the pending pre-stamped key
        promotes to confirmed (handled: turn, deliberate drop or internal
        command); an exception releases the pending key so the retry
        re-stamps it (at-least-once across the crash).
        """
        try:
            receipt = await self._process_incoming_impl(bridge, data, filepath)
        except asyncio.CancelledError:
            self._release_pending_dedupe_key(self._active_pending_key)
            self._active_pending_key = None
            self._release_dispatched_ids()
            self._rearm_entry_flush()
            raise
        except Exception:
            self._release_pending_dedupe_key(self._active_pending_key)
            self._active_pending_key = None
            self._release_dispatched_ids()
            self._rearm_entry_flush()
            raise
        self._promote_dedupe_key(self._active_pending_key)
        self._active_pending_key = None
        self._confirm_dispatched_ids()
        ctx = self._entry_flush_context
        if ctx and isinstance(receipt, dict) and not receipt.get(
                "delivered_to_agent", True):
            # a deterministic drop consumed the assembled bundle AFTER the
            # flush emptied the buffer — re-arm instead of losing it
            self._rearm_entry_flush()
            return receipt
        if ctx:
            # the flush delivered: mark the batch as handed off (the durable
            # point of no return), then remove its record
            self._journal_mark_delivered(ctx.get("bid"))
            self._journal_pop(ctx.get("bid"))
        self._entry_flush_context = None
        return receipt

    async def _process_incoming_impl(
        self, bridge: str, data: dict, filepath: Path
    ) -> dict | None:
        """Parse an inbox JSON file and dispatch as MessageEvent or reaction.

        Returns the deliver receipt for message paths —
        ``{"delivered_to_agent": bool, "drop_reason": str | None}`` — or
        ``None`` for reactions and ``/unified`` commands (their own ack
        semantics, no receipt).

        Inbound pipeline (module split, phase A): the former monolithic
        body lives on byte-identical in the named ``_pi_*`` phase methods
        right below. Each phase returns either a terminal receipt (the
        caller returns it unchanged), the ``_UNIFIED_CMD_HANDLED``
        sentinel, or its outputs threaded forward — dispatch contract
        (unlinks, receipts, ledger stamps, relay order) is unchanged.
        """
        # Check for reaction events
        if data.get("type") == "reaction":
            await self._process_reaction(bridge, data, filepath)
            return None

        # Validate required fields
        sender = data.get("sender", "")
        text = data.get("text", "")
        chat = data.get("chat", {})
        chat_id = chat.get("id", "") or sender
        chat_type = chat.get("type", "direct")
        chat_name = chat.get("name")

        # Phase: missing-sender gate (receipt + unlink — the row cannot
        # be acted on, so leaving it would re-poll forever).
        receipt = self._pi_missing_sender(bridge, data, filepath)
        if receipt:
            return receipt

        # Phase: dedupe gates — keyed mirror copies first (the loop
        # breaker), then wrapper-id duplicates; first-sighting keys are
        # recorded here (crash-safe once-only for mirrored traffic).
        receipt, inbound_dedupe_key = self._pi_dedupe_gates(bridge, data, filepath)
        if receipt:
            return receipt

        # Phase: manifest-declared echo rules (drop-only narrowing).
        receipt, text = self._pi_apply_inbound_rules_gate(
            bridge, data, filepath, text,
        )
        if receipt:
            return receipt

        # Phase: /unified commands are adapter commands with outbound
        # side effects — gated on the qualified sender id, never seen by
        # the agent. Truthy sentinel = handled, return without receipt.
        if await self._pi_unified_command_gate(bridge, data, filepath, text):
            return None

        # ── Stable gateway message_id ───────────────────────────
        # The framework does not auto-assign a message_id for plugin-emitted
        # events (only in the text-debounce path), so ``event.message_id``
        # would stay ``None`` and the reply map would be keyed by a throwaway
        # uuid4 that no later ``reply_to`` can ever match. We mint a stable,
        # per-inbound-message id and set it on the event below (so
        # ``_reply_anchor_for_event(event)`` returns it) and register the
        # reply map under that same value.
        # Minted BEFORE the unified mapping so the relay can stamp a
        # dedupe_key derived from it into every mirror copy .
        gateway_msg_id = str(uuid.uuid4())
        # Receipt identity: set by the unified branch when a mirror key is
        # minted/propagated; plain non-thread messages carry no key.
        receipt_key = ""

        # Build session source. The session chat_id MUST be the routable
        # address (<bridge>~<target>,) so the gateway can route a
        # session reply back to the bridge. The raw identity stays as the
        # chat_name for display.
        thread_id = data.get("thread_id") or data.get("thread_root")

        # Unified thread mapping : if {bridge}:{chat_id} is a member of
        # a unified thread, map the session onto the shared virtual thread so
        # all members share one agent session (chat_type="thread",
        # chat_id="unified~<name>", thread_id=<name>). Replies go to
        # unified~<name>.
        #
        # CRITICAL: the session chat_id MUST be the routable address
        # "unified~<name>", NOT the bare "unified" slot. When the agent
        # replies *through the session* (not by explicitly addressing
        # unified~<name>), the gateway sends to the session chat_id. If that
        # is "unified", _resolve_bridge_or_none finds no "~" prefix and the
        # reply fails with "bridge prefix unknown". Using "unified~<name>"
        # triggers the multicast branch in send(). All members map to the
        # same "unified~<name>", so the shared session is preserved.
        unified_name = self._pi_resolve_unified_target(bridge, sender, chat_id)

        if unified_name:
            source, routing_ctx, receipt_key, text, terminal = \
                await self._pi_unified_phase(
                    bridge, data, sender, text, unified_name,
                    gateway_msg_id, inbound_dedupe_key, filepath,
                )
            if terminal:
                return terminal
        else:
            source, routing_ctx = self._pi_direct_phase(
                bridge, data, sender, chat_id, chat_type, chat_name, thread_id,
            )

        effective_text = f"{text}\n\n[{routing_ctx}]" if text else f"[{routing_ctx}]"

        # manifest agent_instructions ride ONLY on the normal
        # per-bridge path — unified threads are exempt (Ronny 2026-12-08):
        # in a unified thread the agent speaks as one member, and a
        # per-message operation-mode banner would skew member behavior.
        # unified_name was fully resolved (incl. pause/active-switch) well
        # above the routing_ctx branches, so checking it here covers both
        # footer variants.
        if not unified_name:
            instr_line = self._agent_instructions_footer(bridge)
            if instr_line:
                effective_text = f"{effective_text}\n{instr_line}"

        event = self._pi_build_event(
            bridge, data, effective_text, source, gateway_msg_id,
        )

        # Phase: group mention gate (drops silent group traffic AFTER the
        # event exists but BEFORE any turn — mirrors the is_user_allowed
        # path which also unlinks).
        receipt = self._pi_group_mention_gate(
            bridge, data, filepath, text, chat_type,
        )
        if receipt:
            return receipt

        # Phase: pre-stamp the wrapper-local id BEFORE dispatch (a crash
        # between here and the unlink must read as duplicate, not replay).
        local_mid = data.get("id") or data.get("message_id") or ""
        self._record_dispatched_id(bridge, local_mid)
        if local_mid:
            self._active_pending_ids.add(f"{bridge}~{local_mid}")

        await self.handle_message(event)

        # Remove processed file
        self._unlink_inbox_file(filepath)

        # The event passed every adapter-level gate and was handed to the
        # gateway framework for an agent turn.
        return self._write_delivery_receipt(
            bridge, data, filepath, delivered=True, reason=None,
            dedupe_key=receipt_key,
        )

    # ── Inbound pipeline phases ──────────────────────────────────────
    # Extracted, byte-identical bodies of the former monolithic
    # _process_incoming (module split, phase A). The ``_pi_*`` prefix
    # marks pipeline-internal helpers; the dispatch contract (unlinks,
    # receipts, ledger stamps, relay order) is unchanged.

    def _pi_missing_sender(
        self, bridge: str, data: dict, filepath: Path
    ) -> dict | None:
        """Terminal when the row carries no ``sender`` (unlink + receipt)."""
        sender = data.get("sender", "")
        if not sender:
            logger.warning("Inbox message missing 'sender', skipping %s", filepath)
            # Unlink AND report: leaving the file in place would re-poll
            # it forever (the row has no sender identity to act on) and
            # re-emit a receipt on every restart sweep.
            self._unlink_inbox_file(filepath)
            return self._write_delivery_receipt(
                bridge, data, filepath, delivered=False,
                reason="missing_sender",
            )
        return None

    def _pi_dedupe_gates(
        self, bridge: str, data: dict, filepath: Path
    ) -> tuple:
        """Keyed mirror-copy gate, then wrapper-id duplicate gate.

        Returns ``(terminal_receipt_or_None, inbound_dedupe_key)``; the
        first-sighting key is recorded as PENDING here — the poll loop
        promotes it to confirmed when the pipeline completed, so a crash
        between pre-stamp and turn retries the file (two-phase ledger).
        """
        # drop a mirrored copy whose dedupe_key is already in the
        # persisted ledger BEFORE any turn, relay or command parsing (the
        # loop-breaking gate; transport ids are fresh per hop and cannot
        # catch re-id-ing wrapper chains). A first-sighting key is recorded
        # as pending immediately; the poll loop promotes it once the file
        # finished without an exception — crash-safety now falls on the
        # two-phase ledger instead of silently consuming the message.
        inbound_dedupe_key = self._inbound_dedupe_key(data)
        self._active_pending_key = inbound_dedupe_key or None
        if self._is_seen_dedupe_key(inbound_dedupe_key):
            logger.info(
                "Mirror copy suppressed: dedupe_key=%s bridge=%s",
                inbound_dedupe_key, bridge,
            )
            self._unlink_inbox_file(filepath)
            receipt = self._write_delivery_receipt(
                bridge, data, filepath, delivered=False,
                reason="dedupe_key_seen", dedupe_key=inbound_dedupe_key,
            )
            return receipt, inbound_dedupe_key
        if inbound_dedupe_key:
            self._record_dedupe_key(inbound_dedupe_key)

        # drop wrapper-id duplicates before any dispatch (a crash
        # between dispatch and unlink, or a wrapper retry, must not send
        # the same message to the agent twice). Id-less messages stay
        # at-least-once as documented.
        if self._is_duplicate(bridge, data):
            logger.info(
                "Duplicate inbound message suppressed: %s %s",
                bridge, data.get("id") or data.get("message_id"),
            )
            self._unlink_inbox_file(filepath)
            receipt = self._write_delivery_receipt(
                bridge, data, filepath, delivered=False,
                reason="duplicate_id",
            )
            return receipt, inbound_dedupe_key
        return None, inbound_dedupe_key

    def _pi_apply_inbound_rules_gate(
        self, bridge: str, data: dict, filepath: Path, text: str
    ) -> tuple:
        """Manifest echo rules (drop-only). Returns ``(terminal, text)``."""
        # ── inbound_rules echo hook : manifest-declared, drop-only ──
        # The echo copy mechanism (, observed on live relay traffic 2026-11-01)
        # is generic now: the wrapper declares its own echo policy in the
        # manifest. The rules can only NARROW what reaches the core (drop
        # echo copies / ack turns / the wrapper's own echoes). There is no
        # authorization rule and there never will be one here: grant rights
        # stay operator-owned at the core gates. A manifest without rules
        # behaves exactly like before. Sits BEFORE the /unified handling so
        # dropped echoes never enter thread bookkeeping.
        drop_reason, text = self._apply_inbound_rules(bridge, data, text)
        if drop_reason:
            self._unlink_inbox_file(filepath)
            logger.info(
                "Dropped by inbound_rules (reason=%s, bridge '%s'): %s",
                drop_reason, bridge, filepath,
            )
            receipt = self._write_delivery_receipt(
                bridge, data, filepath, delivered=False,
                reason=drop_reason,
            )
            return receipt, text
        return None, text

    async def _pi_unified_command_gate(
        self, bridge: str, data: dict, filepath: Path, text: str
    ):
        """Intercept ``/unified`` (and ``/u``) commands.

        Returns the ``_UNIFIED_CMD_HANDLED`` sentinel when the message
        was a command (handled here — the caller returns ``None`` with
        no receipt), ``None`` to continue the normal pipeline.
        """
        # /unified commands : treat as adapter command, not a normal
        # message. Parsed and dispatched here so they never reach the agent.
        # Alias: /u <sub> is shorthand for /unified <sub> .
        stripped = text.strip()
        if stripped.startswith("/unified") or stripped.startswith("/u "):
            # the handler parses from ``data["text"]`` — feed it the
            # marker-stripped effective text, not the raw row copy
            data = dict(data)
            data["text"] = stripped
            if stripped.startswith("/u "):
                # normalize /u c Team1 → /unified create Team1
                # (subcommand aliases: c→create, j→join, l→leave, x→exit,
                # m→mode, s→switch, st→status, me→members, d→send)
                alias_text = stripped[3:].strip()
                parts2 = alias_text.split()
                sub = parts2[0] if parts2 else "help"
                sub_aliases = {
                    "c": "create", "j": "join", "l": "leave", "x": "exit",
                    "m": "mode", "s": "switch", "st": "status",
                    "me": "members", "d": "send", "h": "help", "?": "help",
                }
                mapped = sub_aliases.get(sub, sub)
                rest = " ".join(parts2[1:]) if len(parts2) > 1 else ""
                text = f"/unified {mapped} {rest}".strip()
                data = dict(data)
                data["text"] = text
            # /unified commands have OUTBOUND side effects
            # (identity claim sends a code to an arbitrary target; protokoll
            # writes artifacts). Unlike plain messages (the DM pairing flow
            # must reach the gateway before any authz decision — see the
            # comment below), these commands must NEVER run for an
            # unauthorized sender: they would let an unapproved user push
            # outbound traffic to any target. Gate here, before dispatch.
            # the gate compares the QUALIFIED sender id (same-exact
            # semantics as the core gateway gate) so ``<bridge>~<sender>``
            # entries only authorize their own bridge.
            sender_id = data.get("sender", "")
            if not self._is_user_allowed(bridge, _qualified_user_id(bridge, sender_id)):
                logger.warning(
                    "Rejecting /unified command from unauthorized sender %s "
                    "(bridge=%s)", sender_id, bridge,
                )
                self._unlink_inbox_file(filepath)
                return _UNIFIED_CMD_HANDLED
            await self._handle_unified_command(bridge, data, filepath)
            return _UNIFIED_CMD_HANDLED
        return None

    def _pi_resolve_unified_target(
        self, bridge: str, sender: str, chat_id: str
    ) -> str | None:
        """Unified-thread name for ``{bridge}:{chat_id}`` (pause/switch-aware)."""
        unified_name = self._find_unified_for_member(bridge, chat_id)
        # if the user exited (paused) this thread, do NOT route the
        # message into the unified thread — they stay a member but write a
        # normal DM with the agent (own session, not the shared one). The
        # membership lookup above would still match, so we skip it here.
        if unified_name:
            person_for_pause = self._resolve_identity(bridge, sender)
            if person_for_pause in self._paused_threads and \
               unified_name in self._paused_threads[person_for_pause]:
                unified_name = None
        if not unified_name:
            # if the user has an active thread, map onto it. This
            # covers the case where the user is a member via a different
            # bridge/address (or joined then switched) — the membership
            # lookup above misses, but the user's explicit "switch" tells
            # us where they want their messages to go.
            person = self._resolve_identity(bridge, sender)
            active = self._active_threads.get(person)
            if active and active in self._unified_threads:
                unified_name = active
        return unified_name

    async def _pi_unified_phase(
        self, bridge: str, data: dict, sender: str, text: str,
        unified_name: str, gateway_msg_id: str, inbound_dedupe_key: str,
        filepath: Path,
    ) -> tuple:
        """Unified-thread dispatch (source build, relay, mode gates).

        Returns ``(source, routing_ctx, receipt_key, text, terminal)``
        where ``terminal`` is a receipt when a deterministic mode
        (reactive/off/silent-buffered/protokoll/adaptive-buffered)
        consumed the message, else ``None``; ``text`` may carry the
        silent-flush bundle override.
        """
        thread = self._unified_threads[unified_name]
        n_members = len(thread.get("members", {}))
        # The thread's mode dispatches every member message  — read
        # it once here; the deterministic branches below AND the
        # adaptive-digest participant branch depend on it.
        mode = thread.get("mode", "participant")
        unified_chat_id = f"unified~{unified_name}"
        # The user's unified handle  is used for BOTH the session
        # user_name (the [display-name] prefix the gateway shows) AND the
        # routing context. The thread is decoupled from raw bridge
        # identities — the sender's display name is the unified handle,
        # not the talk/imsg sender_name.
        from_handle = self._resolve_unified_handle(bridge, sender)
        display_handle = from_handle[len("unified~"):] if from_handle.startswith("unified~") else from_handle
        source = SessionSource(
            platform=Platform("bridge-adapter"),
            chat_id=unified_chat_id,
            chat_name=unified_name,
            chat_type="thread",
            user_id=_qualified_user_id(bridge, sender),
            user_name=display_handle,
            thread_id=unified_name,
        )
        # Routing context for the AGENT (what it sees on an inbound
        # message). Names the unified handle AND the source bridge so the
        # agent knows where the message came from: "Message from <display name>
        # over talk~, unified thread 'Team1', reply to unified~Team1".
        routing_ctx = (
            f"Message from {display_handle} over {bridge}~, "
            f"unified thread '{unified_name}', "
            f"reply to unified~{unified_name}"
        )
        # Message relay : mirror the message to the other member
        # bridges so all participants see the full conversation. Runs in
        # ALL modes — the mode controls how the AGENT reacts, not whether
        # the humans see the message. Placed BEFORE the adaptive buffer
        # check so the humans see the message immediately even while the
        # agent is digesting. The agent still gets the original below.
        # Use the user's unified handle  so the relay shows the display name
        # not the raw bridge identity. Strip the "unified~" prefix for
        # display — in a unified thread everything is unified, so
        # "[display name]" reads cleaner than "[unified~<display name>]".
        relay_name = self._resolve_unified_handle(bridge, sender)
        if relay_name.startswith("unified~"):
            relay_name = relay_name[len("unified~"):]
        # the logical message identity for this dispatch. A
        # first-sighting copy that already carries a dedupe_key (a hop
        # of a mirrored message) propagates ITS key so every further
        # hop stays the same logical message; a fresh inbound mints one
        # from its gateway_msg_id. Every mirror copy carries it — and
        # the ledger saw/notes it, so a later loop-back hop is dropped.
        mirror_key = inbound_dedupe_key or self._mint_dedupe_key(gateway_msg_id)
        receipt_key = mirror_key
        await self._relay_to_other_members(
            unified_name, bridge, relay_name, text, dedupe_key=mirror_key,
        )
        # Unified thread modes : the thread's ``mode`` field controls
        # the dispatch behavior of all member messages. ``participant`` (the
        # default) falls through to the normal dispatch path below — the
        # agent decides whether to reply. The other three modes are
        # deterministic, enforced here BEFORE the gateway sees the message.
        # (The call site only enters this phase with a truthy unified_name,
        # so no per-branch presence guard is needed.)
        if mode == "reactive" and not self._is_mentioned(text, bridge):
            # Mention-gating like a group chat: drop the message and the
            # inbox file so it isn't re-seen.
            self._unlink_inbox_file(filepath)
            terminal = self._write_delivery_receipt(
                bridge, data, filepath, delivered=False,
                reason="mode_reactive_no_mention",
            )
            return source, routing_ctx, receipt_key, text, terminal
        if mode == "off":
            # Off: the agent gets nothing — no context, no turn. Drop
            # the message and the inbox file. (Distinct from `silent`,
            # which is the mute switch: the agent reads along via digest
            # but never replies.)
            self._unlink_inbox_file(filepath)
            terminal = self._write_delivery_receipt(
                bridge, data, filepath, delivered=False,
                reason="mode_off",
            )
            return source, routing_ctx, receipt_key, text, terminal
        if mode == "silent":
            # Silent (mute switch): the agent reads along but never
            # replies. EVERY message is collected into a per-thread
            # buffer and flushed periodically (digest_interval) as one
            # bundled turn, so the agent keeps context without
            # responding. Unlike the adaptive digest (which only bundles
            # under high frequency), silent always buffers — it's a mute
            # switch, not a load-shedder. (Distinct from `off`, which
            # drops messages entirely.)
            # silent mode runs on the ONE generic buffer
            # machine (trigger="always", marker marks each flushed
            # bundle read-only). Unauthorized traffic is never
            # buffered (machine-wide rule, v2.0.1): it falls through
            # to the normal path where the core gate decides.
            sender_qualified = _qualified_user_id(bridge, sender)
            if not self._is_user_allowed(bridge, sender_qualified):
                logger.info(
                    "silent digest: unauthorized sender %s on %s — skipping "
                    "buffer (falls through to the gateway gate)", sender, bridge,
                )
            else:
                st = self._adaptive_state(unified_name)
                _mid_probe = str(data.get("id") or data.get("message_id") or "")
                if _mid_probe and any(
                        e.get("mid") == _mid_probe for e in (st.get("buffer") or [])):
                    self._record_dispatched_id(bridge, _mid_probe)
                    self._promote_dispatched_id(f"{bridge}~{_mid_probe}")
                    self._unlink_inbox_file(filepath)
                    terminal = self._write_delivery_receipt(
                        bridge, data, filepath, delivered=False,
                        reason="already_buffered",
                    )
                    return source, routing_ctx, receipt_key, text, terminal
                pre = _adaptive_snapshot(st)
                act, detail = self._buffer_note(
                    st, sender, text, self._buffer_profile_always(bridge),
                    peer=unified_name, mid=_mid_probe,
                )
                bid = None
                if act == "flush":
                    # Journal BEFORE the persist (round-8 review): a crash
                    # leaves either disk-old-buffer (save not happened) or
                    # an empty state + journal entry — the restart replay
                    # merges both without duplication. A failed write blocks
                    # the commit (rollback + raise, round-9 review).
                    bid = self._journal_flush(
                        unified_name,
                        [dict(e) for e in (pre.get("buffer") or [])],
                        float(self._buffer_profile_always(bridge)["digest_window"]),
                        bridge,
                    )
                    if bid is None:
                        _adaptive_restore(st, pre)
                        raise RuntimeError(
                            "flush journal write failed — buffered batch "
                            "stays in state for retry")
                if not self._save_unified_threads():
                    # Persist failed: acking a buffered message whose only
                    # copy lives in RAM would consume the row — and falling
                    # through would dispatch the RAW text, breaking the
                    # silent read-only contract. Roll the state back to the
                    # disk truth and RAISE: the poll loop un-sees the row
                    # and retries once the disk heals (round-8 review).
                    _adaptive_restore(st, pre)
                    self._journal_pop(bid)
                    logger.warning(
                        "unified state persist failed — %r stays un-buffered "
                        "(row saved for retry)", unified_name,
                    )
                    raise RuntimeError(
                        f"unified state persist failed ({unified_name}) — "
                        "row stays for retry")
                if act == "buffer":
                    # Crash-safety: the stable id must be recorded
                    # BEFORE the row is unlinked. The save + unlink
                    # pair below is not transactional — a crash
                    # between the two would re-poll the same row
                    # after restart and buffer it a second time.
                    # Recording the id first turns that re-poll into
                    # a duplicate drop instead of a double turn.
                    _mid = str(data.get("id") or data.get("message_id") or "")
                    self._record_dispatched_id(bridge, _mid)
                    # the buffered copy is DURABLE once this save succeeded
                    # — confirm immediately so a crash between the save and
                    # the unlink reads as a duplicate, not a double-buffer
                    if _mid:
                        self._promote_dispatched_id(f"{bridge}~{_mid}")
                    self._unlink_inbox_file(filepath)
                    # Silence-guard: buffered, no turn yet.
                    terminal = self._write_delivery_receipt(
                        bridge, data, filepath, delivered=False,
                        reason="silent_buffered",
                    )
                    return source, routing_ctx, receipt_key, text, terminal
                # Flush-on-entry: the bundle (including THIS message
                # and the read-only marker) rides the current
                # message's dispatch = ONE turn.
                # Re-arm context: the PREVIOUS buffer content only — the
                # current row's own retry re-delivers its text (no double
                # counting, round-8 review); the journal carries it.
                self._entry_flush_context = {
                    "name": unified_name,
                    "bid": bid,
                    "entries": [dict(e) for e in (pre.get("buffer") or [])],
                    "window": float(self._buffer_profile_always(bridge)["digest_window"]),
                }
                text = detail
            # Fall through to dispatch (the agent reads the digest but
            # is instructed not to reply).
        if mode == "protokoll":
            # Protocol mode: collect the message into the live session
            # (if one is open) instead of dispatching it. If no session
            # is open, fall through to normal dispatch so a stray
            # mode=protokoll without /unified protokoll open doesn't
            # silently swallow messages.
            prot = self._unified_threads[unified_name].get("protokoll")
            if prot is not None:
                _mid = str(data.get("id") or data.get("message_id") or "")
                if _mid and any(
                        m.get("mid") == _mid for m in prot.get("messages") or []):
                    # already collected (crash between save and unlink) —
                    # confirm + drop, never double-log
                    self._record_dispatched_id(bridge, _mid)
                    self._promote_dispatched_id(f"{bridge}~{_mid}")
                    self._unlink_inbox_file(filepath)
                    terminal = self._write_delivery_receipt(
                        bridge, data, filepath, delivered=False,
                        reason="protokoll_collected",
                    )
                    return source, routing_ctx, receipt_key, text, terminal
                pre_messages = list(prot.get("messages") or [])
                prot["messages"].append({
                    "ts": _now_iso(),
                    "sender": sender,
                    "sender_name": data.get("sender_name") or sender,
                    "text": text,
                    "mid": _mid,
                })
                if not self._save_unified_threads():
                    # failed persist rolls the in-RAM append back + raise
                    # so the poll loop un-sees the row for a retry — the
                    # state stays clean for the retry (round-9 review)
                    prot["messages"] = pre_messages
                    raise RuntimeError(
                        f"protokoll state persist failed ({unified_name}) — "
                        "row stays for retry")
                self._record_dispatched_id(bridge, _mid)
                # the collected entry is durable — confirm immediately
                if _mid:
                    self._promote_dispatched_id(f"{bridge}~{_mid}")
                self._unlink_inbox_file(filepath)
                terminal = self._write_delivery_receipt(
                    bridge, data, filepath, delivered=False,
                    reason="protokoll_collected",
                )
                return source, routing_ctx, receipt_key, text, terminal

        # Adaptive digest : if the thread is in ``digesting`` state,
        # buffer the message instead of dispatching. Only applies in
        # participant mode — the agent decides whether to reply. The other
        # modes (reactive/silent/protokoll) are deterministic and handled
        # above, so they're unaffected by adaptive bundling.
        #
        # When ``digest_until`` has elapsed, the buffer is flushed as one
        # bundled turn (a single MessageEvent whose text is a ``[System: N
        # messages from M users]`` header followed by the buffered lines).
        # The current message joins the bundle so the flush isn't a
        # separate turn.
        #
        # this runs on the ONE generic buffer machine
        # (trigger="frequency"). Unauthorized traffic is never buffered
        # (machine-wide rule, v2.0.1): it falls through to the normal
        # path where the gateway gate decides.
        if mode == "participant":
            sender_qualified = _qualified_user_id(bridge, sender)
            if not self._is_user_allowed(bridge, sender_qualified):
                logger.info(
                    "adaptive digest: unauthorized sender %s on %s — skipping "
                    "buffer (falls through to the gateway gate)", sender, bridge,
                )
            else:
                st = self._adaptive_state(unified_name)
                _mid_probe = str(data.get("id") or data.get("message_id") or "")
                if _mid_probe and any(
                        e.get("mid") == _mid_probe for e in (st.get("buffer") or [])):
                    self._record_dispatched_id(bridge, _mid_probe)
                    self._promote_dispatched_id(f"{bridge}~{_mid_probe}")
                    self._unlink_inbox_file(filepath)
                    terminal = self._write_delivery_receipt(
                        bridge, data, filepath, delivered=False,
                        reason="already_buffered",
                    )
                    return source, routing_ctx, receipt_key, text, terminal
                pre = _adaptive_snapshot(st)
                act, detail = self._buffer_note(
                    st, sender, text, self._buffer_profile_frequency(bridge),
                    peer=unified_name, mid=_mid_probe,
                )
                bid = None
                if act == "flush":
                    # durable pending batch BEFORE the (emptying) persist:
                    # crash windows resolve through the replay/merge rules.
                    # A FAILED journal write blocks the commit (rollback +
                    # raise) — saving the emptied state without its journal
                    # would strand the batch on a crash (round-9 review).
                    bid = self._journal_flush(
                        unified_name,
                        [dict(e) for e in (pre.get("buffer") or [])],
                        float(self._buffer_profile_frequency(bridge)["digest_window"]),
                        bridge,
                    )
                    if bid is None:
                        _adaptive_restore(st, pre)
                        raise RuntimeError(
                            "flush journal write failed — buffered batch "
                            "stays in state for retry")
                saved_ok = self._save_unified_threads()
                if not saved_ok:
                    # Persist failed: acking here would consume the row
                    # while only the in-memory copy exists. Roll the state
                    # back to the disk truth and dispatch the row normally.
                    # The disk state was never modified, so the journaled
                    # batch is redundant evidence — drop it instead of
                    # stranding it until the next restart.
                    _adaptive_restore(st, pre)
                    if bid:
                        self._journal_pop(bid)
                    logger.warning(
                        "unified state persist failed — %r falls through "
                        "to a normal dispatch instead of buffering",
                        unified_name,
                    )
                    return source, routing_ctx, receipt_key, text, None
                if act == "flush":
                    # Flush-on-entry: the bundle (including THIS
                    # message) rides the current dispatch = ONE turn.
                    # Swap the message text for the bundle and let the
                    # normal dispatch path build the event + routing ctx.
                    # Failure re-arm: the flushed OLD buffer goes into the
                    # funnel's recovery context AND the journal — the
                    # current row's own retry re-delivers its text (no
                    # double counting, round-8 review).
                    self._entry_flush_context = {
                        "name": unified_name,
                        "bid": bid,
                        "entries": [dict(e) for e in (pre.get("buffer") or [])],
                        "window": float(self._buffer_profile_frequency(bridge)["digest_window"]),
                    }
                    text = detail
                elif act == "buffer":
                    # "flip": the message opened the window (threshold
                    # met); "wait"/"cool": the window was already open
                    # (deferred — cooldown or unelapsed window).
                    reason = (
                        "adaptive_frequency_buffered"
                        if detail == "flip"
                        else "adaptive_digest_buffered"
                    )
                    # Crash-safety: same pre-stamp as the silent path —
                    # record the stable id BEFORE the unlink so a crash
                    # between the save and the unlink turns the restart
                    # re-poll into a duplicate drop, not a double buffer.
                    _mid = str(data.get("id") or data.get("message_id") or "")
                    self._record_dispatched_id(bridge, _mid)
                    # the buffered state is durable (save checked above) —
                    # confirm now so a crash before the unlink drops the
                    # re-poll instead of double-buffering
                    if _mid:
                        self._promote_dispatched_id(f"{bridge}~{_mid}")
                    self._unlink_inbox_file(filepath)
                    terminal = self._write_delivery_receipt(
                        bridge, data, filepath, delivered=False,
                        reason=reason,
                    )
                    return source, routing_ctx, receipt_key, text, terminal
                # act == "dispatch": fall through to the normal path.
        return source, routing_ctx, receipt_key, text, None

    def _pi_direct_phase(
        self, bridge: str, data: dict, sender: str, chat_id: str,
        chat_type: str, chat_name: str, thread_id: str,
    ) -> tuple:
        """Normal per-bridge session source + routing ctx. Returns both."""
        routable_chat_id = f"{bridge}~{chat_id}"
        source = SessionSource(
            platform=Platform("bridge-adapter"),
            chat_id=routable_chat_id,
            chat_name=chat_name or chat_id,
            chat_type=chat_type,
            user_id=_qualified_user_id(bridge, sender),
            user_name=data.get("sender_name") or sender,
            thread_id=thread_id,
        )

        # Append a compact routing context line so the agent knows exactly
        # which bridge this message came from and where to reply. This is
        # stable for the duration of the message (no prompt-cache invalidation),
        # and lets the agent address replies as <bridge>~<target> without
        # digging into raw_message. (Bridge-target separator is ``~`` —.)
        routing_ctx = f"Message from {sender}, bridge {bridge}, reply to {routable_chat_id}"
        if data.get("reply_to"):
            routing_ctx += f" (reply_to {data.get('reply_to')})"
        return source, routing_ctx

    def _pi_build_event(
        self, bridge: str, data: dict, effective_text: str, source,
        gateway_msg_id: str,
    ):
        """Message type, media resolution, event build + reply-map entry."""
        # Determine message type
        attachments = data.get("attachments", [])
        if attachments:
            att_type = attachments[0].get("type", "document")
            if att_type == "image":
                msg_type = MessageType.PHOTO
            elif att_type == "video":
                msg_type = MessageType.VIDEO
            elif att_type == "audio":
                msg_type = MessageType.AUDIO
            elif att_type == "sticker":
                msg_type = MessageType.STICKER
            else:
                msg_type = MessageType.DOCUMENT
        else:
            msg_type = MessageType.TEXT

        # Resolve attachment paths
        media_urls = []
        media_types = []
        for att in attachments:
            raw_path = att.get("url") or att.get("path", "")
            if raw_path:
                abs_path = self._resolve_media_path(raw_path)
                if abs_path and abs_path.exists():
                    media_urls.append(str(abs_path))
                    media_types.append(att.get("type", "document"))
                else:
                    logger.warning(
                        "Attachment not found: %s (resolved: %s)", raw_path, abs_path
                    )

        # ── Stable gateway message_id ───────────────────────────
        # ``gateway_msg_id`` was minted above (before the unified mapping)
        # so the relay below could stamp ``metadata.dedupe_key`` — a hash of
        # it — into every mirror copy . The event carries the SAME
        # id, so ``_reply_anchor_for_event(event)`` returns it and the reply
        # map is registered under that same value.

        # retained: agent-to-agent transports (service match, not the
        # echo rules — shaping and transport semantics are separate concerns)
        # keep reply_expected=False so intentional silence stays legitimate.
        manifest_t = self._manifests.get(bridge)
        agent_transport = bool(
            manifest_t and getattr(manifest_t, "service", None) == A2A_AGENT_SERVICE
        )

        event = MessageEvent(
            text=effective_text,
            message_type=msg_type,
            source=source,
            raw_message=data,
            media_urls=media_urls,
            media_types=media_types,
            reply_to_message_id=data.get("reply_to"),
            message_id=gateway_msg_id,
            # agent-to-agent transports — intentional silence
            # (NO_REPLY) is legitimate; the peer's loop guard handles absent
            # replies. Without this the gateway rejects the silence marker
            # and sends an auto notice, which the a2a-service echoes back
            # (loop fuel).
            reply_expected=False if agent_transport else None,
        )

        # Register the gateway_msg_id → {bridge, local_msg_id} mapping so
        # cross-bridge reply chains resolve . The key is the SAME
        # gateway_msg_id set on the event above, so a downstream
        # ``reply_to=event.message_id`` resolves to the bridge-local id.
        local_id = data.get("id") or data.get("message_id") or ""
        if local_id:
            # stamp the entry with ``ts`` so _save_reply_map can
            # prune entries older than REPLY_MAP_TTL (the map would otherwise
            # grow unbounded — each inbound appends, each save rewrites all).
            self._reply_map[gateway_msg_id] = {
                "bridge": bridge, "local_msg_id": local_id, "ts": time.time(),
            }
            self._save_reply_map()
        return event

    def _pi_group_mention_gate(
        self, bridge: str, data: dict, filepath: Path, text: str,
        chat_type: str,
    ) -> dict | None:
        """Terminal receipt when non-direct and not mentioned."""
        # Mention gating for group chats
        if chat_type != "direct" and not self._is_mentioned(text, bridge):
            logger.debug("Not mentioned in group chat, skipping: %s", filepath)
            # Remove the file so it isn't re-seen forever. _seen_files already
            # marks it, so without the unlink a dropped group message stays in
            # the inbox AND in _seen_files → never processed again until the
            # gateway restarts (the "needs a restart" bug). Mirror the
            # is_user_allowed path which also unlinks.
            self._unlink_inbox_file(filepath)
            return self._write_delivery_receipt(
                bridge, data, filepath, delivered=False,
                reason="group_no_mention",
            )
        return None


# ── Plugin Registration ──────────────────────────────────────────────


def _build_adapter(config):
    return BridgeAdapter(config)


def check_requirements() -> bool:
    return bool(os.getenv("BRIDGE_DIR"))


def validate_config(config) -> bool:
    extra = getattr(config, "extra", {}) or {}
    return bool(extra.get("bridge_dir") or os.getenv("BRIDGE_DIR"))


def _resolve_bridge_dir(pconfig) -> Path | None:
    """Resolve the bridge directory from a PlatformConfig or env."""
    extra = getattr(pconfig, "extra", {}) or {}
    bridge_dir = extra.get("bridge_dir") or os.getenv("BRIDGE_DIR", "").strip()
    return Path(bridge_dir) if bridge_dir else None


async def _standalone_send(pconfig, chat_id, message, thread_id=None,
                           media_files=None, force_document=False) -> dict:
    """Out-of-process cron delivery for the bridge adapter.

    Implements the ``standalone_sender_fn`` contract so ``deliver=bridge-adapter``
    cron jobs can write to the outbox even when the cron process runs separately
    from the gateway (no live adapter). Mirrors ``BridgeAdapter._write_outbox``:
    parses ``<bridge>~<target>``, validates the target against the bridge's
    ``target_format``, and writes a JSON file to ``outbox/<bridge>/``.

    Returns a dict with ``success``/``error`` per the framework contract.
    """
    if not chat_id:
        return {"error": "bridge standalone send: empty chat_id"}

    bridge_dir = _resolve_bridge_dir(pconfig)
    if bridge_dir is None:
        return {"error": "bridge standalone send: BRIDGE_DIR not configured"}

    # Parse <bridge>~<target> ( separator).
    if "~" in chat_id:
        bridge, _, target = chat_id.partition("~")
    else:
        bridge, target = chat_id, chat_id

    # The bridge half constructs filesystem paths below (the
    # manifest lookup and the outbox dir) — validate it with the same
    # validator family the manifest loader uses for manifest names
    # so a crafted chat_id cannot traverse outside the bridge dir.
    try:
        bridge = _safe_manifest_field(bridge, "name")
    except ValueError as e:
        return {"error": f"bridge standalone send: invalid bridge name: {e}"}

    # Validate the target against the bridge's declared target_format.
    manifest = None
    manifest_path = bridge_dir / "registry" / f"{bridge}.yaml"
    try:
        if manifest_path.exists():
            manifest = read_manifest(manifest_path)
    except Exception:
        manifest = None
    if manifest is not None and not manifest.accepts_target(target):
        formats = ", ".join(manifest.target_format) or "any"
        return {
            "error": (
                f"Target '{target}' does not match bridge '{bridge}' "
                f"target_format ({formats}). Address as <bridge>~<target>."
            )
        }

    # Write the outbox JSON (same shape as _write_outbox).
    outbox_dir = bridge_dir / "outbox" / bridge
    try:
        _mkdir_private(outbox_dir)  # owner-only, umask-independent
    except OSError as e:
        return {"error": f"bridge standalone send: cannot create outbox dir: {e}"}

    msg_id = str(uuid.uuid4())
    outbox = {
        "bridge": bridge,
        "id": f"out_{msg_id[:8]}",
        "target": target,
        "text": str(message),
        "attachments": [],
        "typing": False,
        "reply_to": None,
        "thread_id": thread_id,
        "metadata": {},
    }
    filepath = outbox_dir / f"{msg_id}.json"
    try:
        filepath.write_text(json.dumps(outbox, ensure_ascii=False, indent=2), "utf-8")
    except OSError as e:
        return {"error": f"bridge standalone send: write failed: {e}"}
    return {"success": True, "platform": "bridge-adapter", "chat_id": chat_id,
            "message_id": outbox["id"]}


def env_enablement_fn() -> dict | None:
    """Seed PlatformConfig.extra from env vars before adapter construction."""
    bridge_dir = os.getenv("BRIDGE_DIR", "").strip()
    if not bridge_dir:
        return None
    extra = {"bridge_dir": bridge_dir}
    poll_interval = os.getenv("BRIDGE_POLL_INTERVAL", "").strip()
    if poll_interval:
        extra["poll_interval"] = poll_interval
    return extra


def register(ctx):
    """Plugin entry point — called by the Hermes plugin system."""
    ctx.register_platform(
        name="bridge-adapter",
        label="Bridge Adapter",
        adapter_factory=_build_adapter,
        check_fn=check_requirements,
        validate_config=validate_config,
        env_enablement_fn=env_enablement_fn,
        required_env=["BRIDGE_DIR"],
        install_hint="Set BRIDGE_DIR to a directory with inbox/ outbox/ status/ subdirs",
        allowed_users_env="BRIDGE_ALLOWED_USERS",
        allow_all_env="BRIDGE_ALLOW_ALL_USERS",
        cron_deliver_env_var="BRIDGE_HOME_CHANNEL",
        # Out-of-process cron delivery. Without this hook, deliver=bridge-adapter
        # cron jobs fail with "No live adapter" when cron runs separately from
        # the gateway .
        standalone_sender_fn=_standalone_send,
        max_message_length=MAX_MESSAGE_LENGTH,
        emoji="🔌",
        platform_hint=(
            "You are on a generic text-messaging platform via the Bridge Adapter. "
            "Bridges (imsg, Matrix, Telegram, Talk, ...) self-register as YAML "
            "manifests in <bridge_dir>/registry/. To see which bridges are "
            "registered and their accepted target formats, read those manifest "
            "files (e.g. registry/imsg.yaml has target_format). To send a "
            "message, address the target as <bridge>~<target>, e.g. "
            "imsg~user@example.com for iMessage. Match the target to "
            "the bridge's target_format (email / phone / chat_id). "
            "In unified threads you are a participant, not a bot. Reply only "
            "when you have something to contribute (a question directed at you, "
            "relevant info, a correction, concrete value). When you have "
            "nothing to contribute, reply with NO_REPLY — it is suppressed and "
            "you stay silent."
        ),
    )

