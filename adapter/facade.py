"""Facade module — BridgeAdapter: composition root, lifecycle and compat surface.

The adapter is assembled here from the domain modules. This class owns only
the base-platform lifecycle (connect/disconnect, task handles) and the thin
compatibility delegations for the private method surface the existing test
suite and legacy callers use. Behavior lives in the domain modules.
"""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Optional

from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import BasePlatformAdapter
from .config import (
    DEFAULT_POLL_INTERVAL,
    MAX_MESSAGE_LENGTH,
    REGISTRY_DIR_NAME,
    extra_or_scoped_env,
)
from .auth import Auth
from .buffers import BufferMachine, BufferService
from .commands import Commands
from .delivery import Receipts, ReplyMap
from .funnel import gateway_accepted
from .identity import Identity
from .ledger import Ledger
from .log import get_logger
from .media import Media
from .operator import Operator
from .pipeline import Pipeline
from .poll import Poller
from .protokoll import Protokoll
from .quarantine import Quarantine
from .infobox import Infobox
from .registry import Registry
from .router import Router
from .rules import Mentions, Rules
from .send import Outbox, SendService
from .standalone import Standalone
from .storage import JsonStore
from .unified import Relay, UnifiedService, UnifiedStore

_log = get_logger("facade")


class BridgeAdapter(BasePlatformAdapter):
    """Gateway platform adapter that polls JSON files from a bridge directory."""

    # A FIFO position alone cannot tell the poller whether to unlink the file.
    wait_for_gateway_admission = True
    SUPPORTS_MESSAGE_EDITING = False
    MAX_MESSAGE_LENGTH = MAX_MESSAGE_LENGTH
    splits_long_messages = True
    IDENTITY_CONFIRM_MAX_ATTEMPTS = 5
    DEDUP_TTL = 7 * 86400
    DEDUP_CAP = 5000
    DEDUP_KEY_PREFIX = 'dk~'
    DEDUP_PENDING_PREFIX = 'pk~'
    DEDUP_ID_PENDING_PREFIX = 'pi~'
    COMMAND_EXEC_PREFIX = 'cx~'
    REPLY_MAP_TTL = 7 * 86400
    REPLY_MAP_CAP = 5000
    DELIVERY_RECEIPT_CAP = 500
    OUTBOX_ENTRY_FIELDS = frozenset({'bridge', 'id', 'target', 'text', 'attachments', 'typing', 'reply_to', 'thread_id', 'metadata'})
    OUTBOX_STAGED_SUFFIX = '.staged'
    UNIFIED_MODES = ('participant', 'reactive', 'off', 'silent', 'protokoll')
    RELAY_PROGRESS_FILE = 'relay_progress.json'
    RELAY_HANDOFF_DIR = 'relay_handoff'
    RELAY_HANDOFF_MAX = 500
    RELAY_ROWLESS_RETENTION = 7 * 24 * 3600
    ADAPTIVE_WINDOW_30 = 30
    ADAPTIVE_WINDOW_60 = 60
    ADAPTIVE_THRESHOLD_30 = 3
    ADAPTIVE_THRESHOLD_60 = 5
    ADAPTIVE_DIGEST_INTERVAL = 60
    PARSE_FAILURE_LIMIT = 3
    ADAPTIVE_COOLDOWN = 10
    JOURNAL_WRITE_RETRIES = 3

    def __init__(self, config: PlatformConfig):
        platform = Platform("bridge-adapter")
        super().__init__(config, platform)
        self.platform = platform
        extra = config.extra or {}
        self._extra = extra

        # Bridge directory
        bridge_dir = extra_or_scoped_env(extra, "bridge_dir", "BRIDGE_DIR")
        self._bridge_dir = Path(bridge_dir) if bridge_dir else None

        # Polling interval (global default)
        try:
            self._poll_interval = float(extra_or_scoped_env(
                extra, "poll_interval", "BRIDGE_POLL_INTERVAL",
                str(DEFAULT_POLL_INTERVAL)))
        except (ValueError, TypeError):
            self._poll_interval = DEFAULT_POLL_INTERVAL

        # Bridges to monitor (populated dynamically from registry/)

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
        self._reaction_handler: Optional[callable] = None
        # Short in-flight gateway handoff window (holds_unadmitted_input).
        self._gateway_handoff_inflight = 0
        self._gateway_handoff_started = 0.0

        # Funnel transaction of the inbox row currently in the pipeline
        # (adapter/funnel.py). ONE object per call — the phases report
        # pending ledger stamps and the consumed flush batch into it, and
        # the funnel orders the disposition (spec §6).

        # Per-bid ownership over the dispatch await (spec §9.1): the RAM
        # claim registry ``bid → owner token`` of every journalled batch a
        # live attempt still owns. Deliberately NOT persisted — all durable
        # delivery evidence lives in the journal's mark and in the ledger.

        # Unified threads : {name → thread dict} loaded from disk.
        # W3 fail-closed marker: the state file on disk is unreadable or
        # corrupt. Its bytes are preserved and every write that would
        # mutate it is refused until an operator repairs or removes it.

        # Reply map : gateway_msg_id → {bridge, local_msg_id}.
        # Lets reply chains resolve across bridges (the gateway msg id is
        # bridge-agnostic, the local id is bridge-specific).

        # Inbound dedup : {bridge~local_id → {ts}} of dispatched ids.

        # Identity map : canonical person → [alias, ...]. Maps a
        # bridge-local user_id to a canonical identity so the same person
        # appearing on two bridges is treated as one member.

        # Active thread per canonical person : {person → thread_name}.
        # Set by ``/unified switch <name>``; the inbound mapper falls back
        # to it so a user's messages route to their active thread even when
        # ``_find_unified_for_member`` finds no membership match.

        # Paused unified threads : {person → {thread_name}}. Set by
        # ``/unified exit`` to stop routing a member chat into its unified
        # thread (the user stays a member but writes a normal DM with the
        # agent). Cleared by ``/unified switch`` / ``join``.

        # Pending identity claims : {claim_id → {code, source, target,
        # expires}}. A ``/unified identity claim <bridge>~<target>`` creates an
        # entry and sends a code to the target bridge; ``/unified identity
        # confirm <code>`` from the target merges the two identities.

        # Display names per canonical person : {person → display_name}.
        # Set by ``/unified set username <name>``; the status command shows it
        # alongside the person's addresses.

        # Agent handle : the handle the agent uses in unified threads.
        # Defaults to "hermes"; configurable via config.extra["agent_handle"]
        # or BRIDGE_AGENT_HANDLE. Shown in relay messages and the routing
        # context so the agent has one consistent identity across bridges.
        self._agent_handle = extra_or_scoped_env(
            extra, "agent_handle", "BRIDGE_AGENT_HANDLE", "hermes") or "hermes"

        # ── Module composition (each service owns its state) ────────
        self.store = JsonStore()
        self.registry = Registry(self, initial_bridges=list(extra.get("bridges", []) or []))
        self.poller = Poller(self)
        self.ledger = Ledger(self)
        self.rules = Rules(self)
        self.mentions = Mentions(self)
        self.receipts = Receipts(self)
        self.replymap = ReplyMap(self)
        self.outbox = Outbox(self)
        self.send_api = SendService(self)
        self.media = Media(self)
        self.unified_store = UnifiedStore(self)
        self.identity = Identity(self)
        self.relay = Relay(self)
        self.auth = Auth(self)
        self.operator = Operator(self)
        self.quarantine = Quarantine(self, operator=self.operator)
        self.infobox = Infobox(self, operator=self.operator)
        self.router = Router(self)
        self.commands = Commands(self)
        self.protokoll = Protokoll(self)
        self.buffers_machine = BufferMachine(self)
        self.buffers = BufferService(self)
        self.pipeline = Pipeline(self)
        self.unified_service = UnifiedService(
            self, store=self.unified_store, identity=self.identity,
            relay=self.relay, commands=self.commands,
            protokoll=self.protokoll)
        self.standalone = Standalone(self)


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
            _log.error("Bridge directory does not exist: %s", self._bridge_dir)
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
        self._invoke_host_hook("_mark_connected")

        if not self._bridges:
            _log.warning(
                "No bridges registered in %s — adapter running, waiting for manifests",
                self._registry_dir,
            )
        else:
            _log.info(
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
        self._invoke_host_hook("_mark_disconnected")
        _log.info("Bridge adapter disconnected")

    def _invoke_host_hook(self, name: str) -> None:
        """Call an optional host-base hook if the base class provides one.

        The gateway's platform base class may define lifecycle hooks such as
        ``_mark_connected`` / ``_mark_disconnected``. They are not part of
        this repository; a host without them (or a minimal test stub) must
        still boot and shut down. Guarding the call keeps the host-hook
        contract explicit without hard-requiring it.
        """
        hook = getattr(self, name, None)
        if callable(hook):
            hook()

    def _service(self, name, cls):
        """Lazily resolve a composed service (supports partially built adapters)."""
        svc = self.__dict__.get(name)
        if svc is None:
            svc = cls(self)
            self.__dict__[name] = svc
        return svc

    # ── Compatibility delegations (existing private call surface) ────

    def _dedup_map_path(self, *args, **kwargs):
        return self._service("ledger", Ledger)._dedup_map_path(*args, **kwargs)

    def _load_dedup_map(self, *args, **kwargs):
        return self._service("ledger", Ledger)._load_dedup_map(*args, **kwargs)

    @staticmethod
    def _ledger_doc_ok(*args, **kwargs):
        return Ledger._ledger_doc_ok(*args, **kwargs)

    def _record_dispatched_id(self, *args, **kwargs):
        return self._service("ledger", Ledger)._record_dispatched_id(*args, **kwargs)

    def _promote_dispatched_id(self, *args, **kwargs):
        return self._service("ledger", Ledger)._promote_dispatched_id(*args, **kwargs)

    def _record_seen_key(self, *args, **kwargs):
        return self._service("ledger", Ledger)._record_seen_key(*args, **kwargs)

    @staticmethod
    def _ledger_ts(*args, **kwargs):
        return Ledger._ledger_ts(*args, **kwargs)

    def _is_pending_key(self, *args, **kwargs):
        return self._service("ledger", Ledger)._is_pending_key(*args, **kwargs)

    def _is_command_marker(self, *args, **kwargs):
        return self._service("ledger", Ledger)._is_command_marker(*args, **kwargs)

    def _write_ledger(self, *args, **kwargs):
        return self._service("ledger", Ledger)._write_ledger(*args, **kwargs)

    def _is_duplicate(self, *args, **kwargs):
        return self._service("ledger", Ledger)._is_duplicate(*args, **kwargs)

    @staticmethod
    def _mint_dedupe_key(*args, **kwargs):
        return Ledger._mint_dedupe_key(*args, **kwargs)

    @staticmethod
    def _inbound_dedupe_key(*args, **kwargs):
        return Ledger._inbound_dedupe_key(*args, **kwargs)

    def _is_seen_dedupe_key(self, *args, **kwargs):
        return self._service("ledger", Ledger)._is_seen_dedupe_key(*args, **kwargs)

    def _command_exec_marker(self, *args, **kwargs):
        return self._service("ledger", Ledger)._command_exec_marker(*args, **kwargs)

    def _command_executed(self, *args, **kwargs):
        return self._service("ledger", Ledger)._command_executed(*args, **kwargs)

    def _mark_command_executed(self, *args, **kwargs):
        return self._service("ledger", Ledger)._mark_command_executed(*args, **kwargs)

    def _record_dedupe_key(self, *args, **kwargs):
        return self._service("ledger", Ledger)._record_dedupe_key(*args, **kwargs)

    def _promote_dedupe_key(self, *args, **kwargs):
        return self._service("ledger", Ledger)._promote_dedupe_key(*args, **kwargs)

    def _release_pending_dedupe_key(self, *args, **kwargs):
        return self._service("ledger", Ledger)._release_pending_dedupe_key(*args, **kwargs)

    def _release_dispatched_id(self, *args, **kwargs):
        return self._service("ledger", Ledger)._release_dispatched_id(*args, **kwargs)

    def _drop_pending(self, *args, **kwargs):
        return self._service("ledger", Ledger)._drop_pending(*args, **kwargs)

    def _warn_unreadable_state(self, *args, **kwargs):
        return self._service("ledger", Ledger)._warn_unreadable_state(*args, **kwargs)

    async def _registry_loop(self, *args, **kwargs):
        return await self._service("registry", Registry)._registry_loop(*args, **kwargs)

    async def _reconcile_registry(self, *args, **kwargs):
        return await self._service("registry", Registry)._reconcile_registry(*args, **kwargs)

    def _reconcile_registry_sync(self, *args, **kwargs):
        return self._service("registry", Registry)._reconcile_registry_sync(*args, **kwargs)

    def _register_bridge(self, *args, **kwargs):
        return self._service("registry", Registry)._register_bridge(*args, **kwargs)

    def _unregister_bridge(self, *args, **kwargs):
        return self._service("registry", Registry)._unregister_bridge(*args, **kwargs)

    async def _poll_loop(self, *args, **kwargs):
        return await self._service("poller", Poller)._poll_loop(*args, **kwargs)

    async def _poll_all(self, *args, **kwargs):
        return await self._service("poller", Poller)._poll_all(*args, **kwargs)

    def _unlink_inbox_file(self, *args, **kwargs):
        return self._service("poller", Poller)._unlink_inbox_file(*args, **kwargs)

    def _apply_inbound_rules(self, *args, **kwargs):
        return self._service("rules", Rules)._apply_inbound_rules(*args, **kwargs)

    def _is_mentioned(self, *args, **kwargs):
        return self._service("mentions", Mentions)._is_mentioned(*args, **kwargs)

    @staticmethod
    def _compile_mention_patterns(*args, **kwargs):
        return Mentions._compile_mention_patterns(*args, **kwargs)

    def delivery_receipts_path(self, *args, **kwargs):
        return self._service("receipts", Receipts).delivery_receipts_path(*args, **kwargs)

    def _write_delivery_receipt(self, *args, **kwargs):
        return self._service("receipts", Receipts)._write_delivery_receipt(*args, **kwargs)

    def _reply_map_path(self, *args, **kwargs):
        return self._service("replymap", ReplyMap)._reply_map_path(*args, **kwargs)

    def _load_reply_map(self, *args, **kwargs):
        return self._service("replymap", ReplyMap)._load_reply_map(*args, **kwargs)

    def _save_reply_map(self, *args, **kwargs):
        return self._service("replymap", ReplyMap)._save_reply_map(*args, **kwargs)

    def _resolve_reply_to(self, *args, **kwargs):
        return self._service("replymap", ReplyMap)._resolve_reply_to(*args, **kwargs)

    def _validate_target(self, *args, **kwargs):
        return self.router._validate_target(*args, **kwargs)

    def _outbox_idempotency_path(self, *args, **kwargs):
        return self._service("outbox", Outbox)._outbox_idempotency_path(*args, **kwargs)

    def _outbox_staged_path(self, *args, **kwargs):
        return self._service("outbox", Outbox)._outbox_staged_path(*args, **kwargs)

    def _build_outbox_entry(self, *args, **kwargs):
        return self._service("outbox", Outbox)._build_outbox_entry(*args, **kwargs)

    @staticmethod
    def _outbox_entry_matches(*args, **kwargs):
        return Outbox._outbox_entry_matches(*args, **kwargs)

    async def _write_outbox(self, *args, **kwargs):
        return await self._service("outbox", Outbox)._write_outbox(*args, **kwargs)

    def _promote_staged_outbox(self, *args, **kwargs):
        return self._service("outbox", Outbox)._promote_staged_outbox(*args, **kwargs)

    async def _process_reaction(self, *args, **kwargs):
        return await self._service("send_api", SendService)._process_reaction(*args, **kwargs)

    def _resolve_api_target(self, chat_id):
        return self.router.resolve(chat_id)

    async def send(self, chat_id, content, reply_to=None, metadata=None):
        """Route one outbound message through the universal target check."""
        from gateway.platforms.base import SendResult
        from .commands import parse

        if isinstance(content, list):
            text = " ".join(str(c) for c in content if c)
        else:
            text = str(content)

        cmd = parse(text)
        if cmd is not None:
            target = self.router.resolve(chat_id)
            if target.scope == "bridge":
                data = {
                    "sender": "llm",
                    "chat": {"id": target.recipient, "type": "direct"},
                    "text": text,
                }
                await self._handle_unified_command(target.bridge, data, Path())
                return SendResult(success=True, message_id="", error="")
            if target.scope == "unified":
                reply = await self._handle_unified_command(
                    "llm",
                    {"sender": "llm",
                     "chat": {"id": target.thread or "llm", "type": "direct"},
                     "text": text},
                    Path())
                reply_text = reply or ""
                self.infobox.record(
                    requester="llm", target=chat_id, command=cmd.name,
                    ok=True, result=reply_text, text=text,
                )
                if reply_text:
                    _log.info(
                        "/unified command result (local): %s", reply_text)
                return SendResult(success=True, message_id="", error="")

        target = self.router.resolve(chat_id)
        decision = self.router.decide(target)
        if decision.kind == "drop":
            return SendResult(
                success=False, message_id="",
                error=target.detail or target.drop_reason or "invalid target",
                error_kind="routing",
            )
        if decision.kind == "user":
            return await self._service("send_api", SendService).send(
                target, text, reply_to=reply_to, metadata=metadata)
        if decision.kind == "unified":
            return await self._send_unified_outbound(
                target.thread, text, reply_to=reply_to, metadata=metadata)
        return SendResult(
            success=False, message_id="",
            error="Target 'llm' is not an outbound user address",
            error_kind="routing",
        )

    async def _send_unified_outbound(self, name, text, reply_to=None,
                                     metadata=None):
        """Fan a unified-thread reply out as parallel user copies."""
        from gateway.platforms.base import SendResult
        from .contracts import Envelope

        thread = self.unified_store.threads().get(name)
        if not thread:
            return SendResult(
                success=False, message_id="",
                error=f"Unified thread '{name}' not found",
                error_kind="routing",
            )
        if not thread.get("members", {}):
            return SendResult(
                success=False, message_id="",
                error=f"Unified thread '{name}' has no members",
                error_kind="routing",
            )
        agent_text = text
        copies = self.unified_store.expand(
            thread, "llm",
            envelope=Envelope(origin="llm", bridge="llm",
                              sender="llm", sender_name=self._agent_handle,
                              text=agent_text),
            text=agent_text,
        )
        async def _send_one(copy):
            decision = self.router.decide(copy)
            if decision.kind == "user":
                return await self._service("send_api", SendService).send(
                    copy.target, copy.envelope.text, reply_to=reply_to,
                    metadata=metadata)
            if decision.kind == "drop":
                return SendResult(
                    success=False, message_id="",
                    error=copy.target.detail or "invalid target",
                    error_kind="routing")
            return None

        raw_results = await asyncio.gather(
            *(_send_one(c) for c in copies), return_exceptions=True)
        results = []
        for item in raw_results:
            if isinstance(item, Exception):
                results.append(SendResult(
                    success=False, message_id="", error=str(item),
                    error_kind="routing"))
            elif item is not None:
                results.append(item)
        ok = bool(results) and all(r.success for r in results)
        return SendResult(
            success=ok,
            message_id=",".join(r.message_id for r in results if r.message_id),
            error="" if ok else "one or more member sends failed",
        )

    async def send_typing(self, chat_id):
        from gateway.platforms.base import SendResult
        target = self._resolve_api_target(chat_id)
        if target.scope != "bridge":
            return SendResult(success=False, message_id="",
                              error="send_typing requires a bridge target",
                              error_kind="routing")
        return await self._service("send_api", SendService).send_typing(target)

    async def send_image(self, chat_id, image_url, caption=None, reply_to=None):
        from gateway.platforms.base import SendResult
        target = self._resolve_api_target(chat_id)
        if target.scope != "bridge":
            return SendResult(success=False, message_id="",
                              error="send_image requires a bridge target",
                              error_kind="routing")
        return await self._service("send_api", SendService).send_image(
            target, image_url, caption=caption, reply_to=reply_to)

    async def send_document(self, chat_id, path, caption=None, reply_to=None):
        from gateway.platforms.base import SendResult
        target = self._resolve_api_target(chat_id)
        if target.scope != "bridge":
            return SendResult(success=False, message_id="",
                              error="send_document requires a bridge target",
                              error_kind="routing")
        return await self._service("send_api", SendService).send_document(
            target, path, caption=caption, reply_to=reply_to)

    async def get_chat_info(self, *args, **kwargs):
        return await self._service("send_api", SendService).get_chat_info(*args, **kwargs)

    def set_reaction_handler(self, *args, **kwargs):
        return self._service("send_api", SendService).set_reaction_handler(*args, **kwargs)

    async def _status_loop(self, *args, **kwargs):
        return await self._service("send_api", SendService)._status_loop(*args, **kwargs)

    async def _poll_status(self, *args, **kwargs):
        return await self._service("send_api", SendService)._poll_status(*args, **kwargs)

    async def _cleanup_loop(self, *args, **kwargs):
        return await self._service("send_api", SendService)._cleanup_loop(*args, **kwargs)

    def _resolve_bridge(self, *args, **kwargs):
        return self.router.resolve_bridge(*args, **kwargs)

    def _resolve_bridge_or_none(self, *args, **kwargs):
        return self.router.resolve_bridge_or_none(*args, **kwargs)

    def _is_user_allowed(self, *args, **kwargs):
        return self.auth._is_user_allowed(*args, **kwargs)

    def _agent_instructions_footer(self, *args, **kwargs):
        return self._service("send_api", SendService)._agent_instructions_footer(*args, **kwargs)

    def _ensure_media_dirs(self, *args, **kwargs):
        return self._service("media", Media)._ensure_media_dirs(*args, **kwargs)

    def _resolve_media_path(self, *args, **kwargs):
        return self._service("media", Media)._resolve_media_path(*args, **kwargs)

    def _cache_attachments_for_agent(self, *args, **kwargs):
        return self._service("media", Media).cache_attachments_for_agent(*args, **kwargs)

    def _copy_to_media_dir(self, *args, **kwargs):
        return self._service("media", Media)._copy_to_media_dir(*args, **kwargs)

    async def _run_cleanup(self, *args, **kwargs):
        return await self._service("media", Media)._run_cleanup(*args, **kwargs)

    def _run_cleanup_sync(self, *args, **kwargs):
        return self._service("media", Media)._run_cleanup_sync(*args, **kwargs)

    def _unified_path(self, *args, **kwargs):
        return self._service("unified_store", UnifiedStore)._unified_path(*args, **kwargs)

    def _load_unified_threads(self, *args, **kwargs):
        return self._service("unified_store", UnifiedStore)._load_unified_threads(*args, **kwargs)

    def _durable_unified_state(self, *args, **kwargs):
        return self._service("unified_store", UnifiedStore)._durable_unified_state(*args, **kwargs)

    def _save_unified_threads(self, *args, **kwargs):
        return self._service("unified_store", UnifiedStore)._save_unified_threads(*args, **kwargs)

    def _find_unified_for_member(self, *args, **kwargs):
        return self._service("unified_store", UnifiedStore)._find_unified_for_member(*args, **kwargs)

    def _active_threads_path(self, *args, **kwargs):
        return self._service("unified_store", UnifiedStore)._active_threads_path(*args, **kwargs)

    def _load_active_threads(self, *args, **kwargs):
        return self._service("unified_store", UnifiedStore)._load_active_threads(*args, **kwargs)

    def _save_active_threads(self, *args, **kwargs):
        return self._service("unified_store", UnifiedStore)._save_active_threads(*args, **kwargs)

    def _paused_threads_path(self, *args, **kwargs):
        return self._service("unified_store", UnifiedStore)._paused_threads_path(*args, **kwargs)

    def _load_paused_threads(self, *args, **kwargs):
        return self._service("unified_store", UnifiedStore)._load_paused_threads(*args, **kwargs)

    def _save_paused_threads(self, *args, **kwargs):
        return self._service("unified_store", UnifiedStore)._save_paused_threads(*args, **kwargs)

    @staticmethod
    def _unified_member_key(*args, **kwargs):
        return UnifiedStore._unified_member_key(*args, **kwargs)

    def _unified_member_record(self, *args, **kwargs):
        return self._service("unified_store", UnifiedStore)._unified_member_record(*args, **kwargs)

    def _identity_map_path(self, *args, **kwargs):
        return self._service("identity", Identity)._identity_map_path(*args, **kwargs)

    def _load_identity_map(self, *args, **kwargs):
        return self._service("identity", Identity)._load_identity_map(*args, **kwargs)

    def _save_identity_map(self, *args, **kwargs):
        return self._service("identity", Identity)._save_identity_map(*args, **kwargs)

    def _resolve_identity(self, *args, **kwargs):
        return self._service("identity", Identity)._resolve_identity(*args, **kwargs)

    def _lookup_identity(self, *args, **kwargs):
        return self._service("identity", Identity)._lookup_identity(*args, **kwargs)

    def _resolve_unified_handle(self, *args, **kwargs):
        return self._service("identity", Identity)._resolve_unified_handle(*args, **kwargs)

    def _pending_claims_path(self, *args, **kwargs):
        return self._service("identity", Identity)._pending_claims_path(*args, **kwargs)

    def _load_pending_claims(self, *args, **kwargs):
        return self._service("identity", Identity)._load_pending_claims(*args, **kwargs)

    def _save_pending_claims(self, *args, **kwargs):
        return self._service("identity", Identity)._save_pending_claims(*args, **kwargs)

    def _usernames_path(self, *args, **kwargs):
        return self._service("identity", Identity)._usernames_path(*args, **kwargs)

    def _load_usernames(self, *args, **kwargs):
        return self._service("identity", Identity)._load_usernames(*args, **kwargs)

    def _save_usernames(self, *args, **kwargs):
        return self._service("identity", Identity)._save_usernames(*args, **kwargs)

    async def _relay_to_other_members(self, *args, **kwargs):
        return await self._service("relay", Relay)._relay_to_other_members(*args, **kwargs)

    async def _relay_one_target(self, *args, **kwargs):
        return await self._service("relay", Relay)._relay_one_target(*args, **kwargs)

    def _relay_key_lock(self, *args, **kwargs):
        return self._service("relay", Relay)._relay_key_lock(*args, **kwargs)

    @staticmethod
    def _relay_content_identity(*args, **kwargs):
        return Relay._relay_content_identity(*args, **kwargs)

    @staticmethod
    def _legacy_relay_key(*args, **kwargs):
        return Relay._legacy_relay_key(*args, **kwargs)

    def _relay_progress_path(self, *args, **kwargs):
        return self._service("relay", Relay)._relay_progress_path(*args, **kwargs)

    def _relay_handoff_dir(self, *args, **kwargs):
        return self._service("relay", Relay)._relay_handoff_dir(*args, **kwargs)

    @staticmethod
    def _relay_state_digest(*args, **kwargs):
        return Relay._relay_state_digest(*args, **kwargs)

    def _relay_marker_paths(self, *args, **kwargs):
        return self._service("relay", Relay)._relay_marker_paths(*args, **kwargs)

    def _relay_marker_write(self, *args, **kwargs):
        return self._service("relay", Relay)._relay_marker_write(*args, **kwargs)

    def _relay_handoff_records(self, *args, **kwargs):
        return self._service("relay", Relay)._relay_handoff_records(*args, **kwargs)

    def _relay_handoff_gc(self, *args, **kwargs):
        return self._service("relay", Relay)._relay_handoff_gc(*args, **kwargs)

    def _relay_progress_load(self, *args, **kwargs):
        return self._service("relay", Relay)._relay_progress_load(*args, **kwargs)

    def _relay_progress_state(self, *args, **kwargs):
        return self._service("relay", Relay)._relay_progress_state(*args, **kwargs)

    def _relay_progress_set(self, *args, **kwargs):
        return self._service("relay", Relay)._relay_progress_set(*args, **kwargs)

    def _relay_progress_reset(self, *args, **kwargs):
        return self._service("relay", Relay)._relay_progress_reset(*args, **kwargs)

    def _relay_progress_note(self, *args, **kwargs):
        return self._service("relay", Relay)._relay_progress_note(*args, **kwargs)

    async def _send_reply(self, *args, **kwargs):
        return await self._service("commands", Commands)._send_reply(*args, **kwargs)

    def _reply_target(self, *args, **kwargs):
        return self._service("commands", Commands)._reply_target(*args, **kwargs)

    async def _handle_unified_command(self, *args, **kwargs):
        return await self._service("commands", Commands)._handle_unified_command(*args, **kwargs)

    async def _run_help(self, *args, **kwargs):
        return await self._service("commands", Commands)._run_help(*args, **kwargs)

    async def _run_create(self, *args, **kwargs):
        return await self._service("commands", Commands)._run_create(*args, **kwargs)

    async def _run_invite(self, *args, **kwargs):
        return await self._service("commands", Commands)._run_invite(*args, **kwargs)

    async def _run_status(self, *args, **kwargs):
        return await self._service("commands", Commands)._run_status(*args, **kwargs)

    async def _run_join(self, *args, **kwargs):
        return await self._service("commands", Commands)._run_join(*args, **kwargs)

    async def _run_leave(self, *args, **kwargs):
        return await self._service("commands", Commands)._run_leave(*args, **kwargs)

    async def _run_exit(self, *args, **kwargs):
        return await self._service("commands", Commands)._run_exit(*args, **kwargs)

    async def _run_members(self, *args, **kwargs):
        return await self._service("commands", Commands)._run_members(*args, **kwargs)

    async def _run_mode(self, *args, **kwargs):
        return await self._service("commands", Commands)._run_mode(*args, **kwargs)

    async def _run_switch(self, *args, **kwargs):
        return await self._service("commands", Commands)._run_switch(*args, **kwargs)

    async def _run_send(self, *args, **kwargs):
        return await self._service("commands", Commands)._run_send(*args, **kwargs)

    async def _run_identity(self, *args, **kwargs):
        return await self._service("commands", Commands)._run_identity(*args, **kwargs)

    async def _run_set(self, *args, **kwargs):
        return await self._service("commands", Commands)._run_set(*args, **kwargs)

    async def _run_protokoll(self, *args, **kwargs):
        return await self._service("commands", Commands)._run_protokoll(*args, **kwargs)

    @staticmethod
    def _unified_help_text(*args, **kwargs):
        return Commands._unified_help_text(*args, **kwargs)

    def _cmd_unified_create(self, *args, **kwargs):
        return self._service("commands", Commands)._cmd_unified_create(*args, **kwargs)

    def _cmd_unified_invite(self, *args, **kwargs):
        return self._service("commands", Commands)._cmd_unified_invite(*args, **kwargs)

    def _cmd_unified_status(self, *args, **kwargs):
        return self._service("commands", Commands)._cmd_unified_status(*args, **kwargs)

    def _cmd_unified_members(self, *args, **kwargs):
        return self._service("commands", Commands)._cmd_unified_members(*args, **kwargs)

    def _cmd_unified_join(self, *args, **kwargs):
        return self._service("commands", Commands)._cmd_unified_join(*args, **kwargs)

    def _cmd_unified_leave(self, *args, **kwargs):
        return self._service("commands", Commands)._cmd_unified_leave(*args, **kwargs)

    def _cmd_unified_exit(self, *args, **kwargs):
        return self._service("commands", Commands)._cmd_unified_exit(*args, **kwargs)

    def _person_in_thread(self, *args, **kwargs):
        return self._service("commands", Commands)._person_in_thread(*args, **kwargs)

    def _cmd_unified_mode(self, *args, **kwargs):
        return self._service("commands", Commands)._cmd_unified_mode(*args, **kwargs)

    def _cmd_unified_switch(self, *args, **kwargs):
        return self._service("commands", Commands)._cmd_unified_switch(*args, **kwargs)

    async def _cmd_unified_send(self, *args, **kwargs):
        return await self._service("commands", Commands)._cmd_unified_send(*args, **kwargs)

    async def _cmd_unified_identity_claim(self, *args, **kwargs):
        return await self._service("commands", Commands)._cmd_unified_identity_claim(*args, **kwargs)

    def _cmd_unified_identity_confirm(self, *args, **kwargs):
        return self._service("commands", Commands)._cmd_unified_identity_confirm(*args, **kwargs)

    def _cmd_unified_set_username(self, *args, **kwargs):
        return self._service("commands", Commands)._cmd_unified_set_username(*args, **kwargs)

    def _safe_protokoll_name(self, *args, **kwargs):
        return self._service("protokoll", Protokoll)._safe_protokoll_name(*args, **kwargs)

    def _protokoll_dir(self, *args, **kwargs):
        return self._service("protokoll", Protokoll)._protokoll_dir(*args, **kwargs)

    def _cmd_unified_protokoll_open(self, *args, **kwargs):
        return self._service("protokoll", Protokoll)._cmd_unified_protokoll_open(*args, **kwargs)

    def _cmd_unified_protokoll_close(self, *args, **kwargs):
        return self._service("protokoll", Protokoll)._cmd_unified_protokoll_close(*args, **kwargs)

    def _adaptive_state(self, *args, **kwargs):
        return self._service("buffers_machine", BufferMachine)._adaptive_state(*args, **kwargs)

    def _buffered_mid_evidence(self, *args, **kwargs):
        return self._service("buffers_machine", BufferMachine)._buffered_mid_evidence(*args, **kwargs)

    def _mid_evidence(self, *args, **kwargs):
        return self._service("buffers_machine", BufferMachine)._mid_evidence(*args, **kwargs)

    @staticmethod
    def _member_bridges(*args, **kwargs):
        return BufferMachine._member_bridges(*args, **kwargs)

    def _legacy_mid_bridge(self, *args, **kwargs):
        return self._service("buffers_machine", BufferMachine)._legacy_mid_bridge(*args, **kwargs)

    def _migrate_legacy_mids(self, *args, **kwargs):
        return self._service("buffers_machine", BufferMachine)._migrate_legacy_mids(*args, **kwargs)

    def _buffer_param(self, *args, **kwargs):
        return self._service("buffers_machine", BufferMachine)._buffer_param(*args, **kwargs)

    def _buffer_profile_frequency(self, *args, **kwargs):
        return self._service("buffers_machine", BufferMachine)._buffer_profile_frequency(*args, **kwargs)

    def _buffer_profile_always(self, *args, **kwargs):
        return self._service("buffers_machine", BufferMachine)._buffer_profile_always(*args, **kwargs)

    def _buffer_note(self, *args, **kwargs):
        return self._service("buffers_machine", BufferMachine)._buffer_note(*args, **kwargs)

    def _buffer_render(self, *args, **kwargs):
        return self._service("buffers_machine", BufferMachine)._buffer_render(*args, **kwargs)

    def _buffer_flush(self, *args, **kwargs):
        return self._service("buffers_machine", BufferMachine)._buffer_flush(*args, **kwargs)

    async def _buffer_flush_loop(self, *args, **kwargs):
        return await self._service("buffers", BufferService)._buffer_flush_loop(*args, **kwargs)

    def _journal(self, *args, **kwargs):
        return self._service("buffers", BufferService)._journal(*args, **kwargs)

    def _flush_journal_path(self, *args, **kwargs):
        return self._service("buffers", BufferService)._flush_journal_path(*args, **kwargs)

    def _flush_journal(self, *args, **kwargs):
        return self._service("buffers", BufferService)._flush_journal(*args, **kwargs)

    def _journal_flush(self, *args, **kwargs):
        return self._service("buffers", BufferService)._journal_flush(*args, **kwargs)

    def _journal_pop(self, *args, **kwargs):
        return self._service("buffers", BufferService)._journal_pop(*args, **kwargs)

    def _journal_mark_delivered(self, *args, **kwargs):
        return self._service("buffers", BufferService)._journal_mark_delivered(*args, **kwargs)

    def _journal_supersede(self, *args, **kwargs):
        return self._service("buffers", BufferService)._journal_supersede(*args, **kwargs)

    def _journal_claims(self, *args, **kwargs):
        return self._service("buffers", BufferService)._journal_claims(*args, **kwargs)

    def _journal_claim(self, *args, **kwargs):
        return self._service("buffers", BufferService)._journal_claim(*args, **kwargs)

    def _journal_transfer(self, *args, **kwargs):
        return self._service("buffers", BufferService)._journal_transfer(*args, **kwargs)

    def _journal_claims_snapshot(self, *args, **kwargs):
        return self._service("buffers", BufferService)._journal_claims_snapshot(*args, **kwargs)

    def _resolve_unowned_batches(self, *args, **kwargs):
        return self._service("buffers", BufferService)._resolve_unowned_batches(*args, **kwargs)

    def _pending_undo_path(self, *args, **kwargs):
        return self._service("buffers", BufferService)._pending_undo_path(*args, **kwargs)

    def _pending_undo_load(self, *args, **kwargs):
        return self._service("buffers", BufferService)._pending_undo_load(*args, **kwargs)

    def _pending_undo_store(self, *args, **kwargs):
        return self._service("buffers", BufferService)._pending_undo_store(*args, **kwargs)

    def _note_pending_undo(self, *args, **kwargs):
        return self._service("buffers", BufferService)._note_pending_undo(*args, **kwargs)

    def _resolution_sweep(self, *args, **kwargs):
        return self._service("buffers", BufferService)._resolution_sweep(*args, **kwargs)

    def _journal_quarantine(self, *args, **kwargs):
        return self._service("buffers", BufferService)._journal_quarantine(*args, **kwargs)

    def _journal_quarantine_decide(self, *args, **kwargs):
        return self._service("buffers", BufferService)._journal_quarantine_decide(*args, **kwargs)

    def _journal_quarantine_records(self, *args, **kwargs):
        return self._service("buffers", BufferService)._journal_quarantine_records(*args, **kwargs)

    def _quarantine_blocks_flush(self, *args, **kwargs):
        return self._service("buffers", BufferService)._quarantine_blocks_flush(*args, **kwargs)

    def _replay_flush_journal(self, *args, **kwargs):
        return self._service("buffers", BufferService)._replay_flush_journal(*args, **kwargs)

    async def _flush_due_silent_digests(self, *args, **kwargs):
        return await self._service("buffers", BufferService)._flush_due_silent_digests(*args, **kwargs)

    def _journal_mark_delivered_checked(self, *args, **kwargs):
        return self._service("buffers", BufferService)._journal_mark_delivered_checked(*args, **kwargs)

    def _silent_rearm(self, *args, **kwargs):
        return self._service("buffers", BufferService)._silent_rearm(*args, **kwargs)

    async def _dispatch_silent_digest(self, *args, **kwargs):
        return await self._service("buffers", BufferService)._dispatch_silent_digest(*args, **kwargs)

    def _retry_pending_dispatch_undos(self, *args, **kwargs):
        return self._service("buffers", BufferService)._retry_pending_dispatch_undos(*args, **kwargs)

    def _txn(self, *args, **kwargs):
        return self._service("pipeline", Pipeline)._txn(*args, **kwargs)

    def system_query(self, text, on_behalf_of=None, requester="llm"):
        """LLM-origin read-only query against an operator-gated system module.

        Calls ``quarantine.query`` for the requesting session's user
        (``on_behalf_of``: qualified user id or None). Returns the answer
        text to the session context; no outbox/bridge write happens here.
        """
        return self.quarantine.query(
            text, requester=requester, on_behalf_of=on_behalf_of)

    def infobox_query(self, text, on_behalf_of=None, requester="llm"):
        """LLM-origin read-only query over recorded command results.

        Operator-gated like ``system_query`` (``on_behalf_of``: qualified
        user id or None). Returns the answer text to the session context;
        no outbox/bridge write happens here.
        """
        return self.infobox.query(
            text, requester=requester, on_behalf_of=on_behalf_of)

    def _pi_drop_receipt(self, *args, **kwargs):
        return self._service("pipeline", Pipeline)._pi_drop_receipt(*args, **kwargs)

    async def _pi_system_target_gate(self, *args, **kwargs):
        return await self._service("pipeline", Pipeline)._pi_system_target_gate(*args, **kwargs)

    async def _process_incoming(self, *args, **kwargs):
        return await self._service("pipeline", Pipeline)._process_incoming(*args, **kwargs)

    async def _process_incoming_impl(self, *args, **kwargs):
        return await self._service("pipeline", Pipeline)._process_incoming_impl(*args, **kwargs)

    def _pi_missing_sender(self, *args, **kwargs):
        return self._service("pipeline", Pipeline)._pi_missing_sender(*args, **kwargs)

    def _pi_dedupe_gates(self, *args, **kwargs):
        return self._service("pipeline", Pipeline)._pi_dedupe_gates(*args, **kwargs)

    def _stamp_row_id_for_drop(self, *args, **kwargs):
        return self._service("pipeline", Pipeline)._stamp_row_id_for_drop(*args, **kwargs)

    def _pi_apply_inbound_rules_gate(self, *args, **kwargs):
        return self._service("pipeline", Pipeline)._pi_apply_inbound_rules_gate(*args, **kwargs)

    async def _pi_unified_command_gate(self, *args, **kwargs):
        return await self._service("pipeline", Pipeline)._pi_unified_command_gate(*args, **kwargs)

    def _pi_resolve_unified_target(self, *args, **kwargs):
        return self._service("pipeline", Pipeline)._pi_resolve_unified_target(*args, **kwargs)

    async def _pi_unified_phase(self, *args, **kwargs):
        return await self._service("pipeline", Pipeline)._pi_unified_phase(*args, **kwargs)

    def _pi_buffer_gate(self, *args, **kwargs):
        return self._service("pipeline", Pipeline)._pi_buffer_gate(*args, **kwargs)

    def _pi_direct_phase(self, *args, **kwargs):
        return self._service("pipeline", Pipeline)._pi_direct_phase(*args, **kwargs)

    def _pi_build_event(self, *args, **kwargs):
        return self._service("pipeline", Pipeline)._pi_build_event(*args, **kwargs)

    def _pi_group_mention_gate(self, *args, **kwargs):
        return self._service("pipeline", Pipeline)._pi_group_mention_gate(*args, **kwargs)

    def _atomic_write_json(self, path: Path, data: dict) -> bool:
        return self.store.write_atomic(path, data)

    def _atomic_create_json(self, path: Path, data: dict) -> bool:
        return self.store.create_atomic(
            path, data, matches=Outbox._outbox_entry_matches)

    def _ensure_pending_undo_loaded(self) -> None:
        return self.buffers._ensure_pending_undo_loaded()

    def _gateway_accepted(self, event) -> bool:
        return gateway_accepted(self, event)

    GATEWAY_HANDOFF_MAX_SECONDS = 30.0

    def _begin_gateway_handoff(self) -> None:
        if self._gateway_handoff_inflight == 0:
            self._gateway_handoff_started = time.monotonic()
        self._gateway_handoff_inflight += 1

    def _end_gateway_handoff(self) -> None:
        if self._gateway_handoff_inflight > 0:
            self._gateway_handoff_inflight -= 1
        if self._gateway_handoff_inflight == 0:
            self._gateway_handoff_started = 0.0

    def holds_unadmitted_input(self) -> bool:
        """True only while a gateway handoff await is in flight (bounded 30 s).

        Persisted buffers, digest windows and journal batches survive a
        restart; only the in-flight ``handle_message`` transfer is not yet
        settled, so a planned idle restart should wait briefly for it.
        """
        if getattr(self, "_gateway_handoff_inflight", 0) <= 0:
            return False
        started = getattr(self, "_gateway_handoff_started", 0.0)
        return (time.monotonic() - started) < self.GATEWAY_HANDOFF_MAX_SECONDS

    def _outbox_send(self, msg):
        return self.outbox.send(msg)
