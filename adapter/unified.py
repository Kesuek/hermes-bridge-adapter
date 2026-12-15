"""Unified threads mixin.

Carries the UnifiedMixin methods: thread/identity/active/paused/claims
state files, member + relay infra, ``/unified`` command handlers and
the protokoll lifecycle. Pure mixin — state stays in
``BridgeAdapter.__init__`` (processing.py).
"""



import asyncio
import hashlib
import json
import logging
import os
import secrets
import time
import uuid
from pathlib import Path
from .config import _mkdir_private, _now_iso
from .state import (
    StateCorrupt,
    _migrate_unified_state,
    _migrated_copy,
    load_unified_state,
)




# Pinned channel: the split modules share the former flat-module
# logger name so log records keep the ``adapter`` identity.
logger = logging.getLogger("adapter")

class UnifiedMixin:
    # ── Unified threads ────────────────────────────────────────

    UNIFIED_MODES = ("participant", "reactive", "off", "silent", "protokoll")

    def _unified_path(self) -> Path:
        """Path to the unified_threads.json persistence file."""
        return self._bridge_dir / "unified_threads.json" if self._bridge_dir else Path()

    def _load_unified_threads(self) -> None:
        """Load unified threads from ``unified_threads.json`` (W3, fail closed).

        A missing file reads as "no state". Unreadable bytes (I/O error,
        invalid encoding) and schema violations are NOT a fresh start: the
        file's bytes are preserved, no state is derived from the journal in
        their place, and every later state write is refused until an
        operator repairs or removes the file — otherwise a corrupt state
        would be silently replaced by a journal-only reconstruction.

        Accepted legacy content is migrated in memory (durable occurrence
        ids, bridge-qualified ids, typed protocol timestamps) and written
        back with the file's next successful persist. The flush-journal
        replay runs afterwards: a crash that left a batch behind must
        converge even when the state file itself was never written (the
        journal is then the sole durable copy).
        """
        self._unified_threads = {}
        self._unified_state_unreadable = False
        self._migration_stamped_euids = set()
        if getattr(self, "_pending_dispatch_undos", None) is None:
            self._pending_dispatch_undos = self._pending_undo_load()
        p = self._unified_path() if self._bridge_dir else None
        try:
            self._unified_threads = load_unified_state(p)
        except StateCorrupt as e:
            self._unified_state_unreadable = True
            logger.error(
                "unified_threads.json is unreadable or corrupt — bytes kept "
                "untouched, state writes refused, journal replay skipped: %s",
                e)
            return
        # The replay still needs the pre-revision entries of BOTH sides
        # (its migration-window rules match on them), so the durable ids
        # are stamped when the replay persists (and again below for the
        # no-replay path). That first persist must ALREADY carry the
        # migrated target schema — and a migration that cannot produce a
        # valid document must fail BEFORE any state or journal mutation
        # (W3 / N7): validate the full migration on a copy first.
        try:
            _migrated_copy(self._unified_threads)
        except StateCorrupt as e:
            self._unified_state_unreadable = True
            logger.error(
                "unified_threads.json cannot be migrated to the current "
                "schema — state writes refused: %s", e)
            return
        self._migrate_legacy_mids()
        # The replay's own state write is the file's first persist in this
        # path: it must already store the migrated target schema (N7).
        self._unified_migrate_on_save = True
        try:
            self._replay_flush_journal()  # restart replay (crash-safe pending batch)
        finally:
            self._unified_migrate_on_save = False
        self._migration_stamped_euids = set()
        try:
            _migrate_unified_state(
                self._unified_threads,
                new_euids=self._migration_stamped_euids)
        except StateCorrupt as e:
            self._unified_state_unreadable = True
            logger.error(
                "unified_threads.json cannot be migrated to the current "
                "schema — state writes refused: %s", e)

    def _durable_unified_state(self):
        """The PERSISTED thread state, for coverage proofs (``None`` if unreadable).

        The resolution step must never certify "already in the state" from
        RAM: a persist that failed leaves RAM ahead of the disk, and a batch
        whose only durable copy is the journal would then be dropped as
        covered. A missing file reads as empty state; unreadable bytes are
        reported and refuse the resolution (the batch then stays).
        """
        p = self._unified_path() if self._bridge_dir else None
        try:
            return load_unified_state(p)
        except StateCorrupt as e:
            logger.warning(
                "cannot prove durable coverage — the state file is "
                "unreadable, the journal batch stays: %s", e)
            return None

    def _save_unified_threads(self) -> bool:
        """Persist unified threads to ``unified_threads.json``.

        Atomic write (temp file + rename) so a concurrent write from another
        bridge can't leave a truncated/corrupt file. The adapter is a single
        asyncio loop, but the poll loop and command handlers interleave, and
        two bridges can dispatch near-simultaneously — a plain ``write_text``
        would risk a torn write. (Review finding 2026-08-10.)

        Returns the write outcome (round-10): buffering callers MUST check
        it — acking a buffered message whose state was not persisted would
        consume the row while only the in-memory copy exists. A state file
        that failed its schema-strict read is never overwritten (W3)."""
        if self._unified_state_unreadable:
            logger.error(
                "refusing to write unified_threads.json — the existing file "
                "is unreadable or corrupt; repair or remove it first")
            return False
        if getattr(self, "_unified_migrate_on_save", False):
            # Replay path (N7): the first persist stores the migrated
            # target schema while the journal's classification still
            # works on the pre-revision entries.
            try:
                _migrate_unified_state(self._unified_threads)
            except StateCorrupt as e:
                logger.error(
                    "refusing to write unified_threads.json — the migration "
                    "to the current schema failed: %s", e)
                return False
        p = self._unified_path()
        if not p:
            return False
        return bool(self._atomic_write_json(p, self._unified_threads))

    # ── Identity map ─────────────────────────────────────────────

    def _identity_map_path(self) -> Path:
        """Path to the ``identity_map.json`` persistence file."""
        return self._bridge_dir / "identity_map.json" if self._bridge_dir else Path()

    def _load_identity_map(self) -> None:
        """Load the identity map from ``identity_map.json`` (best-effort).

        Supports two shapes (the wrapper array was added by the merged-wrapper feature):

        * legacy: ``{canonical_person: [alias, ...]}``
        * current: ``{canonical_person: {"aliases": [...], "wrappers": {wrapper: alias}}}``

        Missing or unreadable files reset ``_identity_map`` to an empty dict.
        """
        self._identity_map = {}
        p = self._identity_map_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
            if isinstance(data, dict):
                self._identity_map = data
        except (json.JSONDecodeError, OSError) as e:
            logger.warning("Bad identity_map.json: %s", e)

    def _save_identity_map(self) -> None:
        """Persist the identity map to ``identity_map.json`` (atomic write).

        The identity map was historically hand-edited; the programmatic write path now also
        it programmatically (identity-claim confirm merges a new alias into
        a person's entry). The atomic write guards against torn writes from
        concurrent bridges.
        """
        p = self._identity_map_path()
        if not p:
            return
        self._atomic_write_json(p, self._identity_map)

    def _resolve_identity(self, wrapper_or_user_id: str, user_id: str | None = None) -> str:
        """Map a ``(wrapper, user_id)`` pair to a canonical person.

        The identity map maps a person to their aliases AND which wrapper
        each alias belongs to. A ``(wrapper, user_id)`` pair matches if the
        wrapper's declared alias equals ``user_id``, OR the ``user_id`` is a
        bare alias (no wrapper declared). This prevents merging two people
        who happen to share an alias on different wrappers.

        Backwards compatible: called with a single ``user_id`` argument it
        falls back to a plain alias match (legacy callers + old map shape).
        Returns ``user_id`` itself if unknown (unrecognized identities pass
        through unchanged).
        """
        # Backwards-compat: 1-arg form → plain alias match against any map shape.
        if user_id is None:
            w = None
            uid = wrapper_or_user_id
        else:
            w = wrapper_or_user_id
            uid = user_id
        for person, entry in self._identity_map.items():
            if isinstance(entry, dict):
                wrappers = entry.get("wrappers", {})
                aliases = entry.get("aliases", [])
                if w is not None and wrappers.get(w) == uid:
                    return person
                if uid in aliases:
                    return person
            else:
                # legacy: bare list of aliases
                if uid in entry:
                    return person
        return uid  # unknown → itself

    def _resolve_unified_handle(self, bridge: str, user_id: str) -> str:
        """Resolve a user's unified-thread handle.

        Returns ``unified~<username>`` when a display name is set,
        else falls back to the raw identity ``unified~<user_id>``. This is the
        handle shown in relay messages and the routing context — the thread is
        decoupled from raw bridge identities.
        """
        person = self._resolve_identity(bridge, user_id)
        name = self._usernames.get(person)
        if name:
            return f"unified~{name}"
        return f"unified~{user_id}"

    def _find_unified_for_member(self, bridge: str, chat_id: str) -> str | None:
        """Return the unified thread name ``{bridge}:{chat_id}`` belongs to.

        A member is identified by the key ``{bridge}:{chat_id}`` in a
        thread's ``members`` dict, OR — after dedup — by an entry in
        a member's ``addresses`` array (the same person joining from a
        second bridge is merged into the existing member rather than
        added as a new one). Returns the first matching thread name (or
        ``None`` if not a member of any thread).
        """
        key = f"{bridge}:{chat_id}"
        for name, thread in self._unified_threads.items():
            members = thread.get("members", {})
            if key in members:
                return name
            # a merged member keeps its primary key, but additional
            # bridge addresses live in its ``addresses`` array. A message
            # from any of them must still map to this thread.
            for m in members.values():
                for addr in m.get("addresses", []):
                    if addr.get("bridge") == bridge and addr.get("chat_id") == chat_id:
                        return name
        return None

    # ── Active thread ──────────────────────────────────────────────

    def _active_threads_path(self) -> Path:
        """Path to the ``active_threads.json`` persistence file."""
        return self._bridge_dir / "active_threads.json" if self._bridge_dir else Path()

    def _load_active_threads(self) -> None:
        """Load the active_thread map from ``active_threads.json`` (best-effort).

        Missing or unreadable files reset ``_active_threads`` to an empty
        dict so the adapter keeps running instead of crashing on a bad file.
        """
        self._active_threads = {}
        p = self._active_threads_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
            if isinstance(data, dict):
                self._active_threads = data
        except (json.JSONDecodeError, OSError) as e:
            logger.warning("Bad active_threads.json: %s", e)

    def _save_active_threads(self) -> None:
        """Persist the active_thread map to ``active_threads.json`` (atomic write)."""
        p = self._active_threads_path()
        if not p:
            return
        self._atomic_write_json(p, self._active_threads)

    # ── Paused threads ─────────────────────────────────────────────

    def _paused_threads_path(self) -> Path:
        """Path to the ``paused_threads.json`` persistence file."""
        return self._bridge_dir / "paused_threads.json" if self._bridge_dir else Path()

    def _load_paused_threads(self) -> None:
        """Load paused threads from ``paused_threads.json`` (best-effort)."""
        self._paused_threads = {}
        p = self._paused_threads_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
            if isinstance(data, dict):
                self._paused_threads = {
                    k: set(v) if isinstance(v, list) else set()
                    for k, v in data.items()
                }
        except (json.JSONDecodeError, OSError) as e:
            logger.warning("Bad paused_threads.json: %s", e)

    def _save_paused_threads(self) -> None:
        """Persist paused threads to ``paused_threads.json`` (atomic write)."""
        p = self._paused_threads_path()
        if not p:
            return
        serializable = {k: sorted(v) for k, v in self._paused_threads.items()}
        self._atomic_write_json(p, serializable)

    # ── Pending claims ──────────────────────────────────────────────

    def _pending_claims_path(self) -> Path:
        """Path to the ``pending_claims.json`` persistence file."""
        return self._bridge_dir / "pending_claims.json" if self._bridge_dir else Path()

    def _load_pending_claims(self) -> None:
        """Load pending identity claims from ``pending_claims.json`` (best-effort).

        Missing or unreadable files reset ``_pending_claims`` to an empty dict
        so the adapter keeps running instead of crashing on a bad file.
        """
        self._pending_claims = {}
        p = self._pending_claims_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
            if isinstance(data, dict):
                self._pending_claims = data
        except (json.JSONDecodeError, OSError) as e:
            logger.warning("Bad pending_claims.json: %s", e)

    def _save_pending_claims(self) -> None:
        """Persist pending identity claims to ``pending_claims.json`` (atomic write)."""
        p = self._pending_claims_path()
        if not p:
            return
        self._atomic_write_json(p, self._pending_claims)

    # ── Usernames ──────────────────────────────────────────────────

    def _usernames_path(self) -> Path:
        """Path to the ``usernames.json`` persistence file."""
        return self._bridge_dir / "usernames.json" if self._bridge_dir else Path()

    def _load_usernames(self) -> None:
        """Load display names from ``usernames.json`` (best-effort).

        Missing or unreadable files reset ``_usernames`` to an empty dict
        so the adapter keeps running instead of crashing on a bad file.
        """
        self._usernames = {}
        p = self._usernames_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
            if isinstance(data, dict):
                self._usernames = data
        except (json.JSONDecodeError, OSError) as e:
            logger.warning("Bad usernames.json: %s", e)

    def _save_usernames(self) -> None:
        """Persist display names to ``usernames.json`` (atomic write)."""
        p = self._usernames_path()
        if not p:
            return
        self._atomic_write_json(p, self._usernames)

    @staticmethod
    def _unified_member_key(bridge: str, data: dict) -> str:
        """Build the member key ``{bridge}:{chat_id}`` for a ``/unified`` cmd."""
        chat_id = (data.get("chat", {}) or {}).get("id", "") or data.get("sender", "")
        return f"{bridge}:{chat_id}"

    def _unified_member_record(self, bridge: str, data: dict) -> dict:
        """Build a member record (for storage in ``members``).

        Includes a ``person`` field — the canonical identity from the
        identity map — and an ``addresses`` array (initially
        containing just this bridge's address) so a second join from
        another bridge can merge into the same member instead of
        creating a duplicate.
        """
        chat_id = (data.get("chat", {}) or {}).get("id", "") or data.get("sender", "")
        user_id = data.get("sender", "")
        return {
            "bridge": bridge,
            "chat_id": chat_id,
            "user_id": user_id,
            "user_name": data.get("sender_name") or user_id,
            "person": self._resolve_identity(bridge, user_id),
            "joined_at": _now_iso(),
            "addresses": [{"bridge": bridge, "chat_id": chat_id, "user_id": user_id}],
        }

    async def _relay_to_other_members(
        self, unified_name: str, source_bridge: str, sender_name: str, text: str,
        dedupe_key: str = "", progress_key: str = "",
        row_path: str | None = None,
    ) -> bool:
        """Mirror an inbound unified-thread message to the OTHER member bridges.

        Every member bridge except the source gets a copy prefixed with the
        sender name (``[Name] text``), so all participants see the full
        conversation across messenger boundaries. The original message is
        still dispatched to the agent (it stays in context); this relay is
        for the humans.

        Loop-safe: the relay copy goes only to the outbox (the wrapper sends
        it over the platform API); it never re-enters the inbox, so it can't
        be re-dispatched as an inbound message. Targets are deduped by
        ``(bridge, chat_id)`` — the same address is never written twice.

        Each copy carries ``metadata.dedupe_key``: the LOGICAL
        message identity, stable across hops. When the copy loops back into
        an inbox through a wrapper chain, ``_process_incoming`` drops it
        against the persisted ``dk~`` ledger.
        """
        thread = self._unified_threads.get(unified_name)
        if not thread:
            return False
        members = thread.get("members", {})
        # Collect the target addresses: every member bridge except the
        # source. Each member contributes its primary (bridge, chat_id) plus
        # any additional addresses it merged in.
        targets: set[tuple[str, str]] = set()
        for m in members.values():
            addrs = [(m.get("bridge"), m.get("chat_id"))]
            for addr in m.get("addresses", []):
                addrs.append((addr.get("bridge"), addr.get("chat_id")))
            for mb, mc in addrs:
                if mb and mc and mb != source_bridge:
                    targets.add((mb, mc))
        if not targets:
            return False
        relay_text = f"[{sender_name}] {text}"
        meta = {"dedupe_key": dedupe_key} if dedupe_key else None
        # F10 fix 3: the outbox key is derived from the stable per-row
        # occurrence identity (progress_key). The hand-off state store is a
        # set of write-once marker files (no shared-map RMW), and the visible
        # outbox entry is only materialized AFTER the durable created marker
        # landed (staged file -> created -> atomic rename). The per-identity
        # asyncio lock serializes overlapping coroutines of this adapter.
        pkey = str(progress_key or dedupe_key)
        identity = pkey or self._relay_content_identity(sender_name, text)
        if not pkey:
            pkey = identity
        failed = False
        async with self._relay_key_lock(identity):
            for mb, mc in targets:
                if await self._relay_one_target(
                        mb, mc, sender_name, text, relay_text, meta,
                        dedupe_key, progress_key, pkey, identity, row_path):
                    failed = True
        return failed

    async def _relay_one_target(
        self, mb: str, mc: str, sender_name: str, text: str,
        relay_text: str, meta: dict | None, dedupe_key: str,
        progress_key: str, pkey: str, identity: str,
        row_path: str | None,
    ) -> bool:
        """Hand off one relay target (F-STAGE protocol). Returns failed."""
        target = f"{mb}~{mc}"
        idempotency_key = json.dumps(
            ["relay", mb, mc, identity],
            ensure_ascii=False, separators=(",", ":"))
        visible = self._outbox_idempotency_path(mb, idempotency_key)
        staged = self._outbox_staged_path(mb, idempotency_key)
        expected, _ = self._build_outbox_entry(
            mb, target, text=relay_text, metadata=meta,
            idempotency_key=idempotency_key)
        # 25e2e7a legacy key format: relay|<target>|<dedupe_key or
        # progress_key or content identity> (adoption only; see design D2).
        legacy_idem = self._legacy_relay_key(
            target, dedupe_key, progress_key, sender_name, text)
        legacy_path = self._outbox_idempotency_path(mb, legacy_idem)
        legacy_expected, _ = self._build_outbox_entry(
            mb, target, text=relay_text, metadata=meta,
            idempotency_key=legacy_idem)
        state = self._relay_progress_state(pkey, target)

        # 1. A visible entry already exists: validate / adopt it.
        if visible.exists():
            if not self._outbox_entry_matches(visible, expected):
                logger.warning(
                    "relay mirror to %s: existing outbox entry is damaged "
                    "or mismatches — fail closed", target)
                return True
            if legacy_path.exists():
                # both formats present (upgrade reconciliation): keep the
                # new one, drop the verified legacy duplicate so the wrapper
                # cannot send twice
                if not self._outbox_entry_matches(legacy_path, legacy_expected):
                    logger.warning(
                        "relay mirror to %s: legacy outbox entry mismatches "
                        "— fail closed", target)
                    return True
                try:
                    legacy_path.unlink()
                    logger.warning(
                        "relay mirror to %s: reconciled duplicate legacy "
                        "outbox entry %s", target, legacy_path.name)
                except OSError as e:
                    logger.warning(
                        "relay mirror to %s: legacy duplicate unlink failed: "
                        "%s", target, e)
                    return True
            if state != "created" and not self._relay_progress_set(
                    pkey, target, "created", row=row_path,
                    bridge=mb, chat=mc):
                logger.warning(
                    "relay hand-off state for %s/%s not durable — row "
                    "retry kept", pkey, target)
                return True
            if not self._relay_progress_note(pkey, target):
                logger.warning(
                    "relay progress note for %s/%s not durable — "
                    "hand-off state stays authoritative", pkey, target)
                return True
            return False

        # 2. Legacy-format entry without a visible entry: adopt it by moving
        #    it out of the wrapper-visible glob into our staged path.
        if legacy_path.exists():
            if not self._outbox_entry_matches(legacy_path, legacy_expected):
                logger.warning(
                    "relay mirror to %s: legacy outbox entry mismatches — "
                    "fail closed", target)
                return True
            if staged.exists():
                if not self._outbox_entry_matches(staged, expected):
                    logger.warning(
                        "relay mirror to %s: staged entry mismatches — "
                        "fail closed", target)
                    return True
                try:
                    legacy_path.unlink()
                except OSError as e:
                    logger.warning(
                        "relay mirror to %s: legacy duplicate unlink failed: "
                        "%s", target, e)
                    return True
            else:
                try:
                    os.replace(legacy_path, staged)
                except OSError as e:
                    logger.warning(
                        "relay mirror to %s: legacy entry adoption failed: %s",
                        target, e)
                    return True

        # 2b. A staged entry may still carry the legacy payload (renamed old
        #     entry, or crash between adoption and normalization): normalize
        #     it to the new-format expected payload while it is invisible.
        if staged.exists() and not self._outbox_entry_matches(staged, expected):
            if self._outbox_entry_matches(staged, legacy_expected):
                if not self._atomic_write_json(staged, expected):
                    logger.warning(
                        "relay mirror to %s: staged normalization failed",
                        target)
                    return True
            else:
                logger.warning(
                    "relay mirror to %s: staged entry mismatches — fail closed",
                    target)
                return True

        # 3. Durable created marker with no visible entry: either the wrapper
        #    already drained it (staged absent -> hand-off done, skip) or a
        #    crash hit between created and promote (staged present -> finish).
        if state == "created":
            if staged.exists():
                if not self._promote_staged_outbox(
                        mb, target, relay_text, meta, idempotency_key):
                    logger.warning(
                        "relay mirror to %s: staged promote failed after "
                        "created marker — retry kept", target)
                    return True
                if not self._relay_progress_note(pkey, target):
                    logger.warning(
                        "relay progress note for %s/%s not durable — "
                        "hand-off state stays authoritative", pkey, target)
                    return True
            return False

        # 4. Fresh/intent delivery: durable intent before any staging exists.
        if state != "intent":
            if not self._relay_progress_set(
                    pkey, target, "intent", row=row_path,
                    bridge=mb, chat=mc):
                logger.warning(
                    "relay hand-off intent for %s/%s not durable — "
                    "no outbox entry created", pkey, target)
                return True
        # 5. Ensure the staged (invisible) entry exists.
        if not staged.exists():
            result = await self._write_outbox(
                mb, target, text=relay_text, metadata=meta,
                idempotency_key=idempotency_key, staged=True,
            )
            ok = getattr(result, "success", result)
            if ok is not True:
                logger.warning(
                    "relay mirror to %s: staged outbox write failed — target "
                    "stays unserved for the retry", target)
                return True
        # 6. Durable created marker BEFORE the entry becomes visible.
        if not self._relay_progress_set(
                pkey, target, "created", row=row_path, bridge=mb, chat=mc):
            logger.warning(
                "relay hand-off state for %s/%s not durable — staged entry "
                "kept invisible for the retry", pkey, target)
            return True
        # 7. Atomic promotion staged -> visible (wrapper-visible *.json).
        if not self._promote_staged_outbox(
                mb, target, relay_text, meta, idempotency_key):
            logger.warning(
                "relay mirror to %s: staged promote failed — retry kept",
                target)
            return True
        if not self._relay_progress_note(pkey, target):
            # a failed progress note is NOT success: the row retries,
            # but the durable created record (and the visible entry)
            # means the retry will not mirror a second visible copy
            logger.warning(
                "relay progress note for %s/%s not durable — "
                "hand-off state stays authoritative", pkey, target)
            return True
        return False

    RELAY_PROGRESS_FILE = "relay_progress.json"
    RELAY_HANDOFF_DIR = "relay_handoff"
    RELAY_HANDOFF_MAX = 500
    RELAY_ROWLESS_RETENTION = 7 * 24 * 3600

    def _relay_key_lock(self, identity: str) -> asyncio.Lock:
        """Per-identity lock scoped to the current event loop."""
        loop = asyncio.get_running_loop()
        if getattr(self, "_relay_lock_loop", None) is not loop:
            self._relay_lock_loop = loop
            self._relay_locks = {}
        lock = self._relay_locks.get(identity)
        if lock is None:
            lock = self._relay_locks[identity] = asyncio.Lock()
        return lock

    @staticmethod
    def _relay_content_identity(sender_name: str, text: str) -> str:
        return "content-" + hashlib.sha256(
            f"{sender_name}|{text}".encode("utf-8")).hexdigest()[:16]

    @staticmethod
    def _legacy_relay_key(target: str, dedupe_key: str, progress_key: str,
                          sender_name: str, text: str) -> str:
        """25e2e7a outbox idempotency key: relay|<target>|<identity>."""
        legacy_identity = (
            dedupe_key or progress_key
            or UnifiedMixin._relay_content_identity(sender_name, text))
        return f"relay|{target}|{legacy_identity}"

    def _relay_progress_path(self):
        return (self._bridge_dir / self.RELAY_PROGRESS_FILE
                if self._bridge_dir else None)

    def _relay_handoff_dir(self):
        return (self._bridge_dir / self.RELAY_HANDOFF_DIR
                if self._bridge_dir else None)

    @staticmethod
    def _relay_state_digest(key: str, target: str) -> str:
        canon = json.dumps(
            ["relay_state", key, target],
            ensure_ascii=False, separators=(",", ":"))
        return hashlib.sha256(canon.encode("utf-8")).hexdigest()

    def _relay_marker_paths(self, key: str, target: str):
        d = self._relay_handoff_dir()
        if not d:
            return None, None
        digest = self._relay_state_digest(key, target)
        return (d / f"{digest}.intent.json",
                d / f"{digest}.created.json")

    def _relay_marker_write(self, path: Path, data: dict) -> bool:
        """Create-once marker file (atomic link; existing marker = success)."""
        if path.exists():
            return True
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
        except OSError as e:
            logger.warning("Cannot create relay handoff dir: %s", e)
            return False
        tmp = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
        try:
            tmp.write_text(
                json.dumps(data, ensure_ascii=False, indent=2), "utf-8")
            try:
                os.link(tmp, path)
            except FileExistsError:
                pass
            except OSError as e:
                logger.warning("Cannot write relay marker %s: %s", path, e)
                return False
            return True
        except OSError as e:
            logger.warning("Cannot write relay marker %s: %s", path, e)
            return False
        finally:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass

    def _relay_handoff_records(self) -> dict:
        """Read all v2 marker files -> {digest: record}."""
        d = self._relay_handoff_dir()
        if not d or not d.exists():
            return {}
        records = {}
        for path in sorted(d.glob("*.json")):
            name = path.name
            if name.endswith(".created.json"):
                kind = "created"
            elif name.endswith(".intent.json"):
                kind = "intent"
            else:
                continue
            base = name.rsplit(".", 2)[0]
            try:
                data = json.loads(path.read_text("utf-8"))
            except (OSError, ValueError):
                logger.warning("Unreadable relay handoff marker: %s", path)
                continue
            if not isinstance(data, dict):
                continue
            key = data.get("key")
            target = data.get("target")
            if not isinstance(key, str) or not isinstance(target, str):
                continue
            rec = records.setdefault(base, {
                "key": key, "target": target, "state": "",
                "row": None, "bridge": "", "chat": "", "ts": 0.0,
            })
            if data.get("row"):
                rec["row"] = data["row"]
            if data.get("bridge"):
                rec["bridge"] = data["bridge"]
            if data.get("chat"):
                rec["chat"] = data["chat"]
            try:
                rec["ts"] = max(rec["ts"], float(data.get("ts") or 0))
            except (TypeError, ValueError):
                pass
            if kind == "created":
                rec["state"] = "created"
            elif rec["state"] != "created":
                rec["state"] = "intent"
        return records

    def _relay_handoff_gc(self) -> None:
        """Eligibility-gated retention: never evict active evidence."""
        d = self._relay_handoff_dir()
        if not d or not d.exists():
            return
        records = self._relay_handoff_records()
        count = len(records)
        if count <= self.RELAY_HANDOFF_MAX:
            return
        now = time.time()
        for base, rec in sorted(records.items(),
                                key=lambda kv: kv[1].get("ts", 0.0)):
            if count <= self.RELAY_HANDOFF_MAX:
                break
            key, target = rec["key"], rec["target"]
            bridge, chat = rec.get("bridge", ""), rec.get("chat", "")
            if not bridge or not chat:
                continue  # cannot verify outbox absence -> keep
            idem = json.dumps(
                ["relay", bridge, chat, key],
                ensure_ascii=False, separators=(",", ":"))
            try:
                if (self._outbox_idempotency_path(bridge, idem).exists()
                        or self._outbox_staged_path(bridge, idem).exists()):
                    continue
            except OSError:
                continue
            row = rec.get("row")
            if row:
                try:
                    if Path(row).exists():
                        continue
                except OSError:
                    continue
            elif now - rec.get("ts", 0.0) < self.RELAY_ROWLESS_RETENTION:
                continue
            for suffix in (".created.json", ".intent.json"):
                try:
                    (d / f"{base}{suffix}").unlink(missing_ok=True)
                except OSError:
                    pass
            count -= 1
        if count > self.RELAY_HANDOFF_MAX:
            logger.warning(
                "relay handoff store above cap (%d > %d): active evidence "
                "retained", count, self.RELAY_HANDOFF_MAX)

    def _relay_progress_load(self) -> dict:
        """Durable per-(key, target) hand-off state.

        Mapping ``key -> target -> {"state": "intent" | "created", ...}``.
        v2 marker files are merged with the legacy ``relay_progress.json``
        (read-only; list values and dict records read back, ``created`` wins).
        """
        data = {}
        for rec in self._relay_handoff_records().values():
            entry = {"state": rec["state"], "ts": rec.get("ts", 0.0)}
            if rec.get("row"):
                entry["row"] = rec["row"]
            data.setdefault(rec["key"], {})[rec["target"]] = entry
        p = self._relay_progress_path()
        if not p or not p.exists():
            return data
        try:
            raw = json.loads(p.read_text("utf-8"))
        except (OSError, ValueError):
            return data
        if not isinstance(raw, dict):
            return data
        for key, value in raw.items():
            recs = data.setdefault(key, {})
            if isinstance(value, list):
                for t in value:
                    if isinstance(t, str):
                        recs[str(t)] = {"state": "created"}
            elif isinstance(value, dict):
                for target, rec in value.items():
                    if (isinstance(rec, dict)
                            and rec.get("state") in ("intent", "created")):
                        existing = recs.get(str(target))
                        if not (isinstance(existing, dict)
                                and existing.get("state") == "created"):
                            recs[str(target)] = {"state": rec["state"]}
        return data

    def _relay_progress_state(self, key: str, target: str) -> str:
        """Current durable hand-off state for one (key, target), or ''."""
        rec = self._relay_progress_load().get(key, {}).get(target)
        return str(rec.get("state", "")) if isinstance(rec, dict) else ""

    def _relay_progress_set(
        self, key: str, target: str, state: str,
        *, row: str | None = None, bridge: str = "", chat: str = "",
    ) -> bool:
        """Durably record one hand-off state transition (create-once marker).

        Monotone: ``created`` is terminal, ``intent`` never overwrites it.
        No shared-map read-modify-write, so concurrent writers cannot lose
        each other's transitions. Returns False only when the marker could
        not be made durable.
        """
        if state not in ("intent", "created"):
            return False
        intent_path, created_path = self._relay_marker_paths(key, target)
        if not intent_path:
            return True
        if created_path.exists():
            return True
        if state == "intent":
            if intent_path.exists():
                return True
            path = intent_path
        else:
            path = created_path
        record = {
            "key": key,
            "target": target,
            "state": state,
            "row": row,
            "bridge": bridge,
            "chat": chat,
            "ts": time.time(),
        }
        if not self._relay_marker_write(path, record):
            return False
        if state == "created":
            self._relay_handoff_gc()
        return True

    def _relay_progress_reset(self) -> None:
        """Clear all relay hand-off evidence (legacy file + v2 markers)."""
        d = self._relay_handoff_dir()
        if d and d.exists():
            for f in d.glob("*.json"):
                try:
                    f.unlink(missing_ok=True)
                except OSError:
                    pass
        p = self._relay_progress_path()
        if p:
            try:
                p.unlink(missing_ok=True)
            except OSError:
                pass

    def _relay_progress_note(self, dedupe_key: str, target: str) -> bool:
        """Legacy note hook: the durable created record is the evidence."""
        return self._relay_progress_state(dedupe_key, target) == "created"

    async def _send_reply(self, bridge: str, data: dict, message: str) -> None:
        """Write an outbox reply to the sender of a ``/unified`` command.

        Uses the ``~``-addressed routable form so the wrapper on the other
        end can route it back to the originating chat.
        """
        chat_id = (data.get("chat", {}) or {}).get("id", "") or data.get("sender", "")
        target = f"{bridge}~{chat_id}"
        result = await self._write_outbox(bridge, target, text=message)
        if getattr(result, "success", result) is False:
            raise RuntimeError(
                f"/unified command reply to {target} not accepted — the "
                "command is not confirmed, row stays for the retry")

    # ── /unified command handlers ────────────────────────────────────

    async def _handle_unified_command(
        self, bridge: str, data: dict, filepath: Path
    ) -> None:
        """Parse and dispatch a ``/unified`` command from an inbox message."""
        parts = (data.get("text", "") or "").split()
        # parts[0] == "/unified"
        sub = parts[1] if len(parts) > 1 else "help"
        args = parts[2:]

        # the dispatch dict is the single dispatch mechanism — every
        # subcommand maps to a ``_run_*`` wrapper with the uniform
        # (bridge, data, args) -> str signature, so argument parsing and the
        # exact usage strings live in one place per subcommand and can no
        # longer drift between two dispatch sites.
        dispatch = {
            "help": self._run_help,
            "create": self._run_create,
            "status": self._run_status,
            "join": self._run_join,
            "leave": self._run_leave,
            "exit": self._run_exit,
            "members": self._run_members,
            "mode": self._run_mode,
            "switch": self._run_switch,
            "send": self._run_send,
            "identity": self._run_identity,
            "set": self._run_set,
            "protokoll": self._run_protokoll,
        }
        handler = dispatch.get(sub)
        if handler is None:
            await self._send_reply(
                bridge, data,
                f"Unknown /unified command '{sub}'. Try /unified help.",
            )
        else:
            await self._send_reply(bridge, data, await handler(bridge, data, args))

        # The funnel's settle path unlinks the command row after the
        # durable confirmation landed (F02) — the handler never unlinks.

    # ── /unified subcommand wrappers ─────────────────────────
    #
    # One wrapper per subcommand with the uniform signature
    # (bridge, data, args) -> str. Each owns its argument parsing and the
    # exact usage strings; sync _cmd_* results are returned directly (an
    # async wrapper returning a str is awaited to a str by the caller).

    async def _run_help(self, bridge: str, data: dict, args: list) -> str:
        return self._unified_help_text()

    async def _run_create(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        if not name:
            return "Usage: /unified create <name>"
        return self._cmd_unified_create(bridge, data, name)

    async def _run_status(self, bridge: str, data: dict, args: list) -> str:
        return self._cmd_unified_status(bridge, data)

    async def _run_join(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        if not name:
            return "Usage: /unified join <name>"
        return self._cmd_unified_join(bridge, data, name)

    async def _run_leave(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        if not name:
            return "Usage: /unified leave <name>"
        return self._cmd_unified_leave(bridge, data, name)

    async def _run_exit(self, bridge: str, data: dict, args: list) -> str:
        return self._cmd_unified_exit(bridge, data)

    async def _run_members(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        if not name:
            return "Usage: /unified members <name>"
        return self._cmd_unified_members(bridge, data, name)

    async def _run_mode(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        mode = args[1] if len(args) > 1 else ""
        if not name or not mode:
            return "Usage: /unified mode <name> <participant|reactive|off|silent|protokoll>"
        return self._cmd_unified_mode(bridge, data, name, mode)

    async def _run_switch(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        if not name:
            return "Usage: /unified switch <name>"
        return self._cmd_unified_switch(bridge, data, name)

    async def _run_send(self, bridge: str, data: dict, args: list) -> str:
        name = args[0] if args else ""
        message = " ".join(args[1:]) if len(args) > 1 else ""
        if not name or not message:
            return "Usage: /unified send <name> <message>"
        return await self._cmd_unified_send(bridge, data, name, message)

    async def _run_identity(self, bridge: str, data: dict, args: list) -> str:
        # /unified identity claim <bridge>~<target>
        # /unified identity confirm <code>
        action = args[0] if args else ""
        if action == "claim":
            target = args[1] if len(args) > 1 else ""
            if not target:
                return "Usage: /unified identity claim <bridge>~<target>"
            return await self._cmd_unified_identity_claim(bridge, data, target)
        if action == "confirm":
            code = args[1] if len(args) > 1 else ""
            if not code:
                return "Usage: /unified identity confirm <code>"
            return self._cmd_unified_identity_confirm(bridge, data, code)
        return "Usage: /unified identity <claim|confirm> ..."

    async def _run_set(self, bridge: str, data: dict, args: list) -> str:
        # /unified set username <name>
        field = args[0] if args else ""
        if field == "username":
            name = " ".join(args[1:]) if len(args) > 1 else ""
            if not name:
                return "Usage: /unified set username <name>"
            return self._cmd_unified_set_username(bridge, data, name)
        return "Usage: /unified set username <name>"

    async def _run_protokoll(self, bridge: str, data: dict, args: list) -> str:
        # /unified protokoll open <thread> [sitzung]
        # /unified protokoll close <thread>
        action = args[0] if args else ""
        name = args[1] if len(args) > 1 else ""
        if action == "open":
            sitzung = args[2] if len(args) > 2 else ""
            if not name:
                return "Usage: /unified protokoll open <name> [sitzung]"
            return self._cmd_unified_protokoll_open(bridge, data, name, sitzung)
        if action == "close":
            if not name:
                return "Usage: /unified protokoll close <name>"
            return self._cmd_unified_protokoll_close(bridge, data, name)
        return "Usage: /unified protokoll <open|close> <name> [sitzung]"

    @staticmethod
    def _unified_help_text() -> str:
        return (
            "Unified Threads — commands (alias /u, e.g. /u c = /unified create):\n"
            "  /u c <name>                  create <name> — new thread\n"
            "  /u j <name>                  join <name> — join a thread\n"
            "  /u l <name>                  leave <name> — remove membership\n"
            "  /u s <name>                  switch <name> — set active thread\n"
            "  /u x                         exit — leave session, back to normal chat\n"
            "  /u d <name> <msg>            send <name> <msg> — one-shot multicast\n"
            "  /u me <name>                 members <name> — list members\n"
            "  /u st                        status — list your threads\n"
            "  /u m <name> <mode>           mode — participant | reactive | off | silent | protokoll\n"
            "  set username <name>          set your display name\n"
            "  identity claim <bridge>~<target>   claim you are also that identity\n"
            "  identity confirm <code>      confirm a claim with the code\n"
            "  protokoll open <name> [sitzung]    open a protokoll session (leader-only)\n"
            "  protokoll close <name>       close + write the protokoll artifact (leader-only)\n"
            "  /u h | /u ? | help           this help\n\n"
            "Members share one agent session across bridges. Reply to a "
            "thread with the address unified~<name> (multicast to all members)."
        )

    def _cmd_unified_create(self, bridge: str, data: dict, name: str) -> str:
        """Create a unified thread with the sender as first member."""
        if not name:
            return "Usage: /unified create <name>"
        existing = self._unified_threads.get(name)
        if existing is not None:
            if existing.get("members"):
                return f"Unified thread '{name}' already exists."
            # F19: an orphan placeholder left by the journal replay has
            # recovered content but no member metadata (no routing). The
            # create adopts the thread: the recovered content stays in its
            # buffer and the creator's membership makes it reachable again.
            member = self._unified_member_record(bridge, data)
            # F19: keep the pre-adoption shape so a failed persist rolls the
            # in-RAM membership back (the disk truth stays adopted=False)
            previous = {k: (k in existing, existing.get(k))
                        for k in ("name", "created_at", "created_by",
                                  "members", "aliases", "mode")}
            existing.setdefault("name", name)
            existing.setdefault("created_at", _now_iso())
            existing.setdefault("created_by", data.get("sender", ""))
            existing["members"] = {
                self._unified_member_key(bridge, data): member}
            existing.setdefault("aliases", [])
            existing.setdefault("mode", "participant")
            if not self._save_unified_threads():
                for key, (was_there, old_value) in previous.items():
                    if was_there:
                        existing[key] = old_value
                    else:
                        existing.pop(key, None)
                return f"Failed to persist adopted unified thread '{name}'."
            return (
                f"Adopted recovered unified thread '{name}' — you are the "
                f"first member. Reply to unified~{name}."
            )
        member = self._unified_member_record(bridge, data)
        self._unified_threads[name] = {
            "name": name,
            "created_at": _now_iso(),
            "created_by": data.get("sender", ""),
            "members": {self._unified_member_key(bridge, data): member},
            "aliases": [],
            "mode": "participant",
        }
        self._save_unified_threads()
        return f"Created unified thread '{name}'. You are the first member. Reply to unified~{name}."

    def _cmd_unified_status(self, bridge: str, data: dict) -> str:
        """List all unified threads, the merged identities, and usernames.

        The thread listing is unchanged; the trailing "Identities" section
        groups each canonical person's addresses (from the identity map) and
        shows the display name set via ``/unified set username``.
        """
        if not self._unified_threads and not self._identity_map:
            return "No unified threads yet. Create one with /unified create <name>."
        lines = ["Unified threads:"]
        for name, thread in self._unified_threads.items():
            n = len(thread.get("members", {}))
            lines.append(f"  • {name} — {n} member(s), mode={thread.get('mode', 'participant')}")
        # Identities section: show merged addresses per person + username.
        if self._identity_map:
            lines.append("")
            lines.append("Identities:")
            for person, entry in self._identity_map.items():
                if isinstance(entry, dict):
                    addrs = list(entry.get("aliases", []))
                    wrappers = entry.get("wrappers", {})
                    for w, alias in wrappers.items():
                        label = f"{w}:{alias}"
                        if label not in addrs:
                            addrs.append(label)
                else:
                    addrs = list(entry)
                display = self._usernames.get(person, person)
                lines.append(f"  • {display} ({person}) — {', '.join(addrs) or '(no aliases)'}")
        return "\n".join(lines)

    def _cmd_unified_members(self, bridge: str, data: dict, name: str) -> str:
        """List the members of a unified thread."""
        thread = self._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        members = thread.get("members", {})
        if not members:
            return f"Unified thread '{name}' has no members."
        lines = [f"Members of '{name}':"]
        for m in members.values():
            lines.append(f"  • {m['user_name']} ({m['user_id']}) — {m['bridge']}~{m['chat_id']}")
        return "\n".join(lines)

    def _cmd_unified_join(self, bridge: str, data: dict, name: str) -> str:
        """Add the sender as a member of a unified thread.

    # if the sender's canonical identity (per the identity map)
        is already a member, merge the new ``{bridge}:{chat_id}`` address
        into the existing member's ``addresses`` array instead of creating
        a duplicate entry. The primary member key stays the first address
        the person joined from; ``_find_unified_for_member`` also scans
        ``addresses`` so inbound messages from any merged bridge still
        route to the thread.
        """
        thread = self._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        key = self._unified_member_key(bridge, data)
        members = thread["members"]
        if key in members:
            return f"You are already a member of '{name}'."
        # dedup: same person from a second bridge → merge.
        person = self._resolve_identity(bridge, data.get("sender", ""))
        for m in members.values():
            if m.get("person") == person:
                addr = {
                    "bridge": bridge,
                    "chat_id": data.get("chat", {}).get("id", "") or data.get("sender", ""),
                    "user_id": data.get("sender", ""),
                }
                if addr not in m.setdefault("addresses", []):
                    m["addresses"].append(addr)
                self._save_unified_threads()
                self._paused_threads.get(person, set()).discard(name)
                self._save_paused_threads()
                return f"Joined unified thread '{name}'. Reply to unified~{name}."
        thread["members"][key] = self._unified_member_record(bridge, data)
        self._save_unified_threads()
        self._paused_threads.get(person, set()).discard(name)
        self._save_paused_threads()
        return f"Joined unified thread '{name}'. Reply to unified~{name}."

    def _cmd_unified_leave(self, bridge: str, data: dict, name: str) -> str:
        """Remove the sender from a unified thread."""
        thread = self._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        key = self._unified_member_key(bridge, data)
        if key not in thread.get("members", {}):
            return f"You are not a member of '{name}'."
        del thread["members"][key]
        self._save_unified_threads()
        return f"Left unified thread '{name}'."

    def _cmd_unified_exit(self, bridge: str, data: dict, name: str = "") -> str:
        """Leave the unified session and return to normal chat.

        Pauses the sender's routing out of the given thread (or all their
        threads if no name given): their messages from a member chat go back
        to the normal per-bridge chat (own agent session), even though they
        stay a member. Does NOT remove membership (that's `leave`). Re-enter
        with /unified switch <name> or /unified join <name>.
        """
        person = self._resolve_identity(bridge, data.get("sender", ""))
        paused = self._paused_threads.setdefault(person, set())
        if name:
            if name not in self._unified_threads:
                return f"Unified thread '{name}' not found."
            paused.add(name)
        else:
            # Exit all threads this person is a member of.
            for tname, thread in self._unified_threads.items():
                if self._person_in_thread(thread, person):
                    paused.add(tname)
        self._save_paused_threads()
        if name:
            return f"Exited unified thread '{name}'. Messages from its chats now go to the normal chat."
        return "Exited the unified session. Your messages now go to the normal chat."

    def _person_in_thread(self, thread: dict, person: str) -> bool:
        """Return True if ``person`` is a member of ``thread`` (by key or address)."""
        for key, m in thread.get("members", {}).items():
            if m.get("person") == person or m.get("user_id") == person:
                return True
            for addr in m.get("addresses", []):
                if addr.get("user_id") == person:
                    return True
        return False

    def _cmd_unified_mode(self, bridge: str, data: dict, name: str, mode: str) -> str:
        """Set the mode of a unified thread (implements the logic)."""
        thread = self._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        if mode not in self.UNIFIED_MODES:
            return f"Invalid mode '{mode}'. Valid: {', '.join(self.UNIFIED_MODES)}."
        thread["mode"] = mode
        self._save_unified_threads()
        return f"Mode of '{name}' set to '{mode}'."

    def _cmd_unified_switch(self, bridge: str, data: dict, name: str) -> str:
        """Set the user's active thread.

        Only allowed on threads the user is already a member of — switch is
        "pick which of my threads is active", not "join a new one". If the
        user isn't a member, reject with a clear message so they join first.
        The active thread is stored per canonical person (identity map),
        so the same person on two bridges switches once.
        """
        thread = self._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        person = self._resolve_identity(bridge, data.get("sender", ""))
        # Membership check: the person must be a member (via their canonical
        # identity) OR via any of their bridge addresses matching the sender.
        is_member = False
        for m in thread.get("members", {}).values():
            if m.get("person") == person:
                is_member = True
                break
            for addr in m.get("addresses", []):
                if addr.get("user_id") == data.get("sender", ""):
                    is_member = True
                    break
        if not is_member:
            return (
                f"You are not a member of '{name}'. "
                f"Join it first with /unified join {name}."
            )
        self._active_threads[person] = name
        # switching back into a thread unpauses it.
        self._paused_threads.get(person, set()).discard(name)
        self._save_active_threads()
        self._save_paused_threads()
        return f"Switched to unified thread '{name}'. Your messages now go there."

    async def _cmd_unified_send(
        self, bridge: str, data: dict, name: str, message: str
    ) -> str:
        """Send a one-shot message to a unified thread (multicast), without
        switching the active thread .

        Uses the existing ``send("unified~<name>", ...)`` multicast path —
        every member's routable address gets one outbox file. No membership
        check on the sender: the framework's auth already gates who may
        address the bridge, and ``send`` itself rejects unknown threads.
        """
        thread = self._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        if not message:
            return "Usage: /unified send <name> <message>"
        result = await self.send(f"unified~{name}", message)
        if result.success:
            return f"Sent to unified thread '{name}'."
        return f"Send failed: {result.error}"

    # ── Identity claim ─────────────────────────────────────────────

    async def _cmd_unified_identity_claim(
        self, bridge: str, data: dict, target: str
    ) -> str:
        """Claim that the sender is also the target identity.

        Sends a 6-digit code to the target bridge. The claim is only activated
        when the target confirms the code (``/unified identity confirm <code>``),
        proving control of both accounts (challenge-response). The pending
        claim is persisted to ``pending_claims.json`` so it survives a restart.
        """
        if "~" not in target:
            return "Usage: /unified identity claim <bridge>~<target>"
        target_bridge, _, target_id = target.partition("~")
        if target_bridge not in self._bridges:
            return (
                f"Unknown bridge '{target_bridge}'. "
                f"Registered: {', '.join(self._bridges) or '(none)'}"
            )
        source = f"{bridge}:{data.get('sender', '')}"
        code = f"{secrets.randbelow(1_000_000):06d}"
        claim_id = str(uuid.uuid4())[:8]
        self._pending_claims[claim_id] = {
            "code": code,
            "source": source,
            "target": target,
            "expires": time.time() + 300,  # 5 min
            "attempts": 0,
        }
        self._save_pending_claims()
        # Send the code to the target bridge so only someone who reads that
        # bridge can confirm (challenge-response).
        await self._write_outbox(target_bridge, target, text=f"Identity claim code: {code}")
        # the code is the challenge secret and proves control of the
        # *target* account. It must NOT be echoed back to the claimer — otherwise
        # anyone who can issue a claim can confirm it themselves without ever
        # reading the target bridge. The claimer only needs to know that a code
        # was sent and how the target confirms it.
        return (
            f"Claim sent. A 6-digit code was sent to {target}. "
            f"Have them confirm it with /unified identity confirm from {target_bridge}."
        )

    def _cmd_unified_identity_confirm(
        self, bridge: str, data: dict, code: str
    ) -> str:
        """Confirm an identity claim with the code.

        The confirm must come from the claimed target bridge/identity — only
        someone who reads the target bridge received the code, so matching it
        proves control of both accounts (challenge-response). On success the
        target alias is merged into the source person's identity-map entry and
        the pending claim is cleared.

        Two-pass flow: a wrong code is a FULL miss only when it
        matches none of the candidate claims — then every candidate gets an
        attempt and expired-counted ones are dropped (brute-force guard).
        A matching code confirms exactly that one claim and must not burn
        attempts on unrelated claims of the same bridge (review finding
        2026-09-13: same-bridge griefing; the 2026-08-11 fix only covered
        the cross-bridge case).
        """
        now = time.time()
        # Candidates: open, unexpired claims whose TARGET bridge matches the
        # sender's bridge (as before).
        candidates = [
            (claim_id, claim)
            for claim_id, claim in list(self._pending_claims.items())
            if claim["target"].partition("~")[0] == bridge
            and now <= claim["expires"]
        ]
        # Pass 1 (match): confirm the one claim whose code matches — no
        # attempt is counted anywhere on a hit.
        for claim_id, claim in candidates:
            if claim["code"] != code:
                continue
            # The confirm must come from the target bridge/identity.
            target_bridge, _, target_id = claim["target"].partition("~")
            if bridge != target_bridge or data.get("sender", "") != target_id:
                return "Confirm must come from the claimed target identity."
            # Merge: add the target alias to the source person.
            source_bridge, _, source_id = claim["source"].partition(":")
            person = self._resolve_identity(source_bridge, source_id)
            entry = self._identity_map.get(person)
            if isinstance(entry, dict):
                entry.setdefault("aliases", [])
                entry.setdefault("wrappers", {})
                if target_id not in entry["aliases"]:
                    entry["aliases"].append(target_id)
                entry["wrappers"][target_bridge] = target_id
            elif isinstance(entry, list):
                # legacy bare list → upgrade to current shape
                if target_id not in entry:
                    entry.append(target_id)
                self._identity_map[person] = {
                    "aliases": entry,
                    "wrappers": {target_bridge: target_id},
                }
            else:
                # no entry yet → create one
                self._identity_map[person] = {
                    "aliases": [source_id, target_id],
                    "wrappers": {source_bridge: source_id, target_bridge: target_id},
                }
            self._save_identity_map()
            del self._pending_claims[claim_id]
            self._save_pending_claims()
            return f"Confirmed. {source_id} and {target_id} are now the same person."
        # Pass 2 (miss): the code matched no candidate — count one attempt on
        # every candidate and drop those that reach the attempt cap. This
        # stays the brute-force guard against code guessing on one's own
        # claim (review finding 2026-08-10); cross- and same-bridge
        # bystanders are only touched on a genuine miss.
        changed = bool(candidates)
        for claim_id, claim in candidates:
            claim["attempts"] = claim.get("attempts", 0) + 1
            if claim["attempts"] >= self.IDENTITY_CONFIRM_MAX_ATTEMPTS:
                del self._pending_claims[claim_id]
        # Expired candidates were filtered out above; purge them from the
        # persisted map so expired claims do not linger.
        expired = [
            claim_id
            for claim_id, claim in self._pending_claims.items()
            if claim["target"].partition("~")[0] == bridge and time.time() > claim["expires"]
        ]
        for claim_id in expired:
            del self._pending_claims[claim_id]
            changed = True
        if changed:
            self._save_pending_claims()
        return "Invalid or unknown code."

    def _cmd_unified_set_username(self, bridge: str, data: dict, name: str) -> str:
        """Set the display name of the sender's canonical person.

        Stored per canonical person (identity map) so the same person on two
        bridges sets it once. Persisted to ``usernames.json``.
        """
        if not name:
            return "Usage: /unified set username <name>"
        person = self._resolve_identity(bridge, data.get("sender", ""))
        self._usernames[person] = name
        self._save_usernames()
        return f"Username set to '{name}'."

    # ── protokoll lifecycle ──────────────────────────────────

    def _safe_protokoll_name(self, raw: str) -> str | None:
        """Filesystem-safe protokoll sitzung/thread leaf name.

        Mirrors :meth:`_resolve_media_path`: the candidate artifact path is
        canonicalized and must stay under ``<bridge_dir>/protokoll``; a
        crafted ``../``-traversal (or absolute path) escapes the bridge
        tree and is rejected (returns ``None``). The returned name is the
        ``Path(raw).name`` basename so nested separators collapse to a
        single leaf — the artifact always lands at
        ``<bridge_dir>/protokoll/<thread>/<basename>.md``.
        """
        if not raw or not self._bridge_dir:
            return None
        base = self._bridge_dir / "protokoll"
        candidate = (base / f"{raw}.md")
        try:
            resolved = candidate.resolve()
        except (OSError, ValueError):
            return None
        if not resolved.is_relative_to(self._bridge_dir.resolve()):
            logger.warning(
                "Rejecting protokoll name escaping bridge dir: %r (resolved: %s)",
                raw, resolved,
            )
            return None
        leaf = Path(raw).name
        if not leaf or leaf in (".", ".."):
            return None
        return leaf

    def _protokoll_dir(self, thread_name: str) -> Path:
        """Directory where protokoll artifacts are stored: <bridge_dir>/protokoll/<thread>/.

    # the thread name is used as a filesystem directory component and
        must never escape the ``protokoll`` root. A crafted name like ``../../evil``
        (or an absolute path) is collapsed to its basename leaf, so the artifact
        always lands under ``<bridge_dir>/protokoll/<basename>/``. Lookup by the
        original thread name is unaffected — this only sanitizes the on-disk dir.
        """
        if not self._bridge_dir:
            return Path()
        leaf = Path(thread_name).name
        if not leaf or leaf in (".", ".."):
            return Path()
        return self._bridge_dir / "protokoll" / leaf

    def _cmd_unified_protokoll_open(
        self, bridge: str, data: dict, name: str, sitzung: str = ""
    ) -> str:
        """Open a protokoll session (leader-only).

        ``/unified protokoll open <thread> [sitzung]`` — the sender must be
        the thread leader (``created_by``). Records an active ``protokoll``
        state on the thread that the inbound path appends messages to.
        The session name defaults to the thread name.
        """
        thread = self._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        sender = data.get("sender", "")
        if sender != thread.get("created_by", ""):
            return "Protokoll is leader-only. Only the thread creator can open a session."
        # sanitize the sitzung name BEFORE storing it. A malicious
        # name like `../../evil` would otherwise escape the protokoll dir
        # when the artifact is written on close.
        raw_sitzung = sitzung or name
        sitzung_name = self._safe_protokoll_name(raw_sitzung)
        if sitzung_name is None:
            return (
                f"Invalid protokoll session name '{raw_sitzung}': name must "
                f"not escape the protokoll directory."
            )
        had_prot = "protokoll" in thread
        previous_prot = thread.get("protokoll")
        previous_mode = thread.get("mode")
        thread["protokoll"] = {
            "name": sitzung_name,
            "opened_at": _now_iso(),
            "opened_by": sender,
            "messages": [],
        }
        thread["mode"] = "protokoll"
        if not self._save_unified_threads():
            # a failed state write must not report a successful open: roll
            # the in-RAM mutation back (the disk truth is the old state)
            if had_prot:
                thread["protokoll"] = previous_prot
            else:
                thread.pop("protokoll", None)
            if previous_mode is None:
                thread.pop("mode", None)
            else:
                thread["mode"] = previous_mode
            return (
                f"Failed to persist protokoll open for '{name}' — the "
                f"state write failed; the session is NOT open."
            )
        return (
            f"Protokoll session '{sitzung_name}' opened for '{name}'. "
            f"Incoming messages are collected; close with "
            f"/unified protokoll close {name}."
        )

    def _cmd_unified_protokoll_close(
        self, bridge: str, data: dict, name: str
    ) -> str:
        """Close the protokoll session and write the artifact (leader-only).

        Renders the collected messages as Markdown under
        ``<bridge_dir>/protokoll/<thread>/<sitzung>.md`` and clears the
        live ``protokoll`` state. If no session is open, replies with a
        hint instead.
        """
        thread = self._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        sender = data.get("sender", "")
        if sender != thread.get("created_by", ""):
            return "Protokoll is leader-only. Only the thread creator can close a session."
        prot = thread.get("protokoll")
        if not prot:
            return (
                f"No open protokoll session for '{name}'. "
                f"Open one with /unified protokoll open {name}."
            )
        # re-sanitize the stored sitzung name (defence-in-depth —
        # an older adapter version may have accepted a traversal name, or
        # the persistence file may have been tampered with). The artifact
        # path is built from this name; refuse to write if it escapes.
        raw_sitzung = prot.get("name", name)
        sitzung_name = self._safe_protokoll_name(raw_sitzung)
        if sitzung_name is None:
            logger.warning(
                "Rejecting protokoll close with unsafe stored name %r (thread=%s)",
                raw_sitzung, name,
            )
            return (
                f"Invalid protokoll session name '{raw_sitzung}': name "
                f"escapes the protokoll directory. Artifact not written."
            )
        out_dir = self._protokoll_dir(name)
        try:
            _mkdir_private(out_dir)  # owner-only, umask-independent
        except OSError as e:
            return f"Failed to create protokoll dir: {e}"
        lines = [
            f"# Protokoll: {sitzung_name}",
            "",
            f"- Thread: {name}",
            f"- Opened: {prot.get('opened_at', '')}",
            f"- Closed: {_now_iso()}",
            f"- Leader: {prot.get('opened_by', sender)}",
            "",
            "## Verlauf",
            "",
        ]
        msgs = prot.get("messages", [])
        if not msgs:
            lines.append("_Keine Nachrichten gesammelt._")
            lines.append("")
            lines.append(
                "> Hinweis: Diese Sitzung wurde nachträglich angelegt. Die "
                "Zusammenfassung der Historie übernimmt der Agent auf Anforderung."
            )
            lines.append("")
        else:
            for m in msgs:
                ts = m.get("ts", "")
                who = m.get("sender_name") or m.get("sender", "")
                lines.append(f"### {ts} — {who}")
                lines.append("")
                lines.append(m.get("text", ""))
                lines.append("")
        artifact = out_dir / f"{sitzung_name}.md"
        try:
            artifact.write_text("\n".join(lines), "utf-8")
        except OSError as e:
            return f"Failed to write protokoll artifact: {e}"
        # Clear the live state and revert to participant mode.
        previous_prot = prot
        previous_mode = thread.get("mode")
        thread["protokoll"] = None
        thread["mode"] = "participant"
        if not self._save_unified_threads():
            # the artifact landed, but the state write did not: report the
            # failure instead of a successful close and keep the session
            # open in RAM (the disk truth is still the open session)
            thread["protokoll"] = previous_prot
            if previous_mode is None:
                thread.pop("mode", None)
            else:
                thread["mode"] = previous_mode
            return (
                f"Failed to persist protokoll close for '{name}' — the "
                f"state write failed; the session is still open (artifact "
                f"was written to {artifact})."
            )
        return (
            f"Protokoll session '{sitzung_name}' closed. "
            f"Artifact: {artifact}"
        )

