"""Unified module — unified thread store, membership routing and service composition.

Docking point: constructor takes the host collaborator; public methods
are the module API, private names stay for the compatibility facade.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from .config import _now_iso
from .state import StateCorrupt, _migrate_unified_state, _migrated_copy, load_unified_state
from .log import get_logger

_log = get_logger("unified")


class UnifiedStore:
    """UnifiedStore — see module docstring."""

    UNIFIED_MODES = ("participant", "reactive", "off", "silent", "protokoll")
    def __init__(self, host):
        self._host = host
        host._unified_threads = {}
        host._unified_state_unreadable = False
        host._active_threads = {}
        host._paused_threads = {}

    def _unified_path(self) -> Path:
        """Path to the unified_threads.json persistence file."""
        return self._host._bridge_dir / "unified_threads.json" if self._host._bridge_dir else Path()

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
        self._host._unified_threads = {}
        self._host._unified_state_unreadable = False
        self._host._migration_stamped_euids = set()
        self._host._ensure_pending_undo_loaded()
        p = self._host._unified_path() if self._host._bridge_dir else None
        try:
            self._host._unified_threads = load_unified_state(p)
        except StateCorrupt as e:
            self._host._unified_state_unreadable = True
            _log.error(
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
            _migrated_copy(self._host._unified_threads)
        except StateCorrupt as e:
            self._host._unified_state_unreadable = True
            _log.error(
                "unified_threads.json cannot be migrated to the current "
                "schema — state writes refused: %s", e)
            return
        self._host._migrate_legacy_mids()
        # The replay's own state write is the file's first persist in this
        # path: it must already store the migrated target schema (N7).
        self._host._unified_migrate_on_save = True
        try:
            self._host._replay_flush_journal()  # restart replay (crash-safe pending batch)
        finally:
            self._host._unified_migrate_on_save = False
        self._host._migration_stamped_euids = set()
        try:
            _migrate_unified_state(
                self._host._unified_threads,
                new_euids=self._host._migration_stamped_euids)
        except StateCorrupt as e:
            self._host._unified_state_unreadable = True
            _log.error(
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
        p = self._host._unified_path() if self._host._bridge_dir else None
        try:
            return load_unified_state(p)
        except StateCorrupt as e:
            _log.warning(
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
        if self._host._unified_state_unreadable:
            _log.error(
                "refusing to write unified_threads.json — the existing file "
                "is unreadable or corrupt; repair or remove it first")
            return False
        if getattr(self._host, "_unified_migrate_on_save", False):
            # Replay path (N7): the first persist stores the migrated
            # target schema while the journal's classification still
            # works on the pre-revision entries.
            try:
                _migrate_unified_state(self._host._unified_threads)
            except StateCorrupt as e:
                _log.error(
                    "refusing to write unified_threads.json — the migration "
                    "to the current schema failed: %s", e)
                return False
        p = self._host._unified_path()
        if not p:
            return False
        return bool(self._host._atomic_write_json(p, self._host._unified_threads))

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
        for name, thread in self._host._unified_threads.items():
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

    def _active_threads_path(self) -> Path:
        """Path to the ``active_threads.json`` persistence file."""
        return self._host._bridge_dir / "active_threads.json" if self._host._bridge_dir else Path()

    def _load_active_threads(self) -> None:
        """Load the active_thread map from ``active_threads.json`` (best-effort).

        Missing or unreadable files reset ``_active_threads`` to an empty
        dict so the adapter keeps running instead of crashing on a bad file.
        """
        self._host._active_threads = {}
        p = self._host._active_threads_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
            if isinstance(data, dict):
                self._host._active_threads = data
        except (json.JSONDecodeError, OSError) as e:
            _log.warning("Bad active_threads.json: %s", e)

    def _save_active_threads(self) -> None:
        """Persist the active_thread map to ``active_threads.json`` (atomic write)."""
        p = self._host._active_threads_path()
        if not p:
            return
        self._host._atomic_write_json(p, self._host._active_threads)

    def _paused_threads_path(self) -> Path:
        """Path to the ``paused_threads.json`` persistence file."""
        return self._host._bridge_dir / "paused_threads.json" if self._host._bridge_dir else Path()

    def _load_paused_threads(self) -> None:
        """Load paused threads from ``paused_threads.json`` (best-effort)."""
        self._host._paused_threads = {}
        p = self._host._paused_threads_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
            if isinstance(data, dict):
                self._host._paused_threads = {
                    k: set(v) if isinstance(v, list) else set()
                    for k, v in data.items()
                }
        except (json.JSONDecodeError, OSError) as e:
            _log.warning("Bad paused_threads.json: %s", e)

    def _save_paused_threads(self) -> None:
        """Persist paused threads to ``paused_threads.json`` (atomic write)."""
        p = self._host._paused_threads_path()
        if not p:
            return
        serializable = {k: sorted(v) for k, v in self._host._paused_threads.items()}
        self._host._atomic_write_json(p, serializable)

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
            "person": self._host._resolve_identity(bridge, user_id),
            "joined_at": _now_iso(),
            "addresses": [{"bridge": bridge, "chat_id": chat_id, "user_id": user_id}],
        }

    def threads(self):
        return self._host._unified_threads

    def route(self, row):
        """Docking point: route one inbound row to direct/unified/command/drop."""
        from .contracts import RouteDecision
        text = (row.text or "").strip()
        if text.startswith("/unified") or text.startswith("/u "):
            return RouteDecision(kind="command", chat_type=row.chat_type)
        name = self._find_unified_for_member(row.bridge, row.chat_id)
        if name:
            return RouteDecision(kind="unified", unified_thread=name,
                                 chat_type=row.chat_type)
        return RouteDecision(kind="direct", chat_type=row.chat_type)



class UnifiedService:
    """UnifiedService — see module docstring."""

    def __init__(self, host, *, store, identity, relay, commands, protokoll):
        self._host = host
        self.store = store
        self.identity = identity
        self.relay = relay
        self.commands = commands
        self.protokoll = protokoll

    def find_for_member(self, bridge, chat_id):
        return self.store._find_unified_for_member(bridge, chat_id)

    def route(self, row):
        return self.store.route(row)

