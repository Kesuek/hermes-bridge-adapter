"""Unified module — unified thread store, membership management and fan-out.

Docking point: constructor takes the host collaborator; public methods
are the module API, private names stay for the compatibility facade.

Fan-out expands a thread into one ``Copy`` per member except the sender;
copy-key durability helpers (introduced with the former relay module)
live here because they protect the copy keys.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import time
import uuid
from pathlib import Path
from .config import _now_iso
from .contracts import Copy, Envelope, Target
from .state import (
    StateCorrupt, _adaptive_restore, _adaptive_snapshot,
    _migrate_unified_state, _migrated_copy, load_unified_state,
)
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
            if thread.get("_llm_direct"):
                continue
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

    # ── Stage D: member management and fan-out ─────────────────────────

    def list_threads(self):
        """List the managed thread names (direct-message buffer state excluded)."""
        return [name for name, thread in self._host._unified_threads.items()
                if not (isinstance(thread, dict) and thread.get("_llm_direct"))]

    def members(self, name):
        """Return the member map of one thread (empty for unknown)."""
        thread = self._host._unified_threads.get(name) or {}
        return dict(thread.get("members", {}))

    def identities(self, name):
        """Return the address identities of all members of one thread."""
        out = []
        for member in self.members(name).values():
            if not isinstance(member, dict):
                continue
            pairs = [(member.get("bridge"), member.get("chat_id"))]
            for addr in member.get("addresses") or []:
                if isinstance(addr, dict):
                    pairs.append((addr.get("bridge"), addr.get("chat_id")))
            for mb, mc in pairs:
                if mb and mc:
                    label = "llm" if mb == "llm" or mc == "llm" else f"{mb}~{mc}"
                    if label not in out:
                        out.append(label)
        return out

    def add_member(self, name, bridge, chat_id, user_id="", user_name=""):
        """Add one address member to a thread (idempotent)."""
        thread = self._host._unified_threads.get(name)
        if thread is None:
            return False
        key = f"{bridge}:{chat_id}"
        members = thread.setdefault("members", {})
        if key in members:
            return True
        person = self._host._resolve_identity(bridge, user_id or chat_id)
        members[key] = {
            "bridge": bridge,
            "chat_id": chat_id,
            "user_id": user_id or chat_id,
            "user_name": user_name or user_id or chat_id,
            "person": person,
            "joined_at": _now_iso(),
            "addresses": [{
                "bridge": bridge, "chat_id": chat_id,
                "user_id": user_id or chat_id,
            }],
        }
        self._host._save_unified_threads()
        return True

    def remove_member(self, name, bridge, chat_id):
        """Remove one address member from a thread."""
        thread = self._host._unified_threads.get(name)
        if thread is None:
            return False
        key = f"{bridge}:{chat_id}"
        if key not in thread.get("members", {}):
            return False
        del thread["members"][key]
        self._host._save_unified_threads()
        return True

    @staticmethod
    def _copy_key(thread_name, occurrence_key, sender_key, mb, mc):
        canon = json.dumps(
            ["copy", thread_name, occurrence_key or sender_key, mb, mc],
            ensure_ascii=False, separators=(",", ":"))
        return "copy-" + hashlib.sha256(canon.encode("utf-8")).hexdigest()[:24]

    ADDR_TOKEN_PREFIX = "addr:"
    PERSON_TOKEN_PREFIX = "person:"
    SYSTEM_TOKEN_PREFIX = "system:"

    @staticmethod
    def _addr_tokens(bridge: str, value: str) -> set[str]:
        """Typed address tokens for one (bridge, value) pair.

        Only qualified forms enter the token space — bare user names,
        chat ids or bridge names never do (two people on different bridges
        can share a local handle and must not be treated as one sender).
        """
        b = str(bridge or "")
        v = str(value or "")
        if not b or not v:
            return set()
        return {f"{UnifiedStore.ADDR_TOKEN_PREFIX}{b}~{v}",
                f"{UnifiedStore.ADDR_TOKEN_PREFIX}{b}:{v}"}

    @staticmethod
    def _person_token(label: str) -> str | None:
        """Typed person token (system keywords share no namespace)."""
        text = str(label or "")
        if not text:
            return None
        return f"{UnifiedStore.PERSON_TOKEN_PREFIX}{text}"

    @staticmethod
    def _system_token(name: str) -> str:
        """Typed system-origin token (``cron`` / ``llm``)."""
        return f"{UnifiedStore.SYSTEM_TOKEN_PREFIX}{name}"

    @staticmethod
    def _split_sender(value: str) -> tuple[str, str]:
        """Split a possibly qualified identity string into (bridge, user)."""
        text = str(value or "").strip()
        if "~" in text:
            bridge, _, user = text.partition("~")
            return bridge, user
        if ":" in text:
            bridge, _, user = text.partition(":")
            return bridge, user
        return "", text

    def _lookup_person(self, bridge: str, user: str) -> tuple[str, bool]:
        """Resolve (bridge, user) -> (label, known) against the host identity."""
        lookup = getattr(self._host, "_lookup_identity", None)
        if callable(lookup):
            try:
                label, known = lookup(bridge, user)
            except Exception:  # identity trouble never breaks fan-out
                return str(user or ""), False
            return str(label or ""), bool(known)
        resolve = getattr(self._host, "_resolve_identity", None)
        if callable(resolve):
            try:
                label = str(resolve(bridge, user) or "")
            except Exception:  # identity trouble never breaks fan-out
                return str(user or ""), False
            return label, bool(label and label != user)
        return str(user or ""), False

    def _sender_tokens(self, sender) -> set[str]:
        if sender is None:
            return set()
        tokens: set[str] = set()
        if isinstance(sender, Envelope):
            origin = str(getattr(sender, "origin", "bridge") or "bridge")
            bridge = str(getattr(sender, "bridge", "") or "")
            raw_sender = str(getattr(sender, "sender", "") or "")
            if origin in ("llm", "cron"):
                tokens.add(self._system_token(origin))
            sb, su = self._split_sender(raw_sender)
            if sb:
                tokens |= self._addr_tokens(sb, su)
            elif raw_sender in ("llm", "cron") and not bridge:
                tokens.add(self._system_token(raw_sender))
            else:
                tokens |= self._addr_tokens(bridge, su)
            tokens |= self._addr_tokens(
                bridge, str(getattr(sender, "chat_id", "") or ""))
            return tokens
        if isinstance(sender, dict):
            bridge = str(sender.get("bridge") or "")
            user = str(sender.get("sender") or sender.get("user_id") or "")
            chat = str(sender.get("chat_id") or "")
            tokens |= self._addr_tokens(bridge, user)
            tokens |= self._addr_tokens(bridge, chat)
            return tokens
        text = str(sender).strip()
        if not text:
            return set()
        bridge, user = self._split_sender(text)
        if bridge:
            tokens |= self._addr_tokens(bridge, user)
        else:
            tokens.add(self._system_token(text))  # system keyword such as llm / cron
        return tokens

    def _sender_person(self, sender) -> str:
        """Typed person token for a mapped identity (empty when unmapped).

        Unknown identities are not tokens: a bare raw id would collide with
        same-named users on other bridges. A real identity-map hit counts
        even when the canonical label equals the raw id.
        """
        bridge = user = ""
        if isinstance(sender, Envelope):
            if getattr(sender, "origin", "bridge") in ("llm", "cron"):
                return ""
            bridge = str(getattr(sender, "bridge", "") or "")
            raw = str(getattr(sender, "sender", "") or "")
            sb, su = self._split_sender(raw)
            bridge, user = (sb or bridge), su
        elif isinstance(sender, dict):
            bridge = str(sender.get("bridge") or "")
            raw = str(sender.get("sender") or sender.get("user_id") or "")
            sb, su = self._split_sender(raw)
            bridge, user = (sb or bridge), su
        else:
            text = str(sender).strip()
            bridge, user = self._split_sender(text)
        if not bridge or not user:
            return ""
        label, known = self._lookup_person(bridge, user)
        if not known:
            return ""
        return self._person_token(label) or ""

    def _member_tokens(self, member) -> set[str]:
        tokens: set[str] = set()
        pairs = [(member.get("bridge"), member.get("chat_id"),
                  member.get("user_id"))]
        for addr in member.get("addresses") or []:
            if isinstance(addr, dict):
                pairs.append((addr.get("bridge"), addr.get("chat_id"),
                              addr.get("user_id")))
        for mb, mc, mu in pairs:
            tokens |= self._addr_tokens(mb, mu)
            tokens |= self._addr_tokens(mb, mc)
        person = str(member.get("person") or "")
        token = self._person_token(person)
        if token:
            tokens.add(token)
        for mb, _mc, mu in pairs:
            if not mb or not mu:
                continue
            label, known = self._lookup_person(str(mb), str(mu))
            if known:
                token = self._person_token(label)
                if token:
                    tokens.add(token)
        if (str(member.get("bridge") or "") == "llm"
                or str(member.get("chat_id") or "") == "llm"):
            tokens.add(self._system_token("llm"))
        return tokens

    def _origin(self, sender, envelope, origin_chat_id: str):
        """Describe the sending origin for address matching and labelling.

        Returns ``(system, bridge, sender_id, chat_id, bridge_only)``:
        ``system`` is ``cron``/``llm`` for system origins, ``bridge`` the
        source bridge and ``sender_id`` the source user id. A bare bridge
        string marks the legacy caller form in ``bridge_only``.
        """
        system = ""
        ob = os_ = oc = ""
        bridge_only = ""
        chat = str(origin_chat_id or "")
        if isinstance(sender, Envelope):
            origin = str(sender.origin or "bridge")
            if origin in ("llm", "cron"):
                system = origin
            else:
                ob = str(sender.bridge or "")
                raw = str(sender.sender or "")
                sb, su = self._split_sender(raw)
                if sb:
                    ob = ob or sb
                    os_ = su
                elif raw in ("llm", "cron") and not ob:
                    system = raw
                else:
                    os_ = raw
            oc = chat or str(sender.chat_id or "")
        elif isinstance(sender, dict):
            ob = str(sender.get("bridge") or "")
            raw = str(sender.get("sender") or sender.get("user_id") or "")
            sb, su = self._split_sender(raw)
            if sb:
                ob = ob or sb
                os_ = su
            else:
                os_ = raw
            oc = chat or str(sender.get("chat_id") or "")
        else:
            raw = str(sender or "").strip()
            sb, su = self._split_sender(raw)
            if sb:
                ob, os_ = sb, su
                oc = chat
            elif raw in ("llm", "cron"):
                system = raw
                oc = chat
            elif raw:
                bridge_only = raw
        return system, ob, os_, oc, bridge_only

    def author_label(self, sender, *, envelope=None, label=None,
                     origin_chat_id="", fallback="") -> str:
        """Display label of the original author for the forward text."""
        if label:
            return str(label)
        system, ob, os_, oc, _bridge_only = self._origin(
            sender, envelope, origin_chat_id)
        if system:
            name = getattr(envelope, "sender_name", "") if isinstance(
                envelope, Envelope) else ""
            return str(name or system)
        if ob:
            person, _known = self._lookup_person(ob, os_)
            usernames = getattr(self._host, "_usernames", None) or {}
            name = usernames.get(person) if person else None
            if name:
                return str(name)
            return f"{ob}~{oc or os_}"
        if fallback:
            return str(fallback)
        if isinstance(envelope, Envelope) and envelope.sender_name:
            return str(envelope.sender_name)
        return "unknown"

    @staticmethod
    def _skip_address(mb: str, mc: str, mu: str, *, system: str, ob: str,
                      os_: str, oc: str, bridge_only: str) -> bool:
        """Skip exactly the address the message came from (pure address match).

        No identity or person label participates here: a member's other
        addresses still receive the forward. System origins never skip over
        person labels; the LLM origin only skips its own ``llm`` address.
        """
        if bridge_only:
            return mb == bridge_only
        if system:
            return system == "llm" and (mb == "llm" or mc == "llm")
        if not ob or mb != ob:
            return False
        if oc and mc == oc:
            return True
        if os_ and mc == os_:
            return True
        if os_ and mu == os_:
            return True
        return False

    @staticmethod
    def _forward_envelope(thread_name: str, author_label: str,
                          text: str) -> Envelope:
        """Build a NEW envelope per copy: the unified module is the sender."""
        return Envelope(
            id=str(uuid.uuid4()),
            origin="unified",
            sender=f"unified~{thread_name}",
            sender_name=thread_name,
            thread_id=thread_name,
            text=f"{author_label} wrote: {text}",
        )

    def expand(self, thread, sender="", *, occurrence_key="", text="",
               envelope=None, label=None, origin_chat_id=""):
        """Expand one thread into one forward per member address except origin.

        Forwarding is a pure address match: every member address except the
        exact originating address receives its own new envelope authored by
        the unified module (``origin="unified"``) carrying one
        ``<author_label> wrote: <text>`` prefix. A member address without a
        bridge or target yields a copy with a drop target instead of
        aborting the other addresses.
        """
        if isinstance(thread, str):
            thread_name = thread
            thread_obj = self._host._unified_threads.get(thread)
        elif isinstance(thread, dict):
            thread_obj = thread
            thread_name = str(thread.get("name") or "")
        else:
            return []
        if not isinstance(thread_obj, dict):
            return []
        if not text and isinstance(envelope, Envelope):
            text = envelope.text
        system, ob, os_, oc, bridge_only = self._origin(
            sender, envelope, origin_chat_id)
        author = self.author_label(
            sender, envelope=envelope, label=label,
            origin_chat_id=origin_chat_id)
        sender_tokens = self._sender_tokens(sender)
        person = self._sender_person(sender)
        if person:
            sender_tokens.add(person)
        sender_key = "|".join(sorted(sender_tokens))
        copies = []
        seen = set()
        for member in (thread_obj.get("members") or {}).values():
            if not isinstance(member, dict):
                continue
            pairs = [(member.get("bridge"), member.get("chat_id"),
                      member.get("user_id"))]
            for addr in member.get("addresses") or []:
                if isinstance(addr, dict):
                    pairs.append((addr.get("bridge"), addr.get("chat_id"),
                                  addr.get("user_id")))
            for mb, mc, mu in pairs:
                mb = str(mb or "")
                mc = str(mc or "")
                mu = str(mu or "")
                if self._skip_address(
                        mb, mc, mu, system=system, ob=ob, os_=os_, oc=oc,
                        bridge_only=bridge_only):
                    continue
                if not mb or not mc:
                    copies.append(Copy(
                        copy_key=self._copy_key(
                            thread_name, occurrence_key, sender_key, mb, mc),
                        target=Target(
                            scope="drop", drop_reason="invalid_target",
                            detail="fan-out member address has no bridge or target"),
                        envelope=self._forward_envelope(
                            thread_name, author, text),
                    ))
                    continue
                if (mb, mc) in seen:
                    continue
                seen.add((mb, mc))
                if mb == "llm" or mc == "llm":
                    target = Target(scope="llm", session="llm")
                else:
                    target = Target(
                        scope="bridge", bridge=mb, recipient=mc,
                        session=f"{mb}~{mc}")
                copies.append(Copy(
                    copy_key=self._copy_key(
                        thread_name, occurrence_key, sender_key, mb, mc),
                    target=target,
                    envelope=self._forward_envelope(thread_name, author, text),
                ))
        return copies



def expand_thread(host, thread, sender="", **kwargs):
    """Module-level fan-out entry point (no store instance required)."""
    store = object.__new__(UnifiedStore)
    store._host = host
    return store.expand(thread, sender, **kwargs)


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

    def expand(self, thread, sender="", **kwargs):
        return self.store.expand(thread, sender, **kwargs)

    def list_threads(self):
        return self.store.list_threads()

    def members(self, name):
        return self.store.members(name)

    def identities(self, name):
        return self.store.identities(name)


# ── Copy-key durability helpers (former relay module) ─────────────────


class Relay:
    """Durable copy-key markers, progress notes and garbage collection."""

    RELAY_PROGRESS_FILE = "relay_progress.json"
    RELAY_HANDOFF_DIR = "relay_handoff"
    RELAY_HANDOFF_MAX = 500
    RELAY_ROWLESS_RETENTION = 7 * 24 * 3600

    def __init__(self, host):
        self._host = host

    def _prepare_relay_attachments(
        self, target_bridge: str, attachments: list | None, copy_prefix: str,
    ) -> list[dict]:
        """Copy bridge originals into the target bridge's outgoing media."""
        prepared: list[dict] = []
        for idx, att in enumerate(attachments or []):
            if not isinstance(att, dict):
                continue
            raw = att.get("url") or att.get("path") or ""
            if not raw:
                continue
            abs_path = self._host._resolve_media_path(raw)
            if abs_path is None or not abs_path.exists():
                _log.warning(
                    "relay attachment unavailable for bridge %s (index=%s)",
                    target_bridge, idx)
                continue
            rel = self._host._copy_to_media_dir(
                target_bridge, str(abs_path), f"{copy_prefix}-{idx}", "outgoing")
            if not rel:
                _log.warning(
                    "relay attachment copy failed for bridge %s (index=%s)",
                    target_bridge, idx)
                continue
            entry = {
                "type": str(att.get("type") or "document"),
                "url": rel,
                "mime": str(att.get("mime") or att.get("mime_type") or ""),
                "size": abs_path.stat().st_size,
            }
            filename = att.get("filename") or att.get("name")
            if filename:
                entry["filename"] = str(filename)
            prepared.append(entry)
        return prepared

    async def _relay_to_other_members(
        self, unified_name: str, source_bridge: str, sender_name: str, text: str,
        dedupe_key: str = "", progress_key: str = "", row_path: str | None = None,
        sender_identity: str | None = None, origin_chat_id: str = "",
        label: str | None = None, attachments: list | None = None,
    ) -> bool:
        """Fan an inbound unified-thread message out to all other members.

        Expansion goes through ``UnifiedStore.expand``; every copy is a new
        forward envelope authored by the unified module, decided by the
        router and delivered in parallel under its own copy key. Per-copy
        failures are isolated and reported as a single failed flag so the
        row retry only re-sends copy keys that did not land.
        """
        thread = self._host._unified_threads.get(unified_name)
        if not thread:
            return False
        sender_key = sender_identity or source_bridge
        store = self._host.unified_store
        author_label = store.author_label(
            sender_key, label=label, origin_chat_id=origin_chat_id,
            fallback=sender_name)
        forward_text = f"{author_label} wrote: {text}"
        copies = store.expand(
            unified_name, sender_key,
            occurrence_key=progress_key or dedupe_key,
            text=text, label=author_label,
            origin_chat_id=origin_chat_id,
        )
        if not copies:
            return False
        meta = {"dedupe_key": dedupe_key} if dedupe_key else None
        pkey = str(progress_key or dedupe_key)
        base_identity = pkey or self._host._relay_content_identity(sender_name, text)
        if not pkey:
            pkey = base_identity

        async def _deliver_one(copy):
            decision = self._host.router.decide(copy)
            if decision.kind == "drop":
                _log.warning(
                    "fan-out copy dropped: %s",
                    decision.detail or decision.drop_reason)
                return False
            if decision.kind == "llm":
                return await self._relay_llm_copy(
                    unified_name, author_label, text, copy)
            if decision.kind != "user" or not decision.bridge or not decision.target:
                return False
            copy_identity = base_identity
            async with self._host._relay_key_lock(copy_identity):
                return await self._host._relay_one_target(
                    decision.bridge, decision.target, sender_name, text,
                    forward_text, meta, dedupe_key, progress_key, pkey,
                    copy_identity, row_path, attachments=attachments)

        results = await asyncio.gather(
            *(_deliver_one(c) for c in copies), return_exceptions=True)
        failed = False
        for result in results:
            if isinstance(result, Exception):
                _log.warning("fan-out copy raised: %s", result)
                failed = True
            elif result:
                failed = True
        return failed

    async def _relay_llm_copy(self, unified_name: str, author_label: str,
                              text: str, copy) -> bool:
        """Persist one LLM-target fan-out copy into the LLM buffer state."""
        if "_adaptive_state" not in dir(self._host):
            return False
        st = self._host._adaptive_state(unified_name)
        pre = _adaptive_snapshot(st)
        profile = self._host._buffer_profile_frequency("")
        act, _detail = self._host._buffer_note(
            st, f"unified~{unified_name}",
            f"{author_label} wrote: {text}", profile, peer=unified_name)
        if act == "flush":
            # the caller is the fan-out path, not a session dispatch: keep
            # the entries durable instead of dropping a rendered bundle
            _adaptive_restore(st, pre)
        if not self._host._save_unified_threads():
            _adaptive_restore(st, pre)
            _log.warning(
                "llm fan-out copy for %r could not be persisted", unified_name)
            return True
        return False

    async def _relay_one_target(
        self, mb: str, mc: str, sender_name: str, text: str,
        relay_text: str, meta: dict | None, dedupe_key: str,
        progress_key: str, pkey: str, identity: str,
        row_path: str | None, attachments: list | None = None,
    ) -> bool:
        """Hand off one relay target (F-STAGE protocol). Returns failed."""
        target = f"{mb}~{mc}"
        idempotency_key = json.dumps(
            ["relay", mb, mc, identity],
            ensure_ascii=False, separators=(",", ":"))
        visible = self._host._outbox_idempotency_path(mb, idempotency_key)
        staged = self._host._outbox_staged_path(mb, idempotency_key)
        relay_attachments = self._prepare_relay_attachments(
            mb, attachments, visible.stem)
        expected, _ = self._host._build_outbox_entry(
            mb, target, text=relay_text, attachments=relay_attachments,
            metadata=meta, idempotency_key=idempotency_key)
        legacy_idem = self._host._legacy_relay_key(
            target, dedupe_key, progress_key, sender_name, text)
        legacy_path = self._host._outbox_idempotency_path(mb, legacy_idem)
        legacy_expected, _ = self._host._build_outbox_entry(
            mb, target, text=relay_text, attachments=relay_attachments,
            metadata=meta, idempotency_key=legacy_idem)
        state = self._host._relay_progress_state(pkey, target)

        # 1. A visible entry already exists: validate / adopt it.
        if visible.exists():
            if not self._host._outbox_entry_matches(visible, expected):
                _log.warning(
                    "relay mirror to %s: existing outbox entry is damaged "
                    "or mismatches — fail closed", target)
                return True
            if legacy_path.exists():
                if not self._host._outbox_entry_matches(legacy_path, legacy_expected):
                    _log.warning(
                        "relay mirror to %s: legacy outbox entry mismatches "
                        "— fail closed", target)
                    return True
                try:
                    legacy_path.unlink()
                    _log.warning(
                        "relay mirror to %s: reconciled duplicate legacy "
                        "outbox entry %s", target, legacy_path.name)
                except OSError as e:
                    _log.warning(
                        "relay mirror to %s: legacy duplicate unlink failed: "
                        "%s", target, e)
                    return True
            if state != "created" and not self._host._relay_progress_set(
                    pkey, target, "created", row=row_path,
                    bridge=mb, chat=mc):
                _log.warning(
                    "relay hand-off state for %s/%s not durable — row "
                    "retry kept", pkey, target)
                return True
            if not self._host._relay_progress_note(pkey, target):
                _log.warning(
                    "relay progress note for %s/%s not durable — "
                    "hand-off state stays authoritative", pkey, target)
                return True
            return False

        # 2. Legacy-format entry without a visible entry: adopt it.
        if legacy_path.exists():
            if not self._host._outbox_entry_matches(legacy_path, legacy_expected):
                _log.warning(
                    "relay mirror to %s: legacy outbox entry mismatches — "
                    "fail closed", target)
                return True
            if staged.exists():
                if not self._host._outbox_entry_matches(staged, expected):
                    _log.warning(
                        "relay mirror to %s: staged entry mismatches — "
                        "fail closed", target)
                    return True
                try:
                    legacy_path.unlink()
                except OSError as e:
                    _log.warning(
                        "relay mirror to %s: legacy duplicate unlink failed: "
                        "%s", target, e)
                    return True
            else:
                try:
                    os.replace(legacy_path, staged)
                except OSError as e:
                    _log.warning(
                        "relay mirror to %s: legacy entry adoption failed: %s",
                        target, e)
                    return True

        # 2b. Normalize a staged legacy payload while invisible.
        if staged.exists() and not self._host._outbox_entry_matches(staged, expected):
            if self._host._outbox_entry_matches(staged, legacy_expected):
                if not self._host._atomic_write_json(staged, expected):
                    _log.warning(
                        "relay mirror to %s: staged normalization failed",
                        target)
                    return True
            else:
                _log.warning(
                    "relay mirror to %s: staged entry mismatches — fail closed",
                    target)
                return True

        # 3. Durable created marker with no visible entry.
        if state == "created":
            if staged.exists():
                if not self._host._promote_staged_outbox(
                        mb, target, relay_text, meta, idempotency_key,
                        attachments=relay_attachments):
                    _log.warning(
                        "relay mirror to %s: staged promote failed after "
                        "created marker — retry kept", target)
                    return True
                if not self._host._relay_progress_note(pkey, target):
                    _log.warning(
                        "relay progress note for %s/%s not durable — "
                        "hand-off state stays authoritative", pkey, target)
                    return True
            return False

        # 4. Fresh/intent delivery: durable intent before any staging.
        if state != "intent":
            if not self._host._relay_progress_set(
                    pkey, target, "intent", row=row_path,
                    bridge=mb, chat=mc):
                _log.warning(
                    "relay hand-off intent for %s/%s not durable — "
                    "no outbox entry created", pkey, target)
                return True
        # 5. Ensure the staged (invisible) entry exists.
        if not staged.exists():
            result = await self._host._write_outbox(
                mb, target, text=relay_text, attachments=relay_attachments,
                metadata=meta, idempotency_key=idempotency_key, staged=True,
            )
            ok = getattr(result, "success", result)
            if ok is not True:
                _log.warning(
                    "relay mirror to %s: staged outbox write failed — target "
                    "stays unserved for the retry", target)
                return True
        # 6. Durable created marker BEFORE the entry becomes visible.
        if not self._host._relay_progress_set(
                pkey, target, "created", row=row_path, bridge=mb, chat=mc):
            _log.warning(
                "relay hand-off state for %s/%s not durable — staged entry "
                "kept invisible for the retry", pkey, target)
            return True
        # 7. Atomic promotion staged -> visible.
        if not self._host._promote_staged_outbox(
                mb, target, relay_text, meta, idempotency_key,
                attachments=relay_attachments):
            _log.warning(
                "relay mirror to %s: staged promote failed — retry kept",
                target)
            return True
        if not self._host._relay_progress_note(pkey, target):
            _log.warning(
                "relay progress note for %s/%s not durable — "
                "hand-off state stays authoritative", pkey, target)
            return True
        return False

    def _relay_key_lock(self, identity: str) -> asyncio.Lock:
        """Per-identity lock scoped to the current event loop."""
        loop = asyncio.get_running_loop()
        if getattr(self._host, "_relay_lock_loop", None) is not loop:
            self._host._relay_lock_loop = loop
            self._host._relay_locks = {}
        lock = self._host._relay_locks.get(identity)
        if lock is None:
            lock = self._host._relay_locks[identity] = asyncio.Lock()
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
            or Relay._relay_content_identity(sender_name, text))
        return f"relay|{target}|{legacy_identity}"

    def _relay_progress_path(self):
        return (self._host._bridge_dir / self._host.RELAY_PROGRESS_FILE
                if self._host._bridge_dir else None)

    def _relay_handoff_dir(self):
        return (self._host._bridge_dir / self._host.RELAY_HANDOFF_DIR
                if self._host._bridge_dir else None)

    @staticmethod
    def _relay_state_digest(key: str, target: str) -> str:
        canon = json.dumps(
            ["relay_state", key, target],
            ensure_ascii=False, separators=(",", ":"))
        return hashlib.sha256(canon.encode("utf-8")).hexdigest()

    def _relay_marker_paths(self, key: str, target: str):
        d = self._host._relay_handoff_dir()
        if not d:
            return None, None
        digest = self._host._relay_state_digest(key, target)
        return (d / f"{digest}.intent.json",
                d / f"{digest}.created.json")

    def _relay_marker_write(self, path: Path, data: dict) -> bool:
        """Create-once marker file (atomic link; existing marker = success)."""
        if path.exists():
            return True
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
        except OSError as e:
            _log.warning("Cannot create relay handoff dir: %s", e)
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
                _log.warning("Cannot write relay marker %s: %s", path, e)
                return False
            return True
        except OSError as e:
            _log.warning("Cannot write relay marker %s: %s", path, e)
            return False
        finally:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass

    def _relay_handoff_records(self) -> dict:
        """Read all v2 marker files -> {digest: record}."""
        d = self._host._relay_handoff_dir()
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
                _log.warning("Unreadable relay handoff marker: %s", path)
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
        d = self._host._relay_handoff_dir()
        if not d or not d.exists():
            return
        records = self._host._relay_handoff_records()
        count = len(records)
        if count <= self._host.RELAY_HANDOFF_MAX:
            return
        now = time.time()
        for base, rec in sorted(records.items(),
                                key=lambda kv: kv[1].get("ts", 0.0)):
            if count <= self._host.RELAY_HANDOFF_MAX:
                break
            key, target = rec["key"], rec["target"]
            bridge, chat = rec.get("bridge", ""), rec.get("chat", "")
            if not bridge or not chat:
                continue  # cannot verify outbox absence -> keep
            idem = json.dumps(
                ["relay", bridge, chat, key],
                ensure_ascii=False, separators=(",", ":"))
            try:
                if (self._host._outbox_idempotency_path(bridge, idem).exists()
                        or self._host._outbox_staged_path(bridge, idem).exists()):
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
            elif now - rec.get("ts", 0.0) < self._host.RELAY_ROWLESS_RETENTION:
                continue
            for suffix in (".created.json", ".intent.json"):
                try:
                    (d / f"{base}{suffix}").unlink(missing_ok=True)
                except OSError:
                    pass
            count -= 1
        if count > self._host.RELAY_HANDOFF_MAX:
            _log.warning(
                "relay handoff store above cap (%d > %d): active evidence "
                "retained", count, self._host.RELAY_HANDOFF_MAX)

    def _relay_progress_load(self) -> dict:
        """Durable per-(key, target) hand-off state."""
        data = {}
        for rec in self._host._relay_handoff_records().values():
            entry = {"state": rec["state"], "ts": rec.get("ts", 0.0)}
            if rec.get("row"):
                entry["row"] = rec["row"]
            data.setdefault(rec["key"], {})[rec["target"]] = entry
        p = self._host._relay_progress_path()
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
        rec = self._host._relay_progress_load().get(key, {}).get(target)
        return str(rec.get("state", "")) if isinstance(rec, dict) else ""

    def _relay_progress_set(
        self, key: str, target: str, state: str,
        *, row: str | None = None, bridge: str = "", chat: str = "",
    ) -> bool:
        """Durably record one hand-off state transition (create-once marker)."""
        if state not in ("intent", "created"):
            return False
        intent_path, created_path = self._host._relay_marker_paths(key, target)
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
        if not self._host._relay_marker_write(path, record):
            return False
        if state == "created":
            self._host._relay_handoff_gc()
        return True

    def _relay_progress_reset(self) -> None:
        """Clear all relay hand-off evidence (legacy file + v2 markers)."""
        d = self._host._relay_handoff_dir()
        if d and d.exists():
            for f in d.glob("*.json"):
                try:
                    f.unlink(missing_ok=True)
                except OSError:
                    pass
        p = self._host._relay_progress_path()
        if p:
            try:
                p.unlink(missing_ok=True)
            except OSError:
                pass

    def _relay_progress_note(self, dedupe_key: str, target: str) -> bool:
        """Legacy note hook: the durable created record is the evidence."""
        return self._host._relay_progress_state(dedupe_key, target) == "created"
