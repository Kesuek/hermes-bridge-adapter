"""Identity module — canonical identity map, handle resolution, claims, usernames.

Docking point: constructor takes the host collaborator; public methods
are the module API, private names stay for the compatibility facade.
"""

from __future__ import annotations

import json
from pathlib import Path
from .log import get_logger

_log = get_logger("identity")


class Identity:
    """Identity — see module docstring."""

    def __init__(self, host):
        self._host = host
        host._identity_map = {}
        host._pending_claims = {}
        host._usernames = {}

    def _identity_map_path(self) -> Path:
        """Path to the ``identity_map.json`` persistence file."""
        return self._host._bridge_dir / "identity_map.json" if self._host._bridge_dir else Path()

    def _load_identity_map(self) -> None:
        """Load the identity map from ``identity_map.json`` (best-effort).

        Supports two shapes (the wrapper array was added by the merged-wrapper feature):

        * legacy: ``{canonical_person: [alias, ...]}``
        * current: ``{canonical_person: {"aliases": [...], "wrappers": {wrapper: alias}}}``

        Missing or unreadable files reset ``_identity_map`` to an empty dict.
        """
        self._host._identity_map = {}
        p = self._host._identity_map_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
            if isinstance(data, dict):
                self._host._identity_map = data
        except (json.JSONDecodeError, OSError) as e:
            _log.warning("Bad identity_map.json: %s", e)

    def _save_identity_map(self) -> None:
        """Persist the identity map to ``identity_map.json`` (atomic write).

        The identity map was historically hand-edited; the identity-claim
        confirm path now also updates it programmatically (merging a new
        alias into a person's entry). The atomic write guards against torn
        writes from concurrent bridges.
        """
        p = self._host._identity_map_path()
        if not p:
            return
        self._host._atomic_write_json(p, self._host._identity_map)

    def _lookup_identity(self, wrapper_or_user_id: str,
                         user_id: str | None = None) -> tuple[str, bool]:
        """Resolve (wrapper, user_id) → (label, known).

        ``known`` is True iff the identity map produced a hit:
        current shape: dict entry, wrappers.get(w) == uid, or uid in aliases;
        legacy shape: uid in entry (alias list). Unknown pairs return
        ``(uid, False)`` — note ``uid`` is the raw id.
        """
        if user_id is None:
            w = None
            uid = wrapper_or_user_id
        else:
            w = wrapper_or_user_id
            uid = user_id
        for person, entry in self._host._identity_map.items():
            if isinstance(entry, dict):
                wrappers = entry.get("wrappers", {})
                aliases = entry.get("aliases", [])
                if w is not None and wrappers.get(w) == uid:
                    return person, True
                if uid in aliases:
                    return person, True
            else:
                # legacy: bare list of aliases
                if uid in entry:
                    return person, True
        return uid, False  # unknown → itself, not known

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
        return self._lookup_identity(wrapper_or_user_id, user_id)[0]

    def _resolve_unified_handle(self, bridge: str, user_id: str) -> str:
        """Resolve a user's unified-thread handle.

        Returns ``unified~<username>`` when a display name is set,
        else falls back to the raw identity ``unified~<user_id>``. This is the
        handle shown in relay messages and the routing context — the thread is
        decoupled from raw bridge identities.
        """
        person = self._host._resolve_identity(bridge, user_id)
        name = self._host._usernames.get(person)
        if name:
            return f"unified~{name}"
        return f"unified~{user_id}"

    def _pending_claims_path(self) -> Path:
        """Path to the ``pending_claims.json`` persistence file."""
        return self._host._bridge_dir / "pending_claims.json" if self._host._bridge_dir else Path()

    def _load_pending_claims(self) -> None:
        """Load pending identity claims from ``pending_claims.json`` (best-effort).

        Missing or unreadable files reset ``_pending_claims`` to an empty dict
        so the adapter keeps running instead of crashing on a bad file.
        """
        self._host._pending_claims = {}
        p = self._host._pending_claims_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
            if isinstance(data, dict):
                self._host._pending_claims = data
        except (json.JSONDecodeError, OSError) as e:
            _log.warning("Bad pending_claims.json: %s", e)

    def _save_pending_claims(self) -> None:
        """Persist pending identity claims to ``pending_claims.json`` (atomic write)."""
        p = self._host._pending_claims_path()
        if not p:
            return
        self._host._atomic_write_json(p, self._host._pending_claims)

    def _usernames_path(self) -> Path:
        """Path to the ``usernames.json`` persistence file."""
        return self._host._bridge_dir / "usernames.json" if self._host._bridge_dir else Path()

    def _load_usernames(self) -> None:
        """Load display names from ``usernames.json`` (best-effort).

        Missing or unreadable files reset ``_usernames`` to an empty dict
        so the adapter keeps running instead of crashing on a bad file.
        """
        self._host._usernames = {}
        p = self._host._usernames_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
            if isinstance(data, dict):
                self._host._usernames = data
        except (json.JSONDecodeError, OSError) as e:
            _log.warning("Bad usernames.json: %s", e)

    def _save_usernames(self) -> None:
        """Persist display names to ``usernames.json`` (atomic write)."""
        p = self._host._usernames_path()
        if not p:
            return
        self._host._atomic_write_json(p, self._host._usernames)

