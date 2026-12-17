"""Identity module — canonical identity map, handle resolution, claims, usernames.

Docking point: constructor takes the host collaborator; public methods
are the module API, private names stay for the compatibility facade.
"""

from __future__ import annotations

import json
from pathlib import Path
from .log import get_logger

_log = get_logger("identity")


def normalize_address(value) -> str | None:
    """Return the canonical ``<bridge>~<id>`` address, or None when invalid.

    Addresses are trimmed, must contain exactly one ``~`` and have a
    non-empty bridge and id part on both sides.
    """
    if not isinstance(value, str):
        return None
    text = value.strip()
    if text.count("~") != 1:
        return None
    bridge, _, user = text.partition("~")
    bridge = bridge.strip()
    user = user.strip()
    if not bridge or not user:
        return None
    return f"{bridge}~{user}"


def _dedupe(items: list[str]) -> list[str]:
    """Return ``items`` without duplicates, keeping first-seen order."""
    out: list[str] = []
    for item in items:
        if item not in out:
            out.append(item)
    return out


def normalize_entry_v2(person: str, entry: dict) -> dict:
    """Normalize one identity-map entry to the v2 ``{"addresses": [...]}`` shape.

    Accepts both v2 (``addresses``) and legacy v1 (``aliases``/``wrappers``)
    dicts. Invalid addresses and bare aliases are skipped with a warning;
    never raises.
    """
    addresses: list[str] = []
    if "addresses" in entry:
        raw = entry.get("addresses")
        if not isinstance(raw, list):
            _log.warning("identity_map[%r]: invalid addresses field skipped", person)
            raw = []
        for item in raw:
            addr = normalize_address(item)
            if addr is None:
                _log.warning("identity_map[%r]: invalid address skipped", person)
                continue
            addresses.append(addr)
        return {"addresses": _dedupe(addresses)}
    wrappers = entry.get("wrappers", {})
    if isinstance(wrappers, dict):
        for bridge, user in wrappers.items():
            addr = normalize_address(f"{bridge}~{user}")
            if addr is None:
                _log.warning("identity_map[%r]: invalid wrapper address skipped", person)
                continue
            addresses.append(addr)
    elif wrappers:
        _log.warning("identity_map[%r]: invalid wrappers field skipped", person)
    aliases = entry.get("aliases", [])
    if isinstance(aliases, list):
        for item in aliases:
            if not isinstance(item, str):
                _log.warning("identity_map[%r]: invalid alias skipped", person)
                continue
            if "~" not in item:
                _log.warning(
                    "identity_map[%r]: bare alias no longer resolvable, dropped", person
                )
                continue
            addr = normalize_address(item)
            if addr is None:
                _log.warning("identity_map[%r]: invalid alias address skipped", person)
                continue
            addresses.append(addr)
    elif aliases:
        _log.warning("identity_map[%r]: invalid aliases field skipped", person)
    return {"addresses": _dedupe(addresses)}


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

        Accepted shapes:

        * v2: ``{canonical_person: {"addresses": ["<bridge>~<id>", ...]}}``
        * v1: ``{canonical_person: {"aliases": [...], "wrappers": {bridge: id}}}``
          normalized in memory to v2 addresses (bare aliases dropped with a
          warning — they are no longer resolvable).
        * legacy: ``{canonical_person: [id, ...]}`` kept as-is (not
          resolvable, preserved across saves).

        Invalid entries/addresses are skipped with a warning. Missing or
        unreadable files reset ``_identity_map`` to an empty dict.
        """
        self._host._identity_map = {}
        p = self._host._identity_map_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
        except (json.JSONDecodeError, OSError) as e:
            _log.warning("Bad identity_map.json: %s", e)
            return
        if not isinstance(data, dict):
            _log.warning("Bad identity_map.json: top-level value is not an object")
            return
        normalized: dict = {}
        for person, entry in data.items():
            if not isinstance(person, str) or not person:
                _log.warning("Bad identity_map.json: invalid person key skipped")
                continue
            if isinstance(entry, list):
                _log.warning(
                    "identity_map[%r]: legacy list entry is not resolvable", person
                )
                normalized[person] = list(entry)
            elif isinstance(entry, dict):
                normalized[person] = normalize_entry_v2(person, entry)
            else:
                _log.warning("identity_map[%r]: invalid entry skipped", person)
        self._host._identity_map = normalized

    def _save_identity_map(self) -> None:
        """Persist the identity map to ``identity_map.json`` (atomic write).

        Writes v2 entries only (``{"addresses": [...]}``). Non-migratable
        legacy list entries are preserved verbatim so no data is lost.
        """
        p = self._host._identity_map_path()
        if not p:
            return
        serializable: dict = {}
        for person, entry in self._host._identity_map.items():
            if isinstance(entry, list):
                serializable[person] = list(entry)
            elif isinstance(entry, dict):
                serializable[person] = normalize_entry_v2(person, entry)
            else:
                _log.warning("identity_map[%r]: invalid entry skipped on save", person)
        self._host._atomic_write_json(p, serializable)

    def _lookup_identity(
        self, wrapper_or_user_id: str, user_id: str | None = None
    ) -> tuple[str, bool]:
        """Resolve an identity by exact address match.

        With two arguments the address is ``f"{wrapper}~{user}"``; with a
        single argument the value itself must already be a qualified
        ``<bridge>~<id>`` address. There is no bare alias or
        bridge-unqualified fallback. Returns ``(label, known)`` where
        ``known`` is True only on an exact address hit; an unknown identity
        returns the raw user value unchanged.
        """
        if user_id is None:
            raw = wrapper_or_user_id
            address = normalize_address(wrapper_or_user_id)
        else:
            raw = user_id
            address = normalize_address(f"{wrapper_or_user_id}~{user_id}")
        if address is not None:
            for person, entry in self._host._identity_map.items():
                if not isinstance(entry, dict):
                    continue
                if address in entry.get("addresses", []):
                    return person, True
        return raw, False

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

        Thin wrapper around ``_lookup_identity(...)[0]``: unknown identities
        pass through unchanged.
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
