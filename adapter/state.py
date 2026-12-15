"""Snapshot/rollback helpers and the schema-strict unified-state read.

Every branch that mutates the persisted thread state before its checked
write must be able to roll the in-memory dict back to the last durable
state (W2: roll back, then abort). The helpers here are the ONE
implementation of that copy — the silent/participant buffer gates, the
protocol collector and the timer flush use them instead of per-branch
hand-rolled copies, so a rollback always restores the same shape.

Two slices are snapshotted separately because they are separate durable
fields:

* the ``_adaptive`` machine blob (buffer list + scalar knobs) — owned by
  the buffer machine;
* the thread-level ``protokoll`` dict (its ``messages`` list) — owned by
  the protocol collector.

Copies are one level deep: a list of entry dicts is copied entry by
entry, so a later in-place edit of an entry cannot leak into a snapshot.
Nested containers deeper than that are not part of either schema.

The module also owns the READ side of the state file: a missing file
reads as "no state", while unreadable bytes and schema-violating content
raise :class:`StateCorrupt` so the caller fails closed (the bytes are
never replaced by a freshly derived state). Legacy content that satisfies
the legacy read schema is accepted and migrated in memory; the migration
is persisted with the file's next successful write.
"""

import copy
import json
import math
import uuid
from datetime import datetime, timezone

ADAPTIVE_KEY = "_adaptive"
PROTOKOLL_KEY = "protokoll"
MACHINE_STATES = ("idle", "active", "digesting")


class StateCorrupt(RuntimeError):
    """The unified state violates its schema; the bytes stay untouched."""


def _copy_value(value):
    """Copy one state value: entry dicts inside a list are copied too."""
    if isinstance(value, list):
        return [dict(item) if isinstance(item, dict) else item
                for item in value]
    if isinstance(value, dict):
        return dict(value)
    return value


def _adaptive_snapshot(st: dict) -> dict:
    """Deep-enough copy of an adaptive state dict for a rollback."""
    return {key: _copy_value(value) for key, value in st.items()}


def _adaptive_restore(st: dict, snap: dict) -> None:
    """Restore an adaptive state dict from a snapshot (RAM == disk again)."""
    st.clear()
    for key, value in snap.items():
        st[key] = _copy_value(value)


def _messages_snapshot(prot: dict) -> list:
    """Copy of a protocol collection's message list (pre-append rollback)."""
    return [dict(message) if isinstance(message, dict) else message
            for message in (prot.get("messages") or [])]


def _messages_restore(prot: dict, pre_messages: list) -> None:
    """Restore the protocol message list to its pre-append copy."""
    prot["messages"] = list(pre_messages)


def _merge_by_euid(existing: list, entries: list) -> list:
    """Prepend ``entries`` to ``existing`` keeping ONE copy per occurrence.

    The durable ``euid`` is the only identity a re-arm may merge on (I2):
    an entry whose euid already sits in the target list is the same
    occurrence and is skipped, while a content match never is — two
    occurrences with identical sender/text/timestamp are two messages.
    An entry without an id gets one here; the first persist it takes part
    in writes it into the state (I4).
    """
    known = {entry.get("euid") for entry in existing if isinstance(entry, dict)}
    merged = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        copy_entry = dict(entry)
        euid = copy_entry.get("euid")
        if not isinstance(euid, str) or not euid:
            euid = uuid.uuid4().hex
            copy_entry["euid"] = euid
        if euid in known:
            continue
        known.add(euid)
        merged.append(copy_entry)
    return merged + list(existing)


# ── schema-strict read (W3) ───────────────────────────────────────────

def _is_number(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _is_finite_number(value) -> bool:
    if not _is_number(value):
        return False
    try:
        return math.isfinite(float(value))
    except (OverflowError, ValueError):
        return False


def _is_iso_with_offset(value) -> bool:
    """Is ``value`` the current protocol timestamp form (ISO-8601 + offset)?"""
    if not isinstance(value, str) or not value:
        return False
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return False
    return parsed.tzinfo is not None and parsed.utcoffset() is not None


def _validate_buffer_entry(entry, where: str) -> None:
    if not isinstance(entry, dict):
        raise StateCorrupt(f"{where}: buffer entry is not an object")
    if not isinstance(entry.get("sender"), str):
        raise StateCorrupt(f"{where}: buffer entry carries no sender")
    if not isinstance(entry.get("text"), str):
        raise StateCorrupt(f"{where}: buffer entry carries no text")
    if not _is_number(entry.get("ts")):
        raise StateCorrupt(f"{where}: buffer entry carries no numeric ts")
    for key in ("mid", "euid"):
        if key in entry and not isinstance(entry[key], str):
            raise StateCorrupt(f"{where}: buffer entry {key} is not a string")
    if "dispatched" in entry and entry["dispatched"] is not True:
        raise StateCorrupt(f"{where}: buffer entry dispatched flag is not true")


def _validate_protocol_entry(entry, where: str) -> None:
    if not isinstance(entry, dict):
        raise StateCorrupt(f"{where}: protocol entry is not an object")
    ts = entry.get("ts")
    # A numeric ts is the legacy read form (migrated on first write); the
    # current form is an ISO-8601 string with offset. Anything else is
    # corrupt — read-time (W3), before a replay can persist it.
    if isinstance(ts, bool) or not isinstance(ts, (str, int, float)):
        raise StateCorrupt(f"{where}: protocol entry carries no timestamp")
    if isinstance(ts, str):
        if not _is_iso_with_offset(ts):
            raise StateCorrupt(
                f"{where}: protocol timestamp is not an ISO-8601 string "
                f"with offset: {ts!r}")
    elif not _is_finite_number(ts):
        raise StateCorrupt(f"{where}: protocol timestamp is not finite")
    if not isinstance(entry.get("sender"), str):
        raise StateCorrupt(f"{where}: protocol entry carries no sender")
    if not isinstance(entry.get("text"), str):
        raise StateCorrupt(f"{where}: protocol entry carries no text")
    for key in ("sender_name", "mid", "euid"):
        if key in entry and not isinstance(entry[key], str):
            raise StateCorrupt(f"{where}: protocol entry {key} is not a string")


def _validate_adaptive(st, where: str) -> None:
    if not isinstance(st, dict):
        raise StateCorrupt(f"{where}: {ADAPTIVE_KEY} is not an object")
    if "state" in st and st["state"] not in MACHINE_STATES:
        # an explicit null is a wrong type, not a missing field: the
        # migration fills defaults only for ABSENT legacy fields
        raise StateCorrupt(f"{where}: unknown machine state {st['state']!r}")
    for key in ("last_msg_ts", "last_inbound_ts", "digest_until",
                "cooldown_until"):
        if key in st and not _is_number(st[key]):
            raise StateCorrupt(f"{where}: {key} is not numeric")
    if "buffer" in st:
        buffer = st["buffer"]
        if not isinstance(buffer, list):
            raise StateCorrupt(f"{where}: buffer is not a list")
        for entry in buffer:
            _validate_buffer_entry(entry, where)


def _validate_thread(name: str, thread: dict) -> None:
    where = f"thread {name!r}"
    if ADAPTIVE_KEY in thread:
        _validate_adaptive(thread[ADAPTIVE_KEY], where)
    if PROTOKOLL_KEY in thread:
        prot = thread[PROTOKOLL_KEY]
        if prot is None:
            # a closed session: the close handler persists ``protokoll:
            # null`` — that is the documented closed-session form, read
            # as "no open session" (never as corrupt)
            pass
        elif not isinstance(prot, dict):
            raise StateCorrupt(f"{where}: {PROTOKOLL_KEY} is not an object")
        else:
            if "messages" in prot and not isinstance(prot["messages"], list):
                # present-but-not-a-list (null, dict, str) is corrupt: the
                # absent field is the only accepted "no messages" form
                raise StateCorrupt(f"{where}: protocol messages is not a list")
            for entry in prot.get("messages") or []:
                _validate_protocol_entry(entry, where)


def _validate_unified_state(data) -> dict:
    """Validate a whole state document (current OR legacy read schema).

    Every consumed field is checked at every nesting level; a violation
    raises :class:`StateCorrupt` (W3, fail closed). Fields that belong to
    a thread's bookkeeping are passthrough and not inspected.
    """
    if not isinstance(data, dict):
        raise StateCorrupt("unified state is not an object")
    for name, thread in data.items():
        if not isinstance(thread, dict):
            raise StateCorrupt(f"thread {name!r} is not an object")
        _validate_thread(str(name), thread)
    return data


def _iso_from_epoch(value) -> str:
    """Legacy numeric protocol timestamp → ISO-8601 string with offset.

    Raises :class:`StateCorrupt` when the value cannot be represented (an
    out-of-range epoch): the migration must abort before any persist.
    """
    try:
        return datetime.fromtimestamp(
            float(value), timezone.utc).astimezone().isoformat()
    except (OverflowError, OSError, ValueError) as e:
        raise StateCorrupt(
            f"protocol timestamp cannot be converted: {value!r}") from e


def _migrated_copy(data: dict) -> dict:
    """Migrate and target-validate a deep COPY of ``data`` (W3, N7).

    The input document is never touched: callers validate the migration
    on the copy before any state or journal mutation and abort on
    :class:`StateCorrupt` with the original bytes intact.
    """
    return _migrate_unified_state(copy.deepcopy(data))


def _migrate_unified_state(data: dict, new_euids=None) -> dict:
    """Bring an accepted (current or legacy) document to the target schema.

    Stamps the durable occurrence id (``euid``) of every buffered and
    collected entry (I2/I4 — an entry's identity is assigned before its
    first acknowledgement and survives through the state), converts the
    legacy numeric protocol timestamps to ISO-8601 strings, fills the
    protocol defaults (``sender_name`` from ``sender``, an empty ``mid``)
    and writes both timestamp ledger keys of the machine blob. The
    document is validated against the target schema BEFORE the caller
    persists it, so a conversion that cannot produce a valid result
    leaves the bytes untouched.
    """
    for thread in data.values():
        if not isinstance(thread, dict):
            continue
        st = thread.get(ADAPTIVE_KEY)
        if isinstance(st, dict):
            st.setdefault("last_msg_ts", 0.0)
            st.setdefault("last_inbound_ts", 0.0)
            st.setdefault("digest_until", 0.0)
            st.setdefault("cooldown_until", 0.0)
            st.setdefault("state", MACHINE_STATES[0])
            st.setdefault("buffer", [])
            for entry in st.get("buffer") or []:
                if isinstance(entry, dict) and not entry.get("euid"):
                    entry["euid"] = uuid.uuid4().hex
                    if new_euids is not None:
                        new_euids.add(entry["euid"])
        prot = thread.get(PROTOKOLL_KEY)
        if isinstance(prot, dict):
            for entry in prot.get("messages") or []:
                if not isinstance(entry, dict):
                    continue
                if _is_number(entry.get("ts")):
                    entry["ts"] = _iso_from_epoch(entry["ts"])
                entry.setdefault("sender_name", entry.get("sender") or "")
                entry.setdefault("mid", "")
                if not entry.get("euid"):
                    entry["euid"] = uuid.uuid4().hex
                    if new_euids is not None:
                        new_euids.add(entry["euid"])
    return _validate_unified_state(data)


def load_unified_state(path) -> dict:
    """Read and schema-validate the unified state file (NO mutation).

    A missing file reads as an empty document. Unreadable bytes (I/O
    error, invalid encoding) and schema violations raise
    :class:`StateCorrupt`: the caller must not derive a replacement state
    from the journal and overwrite the original bytes (W3).

    The document is returned exactly as it was accepted — legacy content
    included — so the journal replay can still match its pre-revision
    entries. :func:`_migrate_unified_state` stamps the durable ids
    afterwards, at the first persist they take part in.
    """
    if path is None:
        return {}
    try:
        raw = path.read_text("utf-8")
    except FileNotFoundError:
        return {}
    except (OSError, UnicodeDecodeError) as e:
        raise StateCorrupt(f"unreadable unified state: {e}") from e
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as e:
        raise StateCorrupt(f"invalid unified state: {e}") from e
    return _validate_unified_state(data)
