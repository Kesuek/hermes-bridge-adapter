"""Snapshot/rollback helpers for the durable state slices of a thread.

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
"""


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
