"""Durable flush journal for rendered-but-unconfirmed buffer batches.

A flush removes a rendered batch from the persisted adaptive buffer state
before the agent turn completes. In-process failures re-arm that batch, but
a hard crash during the dispatch leaves neither the in-memory nor the
persisted state holding it. This journal records the batch the moment the
buffer is consumed and keeps the record until the batch is durably
represented elsewhere:

* a successful delivery marks the batch ``delivered`` (the point of no
  return for the handed-off content), after which the record is only disk
  hygiene and is removed lazily;
* a successful re-arm persist writes the entries back into the thread
  state, so the record may be removed;
* a restart replays every non-``delivered`` record into the thread state
  and clears the file only after that state persist succeeded.

The journal is one file keyed by a single ``batches`` list. Every mutation
is an atomic read-modify-write with no await point, so parallel flushes of
the same thread append separate batches and never overwrite each other.

The object owns the schema and the fail-closed rules; the owning adapter
provides the file path, the checked atomic writer and the thread-state
accessors, resolved per call so a monkeypatched instance attribute (fault
injection) takes effect.
"""

import copy
import json
import logging
import time
import uuid

logger = logging.getLogger("adapter")

FILENAME = "unified_flush_journal.json"

# Entries restored by a replay open their digest window for this many
# seconds when the record carried no usable window of its own.
DEFAULT_WINDOW = 25.0


class JournalCorrupt(RuntimeError):
    """The journal does not satisfy its schema; the bytes stay untouched."""


def _full_identity(entry):
    """Full occurrence identity used when no durable ``euid`` exists.

    ``(sender, text, ts)`` — the same text at a different timestamp is a
    different message and must survive as a separate occurrence. Content
    alone never identifies an occurrence.
    """
    try:
        ts = float(entry.get("ts") or 0.0)
    except (TypeError, ValueError):
        ts = 0.0
    return (
        str(entry.get("sender") or ""),
        str(entry.get("text") or ""),
        repr(ts),
    )


class FlushJournal:
    """Crash-safe record of rendered batches awaiting a durable outcome."""

    def __init__(self, owner):
        self._owner = owner

    # ── path and reads ────────────────────────────────────────────────

    def path(self):
        """Journal file path, or ``None`` when no bridge dir is configured."""
        if getattr(self._owner, "_bridge_dir", None) is None:
            return None
        base = self._owner._unified_path()
        return base.with_name(FILENAME) if base else None

    def load(self):
        """Read and schema-validate the journal.

        A missing file reads as empty. Unreadable or schema-violating
        content raises :class:`JournalCorrupt` so callers fail closed: the
        bytes are never overwritten by a fresh write.
        """
        p = self.path()
        if not p or not p.exists():
            return {"batches": []}
        try:
            data = json.loads(p.read_text("utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as e:
            raise JournalCorrupt(f"unreadable flush journal: {e}") from e
        return self._validate(data)

    def read(self):
        """Best-effort read for diagnostics — never raises."""
        try:
            return self.load()
        except JournalCorrupt as e:
            logger.warning("Bad %s: %s", FILENAME, e)
            return {"batches": []}

    @classmethod
    def _validate(cls, data):
        if not isinstance(data, dict):
            raise JournalCorrupt("flush journal is not an object")
        batches = data.get("batches")
        if not isinstance(batches, list):
            raise JournalCorrupt("flush journal carries no batches list")
        for batch in batches:
            cls._validate_batch(batch)
        return data

    @staticmethod
    def _validate_batch(batch):
        if not isinstance(batch, dict):
            raise JournalCorrupt("batch is not an object")
        if not isinstance(batch.get("bid"), str) or not batch["bid"]:
            raise JournalCorrupt("batch carries no id")
        if not isinstance(batch.get("name"), str):
            raise JournalCorrupt("batch carries no thread name")
        if "delivered" in batch and not isinstance(batch["delivered"], bool):
            raise JournalCorrupt("batch delivered flag is not a boolean")
        entries = batch.get("entries")
        if not isinstance(entries, list):
            raise JournalCorrupt("batch carries no entries list")
        for entry in entries:
            if not isinstance(entry, dict):
                raise JournalCorrupt("batch entry is not an object")
            if not isinstance(entry.get("sender"), str):
                raise JournalCorrupt("batch entry carries no sender")
            if not isinstance(entry.get("text"), str):
                raise JournalCorrupt("batch entry carries no text")
            ts = entry.get("ts")
            if isinstance(ts, bool) or not isinstance(ts, (int, float)):
                raise JournalCorrupt("batch entry carries no numeric ts")
            for key in ("mid", "euid"):
                if key in entry and not isinstance(entry[key], str):
                    raise JournalCorrupt(f"batch entry {key} is not a string")

    def batches(self):
        """Batches of the current file (corrupt content reads as empty)."""
        return self.read().get("batches") or []

    def _write(self, path, batches):
        return bool(self._owner._atomic_write_json(path, {"batches": batches}))

    # ── mutations ─────────────────────────────────────────────────────

    def add(self, name, entries, window, bridge):
        """Durably append ONE rendered batch; returns its id or ``None``.

        ``None`` means the durable write failed (or the existing journal is
        corrupt): the caller must not commit the emptied state. Parallel
        flushes of the same thread append separate batches, each with a
        unique id, so a crash replays every in-flight batch.
        """
        try:
            journal = self.load()
        except JournalCorrupt as e:
            logger.warning("Refusing to journal a flush: %s", e)
            return None
        p = self.path()
        if not p:
            return None
        batches = journal["batches"]
        taken = {b["bid"] for b in batches}
        bid = uuid.uuid4().hex
        while bid in taken:
            bid = uuid.uuid4().hex
        # Copy the entries verbatim: the ``dispatched`` flag of an
        # already-delivered ledger copy and the durable ``mid``/``euid``
        # fields must survive the round trip unchanged.
        batches.append({
            "bid": bid,
            "name": str(name),
            "entries": [dict(e) for e in entries],
            "window": float(window),
            "bridge": str(bridge),
            "ts": time.time(),
        })
        if not self._write(p, batches):
            return None
        return bid

    def mark_delivered(self, bid):
        """Mark a batch as handed off (idempotent); ``True`` when durable.

        The delivered mark is the only batch-level delivery evidence a
        replay may trust: an unmarked batch is always restored, a marked
        one is never re-dispatched. Repeating the mark writes the same
        state.
        """
        if not bid:
            return False
        try:
            batches = self.load()["batches"]
        except JournalCorrupt as e:
            logger.warning("Cannot mark a delivered batch: %s", e)
            return False
        p = self.path()
        if not p:
            return False
        changed = False
        for batch in batches:
            if batch["bid"] == bid and batch.get("delivered") is not True:
                batch["delivered"] = True
                changed = True
        if not changed:
            return True
        return self._write(p, batches)

    def pop(self, bid):
        """Remove ONE batch by id (checked); ``True`` when it is gone.

        Persist-before-delete: the remaining list is written durably first,
        and only an emptied journal unlinks the file. A failed write keeps
        the batch on disk for the replay.
        """
        if not bid:
            return True
        try:
            batches = self.load()["batches"]
        except JournalCorrupt as e:
            logger.warning("Cannot remove a batch: %s", e)
            return False
        p = self.path()
        if not p:
            return False
        remaining = [b for b in batches if b["bid"] != bid]
        if len(remaining) == len(batches):
            return True  # already gone (or never recorded)
        if not remaining:
            if not self._write(p, []):
                return False
            try:
                p.unlink()
            except OSError as e:
                logger.warning("%s unlink failed: %s", FILENAME, e)
            return True
        return self._write(p, remaining)

    # ── replay ────────────────────────────────────────────────────────

    def replay(self):
        """Merge pending batches into the thread state, then clear the file.

        Order is: merge every non-``delivered`` batch into its thread's
        buffer, persist the state under a checked write, and ONLY then
        remove the journal — a failed persist keeps the file for the next
        replay. ``delivered`` batches are handed-off content whose record
        is already disk hygiene; they are removed, never restored. Dedupe
        is by the durable ``euid`` when present and by full identity
        ``(sender, text, ts)`` otherwise, so a re-run is a no-op and a
        same-text entry at a new timestamp is a distinct occurrence.
        """
        try:
            batches = self.load()["batches"]
        except JournalCorrupt as e:
            logger.warning("Refusing to replay a corrupt %s: %s", FILENAME, e)
            return False
        if not batches:
            self._delete()
            return True
        pending = [b for b in batches if b.get("delivered") is not True]
        if not pending:
            self._delete()
            return True

        restored = {}
        windows = {}
        indexes = {}
        for batch in pending:
            name = str(batch.get("name") or "")
            st = self._owner._adaptive_state(name)
            if name not in indexes:
                buffer = st.setdefault("buffer", [])
                indexes[name] = (
                    {e.get("euid") for e in buffer
                     if isinstance(e, dict) and isinstance(e.get("euid"), str)
                     and e.get("euid")},
                    {_full_identity(e) for e in buffer if isinstance(e, dict)},
                )
                restored[name] = []
            euids, identities = indexes[name]
            for entry in batch.get("entries") or []:
                if not isinstance(entry, dict):
                    continue
                euid = entry.get("euid")
                if isinstance(euid, str) and euid and euid in euids:
                    continue
                if _full_identity(entry) in identities:
                    continue
                copy_entry = dict(entry)
                restored[name].append(copy_entry)
                if isinstance(euid, str) and euid:
                    euids.add(euid)
                identities.add(_full_identity(copy_entry))
            try:
                windows[name] = float(batch.get("window"))
            except (TypeError, ValueError):
                windows[name] = DEFAULT_WINDOW

        if not any(restored.values()):
            # Proven coverage: every entry already lives in the persisted
            # state. The replay is a no-op and the records are redundant.
            self._delete()
            return True

        before = copy.deepcopy(self._owner._unified_threads)
        now = time.time()
        for name, entries in restored.items():
            if not entries:
                continue
            st = self._owner._adaptive_state(name)
            st.setdefault("buffer", [])[:0] = entries
            st["state"] = "digesting"
            st["digest_until"] = now + (windows.get(name) or DEFAULT_WINDOW)
            logger.info(
                "flush journal replay: %d entries restaged for %r",
                len(entries), name)
        if not self._owner._save_unified_threads():
            # RAM must not run ahead of the durable state the journal still
            # guards; the next replay starts from the same bytes again.
            self._owner._unified_threads.clear()
            self._owner._unified_threads.update(before)
            logger.warning(
                "flush journal replay persist failed — journal kept for the "
                "next replay")
            return False
        self._delete()
        return True

    def _delete(self):
        p = self.path()
        if not p or not p.exists():
            return
        try:
            p.unlink()
        except OSError as e:
            logger.warning("%s unlink failed: %s", FILENAME, e)
