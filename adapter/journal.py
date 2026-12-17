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

Replay identity
---------------
The replay merges by the durable occurrence id (``euid``) only. Content is
never an identity for resolution: two occurrences with identical
sender/text/timestamp are two messages. Two migration-only exceptions
exist and both live here, where the one-time legacy data is read:

* one-sided legacy identity adoption — an entry without a ``euid`` folds
  into the state copy with the same ``(mid, sender, ts)`` when that match
  is unambiguous;
* pure-legacy overlap — an id-less batch entry that shares its exact
  ``(sender, text, ts)`` identity with the thread's buffer, at ANY
  multiplicity, is not resolvable from disk. The whole batch is moved to
  the quarantine sidecar (JQ) instead of being collapsed: no content is
  lost, no duplicate is delivered, and a recorded operator decision is
  applied by the next replay.
"""

from __future__ import annotations


import copy
import hashlib
import json
import time
import uuid

from .contracts import DEFAULT_WINDOW
from .log import get_logger
from .state import _merge_by_euid

_log = get_logger("journal")

FILENAME = "unified_flush_journal.json"



class JournalCorrupt(RuntimeError):
    """The journal does not satisfy its schema; the bytes stay untouched."""


def _as_ts(value) -> float:
    try:
        return float(value or 0.0)
    except (TypeError, ValueError):
        return 0.0


def _window_of(batch) -> float:
    """The re-arm window a batch carries (``DEFAULT_WINDOW`` when unusable)."""
    try:
        return float(batch.get("window"))
    except (AttributeError, TypeError, ValueError):
        return DEFAULT_WINDOW


def _legacy_identity(entry) -> tuple:
    """Exact legacy identity ``(sender, text, ts)`` of ONE entry.

    Used ONLY by the overlap DETECTION of the migration window (it is
    written into the quarantine record for the operator) — never as an
    identity for merging.
    """
    return (
        str(entry.get("sender") or ""),
        str(entry.get("text") or ""),
        repr(_as_ts(entry.get("ts"))),
    )


def _mid_identity(entry, owner: str):
    """Exact legacy identity ``(mid, sender, ts)``, or ``None``.

    A bare (pre-revision) mid is qualified with its attributing bridge
    ``owner``; without an attribution the identity is unknown and no
    adoption may happen on it.
    """
    mid = entry.get("mid")
    if not isinstance(mid, str) or not mid:
        return None
    if "~" in mid:
        qualified = mid
    elif owner:
        qualified = f"{owner}~{mid}"
    else:
        return None
    return (
        qualified,
        str(entry.get("sender") or ""),
        repr(_as_ts(entry.get("ts"))),
    )


def _dedupe_new_entries(entries, seen) -> list:
    """Keep ONE occurrence per durable ``euid`` across a whole pass.

    ``seen`` holds the euids already present in the buffer or merged by an
    earlier batch of the same thread; it is updated in place. An entry
    without an euid is never deduplicated by content (content is not an
    identity). True twins carry different euids and both survive.
    """
    out = []
    for entry in entries:
        euid = entry.get("euid")
        if isinstance(euid, str) and euid:
            if euid in seen:
                continue
            seen.add(euid)
        out.append(entry)
    return out


def _union_durable(ram, on_disk, migration_euids=None) -> list:
    """Union of the persisted buffer and the RAM buffer for the coverage proof.

    euids identify. An ID-LESS disk entry is the twin of a RAM entry ONLY
    when that RAM entry's euid was stamped by the startup MIGRATION
    (``migration_euids`` — the loader assigns it to an entry that still
    had none on disk): same occurrence, migration not yet persisted. An
    independent RAM entry with the same ``(sender, text, ts)`` is a
    DIFFERENT occurrence and never removes the disk entry.
    """
    ram = [e for e in (ram or []) if isinstance(e, dict)]
    migration_euids = set(migration_euids or ())
    ram_euids = {e.get("euid") for e in ram
                 if isinstance(e.get("euid"), str) and e.get("euid")}
    legacy_counts = {}
    for e in ram:
        euid = e.get("euid")
        if isinstance(euid, str) and euid and euid in migration_euids:
            key = _legacy_identity(e)
            legacy_counts[key] = legacy_counts.get(key, 0) + 1
    kept_disk = []
    for e in on_disk or []:
        if not isinstance(e, dict):
            continue
        euid = e.get("euid")
        if isinstance(euid, str) and euid:
            if euid not in ram_euids:
                kept_disk.append(e)
            continue
        key = _legacy_identity(e)
        if legacy_counts.get(key, 0) > 0:
            legacy_counts[key] -= 1
            continue                # the RAM twin (with euid) is this entry
        kept_disk.append(e)
    return _merge_by_euid(kept_disk, ram)


def _restore_in_place(target, snapshot) -> None:
    """Restore ``snapshot`` into ``target`` without replacing containers.

    Dict/list objects already referenced by callers keep their identity;
    only their content is rewritten to the snapshot (deep copies, so a
    later mutation cannot leak back into the snapshot).
    """
    if isinstance(target, dict) and isinstance(snapshot, dict):
        for key in list(target):
            if key not in snapshot:
                del target[key]
        for key, value in snapshot.items():
            current = target.get(key)
            if isinstance(current, dict) and isinstance(value, dict):
                _restore_in_place(current, value)
            elif isinstance(current, list) and isinstance(value, list):
                _restore_in_place(current, value)
            else:
                target[key] = copy.deepcopy(value)
    elif isinstance(target, list) and isinstance(snapshot, list):
        if len(target) == len(snapshot) and all(
                isinstance(a, dict) and isinstance(b, dict)
                for a, b in zip(target, snapshot)):
            for a, b in zip(target, snapshot):
                _restore_in_place(a, b)
        else:
            target[:] = copy.deepcopy(snapshot)


class FlushJournal:
    """Crash-safe record of rendered batches awaiting a durable outcome."""

    def __init__(self, owner):
        self._owner = owner
        self._quarantine = QuarantineStore(owner)

    # ── path and reads ────────────────────────────────────────────────

    def path(self):
        """Journal file path, or ``None`` when no bridge dir is configured."""
        if getattr(self._owner, "_bridge_dir", None) is None:
            return None
        base = self._owner._unified_path()
        return base.with_name(FILENAME) if base else None

    def quarantine(self) -> QuarantineStore:
        """The JQ sidecar of the migration-window overlap."""
        return self._quarantine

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
            _log.warning("Bad %s: %s", FILENAME, e)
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
        for key in ("window", "ts"):
            value = batch.get(key)
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise JournalCorrupt(f"batch carries no numeric {key}")
        if not isinstance(batch.get("bridge"), str):
            raise JournalCorrupt("batch carries no bridge")
        if "delivered" in batch and batch["delivered"] is not True:
            raise JournalCorrupt("batch delivered flag is not true")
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
            if "dispatched" in entry and entry["dispatched"] is not True:
                raise JournalCorrupt("batch entry dispatched flag is not true")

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
            _log.warning("Refusing to journal a flush: %s", e)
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
            _log.warning("Cannot mark a delivered batch: %s", e)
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
            _log.warning("Cannot remove a batch: %s", e)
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
                _log.warning("%s unlink failed: %s", FILENAME, e)
            return True
        return self._write(p, remaining)

    # ── in-process resolution (no restart) ────────────────────────────

    def resolve(self, name=None, skip=()):
        """Resolve unresolved UNOWNED batches into the thread state (§9.1).

        The in-process twin of :meth:`replay`: the same euid merge, the same
        J5 quarantine rule, the same persist-before-pop ordering — but for
        the batches of ONE thread (the resolution step of that thread's
        flush attempt) or of every thread in journal order (the periodic
        resolution sweep), and never for a bid a live attempt still owns.

        ``skip`` are the bids of live owners: a LIVE owned bid is
        untouchable — not merged, not marked, not popped (§11). Delivered
        unowned batches are disk hygiene only and are removed.

        An orphaned UNMARKED bid carries no proof that a positive handoff
        happened, so it is resolved by re-merging its entries into the
        current state — the mark is NEVER repeated for it (J4/§9.1).

        Returns ``True`` when every scoped batch is gone or covered, and
        ``False`` as soon as a checked write failed (the batch then stays
        and the next attempt repeats the same resolution).
        """
        skip = {b for b in skip if b}
        try:
            batches = self.load()["batches"]
        except JournalCorrupt as e:
            _log.warning("Cannot resolve flush journal batches: %s", e)
            return False
        p = self.path()
        if not p:
            return False
        scoped = [
            b for b in batches
            if b["bid"] not in skip
            and (name is None or str(b.get("name") or "") == str(name))
        ]
        if not scoped:
            return True
        delivered = [b for b in scoped if b.get("delivered") is True]
        pending = [b for b in scoped if b.get("delivered") is not True]

        groups = {}
        for batch in pending:
            key = str(batch.get("name") or "")
            groups.setdefault(key, []).extend(
                e for e in (batch.get("entries") or []) if isinstance(e, dict))

        # Durable coverage proof: the classic-case no-op is allowed ONLY
        # when every batch euid already sits in the PERSISTED buffer. RAM
        # may run ahead of the disk (a re-arm or a flush persist failed),
        # so the union of the durable buffer and the RAM buffer is installed
        # before classifying — the batch entries then either really are
        # durable (no-op) or they are merged and persisted below.
        before = copy.deepcopy(self._owner._unified_threads)
        ram_ahead = False
        read = getattr(self._owner, "_durable_unified_state", None)
        durable = read() if callable(read) else None
        if callable(read) and durable is None:
            return False            # cannot prove coverage → keep the batch
        if durable is not None:
            for key in {str(b.get("name") or "") for b in pending}:
                st = self._owner._adaptive_state(key)
                thread = durable.get(key)
                blob = thread.get("_adaptive") if isinstance(thread, dict) else None
                on_disk = (blob or {}).get("buffer") or []
                union = _union_durable(
                    st.get("buffer") or [], on_disk,
                    getattr(self._owner, "_migration_stamped_euids", None))
                if [e.get("euid") for e in union] != [
                        e.get("euid") for e in on_disk]:
                    ram_ahead = True
                st["buffer"] = union

        store = self.quarantine()
        merged = {}
        windows = {}
        quarantined = []
        adopted = False
        seen = {}
        for batch in pending:
            key = str(batch.get("name") or "")
            st = self._owner._adaptive_state(key)
            buffer = st.setdefault("buffer", [])
            seen_key = seen.setdefault(key, {
                e.get("euid") for e in buffer
                if isinstance(e, dict)
                and isinstance(e.get("euid"), str) and e.get("euid")})
            entries, overlap, stamped = self._classify(
                batch, buffer, groups.get(key, []), key,
                str(batch.get("bridge") or ""))
            adopted = adopted or stamped
            if overlap:
                quarantined.append((batch, entries, overlap))
                continue
            entries = _dedupe_new_entries(entries, seen_key)
            merged.setdefault(key, []).extend(entries)
            windows[key] = _window_of(batch)

        # JQ record first: a failed write keeps the batch out of both the
        # state and the quarantine (no silent collapse, no loss).
        for batch, entries, overlap in quarantined:
            qid = store.add(batch["bid"], batch.get("name"), entries, overlap)
            if qid is None:
                self._rollback(before)
                _log.warning(
                    "resolution: quarantine write failed — the batch stays "
                    "in the journal")
                return False
            _log.warning(
                "resolution: pure-legacy overlap of thread %r quarantined as "
                "%s — awaiting an operator decision",
                batch.get("name"), qid)

        now = time.time()
        for key, entries in merged.items():
            if not entries:
                continue
            st = self._owner._adaptive_state(key)
            st["buffer"] = _merge_by_euid(st.get("buffer") or [], entries)
            st["state"] = "digesting"
            st["digest_until"] = now + (windows.get(key) or DEFAULT_WINDOW)
            _log.warning(
                "resolution: re-merged %d journal entr(ies) into %r "
                "(checked persist next)", len(entries), key)

        if any(merged.values()) or adopted or ram_ahead:
            if not self._owner._save_unified_threads():
                self._rollback(before)
                _log.warning(
                    "resolution persist failed — the batch stays in the "
                    "journal (sole durable copy); the next attempt repeats "
                    "this resolution")
                return False

        # Every scoped batch is now durably represented: retire them.
        for batch, _entries, _overlap in quarantined:
            self.pop(batch["bid"])
        for batch in pending:
            self.pop(batch["bid"])
        for batch in delivered:
            self.pop(batch["bid"])
        return True

    def supersede(self, bid, skip=()):
        """J8: a confirmed delivery retires the batches it fully covers.

        A batch is retired only when its ``euid`` set is a subset of the
        delivered batch's (uncovered entries are never discarded) and when
        it is not owned by a live attempt. One checked write.
        """
        if not bid:
            return False
        try:
            batches = self.load()["batches"]
        except JournalCorrupt as e:
            _log.warning("Cannot supersede journal batches: %s", e)
            return False
        delivered = next((b for b in batches if b["bid"] == bid), None)
        if delivered is None:
            return True
        covered = {e.get("euid") for e in delivered.get("entries") or []
                   if isinstance(e, dict) and e.get("euid")}
        if not covered:
            return True
        skip = {b for b in skip if b} | {bid}
        victims = []
        for batch in batches:
            if batch["bid"] in skip:
                continue
            entries = batch.get("entries")
            if not isinstance(entries, list) or not entries:
                continue
            euids = set()
            fully_covered = True
            for entry in entries:
                if not isinstance(entry, dict):
                    fully_covered = False
                    break
                euid = entry.get("euid")
                if not isinstance(euid, str) or not euid:
                    # Unknown identity: one id-less entry makes the whole
                    # batch unprovable — never retire an unproven entry.
                    fully_covered = False
                    break
                euids.add(euid)
            if fully_covered and euids <= covered:
                victims.append(batch["bid"])
        if not victims:
            return True
        remaining = [b for b in batches if b["bid"] not in victims]
        p = self.path()
        if not p:
            return False
        if not remaining:
            if not self._write(p, []):
                return False
            self._delete()
            _log.info(
                "J8 supersession: %d covered batch(es) retired", len(victims))
            return True
        if not self._write(p, remaining):
            return False
        _log.info(
            "J8 supersession: %d covered batch(es) retired", len(victims))
        return True

    # ── replay ────────────────────────────────────────────────────────

    def replay(self):
        """Apply recorded decisions, then merge pending batches (J5/J10).

        Order: recorded quarantine decisions (apply-then-retire, per
        record) → quarantine the batches of the pure-legacy overlap (JQ
        write first, batch popped only after it) → merge every remaining
        batch by ``euid`` → persist the state under a checked write → and
        ONLY then remove the journal. A failed persist keeps the file for
        the next replay. ``delivered`` batches are handed-off content whose
        record is already disk hygiene; they are removed, never restored.
        """
        try:
            batches = self.load()["batches"]
        except JournalCorrupt as e:
            _log.warning("Refusing to replay a corrupt %s: %s", FILENAME, e)
            return False
        store = self.quarantine()
        try:
            records = store.load()["quarantined"]
        except QuarantineCorrupt as e:
            _log.warning(
                "Refusing to replay with a corrupt quarantine file: %s", e)
            return False
        if not self._apply_decisions(store, records):
            return False
        # F07: the applied decisions may have removed their covered source
        # batches from the journal — re-read the batch list so a consumed
        # batch is never classified (and quarantined) a second time
        try:
            batches = self.load()["batches"]
        except JournalCorrupt as e:
            _log.warning("Refusing to replay a corrupt %s: %s", FILENAME, e)
            return False

        pending = [b for b in batches if b.get("delivered") is not True]
        if not pending:
            self._delete()
            return True

        before = copy.deepcopy(self._owner._unified_threads)
        groups = {}
        for batch in pending:
            name = str(batch.get("name") or "")
            groups.setdefault(name, []).extend(
                e for e in (batch.get("entries") or []) if isinstance(e, dict))

        merged = {}
        windows = {}
        quarantined = []
        adopted = False
        seen = {}
        for batch in pending:
            name = str(batch.get("name") or "")
            bridge = str(batch.get("bridge") or "")
            st = self._owner._adaptive_state(name)
            buffer = st.setdefault("buffer", [])
            seen_key = seen.setdefault(name, {
                e.get("euid") for e in buffer
                if isinstance(e, dict)
                and isinstance(e.get("euid"), str) and e.get("euid")})
            entries, overlap, stamped = self._classify(
                batch, buffer, groups.get(name, []), name, bridge)
            adopted = adopted or stamped
            if overlap:
                quarantined.append((batch, entries, overlap))
                continue
            entries = _dedupe_new_entries(entries, seen_key)
            merged.setdefault(name, []).extend(entries)
            try:
                windows[name] = float(batch.get("window"))
            except (TypeError, ValueError):
                windows[name] = DEFAULT_WINDOW

        # 1) JQ record first: a failed write keeps the batch in J and the
        #    thread state untouched by this batch.
        for batch, entries, overlap in quarantined:
            qid = store.add(batch["bid"], batch.get("name"), entries, overlap)
            if qid is None:
                self._rollback(before)
                _log.warning(
                    "flush journal replay: quarantine write failed — "
                    "the batch stays in the journal")
                return False
            _log.warning(
                "flush journal replay: pure-legacy overlap of thread %r "
                "quarantined as %s (%d entries) — awaiting an operator "
                "decision", batch.get("name"), qid, len(entries))
        # 2) only then drop those batches from J (the record is durable).
        for batch, _entries, _overlap in quarantined:
            self.pop(batch["bid"])

        # 3) restage the mergeable entries and persist before clearing J.
        now = time.time()
        for name, entries in merged.items():
            if not entries:
                continue
            st = self._owner._adaptive_state(name)
            st.setdefault("buffer", [])[:0] = entries
            st["state"] = "digesting"
            st["digest_until"] = now + (windows.get(name) or DEFAULT_WINDOW)
            _log.info(
                "flush journal replay: %d entries restaged for %r",
                len(entries), name)

        if any(merged.values()) or adopted:
            if not self._owner._save_unified_threads():
                # RAM must not run ahead of the durable state the journal
                # still guards; the next replay starts from the same bytes.
                self._rollback(before)
                _log.warning(
                    "flush journal replay persist failed — journal kept for "
                    "the next replay")
                return False
        self._delete()
        return True

    # ── replay: quarantine decisions (record → apply → retire) ────────

    def _apply_decisions(self, store, records) -> bool:
        """Apply every RECORDED decision per record, then retire it.

        An undecided record is never applied (it is operator-pending) and
        only reported: the overlap sits durably on disk with no content
        loss and no duplicate delivery.
        """
        undecided = [r for r in records if r.get("decision") is None]
        if undecided:
            _log.warning(
                "%d quarantined legacy batch(es) await an operator decision "
                "in %s: %s", len(undecided), store.path(),
                ", ".join(str(r.get("qid")) for r in undecided))
        for record in [r for r in records if r.get("decision") is not None]:
            outcome = (record.get("decision") or {}).get("outcome")
            # F07: the source batch this record quarantined may still sit
            # in the journal (crash between the quarantine write and the
            # pop, or between the write and the replay). Remove the
            # CLEARLY COVERED source batch (same bid, same thread, same
            # content) by a checked write BEFORE the decision is applied —
            # otherwise the surviving batch would be quarantined again as
            # a fresh undecided record on the same pass.
            bid = str(record.get("bid") or "")
            if bid:
                try:
                    batch_list = self.load()["batches"]
                except JournalCorrupt as e:
                    _log.warning(
                        "Cannot apply quarantine decision %s: %s",
                        record.get("qid"), e)
                    return False
                match = next((b for b in batch_list
                              if b.get("bid") == bid), None)
                if (match is not None
                        and self._record_covers_batch(match, record)):
                    if not self.pop(bid):
                        _log.warning(
                            "quarantine record %s: covered source batch %s "
                            "could not be removed — decision not applied "
                            "yet", record.get("qid"), bid)
                        return False
            if outcome == "deliver":
                if not self._apply_deliver(record):
                    return False
            # adopt_as_duplicate writes nothing: the recorded operator act
            # is the entire content decision. Retire either way, and only
            # after the deliver apply persisted.
            if not store.pop(record.get("qid")):
                _log.warning(
                    "quarantine record %s could not be retired — the next "
                    "replay re-applies it", record.get("qid"))
                return False
        return True

    @staticmethod
    def _record_covers_batch(batch, record) -> bool:
        """Does ``record`` quarantine exactly this source batch (F07)?"""
        if str(batch.get("name") or "") != str(record.get("name") or ""):
            return False

        def sig(entries):
            return sorted(
                (str(e.get("sender") or ""), str(e.get("text") or ""),
                 float(e.get("ts") or 0.0))
                for e in entries if isinstance(e, dict))

        return sig(batch.get("entries") or []) == sig(
            record.get("entries") or [])

    def pending_decided_records(self, name=None):
        """Decided quarantine records whose apply/retire has not completed.

        ``None`` when the quarantine store is unreadable/corrupt — callers
        must treat that as "unknown, assume pending" (fail closed)."""
        try:
            records = self.quarantine().load()["quarantined"]
        except QuarantineCorrupt:
            return None
        pending = []
        for record in records:
            if record.get("decision") is None:
                continue
            if name is not None and str(record.get("name") or "") != str(name):
                continue
            pending.append(record)
        return pending

    def _apply_deliver(self, record) -> bool:
        """A2: merge one decided record into S by its PERSISTED euids."""
        before = copy.deepcopy(self._owner._unified_threads)
        name = str(record.get("name") or "")
        st = self._owner._adaptive_state(name)
        buffer = st.setdefault("buffer", [])
        known = {e.get("euid") for e in buffer if isinstance(e, dict)}
        additions = [dict(e) for e in record.get("entries") or []
                     if isinstance(e, dict) and e.get("euid") not in known]
        if not additions:
            return True                 # every euid present: proven coverage
        buffer[:0] = additions
        st["state"] = "digesting"
        st["digest_until"] = time.time() + DEFAULT_WINDOW
        if not self._owner._save_unified_threads():
            self._rollback(before)
            _log.warning(
                "quarantine decision apply persist failed for %r — the "
                "record and its euids stay the sole copy", name)
            return False
        _log.info(
            "quarantine decision applied: %d entries delivered for %r",
            len(additions), name)
        return True

    # ── replay: classification ────────────────────────────────────────

    def _classify(self, batch, buffer, group, name, bridge):
        """Split ONE batch into mergeable entries or a quarantine verdict.

        Returns ``(entries, overlap, adopted)``: ``overlap`` non-empty
        means the WHOLE batch is quarantined (nothing of it is merged);
        ``adopted`` reports a state copy that adopted the batch's ``euid``
        and therefore needs its own persist.
        """
        entries = [e for e in (batch.get("entries") or [])
                   if isinstance(e, dict)]
        to_merge = []
        overlap = {}
        stamps = []
        for entry in entries:
            covered, stamp = self._covered(entry, buffer, group, name, bridge)
            if stamp is not None:
                stamps.append(stamp)
            if covered:
                continue
            if not entry.get("euid"):
                row = self._overlap_row(entry, buffer, entries)
                if row is not None:
                    overlap[row[0]] = row
                    continue
            copy_entry = dict(entry)
            if not copy_entry.get("euid"):
                # First persist this occurrence takes part in (I4).
                copy_entry["euid"] = uuid.uuid4().hex
            to_merge.append(copy_entry)
        if overlap:
            # Nothing of a quarantined batch is merged: the ambiguity is
            # the whole batch's, and no euid is minted for it here.
            return entries, list(overlap.values()), False
        for state_copy, euid in stamps:
            state_copy["euid"] = euid
        return to_merge, [], bool(stamps)

    def _covered(self, entry, buffer, group, name, bridge):
        """Is this batch entry already represented in the state?

        Returns ``(covered, stamp)``. ``stamp`` is ``(state_copy, euid)``
        when the state copy still lacks the identity the batch copy
        carries (a replay that crashed after stamping J): the state copy
        adopts it at the replay persist instead of duplicating the
        occurrence.
        """
        euid = entry.get("euid")
        if isinstance(euid, str) and euid and any(
                isinstance(other.get("euid"), str)
                and other.get("euid") == euid for other in buffer):
            return True, None            # rule 1: euid identity match
        identity = _mid_identity(entry, bridge)
        if identity is None:
            return False, None
        batch_matches = [other for other in group
                         if _mid_identity(other, bridge) == identity]
        state_matches = [
            other for other in buffer
            if _mid_identity(other, self._state_mid_owner(name, other))
            == identity]
        if len(batch_matches) != 1 or len(state_matches) != 1:
            return False, None           # ambiguous → no adoption
        state_copy = state_matches[0]
        batch_euid = euid if isinstance(euid, str) and euid else ""
        state_euid = state_copy.get("euid")
        state_euid = state_euid if isinstance(state_euid, str) else ""
        if batch_euid and state_euid and batch_euid != state_euid:
            # Two persisted identities: two occurrences (I2), never a
            # content decision.
            return False, None
        if batch_euid and not state_euid:
            return True, (state_copy, batch_euid)
        return True, None

    def _overlap_row(self, entry, buffer, entries):
        """The exact ``(sender, text, ts)`` overlap row, or ``None``."""
        identity = _legacy_identity(entry)
        state_count = sum(1 for other in buffer
                          if _legacy_identity(other) == identity)
        if not state_count:
            return None
        batch_count = sum(1 for other in entries
                          if _legacy_identity(other) == identity)
        return [identity_key(entry, with_mid=False), batch_count, state_count]

    def _state_mid_owner(self, name, entry) -> str:
        """The bridge a bare state-carried mid can be attributed to."""
        resolve = getattr(self._owner, "_legacy_mid_bridge", None)
        if resolve is None:
            return ""
        return str(resolve(name, entry.get("sender") or "") or "")

    # ── housekeeping ──────────────────────────────────────────────────

    def _rollback(self, before) -> None:
        """Restore the state to ``before`` preserving nested identities.

        Callers hold references to the thread's adaptive dict across a
        resolution/replay step. Replacing those nested dicts with copies
        (``clear()`` + ``update()``) detaches the references, so a later
        mutation lands in a dead dict and a subsequent save drops it.
        """
        threads = self._owner._unified_threads
        if not isinstance(threads, dict) or not isinstance(before, dict):
            threads.clear()
            threads.update(copy.deepcopy(before))
            return
        for key in list(threads):
            if key not in before:
                del threads[key]
        for key, value in before.items():
            current = threads.get(key)
            if isinstance(current, dict) and isinstance(value, dict):
                _restore_in_place(current, value)
            else:
                threads[key] = copy.deepcopy(value)

    def _delete(self):
        p = self.path()
        if not p or not p.exists():
            return
        try:
            p.unlink()
        except OSError as e:
            _log.warning("%s unlink failed: %s", FILENAME, e)


# ── Quarantine sidecar (legacy replay overlap, JQ) ──────────────────

QUARANTINE_FILENAME = "unified_flush_journal_quarantine.json"

OUTCOMES = ("deliver", "adopt_as_duplicate")


class QuarantineCorrupt(RuntimeError):
    """The quarantine file violates its schema; the bytes stay untouched."""


def identity_key(entry, with_mid: bool = True) -> str:
    """Canonical text of an entry's exact legacy identity tuple.

    ``(mid, sender, ts)`` when the entry carries a mid (``with_mid``),
    ``(sender, text, ts)`` otherwise — exact tuple equality, never a
    heuristic (the operator reads the multiset, the engine never resolves
    by content).
    """
    try:
        ts = float(entry.get("ts") or 0.0)
    except (TypeError, ValueError):
        ts = 0.0
    mid = entry.get("mid")
    if with_mid and isinstance(mid, str) and mid:
        parts = ["mid", mid, str(entry.get("sender") or ""), repr(ts)]
    else:
        parts = ["text", str(entry.get("sender") or ""),
                 str(entry.get("text") or ""), repr(ts)]
    return json.dumps(parts, ensure_ascii=False)


def qid_for(bid: str, name: str, keys) -> str:
    """Deterministic AND collision-free quarantine id.

    The unique batch id is part of the hash, so two DIFFERENT batches
    with identical content derive two different ids (each quarantines as
    its own record) while a re-run of the SAME batch re-derives its own.
    """
    payload = "q|" + str(bid) + "|" + str(name) + "|" + "|".join(sorted(keys))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:32]


class QuarantineStore:
    """The JQ sidecar: records awaiting a decision and recorded decisions."""

    def __init__(self, owner):
        self._owner = owner

    def path(self):
        base = self._owner._unified_path()
        return base.with_name(QUARANTINE_FILENAME) if base else None

    # ── reads ─────────────────────────────────────────────────────────

    def load(self) -> dict:
        """Read and schema-validate the sidecar; missing reads as empty."""
        p = self.path()
        if not p or not p.exists():
            return {"quarantined": []}
        try:
            data = json.loads(p.read_text("utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as e:
            raise QuarantineCorrupt(f"unreadable quarantine file: {e}") from e
        return self._validate(data)

    def read(self) -> dict:
        """Best-effort read for diagnostics — never raises."""
        try:
            return self.load()
        except QuarantineCorrupt as e:
            _log.warning("Bad %s: %s", QUARANTINE_FILENAME, e)
            return {"quarantined": []}

    @classmethod
    def _validate(cls, data) -> dict:
        if not isinstance(data, dict):
            raise QuarantineCorrupt("quarantine file is not an object")
        records = data.get("quarantined")
        if not isinstance(records, list):
            raise QuarantineCorrupt("quarantine file carries no record list")
        for record in records:
            cls._validate_record(record)
        return data

    @staticmethod
    def _validate_record(record) -> None:
        if not isinstance(record, dict):
            raise QuarantineCorrupt("quarantine record is not an object")
        for key in ("qid", "bid", "name"):
            if not isinstance(record.get(key), str) or not record[key]:
                raise QuarantineCorrupt(f"quarantine record carries no {key}")
        entries = record.get("entries")
        if not isinstance(entries, list) or not entries:
            raise QuarantineCorrupt("quarantine record carries no entries")
        for entry in entries:
            if not isinstance(entry, dict):
                raise QuarantineCorrupt("quarantine entry is not an object")
            for key in ("sender", "text"):
                if not isinstance(entry.get(key), str):
                    raise QuarantineCorrupt(f"quarantine entry carries no {key}")
            if isinstance(entry.get("ts"), bool) or not isinstance(
                    entry.get("ts"), (int, float)):
                raise QuarantineCorrupt("quarantine entry carries no numeric ts")
            if not isinstance(entry.get("euid"), str) or not entry["euid"]:
                # Stamped at quarantine time, BEFORE any decision exists.
                raise QuarantineCorrupt("quarantine entry carries no euid")
            if "mid" in entry and not isinstance(entry["mid"], str):
                raise QuarantineCorrupt("quarantine entry mid is not a string")
            if "dispatched" in entry and entry["dispatched"] is not True:
                raise QuarantineCorrupt(
                    "quarantine entry dispatched flag is not true")
        overlap = record.get("overlap")
        if not isinstance(overlap, list):
            raise QuarantineCorrupt("quarantine record carries no overlap list")
        for item in overlap:
            if (not isinstance(item, list) or len(item) != 3
                    or not isinstance(item[0], str)
                    or isinstance(item[1], bool) or not isinstance(item[1], int)
                    or isinstance(item[2], bool) or not isinstance(item[2], int)):
                raise QuarantineCorrupt("quarantine overlap row is invalid")
        record_ts = record.get("ts")
        if isinstance(record_ts, bool) or not isinstance(record_ts, (int, float)):
            raise QuarantineCorrupt("quarantine record carries no numeric ts")
        decision = record.get("decision")
        if decision is not None:
            if not isinstance(decision, dict):
                raise QuarantineCorrupt("quarantine decision is not an object")
            if decision.get("outcome") not in OUTCOMES:
                raise QuarantineCorrupt("quarantine decision outcome is unknown")
            if not isinstance(decision.get("note"), str):
                raise QuarantineCorrupt("quarantine decision carries no note")
            decision_ts = decision.get("ts")
            if isinstance(decision_ts, bool) or not isinstance(
                    decision_ts, (int, float)):
                raise QuarantineCorrupt(
                    "quarantine decision carries no timestamp")

    # ── mutations ─────────────────────────────────────────────────────

    def _write(self, records) -> bool:
        p = self.path()
        if not p:
            return False
        return bool(self._owner._atomic_write_json(p, {"quarantined": records}))

    def add(self, bid, name, entries, overlap) -> "str | None":
        """Quarantine ONE batch (idempotent per batch id).

        Returns the record's qid, or ``None`` when the checked write did
        not land (the caller keeps the batch in the journal and does not
        touch the thread state). Re-adding the same batch — a re-run after
        a crash — finds its record and is a no-op.
        """
        try:
            records = self.load()["quarantined"]
        except QuarantineCorrupt as e:
            _log.warning("Refusing to quarantine a batch: %s", e)
            return None
        keys = [identity_key(entry) for entry in entries]
        qid = qid_for(bid, name, keys)
        if any(record.get("qid") == qid for record in records):
            return qid
        stamped = []
        for entry in entries:
            copy_entry = dict(entry)
            if not copy_entry.get("euid"):
                copy_entry["euid"] = uuid.uuid4().hex
            stamped.append(copy_entry)
        records.append({
            "qid": qid,
            "bid": str(bid),
            "name": str(name),
            "entries": stamped,
            "overlap": [list(item) for item in overlap],
            "ts": time.time(),
            "decision": None,
        })
        if not self._write(records):
            return None
        return qid

    def decide(self, qid, outcome, note="") -> bool:
        """RECORD an operator decision; applying is the replay's job.

        A recorded decision changes nothing by itself: the next replay
        applies it per record (apply-then-retire on the persisted euids).
        """
        if outcome not in OUTCOMES:
            raise ValueError(f"unknown quarantine outcome {outcome!r}")
        try:
            records = self.load()["quarantined"]
        except QuarantineCorrupt as e:
            _log.warning("Cannot record a quarantine decision: %s", e)
            return False
        changed = False
        conflict = False
        for record in records:
            if record.get("qid") != qid:
                continue
            existing = record.get("decision")
            if existing is not None:
                # a recorded decision is never re-decided: an identical
                # repeat is an idempotent success, a DIFFERENT outcome is
                # a conflict (False — the first decision stays untouched)
                if (isinstance(existing, dict)
                        and existing.get("outcome") != outcome):
                    conflict = True
                continue
            record["decision"] = {
                "outcome": outcome, "note": str(note), "ts": time.time(),
            }
            changed = True
        if conflict:
            return False
        if not changed:
            return any(r.get("qid") == qid for r in records)
        return self._write(records)

    def pop(self, qid) -> bool:
        """Retire ONE record (checked, atomic); ``True`` when it is gone."""
        if not qid:
            return True
        try:
            records = self.load()["quarantined"]
        except QuarantineCorrupt as e:
            _log.warning("Cannot retire a quarantine record: %s", e)
            return False
        remaining = [r for r in records if r.get("qid") != qid]
        if len(remaining) == len(records):
            return True
        if not remaining:
            p = self.path()
            if not self._write([]):
                return False
            try:
                p.unlink()
            except OSError as e:
                _log.warning("%s unlink failed: %s", QUARANTINE_FILENAME, e)
            return True
        return self._write(remaining)
