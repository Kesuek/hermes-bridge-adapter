"""Migration quarantine sidecar for the legacy replay overlap (JQ).

A journal batch whose id-less entries share their exact legacy identity
with the thread's persisted buffer cannot be resolved from disk: "copy of
the same occurrence" and "two genuine occurrences" look identical. The
whole batch is quarantined here instead of being collapsed, and stays —
neither delivered nor dropped — until an operator records a decision:

* ``deliver`` — merge the record's entries as distinct occurrences (their
  euids were stamped at quarantine time, so the identity predates the
  decision);
* ``adopt_as_duplicate`` — retire the record because its content is a
  copy of identical state-side content (the explicit loss decision).

The store only records and retires; applying is the replay's job (the
decision lifecycle is restart-idempotent on the persisted euids). Every
mutation is an atomic checked write, and a corrupt file fails closed: the
bytes are never overwritten.
"""

import hashlib
import json
import logging
import time
import uuid

logger = logging.getLogger("adapter")

FILENAME = "unified_flush_journal_quarantine.json"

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
        return base.with_name(FILENAME) if base else None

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
            logger.warning("Bad %s: %s", FILENAME, e)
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
            logger.warning("Refusing to quarantine a batch: %s", e)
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
            logger.warning("Cannot record a quarantine decision: %s", e)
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
            logger.warning("Cannot retire a quarantine record: %s", e)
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
                logger.warning("%s unlink failed: %s", FILENAME, e)
            return True
        return self._write(remaining)
