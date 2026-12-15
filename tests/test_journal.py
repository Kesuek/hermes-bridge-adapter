"""Durable flush-journal behaviour.

Covers the journal as its own object: checked writes that return a batch id
or ``None``, a batch list with a unique id per in-flight flush,
persist-before-delete removal, fail-closed reads of corrupt bytes, and the
restart replay (persist-then-clear with full-identity dedupe). The
journal-contract boundaries exercised here are the ones the timer and the
funnel share: a ledger copy keeps its ``dispatched`` flag through a replay,
a failed state persist never loses the entries, a delivery mark suppresses a
restore, and a missing recipient is not a positive handoff.
"""
import asyncio
import json
import sys
import time
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import adapter  # noqa: E402
from adapter import BridgeAdapter  # noqa: E402
from adapter.journal import FlushJournal, JournalCorrupt  # noqa: E402


@pytest.fixture(autouse=True)
def _register_platform():
    """Register ``bridge-adapter`` so ``Platform("bridge-adapter")`` resolves."""
    from gateway.platform_registry import platform_registry
    from adapter import register

    class _Ctx:
        def __init__(self):
            self.names = []

        def register_platform(self, *, name, **kwargs):
            from gateway.platform_registry import PlatformEntry

            entry = PlatformEntry(
                name=name, adapter_factory=kwargs.get("adapter_factory"),
                check_fn=kwargs.get("check_fn"),
                **{k: v for k, v in kwargs.items()
                   if k not in ("adapter_factory", "check_fn")},
            )
            platform_registry.register(entry)
            self.names.append(name)

    if not platform_registry.is_registered("bridge-adapter"):
        register(_Ctx())
    yield


def _make_adapter(tmp_path: Path) -> BridgeAdapter:
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir(exist_ok=True)
    cfg = PlatformConfig(enabled=True, extra={"bridge_dir": str(bridge_dir)})
    return BridgeAdapter(cfg)


def _restart_adapter(tmp_path: Path) -> BridgeAdapter:
    """A second adapter over the same bridge dir (the restart boundary)."""
    from gateway.config import PlatformConfig

    cfg = PlatformConfig(enabled=True, extra={"bridge_dir": str(tmp_path / "bridge")})
    return BridgeAdapter(cfg)


def _jpath(tmp_path: Path) -> Path:
    return tmp_path / "bridge" / "unified_flush_journal.json"


def _journal_doc(tmp_path: Path) -> dict:
    return json.loads(_jpath(tmp_path).read_text("utf-8"))


def _qpath(tmp_path: Path) -> Path:
    return tmp_path / "bridge" / "unified_flush_journal_quarantine.json"


def _qdoc(tmp_path: Path) -> dict:
    return json.loads(_qpath(tmp_path).read_text("utf-8"))


class _WriteGate:
    """Selectively fail ``_atomic_write_json`` by target filename prefix."""

    def __init__(self, fail_names):
        self.fail_names = set(fail_names)

    def __call__(self, path, data):
        if any(path.name.startswith(n) for n in self.fail_names):
            return False
        import json as _json
        path.write_text(_json.dumps(data, ensure_ascii=False), "utf-8")
        return True


def _entry(text, ts=1.0, sender="u1", **extra):
    return {"ts": ts, "sender": sender, "text": text, **extra}


def _seed_thread(a, name="team", mode="participant", buffer=None):
    st = a._adaptive_state(name)
    thread = a._unified_threads[name]
    thread["mode"] = mode
    thread["members"] = {"imsg:tc": {"bridge": "imsg", "user_id": "u1"}}
    st["state"] = "digesting" if buffer else "active"
    st["buffer"] = list(buffer or [])
    st["digest_until"] = 0.0
    st["cooldown_until"] = 0.0
    a._save_unified_threads()
    return st


def _row(a, mid, text="new"):
    inbox = a._bridge_dir / "inbox" / "imsg"
    inbox.mkdir(parents=True, exist_ok=True)
    data = {"id": mid, "sender": "u1", "text": text,
            "chat": {"id": "tc", "type": "direct", "name": "team"}}
    row = inbox / f"{mid}.json"
    row.write_text(json.dumps(data), encoding="utf-8")
    return data, row


# ── checked writes and unique batch ids ──────────────────────────────


def test_add_appends_unique_batches_in_order(tmp_path):
    """Parallel flushes append SEPARATE batches — never an overwrite — and
    each batch carries its own id."""
    a = _make_adapter(tmp_path)
    bid1 = a._journal_flush("team", [_entry("FIRST")], 25.0, "imsg")
    bid2 = a._journal_flush("team", [_entry("SECOND", ts=2.0)], 25.0, "imsg")
    assert bid1 and bid2 and bid1 != bid2
    doc = _journal_doc(tmp_path)
    assert [b["bid"] for b in doc["batches"]] == [bid1, bid2]
    assert [b["entries"][0]["text"] for b in doc["batches"]] == ["FIRST", "SECOND"]


def test_add_returns_none_when_the_checked_write_fails(tmp_path):
    a = _make_adapter(tmp_path)
    a._atomic_write_json = _WriteGate(["unified_flush_journal"])
    assert a._journal_flush("team", [_entry("A")], 25.0, "imsg") is None
    assert not _jpath(tmp_path).exists()


def test_add_round_trips_entry_fields(tmp_path):
    """``mid``/``euid``/``dispatched`` ride through the journal unchanged."""
    a = _make_adapter(tmp_path)
    entry = _entry("copy", ts=3.0, mid="imsg~m1", euid="E1", dispatched=True)
    bid = a._journal_flush("team", [entry], 25.0, "imsg")
    stored = _journal_doc(tmp_path)["batches"][0]["entries"][0]
    assert stored == entry
    assert stored["dispatched"] is True
    assert bid == _journal_doc(tmp_path)["batches"][0]["bid"]


# ── fail-closed reads ────────────────────────────────────────────────


def test_unreadable_journal_is_never_overwritten(tmp_path):
    a = _make_adapter(tmp_path)
    _jpath(tmp_path).write_text("{ not json", encoding="utf-8")
    before = _jpath(tmp_path).read_bytes()
    assert a._journal_flush("team", [_entry("A")], 25.0, "imsg") is None
    assert _jpath(tmp_path).read_bytes() == before


def test_schema_invalid_journal_is_corrupt(tmp_path):
    a = _make_adapter(tmp_path)
    _jpath(tmp_path).write_text(json.dumps({"batches": [{"bid": ""}]}),
                                encoding="utf-8")
    with pytest.raises(JournalCorrupt):
        a._journal().load()
    assert a._journal_flush("team", [_entry("A")], 25.0, "imsg") is None


def test_corrupt_journal_blocks_the_replay_and_keeps_bytes(tmp_path):
    a = _make_adapter(tmp_path)
    _jpath(tmp_path).write_text('{"batches": "nope"}', encoding="utf-8")
    before = _jpath(tmp_path).read_bytes()
    a._load_unified_threads()
    assert _jpath(tmp_path).read_bytes() == before


# ── delivery mark and checked removal ─────────────────────────────────


def test_mark_delivered_is_idempotent(tmp_path):
    a = _make_adapter(tmp_path)
    bid = a._journal_flush("team", [_entry("A")], 25.0, "imsg")
    assert a._journal_mark_delivered(bid) is True
    assert a._journal_mark_delivered(bid) is True   # repeated mark: same state
    assert _journal_doc(tmp_path)["batches"][0]["delivered"] is True


def test_pop_persists_the_remaining_list_before_deleting(tmp_path):
    a = _make_adapter(tmp_path)
    bid1 = a._journal_flush("team", [_entry("A")], 25.0, "imsg")
    bid2 = a._journal_flush("team", [_entry("B", ts=2.0)], 25.0, "imsg")
    a._journal_pop(bid1)
    assert [b["bid"] for b in _journal_doc(tmp_path)["batches"]] == [bid2]
    a._journal_pop(bid2)
    assert not _jpath(tmp_path).exists()   # emptied journal removes the file
    a._journal_pop(bid2)                   # already gone: no-op, no raise


def test_pop_is_a_checked_write(tmp_path):
    """A failed removal write keeps the batch on disk for the replay."""
    a = _make_adapter(tmp_path)
    bid = a._journal_flush("team", [_entry("A")], 25.0, "imsg")
    a._atomic_write_json = _WriteGate(["unified_flush_journal"])
    assert a._journal().pop(bid) is False
    assert [b["bid"] for b in _journal_doc(tmp_path)["batches"]] == [bid]


# ── replay: persist-then-clear and full-identity dedupe ───────────────


def test_replay_persists_state_then_clears_journal(tmp_path):
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("OLD")])
    a._journal_flush("team", [_entry("J")], 25.0, "imsg")
    a._atomic_write_json = _WriteGate(["unified_threads"])
    a._load_unified_threads()
    assert _jpath(tmp_path).exists()                  # keep on failed persist
    back = a._unified_threads["team"]["_adaptive"]
    assert "J" not in [e.get("text") for e in back.get("buffer") or []]
    a.__dict__.pop("_atomic_write_json", None)
    a._load_unified_threads()
    back = a._unified_threads["team"]["_adaptive"]
    assert "J" in [e.get("text") for e in back.get("buffer") or []]
    assert not _jpath(tmp_path).exists()              # cleared after persist


def test_replay_skips_delivered_batches(tmp_path):
    """The delivered mark is the only delivery evidence: a marked batch is
    removed, never restored as fresh material."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("OLD")])
    bid = a._journal_flush("team", [_entry("HANDED_OFF")], 25.0, "imsg")
    a._journal_mark_delivered(bid)
    a._load_unified_threads()
    texts = [e.get("text") for e in a._unified_threads["team"]["_adaptive"]["buffer"]]
    assert "HANDED_OFF" not in texts
    assert not _jpath(tmp_path).exists()


def test_replay_preserves_dispatched_ledger_copy(tmp_path):
    """A journalled ledger copy re-lands as a ledger copy: it keeps the
    ``dispatched`` flag, never renders as fresh material, and is pruned with
    the rest of the buffer at render."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[])
    a._journal_flush("team", [
        _entry("already delivered", ts=1.0, dispatched=True),
        _entry("pending", ts=2.0),
    ], 25.0, "imsg")
    a._load_unified_threads()
    st = a._unified_threads["team"]["_adaptive"]
    by_text = {e["text"]: e for e in st["buffer"]}
    assert by_text["already delivered"]["dispatched"] is True
    assert "dispatched" not in by_text["pending"]
    text, entries = a._buffer_render(st, a._buffer_profile_always("imsg"))
    assert [e["text"] for e in entries] == ["pending"]   # ledger copy skipped
    assert "already delivered" not in text
    assert st["buffer"] == []                            # pruned at render


def test_replay_keeps_two_occurrences_with_distinct_euids(tmp_path):
    """Identity is the durable ``euid``, never the content: two occurrences
    with identical sender/text/timestamp stay two messages."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("same", ts=1.0, euid="EU-A")])
    a._journal_flush("team", [_entry("same", ts=1.0, euid="EU-B")], 25.0, "imsg")
    a._load_unified_threads()
    euids = [e.get("euid") for e in
             a._unified_threads["team"]["_adaptive"]["buffer"]]
    assert sorted(euids) == ["EU-A", "EU-B"]
    assert not _jpath(tmp_path).exists()


def test_replay_quarantines_the_pure_legacy_overlap(tmp_path):
    """An id-less batch entry that shares its exact legacy identity with the
    buffer is NOT resolvable from disk: the whole batch goes to the
    quarantine sidecar (both copies kept, state untouched) instead of
    collapsing one of them."""
    a = _make_adapter(tmp_path)
    legacy = _entry("same", ts=1.0)
    _seed_thread(a, buffer=[dict(legacy)])
    a._journal_flush("team", [dict(legacy)], 25.0, "imsg")
    a._load_unified_threads()

    state = a._unified_threads["team"]["_adaptive"]["buffer"]
    assert [(e["text"], e["ts"]) for e in state] == [("same", 1.0)]
    assert not _jpath(tmp_path).exists()          # popped after the JQ write
    records = _qdoc(tmp_path)["quarantined"]
    assert len(records) == 1
    record = records[0]
    assert record["name"] == "team" and record["decision"] is None
    assert len(record["entries"]) == 1
    assert record["entries"][0]["euid"]           # stamped AT quarantine time
    assert record["entries"][0]["text"] == "same"
    assert record["overlap"] == [[json.dumps(["text", "u1", "same", "1.0"]),
                                 1, 1]]


def test_replay_quarantines_at_every_multiplicity(tmp_path):
    """ANY multiplicity qualifies, not only 1:1 (two batch copies of one
    state-side occurrence are two genuine occurrences or two copies — the
    disk cannot tell)."""
    a = _make_adapter(tmp_path)
    legacy = _entry("same", ts=1.0)
    _seed_thread(a, buffer=[dict(legacy)])
    a._journal_flush("team", [dict(legacy), dict(legacy)], 25.0, "imsg")
    a._load_unified_threads()
    assert len(a._unified_threads["team"]["_adaptive"]["buffer"]) == 1
    record = _qdoc(tmp_path)["quarantined"][0]
    assert len(record["entries"]) == 2
    assert len({e["euid"] for e in record["entries"]}) == 2
    assert record["overlap"] == [[json.dumps(["text", "u1", "same", "1.0"]),
                                 2, 1]]


def test_two_identical_batches_quarantine_as_two_records(tmp_path):
    """The qid embeds the batch id: two DIFFERENT batches with identical
    content quarantine as two records (no cross-batch collapse)."""
    a = _make_adapter(tmp_path)
    legacy = _entry("same", ts=1.0)
    _seed_thread(a, buffer=[dict(legacy)])
    a._journal_flush("team", [dict(legacy)], 25.0, "imsg")
    a._journal_flush("team", [dict(legacy)], 25.0, "imsg")
    a._load_unified_threads()
    records = _qdoc(tmp_path)["quarantined"]
    assert len(records) == 2
    assert len({r["qid"] for r in records}) == 2
    assert len({r["bid"] for r in records}) == 2
    assert not _jpath(tmp_path).exists()
    assert len(a._unified_threads["team"]["_adaptive"]["buffer"]) == 1


def test_quarantine_write_failure_keeps_the_batch_and_the_state(tmp_path):
    """A failed JQ write leaves the batch in the journal and does not touch
    the thread state: the bytes of both stay as they were."""
    a = _make_adapter(tmp_path)
    legacy = _entry("same", ts=1.0)
    _seed_thread(a, buffer=[dict(legacy)])
    bid = a._journal_flush("team", [dict(legacy)], 25.0, "imsg")
    before = _jpath(tmp_path).read_bytes()
    a._atomic_write_json = _WriteGate(["unified_flush_journal_quarantine"])
    assert a._journal().replay() is False
    assert _jpath(tmp_path).read_bytes() == before        # batch retained
    assert [b["bid"] for b in _journal_doc(tmp_path)["batches"]] == [bid]
    assert not _qpath(tmp_path).exists()
    assert len(a._unified_threads["team"]["_adaptive"]["buffer"]) == 1


def test_quarantine_record_kept_when_the_batch_pop_never_landed(tmp_path):
    """Crash between the JQ persist and the batch pop: the re-run derives the
    SAME qid, finds its record (no second record) and retires the batch —
    one record, ever."""
    a = _make_adapter(tmp_path)
    legacy = _entry("same", ts=1.0)
    _seed_thread(a, buffer=[dict(legacy)])
    bid = a._journal_flush("team", [dict(legacy)], 25.0, "imsg")
    overlap = [["key", 1, 1]]
    qid = a._journal_quarantine().add(bid, "team", [dict(legacy)], overlap)
    assert qid and _jpath(tmp_path).exists()      # the pop did not happen
    a._journal().replay()
    records = _qdoc(tmp_path)["quarantined"]
    assert [r["qid"] for r in records] == [qid]   # no duplicate record
    assert not _jpath(tmp_path).exists()          # batch retired
    assert len(a._unified_threads["team"]["_adaptive"]["buffer"]) == 1
    a._journal().replay()                         # nothing left to do
    assert [r["qid"] for r in _qdoc(tmp_path)["quarantined"]] == [qid]


def test_quarantine_deliver_decision_applies_both_occurrences(tmp_path):
    """``deliver`` merges the record's entries as distinct occurrences with
    the euids stamped at quarantine time, then retires the record."""
    a = _make_adapter(tmp_path)
    legacy = _entry("same", ts=1.0)
    _seed_thread(a, buffer=[dict(legacy)])
    a._journal_flush("team", [dict(legacy)], 25.0, "imsg")
    a._load_unified_threads()
    record = _qdoc(tmp_path)["quarantined"][0]
    euid = record["entries"][0]["euid"]
    assert a._journal_quarantine_decide(record["qid"], "deliver",
                                        "operator: keep both") is True
    # a recorded decision changes nothing by itself
    assert len(a._unified_threads["team"]["_adaptive"]["buffer"]) == 1
    a._load_unified_threads()
    state = a._unified_threads["team"]["_adaptive"]["buffer"]
    assert [e.get("text") for e in state].count("same") == 2
    assert euid in [e.get("euid") for e in state]
    assert len({e.get("euid") for e in state}) == 2
    assert not _qpath(tmp_path).exists()               # retired
    on_disk = json.loads((tmp_path / "bridge" / "unified_threads.json")
                         .read_text("utf-8"))
    assert len(on_disk["team"]["_adaptive"]["buffer"]) == 2


def test_quarantine_deliver_is_restart_idempotent(tmp_path):
    """Crash between the apply persist and the retire: the next replay
    re-applies (every euid already present → no-op) and then retires — no
    new euid, no re-added content."""
    a = _make_adapter(tmp_path)
    legacy = _entry("same", ts=1.0)
    _seed_thread(a, buffer=[dict(legacy)])
    a._journal_flush("team", [dict(legacy)], 25.0, "imsg")
    a._load_unified_threads()
    record = _qdoc(tmp_path)["quarantined"][0]
    euid = record["entries"][0]["euid"]
    a._journal_quarantine_decide(record["qid"], "deliver", "keep")
    real = a._atomic_write_json
    a._atomic_write_json = _WriteGate(["unified_flush_journal_quarantine"])
    assert a._journal().replay() is False              # apply ok, retire not
    assert len(a._journal_quarantine_records()) == 1
    a._atomic_write_json = real
    a._load_unified_threads()
    state = a._unified_threads["team"]["_adaptive"]["buffer"]
    assert [e.get("text") for e in state].count("same") == 2
    assert [e.get("euid") for e in state].count(euid) == 1
    assert not _qpath(tmp_path).exists()


def test_quarantine_adopt_as_duplicate_retires_without_state_change(tmp_path):
    """``adopt_as_duplicate`` is the explicit loss decision: the recorded
    operator act is the whole content decision, nothing is merged."""
    a = _make_adapter(tmp_path)
    legacy = _entry("same", ts=1.0)
    _seed_thread(a, buffer=[dict(legacy)])
    a._journal_flush("team", [dict(legacy)], 25.0, "imsg")
    a._load_unified_threads()
    record = _qdoc(tmp_path)["quarantined"][0]
    a._journal_quarantine_decide(record["qid"], "adopt_as_duplicate", "copy")
    a._load_unified_threads()
    assert [e.get("text") for e in
            a._unified_threads["team"]["_adaptive"]["buffer"]] == ["same"]
    assert not _qpath(tmp_path).exists()


def test_undecided_quarantine_is_never_delivered_or_dropped(tmp_path):
    """An undecided record survives every replay: no merge, no loss, and it
    keeps the file present (operator-visible)."""
    a = _make_adapter(tmp_path)
    legacy = _entry("same", ts=1.0)
    _seed_thread(a, buffer=[dict(legacy)])
    a._journal_flush("team", [dict(legacy)], 25.0, "imsg")
    for _ in range(2):
        a._load_unified_threads()
    assert [e.get("text") for e in
            a._unified_threads["team"]["_adaptive"]["buffer"]] == ["same"]
    assert len(_qdoc(tmp_path)["quarantined"]) == 1
    assert _qdoc(tmp_path)["quarantined"][0]["decision"] is None


def test_replay_stamps_the_euid_of_a_legacy_batch_entry(tmp_path):
    """A pre-revision batch entry has no id: the replay merges it as a new
    occurrence and the persist writes its ``euid`` into the state (I4), so a
    second replay of the same bytes is a proven-coverage no-op."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[])
    a._journal_flush("team", [_entry("OLD", ts=5.0)], 25.0, "imsg")
    a._load_unified_threads()
    state = a._unified_threads["team"]["_adaptive"]["buffer"]
    assert [e.get("text") for e in state] == ["OLD"]
    euid = state[0]["euid"]
    assert euid
    on_disk = json.loads((tmp_path / "bridge" / "unified_threads.json")
                         .read_text("utf-8"))
    assert on_disk["team"]["_adaptive"]["buffer"][0]["euid"] == euid


def test_state_copy_adopts_the_batch_euid_instead_of_duplicating(tmp_path):
    """Replay crashed after stamping J but before persisting S: the one
    ``(mid, sender, ts)`` candidate is the same occurrence, so the state copy
    adopts the batch's ``euid`` and nothing is duplicated."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("held", ts=2.0, mid="imsg~m9")])
    a._journal_flush("team", [_entry("held", ts=2.0, mid="imsg~m9",
                                     euid="EU-9")], 25.0, "imsg")
    a._load_unified_threads()
    state = a._unified_threads["team"]["_adaptive"]["buffer"]
    assert len(state) == 1
    assert state[0]["euid"] == "EU-9"
    on_disk = json.loads((tmp_path / "bridge" / "unified_threads.json")
                         .read_text("utf-8"))
    assert on_disk["team"]["_adaptive"]["buffer"][0]["euid"] == "EU-9"
    assert not _jpath(tmp_path).exists()


def test_ambiguous_mid_candidates_are_not_adopted(tmp_path):
    """Two state copies with the same legacy mid identity make the adoption
    ambiguous: no id is transferred (a wrong adoption would merge two genuine
    occurrences)."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("held", ts=2.0, mid="imsg~m9"),
                            _entry("held", ts=2.0, mid="imsg~m9")])
    a._journal_flush("team", [_entry("held", ts=2.0, mid="imsg~m9",
                                     euid="EU-9")], 25.0, "imsg")
    a._load_unified_threads()
    state = a._unified_threads["team"]["_adaptive"]["buffer"]
    assert len(state) == 3
    assert "EU-9" in [e.get("euid") for e in state]


def test_replay_prepends_batches_in_journal_order(tmp_path):
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("EXISTING", ts=3.0)])
    a._journal_flush("team", [_entry("FIRST", ts=1.0)], 25.0, "imsg")
    a._journal_flush("team", [_entry("SECOND", ts=2.0)], 25.0, "imsg")
    a._load_unified_threads()
    texts = [e["text"] for e in a._unified_threads["team"]["_adaptive"]["buffer"]]
    assert texts == ["FIRST", "SECOND", "EXISTING"]


def test_replay_runs_without_a_state_file(tmp_path):
    """The journal is the sole durable copy when the state file was never
    written: the restart must still restore it into a name-keyed blob."""
    a = _make_adapter(tmp_path)
    a._journal_flush("team", [_entry("SOLE")], 25.0, "imsg")
    assert not (tmp_path / "bridge" / "unified_threads.json").exists()
    b = _restart_adapter(tmp_path)
    b._load_unified_threads()
    assert "team" in b._unified_threads
    texts = [e.get("text") for e in b._unified_threads["team"]["_adaptive"]["buffer"]]
    assert "SOLE" in texts
    assert not _jpath(tmp_path).exists()


def test_replay_noop_when_state_already_covers_every_entry(tmp_path):
    """Proven coverage is a no-op: a batch whose every euid already sits in
    the state needs neither a merge nor a re-armed window, and the file is
    redundant disk hygiene."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("OLD", ts=1.0, euid="EU-OLD")])
    a._unified_threads["team"]["_adaptive"]["state"] = "active"
    a._save_unified_threads()
    a._journal_flush("team", [_entry("OLD", ts=1.0, euid="EU-OLD")], 25.0, "imsg")
    a._load_unified_threads()
    st = a._unified_threads["team"]["_adaptive"]
    assert [e["text"] for e in st["buffer"]] == ["OLD"]
    assert st["state"] == "active"      # not re-armed by a covered batch
    assert not _jpath(tmp_path).exists()
    assert not _qpath(tmp_path).exists()   # covered ≠ ambiguous: no quarantine


# ── timer path: state-save failure and no-recipient ───────────────────


def _seed_silent_due(a, name="team", members=None):
    st = a._adaptive_state(name)
    thread = a._unified_threads[name]
    thread["mode"] = "silent"
    thread["members"] = (
        {"imsg:u1": {"bridge": "imsg", "user_id": "u1", "user_name": "u1"}}
        if members is None else members
    )
    st["state"] = "digesting"
    st["buffer"] = [_entry("restart me 1", ts=time.time() - 120.0),
                    _entry("restart me 2", ts=time.time() - 60.0)]
    st["digest_until"] = time.time() - 30.0   # due
    st["cooldown_until"] = 0.0
    a._save_unified_threads()
    return st


def test_timer_state_save_failure_keeps_entries_and_drops_batch(tmp_path):
    """The emptying persist failed: the disk state was never modified and
    stays authoritative. RAM is restored, the redundant batch is dropped,
    and nothing is dispatched."""
    a = _make_adapter(tmp_path)
    _seed_silent_due(a)
    a.handle_message = AsyncMock()
    a._atomic_write_json = _WriteGate(["unified_threads"])
    asyncio.run(a._flush_due_silent_digests())
    a.handle_message.assert_not_awaited()
    on_disk = json.loads((tmp_path / "bridge" / "unified_threads.json").read_text("utf-8"))
    texts = [e.get("text") for e in on_disk["team"]["_adaptive"]["buffer"]]
    assert "restart me 1" in texts and "restart me 2" in texts
    assert not _jpath(tmp_path).exists()      # redundant batch, not stranded


def test_timer_no_recipient_re_arms_instead_of_consuming(tmp_path):
    """No member/handler is NOT a positive handoff: the batch re-arms (and
    the record clears only after that persist), the content survives."""
    a = _make_adapter(tmp_path)
    _seed_silent_due(a, members={})
    a.handle_message = AsyncMock()
    asyncio.run(a._flush_due_silent_digests())
    a.handle_message.assert_not_awaited()
    st = a._unified_threads["team"]["_adaptive"]
    texts = [e.get("text") for e in st["buffer"]]
    assert "restart me 1" in texts and "restart me 2" in texts
    assert st["state"] == "digesting"
    on_disk = json.loads((tmp_path / "bridge" / "unified_threads.json").read_text("utf-8"))
    assert "restart me 1" in [e.get("text") for e in on_disk["team"]["_adaptive"]["buffer"]]
    assert not _jpath(tmp_path).exists()      # re-arm persist succeeded


def test_timer_success_marks_then_removes_the_batch(tmp_path):
    a = _make_adapter(tmp_path)
    _seed_silent_due(a)
    a.handle_message = AsyncMock()
    asyncio.run(a._flush_due_silent_digests())
    a.handle_message.assert_awaited_once()
    assert not _jpath(tmp_path).exists()


# ── participant path: failed persist drops the redundant batch ────────


def test_participant_persist_failure_rolls_back_and_keeps_the_row(tmp_path):
    """A failed emptying persist takes the UNIFIED abort (both buffering
    modes): RAM rolls back to the disk truth, the journaled batch is
    redundant evidence and is dropped, and the row stays for the retry — a
    buffering mode never falls through to a raw dispatch."""
    a = _make_adapter(tmp_path)
    reg = a._bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()
    a._is_user_allowed = lambda bridge, uid: True
    _seed_thread(a, buffer=[_entry("OLD")])
    a.handle_message = AsyncMock()
    data, row = _row(a, "m200")
    a._atomic_write_json = _WriteGate(["unified_threads"])
    raised = False
    try:
        asyncio.run(a._process_incoming("imsg", data, row))
    except RuntimeError:
        raised = True
    finally:
        a.__dict__.pop("_atomic_write_json", None)
    assert raised
    assert row.exists()                        # retry owner: the next re-poll
    a.handle_message.assert_not_awaited()      # never a raw-text dispatch
    assert not _jpath(tmp_path).exists()       # no stranded batch
    on_disk = json.loads((tmp_path / "bridge" / "unified_threads.json").read_text("utf-8"))
    assert "OLD" in [e.get("text") for e in on_disk["team"]["_adaptive"]["buffer"]]
    # RAM == disk again: the half-applied transition is rolled back
    ram = a._unified_threads["team"]["_adaptive"]
    assert [e.get("text") for e in ram["buffer"]] == ["OLD"]


def test_quarantine_decision_applies_on_a_fresh_adapter(tmp_path):
    """The operator act is a file edit on the quarantine record; a later
    process (fresh adapter) applies it — the restart variant of the
    decision lifecycle."""
    a = _make_adapter(tmp_path)
    legacy = _entry("same", ts=1.0)
    _seed_thread(a, buffer=[dict(legacy)])
    a._journal_flush("team", [dict(legacy)], 25.0, "imsg")
    a._load_unified_threads()
    record = _qdoc(tmp_path)["quarantined"][0]
    # the operator decides by editing the record on disk
    doc = _qdoc(tmp_path)
    doc["quarantined"][0]["decision"] = {
        "outcome": "deliver", "note": "keep both", "ts": 1.0}
    _qpath(tmp_path).write_text(json.dumps(doc), encoding="utf-8")

    b = _make_adapter(tmp_path)
    b._load_unified_threads()
    state = b._unified_threads["team"]["_adaptive"]["buffer"]
    assert [e.get("text") for e in state] == ["same", "same"]
    assert record["entries"][0]["euid"] in [e.get("euid") for e in state]
    assert not _qpath(tmp_path).exists()


def test_a_corrupt_quarantine_file_blocks_the_replay(tmp_path):
    """JQ is schema-strict on read (W3): corrupt bytes are kept, the replay
    aborts and the journal batches stay put."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[])
    a._journal_flush("team", [_entry("J", ts=5.0, euid="EU-J")], 25.0, "imsg")
    raw = b"{ not json"
    _qpath(tmp_path).write_bytes(raw)
    assert a._journal().replay() is False
    assert _qpath(tmp_path).read_bytes() == raw
    assert _jpath(tmp_path).exists()
    assert a._unified_threads["team"]["_adaptive"]["buffer"] == []


def test_the_journal_keeps_the_entry_euid(tmp_path):
    """The identity rides the journal unchanged, so a replay after a crash
    re-merges the SAME occurrence instead of minting a second one."""
    a = _make_adapter(tmp_path)
    st = _seed_thread(a, buffer=[], mode="silent")
    st["digest_until"] = 0.0
    a._buffer_note(st, "u1", "bundled", a._buffer_profile_always("imsg"))
    euid = st["buffer"][0]["euid"]
    bid = a._journal_flush("team", [dict(st["buffer"][0])], 25.0, "imsg")
    assert bid
    stored = _journal_doc(tmp_path)["batches"][0]["entries"][0]
    assert stored["euid"] == euid


# ── N1: resolution failure aborts the poll cycle (no stale state) ─────


def _register_bridge(a, bridge="imsg"):
    """Register a bridge manifest so ``_poll_all`` sees its inbox."""
    reg = a._bridge_dir / "registry"
    reg.mkdir(exist_ok=True)
    (reg / f"{bridge}.yaml").write_text(
        f"name: {bridge}\ntarget_format: [chat_id]\n", encoding="utf-8")
    a._reconcile_registry_sync()
    a._allow_all = True
    a._is_user_allowed = lambda b, uid: True


def _disk_state_buffer(tmp_path, name="team"):
    doc = json.loads((tmp_path / "bridge" / "unified_threads.json")
                     .read_text("utf-8"))
    return doc[name]["_adaptive"]["buffer"]


def test_resolution_persist_failure_aborts_the_poll_cycle(tmp_path):
    """N1 (real ``_poll_all`` pipeline): a failed resolution persist aborts
    the buffering gate. Regression for the stale-state data loss: holding
    the pre-resolution ``st`` across the rollback buffered the new message
    into a detached dict; the next (successful) save then persisted the
    rolled-back state, so the row was unlinked while the new message was
    neither persisted nor dispatched."""
    a = _make_adapter(tmp_path)
    _register_bridge(a)
    st = _seed_thread(a, mode="silent", buffer=[])
    st["state"] = "digesting"
    st["digest_until"] = time.time() + 3600.0
    st["cooldown_until"] = time.time() + 3600.0
    assert a._save_unified_threads()
    profile = a._buffer_profile_always("imsg")
    a._buffer_profile_always = lambda bridge: dict(profile, burst_cap=0)
    bid = a._journal_flush(
        "team", [_entry("ORPHAN", ts=time.time() - 1.0, euid="O1")],
        25.0, "imsg")
    a._journal_transfer(bid)                 # crash leaves an UNOWNED batch
    data, row = _row(a, "m1", text="NEW")
    a.handle_message = AsyncMock()
    real = a._atomic_write_json
    attempts = {"n": 0}

    def _fail_first_state_write(path, payload):
        if path.name == "unified_threads.json":
            attempts["n"] += 1
            if attempts["n"] == 1:
                return False
        return real(path, payload)

    a._atomic_write_json = _fail_first_state_write
    asyncio.run(a._poll_all())

    assert row.exists()                     # row kept for the retry
    a.handle_message.assert_not_awaited()
    assert _disk_state_buffer(tmp_path) == []
    assert [e["text"] for b in _journal_doc(tmp_path)["batches"]
            for e in b["entries"]] == ["ORPHAN"]

    # The fault heals: the retry resolves ORPHAN and buffers NEW durably.
    a._atomic_write_json = real
    asyncio.run(a._poll_all())
    texts = [e["text"] for e in _disk_state_buffer(tmp_path)]
    assert "ORPHAN" in texts and "NEW" in texts
    assert not row.exists()
    assert not _jpath(tmp_path).exists()
    a.handle_message.assert_not_awaited()

    b = _restart_adapter(tmp_path)
    b._load_unified_threads()
    texts = [e["text"] for e in
             b._unified_threads["team"]["_adaptive"]["buffer"]]
    assert "ORPHAN" in texts and "NEW" in texts


def test_resolution_rollback_preserves_nested_state_references(tmp_path):
    """N1: a rollback must restore the state IN PLACE. Replacing the nested
    adaptive dict detaches every caller that acquired its reference before
    the resolution, so a later mutation lands in a dead dict."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, mode="silent", buffer=[])
    bid = a._journal_flush("team", [_entry("ORPHAN", ts=1.0, euid="O1")],
                           25.0, "imsg")
    a._journal_transfer(bid)
    st_ref = a._adaptive_state("team")
    thread_ref = a._unified_threads["team"]
    a._atomic_write_json = _WriteGate(["unified_threads"])
    assert a._resolve_unowned_batches("team") is False
    assert a._unified_threads["team"] is thread_ref
    assert a._adaptive_state("team") is st_ref
    assert st_ref is thread_ref["_adaptive"]
    assert st_ref["buffer"] == []


# ── N6: schema-strict (W3) journal and quarantine ────────────────────


@pytest.mark.parametrize("bad_field", ["window", "bridge", "ts", "dispatched"])
def test_journal_schema_rejects_invalid_batch_fields_before_any_mutation(
        tmp_path, bad_field):
    """N6: every consumed journal field is validated before any replay
    mutation. A malformed batch (non-numeric window/ts, non-string bridge,
    ``dispatched: false``) keeps the journal bytes and the state bytes
    byte-identical instead of being replayed, written into S and deleted."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[])
    a._journal_flush("team", [_entry("J", ts=5.0, euid="EU-J")], 25.0, "imsg")
    doc = _journal_doc(tmp_path)
    batch = doc["batches"][0]
    if bad_field == "window":
        batch["window"] = "wrong"
    elif bad_field == "bridge":
        batch["bridge"] = 7
    elif bad_field == "ts":
        batch["ts"] = False
    else:
        batch["entries"][0]["dispatched"] = False
    _jpath(tmp_path).write_text(json.dumps(doc), encoding="utf-8")
    raw_j = _jpath(tmp_path).read_bytes()
    raw_s = (tmp_path / "bridge" / "unified_threads.json").read_bytes()

    b = _restart_adapter(tmp_path)
    b._load_unified_threads()

    assert _jpath(tmp_path).read_bytes() == raw_j
    assert (tmp_path / "bridge" / "unified_threads.json").read_bytes() == raw_s
    with pytest.raises(JournalCorrupt):
        b._journal().load()


@pytest.mark.parametrize("mutation", ["dispatched_false", "mid_bool"])
def test_quarantine_schema_rejects_invalid_entry_fields_and_keeps_bytes(
        tmp_path, mutation):
    """N6: the quarantine sidecar validates its journal_entry fields fully
    (``dispatched`` is only ever ``true``, ``mid`` is a string). A record
    whose decision would otherwise be applied is refused BEFORE the apply
    persist: both files stay byte-identical and the record survives."""
    a = _make_adapter(tmp_path)
    legacy = _entry("same", ts=1.0)
    _seed_thread(a, buffer=[dict(legacy)])
    a._journal_flush("team", [dict(legacy)], 25.0, "imsg")
    a._load_unified_threads()                   # real path: JQ record written
    doc = _qdoc(tmp_path)
    record = doc["quarantined"][0]
    record["decision"] = {"outcome": "deliver", "note": "keep both", "ts": 1.0}
    if mutation == "dispatched_false":
        record["entries"][0]["dispatched"] = False
    else:
        record["entries"][0]["mid"] = True
    _qpath(tmp_path).write_text(json.dumps(doc), encoding="utf-8")
    raw_q = _qpath(tmp_path).read_bytes()
    raw_s = (tmp_path / "bridge" / "unified_threads.json").read_bytes()

    b = _restart_adapter(tmp_path)
    b._load_unified_threads()

    assert _qpath(tmp_path).read_bytes() == raw_q
    assert (tmp_path / "bridge" / "unified_threads.json").read_bytes() == raw_s


# ── N8: duplicate euid across two journal batches ────────────────────


def test_replay_dedupes_a_duplicate_euid_across_two_batches(tmp_path):
    """N8: the replay classified every pending batch against the same
    starting buffer and appended BOTH hits of one euid. One occurrence is
    one entry across the whole pass: the duplicate is dropped, the journal
    clears after the persist, and a second restart stays stable.

    Evidence boundary: the durable precondition is constructed directly via
    the journal API (two pending batches carrying the same euid) because no
    production interleaving producing it was separately proven; the real
    restart replay is exercised on it.
    """
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[])
    a._journal_flush("team", [_entry("same", ts=1.0, euid="same")],
                     25.0, "imsg")
    a._journal_flush("team", [_entry("same", ts=1.0, euid="same")],
                     25.0, "imsg")
    a._load_unified_threads()
    buf = a._unified_threads["team"]["_adaptive"]["buffer"]
    assert [e.get("euid") for e in buf] == ["same"]
    assert not _jpath(tmp_path).exists()

    b = _restart_adapter(tmp_path)
    b._load_unified_threads()
    buf = b._unified_threads["team"]["_adaptive"]["buffer"]
    assert [e.get("euid") for e in buf] == ["same"]


def test_replay_keeps_twins_with_distinct_euids_across_batches(tmp_path):
    """N8: content twins with DIFFERENT durable euids stay two messages —
    dedupe is by euid only, never by content."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[])
    a._journal_flush("team", [_entry("same", ts=1.0, euid="EU-1")],
                     25.0, "imsg")
    a._journal_flush("team", [_entry("same", ts=1.0, euid="EU-2")],
                     25.0, "imsg")
    a._load_unified_threads()
    buf = a._unified_threads["team"]["_adaptive"]["buffer"]
    assert sorted(e.get("euid") for e in buf) == ["EU-1", "EU-2"]
