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
    bridge_dir.mkdir()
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


def test_replay_dedupes_full_identity_including_timestamp(tmp_path):
    """Same sender+text at a new timestamp is a distinct occurrence; the
    exact same identity is the already-held copy."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("same", ts=1.0)])
    a._journal_flush("team", [
        _entry("same", ts=1.0),   # already in the state → skip
        _entry("same", ts=2.0),   # new occurrence → keep
    ], 25.0, "imsg")
    a._load_unified_threads()
    pairs = [(e["text"], e["ts"]) for e in
             a._unified_threads["team"]["_adaptive"]["buffer"]]
    assert pairs.count(("same", 1.0)) == 1
    assert pairs.count(("same", 2.0)) == 1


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
    """Proven coverage is a no-op: the file is redundant and goes, without
    re-arming a window over content the state already holds."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("OLD", ts=1.0)])
    a._unified_threads["team"]["_adaptive"]["state"] = "active"
    a._save_unified_threads()
    a._journal_flush("team", [_entry("OLD", ts=1.0)], 25.0, "imsg")
    a._load_unified_threads()
    st = a._unified_threads["team"]["_adaptive"]
    assert [e["text"] for e in st["buffer"]] == ["OLD"]
    assert st["state"] == "active"      # not re-armed by a covered batch
    assert not _jpath(tmp_path).exists()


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
