"""Resolution ownership: per-bid claims, the resolution step and the sweep.

§9.1 gives every journalled bid a deterministic owner chain (creating task
→ the thread's next flush attempt or the periodic resolution sweep → the
restart replay) and §11 makes a LIVE owned bid untouchable. These tests
inject the failures that strand a bid and prove the chain converges
in-process — no new inbound, no restart:

* a re-arm whose checked persist failed leaves the batch as the SOLE
  durable copy; the next tick re-merges it into the state (real merge, not
  a no-op — the disk buffer is empty);
* a batch whose euids are already durable state is a proven-coverage
  no-op (no duplicate entries);
* the claim registry keeps a live bid out of every foreign pass until its
  owner transfers it;
* a corrupt state file refuses the resolution (W3, bytes preserved);
* J8 retires only unowned batches whose euids the delivered batch covers.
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

from adapter import BridgeAdapter  # noqa: E402


@pytest.fixture(autouse=True)
def _register_platform():
    """Register ``bridge-adapter`` so ``Platform("bridge-adapter")`` resolves."""
    from gateway.platform_registry import platform_registry
    from adapter import register

    class _Ctx:
        def register_platform(self, *, name, **kwargs):
            from gateway.platform_registry import PlatformEntry

            entry = PlatformEntry(
                name=name, adapter_factory=kwargs.get("adapter_factory"),
                check_fn=kwargs.get("check_fn"),
                **{k: v for k, v in kwargs.items()
                   if k not in ("adapter_factory", "check_fn")},
            )
            platform_registry.register(entry)

    if not platform_registry.is_registered("bridge-adapter"):
        register(_Ctx())
    yield


def _make_adapter(tmp_path: Path) -> BridgeAdapter:
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir(exist_ok=True)
    cfg = PlatformConfig(enabled=True, extra={"bridge_dir": str(bridge_dir)})
    return BridgeAdapter(cfg)


def _restart(a) -> BridgeAdapter:
    from gateway.config import PlatformConfig

    return BridgeAdapter(PlatformConfig(
        enabled=True, extra={"bridge_dir": str(a._bridge_dir)}))


def _entry(text, euid=None, ts=None):
    entry = {"ts": time.time() if ts is None else ts, "sender": "u1",
             "text": text}
    if euid:
        entry["euid"] = euid
    return entry


def _seed_thread(a, mode="silent", buffer=None, state="digesting"):
    """A unified thread with a registry-backed bridge (the gate needs it)."""
    reg = a._bridge_dir / "registry"
    reg.mkdir(exist_ok=True)
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()
    a._is_user_allowed = lambda bridge, user_id: True
    st = a._adaptive_state("team")
    thread = a._unified_threads["team"]
    thread["mode"] = mode
    thread["members"] = {"imsg:tc": {"bridge": "imsg", "user_id": "u1"}}
    st["buffer"] = list(buffer or [])
    st["state"] = state
    st["digest_until"] = 0.0
    st["cooldown_until"] = 0.0
    a._save_unified_threads()
    return st


def _force_flush_on_entry(a):
    profile = a._buffer_profile_always("imsg")
    a._buffer_profile_always = lambda bridge: dict(profile, burst_cap=1)


def _row(a, mid):
    inbox = a._bridge_dir / "inbox" / "imsg"
    inbox.mkdir(parents=True, exist_ok=True)
    data = {"id": mid, "sender": "u1", "text": "new",
            "chat": {"id": "tc", "type": "direct", "name": "team"}}
    row = inbox / f"{mid}.json"
    row.write_text(json.dumps(data), encoding="utf-8")
    return data, row


def _jpath(a) -> Path:
    return a._bridge_dir / "unified_flush_journal.json"


def _batches(a) -> list:
    path = _jpath(a)
    if not path.exists():
        return []
    return json.loads(path.read_text("utf-8"))["batches"]


def _disk(a) -> dict:
    return json.loads(
        (a._bridge_dir / "unified_threads.json").read_text("utf-8"))


def _disk_buffer(a, name="team") -> list:
    return _disk(a)[name]["_adaptive"]["buffer"]


# ── the sweep: liveness without new input and without a restart ──────


def test_the_sweep_converges_an_orphaned_rearm_batch(tmp_path):
    """§9.1/§9.4 row 24: after a failed re-arm persist the batch is the sole
    durable copy — one tick re-merges it into the state, no new inbound."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("OLD", ts=time.time() - 5.0)])
    _force_flush_on_entry(a)
    real = a._atomic_write_json
    writes = {"n": 0}

    def _gate(path, data):
        if path.name == "unified_threads.json":
            writes["n"] += 1
            if writes["n"] >= 2:               # P2 ok, the re-arm fails
                return False
        return real(path, data)

    async def _boom(event):
        raise RuntimeError("handoff failed")

    a.handle_message = _boom
    a._atomic_write_json = _gate
    data, row = _row(a, "m1")
    with pytest.raises(RuntimeError, match="handoff failed"):
        asyncio.run(a._process_incoming("imsg", data, row))
    a._atomic_write_json = real

    assert row.exists()                        # the re-poll owns the row
    assert _disk_buffer(a) == []               # post-flush, empty on disk
    assert len(_batches(a)) == 1               # J is the sole durable copy
    mark = a._journal_mark_delivered
    a._journal_mark_delivered = lambda bid: pytest.fail(
        "the resolution must never repeat a mark for an orphan")
    asyncio.run(a._flush_due_silent_digests())  # ONE tick, no new input
    a._journal_mark_delivered = mark

    assert _jpath(a).exists() is False         # retired after the persist
    assert [e["text"] for e in _disk_buffer(a)] == ["OLD"]
    assert a._journal_claims_snapshot() == set()


def test_the_sweep_is_a_proven_coverage_noop_for_a_durable_batch(tmp_path):
    """§9.1 J7 classic case: every batch euid already sits in the PERSISTED
    buffer — the batch is retired without duplicating the entries."""
    a = _make_adapter(tmp_path)
    entry = _entry("OLD", euid="EU-1")
    _seed_thread(a, buffer=[dict(entry)], state="active")
    bid = a._journal_flush("team", [dict(entry)], 25.0, "imsg")
    assert bid
    a._journal_transfer(bid)           # a dead owner: resolvable by the sweep

    asyncio.run(a._flush_due_silent_digests())

    assert not _jpath(a).exists()
    assert [e["euid"] for e in _disk_buffer(a)] == ["EU-1"]      # no duplicate


def test_the_sweep_never_trusts_ram_for_coverage(tmp_path):
    """§9.1 J7: RAM may run ahead of the disk. A batch whose entries exist
    only in RAM is NOT "covered" — the sweep persists them."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[], state="active")
    bid = a._journal_flush("team", [_entry("ONLY-IN-J", euid="EU-J")],
                           25.0, "imsg")
    assert bid
    a._journal_transfer(bid)
    # RAM claims the entry, the disk does not hold it (failed persist)
    a._adaptive_state("team")["buffer"] = [_entry("ONLY-IN-J", euid="EU-J")]
    assert _disk_buffer(a) == []

    asyncio.run(a._flush_due_silent_digests())

    assert not _jpath(a).exists()
    assert [e["euid"] for e in _disk_buffer(a)] == ["EU-J"]


def test_a_live_owned_bid_is_untouchable_until_its_owner_transfers(tmp_path):
    """§11: a bid in its owner's dispatch await is never marked, merged,
    re-armed or popped by a foreign pass."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[])
    bid = a._journal_flush("team", [_entry("LIVE", euid="EU-LIVE")],
                           25.0, "imsg")
    assert a._journal_claims_snapshot() == {bid}

    asyncio.run(a._flush_due_silent_digests())   # sweep + timer resolution
    assert _jpath(a).exists()
    assert _disk_buffer(a) == []

    a._journal_transfer(bid)                     # the owner is done/failed
    asyncio.run(a._flush_due_silent_digests())

    assert not _jpath(a).exists()
    assert [e["text"] for e in _disk_buffer(a)] == ["LIVE"]


def test_the_resolution_step_runs_before_the_entry_flush_journals(tmp_path):
    """§9.1: a flush attempt resolves the thread's unowned batches FIRST and
    only then journals its own material — the resolved entries ride the new
    batch instead of being stranded behind it."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[], state="active")
    orphan = a._journal_flush("team", [_entry("ORPHAN", euid="EU-ORPHAN")],
                              25.0, "imsg")
    a._journal_transfer(orphan)                  # its owner is gone
    _force_flush_on_entry(a)
    a.handle_message = AsyncMock()
    order = []
    journalled = []
    real_flush = a._journal_flush
    real_save = a._save_unified_threads

    def _flush(name, entries, window, bridge):
        order.append("journal")
        journalled.extend(entries)
        return real_flush(name, entries, window, bridge)

    def _save():
        order.append("save")
        return real_save()

    a._journal_flush = _flush
    a._save_unified_threads = _save
    data, row = _row(a, "m2")

    asyncio.run(a._process_incoming("imsg", data, row))

    assert "save" in order and "journal" in order
    # the resolution's persist precedes the new journal write, and the
    # journal the attempt wrote carries the resolved entry
    first_save = order.index("save")
    first_journal = order.index("journal")
    assert first_save < first_journal, order
    assert [e["text"] for e in journalled] == ["ORPHAN"]
    assert not row.exists()                      # the row's own flush succeeded


def test_a_corrupt_state_refuses_the_resolution_and_keeps_the_batch(tmp_path):
    """W3: a corrupt state file blocks the resolution — bytes preserved,
    batch retained, nothing merged."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[], state="active")
    bid = a._journal_flush("team", [_entry("KEEP", euid="EU-KEEP")],
                           25.0, "imsg")
    a._journal_transfer(bid)
    state = a._bridge_dir / "unified_threads.json"
    state.write_text("{broken", encoding="utf-8")

    asyncio.run(a._flush_due_silent_digests())

    assert state.read_text(encoding="utf-8") == "{broken"
    assert _jpath(a).exists()                    # sole durable copy retained
    assert len(_batches(a)) == 1


def test_a_persist_failure_during_resolution_keeps_the_batch(tmp_path):
    """W2: the resolution persists checked and pops only after the persist —
    a failed persist leaves the batch in place for the next attempt."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[])
    bid = a._journal_flush("team", [_entry("KEEP", euid="EU-KEEP")],
                           25.0, "imsg")
    a._journal_transfer(bid)
    a._save_unified_threads = lambda: False

    asyncio.run(a._flush_due_silent_digests())

    assert _jpath(a).exists()
    assert _disk_buffer(a) == []

    a._save_unified_threads = lambda: True
    asyncio.run(a._flush_due_silent_digests())
    assert not _jpath(a).exists()


# ── the TF mark failure (§9.4 row 5) ─────────────────────────────────


def test_a_tf_mark_failure_keeps_the_batch_for_the_sweep(tmp_path):
    """§9.4 row 5: the timer never pops a batch whose mark did not land; the
    batch stays unmarked and the sweep re-merges it into the state."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("OLD", ts=time.time() - 5.0)])
    a.handle_message = AsyncMock()
    a._journal_mark_delivered = lambda bid: False

    asyncio.run(a._flush_due_silent_digests())

    assert _jpath(a).exists()
    assert [b.get("delivered") for b in _batches(a)] == [None]
    assert _disk_buffer(a) == []                 # post-flush
    assert a._journal_claims_snapshot() == set()  # ownership transferred

    a._journal_mark_delivered = lambda bid: pytest.fail(
        "an orphaned bid is never marked")
    asyncio.run(a._flush_due_silent_digests())

    assert not _jpath(a).exists()
    assert [e["text"] for e in _disk_buffer(a)] == ["OLD"]


# ── J8: supersession on a confirmed delivery ─────────────────────────


def _mark_and_supersede(a, bid):
    assert a._journal_mark_delivered(bid)
    a._journal_supersede(bid)


def test_j8_retires_only_the_batches_the_delivery_fully_covers(tmp_path):
    """J8: euid-set inclusion — a covered unowned batch goes, an uncovered
    one stays."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[])
    covered_entry = _entry("A", euid="EU-A")
    delivered = a._journal_flush("team", [covered_entry,
                                          _entry("B", euid="EU-B")],
                                 25.0, "imsg")
    copy = a._journal_flush("team", [dict(covered_entry)], 25.0, "imsg")
    extra = a._journal_flush("team", [_entry("C", euid="EU-C")], 25.0, "imsg")
    a._journal_transfer(copy)
    a._journal_transfer(extra)

    _mark_and_supersede(a, delivered)

    remaining = {b["bid"] for b in _batches(a)}
    assert copy not in remaining
    assert delivered in remaining                # the owner pops its own bid
    assert extra in remaining                    # uncovered entries stay


def test_j8_never_retires_a_live_owned_batch(tmp_path):
    """§11: supersession retires UNOWNED foreign batches only."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[])
    entry = _entry("A", euid="EU-A")
    delivered = a._journal_flush("team", [dict(entry)], 25.0, "imsg")
    foreign = a._journal_flush("team", [dict(entry)], 25.0, "imsg")

    _mark_and_supersede(a, delivered)

    assert {b["bid"] for b in _batches(a)} == {delivered, foreign}

    a._journal_transfer(foreign)
    a._journal_supersede(delivered)
    assert {b["bid"] for b in _batches(a)} == {delivered}


def test_j8_ignores_batches_without_entry_ids(tmp_path):
    """J8: a batch whose entries carry no ``euid`` has no provable coverage
    and is never retired."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[])
    delivered = a._journal_flush("team", [_entry("A", euid="EU-A")],
                                 25.0, "imsg")
    legacy = a._journal_flush("team", [_entry("A")], 25.0, "imsg")
    a._journal_transfer(legacy)

    _mark_and_supersede(a, delivered)

    assert {b["bid"] for b in _batches(a)} == {delivered, legacy}


def test_j8_never_retires_a_batch_with_an_uncovered_id_less_entry(tmp_path):
    """N2: only a FULLY proven euid cover retires a batch. Regression for J8
    filtering id-less entries out of the subset proof: a victim carrying a
    covered euid plus an uncovered id-less legacy entry counted as a subset
    and was deleted, so the UNCOVERED message was lost on restart.

    Evidence boundary: the mixed durable precondition is constructed
    directly through the journal API (one delivered batch with the covering
    euid, one victim mixing that euid with an id-less entry) because no live
    interleaving producing it was proven; the real J8 method and the real
    restart replay are exercised on that state.
    """
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[])
    covered = _entry("covered", euid="same")
    delivered = a._journal_flush("team", [dict(covered)], 25.0, "imsg")
    victim = a._journal_flush("team", [dict(covered), _entry("UNCOVERED")],
                              25.0, "imsg")
    a._journal_transfer(victim)              # unowned sibling batch
    assert a._journal_mark_delivered(delivered)
    assert a._journal_supersede(delivered) is True

    batches = _batches(a)
    assert {b["bid"] for b in batches} == {delivered, victim}
    kept = next(b for b in batches if b["bid"] == victim)
    assert [e["text"] for e in kept["entries"]] == ["covered", "UNCOVERED"]

    b = _restart(a)
    b._load_unified_threads()
    texts = [e.get("text") for e in _disk_buffer(b)]
    assert "UNCOVERED" in texts and "covered" in texts


# ── independent pop fault (§9.4 row 8) ───────────────────────────────


def test_a_failed_pop_leaves_a_delivered_batch_for_disk_hygiene(tmp_path):
    """§9.4 row 8: the mark landed (the content is safe, the row goes) and
    only the record removal failed — the batch is retired later as delivered
    hygiene, never re-dispatched."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("OLD", ts=time.time() - 5.0)])
    _force_flush_on_entry(a)
    a.handle_message = AsyncMock()
    journal = a._journal()
    real_pop = journal.pop

    def _dead_pop(bid):
        return False                             # the record write fails

    journal.pop = _dead_pop
    data, row = _row(a, "m3")

    rec = asyncio.run(a._process_incoming("imsg", data, row))

    journal.pop = real_pop
    assert rec["delivered_to_agent"] is True
    assert not row.exists()                      # unlink is safe: marked
    assert [b.get("delivered") for b in _batches(a)] == [True]
    assert a._journal_claims_snapshot() == set()

    asyncio.run(a._flush_due_silent_digests())   # the sweep retires the record
    assert not _jpath(a).exists()
    assert _disk_buffer(a) == []                 # NO re-delivery of OLD


# ── the same faults across a restart ─────────────────────────────────


def test_a_restart_replays_an_unmarked_batch_from_a_failed_mark(tmp_path):
    """§9.4 row 5 with restart: the unmarked batch is restored into the state
    by the replay — the mark is never invented, the content is not lost."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("OLD", ts=time.time() - 5.0)])
    a.handle_message = AsyncMock()
    a._journal_mark_delivered = lambda bid: False

    asyncio.run(a._flush_due_silent_digests())
    assert [b.get("delivered") for b in _batches(a)] == [None]
    assert _disk_buffer(a) == []

    b = _restart(a)
    b._load_unified_threads()                    # the replay owns it now

    assert not _jpath(a).exists()
    assert [e["text"] for e in _disk_buffer(a)] == ["OLD"]


def test_a_restart_replays_a_batch_whose_rearm_persist_failed(tmp_path):
    """§9.4 row 11 with restart: the retained batch is the sole durable copy
    and the replay merges it into the state."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("OLD", ts=time.time() - 5.0)])
    _force_flush_on_entry(a)
    real = a._atomic_write_json
    writes = {"n": 0}

    def _gate(path, data):
        if path.name == "unified_threads.json":
            writes["n"] += 1
            if writes["n"] >= 2:
                return False
        return real(path, data)

    async def _boom(event):
        raise RuntimeError("handoff failed")

    a.handle_message = _boom
    a._atomic_write_json = _gate
    data, row = _row(a, "m4")
    with pytest.raises(RuntimeError):
        asyncio.run(a._process_incoming("imsg", data, row))
    a._atomic_write_json = real
    assert len(_batches(a)) == 1

    b = _restart(a)
    b._load_unified_threads()

    assert not _jpath(a).exists()
    assert [e["text"] for e in _disk_buffer(a)] == ["OLD"]
