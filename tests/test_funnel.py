"""The ONE funnel transaction: ordered promote/release/re-arm/pop.

``_process_incoming`` is one ordered transaction per inbox row
(BUFFER_LIFECYCLE_SPEC §6): the phases only report (pending ledger stamps,
the flush batch the row consumed) and ``adapter.funnel.InboxTransaction``
orders the durable writes.

* **F1 success** — mark the batch delivered → promote the pending dedupe
  key → promote the pending dispatched ids → unlink the row → drop the
  delivered batch (this exact order; the mark is the point of no return).
* **F2 exception / cancellation** — release every pending record, re-arm
  the batch (checked persist, pop only after it), then re-raise.
* **F3 terminal drop** — complete the row's bookkeeping (the drop is a
  durable outcome) and re-arm the batch instead of marking it delivered.

These tests pin that order and prove the adapter keeps no per-call
instance flags for it.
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
from adapter.funnel import InboxTransaction  # noqa: E402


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
    bridge_dir.mkdir()
    cfg = PlatformConfig(enabled=True, extra={"bridge_dir": str(bridge_dir)})
    return BridgeAdapter(cfg)


def _entry(text, ts=None, sender="u1", **extra):
    return {"ts": time.time() if ts is None else ts, "sender": sender,
            "text": text, **extra}


def _jpath(tmp_path: Path) -> Path:
    return tmp_path / "bridge" / "unified_flush_journal.json"


def _disk_state(tmp_path: Path) -> dict:
    return json.loads(
        (tmp_path / "bridge" / "unified_threads.json").read_text("utf-8"))


def _row(a, mid, text="new", chat_type="direct", dedupe_key=None, sender="u1"):
    inbox = a._bridge_dir / "inbox" / "imsg"
    inbox.mkdir(parents=True, exist_ok=True)
    data = {"id": mid, "sender": sender, "text": text,
            "chat": {"id": "tc", "type": chat_type, "name": "team"}}
    if dedupe_key:
        data["metadata"] = {"dedupe_key": dedupe_key}
    row = inbox / f"{mid}.json"
    row.write_text(json.dumps(data), encoding="utf-8")
    return data, row


def _seed_thread(a, mode="silent", buffer=None, state="active"):
    """A unified thread with a registry-backed bridge (the gate needs it)."""
    reg = a._bridge_dir / "registry"
    reg.mkdir(exist_ok=True)
    (reg / "imsg.yaml").write_text("name: imsg\n", encoding="utf-8")
    a._reconcile_registry_sync()
    a._is_user_allowed = lambda bridge, uid: True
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
    """burst_cap=1 → the next entry flushes the pre-note buffer."""
    p = a._buffer_profile_always("imsg")
    a._buffer_profile_always = lambda bridge: dict(p, burst_cap=1)


def _recorder(a, names):
    """Wrap owner methods to log the ORDER of the funnel's durable writes."""
    events = []

    def _make(name, real):
        def _wrapped(*args):
            events.append(name + (":" + str(args[0]) if args else ""))
            return real(*args)
        return _wrapped

    for name in names:
        setattr(a, name, _make(name, getattr(a, name)))
    return events


def _kinds(events):
    return [e.split(":")[0] for e in events]


# ── one transaction object, no per-call instance flags ───────────────


def test_the_funnel_keeps_one_transaction_and_no_instance_flags(tmp_path):
    """The row's pendings and the consumed batch live on ONE object, alive
    only for the duration of the call."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("OLD", ts=time.time() - 5.0)])
    _force_flush_on_entry(a)
    seen = {}

    async def _handoff(event):
        seen["txn"] = a._active_txn
        seen["key"] = a._active_txn.pending_key
        seen["ids"] = list(a._active_txn.pending_ids)
        seen["flush"] = a._active_txn.flush

    a.handle_message = _handoff
    data, row = _row(a, "m900", dedupe_key="dk-row")
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    assert rec["delivered_to_agent"] is True
    assert isinstance(seen["txn"], InboxTransaction)
    assert seen["key"] == "dk-row"
    assert seen["ids"] == ["imsg~m900"]
    assert seen["flush"]["name"] == "team" and seen["flush"]["bid"]
    assert a._active_txn is None            # cleared after the call
    for flag in ("_active_pending_key", "_active_pending_ids",
                 "_entry_flush_context"):
        assert not hasattr(a, flag), flag
        assert not hasattr(BridgeAdapter, flag), flag


# ── F1: success tail is one ordered sequence ─────────────────────────


def test_success_tail_is_mark_confirm_unlink_pop(tmp_path):
    """F1/§9.1 P4–P7: mark → key → ids → unlink → pop, in that order."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("OLD", ts=time.time() - 5.0)])
    _force_flush_on_entry(a)
    seen = {}

    async def _handoff(event):
        seen["bid"] = a._active_txn.flush["bid"]

    a.handle_message = _handoff
    events = _recorder(a, [
        "_journal_mark_delivered", "_promote_dedupe_key",
        "_promote_dispatched_id", "_unlink_inbox_file", "_journal_pop",
    ])
    data, row = _row(a, "m901", dedupe_key="dk-order")
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    assert rec["delivered_to_agent"] is True
    assert _kinds(events) == [
        "_journal_mark_delivered", "_promote_dedupe_key",
        "_promote_dispatched_id", "_unlink_inbox_file", "_journal_pop",
    ], events
    assert seen["bid"] and events[0] == f"_journal_mark_delivered:{seen['bid']}"
    assert events[1].endswith("dk-order")        # the row's mirror key
    assert events[2].endswith("imsg~m901")       # the row's id
    assert events[4] == f"_journal_pop:{seen['bid']}"
    assert not row.exists()                      # unlinked by the funnel
    assert not _jpath(tmp_path).exists()         # delivered record dropped
    assert "dk~dk-order" in a._dedup_map
    assert "pk~dk-order" not in a._dedup_map
    assert "pi~imsg~m901" not in a._dedup_map


# ── F1 on the plain dispatch path (no flush batch) ───────────────────


def test_direct_dispatch_confirms_the_row_before_the_unlink(tmp_path):
    """F5/L6: the row's ledger records are promoted BEFORE its unlink — a
    crash in between reads as a duplicate drop, never a second turn."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, mode="participant")
    a.handle_message = AsyncMock()
    events = _recorder(a, ["_promote_dedupe_key", "_promote_dispatched_id",
                           "_unlink_inbox_file"])
    data, row = _row(a, "m906", dedupe_key="dk-direct")
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    assert rec["delivered_to_agent"] is True
    assert _kinds(events) == ["_promote_dedupe_key", "_promote_dispatched_id",
                              "_unlink_inbox_file"], events
    assert not row.exists()
    assert "dk~dk-direct" in a._dedup_map
    assert "pi~imsg~m906" not in a._dedup_map


# ── F2: exception / cancellation ─────────────────────────────────────


def test_exception_before_the_handoff_releases_then_rearms(tmp_path):
    """F2: release the pending key AND id, re-arm the consumed batch
    (persist before pop), keep the row — then re-raise."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("OLD", ts=time.time() - 5.0)])
    _force_flush_on_entry(a)

    async def _boom(event):
        raise RuntimeError("handoff failed")

    a.handle_message = _boom
    events = _recorder(a, [
        "_release_pending_dedupe_key", "_release_dispatched_id",
        "_save_unified_threads", "_journal_pop",
    ])
    data, row = _row(a, "m902", dedupe_key="dk-abort")
    with pytest.raises(RuntimeError, match="handoff failed"):
        asyncio.run(a._process_incoming("imsg", data, row))
    kinds = _kinds(events)
    # the flush's P2 persist happens before the abort takes over
    assert kinds.index("_save_unified_threads") < kinds.index(
        "_release_pending_dedupe_key")
    tail = kinds[kinds.index("_release_pending_dedupe_key"):]
    assert tail == ["_release_pending_dedupe_key", "_release_dispatched_id",
                    "_save_unified_threads", "_journal_pop"], events
    assert "_promote_dedupe_key" not in kinds
    assert "_promote_dispatched_id" not in kinds
    assert row.exists()                          # retry owner: next re-poll
    st = _disk_state(tmp_path)["team"]["_adaptive"]
    assert [e["text"] for e in st["buffer"]] == ["OLD"]
    assert st["state"] == "digesting"
    assert not _jpath(tmp_path).exists()         # re-arm persisted → retired
    assert "pk~dk-abort" not in a._dedup_map
    assert "dk~dk-abort" not in a._dedup_map
    assert "pi~imsg~m902" not in a._dedup_map


def test_cancellation_takes_the_same_release_and_rearm_path(tmp_path):
    """F2/L3: cancellation before the handoff is the same abort."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("OLD", ts=time.time() - 5.0)])
    _force_flush_on_entry(a)

    async def _cancel(event):
        raise asyncio.CancelledError()

    a.handle_message = _cancel
    data, row = _row(a, "m903", dedupe_key="dk-cancel")
    cancelled = False
    try:
        asyncio.run(a._process_incoming("imsg", data, row))
    except asyncio.CancelledError:
        cancelled = True
    assert cancelled
    assert row.exists()
    st = _disk_state(tmp_path)["team"]["_adaptive"]
    assert [e["text"] for e in st["buffer"]] == ["OLD"]
    assert st["state"] == "digesting"
    assert not _jpath(tmp_path).exists()
    assert "pk~dk-cancel" not in a._dedup_map
    assert "pi~imsg~m903" not in a._dedup_map


# ── F2: the re-arm keeps the batch when its persist fails ────────────


def test_rearm_persist_failure_keeps_the_batch_as_the_sole_copy(tmp_path):
    """J7 empty-state case / §9.4 row 11: the emptied state persisted, so a
    failed re-arm persist leaves the journal batch as the ONLY durable copy
    — it is retained (never popped) for the resolution owner."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("OLD", ts=time.time() - 5.0)])
    _force_flush_on_entry(a)

    async def _boom(event):
        raise RuntimeError("handoff failed")

    a.handle_message = _boom
    real = a._atomic_write_json
    state_writes = {"n": 0}

    def _gate(path, data):
        if path.name.startswith("unified_threads"):
            state_writes["n"] += 1
            if state_writes["n"] >= 2:      # P2 ok, the re-arm persist fails
                return False
        return real(path, data)

    a._atomic_write_json = _gate
    data, row = _row(a, "m907")
    with pytest.raises(RuntimeError, match="handoff failed"):
        asyncio.run(a._process_incoming("imsg", data, row))
    assert row.exists()
    assert _disk_state(tmp_path)["team"]["_adaptive"]["buffer"] == []  # post-flush
    batches = json.loads(_jpath(tmp_path).read_text("utf-8"))["batches"]
    assert len(batches) == 1                       # sole durable copy
    assert batches[0].get("delivered") is not True
    assert [e["text"] for e in batches[0]["entries"]] == ["OLD"]


# ── F3: terminal drop ────────────────────────────────────────────────


def test_terminal_drop_completes_the_row_and_rearms_the_batch(tmp_path):
    """F3: the row is dropped deterministically (bookkeeping completes, the
    row goes) and the assembled bundle re-arms instead of being marked."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("OLD", ts=time.time() - 5.0)])
    _force_flush_on_entry(a)
    a.handle_message = AsyncMock()
    events = _recorder(a, [
        "_journal_mark_delivered", "_promote_dedupe_key",
        "_promote_dispatched_id", "_unlink_inbox_file", "_save_unified_threads",
    ])
    data, row = _row(a, "m904", chat_type="group", dedupe_key="dk-drop")
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    assert rec["delivered_to_agent"] is False
    assert rec["drop_reason"] == "group_no_mention"
    a.handle_message.assert_not_awaited()          # the bundle never left
    kinds = _kinds(events)
    assert "_journal_mark_delivered" not in kinds   # never marked delivered
    # the gate's emptied-state persist (P2) comes first, then the drop's
    # own ordered tail: row bookkeeping → unlink → re-arm persist
    tail = kinds[kinds.index("_promote_dedupe_key"):]
    assert tail == ["_promote_dedupe_key", "_unlink_inbox_file",
                    "_save_unified_threads"], events
    assert not row.exists()
    st = _disk_state(tmp_path)["team"]["_adaptive"]
    assert [e["text"] for e in st["buffer"]] == ["OLD"]   # re-armed
    assert st["state"] == "digesting"
    assert not _jpath(tmp_path).exists()           # retired after the persist
    assert "dk~dk-drop" in a._dedup_map            # the drop is an outcome


# ── F2/F3: the re-arm merges on the occurrence id, never on content ──


def test_rearm_keeps_two_identical_occurrences(tmp_path):
    """Two genuine occurrences with identical sender/text/ts and distinct
    ``euid``s re-arm as TWO entries — a content match is not a copy."""
    a = _make_adapter(tmp_path)
    st = _seed_thread(a, buffer=[], mode="participant")
    now = time.time() - 5.0
    twin = {"ts": now, "sender": "u1", "text": "same"}
    bid = a._journal_flush("team", [
        {**twin, "euid": "EU-1"}, {**twin, "euid": "EU-2"},
    ], 25.0, "imsg")
    txn = InboxTransaction(a, "imsg", tmp_path / "row.json")
    txn.flush = {"name": "team", "bid": bid,
                 "entries": [{**twin, "euid": "EU-1"},
                             {**twin, "euid": "EU-2"}],
                 "window": 25.0}
    txn.abort()
    euids = [e.get("euid") for e in st["buffer"]]
    assert sorted(euids) == ["EU-1", "EU-2"]
    assert not _jpath(tmp_path).exists()          # the re-arm persisted
    assert len(_disk_state(tmp_path)["team"]["_adaptive"]["buffer"]) == 2


def test_rearm_is_idempotent_on_a_repeated_abort(tmp_path):
    """A repeated re-arm of the same batch adds nothing: the persisted euids
    already sit in the state (I2/J10 idempotence)."""
    a = _make_adapter(tmp_path)
    st = _seed_thread(a, buffer=[], mode="participant")
    now = time.time() - 5.0
    entries = [{"ts": now, "sender": "u1", "text": "same", "euid": "EU-1"},
               {"ts": now, "sender": "u1", "text": "same", "euid": "EU-2"}]
    bid = a._journal_flush("team", entries, 25.0, "imsg")
    for _ in range(2):
        txn = InboxTransaction(a, "imsg", tmp_path / "row.json")
        txn.flush = {"name": "team", "bid": bid, "entries": entries,
                     "window": 25.0}
        txn.abort()
    assert [e.get("euid") for e in st["buffer"]] == ["EU-1", "EU-2"]


def test_rearm_stamps_the_id_of_a_pre_revision_entry(tmp_path):
    """A pre-revision batch entry carries no id: the re-arm assigns one and
    the persist writes it into the state (I4)."""
    a = _make_adapter(tmp_path)
    st = _seed_thread(a, buffer=[], mode="participant")
    bid = a._journal_flush("team", [{"ts": 1.0, "sender": "u1",
                                     "text": "OLD"}], 25.0, "imsg")
    txn = InboxTransaction(a, "imsg", tmp_path / "row.json")
    txn.flush = {"name": "team", "bid": bid,
                 "entries": [{"ts": 1.0, "sender": "u1", "text": "OLD"}],
                 "window": 25.0}
    txn.abort()
    assert st["buffer"][0]["euid"]
    on_disk = _disk_state(tmp_path)["team"]["_adaptive"]["buffer"]
    assert on_disk[0]["euid"] == st["buffer"][0]["euid"]


# ── a failing delivered mark keeps the row AND the batch ─────────────


def test_a_failed_mark_keeps_the_row_and_the_unmarked_batch(tmp_path):
    """§9.4 row 4 / J4: a handoff whose delivered mark never lands is NOT a
    completed disposition.

    The mark is retried inline a bounded number of times; when every
    attempt fails the batch stays UNMARKED, the row is NOT unlinked and
    ownership transfers to the resolution owner — the pending records of
    the call suppress nothing (L1), so the retry cycle re-dispatches and
    the orphan is resolved by euid re-merge, never by a repeated mark.
    """
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("OLD", ts=time.time() - 5.0)])
    _force_flush_on_entry(a)
    a.handle_message = AsyncMock()
    events = _recorder(a, ["_promote_dedupe_key", "_promote_dispatched_id",
                           "_unlink_inbox_file", "_journal_pop"])
    marks = []

    def _dead_mark(bid):
        marks.append(bid)
        return False

    a._journal_mark_delivered = _dead_mark
    data, row = _row(a, "m905", dedupe_key="dk-deadjournal")
    rec = asyncio.run(a._process_incoming("imsg", data, row))

    assert rec["delivered_to_agent"] is True      # the handoff DID happen
    assert len(marks) == InboxTransaction.WRITE_RETRIES   # bounded retries
    assert _kinds(events) == [], events            # tail stopped at P4
    assert row.exists()                            # row kept for the retry
    assert "dk~dk-deadjournal" not in a._dedup_map
    batches = json.loads(_jpath(tmp_path).read_text("utf-8"))["batches"]
    assert len(batches) == 1                       # retained, unresolved
    assert batches[0].get("delivered") is not True
    assert [e["text"] for e in batches[0]["entries"]] == ["OLD"]
    # ownership transferred: no live claim keeps the resolution owner out
    assert a._journal_claims_snapshot() == set()
    # and the resolution sweep converges it WITHOUT a repeated mark
    a._journal_mark_delivered = lambda bid: False   # a foreign mark never runs
    asyncio.run(a._flush_due_silent_digests())
    assert not _jpath(tmp_path).exists()            # retired by the resolution
    st = _disk_state(tmp_path)["team"]["_adaptive"]
    assert [e["text"] for e in st["buffer"]] == ["OLD"]   # content is back


def test_a_transient_mark_failure_is_retried_inline(tmp_path):
    """§9.1 P4: the FIRST mark attempt failing is not a lost delivery — the
    bounded inline retry lands it and the ordered tail completes."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("OLD", ts=time.time() - 5.0)])
    _force_flush_on_entry(a)
    a.handle_message = AsyncMock()
    real = a._journal_mark_delivered
    attempts = {"n": 0}

    def _flaky_mark(bid):
        attempts["n"] += 1
        return real(bid) if attempts["n"] >= 2 else False

    a._journal_mark_delivered = _flaky_mark
    events = _recorder(a, ["_promote_dedupe_key", "_unlink_inbox_file"])
    data, row = _row(a, "m906", dedupe_key="dk-flaky")
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    assert rec["delivered_to_agent"] is True
    assert attempts["n"] == 2
    assert _kinds(events) == ["_promote_dedupe_key", "_unlink_inbox_file"]
    assert not row.exists()
    assert "dk~dk-flaky" in a._dedup_map
    assert not _jpath(tmp_path).exists()        # marked, then retired (P7)


# ── §9.4 row 18: no gateway handler is NOT a positive handoff ────────


def _restart_adapter(a) -> BridgeAdapter:
    """A fresh adapter on the same bridge dir (a process restart)."""
    from gateway.config import PlatformConfig

    return BridgeAdapter(PlatformConfig(
        enabled=True, extra={"bridge_dir": str(a._bridge_dir)}))


def test_no_gateway_handler_at_the_entry_flush_keeps_the_row(tmp_path):
    """§9.4 row 18 (EF): the real gateway returns WITHOUT accepting the event
    when no message handler is installed. That is not a handoff: the row
    stays, the pending records are released and the batch re-arms into the
    state — durably, so a restart cannot lose it either."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, buffer=[_entry("OLD", ts=time.time() - 5.0)])
    _force_flush_on_entry(a)
    data, row = _row(a, "m910", dedupe_key="dk-no-handler")

    with pytest.raises(RuntimeError, match="no positive handoff"):
        asyncio.run(a._process_incoming("imsg", data, row))

    assert row.exists()                            # the re-poll owns the row
    st = _disk_state(tmp_path)["team"]["_adaptive"]
    assert [e["text"] for e in st["buffer"]] == ["OLD"]   # re-armed durably
    assert not _jpath(tmp_path).exists()           # retired after the persist
    assert "pk~dk-no-handler" not in a._dedup_map  # F2 released the pendings
    assert "pi~imsg~m910" not in a._dedup_map

    b = _restart_adapter(a)
    b._load_unified_threads()
    assert [e["text"] for e in b._unified_threads["team"]["_adaptive"]["buffer"]] \
        == ["OLD"]


def test_no_gateway_handler_at_the_timer_flush_rearms_the_batch(tmp_path):
    """§9.4 row 18 (TF): the timer's dispatch is refused by a gateway without
    a handler — the batch re-arms instead of being consumed, and the content
    survives a restart because the re-arm persisted it."""
    a = _make_adapter(tmp_path)
    _seed_thread(a, state="digesting", buffer=[_entry("OLD", ts=time.time() - 5.0)])

    asyncio.run(a._flush_due_silent_digests())

    assert [e["text"] for e in _disk_state(tmp_path)["team"]["_adaptive"]["buffer"]] \
        == ["OLD"]
    assert not _jpath(tmp_path).exists()

    b = _restart_adapter(a)
    b._load_unified_threads()
    assert [e["text"] for e in b._unified_threads["team"]["_adaptive"]["buffer"]] \
        == ["OLD"]


@pytest.mark.parametrize("reason", ["muted", "unauthorized"])
@pytest.mark.parametrize("flush", [False, True])
def test_gateway_drop_settles_without_success_or_replay(tmp_path, reason, flush):
    a = _make_adapter(tmp_path)
    if flush:
        _seed_thread(a, buffer=[_entry("OLD", ts=time.time() - 5.0)])
        _force_flush_on_entry(a)
    else:
        _seed_thread(a, mode="participant")

    async def refuse(event):
        if not hasattr(event, "gateway_status"):
            pytest.skip("requires a gateway with DROP support")
        event._gateway_drop_reason = reason

    a.handle_message = refuse
    data, row = _row(a, "drop", dedupe_key="dk-drop")
    receipt = asyncio.run(a._process_incoming("imsg", data, row))
    assert receipt["delivered_to_agent"] is False
    assert receipt["drop_reason"] == reason
    assert not row.exists()
    assert "dk~dk-drop" in a._dedup_map
    assert not _jpath(tmp_path).exists()
    assert not _disk_state(tmp_path)["team"]["_adaptive"]["buffer"]


def test_gateway_drop_does_not_rearm_timer_after_unmute(tmp_path):
    a = _make_adapter(tmp_path)
    _seed_thread(a, state="digesting", buffer=[_entry("OLD", ts=time.time() - 5.0)])

    async def refuse(event):
        if not hasattr(event, "gateway_status"):
            pytest.skip("requires a gateway with DROP support")
        event._gateway_drop_reason = "muted"

    a.handle_message = refuse
    asyncio.run(a._flush_due_silent_digests())
    assert not _jpath(tmp_path).exists()
    assert not _disk_state(tmp_path)["team"]["_adaptive"]["buffer"]
