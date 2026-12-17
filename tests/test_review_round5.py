"""Red-first regressions from F10 re-review 2 (fix 3).

Covers the five Medium / one Low findings with end-to-end paths using the
real SDK drain (``drain_outbox_once``) and fresh adapter instances over the
same bridge dir:

1. create/``created`` window + live drain duplicates -> staged-created-promote;
2. 500-cap eviction drops active evidence -> eligibility-gated GC;
3. mtime-based retry identity -> canonical row identity;
4. legacy 25e2e7a outbox key / progress list -> adopted, no duplicate;
5. multiwriter RMW lost update / overlapping retry -> write-once markers +
   per-identity lock;
6. ambiguous `|` row tuple -> canonical JSON tuple.
"""
import asyncio
import json
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "tests"), str(ROOT / "wrappers")]
import test_funnel as f
import test_journal as j
from hermes_bridge_sdk.loops import drain_outbox_once


@pytest.fixture(autouse=True)
def _register_platform():
    from gateway.platform_registry import platform_registry
    from adapter import register

    class _Ctx:
        def register_platform(self, *, name, **kwargs):
            from gateway.platform_registry import PlatformEntry

            platform_registry.register(PlatformEntry(
                name=name,
                adapter_factory=kwargs.get("adapter_factory"),
                check_fn=kwargs.get("check_fn"),
                **{k: v for k, v in kwargs.items()
                   if k not in ("adapter_factory", "check_fn")},
            ))

    if not platform_registry.is_registered("bridge-adapter"):
        register(_Ctx())
    yield


@pytest.fixture
def a(tmp_path):
    obj = f._make_adapter(tmp_path)
    f._seed_thread(obj, mode="participant")
    obj.handle_message = AsyncMock()
    return obj


def _member(a, bridge="a2a", chat_id="other"):
    a._unified_threads["team"]["members"][f"{bridge}:{chat_id}"] = {
        "bridge": bridge, "chat_id": chat_id, "user_id": "u2"}
    a._save_unified_threads()
    return a


def _relay(a, dedupe_key="stable", progress_key="p", text="hi", sender="U"):
    return asyncio.run(a._relay_to_other_members(
        "team", "imsg", sender, text,
        dedupe_key=dedupe_key, progress_key=progress_key))


def _outbox(a, bridge="a2a"):
    d = a._bridge_dir / "outbox" / bridge
    return sorted(d.glob("*.json")) if d.exists() else []


def _staged(a, bridge="a2a"):
    d = a._bridge_dir / "outbox" / bridge
    return sorted(d.glob("*.staged")) if d.exists() else []


def _sent(a, bridge="a2a"):
    sent = []
    d = a._bridge_dir / "outbox" / bridge
    drain_outbox_once(
        bridge, lambda target, text, att: sent.append((target, text)),
        once=True, outbox_dir=d)
    return sent


def _fresh(a):
    b = j._restart_adapter(a._bridge_dir.parent)
    b._load_unified_threads()
    b._is_user_allowed = lambda *args: True
    _member(b)
    return b


# ── Finding 1: create/created window + real drain ────────────────────


def test_created_write_failure_drain_then_fresh_adapter_sends_once(tmp_path):
    a = f._make_adapter(tmp_path)
    f._seed_thread(a, mode="participant")
    _member(a)
    real_set = a._relay_progress_set

    def fail_created(key, target, state, **kw):
        if state == "created":
            return False
        return real_set(key, target, state, **kw)

    a._relay_progress_set = fail_created
    a.handle_message = AsyncMock(side_effect=RuntimeError("gateway failed"))
    row = f._row(a, "m1", "hello", dedupe_key="stable")
    with pytest.raises(RuntimeError, match="relay mirror incomplete"):
        asyncio.run(a._process_incoming("imsg", *row))
    # the entry is staged, invisible to the real wrapper drain
    assert _outbox(a) == [] and len(_staged(a)) == 1
    assert _sent(a) == []
    assert row[1].exists()

    b = _fresh(a)
    b.handle_message = AsyncMock()
    receipt = asyncio.run(b._process_incoming("imsg", *row))
    assert receipt["delivered_to_agent"] is True and not row[1].exists()
    assert len(_outbox(b)) == 1
    sent = _sent(b)
    assert sent == [("other", "imsg~tc wrote: hello")]
    assert b._relay_progress_state("stable", "a2a~other") == "created"
    assert _staged(b) == []


def test_created_marker_but_crash_before_promote_recovers_once(a):
    _member(a)
    real_promote = a._promote_staged_outbox
    a._promote_staged_outbox = lambda *args, **kw: False
    assert _relay(a) is True
    assert _outbox(a) == [] and len(_staged(a)) == 1
    assert a._relay_progress_state("p", "a2a~other") == "created"

    b = _fresh(a)
    assert _relay(b) is False
    assert len(_outbox(b)) == 1 and _staged(b) == []
    assert _sent(b) == [("other", "U wrote: hi")]
    # a repeated attempt after the drain never re-sends
    assert _relay(b) is False
    assert _sent(b) == []
    assert real_promote is not None


# ── Finding 2: active evidence is never evicted ──────────────────────


def test_active_row_evidence_survives_500_later_records(a):
    _member(a)
    assert _relay(a) is False
    assert _sent(a) == [("other", "U wrote: hi")]
    row = f._row(a, "m1", "hello")[1]
    row.write_text("{}", encoding="utf-8")
    for i in range(500):
        assert a._relay_progress_set(
            f"new-{i}", "a2a~other", "created", row=str(row),
            bridge="a2a", chat="other")
    assert a._relay_progress_state("p", "a2a~other") == "created"
    assert _relay(a) is False
    assert _sent(a) == []


def test_rowless_active_evidence_survives_500_later_records(a):
    _member(a)
    assert _relay(a) is False
    assert _sent(a) == [("other", "U wrote: hi")]
    for i in range(500):
        assert a._relay_progress_set(f"new-{i}", "a2a~other", "created")
    assert a._relay_progress_state("p", "a2a~other") == "created"
    assert _relay(a) is False
    assert _sent(a) == []


def test_gc_evicts_only_inactive_rows(tmp_path):
    a = f._make_adapter(tmp_path)
    f._seed_thread(a, mode="participant")
    _member(a)
    gone = str(tmp_path / "gone.json")
    for i in range(510):
        assert a._relay_progress_set(
            f"old-{i}", "a2a~other", "created", row=gone,
            bridge="a2a", chat="other")
    data = a._relay_progress_load()
    assert len(data) <= a.RELAY_HANDOFF_MAX
    assert "old-0" not in data and "old-509" in data


# ── Finding 3: stable row identity across rewrite / mtime ────────────


def test_same_row_rewritten_with_new_mtime_keeps_one_entry(a):
    _member(a)
    a.handle_message = AsyncMock(side_effect=RuntimeError("gateway failed"))
    row = f._row(a, "m1", "hello")
    with pytest.raises(RuntimeError):
        asyncio.run(a._process_incoming("imsg", *row))
    old = row[1].stat().st_mtime_ns
    row[1].write_text(json.dumps(row[0]), encoding="utf-8")
    import os
    os.utime(row[1], ns=(old + 2_000_000_000, old + 2_000_000_000))
    with pytest.raises(RuntimeError):
        asyncio.run(a._process_incoming("imsg", *row))
    assert len(_outbox(a)) == 1
    assert _sent(a) == [("other", "imsg~tc wrote: hello")]


def test_distinct_rows_with_pipe_names_get_distinct_identities(a):
    _member(a)
    a.handle_message = AsyncMock(side_effect=RuntimeError("gateway failed"))
    _member(a, "a2a", "x|y")
    first = f._row(a, "a|b", "same", sender="X.json|123|u")
    second = f._row(a, "b", "same", sender="X.json|123|u")
    keys = []
    real = a._relay_to_other_members

    async def capture(*args, **kwargs):
        keys.append(kwargs["progress_key"])
        return await real(*args, **kwargs)

    a._relay_to_other_members = capture
    for row in (first, second):
        with pytest.raises(RuntimeError):
            asyncio.run(a._process_incoming("imsg", *row))
    assert len(set(keys)) == 2 and all(k.startswith("row-") for k in keys)
    # two distinct deliveries to the two targets -> 4 entries, all drained
    assert len(_outbox(a)) == 4
    sent = _sent(a)
    assert len(sent) == 4


# ── Finding 4: legacy 25e2e7a format adopted, no duplicate ───────────


def test_legacy_outbox_key_is_adopted_without_duplicate(a):
    _member(a)
    old = asyncio.run(a._write_outbox(
        "a2a", "a2a~other", text="U wrote: hi",
        metadata={"dedupe_key": "stable"},
        idempotency_key="relay|a2a~other|stable"))
    assert old.success and len(_outbox(a)) == 1
    assert _relay(a) is False
    assert len(_outbox(a)) == 1
    assert _sent(a) == [("other", "U wrote: hi")]
    assert a._relay_progress_state("p", "a2a~other") == "created"


def test_legacy_progress_list_reads_as_created(a):
    _member(a)
    a._relay_progress_path().write_text(
        json.dumps({"p": ["a2a~other"]}), encoding="utf-8")
    assert _relay(a) is False
    assert _outbox(a) == []
    assert _sent(a) == []


def test_both_new_and_legacy_entries_reconcile_to_one_send(a):
    _member(a)
    legacy = asyncio.run(a._write_outbox(
        "a2a", "a2a~other", text="U wrote: hi",
        metadata={"dedupe_key": "stable"},
        idempotency_key="relay|a2a~other|stable"))
    new_key = json.dumps(["relay", "a2a", "other", "p"],
                         ensure_ascii=False, separators=(",", ":"))
    new = asyncio.run(a._write_outbox(
        "a2a", "a2a~other", text="U wrote: hi",
        metadata={"dedupe_key": "stable"}, idempotency_key=new_key))
    assert legacy.success and new.success and len(_outbox(a)) == 2
    assert _relay(a) is False
    assert len(_outbox(a)) == 1
    assert _sent(a) == [("other", "U wrote: hi")]
    assert a._relay_progress_state("p", "a2a~other") == "created"


# ── Finding 5: multiwriter / overlapping retries ─────────────────────


def test_concurrent_created_writes_never_lose_a_record(a):
    _member(a)
    targets = [f"a2a~t{i}" for i in range(16)]
    barrier = threading.Barrier(8)

    def worker(i):
        barrier.wait(timeout=5)
        return a._relay_progress_set("shared", targets[i], "created")

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(worker, range(8)))
    assert all(results)
    state = a._relay_progress_load()["shared"]
    assert set(state) == set(targets[:8])
    assert all(rec["state"] == "created" for rec in state.values())


def test_overlapping_coroutines_with_drain_between_send_once(a):
    _member(a)
    real_write = a._write_outbox
    reached = [asyncio.Event(), asyncio.Event()]
    release = [asyncio.Event(), asyncio.Event()]
    calls = 0

    async def controlled(*args, **kwargs):
        nonlocal calls
        i = calls
        calls += 1
        if i < 2:
            reached[i].set()
            await release[i].wait()
        return await real_write(*args, **kwargs)

    a._write_outbox = controlled

    async def attempt():
        return await a._relay_to_other_members(
            "team", "imsg", "U", "hi",
            dedupe_key="stable", progress_key="p")

    async def scenario():
        first = asyncio.create_task(attempt())
        await asyncio.wait_for(reached[0].wait(), 5)
        second = asyncio.create_task(attempt())
        await asyncio.sleep(0)
        # the per-identity lock holds the second attempt until the first
        # finished; the wrapper drains in between
        assert not reached[1].is_set()
        release[0].set()
        result1 = await first
        sent1 = _sent(a)
        release[1].set()
        result2 = await second
        sent2 = _sent(a)
        return result1, result2, sent1, sent2

    result1, result2, sent1, sent2 = asyncio.run(scenario())
    assert result1 is False and result2 is False
    assert sent1 == [("other", "U wrote: hi")] and sent2 == []
    assert calls == 1
