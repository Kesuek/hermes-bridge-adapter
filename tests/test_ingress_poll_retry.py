"""N4: retained inbox rows must retry through the real poll loop.

``_poll_all`` marks every parsed row path seen before handing it to the
funnel.  The funnel's settle path intentionally keeps the row on disk
when a checked P4/P5 write fails (mark or confirmation) and returns
normally — the row is then skipped by the seen-check until a restart.
These tests drive real ``_poll_all`` cycles across a fault→heal boundary
(exactly the gap the old direct ``_process_incoming`` tests missed) and
pin the bounded inline P5 retry of §9.1.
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
    bridge_dir.mkdir(exist_ok=True)
    return BridgeAdapter(PlatformConfig(
        enabled=True, extra={"bridge_dir": str(bridge_dir)}))


def _seed(a, mode="silent", buffer=None, state="digesting"):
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
    profile = a._buffer_profile_always("imsg")
    a._buffer_profile_always = lambda bridge: dict(profile, burst_cap=1)
    return st


def _old_entry():
    return {"ts": time.time() - 5.0, "sender": "u1", "text": "OLD",
            "euid": "EU-OLD"}


def _row(a, mid="m1", dedupe_key="K"):
    inbox = a._bridge_dir / "inbox" / "imsg"
    inbox.mkdir(parents=True, exist_ok=True)
    data = {"id": mid, "sender": "u1", "text": "NEW",
            "chat": {"id": "tc", "type": "direct", "name": "team"}}
    if dedupe_key:
        data["metadata"] = {"dedupe_key": dedupe_key}
    row = inbox / f"{mid}.json"
    row.write_text(json.dumps(data), encoding="utf-8")
    return data, row


def _ledger(a) -> dict:
    p = a._bridge_dir / "dedup_map.json"
    return json.loads(p.read_text("utf-8")) if p.exists() else {}


def _disk_buffer(a) -> list:
    p = a._bridge_dir / "unified_threads.json"
    data = json.loads(p.read_text("utf-8"))
    return data["team"]["_adaptive"]["buffer"]


def _batches(a) -> list:
    p = a._bridge_dir / "unified_flush_journal.json"
    if not p.exists():
        return []
    return json.loads(p.read_text("utf-8"))["batches"]


def _gate_ledger_keys(a, fail_keys):
    """Fail ledger writes whose payload carries any of ``fail_keys``."""
    real = a._atomic_write_json

    def _gate(path, data):
        if path.name == "dedup_map.json" and any(k in data for k in fail_keys):
            return False
        return real(path, data)

    a._atomic_write_json = _gate
    return real


def _gate_delivered_mark(a):
    """Fail the journal write once a batch carries ``delivered: true``."""
    real = a._atomic_write_json

    def _gate(path, data):
        if path.name == "unified_flush_journal.json" and any(
                b.get("delivered") for b in data.get("batches", [])):
            return False
        return real(path, data)

    a._atomic_write_json = _gate
    return real


# ── EF matrix rows 4 / 6a / 6b / 6c through real _poll_all cycles ────


def test_mark_failure_retries_on_the_next_real_poll(tmp_path):
    """§9.4 row 4: a persistently failed P4 mark keeps the row; after the
    disk heals the NEXT real _poll_all must process it (not skip it as
    seen until a restart)."""
    a = _make_adapter(tmp_path)
    _seed(a, mode="silent", buffer=[_old_entry()])
    handed = AsyncMock()
    a.handle_message = handed
    data, row = _row(a, "m1", dedupe_key="K")
    real = _gate_delivered_mark(a)

    asyncio.run(a._poll_all())

    assert handed.await_count == 1
    assert row.exists()
    assert str(row.absolute()) not in a._seen_files
    assert "pk~K" in _ledger(a) and "pi~imsg~m1" in _ledger(a)
    assert len(_batches(a)) == 1 and not _batches(a)[0].get("delivered")

    a._atomic_write_json = real                  # disk heals
    asyncio.run(a._poll_all())

    assert not row.exists()                      # processed, not skipped
    ledger = _ledger(a)
    assert "dk~K" in ledger and "imsg~m1" in ledger
    assert "NEW" in [e["text"] for e in _disk_buffer(a)]
    assert _batches(a) == []                     # orphan resolved


def test_key_promote_failure_retries_on_the_next_real_poll(tmp_path):
    """§9.4 row 6a: mark landed, key promotion failed, row kept — the next
    real poll after the heal completes the row and its bookkeeping."""
    a = _make_adapter(tmp_path)
    _seed(a, mode="silent", buffer=[_old_entry()])
    handed = AsyncMock()
    a.handle_message = handed
    data, row = _row(a, "m1", dedupe_key="K")
    real = _gate_ledger_keys(a, {"dk~K"})

    asyncio.run(a._poll_all())

    assert handed.await_count == 1
    assert row.exists()
    assert str(row.absolute()) not in a._seen_files
    assert "pk~K" in _ledger(a) and "pi~imsg~m1" in _ledger(a)
    assert _batches(a) and _batches(a)[0].get("delivered") is True

    a._atomic_write_json = real
    asyncio.run(a._poll_all())

    assert not row.exists()
    ledger = _ledger(a)
    assert "dk~K" in ledger and "imsg~m1" in ledger
    assert handed.await_count == 1               # buffered, no 2nd turn
    assert "NEW" in [e["text"] for e in _disk_buffer(a)]
    assert _batches(a) == []


def test_id_promote_failure_after_key_drops_on_the_next_real_poll(tmp_path):
    """§9.4 row 6b: confirmed key suppresses the re-poll; the gate drop
    completes the pending id in front of its unlink — no second handoff."""
    a = _make_adapter(tmp_path)
    _seed(a, mode="silent", buffer=[_old_entry()])
    handed = AsyncMock()
    a.handle_message = handed
    data, row = _row(a, "m1", dedupe_key="K")
    real = _gate_ledger_keys(a, {"imsg~m1"})

    asyncio.run(a._poll_all())

    assert handed.await_count == 1
    assert row.exists()
    assert "dk~K" in _ledger(a) and "pi~imsg~m1" in _ledger(a)
    assert str(row.absolute()) not in a._seen_files

    a._atomic_write_json = real
    asyncio.run(a._poll_all())

    assert not row.exists()
    assert handed.await_count == 1               # no duplicate turn
    ledger = _ledger(a)
    assert "dk~K" in ledger and "imsg~m1" in ledger
    assert "pi~imsg~m1" not in ledger


def test_id_only_promote_failure_redispatches_on_the_next_real_poll(tmp_path):
    """§9.4 row 6c: no dedupe key, only the pending id — pending suppresses
    nothing, so the re-poll re-dispatches and confirms."""
    a = _make_adapter(tmp_path)
    _seed(a, mode="participant", buffer=[], state="active")
    handed = AsyncMock()
    a.handle_message = handed
    data, row = _row(a, "m1", dedupe_key=None)
    real = _gate_ledger_keys(a, {"imsg~m1"})

    asyncio.run(a._poll_all())

    assert handed.await_count == 1
    assert row.exists()
    assert "pi~imsg~m1" in _ledger(a)
    assert "imsg~m1" not in _ledger(a)
    assert str(row.absolute()) not in a._seen_files

    a._atomic_write_json = real
    asyncio.run(a._poll_all())

    assert handed.await_count == 2               # retry re-dispatched (W-A)
    assert not row.exists()
    assert "imsg~m1" in _ledger(a)
    assert "pi~imsg~m1" not in _ledger(a)


# ── §9.1: bounded inline retry of the P5 confirmation writes ─────────


def test_a_transient_promotion_failure_is_retried_inline(tmp_path):
    """§9.1 P5: one failed promotion attempt is retried inline within the
    same funnel tail — the next attempt lands it and the row completes
    without waiting for another poll."""
    a = _make_adapter(tmp_path)
    _seed(a, mode="participant", buffer=[], state="active")
    handed = AsyncMock()
    a.handle_message = handed
    real = a._promote_dispatched_id
    attempts = {"n": 0}

    def _flaky(raw_key):
        attempts["n"] += 1
        if attempts["n"] < 2:
            return False
        return real(raw_key)

    a._promote_dispatched_id = _flaky
    data, row = _row(a, "m1", dedupe_key=None)

    asyncio.run(a._poll_all())

    assert attempts["n"] >= 2
    assert attempts["n"] <= InboxTransaction.WRITE_RETRIES
    assert handed.await_count == 1
    assert not row.exists()
    assert "imsg~m1" in _ledger(a)
