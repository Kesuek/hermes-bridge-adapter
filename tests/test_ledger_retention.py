"""Checked ledger writes and the pending-record retention horizon.

Two contracts meet in ``dedup_map.json``:

* **W2/L6** — every confirmation is ONE atomic checked write. A failed
  write rolls the in-memory map back and the funnel keeps the inbox row:
  RAM never claims a confirmation the ledger does not hold, and a row is
  never unlinked with its bookkeeping unfinished (the ordered boundaries
  ``P5 key → P5 ids → P6 unlink`` are separate cases here).
* **L7** — pending records (``pk~``/``pi~``) are NEVER pruned by TTL or by
  cap pressure while their row can still be retried; only confirmed
  records are evicted (oldest first under cap pressure).

The deterministic gate drops are the named owner of a row's identity
bookkeeping (L6): they promote the row's pending id in front of the
unlink, with and without an adapter restart in between.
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


def _restart(a: BridgeAdapter) -> BridgeAdapter:
    """A fresh adapter on the same bridge dir (a process restart)."""
    from gateway.config import PlatformConfig

    fresh = BridgeAdapter(PlatformConfig(
        enabled=True, extra={"bridge_dir": str(a._bridge_dir)}))
    fresh._load_dedup_map()
    return fresh


def _seed_thread(a, mode="participant"):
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
    st["state"] = "active"
    st["buffer"] = []
    a._save_unified_threads()
    return st


def _row(a, mid, dedupe_key=None):
    inbox = a._bridge_dir / "inbox" / "imsg"
    inbox.mkdir(parents=True, exist_ok=True)
    data = {"id": mid, "sender": "u1", "text": "new",
            "chat": {"id": "tc", "type": "direct", "name": "team"}}
    if dedupe_key:
        data["metadata"] = {"dedupe_key": dedupe_key}
    row = inbox / f"{mid}.json"
    row.write_text(json.dumps(data), encoding="utf-8")
    return data, row


def _ledger(a) -> dict:
    p = a._bridge_dir / "dedup_map.json"
    return json.loads(p.read_text("utf-8")) if p.exists() else {}


def _fail_ledger_writes(a, predicate):
    """Fail the ledger write when ``predicate(keys)`` says so (fault knob)."""
    real = a._atomic_write_json

    def _write(path, data):
        if path.name == "dedup_map.json" and predicate(set(data)):
            return False
        return real(path, data)

    a._atomic_write_json = _write
    return real


# ── W2/L6: a failed confirmation keeps the row ───────────────────────


def test_a_failed_ledger_write_keeps_the_row_and_rolls_ram_back(tmp_path):
    """§9.4 rows 6a/6c: the confirmation write fails after a positive
    handoff — the row is NOT unlinked, no pending record reaches RAM as
    confirmed, and RAM agrees with the ledger on what is durable."""
    a = _make_adapter(tmp_path)
    _seed_thread(a)
    a.handle_message = AsyncMock()
    _fail_ledger_writes(a, lambda keys: True)     # every ledger write fails
    data, row = _row(a, "m1", dedupe_key="K1")

    rec = asyncio.run(a._process_incoming("imsg", data, row))

    assert rec["delivered_to_agent"] is True      # the turn did happen
    assert row.exists()                           # ... but the row stays
    assert a._dedup_map == {}                     # no unlanded confirmation
    assert _ledger(a) == {}
    assert "dk~K1" not in a._dedup_map
    assert "pi~imsg~m1" not in a._dedup_map


def test_the_confirmed_key_carries_the_drop_after_a_failed_id_confirm(tmp_path):
    """§9.4 row 6b: key promoted, id promotion fails → the row stays, the
    re-poll is suppressed by the CONFIRMED key and the gate drop completes
    the pending id in front of its unlink. No second turn."""
    a = _make_adapter(tmp_path)
    _seed_thread(a)
    handed = AsyncMock()
    a.handle_message = handed
    real = _fail_ledger_writes(
        a, lambda keys: any(k.startswith("imsg~") for k in keys))
    data, row = _row(a, "m2", dedupe_key="K2")

    asyncio.run(a._process_incoming("imsg", data, row))

    assert row.exists()
    assert "dk~K2" in a._dedup_map               # key landed
    assert "pi~imsg~m2" in a._dedup_map          # id did not
    assert handed.await_count == 1

    a._atomic_write_json = real                  # the ledger heals
    rec = asyncio.run(a._process_incoming("imsg", data, row))

    assert rec["drop_reason"] == "dedupe_key_seen"
    assert handed.await_count == 1               # NO second turn
    assert not row.exists()
    assert "imsg~m2" in a._dedup_map             # the drop completed the id
    assert "pi~imsg~m2" not in a._dedup_map


def test_6b_survives_a_restart_without_a_duplicate_turn(tmp_path):
    """§9.4 row 6b with restart: the replay removes the marked batch, the
    re-poll drops on the CONFIRMED key and completes the pending id — no
    duplicate turn in either column."""
    a = _make_adapter(tmp_path)
    _seed_thread(a)
    st = a._adaptive_state("team")
    st["buffer"] = [{"ts": time.time() - 5.0, "sender": "u1", "text": "OLD",
                     "euid": "EU-6B"}]
    st["state"] = "digesting"
    st["digest_until"] = 0.0
    st["cooldown_until"] = 0.0
    a._save_unified_threads()
    profile = a._buffer_profile_always("imsg")
    a._buffer_profile_always = lambda bridge: dict(profile, burst_cap=1)
    a.handle_message = AsyncMock()
    real = _fail_ledger_writes(
        a, lambda keys: any(k.startswith("imsg~") for k in keys))
    data, row = _row(a, "m3", dedupe_key="K3")

    asyncio.run(a._process_incoming("imsg", data, row))
    assert row.exists()
    assert (a._bridge_dir / "unified_flush_journal.json").exists()

    a._atomic_write_json = real
    b = _restart(a)
    b._load_unified_threads()                    # replay removes the marked batch
    assert not (b._bridge_dir / "unified_flush_journal.json").exists()
    b._is_user_allowed = lambda bridge, user_id: True
    handed = AsyncMock()
    b.handle_message = handed

    rec = asyncio.run(b._process_incoming("imsg", data, row))

    assert rec["drop_reason"] == "dedupe_key_seen"
    assert handed.await_count == 0               # no duplicate turn
    assert not row.exists()
    assert "pi~imsg~m3" not in b._dedup_map
    assert "imsg~m3" in b._dedup_map


def test_6c_redispatches_until_the_id_promotion_lands(tmp_path):
    """§9.4 row 6c (no dedupe key): the pending id suppresses nothing, so
    the row re-dispatches per retry cycle until a cycle's promotion lands."""
    a = _make_adapter(tmp_path)
    _seed_thread(a)
    handed = AsyncMock()
    a.handle_message = handed
    real = _fail_ledger_writes(
        a, lambda keys: any(k.startswith("imsg~") for k in keys))
    data, row = _row(a, "m4")

    asyncio.run(a._process_incoming("imsg", data, row))
    assert row.exists()
    assert "pi~imsg~m4" in a._dedup_map
    assert handed.await_count == 1

    a._atomic_write_json = real
    rec = asyncio.run(a._process_incoming("imsg", data, row))
    assert handed.await_count == 2               # retry re-dispatches (W-A)
    assert rec["delivered_to_agent"] is True
    assert not row.exists()
    assert "imsg~m4" in a._dedup_map
    assert "pi~imsg~m4" not in a._dedup_map


def test_a_failed_key_promotion_stops_before_the_id_promotion(tmp_path):
    """§9.4 row 6a: L6's fixed order breaks at the failed key write — no id
    confirmation is attempted behind it and the row stays."""
    a = _make_adapter(tmp_path)
    _seed_thread(a)
    a.handle_message = AsyncMock()
    promoted = []
    real = a._promote_dispatched_id

    def _record(key):
        promoted.append(key)
        return real(key)

    a._promote_dispatched_id = _record
    _fail_ledger_writes(a, lambda keys: any(k.startswith("dk~") for k in keys))
    data, row = _row(a, "m5", dedupe_key="K5")

    asyncio.run(a._process_incoming("imsg", data, row))

    assert row.exists()
    assert promoted == []                         # order stopped at the key
    assert "dk~K5" not in a._dedup_map
    assert "pk~K5" in a._dedup_map


# ── L7: the pending retention horizon ────────────────────────────────


def test_a_failed_key_promotion_redispatches_after_a_restart(tmp_path):
    """§9.4 row 6a with restart: no confirmed record exists, so the rebooted
    adapter re-stamps the key and re-dispatches — the failure mode is a
    duplicate (W-A), never a silently dropped message."""
    a = _make_adapter(tmp_path)
    _seed_thread(a)
    handed = AsyncMock()
    a.handle_message = handed
    _fail_ledger_writes(a, lambda keys: any(k.startswith("dk~") for k in keys))
    data, row = _row(a, "m6", dedupe_key="K6")

    asyncio.run(a._process_incoming("imsg", data, row))
    assert row.exists()
    assert "dk~K6" not in a._dedup_map

    b = _restart(a)
    b._load_unified_threads()
    b._is_user_allowed = lambda bridge, user_id: True
    again = AsyncMock()
    b.handle_message = again

    rec = asyncio.run(b._process_incoming("imsg", data, row))

    assert rec["delivered_to_agent"] is True
    assert again.await_count == 1                 # re-dispatched, not dropped
    assert not row.exists()
    assert "dk~K6" in b._dedup_map                # the retry's tail confirms


def test_pending_records_survive_the_ttl_prune(tmp_path):
    """L7: a pending record outlives the confirmed TTL — its row can still
    be retried, so the TTL never evicts it."""
    a = _make_adapter(tmp_path)
    old = time.time() - 10 * 86400
    a._dedup_map = {"pk~row-key": {"ts": old}, "pi~imsg~m9": {"ts": old},
                    "imsg~old~confirmed": {"ts": old}}
    assert a._write_ledger()

    a._record_seen_key("imsg~fresh")

    assert "pk~row-key" in a._dedup_map
    assert "pi~imsg~m9" in a._dedup_map
    assert "imsg~old~confirmed" not in a._dedup_map   # confirmed → TTL applies
    assert "imsg~fresh" in _ledger(a)


def test_pending_records_survive_cap_pressure(tmp_path):
    """L7: under cap pressure the CONFIRMED records are evicted first —
    the oldest pending record stays even when it is the oldest entry."""
    a = _make_adapter(tmp_path)
    now = time.time()
    filled = {f"b~{i}": {"ts": now - i} for i in range(a.DEDUP_CAP)}
    filled["pi~imsg~m10"] = {"ts": now - 10 * 86400}
    a._dedup_map = filled
    assert a._write_ledger()

    a._record_seen_key("b~new")

    assert len(a._dedup_map) == a.DEDUP_CAP
    assert "pi~imsg~m10" in a._dedup_map
    assert "b~new" in a._dedup_map
    assert "b~0" in a._dedup_map                  # newest confirmed kept
    assert "b~4999" not in a._dedup_map           # oldest confirmed evicted


def test_an_evicted_confirmed_record_is_gone_from_disk_too(tmp_path):
    """W2: the cap/TTL prune is part of the same checked write — the file
    and RAM agree after every eviction."""
    a = _make_adapter(tmp_path)
    now = time.time()
    a._dedup_map = {f"b~{i}": {"ts": now - i} for i in range(a.DEDUP_CAP)}
    a._record_seen_key("b~new")
    on_disk = _ledger(a)
    assert set(on_disk) == set(a._dedup_map)
    assert len(on_disk) == a.DEDUP_CAP


def test_a_failed_prune_write_leaves_the_ledger_untouched(tmp_path):
    """W2: a failed ledger write rolls the whole prune back — RAM does not
    drop records the file still holds."""
    a = _make_adapter(tmp_path)
    old = time.time() - 10 * 86400
    a._dedup_map = {"imsg~stale": {"ts": old}}
    assert a._write_ledger()
    _fail_ledger_writes(a, lambda keys: True)

    assert a._record_seen_key("imsg~fresh") is False
    assert sorted(a._dedup_map) == ["imsg~stale"]
    assert sorted(_ledger(a)) == ["imsg~stale"]


# ── L6: the gate drop completes the row's identity bookkeeping ───────


def test_the_gate_drop_completes_the_pending_id_before_the_unlink(tmp_path):
    """§9.4 row 6b: a dropped row promotes its pending dispatched id in
    front of the unlink — a pending id never outlives its dropped row."""
    a = _make_adapter(tmp_path)
    _seed_thread(a)
    a.handle_message = AsyncMock()
    a._dedup_map = {"dk~mirror": {"ts": time.time()},
                    "pi~imsg~m7": {"ts": time.time()}}
    assert a._write_ledger()
    data, row = _row(a, "m7", dedupe_key="mirror")

    rec = asyncio.run(a._process_incoming("imsg", data, row))

    assert rec["drop_reason"] == "dedupe_key_seen"
    assert not row.exists()
    assert "pi~imsg~m7" not in a._dedup_map
    assert "imsg~m7" in a._dedup_map
    assert "imsg~m7" in _ledger(a)
    a.handle_message.assert_not_awaited()


def test_the_duplicate_id_drop_completes_a_pending_id_after_a_restart(tmp_path):
    """The same rule on the wrapper-id gate, across a restart."""
    a = _make_adapter(tmp_path)
    _seed_thread(a)
    a._dedup_map = {"imsg~m8": {"ts": time.time()},
                    "pi~imsg~m8": {"ts": time.time()}}
    assert a._write_ledger()
    data, row = _row(a, "m8")

    b = _restart(a)
    b._load_unified_threads()
    b._is_user_allowed = lambda bridge, uid: True
    handed = AsyncMock()
    b.handle_message = handed
    rec = asyncio.run(b._process_incoming("imsg", data, row))

    assert rec["drop_reason"] == "duplicate_id"
    assert handed.await_count == 0
    assert not row.exists()
    assert "pi~imsg~m8" not in b._dedup_map


def test_a_failed_drop_bookkeeping_keeps_the_row(tmp_path):
    """L6: when the drop's own promotion cannot be written, the row is
    kept — the deterministic drop is retried by the next re-poll."""
    a = _make_adapter(tmp_path)
    _seed_thread(a)
    handed = AsyncMock()
    a.handle_message = handed
    a._dedup_map = {"dk~K9": {"ts": time.time()},
                    "pi~imsg~m9": {"ts": time.time()}}
    assert a._write_ledger()
    _fail_ledger_writes(a, lambda keys: True)
    data, row = _row(a, "m9", dedupe_key="K9")

    rec = asyncio.run(a._process_incoming("imsg", data, row))

    assert rec["drop_reason"] == "dedupe_key_seen"
    assert row.exists()                          # kept for the next re-poll
    assert "pi~imsg~m9" in a._dedup_map          # pending, not confirmed
    assert handed.await_count == 0


# ── N5: cap pressure never evicts the confirmation being written ─────


def test_cap_pressure_never_evicts_the_confirmation_being_written(tmp_path):
    """N5/L6: when pending records already fill DEDUP_CAP, a promotion
    must not write the confirmed key only to evict it in the same cap
    prune. The confirmed result has to be durable in the ledger before
    the row may be unlinked; a fresh adapter must see the duplicate and
    drop it without a second handoff."""
    a = _make_adapter(tmp_path)
    _seed_thread(a)
    a.DEDUP_CAP = 2
    now = time.time()
    a._dedup_map = {"pi~other~1": {"ts": now}, "pi~other~2": {"ts": now}}
    assert a._write_ledger()
    handed = AsyncMock()
    a.handle_message = handed
    data, row = _row(a, "m1")

    asyncio.run(a._poll_all())

    assert handed.await_count == 1
    assert not row.exists()
    on_disk = _ledger(a)
    assert "imsg~m1" in on_disk                   # confirmation is durable
    assert "pi~other~1" in on_disk                # L7: pendings never pruned
    assert "pi~other~2" in on_disk

    b = _restart(a)
    b.DEDUP_CAP = 2
    b._reconcile_registry_sync()
    b._load_unified_threads()
    b._is_user_allowed = lambda bridge, uid: True
    again = AsyncMock()
    b.handle_message = again
    row.write_text(json.dumps(data), encoding="utf-8")
    asyncio.run(b._poll_all())

    assert again.await_count == 0                 # duplicate dropped, no turn
    assert not row.exists()


def test_promotion_at_cap_keeps_pendings_and_the_new_confirmation(tmp_path):
    """N5 direct pin: the promotion returns True only when the confirmed
    key is actually in RAM and on disk."""
    a = _make_adapter(tmp_path)
    a.DEDUP_CAP = 2
    now = time.time()
    a._dedup_map = {"pi~other~1": {"ts": now}, "pi~other~2": {"ts": now},
                    "pi~imsg~m1": {"ts": now}}
    assert a._write_ledger()

    assert a._promote_dispatched_id("imsg~m1") is True

    on_disk = _ledger(a)
    assert "imsg~m1" in on_disk
    assert "imsg~m1" in a._dedup_map
    assert "pi~other~1" in on_disk and "pi~other~2" in on_disk
