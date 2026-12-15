"""PR 9 regression targets. Copy into tests/ of hermes-bridge-adapter.
Expected to FAIL on 3a9bcb3. No live bridge or network required.
"""
import asyncio
import json
import sys
from pathlib import Path
from unittest.mock import AsyncMock
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "tests"), str(ROOT / "wrappers")]
import test_funnel as f
import test_journal as j
from test_funnel import _register_platform
from adapter.state import _validate_unified_state, StateCorrupt
from hermes_bridge_sdk.a2a_digest import A2aDigest, _fresh_peer_state, _peer_state_ok
from hermes_bridge_sdk.node_cli import resolve_node_cli


@pytest.fixture
def a(tmp_path):
    obj = f._make_adapter(tmp_path)
    obj.handle_message = AsyncMock()
    return obj


def process(a, pair):
    return asyncio.run(a._process_incoming("imsg", *pair))


def test_f01_opaque_local_id(a):
    f._seed_thread(a)
    process(a, f._row(a, "part~1"))
    mid = a._adaptive_state("team")["buffer"][0]["mid"]
    assert mid == "imsg~part~1"
    assert mid in a._dedup_map and "pi~" + mid not in a._dedup_map


@pytest.mark.parametrize("allowed", [True, False])
def test_f02_command_confirm(a, allowed):
    f._seed_thread(a)
    a._is_user_allowed = lambda *args: allowed
    a._send_reply = AsyncMock()
    a._promote_dedupe_key = lambda key: False
    pair = f._row(a, "cmd", "/unified help", dedupe_key="K")
    try:
        process(a, pair)
    except RuntimeError:
        pass
    # an allowed command stays (confirmation failed); a refused one is
    # consumed WITHOUT its dedupe key ever being confirmed (F02 poisoning)
    assert pair[1].exists() == allowed, a._dedup_map
    assert "dk~K" not in a._dedup_map


def test_f03_unreadable_state(a):
    f._seed_thread(a)
    a._unified_path().write_text("{broken")
    a._load_unified_threads()
    assert a._unified_state_unreadable
    pair = f._row(a, "m")
    asyncio.run(a._poll_all())
    assert (a.handle_message.await_count, pair[1].exists()) == (0, True)


def test_f04_same_transaction_eviction(a):
    f._seed_thread(a, mode="participant")
    a.DEDUP_CAP = 2
    for key in ["p1", "p2"]:
        a._record_dedupe_key(key)
    pair = f._row(a, "m", dedupe_key="K")
    process(a, pair)
    disk = json.loads(a._dedup_map_path().read_text())
    assert pair[1].exists() or {"dk~K", "imsg~m"} <= disk.keys(), disk


@pytest.mark.parametrize("raw", ["{broken", '{"imsg~m":{"ts":"bad"}}'])
def test_f05_corrupt_ledger(a, raw):
    path = a._dedup_map_path()
    path.write_text(raw)
    a._load_dedup_map()
    a._record_dispatched_id("imsg", "other")
    assert path.read_text() == raw


def test_f06_migration_after_failed_replay(a):
    f._seed_thread(a, buffer=[f._entry("legacy", ts=1.)])
    a._journal_flush("team", [f._entry("other", ts=2., euid="E")], 25., "imsg")
    a = j._restart_adapter(a._bridge_dir.parent)
    real = a._atomic_write_json
    a._atomic_write_json = lambda p, d: False if p.name == "unified_threads.json" else real(p, d)
    a._load_unified_threads()
    a._atomic_write_json = real
    a._resolution_sweep()
    entries = json.loads(a._unified_path().read_text())["team"]["_adaptive"]["buffer"]
    assert sorted(e["text"] for e in entries) == ["legacy", "other"]


def quarantine(a, keep_source=False):
    legacy = j._entry("same", ts=1.)
    f._seed_thread(a, buffer=[dict(legacy)])
    bid = a._journal_flush("team", [dict(legacy)], 25., "imsg")
    if keep_source:
        # Restore the snapshot from just before retiring the source batch.
        path = a._bridge_dir / "unified_flush_journal.json"
        snapshot = path.read_bytes()
        a._load_unified_threads()
        path.write_bytes(snapshot)
        return a._journal_quarantine_records()[0]["qid"]
    a._load_unified_threads()
    return a._journal_quarantine_records()[0]["qid"]


def test_f07_decision_with_source(a):
    qid = quarantine(a, True)
    assert a._journal_quarantine_decide(qid, "deliver")
    a._load_unified_threads()
    assert not a._journal_quarantine_records()
    assert len(a._adaptive_state("team")["buffer"]) == 2


def test_f08_consumed_before_retirement(a, tmp_path):
    qid = quarantine(a)
    assert a._journal_quarantine_decide(qid, "deliver")
    real = a._atomic_write_json
    a._atomic_write_json = lambda p, d: False if "quarantine" in p.name else real(p, d)
    a._load_unified_threads()
    st = a._adaptive_state("team")
    st.update(state="digesting", digest_until=1., cooldown_until=0.)
    asyncio.run(a._flush_due_silent_digests())
    a._atomic_write_json = real
    b = j._restart_adapter(tmp_path)
    b._load_unified_threads()
    entries = b._adaptive_state("team")["buffer"]
    assert not (a.handle_message.await_count and entries), entries
    if not a.handle_message.await_count:
        assert len(entries) == 2


def test_f09_denied_protocol_sender(a):
    f._seed_thread(a, mode="protokoll")
    a._unified_threads["team"]["protokoll"] = {"open": True, "messages": []}
    del a._is_user_allowed  # remove the seed helper's allow-all stub
    assert not a._is_user_allowed("imsg", "imsg~denied")
    process(a, f._row(a, "m", sender="denied"))
    assert not a._unified_threads["team"]["protokoll"]["messages"]


def test_f10_relay_retry(a):
    f._seed_thread(a)
    a._unified_threads["team"]["members"]["talk:x"] = {"bridge":"talk", "chat_id":"x"}
    real_write = a._write_outbox
    a._write_outbox = AsyncMock(side_effect=real_write)
    pair = f._row(a, "m")
    real = a._save_unified_threads
    a._save_unified_threads = lambda: False
    with pytest.raises(RuntimeError, match="persist"):
        process(a, pair)
    a._save_unified_threads = real
    process(a, pair)
    assert a._write_outbox.await_count == 1, a._write_outbox.await_args_list


def test_f11_failed_turn_count(a):
    f._seed_thread(a, mode="participant")
    a.handle_message = AsyncMock(side_effect=RuntimeError("test failure"))
    with pytest.raises(RuntimeError, match="test failure"):
        process(a, f._row(a, "m"))
    disk = json.loads(a._unified_path().read_text())
    assert not [e for e in disk["team"]["_adaptive"]["buffer"] if e.get("dispatched")]


def test_f12_conflicting_decision(a):
    qid = quarantine(a)
    assert a._journal_quarantine_decide(qid, "adopt_as_duplicate")
    assert a._journal_quarantine_decide(qid, "adopt_as_duplicate")
    assert not a._journal_quarantine_decide(qid, "deliver")


@pytest.mark.parametrize("key", ["state", "buffer"])
def test_f13_explicit_null(key):
    with pytest.raises(StateCorrupt):
        _validate_unified_state({"team":{"_adaptive":{key:None}}})


def test_f14_closed_protocol(a, tmp_path):
    f._seed_thread(a)
    a._unified_threads["team"]["created_by"] = "u1"
    assert "opened" in a._cmd_unified_protokoll_open("imsg", {"sender":"u1"}, "team")
    assert "closed" in a._cmd_unified_protokoll_close("imsg", {"sender":"u1"}, "team")
    b = j._restart_adapter(tmp_path)
    b._load_unified_threads()
    assert not b._unified_state_unreadable and "team" in b._unified_threads
    _validate_unified_state({"team":{"mode":"participant", "protokoll":None}})


def test_f14_invalid_messages():
    with pytest.raises(StateCorrupt):
        _validate_unified_state({"team":{"protokoll":{"messages":None}}})


def test_f15_sequential_legacy_ids(tmp_path):
    path = tmp_path / "a2a_pending_bundles.json"
    ids = []
    pending = []
    for key in ["a:b", "a_b"]:
        pending.append({"id":key, "peer":"P", "text":"same"})
        path.write_text(json.dumps(pending))
        engine = A2aDigest(tmp_path)
        rows = engine.take_legacy_pending()
        row = next(r for r in rows if r["id"] == key)
        result = engine.write_legacy_bundle(row)
        ids.append(json.loads(result.read_text())["id"])
    assert len(set(ids)) == 2, ids


def emission(engine, text):
    engine._record_emission("P", [{"sender":"P", "text":text, "ts":1.}], "B", "direct")


def test_f16_empty_text(tmp_path, monkeypatch):
    monkeypatch.setenv("A2A_BURST_CAP", "1")
    monkeypatch.setenv("A2A_SERIE_GAP", "20")
    monkeypatch.delenv("A2A_DIGEST_ALLOWLIST", raising=False)
    engine = A2aDigest(tmp_path)
    assert engine.note("P", "P", "start", msg_id="m1") == "dispatch"
    assert engine.note("P", "P", "", msg_id="m2") == "flush"
    assert engine._read_emissions()[0]["entries"][0]["text"] == ""


def test_f17_bad_state_preserve_emissions(tmp_path):
    engine = A2aDigest(tmp_path)
    emission(engine, "only copy")
    ledger = engine._emissions_path()
    before = ledger.read_bytes()
    engine._state_file().write_text("{broken")
    A2aDigest(tmp_path)._reconcile_emissions()
    assert ledger.exists() and ledger.read_bytes() == before


def test_f18_sweep_continues(a):
    for name in ("first", "second"):
        j._seed_silent_due(a, name)
    a._dispatch_silent_digest = AsyncMock(side_effect=[RuntimeError("first"), True])
    asyncio.run(a._flush_due_silent_digests())
    assert [c.args[0] for c in a._dispatch_silent_digest.await_args_list] == ["first","second"]
    assert a._adaptive_state("first")["buffer"]


def test_f19_orphan_routing(a):
    a._journal_flush("team", [j._entry("SOLE")], 25., "imsg")
    a._load_unified_threads()
    thread = a._unified_threads["team"]
    assert thread["_adaptive"]["buffer"][0]["text"] == "SOLE"
    # Diagnostic for the original dead end. For an admin-only recovery
    # design replace this branch with a privileged restore + denial test.
    if not thread.get("members"):
        result = a._cmd_unified_create("imsg", {"sender":"u1", "chat":{"id":"tc"}}, "team")
        assert a._unified_threads["team"].get("members"), result
    assert a._unified_threads["team"]["_adaptive"]["buffer"][0]["text"] == "SOLE"


def test_f20_unknown_peer_state():
    st = _fresh_peer_state()
    st["state"] = "broken"
    assert not _peer_state_ok(st)


@pytest.mark.parametrize("cli", ["iowap-cli","./bin/iowap-cli","~/bin/iowap-cli"])
def test_f21_node_cli(cli, tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    path = tmp_path / "node.yaml"
    path.write_text("node_cli_path: " + cli + "\n")
    assert resolve_node_cli(env={}, node_yaml=path) == (cli.replace("~", str(tmp_path)), "node_yaml")

def test_extra_utf8_bad_row_does_not_starve_queue(a):
    import os
    f._seed_thread(a, mode="participant")
    _, good = f._row(a, "valid")
    bad = good.with_name("invalid.json")
    bad.write_bytes(bytes([255]))
    os.utime(bad, (1, 1))
    for _ in range(a.PARSE_FAILURE_LIMIT):
        asyncio.run(a._poll_all())
    assert a.handle_message.await_count == 1 and not good.exists()
    assert bad.with_suffix(".json.corrupt").read_bytes() == bytes([255])
