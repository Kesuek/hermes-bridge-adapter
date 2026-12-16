"""Regressions from the third independent review round (fixes on top of 0bf864f).

Each test pins the FIXED behavior for one fault probe the reviewer reproduced
(command marker prune, corrupt-journal gate, id-less undo, reply failure,
a2a missing state with foreign peers, unkeyed command identity, durable undo,
YAML numeric/comment strictness).
"""
import asyncio
import json
import os
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "tests"), str(ROOT / "wrappers")]
import test_funnel as f
import test_journal as j
from test_funnel import _register_platform
from hermes_bridge_sdk.a2a_digest import A2aDigest
from hermes_bridge_sdk.node_cli import _parse_node_yaml_cli


@pytest.fixture
def a(tmp_path):
    obj = f._make_adapter(tmp_path)
    f._seed_thread(obj)
    obj.handle_message = AsyncMock()
    return obj


def run(a, pair):
    return asyncio.run(a._process_incoming("imsg", *pair))


def test_r3_f02_marker_survives_ledger_prune(a):
    a._send_reply = AsyncMock()
    a.DEDUP_CAP = 1
    real = a._promote_dedupe_key
    a._promote_dedupe_key = lambda k: False
    pair = f._row(a, "cmd", "/unified help", dedupe_key="K")
    with pytest.raises(RuntimeError):
        run(a, pair)
    assert a._send_reply.await_count == 1 and a._command_executed("K")
    a._record_seen_key("unrelated")
    assert a._command_executed("K"), "cx~ marker must survive cap/TTL prune"
    a._promote_dedupe_key = real
    run(a, pair)
    assert a._send_reply.await_count == 1, "retry must not repeat the effect"


def test_r3_f03_corrupt_journal_keeps_gate(a):
    p = a._flush_journal_path()
    p.write_text("{broken", encoding="utf-8")
    assert a._replay_flush_journal() is False
    assert a._unified_replay_failed
    asyncio.run(a._flush_due_silent_digests())
    assert a._unified_replay_failed is True
    assert p.read_text(encoding="utf-8") == "{broken"
    a._send_reply = AsyncMock()
    pair = f._row(a, "cmd2", "/unified help")
    with pytest.raises(RuntimeError):
        run(a, pair)
    assert a._send_reply.await_count == 0


def test_r3_f11_idless_undo_not_double_counted(a):
    f._seed_thread(a, mode="participant")
    a.handle_message = AsyncMock(side_effect=RuntimeError("gateway"))
    pair = f._row(a, "idless", "example")
    pair[0].pop("id")
    pair[1].write_text(json.dumps(pair[0]), encoding="utf-8")
    for _ in range(2):
        with pytest.raises(RuntimeError):
            run(a, pair)
    buf = a._adaptive_state("team")["buffer"]
    assert len([e for e in buf if e.get("dispatched")]) == 0, buf


def test_r3_command_reply_failure_not_acked(a):
    a._write_outbox = AsyncMock(return_value=SimpleNamespace(success=False))
    pair = f._row(a, "reply", "/unified help")
    with pytest.raises(RuntimeError):
        run(a, pair)
    assert pair[1].exists()
    assert not any(str(k).startswith("cx~") for k in a._dedup_map)


def _missing_state_engine(tmp_path):
    engine = A2aDigest(tmp_path)
    engine._record_emission(
        "P", [{"sender": "P", "text": "only copy", "ts": 1.}], "B", "direct")
    ledger = engine._emissions_path()
    return engine, ledger, ledger.read_bytes()


def test_r3_f17_missing_state_with_foreign_peer(tmp_path):
    engine, ledger, before = _missing_state_engine(tmp_path)
    (tmp_path / "a2a_digest_states.json").write_text(
        json.dumps({"other": {"last_inbound_ts": 1.0}}), encoding="utf-8")
    blocked, queued = engine._reconcile_emissions()
    assert ledger.read_bytes() == before and blocked


def test_r3_f17_missing_state_with_ram_peer(tmp_path):
    engine, ledger, before = _missing_state_engine(tmp_path)
    engine.state("unrelated")
    assert not engine._state_file().exists()
    blocked, queued = engine._reconcile_emissions()
    assert ledger.read_bytes() == before and blocked


def test_r3_unkeyed_commands_both_run(a):
    a._send_reply = AsyncMock()
    first = f._row(a, "same", "/unified help")
    first[0].pop("id")
    first[1].write_text(json.dumps(first[0]), encoding="utf-8")
    os.utime(first[1], (1000, 1000))
    run(a, first)
    assert a._send_reply.await_count == 1
    second = f._row(a, "same", "/unified help")
    second[0].pop("id")
    second[1].write_text(json.dumps(second[0]), encoding="utf-8")
    os.utime(second[1], (2000, 2000))
    run(a, second)
    assert a._send_reply.await_count == 2
    assert not second[1].exists()


def test_r3_f11_restart_keeps_undo(a):
    f._seed_thread(a, mode="participant")
    real = a._save_unified_threads
    calls = []

    def save():
        calls.append(1)
        return False if len(calls) == 2 else real()

    a._save_unified_threads = save
    a.handle_message = AsyncMock(side_effect=RuntimeError("gateway"))
    pair = f._row(a, "restart", "example")
    with pytest.raises(RuntimeError):
        run(a, pair)
    b = j._restart_adapter(a._bridge_dir.parent)
    b._load_unified_threads()
    b._is_user_allowed = lambda *args: True
    b.handle_message = AsyncMock(side_effect=RuntimeError("gateway"))
    with pytest.raises(RuntimeError):
        run(b, pair)
    buf = b._adaptive_state("team")["buffer"]
    assert len([e for e in buf if e.get("dispatched")]) == 0, buf


def test_r3_yaml_numeric_and_comment_strict():
    assert _parse_node_yaml_cli("node_cli_path: 123") == ""
    assert _parse_node_yaml_cli('node_cli_path: "/ok"#comment') == ""
    assert _parse_node_yaml_cli('node_cli_path: "/ok" # comment') == "/ok"


# ── F10: the relay outbox hand-off is idempotent per logical target ──


def _relay_adapter(a, members=("a2a:other",)):
    for spec in members:
        bridge, chat = spec.split(":", 1)
        a._unified_threads["team"]["members"][spec] = {
            "bridge": bridge, "chat_id": chat, "user_id": "u2"}
    return a


def _outbox_files(a, bridge):
    d = a._bridge_dir / "outbox" / bridge
    return sorted(d.glob("*.json")) if d.exists() else []


def test_r3_f10_progress_note_failure_keeps_one_outbox_row(a):
    _relay_adapter(a)
    a._relay_progress_note = lambda *x: False
    outcomes = [
        asyncio.run(a._relay_to_other_members(
            "team", "imsg", "U", "hi", dedupe_key="stable", progress_key="p"))
        for _ in range(2)
    ]
    # a failed progress note is reported as relay_failed (row retry) while
    # the deterministic entry keeps the hand-off at exactly one copy
    assert outcomes == [True, True]
    files = _outbox_files(a, "a2a")
    assert len(files) == 1, [p.name for p in files]
    row = json.loads(files[0].read_text(encoding="utf-8"))
    assert row["metadata"]["dedupe_key"] == "stable"


def test_r3_f10_progress_note_failure_is_reported_key_stable(a):
    _relay_adapter(a)
    a._write_outbox = AsyncMock(return_value=SimpleNamespace(success=True))
    a._relay_progress_note = lambda *x: False
    outcomes = [
        asyncio.run(a._relay_to_other_members(
            "team", "imsg", "U", "hi", progress_key="p"))
        for _ in range(2)
    ]
    # first attempt reports the failed note; the retry sees the durable
    # created record and does not re-issue the outbox write
    assert outcomes == [True, False]
    keys = {
        c.kwargs.get("idempotency_key")
        for c in a._write_outbox.await_args_list
    }
    assert len(keys) == 1 and None not in keys, keys


def test_r3_f10_crash_between_outbox_and_note_one_row(a):
    _relay_adapter(a)
    a._relay_progress_note = lambda *x: False
    asyncio.run(a._relay_to_other_members(
        "team", "imsg", "U", "hi", dedupe_key="stable", progress_key="p"))
    assert len(_outbox_files(a, "a2a")) == 1
    # Restart: fresh adapter over the same bridge dir; the progress note
    # never landed, so the row retry re-enters the relay.
    b = j._restart_adapter(a._bridge_dir.parent)
    b._load_unified_threads()
    b._relay_progress_note = lambda *x: False
    _relay_adapter(b)
    asyncio.run(b._relay_to_other_members(
        "team", "imsg", "U", "hi", dedupe_key="stable", progress_key="p"))
    assert len(_outbox_files(a, "a2a")) == 1


def test_r3_f10_distinct_messages_same_text_two_rows(a):
    f._seed_thread(a, mode="participant")
    _relay_adapter(a)
    a.handle_message = AsyncMock()
    for mid in ("m1", "m2"):
        run(a, f._row(a, mid, "same text"))
    files = _outbox_files(a, "a2a")
    assert len(files) == 2, [p.name for p in files]


def test_r3_f10_two_targets_one_row_each(a):
    _relay_adapter(a, ("talk:other", "a2a:other"))
    a._relay_progress_note = lambda *x: False
    for _ in range(2):
        failed = asyncio.run(a._relay_to_other_members(
            "team", "imsg", "U", "hi", dedupe_key="stable", progress_key="p"))
        # the persistently failing note keeps the relay reported as failed
        assert failed is True
    assert len(_outbox_files(a, "talk")) == 1
    assert len(_outbox_files(a, "a2a")) == 1


def test_r3_f10_plain_reply_and_command_do_not_collide_with_relay(a):
    _relay_adapter(a)
    if "a2a" not in a._bridges:
        a._bridges.append("a2a")
    a._relay_progress_note = lambda *x: False
    asyncio.run(a._relay_to_other_members(
        "team", "imsg", "U", "hi", dedupe_key="stable", progress_key="p"))
    asyncio.run(a._write_outbox("a2a", "a2a~other", text="[U] hi"))
    asyncio.run(a._send_reply("a2a", {"chat": {"id": "other"}}, "[U] hi"))
    files = _outbox_files(a, "a2a")
    assert len(files) == 3, [p.name for p in files]
    assert len({p.name for p in files}) == 3
    relay_names = [
        p.name for p in files
        if "dedupe_key" in json.loads(p.read_text(encoding="utf-8"))["metadata"]
    ]
    assert len(relay_names) == 1 and relay_names[0].startswith("relay-")
    for p in files:
        if p.name != relay_names[0]:
            assert not p.name.startswith("relay-")
