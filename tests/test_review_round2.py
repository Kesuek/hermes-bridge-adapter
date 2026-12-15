"""Regressions from the independent review round after the first fix wave.

Each test pins one verified finding (F17/F05/F01/F09/F08/F03/F19/F21/F02/
F10/F11 of the second review pass on the fix round).
"""
import asyncio
import json
import sys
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
from hermes_bridge_sdk.node_cli import resolve_node_cli


@pytest.fixture
def a(tmp_path):
    obj = f._make_adapter(tmp_path)
    obj.handle_message = AsyncMock()
    return obj


def process(a, pair):
    return asyncio.run(a._process_incoming("imsg", *pair))


# ── F01: legacy bare local id must not suppress a tilde-carrying id ──

def test_r2_f01_tilde_local_id_not_suppressed_by_legacy(a):
    f._seed_thread(a, buffer=[f._entry("old", ts=1., mid="imsg~1")])
    st = a._adaptive_state("team")
    # raw id ``part~1`` must NOT match the legacy local id ``1``
    assert not a._buffered_mid_evidence(st, "imsg~part~1", "team", "imsg")
    # the same local id still matches its own entry
    assert a._buffered_mid_evidence(st, "imsg~1", "team", "imsg")


# ── F03: a failed replay keeps the ingress closed ──

def test_r2_f03_failed_replay_blocks_ingress(a):
    f._seed_thread(a, buffer=[f._entry("legacy", ts=1.)])
    a._journal_flush("team", [f._entry("other", ts=2., euid="E")], 25., "imsg")
    a = j._restart_adapter(a._bridge_dir.parent)
    real = a._atomic_write_json
    a._atomic_write_json = (
        lambda p, d: False if p.name == "unified_threads.json" else real(p, d))
    a._load_unified_threads()
    a._atomic_write_json = real
    assert a._unified_replay_failed
    a.handle_message = AsyncMock()
    pair = f._row(a, "m")
    asyncio.run(a._poll_all())
    assert (a.handle_message.await_count, pair[1].exists()) == (0, True)


# ── F09: no relay mirror for an unauthorized sender ──

def test_r2_f09_relay_requires_authorization(a):
    f._seed_thread(a, mode="silent")
    a._relay_to_other_members = AsyncMock(return_value=False)
    a._is_user_allowed = lambda bridge, uid: False
    process(a, f._row(a, "m"))
    assert a._relay_to_other_members.await_count == 0
    a._is_user_allowed = lambda bridge, uid: True
    process(a, f._row(a, "m2"))
    assert a._relay_to_other_members.await_count == 1


# ── F08: corrupt quarantine store blocks the entry-driven flush path ──

def test_r2_f08_entry_flush_blocked_when_quarantine_corrupt(a):
    f._seed_thread(a)
    store = a._journal_quarantine()
    p = store.path()
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text("{broken", encoding="utf-8")
    with pytest.raises(RuntimeError):
        process(a, f._row(a, "m"))


# ── F17: emissions ledger + missing state file = unknown, keep bytes ──

def test_r2_f17_missing_state_keeps_ledger(tmp_path):
    engine = A2aDigest(tmp_path)
    engine._record_emission(
        "P", [{"sender": "P", "text": "only copy", "ts": 1.}], "B", "direct")
    ledger = engine._emissions_path()
    before = ledger.read_bytes()
    assert not engine._state_file().exists()
    blocked, queued = A2aDigest(tmp_path)._reconcile_emissions()
    assert ledger.exists() and ledger.read_bytes() == before
    assert queued or blocked


# ── F19: failed adoption persist rolls the RAM membership back ──

def test_r2_f19_failed_adoption_rolls_back(a):
    a._journal_flush("team", [j._entry("SOLE")], 25., "imsg")
    a._load_unified_threads()
    assert not a._unified_threads["team"].get("members")
    real = a._atomic_write_json
    a._atomic_write_json = (
        lambda p, d: False if p.name == "unified_threads.json" else real(p, d))
    result = a._cmd_unified_create(
        "imsg", {"sender": "u1", "chat": {"id": "tc"}}, "team")
    a._atomic_write_json = real
    assert "Failed" in result
    assert not a._unified_threads["team"].get("members")


# ── F21: YAML scalar types / trailing junk are not executable paths ──

@pytest.mark.parametrize("doc", [
    "node_cli_path: null\n",
    "node_cli_path: true\n",
    "node_cli_path: ~\n",
    'node_cli_path: "/ok" junk\n',
    "node_cli_path: 'x' trailing\n",
])
def test_r2_f21_yaml_scalar_not_a_path(tmp_path, doc):
    path = tmp_path / "node.yaml"
    path.write_text(doc, encoding="utf-8")
    value, source = resolve_node_cli(env={}, node_yaml=path)
    assert value not in {"null", "true", "~", "/ok", "x"}
    assert source != "node_yaml"


def test_r2_f21_yaml_comment_after_quote_ok(tmp_path):
    path = tmp_path / "node.yaml"
    path.write_text('node_cli_path: "/opt/iowap"  # comment\n')
    assert resolve_node_cli(env={}, node_yaml=path) == (
        "/opt/iowap", "node_yaml")


# ── F02: executed command is not re-executed on retry (no duplicate) ──

def test_r2_f02_executed_command_not_repeated(a):
    f._seed_thread(a)
    a._send_reply = AsyncMock()
    real_promote = a._promote_dedupe_key
    a._promote_dedupe_key = lambda key: False
    pair = f._row(a, "cmd", "/unified help", dedupe_key="K")
    try:
        process(a, pair)
    except RuntimeError:
        pass
    calls = a._send_reply.await_count
    assert calls >= 1, "the handler must have run on the first attempt"
    assert a._command_executed("K")
    a._promote_dedupe_key = real_promote
    try:
        process(a, pair)
    except Exception:
        pass
    assert a._send_reply.await_count == calls, "retry must only confirm"


def test_r2_f02_denied_command_does_not_confirm_key(a):
    f._seed_thread(a)
    a._is_user_allowed = lambda bridge, uid: False
    pair = f._row(a, "cmd", "/unified help", dedupe_key="K")
    try:
        process(a, pair)
    except Exception:
        pass
    assert "dk~K" not in a._dedup_map
    assert "pk~K" not in a._dedup_map


# ── F10: relay reports an outbox failure instead of swallowing it ──

def test_r2_f10_relay_reports_outbox_failure(a):
    f._seed_thread(a)
    a._unified_threads["team"]["members"]["a2a:tc2"] = {
        "bridge": "a2a", "chat_id": "other", "user_id": "u2"}
    real_write = a._write_outbox
    a._write_outbox = AsyncMock(side_effect=lambda *ar, **kw: {
        "target": kw.get("target")})
    failed = asyncio.run(a._relay_to_other_members(
        "team", "imsg", "U1", "hi", progress_key="p"))
    assert failed is True
    a._write_outbox = AsyncMock(side_effect=real_write)
    failed = asyncio.run(a._relay_to_other_members(
        "team", "imsg", "U1", "hi", progress_key="p"))
    assert failed is False


# ── F11: a failed dispatch-undo is retried before the next attempt ──

def test_r2_f11_pending_undo_is_retried(a):
    f._seed_thread(a, buffer=[f._entry(
        "x", ts=1., euid="E1", dispatched=True)])
    a._pending_dispatch_undos = [("team", "E1")]
    a._retry_pending_dispatch_undos()
    assert a._pending_dispatch_undos == []
    assert not a._adaptive_state("team")["buffer"]
