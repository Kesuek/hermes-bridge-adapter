"""Stage D flow tests: fan-out, cron lifecycle, buffer lane, send targets."""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from adapter import BridgeAdapter  # noqa: E402
from adapter.commands import parse  # noqa: E402
from adapter.standalone import Standalone  # noqa: E402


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


def _make_adapter(tmp_path, extra=None):
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir(parents=True, exist_ok=True)
    base = {"bridge_dir": str(bridge_dir), "allow_all": "true"}
    base.update(extra or {})
    a = BridgeAdapter(PlatformConfig(enabled=True, extra=base))
    return a, bridge_dir


def _register(bridge_dir, name, target_format):
    reg = bridge_dir / "registry"
    reg.mkdir(parents=True, exist_ok=True)
    (reg / f"{name}.yaml").write_text(
        f"name: {name}\ntarget_format: [{target_format}]\n", encoding="utf-8")


def _outbox_files(bridge_dir, bridge="imsg", containing=None):
    d = bridge_dir / "outbox" / bridge
    files = sorted(d.glob("*.json")) if d.exists() else []
    if containing is None:
        return files
    return [f for f in files
            if containing in json.loads(f.read_text("utf-8"))["text"]]


def _seed_unified_via_adapter(bridge_dir, name, args_tail=()):
    from adapter import BridgeAdapter
    from gateway.config import PlatformConfig

    a = BridgeAdapter(PlatformConfig(
        enabled=True,
        extra={"bridge_dir": str(bridge_dir), "allow_all": "true"}))
    a._reconcile_registry_sync()
    data = {"sender": "cron", "chat": {"id": "cron", "type": "direct"},
            "_system_origin": True}
    return asyncio.run(a._run_create("cron", data, [name, *args_tail]))


# ── /unified create leaves LLM optional ─────────────────────────────

def test_create_thread_has_no_llm_member(tmp_path):
    a, _ = _make_adapter(tmp_path)
    a._cmd_unified_create(
        "imsg", {"sender": "alex", "chat": {"id": "u1"}}, "team")
    members = a._unified_threads["team"]["members"]
    assert members
    assert all(m.get("bridge") != "llm" for m in members.values())
    assert "llm:llm" not in members


def test_create_accepts_explicit_member_addresses(tmp_path):
    a, bridge_dir = _make_adapter(tmp_path)
    _register(bridge_dir, "imsg", "email")
    a._reconcile_registry_sync()
    result = a._cmd_unified_create(
        "", {"sender": "cron", "_system_origin": True,
             "chat": {"id": "cron"}},
        "team", members=("imsg~alice@example.com", "llm"))
    members = a._unified_threads["team"]["members"]
    assert "imsg:alice@example.com" in members
    assert "llm:llm" in members
    assert "Added" in result
    assert len(members) == 2  # system origin is not added as sender


# ── fan-out: sender excluded, bad member does not block others ──────

def test_fanout_excludes_sender_and_skips_bad_copy(tmp_path):
    a, bridge_dir = _make_adapter(tmp_path)
    a._unified_threads["team"] = {
        "name": "team", "mode": "participant",
        "members": {
            "imsg:u1": {"bridge": "imsg", "chat_id": "u1", "user_id": "u1"},
            "talk:t1": {"bridge": "talk", "chat_id": "t1", "user_id": "u2"},
            "bad:x": {"bridge": "", "chat_id": "x", "user_id": "x"},
        },
    }
    failed = asyncio.run(a._relay_to_other_members(
        "team", "imsg", "Alex", "hello", sender_identity="imsg~u1"))
    assert failed is False
    assert len(_outbox_files(bridge_dir, "imsg")) == 0  # sender excluded
    talk = _outbox_files(bridge_dir, "talk")
    assert len(talk) == 1
    assert json.loads(talk[0].read_text("utf-8"))["text"] == "imsg~u1 wrote: hello"


def test_unified_outbound_copies_run_in_parallel(tmp_path):
    a, _ = _make_adapter(tmp_path)
    a._unified_threads["team"] = {
        "name": "team", "mode": "participant",
        "members": {
            "imsg:u1": {"bridge": "imsg", "chat_id": "u1", "user_id": "u1"},
            "talk:t1": {"bridge": "talk", "chat_id": "t1", "user_id": "u2"},
        },
    }
    started = set()
    both = asyncio.Event()

    async def barrier(bridge, target, *args, **kwargs):
        started.add((bridge, target))
        if len(started) >= 2:
            both.set()
        try:
            await asyncio.wait_for(both.wait(), 1.0)
        except asyncio.TimeoutError:
            raise AssertionError("fan-out copies did not run in parallel")
        return SimpleNamespace(success=True, message_id="m")

    a._write_outbox = barrier
    result = asyncio.run(a.send("unified~team", "hello"))
    assert result.success is True
    assert len(started) == 2


# ── Cron 4-phase lifecycle ──────────────────────────────────────────

def test_cron_team_lifecycle_four_phases(tmp_path):
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    _register(bridge_dir, "imsg", "email")
    _register(bridge_dir, "talk", "chat_id")

    # Phase 1: one-time setup through the adapter command path creates the
    # thread with one member (cron ingress itself refuses commands)
    setup = _seed_unified_via_adapter(
        bridge_dir, "team", ["imsg~alice@example.com"])
    assert "Created unified thread 'team'." in setup
    state = json.loads(
        (bridge_dir / "unified_threads.json").read_text("utf-8"))
    assert set(state["team"]["members"]) == {"imsg:alice@example.com"}

    # Phase 2: cron message to unified~team -> exactly one copy (imsg)
    send1 = asyncio.run(Standalone(bridge_dir).deliver(
        "unified~team", "first cron run"))
    assert send1.get("success") is True and send1.get("delivered") == 1
    assert len(_outbox_files(bridge_dir, "imsg", "first cron run")) == 1
    assert len(_outbox_files(bridge_dir, "talk", "first cron run")) == 0

    # Phase 3: a second bridge user joins the thread via /unified join
    from gateway.config import PlatformConfig

    a = BridgeAdapter(PlatformConfig(
        enabled=True,
        extra={"bridge_dir": str(bridge_dir), "allow_all": "true"}))
    a._reconcile_registry_sync()
    a._load_unified_threads()
    a.handle_message = AsyncMock()
    row = bridge_dir / "inbox" / "talk" / "join.json"
    row.parent.mkdir(parents=True, exist_ok=True)
    row.write_text("{}", encoding="utf-8")
    asyncio.run(a._process_incoming(
        "talk",
        {"id": "j1", "sender": "anja",
         "text": "/unified join team",
         "chat": {"id": "t1", "type": "direct"}},
        row,
    ))
    state = json.loads(
        (bridge_dir / "unified_threads.json").read_text("utf-8"))
    assert "talk:t1" in state["team"]["members"]

    # Phase 4: next cron run fans out to both members
    send2 = asyncio.run(Standalone(bridge_dir).deliver(
        "unified~team", "second cron run"))
    assert send2.get("success") is True and send2.get("delivered") == 2
    assert len(_outbox_files(bridge_dir, "imsg", "second cron run")) == 1
    assert len(_outbox_files(bridge_dir, "talk", "second cron run")) == 1


def test_cron_to_llm_target_fails_closed(tmp_path):
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    res = asyncio.run(Standalone(bridge_dir).deliver("llm", "hello"))
    assert res.get("success") is not True
    assert "fail-closed" in res.get("error", "").lower()


# ── buffer lives only on the LLM path ───────────────────────────────

def test_buffer_only_on_llm_path(tmp_path):
    a, bridge_dir = _make_adapter(tmp_path, {
        "bridge_imsg_buffer_threshold_30": "1",
    })
    _register(bridge_dir, "imsg", "chat_id")
    a._reconcile_registry_sync()
    a.handle_message = AsyncMock()
    row = bridge_dir / "inbox" / "imsg" / "m.json"
    row.parent.mkdir(parents=True, exist_ok=True)
    row.write_text("{}", encoding="utf-8")

    first = asyncio.run(a._process_incoming(
        "imsg",
        {"id": "m1", "sender": "u1", "text": "hello llm",
         "chat": {"id": "c1", "type": "direct"}},
        row,
    ))
    assert first["delivered_to_agent"] is True
    receipt = asyncio.run(a._process_incoming(
        "imsg",
        {"id": "m2", "sender": "u1", "text": "second llm message",
         "chat": {"id": "c1", "type": "direct"}},
        row,
    ))
    assert receipt["drop_reason"] == "adaptive_frequency_buffered"
    assert a.handle_message.await_count == 1
    dm = a._unified_threads["llm~imsg~c1"]
    assert dm["_adaptive"]["buffer"]

    # a message addressed to a USER is delivered directly, never buffered
    before = list(dm["_adaptive"]["buffer"])
    result = asyncio.run(a.send("imsg~c1", "to user"))
    assert result.success is True
    assert len(_outbox_files(bridge_dir, "imsg", "to user")) == 1
    assert a._unified_threads["llm~imsg~c1"]["_adaptive"]["buffer"] == before


# ── send module no longer parses targets ────────────────────────────

def test_send_module_requires_resolved_target(tmp_path):
    a, bridge_dir = _make_adapter(tmp_path)
    _register(bridge_dir, "imsg", "chat_id")
    a._reconcile_registry_sync()
    a._unified_threads["team"] = {
        "name": "team", "mode": "participant",
        "members": {"imsg:u1": {"bridge": "imsg", "chat_id": "u1"}},
    }
    res = asyncio.run(a.send_api.send("unified~team", "hello"))
    assert res.success is False
    assert "resolved" in res.error.lower()
    assert _outbox_files(bridge_dir, "imsg") == []
    typing = asyncio.run(a.send_api.send_typing("imsg~u1"))
    assert typing.success is False


def test_standalone_command_result_unknown_subcommand(tmp_path):
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    res = asyncio.run(Standalone(bridge_dir).deliver(
        "cron", "/unified nosuch"))
    assert "error" in res
    assert "not supported out-of-process" in res["error"]
