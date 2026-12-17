"""R09a: create must confirm persistence before reporting success or invites."""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))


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


def _make_adapter(tmp_path):
    from adapter import BridgeAdapter
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    reg = bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text(
        "name: imsg\ntarget_format: [email]\n", encoding="utf-8")
    a = BridgeAdapter(PlatformConfig(
        enabled=True,
        extra={"bridge_dir": str(bridge_dir), "allow_all": "true"}))
    a._reconcile_registry_sync()
    return a, bridge_dir


def _outbox(bridge_dir, bridge="imsg"):
    d = bridge_dir / "outbox" / bridge
    return sorted(d.glob("*.json")) if d.exists() else []


def test_r09a_create_save_failure_is_error_without_invite(tmp_path, monkeypatch):
    a, bridge_dir = _make_adapter(tmp_path)
    monkeypatch.setattr(a, "_save_unified_threads", lambda: False)
    data = {
        "sender": "cron", "sender_name": "cron",
        "chat": {"id": "cron", "type": "direct"},
        "_system_origin": True,
    }

    res = asyncio.run(a._run_create(
        "", data, ["team", "invite", "imsg~alice@example.com"]))

    assert "Failed to persist unified thread 'team'." in res
    assert "Created unified thread" not in res
    assert "team" not in a._unified_threads
    assert _outbox(bridge_dir) == []
    state = bridge_dir / "unified_threads.json"
    assert not state.exists() or "team" not in json.loads(
        state.read_text("utf-8"))


def test_r09a_existing_room_sends_no_invite(tmp_path):
    a, bridge_dir = _make_adapter(tmp_path)
    data = {
        "sender": "alice", "sender_name": "alice",
        "chat": {"id": "alice@example.com", "type": "direct"},
    }
    first = asyncio.run(a._run_create(
        "imsg", data, ["team", "imsg~alice@example.com"]))
    assert "Created unified thread 'team'." in first
    for p in _outbox(bridge_dir):
        p.unlink()

    again = asyncio.run(a._run_create(
        "imsg", data, ["team", "invite", "imsg~bob@example.com"]))
    assert "already exists" in again
    assert _outbox(bridge_dir) == []


def test_r09a_new_room_still_sends_invite_after_save(tmp_path):
    a, bridge_dir = _make_adapter(tmp_path)
    data = {
        "sender": "cron", "sender_name": "cron",
        "chat": {"id": "cron", "type": "direct"},
        "_system_origin": True,
    }
    res = asyncio.run(a._run_create(
        "", data, ["team", "invite", "imsg~alice@example.com"]))
    assert "Created unified thread 'team'." in res
    assert "Invited imsg~alice@example.com" in res
    assert len(_outbox(bridge_dir)) == 1
    state = json.loads(
        (bridge_dir / "unified_threads.json").read_text("utf-8"))
    assert "team" in state
