"""R07: out-of-process ingress forwards plain messages only; commands are refused.

Cron/standalone is just an ingress channel. It never executes /unified
commands (no room creation, no invites); *every* command is refused by the
commands module and only plain messages are handed to the router.
"""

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


def _bridge_dir(tmp_path):
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    reg = bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text(
        "name: imsg\ntarget_format: [email]\n", encoding="utf-8")
    return bridge_dir


def _outbox(bridge_dir):
    d = bridge_dir / "outbox" / "imsg"
    return sorted(d.glob("*.json")) if d.exists() else []


@pytest.mark.parametrize("message", [
    "/unified create team12",
    "/unified create team12 invite imsg~bob@example.com",
    "/u c team12",
    "/unified help",
    "/unified join team12",
    "/unified invite team12 imsg~bob@example.com",
    "/unified nosuch",
])
def test_standalone_refuses_every_unified_command(tmp_path, message):
    from adapter.standalone import Standalone

    bridge_dir = _bridge_dir(tmp_path)
    res = asyncio.run(Standalone(bridge_dir).deliver("cron", message))

    assert "error" in res and "success" not in res
    assert "not supported out-of-process" in res["error"]
    assert not (bridge_dir / "unified_threads.json").exists()
    assert _outbox(bridge_dir) == []


def test_standalone_plain_send_is_routed(tmp_path):
    from adapter.standalone import Standalone

    bridge_dir = _bridge_dir(tmp_path)
    res = asyncio.run(Standalone(bridge_dir).deliver(
        "imsg~alice@example.com", "plain ping"))

    assert res.get("success") is True
    outbox = _outbox(bridge_dir)
    assert len(outbox) == 1
    assert json.loads(outbox[0].read_text("utf-8"))["text"] == "plain ping"


def test_standalone_plain_send_to_unified_fans_out(tmp_path):
    from adapter import BridgeAdapter
    from adapter.standalone import Standalone
    from gateway.config import PlatformConfig

    bridge_dir = _bridge_dir(tmp_path)
    a = BridgeAdapter(PlatformConfig(
        enabled=True,
        extra={"bridge_dir": str(bridge_dir), "allow_all": "true"}))
    a._reconcile_registry_sync()
    a._load_unified_threads()
    data = {"sender": "cron", "chat": {"id": "cron", "type": "direct"},
            "_system_origin": True}
    asyncio.run(a._run_create(
        "cron", data, ["team-news", "imsg~alice@example.com"]))

    res = asyncio.run(Standalone(bridge_dir).deliver(
        "unified~team-news", "hello room"))

    assert res.get("success") is True and res.get("delivered") == 1
    outbox = _outbox(bridge_dir)
    assert len(outbox) == 1
    assert json.loads(outbox[0].read_text("utf-8"))["text"] == "cron wrote: hello room"
