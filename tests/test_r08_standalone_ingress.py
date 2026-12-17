"""R08: corrupt unified state is never overwritten by cron/standalone creates.

Standalone is ingress only: the commands module builds the execution context
and loads unified state fail-closed. An unreadable state file aborts the
system command with an honest error and leaves the original bytes untouched.
"""

from __future__ import annotations

import asyncio
import ast
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))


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


def test_r08_standalone_deliver_refuses_corrupt_unified_state(tmp_path):
    from adapter.standalone import Standalone

    bridge_dir = _bridge_dir(tmp_path)
    state = bridge_dir / "unified_threads.json"
    state.write_bytes(b"{broken")

    res = asyncio.run(Standalone(bridge_dir).deliver(
        "cron",
        "/unified create team12 invite imsg~bob@example.com",
    ))

    assert res.get("error")
    assert "success" not in res
    assert "unified state unreadable" in res["error"]
    assert "refusing to modify" in res["error"]
    assert state.read_bytes() == b"{broken"
    assert _outbox(bridge_dir) == []


def test_r08_standalone_deliver_refuses_schema_violation(tmp_path):
    from adapter.standalone import Standalone

    bridge_dir = _bridge_dir(tmp_path)
    state = bridge_dir / "unified_threads.json"
    original = b'{"team12": "not-an-object"}'
    state.write_bytes(original)

    res = asyncio.run(Standalone(bridge_dir).deliver(
        "cron", "/unified create team12 invite imsg~bob@example.com"))

    assert "error" in res and "success" not in res
    assert "unified state unreadable" in res["error"]
    assert state.read_bytes() == original
    assert _outbox(bridge_dir) == []


def test_r08_standalone_deliver_still_creates_with_valid_state(tmp_path):
    from adapter.standalone import Standalone

    bridge_dir = _bridge_dir(tmp_path)
    res = asyncio.run(Standalone(bridge_dir).deliver(
        "cron", "/unified create team12 invite imsg~bob@example.com"))

    assert res.get("success") is True
    state = json.loads((bridge_dir / "unified_threads.json").read_text("utf-8"))
    assert "team12" in state and state["team12"]["members"] == {}
    outbox = _outbox(bridge_dir)
    assert len(outbox) == 1
    assert "/unified join team12" in json.loads(
        outbox[0].read_text("utf-8"))["text"]


def test_standalone_module_does_not_build_state_context():
    """Standalone only forwards the message; commands owns execution."""
    from adapter.commands import run_system_message

    assert callable(run_system_message)
    src = (ROOT / "adapter" / "standalone.py").read_text("utf-8")
    tree = ast.parse(src)
    assert "load_unified_state" not in src
    assert not any(
        isinstance(node, ast.ClassDef) and node.name == "_StandaloneContext"
        for node in ast.walk(tree)
    )
    assigned = {
        node.attr for node in ast.walk(tree)
        if isinstance(node, ast.Attribute) and isinstance(node.ctx, ast.Store)
    }
    assert "_unified_threads" not in assigned
    assert "_identity_map" not in assigned

def test_r08_plugin_standalone_send_reports_error_and_keeps_bytes(tmp_path):
    from adapter.plugin import _standalone_send
    from gateway.config import PlatformConfig

    bridge_dir = _bridge_dir(tmp_path)
    state = bridge_dir / "unified_threads.json"
    state.write_bytes(b"{broken")
    res = asyncio.run(_standalone_send(
        PlatformConfig(extra={"bridge_dir": str(bridge_dir)}),
        "cron",
        "/unified create team12 invite imsg~bob@example.com",
    ))
    assert "error" in res and "success" not in res
    assert "unified state unreadable" in res["error"]
    assert state.read_bytes() == b"{broken"
    assert _outbox(bridge_dir) == []
