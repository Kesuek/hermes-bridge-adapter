"""R12: quarantine QIDs are collision-resistant and traces are per-ingress."""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from adapter.quarantine import Quarantine, _QID_RE  # noqa: E402

OP = "imsg~alice@example.com"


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
    (bridge_dir / "registry").mkdir()
    (bridge_dir / "registry" / "imsg.yaml").write_text(
        "name: imsg\ntarget_format: [chat_id]\n", encoding="utf-8")
    a = BridgeAdapter(PlatformConfig(
        enabled=True,
        extra={"bridge_dir": str(bridge_dir), "allow_all": "true"}))
    a._reconcile_registry_sync()
    a.handle_message = AsyncMock()
    return a, bridge_dir


def _row(tmp_path, name):
    row = tmp_path / "inbox" / "imsg" / name
    row.parent.mkdir(parents=True, exist_ok=True)
    row.write_text("{}", encoding="utf-8")
    return row


def _data(mid):
    return {
        "id": mid,
        "type": "message",
        "sender": "alice",
        "sender_name": "alice",
        "text": "system~unknown list",
        "chat": {"id": "chat-1", "type": "direct"},
    }


def test_r12_qid_is_injective_for_sanitize_collisions():
    a = Quarantine.qid_for("imsg", {"id": "m@1"})
    b = Quarantine.qid_for("imsg", {"id": "m#1"})

    assert a != b
    assert a == Quarantine.qid_for("imsg", {"id": "m@1"})
    assert Quarantine.qid_for("talk", {"id": "m@1"}) != a
    for qid in (a, b):
        assert _QID_RE.match(qid)
        assert ".." not in qid
        assert len(qid) <= 128


def test_r12_colliding_rows_keep_both_entries(tmp_path):
    a, bridge_dir = _make_adapter(tmp_path)
    row1 = _row(tmp_path, "one.json")
    row2 = _row(tmp_path, "two.json")

    r1 = asyncio.run(a._process_incoming("imsg", _data("m@1"), row1))
    r2 = asyncio.run(a._process_incoming("imsg", _data("m#1"), row2))

    q1, q2 = r1["quarantine_id"], r2["quarantine_id"]
    assert q1 != q2
    qdir = bridge_dir / "quarantine"
    assert len(list(qdir.glob("*.json"))) == 2
    e1 = json.loads((qdir / f"{q1}.json").read_text("utf-8"))
    e2 = json.loads((qdir / f"{q2}.json").read_text("utf-8"))
    assert e1["message_id"] == "m@1"
    assert e2["message_id"] == "m#1"
    assert e1["qid"] == q1 and e2["qid"] == q2


def test_r12_per_ingress_trace_ids_are_distinct(tmp_path, monkeypatch):
    import adapter.pipeline as pipeline_module

    a, _ = _make_adapter(tmp_path)
    seen = []
    real_bind = pipeline_module.bind_trace

    def spy(trace_id):
        seen.append(trace_id)
        return real_bind(trace_id)

    monkeypatch.setattr(pipeline_module, "bind_trace", spy)
    # Even the same message id (same QID) gets a fresh trace per ingress.
    for name in ("a.json", "b.json"):
        row = _row(tmp_path, name)
        asyncio.run(a._process_incoming("imsg", _data("same-mid"), row))

    assert len(seen) >= 2
    assert seen[-1] != seen[-2]
    assert "same-mid" in seen[-1] or "same-mid" in seen[-2]


def test_r12_legacy_qid_is_still_readable(tmp_path, monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    a, bridge_dir = _make_adapter(tmp_path)
    qdir = bridge_dir / "quarantine"
    qdir.mkdir()
    (qdir / "imsg~m_1.json").write_text(json.dumps({
        "qid": "imsg~m_1",
        "message_id": "m_1",
        "header": {"bridge": "imsg", "sender": "imsg~alice"},
        "reason": "invalid_target",
        "detail": "legacy entry",
        "log_excerpt": ["legacy trace"],
    }), encoding="utf-8")

    shown = a.quarantine.query("show imsg~m_1", requester=OP)
    assert "legacy entry" in shown
    logged = a.quarantine.query("log imsg~m_1", requester=OP)
    assert "legacy trace" in logged
