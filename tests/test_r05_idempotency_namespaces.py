"""R05: offline idempotency keys use typed namespaces and conflict checks."""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from adapter.commands import (  # noqa: E402
    idempotency_digest,
    legacy_idempotency_digest,
)
from adapter.unified import UnifiedStore  # noqa: E402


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


def _setup(tmp_path, members=("imsg~alice@example.com",), name="team"):
    from adapter import BridgeAdapter
    from adapter.standalone import Standalone
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    (bridge_dir / "registry").mkdir()
    (bridge_dir / "registry" / "imsg.yaml").write_text(
        "name: imsg\ntarget_format: [email]\n", encoding="utf-8")
    if members:
        a = BridgeAdapter(PlatformConfig(
            enabled=True,
            extra={"bridge_dir": str(bridge_dir), "allow_all": "true"}))
        a._reconcile_registry_sync()
        a._load_unified_threads()
        data = {"sender": "cron",
                "chat": {"id": "cron", "type": "direct"},
                "_system_origin": True}
        asyncio.run(a._run_create("cron", data, [name, *members]))
    return Standalone(bridge_dir), bridge_dir


def _outbox(bridge_dir):
    d = bridge_dir / "outbox" / "imsg"
    return sorted(d.glob("*.json")) if d.exists() else []


def _entry_ok(bridge, target, text, entry_id="out_x"):
    return {
        "bridge": bridge, "id": entry_id, "target": target, "text": text,
        "attachments": [], "typing": False, "reply_to": None,
        "thread_id": None, "metadata": {},
    }


def test_r05_namespaces_are_disjoint(tmp_path):
    st, bridge_dir = _setup(
        tmp_path, ("imsg~alice@example.com", "imsg~bob@example.com"))

    fan = asyncio.run(st.deliver("unified~team", "hi", idempotency_key="K"))
    assert fan.get("success") is True and fan.get("delivered") == 2
    fan_files = {p.name for p in _outbox(bridge_dir)}

    copy_key = UnifiedStore._copy_key(
        "team", "K", "", "imsg", "alice@example.com")
    expected_fan = f"relay-{idempotency_digest('fanout', 'K', copy_key)}.json"
    assert expected_fan in fan_files

    direct = asyncio.run(st.deliver(
        "imsg~alice@example.com", "A", idempotency_key="K"))
    assert direct.get("success") is True
    expected_direct = f"relay-{idempotency_digest('direct', 'K', '')}.json"
    assert expected_direct in {p.name for p in _outbox(bridge_dir)}
    assert expected_direct not in fan_files

    attack_key = f"K:{copy_key}"
    attack = asyncio.run(st.deliver(
        "imsg~bob@example.com", "B", idempotency_key=attack_key))
    assert attack.get("success") is True
    expected_attack = (
        f"relay-{idempotency_digest('direct', attack_key, '')}.json")
    names = {p.name for p in _outbox(bridge_dir)}
    assert expected_attack in names
    # The fan-out copies are untouched and still present.
    assert fan_files <= names
    assert len(names) == 4


def test_r05_same_key_different_payload_or_target_fails(tmp_path):
    st, bridge_dir = _setup(tmp_path, members=())
    first = asyncio.run(st.deliver(
        "imsg~alice@example.com", "A", idempotency_key="K"))
    assert first.get("success") is True
    before = sorted(p.name for p in _outbox(bridge_dir))

    other_target = asyncio.run(st.deliver(
        "imsg~bob@example.com", "A", idempotency_key="K"))
    assert "error" in other_target and "success" not in other_target
    assert "idempotency key conflict" in other_target["error"]

    other_text = asyncio.run(st.deliver(
        "imsg~alice@example.com", "B", idempotency_key="K"))
    assert "error" in other_text and "success" not in other_text
    assert "idempotency key conflict" in other_text["error"]
    assert sorted(p.name for p in _outbox(bridge_dir)) == before


def test_r05_corrupt_existing_record_fails_without_success(tmp_path):
    st, bridge_dir = _setup(tmp_path, members=())
    outbox = bridge_dir / "outbox" / "imsg"
    outbox.mkdir(parents=True, exist_ok=True)
    path = outbox / (
        f"relay-{idempotency_digest('direct', 'K', '')}.json")
    path.write_text("{broken", encoding="utf-8")

    res = asyncio.run(st.deliver(
        "imsg~alice@example.com", "A", idempotency_key="K"))

    assert "error" in res and "success" not in res
    assert "idempotency key conflict" in res["error"]
    assert path.read_text("utf-8") == "{broken"


def test_r05_legacy_record_is_read_not_rewritten(tmp_path):
    st, bridge_dir = _setup(tmp_path, members=())
    outbox = bridge_dir / "outbox" / "imsg"
    outbox.mkdir(parents=True, exist_ok=True)
    legacy = outbox / (
        f"relay-{legacy_idempotency_digest('K')}.json")
    original = json.dumps(_entry_ok(
        "imsg", "alice@example.com", "A", entry_id="out_legacy"))
    legacy.write_text(original, encoding="utf-8")

    res = asyncio.run(st.deliver(
        "imsg~alice@example.com", "A", idempotency_key="K"))

    assert res.get("success") is True
    assert res.get("message_id") == "out_legacy"
    assert legacy.read_text("utf-8") == original
    new_path = outbox / (
        f"relay-{idempotency_digest('direct', 'K', '')}.json")
    assert not new_path.exists()
