"""External conformance: inbound sources come from BasePlatformAdapter.build_source."""

from __future__ import annotations

import asyncio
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
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    a = BridgeAdapter(PlatformConfig(
        enabled=True,
        extra={"bridge_dir": str(bridge_dir), "allow_all": "true"}))
    reg = bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text(
        "name: imsg\ntarget_format: [email]\n", encoding="utf-8")
    a._reconcile_registry_sync()
    a._is_user_allowed = lambda bridge, uid: True
    return a, bridge_dir


def _row(tmp_path, name):
    row = tmp_path / "inbox" / "imsg" / name
    row.parent.mkdir(parents=True, exist_ok=True)
    row.write_text("{}", encoding="utf-8")
    return row


def test_direct_message_source_uses_build_source(tmp_path):
    a, _ = _make_adapter(tmp_path)
    events = []

    async def capture(event):
        events.append(event)

    a.handle_message = capture
    data = {
        "id": "m-direct",
        "sender": "alice@example.com",
        "sender_name": "Alice",
        "chat_id": "alice@example.com",
        "chat_type": "dm",
        "text": "hi",
    }
    asyncio.run(a._process_incoming("imsg", data, _row(tmp_path, "direct.json")))
    assert events
    source = events[0].source
    ref = getattr(source, "_transport_adapter_ref", None)
    assert callable(ref) and ref() is a
    assert source.chat_id == "imsg~alice@example.com"
    assert source.user_id == "imsg~alice@example.com"


def test_unified_message_source_uses_build_source(tmp_path):
    a, _ = _make_adapter(tmp_path)
    a._adaptive_state("team")
    a._unified_threads["team"]["mode"] = "participant"
    a._unified_threads["team"]["members"] = {
        "imsg:alice@example.com": {
            "bridge": "imsg", "chat_id": "alice@example.com",
            "user_id": "alice@example.com", "user_name": "Alice",
        },
        "imsg:bob@example.com": {
            "bridge": "imsg", "chat_id": "bob@example.com",
            "user_id": "bob@example.com", "user_name": "Bob",
        },
    }
    a._save_unified_threads()
    events = []

    async def capture(event):
        events.append(event)

    a.handle_message = capture
    data = {
        "id": "m-unified",
        "sender": "alice@example.com",
        "sender_name": "Alice",
        "chat_id": "alice@example.com",
        "chat_type": "dm",
        "text": "hello unified",
    }
    asyncio.run(a._process_incoming("imsg", data, _row(tmp_path, "unified.json")))
    # The unified path may deliver to other members too; find the thread source.
    unified_events = [e for e in events if getattr(e.source, "chat_type", None) == "thread"]
    assert unified_events
    source = unified_events[0].source
    ref = getattr(source, "_transport_adapter_ref", None)
    assert callable(ref) and ref() is a
    assert source.chat_id == "unified~team"
    assert source.thread_id == "team"


def test_two_profiles_with_same_local_chat_id_stay_attributed(tmp_path):
    """Each adapter resolves its own profile and keeps its own return path."""
    from gateway.config import PlatformConfig

    class _Runner:
        def _profile_name_for_source(self, source, *, adapter_profile=None):
            return adapter_profile or "default"

    adapters = {}
    for name in ("profile-a", "profile-b"):
        root = tmp_path / name
        root.mkdir()
        bridge_dir = root / "bridge"
        bridge_dir.mkdir()
        a = BridgeAdapter(PlatformConfig(
            enabled=True,
            extra={"bridge_dir": str(bridge_dir), "allow_all": "true"}))
        reg = bridge_dir / "registry"
        reg.mkdir()
        (reg / "imsg.yaml").write_text(
            "name: imsg\ntarget_format: [email]\n", encoding="utf-8")
        a._reconcile_registry_sync()
        a._is_user_allowed = lambda bridge, uid: True
        a._owner_profile = name
        a.gateway_runner = _Runner()
        adapters[name] = (a, root)

    seen = {}
    for name, (a, root) in adapters.items():
        events = []

        async def capture(event, events=events):
            events.append(event)

        a.handle_message = capture
        data = {
            "id": "m-same-id",
            "sender": "alice@example.com",
            "sender_name": "Alice",
            "chat_id": "alice@example.com",
            "chat_type": "dm",
            "text": "hello from " + name,
        }
        row = root / "inbox" / "imsg" / "row.json"
        row.parent.mkdir(parents=True, exist_ok=True)
        row.write_text("{}", encoding="utf-8")
        asyncio.run(a._process_incoming("imsg", data, row))
        assert events
        src = events[0].source
        assert src.profile == name
        assert src.chat_id == "imsg~alice@example.com"
        assert src.user_id == "imsg~alice@example.com"
        assert src.profile_route_rejected is False
        ref = getattr(src, "_transport_adapter_ref", None)
        assert callable(ref) and ref() is a
        seen[name] = src

    assert seen["profile-a"].profile != seen["profile-b"].profile
    assert seen["profile-a"].chat_id == seen["profile-b"].chat_id


def test_silent_digest_source_uses_build_source(tmp_path):
    a, _ = _make_adapter(tmp_path)
    st = a._adaptive_state("team")
    a._unified_threads["team"]["mode"] = "silent"
    a._unified_threads["team"]["members"] = {
        "imsg:alice@example.com": {
            "bridge": "imsg", "chat_id": "alice@example.com",
            "user_id": "alice@example.com", "user_name": "Alice",
        },
    }
    st["buffer"] = [{"text": "OLD", "ts": time.time() - 10.0,
                     "sender": "alice@example.com", "euid": "e1"}]
    st["state"] = "digesting"
    st["digest_until"] = 0.0
    st["cooldown_until"] = 0.0
    a._save_unified_threads()
    events = []

    async def capture(event):
        events.append(event)

    a.handle_message = capture
    asyncio.run(a._flush_due_silent_digests())
    assert events
    source = events[0].source
    ref = getattr(source, "_transport_adapter_ref", None)
    assert callable(ref) and ref() is a
    assert source.chat_id == "unified~team"
    assert source.thread_id == "team"
