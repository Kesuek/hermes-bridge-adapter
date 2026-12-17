"""External conformance: get_chat_info includes chat_id and the unified type."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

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
    return BridgeAdapter(PlatformConfig(
        enabled=True,
        extra={"bridge_dir": str(bridge_dir), "allow_all": "true"}))


def test_get_chat_info_direct_target(tmp_path):
    a = _make_adapter(tmp_path)
    info = asyncio.run(a.get_chat_info("imsg~alice@example.com"))
    assert info == {
        "name": "imsg~alice@example.com",
        "type": "dm",
        "chat_id": "imsg~alice@example.com",
    }


def test_get_chat_info_unified_target_is_thread(tmp_path):
    a = _make_adapter(tmp_path)
    info = asyncio.run(a.get_chat_info("unified~team"))
    assert info == {
        "name": "unified~team",
        "type": "thread",
        "chat_id": "unified~team",
    }


def test_get_chat_info_empty_input_never_raises(tmp_path):
    a = _make_adapter(tmp_path)
    info = asyncio.run(a.get_chat_info(None))
    assert info == {"name": "", "type": "dm", "chat_id": ""}
