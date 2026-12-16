"""Regression tests for external-review findings."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from adapter import BridgeAdapter  # noqa: E402
from adapter.config import BridgeManifest  # noqa: E402


@pytest.fixture(autouse=True)
def _register_platform():
    from gateway.platform_registry import platform_registry
    from adapter import register

    class _Ctx:
        def __init__(self):
            self.names = []

        def register_platform(self, *, name, **kwargs):
            from gateway.platform_registry import PlatformEntry

            entry = PlatformEntry(
                name=name,
                adapter_factory=kwargs.get("adapter_factory"),
                check_fn=kwargs.get("check_fn"),
                **{
                    k: v for k, v in kwargs.items()
                    if k not in ("adapter_factory", "check_fn")
                },
            )
            platform_registry.register(entry)
            self.names.append(name)

    if not platform_registry.is_registered("bridge-adapter"):
        register(_Ctx())
    yield


def _make_adapter(tmp_path: Path) -> BridgeAdapter:
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    cfg = PlatformConfig(enabled=True, extra={"bridge_dir": str(bridge_dir)})
    a = BridgeAdapter(cfg)
    a._bridges = ["imsg"]
    a._manifests = {
        "imsg": BridgeManifest(name="imsg", target_format=["email"]),
    }
    return a


def test_command_reply_validates_target_through_router(tmp_path):
    """A malformed command-reply address must not reach the outbox."""
    a = _make_adapter(tmp_path)

    with pytest.raises(RuntimeError) as excinfo:
        asyncio.run(a._send_reply(
            "imsg", {"chat": {"id": "not-an-email"}, "sender": "alice"},
            "reply"))
    assert "not routable" in str(excinfo.value)
    outbox = a._bridge_dir / "outbox" / "imsg"
    files = list(outbox.glob("*.json")) if outbox.exists() else []
    assert files == []

    asyncio.run(a._send_reply(
        "imsg",
        {"chat": {"id": "alice@example.com"}, "sender": "alice"},
        "reply"))
    files = list(outbox.glob("*.json"))
    assert len(files) == 1
