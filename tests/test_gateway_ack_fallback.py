"""Interim ACK fallback until the gateway publishes admission disposition."""

from __future__ import annotations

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
    return BridgeAdapter(PlatformConfig(
        enabled=True,
        extra={"bridge_dir": str(bridge_dir), "allow_all": "true"}))


def test_stock_gateway_normal_return_with_handler_is_ack_fallback(tmp_path):
    from types import SimpleNamespace
    from adapter.funnel import gateway_accepted

    a = _make_adapter(tmp_path)
    a._message_handler = lambda event: None  # installed gateway handler
    event = SimpleNamespace(_gateway_accepted=False)  # legacy core: no gateway_status

    assert gateway_accepted(a, event) is True
    assert event._gateway_accepted is True


def test_stock_gateway_without_handler_stays_not_accepted(tmp_path):
    from types import SimpleNamespace
    from adapter.funnel import gateway_accepted

    a = _make_adapter(tmp_path)
    a._message_handler = None
    event = SimpleNamespace(_gateway_accepted=False)  # legacy core: no gateway_status

    assert gateway_accepted(a, event) is False
    assert event._gateway_accepted is False
