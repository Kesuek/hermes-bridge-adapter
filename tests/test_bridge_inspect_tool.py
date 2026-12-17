"""Plugin tool ``bridge_inspect``: quarantine/infobox read-only query."""

from __future__ import annotations

import sys
import weakref
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from adapter import BridgeAdapter  # noqa: E402
from adapter import plugin  # noqa: E402
from adapter.infobox import DENIAL_TEXT  # noqa: E402

OP = "imsg~alice@example.com"
OTHER = "imsg~mallory@example.com"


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


def _make_adapter(tmp_path, operators):
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir(parents=True, exist_ok=True)
    return BridgeAdapter(PlatformConfig(
        enabled=True,
        extra={
            "bridge_dir": str(bridge_dir),
            "allow_all": "true",
            "operators": list(operators),
        },
    ))


def _session(monkeypatch, *, actor=OP, user_id=OP, profile=""):
    values = {
        "HERMES_SESSION_ACTOR_ID": actor,
        "HERMES_SESSION_USER_ID": user_id,
        "HERMES_SESSION_PROFILE": profile,
    }
    from gateway import session_context

    monkeypatch.setattr(
        session_context, "get_session_env", lambda key: values.get(key))
    return values


@pytest.fixture
def live_adapter(tmp_path, monkeypatch):
    adapter = _make_adapter(tmp_path, [OP])
    adapters = weakref.WeakSet()
    adapters.add(adapter)
    monkeypatch.setattr(plugin, "_LIVE_ADAPTERS", adapters)
    return adapter


def test_register_registers_toolset_and_handler():
    class Ctx:
        def __init__(self):
            self.platforms = []
            self.tools = []

        def register_platform(self, **kwargs):
            self.platforms.append(kwargs)

        def register_tool(self, **kwargs):
            self.tools.append(kwargs)

    ctx = Ctx()
    plugin.register(ctx)
    assert len(ctx.platforms) == 1
    assert len(ctx.tools) == 1
    tool = ctx.tools[0]
    assert tool["name"] == "bridge_inspect"
    assert tool["toolset"] == "bridge-adapter"
    assert tool["handler"] is plugin._bridge_inspect_handler
    assert tool["default_platforms"] == ("bridge-adapter",)
    assert tool["check_fn"] is plugin._bridge_inspect_available
    params = tool["schema"]["parameters"]
    assert params["required"] == ["module", "query"]
    assert params["properties"]["module"]["enum"] == ["quarantine", "infobox"]
    assert tool["schema"]["name"] == "bridge_inspect"


def test_operator_reads_quarantine_and_infobox(monkeypatch, live_adapter):
    _session(monkeypatch, actor=OP, user_id=OP)
    assert plugin._bridge_inspect_handler(
        {"module": "quarantine", "query": "list"}) == "No quarantine entries."
    assert plugin._bridge_inspect_handler(
        {"module": "infobox", "query": "list"}) == "No infobox entries."


def test_non_operator_denied(monkeypatch, live_adapter):
    _session(monkeypatch, actor=OTHER, user_id=OTHER)
    assert plugin._bridge_inspect_handler(
        {"module": "quarantine", "query": "list"}) == DENIAL_TEXT
    assert plugin._bridge_inspect_handler(
        {"module": "infobox", "query": "list"}) == DENIAL_TEXT


def test_identity_cannot_be_spoofed_through_arguments(monkeypatch, live_adapter):
    _session(monkeypatch, actor=OTHER, user_id=OTHER)
    result = plugin._bridge_inspect_handler({
        "module": "quarantine",
        "query": "list",
        "on_behalf_of": OP,
    })
    assert result == DENIAL_TEXT


def test_invalid_module_and_no_adapter(monkeypatch, live_adapter):
    _session(monkeypatch, actor=OP, user_id=OP)
    assert plugin._bridge_inspect_handler(
        {"module": "other", "query": "list"}) == plugin._BAD_MODULE_TEXT
    monkeypatch.setattr(plugin, "_LIVE_ADAPTERS", weakref.WeakSet())
    assert plugin._bridge_inspect_handler(
        {"module": "quarantine", "query": "list"}) == plugin._NO_ADAPTER_TEXT


def test_profile_mismatch_does_not_use_other_profile_adapter(
        monkeypatch, live_adapter):
    _session(monkeypatch, actor=OP, user_id=OP, profile="other-profile")
    assert plugin._bridge_inspect_handler(
        {"module": "quarantine", "query": "list"}) == plugin._NO_ADAPTER_TEXT
