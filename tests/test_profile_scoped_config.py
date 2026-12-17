"""External conformance: profile-scoped configuration and operator scope."""

from __future__ import annotations

import sys
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from adapter.config import BridgeConfig, extra_or_scoped_env, scoped_env  # noqa: E402
from adapter.operator import Operator  # noqa: E402
from adapter.plugin import env_enablement_fn, validate_config  # noqa: E402

OP = "imsg~alice@example.com"
OTHER = "talk~bob"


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


@contextmanager
def _profile_scope(secrets):
    """Simulate a multiplexed profile with its own secret scope."""
    from agent.secret_scope import (
        reset_multiplex_context,
        reset_secret_scope,
        set_multiplex_context,
        set_secret_scope,
    )

    ctx_token = set_multiplex_context(True)
    scope_token = set_secret_scope(dict(secrets))
    try:
        yield
    finally:
        reset_secret_scope(scope_token)
        reset_multiplex_context(ctx_token)


def test_env_enablement_uses_profile_scope_not_process_env(monkeypatch):
    monkeypatch.setenv("BRIDGE_DIR", "/global/bridge")
    monkeypatch.setenv("BRIDGE_POLL_INTERVAL", "99")
    with _profile_scope({
        "BRIDGE_DIR": "/profile-b/bridge",
        "BRIDGE_POLL_INTERVAL": "7",
    }):
        assert env_enablement_fn() == {
            "bridge_dir": "/profile-b/bridge",
            "poll_interval": "7",
        }
    with _profile_scope({}):
        # A profile without values must not inherit the process environment.
        assert env_enablement_fn() is None


def test_scoped_env_missing_value_is_fail_closed_under_multiplex(monkeypatch):
    monkeypatch.setenv("BRIDGE_DIR", "/global/bridge")
    with _profile_scope({}):
        assert scoped_env("BRIDGE_DIR", "") == ""
        assert extra_or_scoped_env({}, "bridge_dir", "BRIDGE_DIR") == ""
    with _profile_scope({"BRIDGE_DIR": "/profile-b/bridge"}):
        assert scoped_env("BRIDGE_DIR", "") == "/profile-b/bridge"


def test_extra_wins_over_profile_env():
    extra = {"bridge_dir": "/extra/bridge", "poll_interval": "3"}
    with _profile_scope({"BRIDGE_DIR": "/profile/bridge",
                         "BRIDGE_POLL_INTERVAL": "9"}):
        assert extra_or_scoped_env(extra, "bridge_dir", "BRIDGE_DIR") == "/extra/bridge"
        assert extra_or_scoped_env(extra, "poll_interval",
                                   "BRIDGE_POLL_INTERVAL") == "3"
    assert validate_config(SimpleNamespace(extra={"bridge_dir": ""})) is False


def test_two_profiles_keep_separate_bridge_dirs_and_operators(tmp_path):
    from gateway.config import PlatformConfig
    from adapter import BridgeAdapter

    paths = {name: tmp_path / name / "bridge" for name in ("a", "b")}
    for p in paths.values():
        p.mkdir(parents=True)
    with _profile_scope({"BRIDGE_DIR": str(paths["a"]),
                         "BRIDGE_OPERATORS": OP,
                         "BRIDGE_ALLOWED_USERS": OP}):
        a = BridgeAdapter(PlatformConfig(
            enabled=True, extra={"bridge_dir": str(paths["a"])}))
        assert a._bridge_dir == paths["a"]
        assert a.operator.is_operator(OP) is True

    with _profile_scope({"BRIDGE_DIR": str(paths["b"])}):
        b = BridgeAdapter(PlatformConfig(
            enabled=True, extra={"bridge_dir": str(paths["b"])}))
        assert b._bridge_dir == paths["b"]
        # Profile b has no operators and must not inherit profile a's rights.
        assert b.operator.is_operator(OP) is False

    # Same chat id on two profiles: the config layer reads the scoped values.
    with _profile_scope({"BRIDGE_ALLOWED_USERS": "imsg~alice@example.com"}):
        cfg_a = BridgeConfig("imsg", {}, None)
        assert cfg_a.is_user_allowed("imsg~alice@example.com") is True
    with _profile_scope({}):
        cfg_b = BridgeConfig("imsg", {}, None)
        assert cfg_b.is_user_allowed("imsg~alice@example.com") is False


def test_operator_reads_extra_first_then_profile_env(monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    with _profile_scope({}):
        assert Operator(SimpleNamespace(_extra={})).is_operator(OP) is False
    with _profile_scope({"BRIDGE_OPERATORS": OTHER}):
        assert Operator(SimpleNamespace(_extra={})).is_operator(OTHER) is True
        assert Operator(SimpleNamespace(_extra={})).is_operator(OP) is False
        overridden = Operator(SimpleNamespace(_extra={"operators": [OP]}))
        assert overridden.is_operator(OP) is True
        assert overridden.is_operator(OTHER) is False
        empty = Operator(SimpleNamespace(_extra={"operators": ""}))
        assert empty.is_operator(OP) is False
