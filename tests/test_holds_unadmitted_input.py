"""External conformance: holds_unadmitted_input covers the in-flight handoff."""

from __future__ import annotations

import asyncio
import sys
import time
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


def _row(tmp_path, name="row.json"):
    row = tmp_path / "inbox" / "imsg" / name
    row.parent.mkdir(parents=True, exist_ok=True)
    row.write_text("{}", encoding="utf-8")
    return row


def _seed_silent_due(a):
    a._adaptive_state("team")
    a._unified_threads["team"]["mode"] = "silent"
    a._unified_threads["team"]["members"] = {
        "imsg:alice@example.com": {
            "bridge": "imsg", "chat_id": "alice@example.com",
            "user_id": "alice@example.com", "user_name": "Alice",
        },
    }
    st = a._unified_threads["team"]["_adaptive"]
    st["buffer"] = [{"text": "OLD", "ts": time.time() - 10.0,
                     "sender": "alice@example.com", "euid": "e1"}]
    st["state"] = "digesting"
    st["digest_until"] = 0.0
    st["cooldown_until"] = 0.0
    a._save_unified_threads()


def test_hook_is_false_at_rest_and_for_persisted_digest_windows(tmp_path):
    a, _ = _make_adapter(tmp_path)
    assert a.holds_unadmitted_input() is False
    _seed_silent_due(a)
    # A persisted digest window is journal-recoverable: must not block restart.
    assert a.holds_unadmitted_input() is False


def test_hook_true_during_direct_message_handoff(tmp_path):
    a, _ = _make_adapter(tmp_path)

    async def scenario():
        entered, release = asyncio.Event(), asyncio.Event()

        async def handler(event):
            entered.set()
            await release.wait()

        a.handle_message = handler
        data = {
            "id": "m-hook", "sender": "alice@example.com",
            "sender_name": "Alice", "chat_id": "alice@example.com",
            "chat_type": "dm", "text": "hi",
        }
        task = asyncio.create_task(
            a._process_incoming("imsg", data, _row(tmp_path)))
        await entered.wait()
        assert a.holds_unadmitted_input() is True
        release.set()
        await task
        assert a.holds_unadmitted_input() is False

    asyncio.run(scenario())


def test_hook_true_during_silent_digest_handoff(tmp_path):
    a, _ = _make_adapter(tmp_path)
    _seed_silent_due(a)

    async def scenario():
        entered, release = asyncio.Event(), asyncio.Event()

        async def handler(event):
            entered.set()
            await release.wait()

        a.handle_message = handler
        task = asyncio.create_task(a._flush_due_silent_digests())
        await entered.wait()
        assert a.holds_unadmitted_input() is True
        release.set()
        await task
        assert a.holds_unadmitted_input() is False

    asyncio.run(scenario())


def test_hook_is_self_bounded_so_a_hung_handler_cannot_block_restart(tmp_path):
    a, _ = _make_adapter(tmp_path)
    a._gateway_handoff_inflight = 1
    a._gateway_handoff_started = time.monotonic() - 31.0
    assert a.holds_unadmitted_input() is False
    a._gateway_handoff_inflight = 0
    a._gateway_handoff_started = 0.0
