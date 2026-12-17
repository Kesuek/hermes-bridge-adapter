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


def test_identity_claim_rejects_target_with_bad_format(tmp_path):
    """A target that violates the manifest target_format gets an error reply,
    no pending claim and no outbox write."""
    a = _make_adapter(tmp_path)
    outbox = a._bridge_dir / "outbox" / "imsg"

    text = asyncio.run(a._cmd_unified_identity_claim(
        "imsg", {"sender": "alice"}, "imsg~not-an-email"))
    assert "not valid" in text
    assert not a._pending_claims
    assert not outbox.exists() or list(outbox.glob("*.json")) == []

    text = asyncio.run(a._cmd_unified_identity_claim(
        "imsg", {"sender": "alice"}, "imsg~bob@example.com"))
    assert "Claim sent" in text
    assert len(a._pending_claims) == 1
    assert len(list(outbox.glob("*.json"))) == 1


@pytest.mark.parametrize("message", [
    "/unified mode team silent",
    "/unified protokoll open team",
    "/unified join team",
    "/unified help",
    "/unified create team",
    "/unified create team invite imsg~alice@example.com",
])
def test_standalone_rejects_non_create_commands(tmp_path, message):
    """Cron/system out-of-process refuses every /unified command."""
    from adapter.standalone import Standalone

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    res = asyncio.run(Standalone(bridge_dir).deliver("cron", message))
    assert "error" in res and "success" not in res
    assert "not supported out-of-process" in res["error"]


def _write_registry(bridge_dir, name, target_format):
    reg = bridge_dir / "registry"
    reg.mkdir(parents=True, exist_ok=True)
    (reg / f"{name}.yaml").write_text(
        f"name: {name}\ntarget_format: [{target_format}]\n", encoding="utf-8")


def _outbox_files(bridge_dir, bridge="imsg"):
    d = bridge_dir / "outbox" / bridge
    return sorted(d.glob("*.json")) if d.exists() else []


def _seed_unified_via_adapter(bridge_dir, name, args_tail=()):
    """Create a room through the adapter command path (not cron ingress)."""
    from adapter import BridgeAdapter
    from gateway.config import PlatformConfig

    a = BridgeAdapter(PlatformConfig(
        enabled=True,
        extra={"bridge_dir": str(bridge_dir), "allow_all": "true"}))
    a._reconcile_registry_sync()
    data = {"sender": "cron", "chat": {"id": "cron", "type": "direct"},
            "_system_origin": True}
    return asyncio.run(a._run_create("cron", data, [name, *args_tail]))


def test_cron_create_invite_sends_invite_message(tmp_path):
    """create <name> invite <addr>: room exists, invitee is not a member yet,
    an invite message with the join instruction goes out."""
    import json

    from adapter.standalone import Standalone

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    _write_registry(bridge_dir, "imsg", "email")
    res = _seed_unified_via_adapter(
        bridge_dir, "cron-46", ["invite", "imsg~alice@example.com"])
    assert "Invited imsg~alice@example.com" in res

    state = json.loads(
        (bridge_dir / "unified_threads.json").read_text("utf-8"))
    assert "cron-46" in state
    assert state["cron-46"]["members"] == {}

    files = _outbox_files(bridge_dir, "imsg")
    assert len(files) == 1
    payload = json.loads(files[0].read_text("utf-8"))
    assert "/unified join cron-46" in payload["text"]


def test_cron_create_without_invite_leaves_memberless_room(tmp_path):
    """create <name> alone: no members, sends go nowhere (explicit error)."""
    import json

    from adapter.standalone import Standalone

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    _write_registry(bridge_dir, "imsg", "email")
    res = _seed_unified_via_adapter(bridge_dir, "cron-46")
    assert "Created unified thread 'cron-46'." in res
    state = json.loads(
        (bridge_dir / "unified_threads.json").read_text("utf-8"))
    assert state["cron-46"]["members"] == {}

    sent = asyncio.run(Standalone(bridge_dir).deliver(
        "unified~cron-46", "hello into the void"))
    assert "error" in sent
    assert "has no members" in sent["error"]


def test_cron_invite_then_join_enables_delivery(tmp_path):
    """Invite -> invitee /unified join -> next cron run reaches the member."""
    import json
    from unittest.mock import AsyncMock

    from adapter import BridgeAdapter
    from adapter.standalone import Standalone
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    _write_registry(bridge_dir, "imsg", "email")
    res = _seed_unified_via_adapter(
        bridge_dir, "cron-46", ["invite", "imsg~alice@example.com"])
    assert "Invited imsg~alice@example.com" in res

    a = BridgeAdapter(PlatformConfig(
        enabled=True,
        extra={"bridge_dir": str(bridge_dir), "allow_all": "true"}))
    a._reconcile_registry_sync()
    a._load_unified_threads()
    a.handle_message = AsyncMock()
    row = bridge_dir / "inbox" / "imsg" / "join.json"
    row.parent.mkdir(parents=True, exist_ok=True)
    row.write_text("{}", encoding="utf-8")
    asyncio.run(a._process_incoming(
        "imsg",
        {"id": "j1", "sender": "alice",
         "text": "/unified join cron-46",
         "chat": {"id": "alice@example.com", "type": "direct"}},
        row,
    ))
    state = json.loads(
        (bridge_dir / "unified_threads.json").read_text("utf-8"))
    assert "imsg:alice@example.com" in state["cron-46"]["members"]

    sent = asyncio.run(Standalone(bridge_dir).deliver(
        "unified~cron-46", "now it lands"))
    assert sent.get("success") is True and sent.get("delivered") == 1


def test_standalone_idempotent_fanout_with_key(tmp_path):
    """Same idempotency key → no duplicate outbox files; a new key writes new."""
    from adapter.standalone import Standalone

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    _write_registry(bridge_dir, "imsg", "email")
    _seed_unified_via_adapter(bridge_dir, "team", ["imsg~alice@example.com"])

    first = asyncio.run(Standalone(bridge_dir).deliver(
        "unified~team", "run text", idempotency_key="run-1"))
    second = asyncio.run(Standalone(bridge_dir).deliver(
        "unified~team", "run text", idempotency_key="run-1"))
    assert first.get("delivered") == 1 and second.get("delivered") == 1
    assert len(_outbox_files(bridge_dir, "imsg")) == 1

    asyncio.run(Standalone(bridge_dir).deliver(
        "unified~team", "run text", idempotency_key="run-2"))
    assert len(_outbox_files(bridge_dir, "imsg")) == 2


def test_standalone_idempotent_direct_send_with_key(tmp_path):
    from adapter.standalone import Standalone

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    _write_registry(bridge_dir, "imsg", "email")
    for _ in range(2):
        asyncio.run(Standalone(bridge_dir).deliver(
            "imsg~alice@example.com", "ping", idempotency_key="ping-1"))
    assert len(_outbox_files(bridge_dir, "imsg")) == 1


def test_cleanup_removes_stale_staged_outbox_files(tmp_path):
    """A .staged entry that never got promoted must expire like outbox JSON."""
    import os
    import time

    from adapter.config import OUTBOX_CLEANUP_MAX_AGE

    a = _make_adapter(tmp_path)
    outbox = a._bridge_dir / "outbox" / "imsg"
    outbox.mkdir(parents=True, exist_ok=True)
    old = outbox / "relay-deadbeef.staged"
    fresh = outbox / "relay-cafebabe.staged"
    old.write_text("{}", encoding="utf-8")
    fresh.write_text("{}", encoding="utf-8")
    old_ts = time.time() - OUTBOX_CLEANUP_MAX_AGE - 60
    os.utime(old, (old_ts, old_ts))

    a._run_cleanup_sync()

    assert not old.exists()
    assert fresh.exists()


def test_host_lifecycle_hooks_are_optional(tmp_path):
    """A host base class without _mark_connected/_mark_disconnected still
    boots: the facade guards its lifecycle hook calls."""
    a = _make_adapter(tmp_path)
    called = []
    a._mark_connected = None
    a._mark_disconnected = None
    a._invoke_host_hook("_mark_connected")
    a._invoke_host_hook("_mark_disconnected")

    a._mark_connected = lambda: called.append("connected")
    a._invoke_host_hook("_mark_connected")
    assert called == ["connected"]


def _unified_store(threads, resolve=None):
    from adapter.unified import UnifiedStore

    class _Host:
        def __init__(self):
            self._unified_threads = threads
            self._bridges = ["imsg", "talk"]

    host = _Host()
    if resolve is not None:
        host._resolve_identity = resolve
    return UnifiedStore(host)


def test_unified_fanout_same_local_name_other_bridge_gets_copy():
    """Two different people sharing a local handle on different bridges:
    the non-sending member must still receive the mirror copy."""
    threads = {}
    store = _unified_store(threads)
    thread = {"name": "team", "members": {
        "imsg:alice@example.com": {
            "bridge": "imsg", "chat_id": "alice@example.com",
            "user_id": "alice"},
        "talk:room-42": {
            "bridge": "talk", "chat_id": "room-42", "user_id": "alice"},
    }}
    threads["team"] = thread

    copies = store.expand(thread, "imsg~alice", text="hi")
    targets = {(c.target.bridge, c.target.recipient) for c in copies}
    assert ("talk", "room-42") in targets
    assert ("imsg", "alice@example.com") not in targets


def test_unified_fanout_other_address_of_same_person_gets_copy():
    """Two addresses of one mapped person: the exact origin address is
    skipped, the person's other address still receives the forward."""
    threads = {}
    store = _unified_store(
        threads,
        resolve=lambda bridge, user: "alice-canon" if user == "alice" else user)
    thread = {"name": "team", "members": {
        "imsg:alice@example.com": {
            "bridge": "imsg", "chat_id": "alice@example.com",
            "user_id": "alice", "person": "alice-canon"},
        "talk:room-42": {
            "bridge": "talk", "chat_id": "room-42",
            "user_id": "alice", "person": "alice-canon"},
    }}
    threads["team"] = thread

    copies = store.expand(thread, "imsg~alice", text="hi")
    targets = {(c.target.bridge, c.target.recipient) for c in copies}
    assert ("talk", "room-42") in targets
    assert ("imsg", "alice@example.com") not in targets
