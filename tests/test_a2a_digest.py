"""Tests for the a2a digest distribution (T-061E → T-183 P3).

Since P3 the a2a digest lives in the WRAPPER (SDK engine
``wrappers/hermes_bridge_sdk/a2a_digest.py``, covered in depth by
``test_a2a_digest_engine.py``): requests are coalesced BEFORE the inbox
write, so the core receives only single-message or bundle files and
holds NO a2a digest code paths of its own (``A2A_DIGEST_BRIDGES`` env
and the ``a2a_*`` knob family are gone — opt-in = running the wrapper).

This file pins the core side of that contract:

- core passthrough  — a2a messages dispatch one-by-one (no buffering,
  no buffered receipts) even if a client still sets the legacy env;
- removal proof     — no digest symbols on the adapter;
- bundle files      — an ordinary inbox JSON bundle dispatches as ONE
  routable turn (T-061G: reply_expected=False via the service match);
- T-274 layers      — the ingest ledger and the generic inbound_rules
  echo hook are independent of the digest and keep firing.
"""
import asyncio
import json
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
    """Register ``bridge-adapter`` so Platform("bridge-adapter") resolves."""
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
    """Build a BridgeAdapter wired to a temporary bridge_dir."""
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir(exist_ok=True)
    cfg = PlatformConfig(enabled=True, extra={"bridge_dir": str(bridge_dir)})
    return BridgeAdapter(cfg)


def _with_manifest(a, bridge: str, service: str, inbound_rules=None):
    from adapter import BridgeManifest

    if inbound_rules is None:
        inbound_rules = {
            "echo_marker": "[a2a-service echo]",
            "drop_empty_from": service,
        }
    a._manifests[bridge] = BridgeManifest(
        name=bridge, service=service,
        target_format=["chat_id"], capabilities=["text"],
        inbound_rules=inbound_rules,
    )


# ── Removal proof: the core holds no a2a digest code paths ───────────


def test_core_has_no_a2a_digest_codepaths(tmp_path):
    a = _make_adapter(tmp_path)
    forgone = (
        "_a2a_note_digest", "_a2a_digest_bridges", "_a2a_digest_state",
        "_a2a_param", "_dispatch_a2a_bundle", "_flush_a2a_digests",
        "_a2a_pending_append", "_load_a2a_digest_states",
        "_buffer_profile_series",
    )
    for name in forgone:
        assert not hasattr(a, name), f"core still has {name}"
    for const in ("A2A_BRIDGE_DEFAULT", "A2A_SERIE_GAP", "A2A_DIGEST_WINDOW", "A2A_BURST_CAP"):
        assert not hasattr(a, const), f"core still has {const}"


def test_legacy_digest_env_is_ignored_no_buffering(tmp_path, monkeypatch):
    """A client that still sets A2A_DIGEST_BRIDGES gets pass-through:
    both rapid series messages dispatch as their own turns (no bundle,
    no a2a_digest_buffered receipt)."""
    monkeypatch.setenv("A2A_DIGEST_BRIDGES", "a2a")
    a = _make_adapter(tmp_path)
    a._extra["allow_all"] = "true"
    a.handle_message = AsyncMock()

    async def send(i):
        return await a._process_incoming("a2a", {
            "sender": "PEER", "text": f"m{i}", "id": f"m{i}",
            "chat": {"id": "PEER", "type": "direct"},
        }, tmp_path / f"m{i}.json")

    r1 = asyncio.run(send(1))
    r2 = asyncio.run(send(2))
    assert a.handle_message.await_count == 2
    assert r1["delivered_to_agent"] is True and r1["drop_reason"] is None
    assert r2["delivered_to_agent"] is True and r2["drop_reason"] is None
    # no digest state file was written
    assert not (tmp_path / "bridge" / "a2a_digest_states.json").exists()


# ── Bundle files dispatch on the generic path ────────────────────────


def test_bundle_file_dispatches_as_one_routable_turn(tmp_path):
    """A bundle inbox file (the wrapper engine's exact shape) is ONE turn:
    routable session (a2a~<peer>), T-061G silence semantics, and the
    generic dispatch path's routing context."""
    a = _make_adapter(tmp_path)
    _with_manifest(a, "a2a", "a2a-service")
    a._extra["allow_all"] = "true"
    a.handle_message = AsyncMock()
    bundle_text = (
        "[a2a digest: 2 messages from PEER]\n"
        "[10:42] [PEER] first\n"
        "[10:43] [PEER] second"
    )
    bundle_id = "a2a_digest_abc123"

    async def run():
        return await a._process_incoming("a2a", {
            "id": bundle_id,
            "type": "message",
            "sender": "PEER",
            "text": bundle_text,
            "chat": {"id": "PEER", "type": "direct", "name": "PEER"},
            "attachments": [],
            "reply_to": None,
            "metadata": {"a2a_digest": True, "a2a_digest_count": 2,
                         "dedupe_key": bundle_id},  # engine-stamped (T-274)
        }, tmp_path / "bundle.json")

    receipt = asyncio.run(run())
    assert a.handle_message.await_count == 1
    ev = a.handle_message.await_args.args[0]
    assert bundle_text in ev.text
    assert "Message from PEER, bridge a2a, reply to a2a~PEER" in ev.text
    assert ev.source.chat_id == "a2a~PEER"  # T-061G: routable session
    assert ev.reply_expected is False       # T-061G: silence legitimate
    assert receipt["delivered_to_agent"] is True
    assert receipt["drop_reason"] is None
    assert receipt["dedupe_key"] == bundle_id  # ledger keyed this bundle
    assert a._is_seen_dedupe_key(bundle_id)    # recorded at ingest


def test_bundle_redelivery_is_dropped_by_the_ledger(tmp_path):
    """A replayed bundle file (crash-race redelivery, same engine-stamped
    key) hits the persisted T-274 ledger and is dropped — one turn total."""
    a = _make_adapter(tmp_path)
    _with_manifest(a, "a2a", "a2a-service")
    a._extra["allow_all"] = "true"
    a.handle_message = AsyncMock()
    bundle_id = "a2a_digest_abc123"
    data = {
        "id": bundle_id, "type": "message", "sender": "PEER",
        "text": "[a2a digest: 2 messages from PEER]\n[10:42] [PEER] x",
        "chat": {"id": "PEER", "type": "direct", "name": "PEER"},
        "attachments": [], "reply_to": None,
        "metadata": {"a2a_digest": True, "dedupe_key": bundle_id},
    }

    async def send():
        return await a._process_incoming("a2a", dict(data), tmp_path / "bundle.json")

    r1 = asyncio.run(send())
    assert r1["delivered_to_agent"] is True
    r2 = asyncio.run(send())
    assert a.handle_message.await_count == 1  # still ONE turn
    assert r2["delivered_to_agent"] is False
    assert r2["drop_reason"] == "dedupe_key_seen"  # T-274 layer, not T-100


# ── T-061G/T-274: echo layers unchanged by the digest deletion ───────


def test_echo_marker_empty_payload_dropped(tmp_path):
    """Marker echo with no payload: dropped silently (no turn, receipt)."""
    a = _make_adapter(tmp_path)
    _with_manifest(a, "a2a", "a2a-service")
    a.handle_message = AsyncMock()

    async def run():
        return await a._process_incoming("a2a", {
            "sender": "P1", "text": "[a2a-service echo]   ",
            "chat": {"id": "P1", "type": "direct"},
        }, tmp_path / "e1.json")

    receipt = asyncio.run(run())
    assert a.handle_message.await_count == 0
    assert receipt["delivered_to_agent"] is False
    assert receipt["drop_reason"] == "echo_marker_empty"


def test_echo_marker_real_payload_delivered_stripped(tmp_path):
    """Marker echo carrying a real payload: marker stripped, delivered."""
    a = _make_adapter(tmp_path)
    _with_manifest(a, "a2a", "a2a-service")
    a.handle_message = AsyncMock()

    async def run():
        return await a._process_incoming("a2a", {
            "sender": "P1", "text": "[a2a-service echo] actual content",
            "chat": {"id": "P1", "type": "direct"},
        }, tmp_path / "e2.json")

    receipt = asyncio.run(run())
    assert a.handle_message.await_count == 1
    assert receipt["delivered_to_agent"] is True
    event = a.handle_message.await_args[0][0]
    assert ("[a2a-service echo]") not in event.text
    assert "actual content" in event.text
    # Agent-transport turns: intentional silence is legitimate (T-061G).
    assert event.reply_expected is False


def test_echo_files_still_reach_the_ingest_ledger(tmp_path):
    """Echo-Doppelschicht: a relay-stamped echo copy's ingest ledger entry
    was recorded BEFORE the rules drop (T-274 — the ledger saw it even
    though the turn never happened)."""
    a = _make_adapter(tmp_path)
    _with_manifest(a, "a2a", "a2a-service")
    a.handle_message = AsyncMock()

    async def run():
        return await a._process_incoming("a2a", {
            "sender": "P1", "text": "[a2a-service echo]   ",
            "chat": {"id": "P1", "type": "direct"},
            "metadata": {"dedupe_key": "hop-echo-key"},  # relay-stamped copy
        }, tmp_path / "e1.json")

    receipt = asyncio.run(run())
    assert receipt["drop_reason"] == "echo_marker_empty"
    assert receipt["dedupe_key"] == "hop-echo-key"  # ledger keyed it at ingest
    assert a._is_seen_dedupe_key("hop-echo-key")


def test_agent_service_empty_ack_dropped_media_only_passes(tmp_path):
    """a2a-service empty payload (no attachments) → ack-drop; a media-only
    message (empty text + attachments) still flows."""
    a = _make_adapter(tmp_path)
    _with_manifest(a, "a2a", "a2a-service")
    a.handle_message = AsyncMock()

    async def run1():
        return await a._process_incoming("a2a", {
            "sender": "P1", "text": "",
            "chat": {"id": "P1", "type": "direct"},
        }, tmp_path / "a1.json")

    receipt = asyncio.run(run1())
    assert a.handle_message.await_count == 0
    assert receipt["drop_reason"] == "echo_ack_dropped"

    async def run2():
        return await a._process_incoming("a2a", {
            "sender": "P1", "text": "",
            "attachments": [{"type": "image", "url": "missing"}],
            "chat": {"id": "P1", "type": "direct"},
        }, tmp_path / "a2.json")

    receipt2 = asyncio.run(run2())
    assert a.handle_message.await_count == 1
    assert receipt2["delivered_to_agent"] is True
    # Every a2a-service turn is an agent-transport turn: silence OK.
    event = a.handle_message.await_args[0][0]
    assert event.reply_expected is False


def test_human_bridge_media_message_is_not_dropped(tmp_path):
    """Human-shape bridge (non a2a-service manifest): an empty-text media
    message must NOT hit the ack-drop (media-only turns stay working)."""
    a = _make_adapter(tmp_path)
    a.handle_message = AsyncMock()

    async def run():
        return await a._process_incoming("imsg", {
            "sender": "ronny", "text": "",
            "attachments": [{"type": "image", "url": "img.png"}],
            "chat": {"id": "u1", "type": "direct"},
        }, tmp_path / "h1.json")

    receipt = asyncio.run(run())
    assert a.handle_message.await_count == 1
    assert receipt["delivered_to_agent"] is True


def test_human_bridge_turns_keep_reply_expected_none(tmp_path):
    """Human bridge: no a2a-service manifest → reply_expected stays None."""
    a = _make_adapter(tmp_path)
    a.handle_message = AsyncMock()

    async def run():
        return await a._process_incoming("imsg", {
            "sender": "ronny", "text": "hi",
            "chat": {"id": "u1", "type": "direct"},
        }, tmp_path / "h2.json")

    asyncio.run(run())
    event = a.handle_message.await_args[0][0]
    assert event.reply_expected is None
