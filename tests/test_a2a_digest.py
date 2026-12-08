"""Tests for the a2a digest (T-061E): adaptive coalesce outside unified threads.

``mode=a2a`` — same digest machinery pattern as T-080/T-061, but with its
own state file (``a2a_digest_states.json``), its own flush loop, and no
unified-thread involvement. Runs against the ``adapter`` module directly,
mirroring ``test_unified.py``.

T-061F additions: crash-safe bundle outbox (persist before dispatch, clear
after hand-off, timer recovery pass) and the deliberate post-flush cooldown
divergence — the cooldown gates flushes, never interactive single messages
(direct-messaging design goal: fast interactive turns between agents; the
unified T-080 buffering rule belongs to the mute/read-only regime).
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
    bridge_dir.mkdir()
    cfg = PlatformConfig(enabled=True, extra={"bridge_dir": str(bridge_dir)})
    return BridgeAdapter(cfg)


def _seed_series(a: BridgeAdapter, peer: str = "P1"):
    """pass + buffer pair, then force the window open (elapsed)."""
    assert a._a2a_note_digest(peer, peer, "m1") == "pass"
    assert a._a2a_note_digest(peer, peer, "m2") == "buffer"
    st = a._a2a_digest_state(peer)
    st["digest_until"] = time.time() - 1  # window elapsed before m3 arrives


# ── Bridge selection ────────────────────────────────────────────────


def test_default_bridge_is_a2a(tmp_path):
    a = _make_adapter(tmp_path)
    assert a._a2a_digest_bridges() == frozenset({"a2a"})


def test_env_off_disables_digest(tmp_path, monkeypatch):
    monkeypatch.setenv("A2A_DIGEST_BRIDGES", "off")
    a = _make_adapter(tmp_path)
    assert a._a2a_digest_bridges() == frozenset()


# ── Decision machine ────────────────────────────────────────────────


def test_first_message_passes_quiet_channel(tmp_path):
    a = _make_adapter(tmp_path)
    assert a._a2a_note_digest("PEERONE", "PEERONE", "hello") == "pass"


def test_isolated_message_passes_again(tmp_path):
    a = _make_adapter(tmp_path)
    a._a2a_note_digest("P1", "P1", "m1")
    # backdate the previous inbound so the gap exceeds A2A_SERIE_GAP
    a._a2a_digest_state("P1")["last_inbound_ts"] = time.time() - 120
    assert a._a2a_note_digest("P1", "P1", "m2") == "pass"


def test_series_opens_window_and_buffers(tmp_path):
    a = _make_adapter(tmp_path)
    assert a._a2a_note_digest("P1", "P1", "m1") == "pass"
    assert a._a2a_note_digest("P1", "P1", "m2") == "buffer"
    st = a._a2a_digest_state("P1")
    assert st["state"] == "digesting"
    assert len(st["buffer"]) == 1
    assert st["buffer"][0]["text"] == "m2"


def test_window_elapsed_next_entry_flushes_bundle(tmp_path):
    a = _make_adapter(tmp_path)
    _seed_series(a)
    out = a._a2a_note_digest("P1", "P1", "m3")
    assert out.startswith("[a2a digest: 2 messages")
    assert "m2" in out and "m3" in out


def test_burst_cap_flushes_regardless(tmp_path):
    a = _make_adapter(tmp_path)
    a._a2a_note_digest("P1", "P1", "m1")
    assert a._a2a_note_digest("P1", "P1", "m2") == "buffer"
    st = a._a2a_digest_state("P1")
    st["digest_until"] = time.time() + 9999  # window open forever → cap decides
    for i in range(6):
        assert a._a2a_note_digest("P1", "P1", f"b{i}") == "buffer"
    out = a._a2a_note_digest("P1", "P1", "b7")
    assert out.startswith("[a2a digest: 8 messages")


def test_state_survives_adapter_reload(tmp_path):
    a = _make_adapter(tmp_path)
    a._a2a_note_digest("P1", "P1", "m1")
    a._a2a_note_digest("P1", "P1", "m2")
    from gateway.config import PlatformConfig

    cfg = PlatformConfig(
        enabled=True, extra={"bridge_dir": str(tmp_path / "bridge")}
    )
    b = BridgeAdapter(cfg)
    b._load_a2a_digest_states()
    st = b._a2a_digest_state("P1")
    assert st["state"] == "digesting"
    assert st["buffer"][0]["text"] == "m2"


# ── Timer side ──────────────────────────────────────────────────────


def test_timer_flushes_idle_bundle(tmp_path):
    a = _make_adapter(tmp_path)
    a._a2a_note_digest("P1", "P1", "m1")
    a._a2a_note_digest("P1", "P1", "m2")
    st = a._a2a_digest_state("P1")
    st["digest_until"] = time.time() - 1
    a.handle_message = AsyncMock()
    asyncio.run(a._flush_a2a_digests())
    a.handle_message.assert_awaited_once()
    ev = a.handle_message.await_args.args[0]
    assert "m2" in ev.text
    assert ev.source.chat_id == "a2a~P1"  # T-061G: routable session
    assert ev.source.chat_type == "direct"
    assert a._a2a_digest_state("P1")["state"] == "active"


def test_timer_defers_during_cooldown(tmp_path):
    a = _make_adapter(tmp_path)
    a._a2a_note_digest("P1", "P1", "m1")
    a._a2a_note_digest("P1", "P1", "m2")
    st = a._a2a_digest_state("P1")
    st["cooldown_until"] = time.time() + 9999
    a.handle_message = AsyncMock()
    asyncio.run(a._flush_a2a_digests())
    a.handle_message.assert_not_awaited()
    assert a._a2a_digest_state("P1")["state"] == "digesting"


# ── T-061F: crash-safe bundle outbox ────────────────────────────────


def test_flush_persists_pending_outbox_then_clears_after_handoff(tmp_path):
    a = _make_adapter(tmp_path)
    _seed_series(a)
    text = a._a2a_note_digest("P1", "P1", "m3")
    assert text.startswith("[a2a digest: 2 messages")
    # the flush left the bundle in the pending outbox file until hand-off
    pending_file = tmp_path / "bridge" / "a2a_pending_bundles.json"
    raw = json.loads(pending_file.read_text("utf-8"))
    assert len(raw["bundles"]) == 1
    assert raw["bundles"][0]["peer"] == "P1"
    assert raw["bundles"][0]["text"] == text
    # hand-off: dispatch clears the entry — and the file, when it is empty
    a.handle_message = AsyncMock()
    asyncio.run(a._dispatch_a2a_bundle("P1", text))
    assert a._a2a_pending_entries() == []
    assert not pending_file.exists()


def test_flush_timer_recovers_undelivered_bundle(tmp_path):
    a = _make_adapter(tmp_path)
    # simulate a crash between flush and dispatch: a stale pending entry
    stale = {"id": "a2ab_deadbeef", "peer": "P9", "text": "recovered bundle", "ts": "x"}
    (tmp_path / "bridge" / "a2a_pending_bundles.json").write_text(
        json.dumps([stale]), encoding="utf-8"
    )
    a.handle_message = AsyncMock()
    asyncio.run(a._flush_a2a_digests())
    a.handle_message.assert_awaited_once()
    ev = a.handle_message.await_args.args[0]
    assert ev.text == "recovered bundle"
    assert ev.source.chat_id == "a2a~P9"  # T-061G: routable session
    # delivered → recovered entry cleared
    assert a._a2a_pending_entries() == []


# ── T-061F: deliberately divergent cooldown (interactive stays instant) ──


def test_single_message_after_flush_is_not_gated_by_cooldown(tmp_path):
    a = _make_adapter(tmp_path)
    _seed_series(a)
    text = a._a2a_note_digest("P1", "P1", "m3")
    assert text.startswith("[a2a digest:")  # flushed → cooldown_until set
    st = a._a2a_digest_state("P1")
    assert st["cooldown_until"] > time.time()  # post-flush cooldown active
    # an isolated message within the cooldown window (gap > series gap):
    # the interactive turn must dispatch immediately — the post-flush
    # cooldown gates flushes, never interactive single messages
    st["last_inbound_ts"] = time.time() - 60  # not a series
    assert a._a2a_note_digest("P1", "P1", "solo") == "pass"

# ── T-061G: a2a echo-loop guard + routable bundle sessions ────────────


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


def test_bundle_session_is_routable_and_silent_ok(tmp_path):
    """T-061G: digest bundle turns carry the ROUTABLE chat_id
    (a2a~<peer>) + reply_expected=False — a bare peer id made every
    digest turn a reply-less, non-routable session."""
    a = _make_adapter(tmp_path)
    a.handle_message = AsyncMock()
    asyncio.run(a._dispatch_a2a_bundle("PEERTWO", "[a2a digest: 1 messages from PEERTWO]\nx"))
    event = a.handle_message.await_args[0][0]
    assert event.source.chat_id == "a2a~PEERTWO"
    assert event.reply_expected is False
    # Crash-safe pending entry cleared after the hand-off.
    assert a._a2a_pending_entries() == []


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


# ── T-182: auth BEFORE buffering + real-bridge bundle source ──────────


def _a2a_adapter(tmp_path: Path, allowed: str = "") -> BridgeAdapter:
    """BridgeAdapter with bridge_dir + a2a in the digest set."""
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir(exist_ok=True)
    extra = {"bridge_dir": str(bridge_dir), "allowed_users": allowed}
    cfg = PlatformConfig(enabled=True, extra=extra)
    return BridgeAdapter(cfg)


def test_bridge_provenance_stamped_in_state(tmp_path):
    """T-182: the digest state records the real bridge + chat_type."""
    a = _make_adapter(tmp_path)
    assert a._a2a_note_digest("P1", "P1", "m1", bridge="novaforge") == "pass"
    a._a2a_note_digest("P1", "P1", "m2", bridge="novaforge")
    st = a._a2a_digest_state("P1")
    assert st["bridge"] == "novaforge"
    assert st["chat_type"] == "direct"


def test_burst_pending_entry_carries_bridge(tmp_path):
    """T-182: the crash-safe pending entry keeps bridge provenance."""
    a = _make_adapter(tmp_path)
    a._a2a_note_digest("P1", "P1", "m1", bridge="novaforge")  # pass
    text = ""
    for i in range(2, a.A2A_BURST_CAP + 2):  # buffer reaches burst cap → flush
        out = a._a2a_note_digest("P1", "P1", f"m{i}", bridge="novaforge")
        text = out
    assert text.startswith("[a2a digest:")
    entry = a._a2a_pending_entries()[-1]
    assert entry["bridge"] == "novaforge"
    assert entry["chat_type"] == "direct"


def test_bundle_source_uses_real_bridge(tmp_path):
    """T-182 (teknium #3): bundle source = <bridge>~<peer>, original
    chat_type — no hardcoded a2a~ prefix."""
    a = _make_adapter(tmp_path)
    a.handle_message = AsyncMock()
    asyncio.run(a._dispatch_a2a_bundle(
        "P1", "bundle", bridge="novaforge", chat_type="group",
    ))
    ev = a.handle_message.await_args.args[0]
    assert ev.source.chat_id == "novaforge~P1"
    assert ev.source.chat_type == "group"
    assert ev.source.user_id == "novaforge~P1"


def test_bundle_source_falls_back_to_state_provenance(tmp_path):
    """T-182: recovery pass without explicit bridge reads the state."""
    a = _make_adapter(tmp_path)
    a._a2a_note_digest("P1", "P1", "m1", bridge="novaforge")
    a.handle_message = AsyncMock()
    asyncio.run(a._dispatch_a2a_bundle("P1", "recovered"))
    ev = a.handle_message.await_args.args[0]
    assert ev.source.chat_id == "novaforge~P1"


def test_unauthorized_sender_is_not_buffered(tmp_path, monkeypatch):
    """T-182 (teknium #3): authorize BEFORE buffering — an unauthorized
    sender's message never enters the digest state; it falls through to
    the normal path where the core gate decides."""
    monkeypatch.setenv("A2A_DIGEST_BRIDGES", "a2a")
    a = _a2a_adapter(tmp_path, allowed="a2a~P1")
    a.handle_message = AsyncMock()

    async def run():
        return await a._process_incoming("a2a", {
            "sender": "P2", "text": "hi",
            "chat": {"id": "P2", "type": "direct"},
        }, tmp_path / "u1.json")

    asyncio.run(run())
    # not buffered...
    state = a._a2a_digest_state("P2")
    assert state["buffer"] == []
    assert state["state"] == "active"
    # ...and dispatched straight down the normal path (core gate decides)
    assert a.handle_message.await_count == 1


def test_authorized_sender_is_still_buffered(tmp_path, monkeypatch):
    """T-182: the general flow stays auth → buffer for authorized senders."""
    monkeypatch.setenv("A2A_DIGEST_BRIDGES", "a2a")
    a = _a2a_adapter(tmp_path, allowed="a2a~P1")
    a.handle_message = AsyncMock()

    async def send(peer, text):
        return await a._process_incoming("a2a", {
            "sender": peer, "text": text,
            "chat": {"id": peer, "type": "direct"},
        }, tmp_path / f"u_{peer}_{text}.json")

    # m1: quiet channel → immediate pass-through dispatch (1 turn)
    asyncio.run(send("P1", "hello"))
    # m2 within the series gap → opens the digest window, buffered
    asyncio.run(send("P1", "second"))
    assert a.handle_message.await_count == 1
    state = a._a2a_digest_state("P1")
    assert state["state"] == "digesting"
    assert state["buffer"][0]["text"] == "second"
    assert state["bridge"] == "a2a"


# ── T-182: a2a digest parameters configurable per bridge ─────────────


def test_a2a_param_env_override(tmp_path, monkeypatch):
    a = _make_adapter(tmp_path)
    monkeypatch.setenv("BRIDGE_A2A_SERIE_GAP", "5")
    assert a._a2a_param("a2a", "a2a_serie_gap", 20.0) == 5.0


def test_a2a_param_bridge_extra_wins_over_env(tmp_path, monkeypatch):
    from gateway.config import PlatformConfig

    monkeypatch.setenv("BRIDGE_A2A_SERIE_GAP", "5")
    cfg = PlatformConfig(enabled=True, extra={
        "bridge_dir": str(tmp_path / "b"),
        "bridge_a2a_a2a_serie_gap": "3",
    })
    a = BridgeAdapter(cfg)
    assert a._a2a_param("a2a", "a2a_serie_gap", 20.0) == 3.0


def test_a2a_param_bad_value_uses_default(tmp_path, monkeypatch):
    a = _make_adapter(tmp_path)
    monkeypatch.setenv("BRIDGE_A2A_BURST_CAP", "banana")
    assert a._a2a_param("a2a", "a2a_burst_cap", 8.0) == 8.0


def test_a2a_param_default_when_unset(tmp_path):
    a = _make_adapter(tmp_path)
    assert a._a2a_param("a2a", "a2a_serie_gap", 20.0) == 20.0
