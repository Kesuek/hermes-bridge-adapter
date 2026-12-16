"""Manifest-declared ``inbound_rules`` echo hook (drop-only).

The wrapper declares its own echo policy in its registry manifest; the
core applies it generically at the ingress, before /unified handling and
before the message reaches any digest/turn machinery. Rules may only
NARROW the wrapper's own stream — there is no authorization rule and the
hook can never grant anything (trust boundary).
"""

import asyncio
import sys
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from adapter import BridgeAdapter, BridgeManifest, load_manifest  # noqa: E402

# deployed a2a rules (registry/a2a.yaml, lands with the v2.5.0 deploy)
A2A_RULES = {
    "echo_marker": "[a2a-service echo]",
    "drop_empty_from": "a2a-service",
}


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


def _adapter(tmp_path, bridge="a2a", service="a2a-service", rules=None,
             extra=None):
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir(exist_ok=True)
    cfg = PlatformConfig(enabled=True, extra={"bridge_dir": str(bridge_dir), "allow_all": "true"} | (extra or {}))
    a = BridgeAdapter(cfg)
    if bridge:
        a._manifests[bridge] = BridgeManifest(
            name=bridge, service=service,
            target_format=["chat_id"], capabilities=["text"],
            inbound_rules=rules if rules is not None else A2A_RULES,
        )
    return a


def _run(a, tmp_path, name, payload):
    async def run():
        return await a._process_incoming("a2a", payload, tmp_path / name)
    return asyncio.run(run())


# ── manifest parsing ────────────────────────────────────────────────


def test_load_manifest_without_rules_is_rule_free():
    m = load_manifest({"name": "x"})
    assert m.inbound_rules == {}


def test_load_manifest_parses_all_rules():
    m = load_manifest({
        "name": "x",
        "inbound_rules": {
            "echo_marker": "  [own echo]  ",
            "drop_empty_from": "x-service",
            "drop_own_sender": ["self@x"],
        },
    })
    assert m.inbound_rules["echo_marker"] == "[own echo]"
    assert m.inbound_rules["drop_empty_from"] == "x-service"
    assert m.inbound_rules["drop_own_sender"] == ["self@x"]


def test_load_manifest_unknown_keys_ignored():
    m = load_manifest({"name": "x", "inbound_rules": {"allow_bot_spam": True}})
    assert "allow_bot_spam" not in m.inbound_rules


def test_load_manifest_rejects_non_mapping_rules():
    with pytest.raises(ValueError):
        load_manifest({"name": "x", "inbound_rules": "drop everything"})


def test_drop_own_sender_boolean_warns_and_is_ignored():
    m = load_manifest({"name": "x", "inbound_rules": {"drop_own_sender": True}})
    assert "drop_own_sender" not in m.inbound_rules


# ── rule application at the ingress ─────────────────────────────────


def test_marker_empty_payload_dropped(tmp_path):
    a = _adapter(tmp_path)
    a.handle_message = AsyncMock()
    r = _run(a, tmp_path, "r1.json",
             {"sender": "peer", "text": "[a2a-service echo]   ",
              "chat": {"id": "peer", "type": "direct"}})
    assert a.handle_message.await_count == 0
    assert r["drop_reason"] == "echo_marker_empty"


def test_marker_with_payload_stripped_and_delivered(tmp_path):
    a = _adapter(tmp_path)
    a.handle_message = AsyncMock()
    r = _run(a, tmp_path, "r2.json",
             {"sender": "peer", "text": "[a2a-service echo] real text",
              "chat": {"id": "peer", "type": "direct"}})
    assert a.handle_message.await_count == 1
    assert r["delivered_to_agent"] is True
    ev = a.handle_message.await_args.args[0]
    assert ev.text.splitlines()[0] == "real text"
    assert "[a2a-service echo]" not in ev.text


def test_drop_empty_from_drops_pure_ack_media_only_passes(tmp_path):
    a = _adapter(tmp_path)
    a.handle_message = AsyncMock()
    r = _run(a, tmp_path, "r3.json",
             {"sender": "peer", "text": "", "chat": {"id": "peer", "type": "direct"}})
    assert r["drop_reason"] == "echo_ack_dropped"
    r2 = _run(a, tmp_path, "r4.json",
              {"sender": "peer", "text": "",
               "attachments": [{"type": "image", "url": "x"}],
               "chat": {"id": "peer", "type": "direct"}})
    assert r2["delivered_to_agent"] is True


def test_drop_empty_from_service_scoped(tmp_path):
    """drop_empty_from applies only to the declared service — another
    service's empty turns flow on."""
    a = _adapter(tmp_path, service="other-service")
    a._manifests["a2a"].inbound_rules = {
        "echo_marker": "[a2a-service echo]", "drop_empty_from": "a2a-service",
    }
    a.handle_message = AsyncMock()
    r = _run(a, tmp_path, "r5.json",
             {"sender": "peer", "text": "", "chat": {"id": "peer", "type": "direct"}})
    assert a.handle_message.await_count == 1


def test_drop_own_sender(tmp_path):
    a = _adapter(tmp_path, rules={
        "echo_marker": "[a2a-service echo]",
        "drop_own_sender": ["self-id"],
    })
    a.handle_message = AsyncMock()
    r = _run(a, tmp_path, "r6.json",
             {"sender": "self-id", "text": "hello",
              "chat": {"id": "peer", "type": "direct"}})
    assert r["drop_reason"] == "echo_own_sender"
    # others still flow
    r2 = _run(a, tmp_path, "r7.json",
              {"sender": "peer", "text": "hello",
               "chat": {"id": "peer", "type": "direct"}})
    assert r2["delivered_to_agent"] is True


def test_no_rules_means_no_op(tmp_path):
    """A manifest without inbound_rules behaves exactly as before."""
    a = _adapter(tmp_path, rules={})
    a.handle_message = AsyncMock()
    r = _run(a, tmp_path, "r8.json",
             {"sender": "peer", "text": "[a2a-service echo] untouched",
              "chat": {"id": "peer", "type": "direct"}})
    assert a.handle_message.await_count == 1
    ev = a.handle_message.await_args.args[0]
    assert ev.text.splitlines()[0] == "[a2a-service echo] untouched"


def test_hook_cannot_grant_authorization(tmp_path):
    """Trust boundary: rules only DROP; there is no mechanism for a
    manifest (wrapper-owned) to mark anything authorized. An unknown
    sender's message flows on to the gateway gate (pairing/decline)."""
    rules = dict(A2A_RULES, **{"drop_own_sender": ["stranger-id"]})
    a = _adapter(tmp_path, rules=rules)
    a.handle_message = AsyncMock()
    _run(a, tmp_path, "r9.json",
         {"sender": "peer", "text": "normal message",
          "chat": {"id": "peer", "type": "direct"}})
    assert a.handle_message.await_count == 1
    ev = a.handle_message.await_args.args[0]
    # message reached the event level; the core gateway gate decides next
    assert ev.text.splitlines()[0] == "normal message"


def test_marker_payload_does_not_bypass_own_sender_drop(tmp_path):
    """A listed own-identity sender must not ride a marker-prefixed
    payload past ``drop_own_sender``: the marker is stripped but the
    remaining rules keep evaluating (no guard bypass)."""
    a = _adapter(tmp_path, rules={
        "echo_marker": "[a2a-service echo]",
        "drop_own_sender": ["self-id"],
    })
    a.handle_message = AsyncMock()
    r = _run(a, tmp_path, "r10.json",
             {"sender": "self-id", "text": "[a2a-service echo] real text",
              "chat": {"id": "peer", "type": "direct"}})
    assert r["drop_reason"] == "echo_own_sender"


def test_marker_payload_from_others_still_flows(tmp_path):
    """Non-own senders keep the pre-existing marker semantics: stripped
    payload flows on (unchanged rule order behavior)."""
    a = _adapter(tmp_path, rules={
        "echo_marker": "[a2a-service echo]",
        "drop_own_sender": ["self-id"],
    })
    a.handle_message = AsyncMock()
    r = _run(a, tmp_path, "r11.json",
             {"sender": "peer", "text": "[a2a-service echo] real text",
              "chat": {"id": "peer", "type": "direct"}})
    assert r["delivered_to_agent"] is True
    assert a.handle_message.await_args.args[0].text.splitlines()[0] == "real text"


def test_marker_stripped_text_drives_command_parse(tmp_path):
    """An /unified command riding a marker-stripped payload must be parsed
    from the EFFECTIVE text (the handler reads data["text"]) — the raw
    marker prefix made the subcommand unparseable (unknown-command)."""
    a = _adapter(tmp_path, rules={"echo_marker": "[a2a-service echo]"})
    data = {"sender": "peer", "text": "[a2a-service echo] /unified create TeamA",
            "chat": {"id": "peer", "type": "direct"}}
    receipt, text = a._pi_apply_inbound_rules_gate(
        "a2a", data, tmp_path / "f.json", data["text"])
    assert receipt is None
    a._extra["allow_all"] = "true"
    import asyncio
    asyncio.run(a._pi_unified_command_gate("a2a", data, tmp_path / "f.json", text))
    assert "TeamA" in a._unified_threads
