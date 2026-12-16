"""Manifest agent_instructions rider on the per-bridge footer.

Wrapper/operator-owned context lines that ride under the routing footer
of NORMAL per-bridge dispatches only — unified threads are exempt
(operator decision 2026-12-08). Caps: 3 lines / 500 chars, overflow
warns + truncates.
"""

import asyncio
import sys
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from adapter import (  # noqa: E402
    AGENT_INSTRUCTION_MAX_CHARS,
    AGENT_INSTRUCTION_MAX_LINES,
    BridgeAdapter,
    BridgeManifest,
    load_manifest,
)

INSTR = ["AUTONOMER BETRIEB (Relay-Task): Keine Rueckfragen, kein clarify.",
         "Fehlende Informationen durch sinnvolle, dokumentierte Annahmen ersetzen."]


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


def _adapter(tmp_path, instructions=None, unified=None):
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir(exist_ok=True)
    cfg = PlatformConfig(enabled=True, extra={"bridge_dir": str(bridge_dir), "allow_all": "true"})
    a = BridgeAdapter(cfg)
    a._manifests["a2a"] = BridgeManifest(
        name="a2a", service="a2a-service",
        target_format=["chat_id"], capabilities=["text"],
        inbound_rules={"echo_marker": "[a2a-service echo]",
                       "drop_empty_from": "a2a-service"},
        agent_instructions=instructions if instructions is not None else INSTR,
    )
    if unified:
        a._unified_threads[unified] = {
            "name": unified, "created_at": "2026-12-08T10:00:00+01:00",
            "created_by": "P1", "aliases": [], "mode": "participant",
            "members": {"a2a:P1": {"handle": "P1", "addresses": []}},
        }
    return a


def _run(a, tmp_path, name, payload, bridge="a2a"):
    async def run():
        return await a._process_incoming(bridge, payload, tmp_path / name)
    return asyncio.run(run())


def _payload(tmp_path, sender="P1", text="Hello agent", chat_id=None):
    return {
        "id": f"m-{chat_id or sender}-{abs(hash(text)) % 100000}",
        "sender": sender, "text": text,
        "chat": {"id": chat_id or sender, "type": "direct"},
    }


# ── manifest parsing ────────────────────────────────────────────────


def test_no_field_is_noop():
    m = load_manifest({"name": "x"})
    assert m.agent_instructions == []


def test_single_string_newlines_split():
    m = load_manifest({"name": "x", "agent_instructions": "a\nb"})
    assert m.agent_instructions == ["a", "b"]


def test_list_accepted_and_stripped():
    m = load_manifest({"name": "x", "agent_instructions": ["  a  ", "", "b"]})
    assert m.agent_instructions == ["a", "b"]


def test_rejects_non_string_non_list():
    with pytest.raises(ValueError):
        load_manifest({"name": "x", "agent_instructions": {"k": "v"}})


def test_line_cap_truncates():
    lines = [f"line{i}" for i in range(10)]
    m = load_manifest({"name": "x", "agent_instructions": lines})
    assert len(m.agent_instructions) == AGENT_INSTRUCTION_MAX_LINES


def test_char_cap_truncates():
    lines = ["x" * 300, "y" * 300]  # 600 > 500
    m = load_manifest({"name": "x", "agent_instructions": lines})
    assert m.agent_instructions == ["x" * 300]
    assert sum(len(v) for v in m.agent_instructions) <= AGENT_INSTRUCTION_MAX_CHARS


# ── footer application ──────────────────────────────────────────────


def test_instructions_ride_on_normal_path(tmp_path):
    a = _adapter(tmp_path)
    a.handle_message = AsyncMock()
    r = _run(a, tmp_path, "n1.json", _payload(tmp_path))
    assert r["delivered_to_agent"] is True
    ev = a.handle_message.await_args.args[0]
    lines = ev.text.splitlines()
    assert lines[0] == "Hello agent"  # payload text stays first
    assert any("Message from P1" in ln for ln in lines[1:])  # routing footer
    instr_line = [ln for ln in lines if ln.startswith("[Instructions (bridge a2a):")]
    assert len(instr_line) == 1
    assert "AUTONOMER BETRIEB" in instr_line[0]
    assert " · " in instr_line[0]  # two manifest lines joined with the separator


def test_instructions_absent_without_manifest_field(tmp_path):
    a = _adapter(tmp_path, instructions=[])
    a.handle_message = AsyncMock()
    _run(a, tmp_path, "n2.json", _payload(tmp_path))
    ev = a.handle_message.await_args.args[0]
    assert "[Instructions (" not in ev.text


def test_unified_path_exempt(tmp_path):
    """Unified dispatch keeps its own footer — no manifest instructions."""
    a = _adapter(tmp_path, unified="Team1")
    a.handle_message = AsyncMock()
    r = _run(a, tmp_path, "u1.json", _payload(tmp_path, chat_id="P1"))
    assert r["delivered_to_agent"] is True
    ev = a.handle_message.await_args.args[0]
    assert "unified thread 'Team1'" in ev.text
    assert "[Instructions (" not in ev.text
