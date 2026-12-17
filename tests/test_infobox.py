"""Infobox module tests: command-result store, operator gate, system~infobox."""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from adapter import BridgeAdapter  # noqa: E402
from adapter.contracts import Envelope  # noqa: E402
from adapter.infobox import DENIAL_TEXT, Infobox, USAGE_TEXT  # noqa: E402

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


def _make_adapter(tmp_path, extra=None):
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir(parents=True, exist_ok=True)
    base = {"bridge_dir": str(bridge_dir), "allow_all": "true"}
    base.update(extra or {})
    a = BridgeAdapter(PlatformConfig(enabled=True, extra=base))
    return a, bridge_dir


def _register(bridge_dir, name, target_format="chat_id"):
    reg = bridge_dir / "registry"
    reg.mkdir(parents=True, exist_ok=True)
    (reg / f"{name}.yaml").write_text(
        f"name: {name}\ntarget_format: [{target_format}]\n",
        encoding="utf-8")


def _outbox_files(bridge_dir, bridge="imsg"):
    d = bridge_dir / "outbox" / bridge
    return sorted(d.glob("*.json")) if d.exists() else []


def _row(tmp_path, name="row.json"):
    row = tmp_path / "inbox" / "imsg" / name
    row.parent.mkdir(parents=True, exist_ok=True)
    row.write_text("{}", encoding="utf-8")
    return row


def _data(mid="m1", sender="alice@example.com", text=""):
    return {
        "id": mid,
        "type": "message",
        "sender": sender,
        "sender_name": sender,
        "text": text,
        "chat": {"id": "chat-1", "type": "direct"},
    }


def _process(a, bridge, data, row):
    return asyncio.run(a._process_incoming(bridge, data, row))


# ── Store ────────────────────────────────────────────────────────────

def test_infobox_record_entries_and_seq(tmp_path, monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    a, bridge_dir = _make_adapter(tmp_path)
    first = a.infobox.record(
        requester="llm", target="unified~team", command="create",
        ok=True, result="Created unified thread 'team'.",
        text="/unified create team",
    )
    second = a.infobox.record(
        requester="llm", target="unified~team", command="frobnicate",
        ok=True, result="Unknown /unified command 'frobnicate'.",
    )
    assert first["seq"] == 1 and second["seq"] == 2
    stored = json.loads((bridge_dir / "infobox.json").read_text("utf-8"))
    assert [e["seq"] for e in stored["entries"]] == [1, 2]
    assert stored["entries"][0]["command"] == "create"
    assert stored["entries"][0]["ok"] is True
    assert stored["entries"][0]["text"] == "/unified create team"


def test_infobox_entries_cursor_and_limit(tmp_path):
    a, _ = _make_adapter(tmp_path)
    for i in range(1, 6):
        a.infobox.record(
            requester="llm", target="unified~team", command=f"c{i}",
            ok=True, result=f"r{i}",
        )
    all_rows = a.infobox.entries()
    assert [r["seq"] for r in all_rows] == [1, 2, 3, 4, 5]
    assert [r["seq"] for r in a.infobox.entries(since_seq=2)] == [3, 4, 5]
    assert [r["seq"] for r in a.infobox.entries(since_seq=2, limit=2)] == [3, 4]
    assert a.infobox.entries(since_seq=99) == []


def test_infobox_ring_cap_drops_oldest(tmp_path, monkeypatch):
    from adapter import infobox as infobox_module

    monkeypatch.setattr(infobox_module, "MAX_ENTRIES", 3)
    a, _ = _make_adapter(tmp_path)
    for i in range(1, 6):
        a.infobox.record(
            requester="llm", target="unified~team", command=f"c{i}",
            ok=True, result=f"r{i}",
        )
    rows = a.infobox.entries(limit=10)
    assert [r["seq"] for r in rows] == [3, 4, 5]


def test_infobox_corrupt_file_is_empty(tmp_path):
    a, bridge_dir = _make_adapter(tmp_path)
    (bridge_dir / "infobox.json").write_text("{broken", encoding="utf-8")
    assert a.infobox.entries() == []
    entry = a.infobox.record(
        requester="llm", target="unified~team", command="help",
        ok=True, result="help text",
    )
    assert entry["seq"] == 1
    data = json.loads((bridge_dir / "infobox.json").read_text("utf-8"))
    assert [e["seq"] for e in data["entries"]] == [1]


# ── Operator-gated query ─────────────────────────────────────────────

def test_infobox_query_denies_non_operator_exactly(tmp_path, monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    a, _ = _make_adapter(tmp_path)
    a.infobox.record(
        requester="llm", target="unified~team", command="create",
        ok=True, result="created",
    )
    assert a.infobox.query("list", requester=OTHER) == DENIAL_TEXT
    assert a.infobox.query("list", requester=OP) != DENIAL_TEXT


def test_infobox_query_list_and_show_for_operator(tmp_path, monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    a, _ = _make_adapter(tmp_path)
    a.infobox.record(
        requester="llm", target="unified~team", command="create",
        ok=True, result="Created unified thread 'team'.",
        text="/unified create team",
    )
    listed = a.infobox.query("list", requester=OP)
    assert "seq: 1" in listed
    assert "command: create" in listed
    assert "unified~team" in listed
    assert "ok: true" in listed
    paged = a.infobox.query("list since 1", requester=OP)
    assert "No infobox entries." == paged
    shown = a.infobox.query("show 1", requester=OP)
    assert "command: create" in shown
    assert "Created unified thread 'team'." in shown
    assert "text: /unified create team" in shown


def test_infobox_query_usage_and_missing_entry(tmp_path, monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    a, _ = _make_adapter(tmp_path)
    assert a.infobox.query("", requester=OP) == USAGE_TEXT
    assert a.infobox.query("frobnicate", requester=OP) == USAGE_TEXT
    assert a.infobox.query("list since", requester=OP) == USAGE_TEXT
    assert a.infobox.query("list since x", requester=OP) == USAGE_TEXT
    assert a.infobox.query("show x", requester=OP) == USAGE_TEXT
    assert "No infobox entry" in a.infobox.query("show 99", requester=OP)


def test_infobox_query_hook_operator_and_denial(tmp_path, monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    a, _ = _make_adapter(tmp_path)
    a.infobox.record(
        requester="llm", target="unified~team", command="create",
        ok=True, result="created",
    )
    allowed = a.infobox_query("list", on_behalf_of=OP)
    assert "seq: 1" in allowed
    assert a.infobox_query("list", on_behalf_of=OTHER) == DENIAL_TEXT
    assert a.infobox_query("list", on_behalf_of=None) == DENIAL_TEXT
    # Bridge-origin requester: the requester itself decides.
    assert "seq: 1" in a.infobox_query(
        "list", on_behalf_of=OTHER, requester=OP)


# ── system~infobox from a bridge ─────────────────────────────────────

def test_router_accepts_system_infobox():
    from adapter.router import Router

    class _Host:
        _bridges = []
        _manifests = {}

    r = Router(_Host())
    target = r.resolve("system~infobox")
    assert target.scope == "system" and target.module == "infobox"


def test_bridge_system_infobox_operator_reply_outbox(tmp_path, monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    a, bridge_dir = _make_adapter(tmp_path)
    _register(bridge_dir, "imsg", "chat_id")
    a._reconcile_registry_sync()
    a.handle_message = AsyncMock()
    a.infobox.record(
        requester="llm", target="unified~team", command="create",
        ok=True, result="Created unified thread 'team'.",
    )
    row = _row(tmp_path, "query.json")
    data = _data(mid="q1", sender="alice@example.com",
                 text="system~infobox list")
    receipt = _process(a, "imsg", data, row)
    assert a.handle_message.await_count == 0
    outbox = _outbox_files(bridge_dir, "imsg")
    assert len(outbox) == 1
    msg = json.loads(outbox[0].read_text("utf-8"))
    assert msg["target"] == "imsg~alice@example.com"
    assert "seq: 1" in msg["text"]
    assert "command: create" in msg["text"]
    assert receipt["delivered_to_agent"] is False
    assert receipt["drop_reason"] is None
    assert not row.exists()


def test_bridge_system_infobox_non_operator_gets_denial(tmp_path, monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    a, bridge_dir = _make_adapter(tmp_path)
    _register(bridge_dir, "imsg", "chat_id")
    a._reconcile_registry_sync()
    a.handle_message = AsyncMock()
    a.infobox.record(
        requester="llm", target="unified~team", command="create",
        ok=True, result="created",
    )
    row = _row(tmp_path, "deny.json")
    data = _data(mid="q2", sender="mallory", text="system~infobox list")
    _process(a, "imsg", data, row)
    assert a.handle_message.await_count == 0
    outbox = _outbox_files(bridge_dir, "imsg")
    assert len(outbox) == 1
    msg = json.loads(outbox[0].read_text("utf-8"))
    assert msg["text"] == DENIAL_TEXT
    assert msg["target"] == "imsg~mallory"
    assert not row.exists()


def test_bridge_system_infobox_unauthorized_falls_through(tmp_path, monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    a, bridge_dir = _make_adapter(tmp_path, {"allow_all": "false"})
    _register(bridge_dir, "imsg", "chat_id")
    a._reconcile_registry_sync()
    a.handle_message = AsyncMock()
    row = _row(tmp_path, "unauth.json")
    data = _data(mid="q3", sender="alice@example.com",
                 text="system~infobox list")
    _process(a, "imsg", data, row)
    assert a.handle_message.await_count == 1
    assert _outbox_files(bridge_dir, "imsg") == []
    assert not row.exists()


# ── LLM-origin commands record results in the infobox ────────────────

def test_llm_command_result_recorded_not_sent_as_bridge_reply(tmp_path):
    a, bridge_dir = _make_adapter(tmp_path)
    res = asyncio.run(a.send("unified~team", "/unified create team"))
    assert res.success is True
    assert "team" in a.unified_store.threads()
    rows = a.infobox.entries()
    assert len(rows) == 1
    row = rows[0]
    assert row["seq"] == 1
    assert row["requester"] == "llm"
    assert row["target"] == "unified~team"
    assert row["command"] == "create"
    assert row["ok"] is True
    assert "team" in row["result"].lower()
    assert row["text"] == "/unified create team"
    # No outbox write for a non-existent llm bridge / no runtime error.
    assert _outbox_files(bridge_dir, "llm") == []


def test_llm_unknown_and_help_commands_recorded(tmp_path):
    a, _ = _make_adapter(tmp_path)
    res1 = asyncio.run(a.send("unified~team", "/unified frobnicate"))
    res2 = asyncio.run(a.send("unified~team", "/unified help"))
    assert res1.success is True and res2.success is True
    rows = a.infobox.entries()
    assert [r["command"] for r in rows] == ["frobnicate", "help"]
    assert "Unknown /unified command" in rows[0]["result"]
    assert rows[1]["result"]  # help text recorded


def test_bridge_command_reply_validated_before_handler(tmp_path, monkeypatch):
    a, bridge_dir = _make_adapter(tmp_path)
    _register(bridge_dir, "imsg", "chat_id")
    a._reconcile_registry_sync()
    spy = AsyncMock(return_value="created")
    monkeypatch.setattr(a, "_run_create", spy)
    data = {
        "sender": "u1",
        "chat": {"id": "chat-1", "type": "direct"},
        "text": "/unified create team",
    }
    raw, error = a._reply_target("notabridge", data)
    assert raw == "notabridge~chat-1"
    assert error
    with pytest.raises(RuntimeError):
        asyncio.run(a._handle_unified_command("notabridge", data, Path()))
    assert spy.await_count == 0
    # A routable bridge reply still runs the handler and writes the reply.
    raw_ok, error_ok = a._reply_target("imsg", data)
    assert error_ok == "" and raw_ok == "imsg~chat-1"
