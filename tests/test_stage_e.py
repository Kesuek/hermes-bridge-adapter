"""Stage E tests: operator gate, log trace, quarantine disposition and queries."""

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
from adapter.config import BridgeManifest  # noqa: E402
from adapter.contracts import Envelope  # noqa: E402
from adapter.log import (  # noqa: E402
    bind_trace,
    clear_trace,
    current_trace,
    default_hub,
    get_logger,
    trace_excerpt,
)
from adapter.operator import Operator  # noqa: E402
from adapter.quarantine import DENIAL_TEXT, Quarantine  # noqa: E402
from adapter.router import Router  # noqa: E402

OP = "imsg~alice@example.com"
OTHER = "imsg~mallory@example.com"
DENIAL = "You are not authorized to use this module."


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
    clear_trace()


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
        f"name: {name}\ntarget_format: [{target_format}]\n", encoding="utf-8")


def _outbox_files(bridge_dir, bridge="imsg"):
    d = bridge_dir / "outbox" / bridge
    return sorted(d.glob("*.json")) if d.exists() else []


def _row(tmp_path, name="row.json"):
    row = tmp_path / "inbox" / "imsg" / name
    row.parent.mkdir(parents=True, exist_ok=True)
    row.write_text("{}", encoding="utf-8")
    return row


def _process(a, bridge, data, row):
    return asyncio.run(a._process_incoming(bridge, data, row))


class _Capture:
    def __init__(self):
        self.records = []

    def emit(self, record):
        self.records.append(record)


# ── Operator gate ────────────────────────────────────────────────────

def test_operator_parses_env_list(monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", "imsg~alice@example.com, talk~bob")
    op = Operator()
    assert op.is_operator(OP) is True
    assert op.is_operator("talk~bob") is True
    assert op.is_operator("talk~carol") is False


def test_operator_fail_closed_unset(monkeypatch):
    monkeypatch.delenv("BRIDGE_OPERATORS", raising=False)
    op = Operator()
    assert op.is_operator(OP) is False
    gate = op.require(OP)
    assert not gate.passed


@pytest.mark.parametrize("raw", ["", "   ", ",", " , , "])
def test_operator_fail_closed_empty_and_whitespace(monkeypatch, raw):
    monkeypatch.setenv("BRIDGE_OPERATORS", raw)
    op = Operator()
    assert op.is_operator(OP) is False
    assert not op.require(OP).passed


def test_operator_exact_qualification_and_whitespace(monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", "imsg~alice@example.com, barename")
    op = Operator()
    assert op.is_operator(OP) is True
    assert op.is_operator(" " + OP) is False
    assert op.is_operator(OP + " ") is False
    assert op.is_operator("alice@example.com") is False
    assert op.is_operator("talk~alice@example.com") is False
    # Unqualified env entries never grant anything.
    assert op.is_operator("barename") is False


def test_operator_require_bridge_origin_uses_requester(monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    op = Operator()
    assert op.require(OP).passed is True
    denied = op.require(OTHER)
    assert denied.passed is False
    assert denied.drop_reason == "not_operator"


def test_operator_require_llm_uses_on_behalf_of(monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    op = Operator()
    assert op.require("llm", on_behalf_of=OP).passed is True
    denied = op.require("llm", on_behalf_of=OTHER)
    assert denied.passed is False
    # A bridge-origin requester is never overridden by on_behalf_of.
    assert op.require(OTHER, on_behalf_of=OP).passed is False


def test_operator_require_llm_without_on_behalf_of_denied(monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    op = Operator()
    assert op.require("llm").passed is False
    assert op.require("llm", on_behalf_of=None).passed is False
    assert op.require("llm", on_behalf_of="").passed is False


@pytest.mark.parametrize("requester", ["cron", "system"])
def test_operator_require_cron_and_system_allowed(monkeypatch, requester):
    monkeypatch.delenv("BRIDGE_OPERATORS", raising=False)
    assert Operator().require(requester).passed is True


def test_operator_require_logs_decision_lines(monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    cap = _Capture()
    default_hub().add_sink(cap)
    try:
        op = Operator()
        op.require(OP)
        op.require("llm", on_behalf_of=OTHER)
    finally:
        default_hub().remove_sink(cap)
    info_labels = [r.label for r in cap.records
                   if r.target == "bridgeadapter://operator" and r.level != "debug"]
    debug_labels = [r.label for r in cap.records
                    if r.target == "bridgeadapter://operator" and r.level == "debug"]
    assert any("allowed origin=bridge" in line for line in info_labels)
    assert any("denied origin=llm" in line for line in info_labels)
    assert all(OP not in line and OTHER not in line for line in info_labels)
    assert any(f"allowed requester={OP} on_behalf_of=" in line for line in debug_labels)
    assert any(f"denied requester=llm on_behalf_of={OTHER}" in line for line in debug_labels)


def test_operator_never_raises_on_odd_input(monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    op = Operator()
    assert op.is_operator(None) is False
    assert op.is_operator(123) is False
    assert not op.require(None).passed
    assert not op.require("llm", on_behalf_of=object()).passed


# ── Log trace ────────────────────────────────────────────────────────

def test_trace_binding_captures_log_lines():
    tid = "stage-e-trace-capture"
    bind_trace(tid)
    try:
        assert current_trace() == tid
        get_logger("router").info("trace line alpha")
        excerpt = trace_excerpt(tid)
        assert any("trace line alpha" in line for line in excerpt)
        assert all("bridgeadapter://router" in line for line in excerpt)
    finally:
        clear_trace()


def test_trace_excerpt_truncates_to_limit():
    tid = "stage-e-trace-limit"
    bind_trace(tid)
    try:
        log = get_logger("router")
        for i in range(60):
            log.info("numbered line %d", i)
        full = trace_excerpt(tid, limit=60)
        assert len(full) == 60
        short = trace_excerpt(tid)
        assert len(short) == 40
        assert "numbered line 59" in short[-1]
        assert "numbered line 20" in short[0]
    finally:
        clear_trace()


def test_trace_ring_is_bounded():
    tid = "stage-e-trace-ring"
    bind_trace(tid)
    try:
        log = get_logger("router")
        for i in range(260):
            log.info("ring line %d", i)
        excerpt = trace_excerpt(tid, limit=1000)
        assert len(excerpt) == 200
        assert "ring line 259" in excerpt[-1]
        assert "ring line 59" not in "\n".join(excerpt)
    finally:
        clear_trace()


def test_trace_clear_stops_capture():
    tid = "stage-e-trace-clear"
    bind_trace(tid)
    get_logger("router").info("before clear")
    clear_trace()
    assert current_trace() is None
    get_logger("router").info("after clear")
    excerpt = trace_excerpt(tid)
    assert any("before clear" in line for line in excerpt)
    assert not any("after clear" in line for line in excerpt)


def test_trace_without_binding_captures_nothing():
    clear_trace()
    get_logger("router").info("untraced line")
    assert trace_excerpt("stage-e-never-bound") == []


# ── Router system scope ──────────────────────────────────────────────

class _Host:
    def __init__(self, manifests=None):
        self._manifests = manifests or {}
        self._bridges = list(self._manifests)


def _router():
    return Router(_Host(manifests={
        "imsg": BridgeManifest(name="imsg", target_format=["email"]),
        "talk": BridgeManifest(name="talk", target_format=["chat_id"]),
    }))


def test_router_resolves_system_scope_and_decides_system_kind():
    r = _router()
    target = r.resolve("system~quarantine")
    assert target.scope == "system"
    assert target.session == "system~quarantine"
    decision = r.decide(target)
    assert decision.kind == "system"
    assert decision.target == "quarantine"


def test_router_unknown_system_module_drops():
    target = _router().resolve("system~unknown")
    assert target.scope == "drop"
    assert target.drop_reason == "invalid_target"
    assert "system module" in (target.detail or "").lower()


def test_router_empty_system_module_drops():
    target = _router().resolve("system~")
    assert target.scope == "drop"
    assert target.drop_reason == "invalid_target"


def test_router_legacy_grammar_unchanged():
    r = _router()
    assert r.resolve("imsg~alice@example.com").scope == "bridge"
    assert r.resolve("imsg~alice").scope == "drop"
    assert r.resolve("nope~x").scope == "drop"
    assert r.resolve("unified~team").scope == "unified"
    assert r.resolve("llm").scope == "llm"
    assert r.resolve("").scope == "llm"
    assert r.resolve(None).scope == "llm"


# ── Quarantine store ─────────────────────────────────────────────────

def _data(mid="m1", sender="alice", text="hi", **kw):
    base = {
        "id": mid, "sender": sender, "sender_name": sender.capitalize(),
        "text": text, "timestamp": "2026-12-16T10:00:00Z",
        "chat": {"id": "u1", "type": "direct"}, "thread_id": "t-root",
    }
    base.update(kw)
    return base


def test_quarantine_store_writes_entry_atomically(tmp_path, monkeypatch):
    a, bridge_dir = _make_adapter(tmp_path)
    captured = []
    import os as _os

    real_replace = _os.replace

    def spy(src, dst):
        captured.append((Path(src).name, Path(dst).name))
        return real_replace(src, dst)

    monkeypatch.setattr(_os, "replace", spy)
    data = _data(mid="m@1")
    envelope = Envelope.from_wrapper("imsg", data)
    qid = a.quarantine.store(
        "imsg", data, envelope, "invalid_target", "not routable", None)
    assert qid.startswith("imsg~")
    assert "/" not in qid
    path = bridge_dir / "quarantine" / f"{qid}.json"
    assert path.exists()
    assert any(dst == path.name and src.endswith(".tmp")
               for src, dst in captured)
    entry = json.loads(path.read_text("utf-8"))
    assert entry["qid"] == qid
    assert entry["message_id"] == "m@1"
    assert entry["reason"] == "invalid_target"
    assert entry["detail"] == "not routable"
    assert entry["state"] == "new"
    assert entry["stored_at"]
    assert entry["log_excerpt"] == []
    header = entry["header"]
    assert header["bridge"] == "imsg"
    assert header["sender"] == "imsg~alice"
    assert header["chat_id"] == "u1"
    assert header["chat_type"] == "direct"
    assert header["thread_id"] == "t-root"
    assert header["timestamp"] == "2026-12-16T10:00:00Z"


def test_quarantine_store_log_excerpt_from_bound_trace(tmp_path):
    a, bridge_dir = _make_adapter(tmp_path)
    data = _data(mid="m-trace")
    envelope = Envelope.from_wrapper("imsg", data)
    trace_id = a.quarantine.qid_for("imsg", data)
    bind_trace(trace_id)
    try:
        log = get_logger("router")
        for i in range(60):
            log.info("trace only line %d", i)
        qid = a.quarantine.store(
            "imsg", data, envelope, "invalid_target", "d", trace_id)
    finally:
        clear_trace()
    entry = json.loads(
        (bridge_dir / "quarantine" / f"{qid}.json").read_text("utf-8"))
    assert len(entry["log_excerpt"]) == 40
    assert any("trace only line 59" in line for line in entry["log_excerpt"])


def test_pipeline_invalid_target_lands_in_quarantine(tmp_path):
    a, bridge_dir = _make_adapter(tmp_path)
    _register(bridge_dir, "imsg", "chat_id")
    a._reconcile_registry_sync()
    a.handle_message = AsyncMock()
    row = _row(tmp_path, "bad.json")
    data = _data(mid="m9", text="system~unknown list")
    receipt = _process(a, "imsg", data, row)
    assert receipt["delivered_to_agent"] is False
    assert receipt["drop_reason"] == "invalid_target"
    qid = receipt["quarantine_id"]
    path = bridge_dir / "quarantine" / f"{qid}.json"
    assert path.exists()
    entry = json.loads(path.read_text("utf-8"))
    assert entry["qid"] == qid
    assert entry["message_id"] == "m9"
    assert entry["reason"] == "invalid_target"
    assert "system module" in entry["detail"].lower()
    assert a.handle_message.await_count == 0
    assert not row.exists()  # row unlinked, no retry


def test_pipeline_rules_drop_lands_in_quarantine(tmp_path):
    a, bridge_dir = _make_adapter(tmp_path)
    a._manifests["a2a"] = BridgeManifest(
        name="a2a", service="a2a-service", target_format=["chat_id"],
        capabilities=["text"],
        inbound_rules={"echo_marker": "[echo]"},
    )
    a.handle_message = AsyncMock()
    row = _row(tmp_path, "echo.json")
    data = _data(mid="e1", sender="P1", text="[echo]   ",
                 chat={"id": "P1", "type": "direct"})
    receipt = _process(a, "a2a", data, row)
    assert receipt["delivered_to_agent"] is False
    assert receipt["drop_reason"] == "echo_marker_empty"
    qid = receipt["quarantine_id"]
    entry = json.loads(
        (bridge_dir / "quarantine" / f"{qid}.json").read_text("utf-8"))
    assert entry["reason"] == "echo_marker_empty"
    assert entry["header"]["sender"] == "a2a~P1"
    assert any("echo_marker_empty" in line for line in entry["log_excerpt"])
    assert not row.exists()


# ── Quarantine query ─────────────────────────────────────────────────

def _stored(a, mid="m1", reason="invalid_target", detail="detail text"):
    data = _data(mid=mid)
    envelope = Envelope.from_wrapper("imsg", data)
    return a.quarantine.store("imsg", data, envelope, reason, detail, None)


def test_quarantine_query_denies_non_operator_exactly(tmp_path, monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    a, _ = _make_adapter(tmp_path)
    qid = _stored(a)
    cap = _Capture()
    default_hub().add_sink(cap)
    try:
        out = a.quarantine.query("show " + qid, requester=OTHER)
    finally:
        default_hub().remove_sink(cap)
    assert out == "You are not authorized to use this module."
    assert out == DENIAL
    assert DENIAL_TEXT == DENIAL
    assert qid not in out and "invalid_target" not in out
    info_labels = [r.label for r in cap.records
                   if r.target == "bridgeadapter://operator" and r.level != "debug"]
    assert any("denied origin=bridge" in line for line in info_labels)
    assert all(OTHER not in line for line in info_labels)


def test_quarantine_query_operator_list(tmp_path, monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    a, _ = _make_adapter(tmp_path)
    q1 = _stored(a, mid="m-old", reason="invalid_target", detail="d1")
    q2 = _stored(a, mid="m-new", reason="echo_marker_empty", detail="d2")
    out = a.quarantine.query("list", requester=OP)
    assert q1 in out and q2 in out
    assert "m-old" in out and "m-new" in out
    assert "imsg~alice" in out
    assert "invalid_target" in out and "echo_marker_empty" in out
    # Newest first.
    assert out.index(q2) < out.index(q1)


def test_quarantine_query_operator_show(tmp_path, monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    a, _ = _make_adapter(tmp_path)
    data = _data(mid="m-show")
    envelope = Envelope.from_wrapper("imsg", data)
    trace_id = a.quarantine.qid_for("imsg", data)
    bind_trace(trace_id)
    try:
        get_logger("router").info("show-case trace marker")
        qid = a.quarantine.store(
            "imsg", data, envelope, "invalid_target", "show detail", trace_id)
    finally:
        clear_trace()
    out = a.quarantine.query("show " + qid, requester=OP)
    assert "m-show" in out
    assert "imsg~alice" in out
    assert "u1" in out
    assert "direct" in out
    assert "invalid_target" in out
    assert "show detail" in out
    assert "show-case trace marker" in out


def test_quarantine_query_operator_log(tmp_path, monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    a, _ = _make_adapter(tmp_path)
    data = _data(mid="m-log")
    envelope = Envelope.from_wrapper("imsg", data)
    trace_id = a.quarantine.qid_for("imsg", data)
    bind_trace(trace_id)
    try:
        get_logger("router").info("log-only trace marker")
        qid = a.quarantine.store(
            "imsg", data, envelope, "invalid_target", "hidden detail", trace_id)
    finally:
        clear_trace()
    out = a.quarantine.query("log " + qid, requester=OP)
    assert "log-only trace marker" in out
    assert "hidden detail" not in out


def test_quarantine_query_unknown_id_and_usage(tmp_path, monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    a, _ = _make_adapter(tmp_path)
    unknown = a.quarantine.query("show imsg~doesnotexist", requester=OP)
    assert "imsg~doesnotexist" in unknown
    assert "no quarantine entry" in unknown.lower()
    usage = a.quarantine.query("", requester=OP)
    assert "list" in usage and "show" in usage and "log" in usage
    assert a.quarantine.query("frobnicate", requester=OP) == usage


def test_system_query_hook_operator_and_denial(tmp_path, monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    a, _ = _make_adapter(tmp_path)
    qid = _stored(a, mid="m-hook")
    allowed = a.system_query("list", on_behalf_of=OP)
    assert qid in allowed
    assert a.system_query("list", on_behalf_of=OTHER) == DENIAL
    assert a.system_query("list", on_behalf_of=None) == DENIAL
    # Bridge-origin requester: the requester itself decides, on_behalf_of
    # is never consulted.
    assert qid in a.system_query("list", on_behalf_of=OTHER, requester=OP)


# ── System target from bridge ────────────────────────────────────────

def test_bridge_system_query_operator_reply_outbox(tmp_path, monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    a, bridge_dir = _make_adapter(tmp_path)
    _register(bridge_dir, "imsg", "chat_id")
    a._reconcile_registry_sync()
    a.handle_message = AsyncMock()
    qid = _stored(a, mid="m-queried", reason="invalid_target", detail="d")
    row = _row(tmp_path, "query.json")
    data = _data(mid="q1", sender="alice@example.com",
                 text="system~quarantine list")
    receipt = _process(a, "imsg", data, row)
    assert a.handle_message.await_count == 0
    outbox = _outbox_files(bridge_dir, "imsg")
    assert len(outbox) == 1
    msg = json.loads(outbox[0].read_text("utf-8"))
    assert msg["target"] == "imsg~alice@example.com"
    assert qid in msg["text"] and "m-queried" in msg["text"]
    assert receipt["delivered_to_agent"] is False
    assert receipt["drop_reason"] is None  # answered, not dropped
    assert "quarantine_id" not in receipt
    assert qid in {p.stem for p in (bridge_dir / "quarantine").glob("*.json")}
    assert len(list((bridge_dir / "quarantine").glob("*.json"))) == 1
    assert not row.exists()


def test_bridge_system_query_non_operator_gets_denial(tmp_path, monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    a, bridge_dir = _make_adapter(tmp_path)
    _register(bridge_dir, "imsg", "chat_id")
    a._reconcile_registry_sync()
    a.handle_message = AsyncMock()
    _stored(a, mid="m-hidden")
    row = _row(tmp_path, "deny.json")
    data = _data(mid="q2", sender="mallory", text="system~quarantine list")
    receipt = _process(a, "imsg", data, row)
    assert a.handle_message.await_count == 0
    outbox = _outbox_files(bridge_dir, "imsg")
    assert len(outbox) == 1
    msg = json.loads(outbox[0].read_text("utf-8"))
    assert msg["text"] == DENIAL
    assert msg["target"] == "imsg~mallory"
    assert receipt["delivered_to_agent"] is False
    assert not row.exists()


def test_bridge_system_query_unauthorized_falls_through(tmp_path, monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    a, bridge_dir = _make_adapter(tmp_path, {"allow_all": "false"})
    _register(bridge_dir, "imsg", "chat_id")
    a._reconcile_registry_sync()
    a.handle_message = AsyncMock()
    _stored(a, mid="m-secret")
    row = _row(tmp_path, "unauth.json")
    data = _data(mid="q3", sender="alice@example.com",
                 text="system~quarantine list")
    _process(a, "imsg", data, row)
    # Not answered via the system path: falls through to the gateway.
    assert a.handle_message.await_count == 1
    event = a.handle_message.await_args[0][0]
    assert "system~quarantine list" in event.text
    assert _outbox_files(bridge_dir, "imsg") == []
    assert len(list((bridge_dir / "quarantine").glob("*.json"))) == 1
    assert not row.exists()


def test_bridge_system_query_show_full_excerpt(tmp_path, monkeypatch):
    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    a, bridge_dir = _make_adapter(tmp_path)
    _register(bridge_dir, "imsg", "chat_id")
    a._reconcile_registry_sync()
    a.handle_message = AsyncMock()
    data = _data(mid="m-full")
    envelope = Envelope.from_wrapper("imsg", data)
    trace_id = a.quarantine.qid_for("imsg", data)
    bind_trace(trace_id)
    try:
        get_logger("router").info("full-excerpt marker")
        qid = a.quarantine.store(
            "imsg", data, envelope, "invalid_target", "full detail", trace_id)
    finally:
        clear_trace()
    row = _row(tmp_path, "show.json")
    query = _data(mid="q4", sender="alice@example.com",
                  text=f"system~quarantine show {qid}")
    _process(a, "imsg", query, row)
    msg = json.loads(_outbox_files(bridge_dir, "imsg")[0].read_text("utf-8"))
    assert "m-full" in msg["text"]
    assert "full detail" in msg["text"]
    assert "full-excerpt marker" in msg["text"]
    assert not row.exists()
