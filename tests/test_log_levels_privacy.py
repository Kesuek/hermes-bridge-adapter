"""External conformance: INFO+ logs stay clean; DEBUG carries raw details."""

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
from adapter.log import (  # noqa: E402
    bind_trace,
    clear_trace,
    default_hub,
    get_logger,
    trace_excerpt,
)
from adapter.router import Router  # noqa: E402

EMAIL = "alice@example.com"
PHONE = "+491701234567"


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


class _Capture:
    def __init__(self):
        self.records = []

    def emit(self, record):
        self.records.append(record)

    def labels(self, *, level=None, target=None):
        return [
            r.label for r in self.records
            if (level is None or r.level == level)
            and (target is None or r.target == target)
        ]


def _make_adapter(tmp_path):
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    return BridgeAdapter(PlatformConfig(
        enabled=True,
        extra={"bridge_dir": str(bridge_dir), "allow_all": "true"})), bridge_dir


def test_invalid_target_warns_without_identifiers_and_debugs_details():
    cap = _Capture()
    default_hub().add_sink(cap)
    try:
        router = Router(type("H", (), {"_bridges": ["imsg"], "_manifests": {}})())
        router.resolve(f"unknownbridge~{EMAIL}")
        router.resolve(PHONE)
        router.resolve(f"system~{EMAIL}")
    finally:
        default_hub().remove_sink(cap)
    warn = cap.labels(level="warn", target="bridgeadapter://router")
    debug = cap.labels(level="debug", target="bridgeadapter://router")
    assert any("unknown bridge prefix" in line for line in warn)
    assert any("no bridge prefix" in line for line in warn)
    assert any("unknown system module" in line for line in warn)
    for raw in (EMAIL, PHONE):
        assert all(raw not in line for line in warn), warn
        assert any(raw in line for line in debug), debug
    assert all(not line.startswith("Info ") for line in warn)


def test_debug_records_never_enter_the_trace_ring():
    cap = _Capture()
    default_hub().add_sink(cap)
    trace_id = "privacy-debug-trace"
    bind_trace(trace_id)
    try:
        log = get_logger("router")
        log.info("safe info line")
        log.debug("raw secret %s", EMAIL)
    finally:
        default_hub().remove_sink(cap)
        clear_trace()
    excerpt = trace_excerpt(trace_id, limit=20)
    assert any("safe info line" in line for line in excerpt)
    assert all(EMAIL not in line for line in excerpt)
    debug = cap.labels(level="debug", target="bridgeadapter://router")
    assert any(EMAIL in line for line in debug)


def test_quarantine_logs_are_clean_and_detail_only_in_debug_and_entry(tmp_path):
    a, bridge_dir = _make_adapter(tmp_path)
    cap = _Capture()
    default_hub().add_sink(cap)
    trace_id = "privacy-quarantine-trace"
    data = {"id": "m-redact", "sender": EMAIL, "text": "hello"}
    envelope = Envelope.from_wrapper("imsg", data)
    detail = f"Target '{EMAIL}' / '{PHONE}' is not routable"
    bind_trace(trace_id)
    try:
        Router(type("H", (), {"_bridges": ["imsg"], "_manifests": {}})()).resolve(
            f"unknownbridge~{EMAIL}")
        qid = a.quarantine.store(
            "imsg", data, envelope, "invalid_target", detail, trace_id)
    finally:
        default_hub().remove_sink(cap)
        clear_trace()
    quiet = cap.labels(level="info") + cap.labels(level="warn") + cap.labels(level="error")
    assert quiet
    for raw in (EMAIL, PHONE):
        assert all(raw not in line for line in quiet), quiet
    debug = cap.labels(level="debug")
    assert any(detail in line for line in debug)
    entry = json.loads(
        (bridge_dir / "quarantine" / f"{qid}.json").read_text("utf-8"))
    assert entry["detail"] == detail  # operator-only quarantine file keeps it
    assert entry["log_excerpt"]
    for raw in (EMAIL, PHONE):
        assert all(raw not in line for line in entry["log_excerpt"])
    assert all(raw not in line for line in trace_excerpt(trace_id, limit=20)
               for raw in (EMAIL, PHONE))


def test_pipeline_unauthorized_sender_warns_without_address(tmp_path):
    a, bridge_dir = _make_adapter(tmp_path)
    a._extra["allow_all"] = "false"
    a._extra["allowed_users"] = ["imsg~bob@example.com"]
    reg = bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text(
        "name: imsg\ntarget_format: [email]\n", encoding="utf-8")
    a._reconcile_registry_sync()
    a.handle_message = AsyncMock()
    row = tmp_path / "inbox" / "imsg" / "row.json"
    row.parent.mkdir(parents=True, exist_ok=True)
    row.write_text("{}", encoding="utf-8")
    data = {"id": "m-unauth", "sender": EMAIL, "text": "hi",
            "chat_id": "alice@example.com"}
    cap = _Capture()
    default_hub().add_sink(cap)
    try:
        asyncio.run(a._process_incoming("imsg", data, row))
    finally:
        default_hub().remove_sink(cap)
    quiet = (cap.labels(level="info") + cap.labels(level="warn")
             + cap.labels(level="error"))
    assert any("unauthorized bridge sender" in line for line in quiet)
    assert all(EMAIL not in line for line in quiet), quiet
    debug = cap.labels(level="debug")
    assert any(EMAIL in line for line in debug), debug
