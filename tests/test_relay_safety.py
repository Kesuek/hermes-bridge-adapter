"""Delivery-safety regression suite.

Covers four findings from the post-release review of the outbox/dedup
paths:
- the SDK outbox drain must keep the row when ``send`` reports an
  explicit ``False`` return or raises (at-least-once), while legacy
  ``None`` returns stay fire-and-forget (no infinite retry loop);
- a failed atomic outbox write must not be reported as delivered;
- inbox rows without a ``sender`` are unlinked after the receipt (no
  restart-sweep re-emission);
- buffer paths record the stable id BEFORE unlinking, so a crash
  between the persist and the unlink turns a post-restart re-poll into
  a duplicate drop instead of a double buffer entry.
"""

import asyncio
import json
import sys
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from adapter import BridgeAdapter, BridgeManifest  # noqa: E402
from wrappers.hermes_bridge_sdk.loops import drain_outbox_once  # noqa: E402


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


# ── SDK outbox drain contract ────────────────────────────────────────


def _drain_run(tmp_path, send_ret, raise_exc=False):
    outbox = tmp_path / "outbox"
    outbox.mkdir(exist_ok=True)
    row = outbox / "row1.json"
    row.write_text(json.dumps({"id": "o1", "target": "t1", "text": "hi",
                               "typing": False}), encoding="utf-8")
    calls = []

    def send(target, text, attachments):
        calls.append((target, text))
        if raise_exc:
            raise RuntimeError("boom")
        return send_ret

    drain_outbox_once("tb", send, once=True, outbox_dir=outbox)
    return row, calls


def test_drain_keeps_row_on_false_return(tmp_path):
    row, calls = _drain_run(tmp_path, False)
    assert calls == [("t1", "hi")]
    assert row.exists()  # kept for retry


def test_drain_removes_row_on_none_return(tmp_path):
    """Legacy wrappers return None — fire-and-forget stays unlink-once."""
    row, calls = _drain_run(tmp_path, None)
    assert calls == [("t1", "hi")]
    assert not row.exists()


def test_drain_removes_row_on_true_return(tmp_path):
    row, _ = _drain_run(tmp_path, True)
    assert not row.exists()


def test_drain_keeps_row_on_exception(tmp_path):
    row, _ = _drain_run(tmp_path, True, raise_exc=True)
    assert row.exists()


# ── outbox write failure is not success ──────────────────────────────


def _make_adapter(tmp_path):
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir(exist_ok=True)
    cfg = PlatformConfig(enabled=True, extra={"bridge_dir": str(bridge_dir)})
    a = BridgeAdapter(cfg)
    a._manifests["b1"] = BridgeManifest(
        name="b1", service="b1-service",
        target_format=["chat_id"], capabilities=["text"],
    )
    return a


def test_write_outbox_reports_failure_when_write_fails(tmp_path):
    a = _make_adapter(tmp_path)
    a._atomic_write_json = lambda path, data: False
    res = asyncio.run(a._write_outbox("b1", "tc1", "hello"))
    assert res.success is False
    assert res.error and "not written" in res.error


def test_write_outbox_reports_success_when_written(tmp_path):
    a = _make_adapter(tmp_path)
    res = asyncio.run(a._write_outbox("b1", "tc1", "hello"))
    assert res.success is True
    # the row must exist on disk (message_id is the payload id, the file
    # name is minted independently — assert the row, not the name)
    rows = list((a._bridge_dir / "outbox" / "b1").glob("*.json"))
    assert rows and json.loads(rows[0].read_text())["id"] == res.message_id


# ── missing sender: unlink + receipt ─────────────────────────────────


def test_missing_sender_row_is_unlinked(tmp_path):
    a = _make_adapter(tmp_path)
    inbox = a._bridge_dir / "inbox" / "b1"
    inbox.mkdir(parents=True, exist_ok=True)
    row = inbox / "m_nosender.json"
    row.write_text(json.dumps({"id": "ns1", "text": "hi",
                               "chat": {"id": "tc", "type": "direct"}}),
                   encoding="utf-8")
    rec = asyncio.run(a._process_incoming("b1", {"id": "ns1", "text": "hi",
                                                 "chat": {"id": "tc", "type": "direct"}},
                                          row))
    assert rec["drop_reason"] == "missing_sender"
    assert not row.exists()  # not re-polled forever


# ── buffer pre-stamp: replay drops as duplicate ──────────────────────


def test_silent_buffer_prerecords_id_before_unlink(tmp_path):
    a = _make_adapter(tmp_path)
    a.handle_message = AsyncMock()
    a._is_user_allowed = lambda bridge, uid: True
    a._unified_threads["team"] = {
        "name": "team", "created_at": "2026-12-09T00:00:00+01:00",
        "created_by": "u1", "aliases": [], "mode": "silent",
        "members": {"b1:tc": {"handle": "u1", "addresses": []}},
    }
    inbox = a._bridge_dir / "inbox" / "b1"
    inbox.mkdir(parents=True, exist_ok=True)

    data = {"id": "m42", "sender": "u1", "text": "read along",
            "chat": {"id": "tc", "type": "direct", "name": "team"}}

    async def run(name, payload):
        row = inbox / name
        row.write_text(json.dumps(payload), encoding="utf-8")
        return await a._process_incoming("b1", payload, row)

    rec = asyncio.run(run("m42.json", data))
    assert rec["drop_reason"] == "silent_buffered"
    # the stable id is recorded BEFORE the row is unlinked
    assert "b1~m42" in a._dedup_map
    rec2 = asyncio.run(run("m42_replay.json", dict(data)))
    # simulates the post-crash re-poll of the same message: dropped,
    # NOT buffered a second time
    assert rec2["drop_reason"] == "duplicate_id"
