"""R13: quarantine write failures are logged truthfully and reported to the infobox.

The dropped inbox row is always unlinked (loss accepted on archive failure);
the failure is logged with qualified fields and recorded as an infobox error
entry for analysis. Successful quarantine stores also report a new-message
entry to the infobox.
"""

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


class _CaptureLog:
    def __init__(self):
        self.records = []

    def info(self, msg, *args, **kwargs):
        self.records.append(("info", msg, args, kwargs))

    def warning(self, msg, *args, **kwargs):
        self.records.append(("warning", msg, args, kwargs))

    def error(self, msg, *args, **kwargs):
        self.records.append(("error", msg, args, kwargs))

    def debug(self, msg, *args, **kwargs):
        self.records.append(("debug", msg, args, kwargs))


def _make_adapter(tmp_path):
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir(parents=True, exist_ok=True)
    (bridge_dir / "registry").mkdir(parents=True, exist_ok=True)
    (bridge_dir / "registry" / "imsg.yaml").write_text(
        "name: imsg\ntarget_format: [chat_id]\n", encoding="utf-8")
    a = BridgeAdapter(PlatformConfig(
        enabled=True,
        extra={"bridge_dir": str(bridge_dir), "allow_all": "true"}))
    a._reconcile_registry_sync()
    a.handle_message = AsyncMock()
    return a, bridge_dir


def _row(tmp_path, name):
    row = tmp_path / "inbox" / "imsg" / name
    row.parent.mkdir(parents=True, exist_ok=True)
    row.write_text("{}", encoding="utf-8")
    return row


def _data(mid, text):
    return {
        "id": mid,
        "type": "message",
        "sender": "alice",
        "sender_name": "alice",
        "text": text,
        "chat": {"id": "chat-1", "type": "direct"},
    }


def _process(a, data, row):
    return asyncio.run(a._process_incoming("imsg", data, row))


def test_quarantine_store_reports_new_message_to_infobox(tmp_path):
    a, bridge_dir = _make_adapter(tmp_path)
    row = _row(tmp_path, "bad.json")
    data = _data("m13", "system~unknown list")

    receipt = _process(a, data, row)

    assert receipt["drop_reason"] == "invalid_target"
    qid = receipt["quarantine_id"]
    assert (bridge_dir / "quarantine" / f"{qid}.json").exists()
    assert not row.exists()

    rows = a.infobox.entries()
    assert len(rows) == 1
    entry = rows[0]
    assert entry["requester"] == "quarantine"
    assert entry["target"] == qid
    assert entry["command"] == "quarantine"
    assert entry["ok"] is True
    assert qid in entry["result"]
    assert "invalid_target" in entry["result"]
    assert entry["text"] == "system~unknown list"


def test_r13_quarantine_write_failure_logs_qualified_and_reports_error(
        tmp_path, monkeypatch):
    a, bridge_dir = _make_adapter(tmp_path)
    capture = _CaptureLog()
    monkeypatch.setattr("adapter.quarantine._log", capture)
    monkeypatch.setattr(
        a.quarantine._store, "write_atomic", lambda *args, **kwargs: False)
    row = _row(tmp_path, "bad.json")
    data = _data("m14", "system~unknown list")
    expected_qid = a.quarantine.qid_for("imsg", data)

    receipt = _process(a, data, row)

    # Inbox row is always dropped; the transaction does not raise.
    assert receipt["drop_reason"] == "invalid_target"
    assert receipt["quarantine_id"] == expected_qid
    assert not row.exists()
    assert not (bridge_dir / "quarantine" / f"{expected_qid}.json").exists()

    errors = [r for r in capture.records if r[0] == "error"]
    assert errors, "quarantine write failure must emit an error log"
    _, msg, args, kwargs = errors[-1]
    rendered = (msg % args) if args else msg
    assert expected_qid in rendered
    assert "write" in rendered.lower()
    assert "invalid_target" in rendered

    rows = a.infobox.entries()
    assert len(rows) == 1
    entry = rows[0]
    assert entry["requester"] == "quarantine"
    assert entry["target"] == expected_qid
    assert entry["command"] == "quarantine_error"
    assert entry["ok"] is False
    assert "write" in entry["result"].lower()
    assert expected_qid in entry["result"]
    assert "invalid_target" in entry["result"]
    assert entry["text"] == "system~unknown list"


def test_r13_quarantine_mkdir_failure_is_logged_and_row_dropped(
        tmp_path, monkeypatch):
    a, bridge_dir = _make_adapter(tmp_path)
    capture = _CaptureLog()
    monkeypatch.setattr("adapter.quarantine._log", capture)

    def _boom(path):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr("adapter.quarantine.mkdir_private", _boom)
    row = _row(tmp_path, "bad.json")
    data = _data("m15", "system~unknown list")

    receipt = _process(a, data, row)

    assert receipt["drop_reason"] == "invalid_target"
    assert not row.exists()
    assert not (bridge_dir / "quarantine").exists()

    errors = [r for r in capture.records if r[0] == "error"]
    assert errors
    _, msg, args, kwargs = errors[-1]
    rendered = (msg % args) if args else msg
    assert "imsg~m15" in rendered
    assert "No space left on device" in rendered
    assert "directory" in rendered.lower() or "mkdir" in rendered.lower()

    entry = a.infobox.entries()[-1]
    assert entry["ok"] is False
    assert entry["command"] == "quarantine_error"
    assert "No space left on device" in entry["result"]


def test_r13_infobox_failure_does_not_break_drop(tmp_path, monkeypatch):
    a, bridge_dir = _make_adapter(tmp_path)
    monkeypatch.setattr(
        a.infobox, "record",
        lambda **kwargs: (_ for _ in ()).throw(OSError("disk full")))
    row = _row(tmp_path, "bad.json")
    data = _data("m16", "system~unknown list")
    expected_qid = a.quarantine.qid_for("imsg", data)

    receipt = _process(a, data, row)

    assert receipt["drop_reason"] == "invalid_target"
    assert not row.exists()
    assert (bridge_dir / "quarantine" / f"{expected_qid}.json").exists()
