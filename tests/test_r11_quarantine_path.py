"""R11: quarantine query must not read files outside the quarantine directory."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

OP = "imsg~alice@example.com"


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


def _make(tmp_path, monkeypatch):
    from adapter import BridgeAdapter
    from gateway.config import PlatformConfig

    monkeypatch.setenv("BRIDGE_OPERATORS", OP)
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    (bridge_dir / "registry").mkdir()
    (bridge_dir / "registry" / "imsg.yaml").write_text(
        "name: imsg\ntarget_format: [email]\n", encoding="utf-8")
    a = BridgeAdapter(PlatformConfig(
        enabled=True,
        extra={"bridge_dir": str(bridge_dir), "allow_all": "true"}))
    (bridge_dir / "quarantine").mkdir(exist_ok=True)
    return a, bridge_dir


def _write(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")


def test_r11_show_and_log_reject_parent_traversal(tmp_path, monkeypatch):
    a, bridge_dir = _make(tmp_path, monkeypatch)
    secret = {
        "qid": "secret",
        "header": {"sender": "SENDER-SECRET"},
        "reason": "r",
        "detail": "SENSITIVE",
        "log_excerpt": ["SECRET LOG"],
    }
    _write(bridge_dir / "secret.json", secret)
    _write(tmp_path / "secret.json", secret)

    for qid in ("../secret", "../../secret", "../identity_map"):
        shown = a.quarantine.query(f"show {qid}", requester=OP)
        assert "SENSITIVE" not in shown
        assert "SENDER-SECRET" not in shown
        assert f"No quarantine entry with id '{qid}'." in shown
        logged = a.quarantine.query(f"log {qid}", requester=OP)
        assert "SECRET LOG" not in logged
        assert f"No quarantine entry with id '{qid}'." in logged


def test_r11_symlink_escape_is_rejected(tmp_path, monkeypatch):
    a, bridge_dir = _make(tmp_path, monkeypatch)
    _write(bridge_dir / "secret.json", {
        "qid": "link", "header": {}, "reason": "r",
        "detail": "SENSITIVE", "log_excerpt": ["SECRET LOG"],
    })
    qdir = bridge_dir / "quarantine"
    qdir.mkdir(exist_ok=True)
    (qdir / "link.json").symlink_to(bridge_dir / "secret.json")

    shown = a.quarantine.query("show link", requester=OP)
    assert "SENSITIVE" not in shown
    assert "No quarantine entry with id 'link'." in shown
    logged = a.quarantine.query("log link", requester=OP)
    assert "SECRET LOG" not in logged


def test_r11_valid_qid_still_works(tmp_path, monkeypatch):
    a, bridge_dir = _make(tmp_path, monkeypatch)
    _write(bridge_dir / "quarantine" / "imsg~m1.json", {
        "qid": "imsg~m1",
        "header": {"bridge": "imsg", "sender": "imsg~alice@example.com"},
        "reason": "invalid_target",
        "detail": "bad target",
        "log_excerpt": ["trace line"],
    })

    shown = a.quarantine.query("show imsg~m1", requester=OP)
    assert "imsg~m1" in shown and "bad target" in shown
    logged = a.quarantine.query("log imsg~m1", requester=OP)
    assert "trace line" in logged


def test_r11_invalid_qid_shapes_are_rejected(tmp_path, monkeypatch):
    a, _ = _make(tmp_path, monkeypatch)
    for qid in ("/etc/passwd", "a\\b", "..", ".hidden", "a/b", "a..b"):
        shown = a.quarantine.query(f"show {qid}", requester=OP)
        assert "No quarantine entry" in shown
