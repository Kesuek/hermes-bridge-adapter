"""R02: identity storage is address-qualified (``<bridge>~<id>``, schema v2)."""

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
import adapter.identity as identity_module  # noqa: E402


@pytest.fixture(autouse=True)
def _register_platform():
    from gateway.platform_registry import platform_registry
    from adapter import register

    class _Ctx:
        def __init__(self):
            self.names = []

        def register_platform(self, *, name, **kwargs):
            from gateway.platform_registry import PlatformEntry

            platform_registry.register(PlatformEntry(
                name=name,
                adapter_factory=kwargs.get("adapter_factory"),
                check_fn=kwargs.get("check_fn"),
                **{k: v for k, v in kwargs.items()
                   if k not in ("adapter_factory", "check_fn")},
            ))
            self.names.append(name)

    if not platform_registry.is_registered("bridge-adapter"):
        register(_Ctx())
    yield


def _make_adapter(tmp_path: Path) -> BridgeAdapter:
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    cfg = PlatformConfig(enabled=True, extra={"bridge_dir": str(bridge_dir)})
    return BridgeAdapter(cfg)


def _write_identity_map(a: BridgeAdapter, data: dict) -> None:
    (a._bridge_dir / "identity_map.json").write_text(
        json.dumps(data), encoding="utf-8"
    )


def _capture_warnings(monkeypatch) -> list[str]:
    records: list[str] = []

    def _log(level, message, *args, **fields):
        if level == "warn":
            records.append(message % args if args else message)

    monkeypatch.setattr(identity_module._log, "log", _log)
    return records


def test_identity_v1_wrappers_normalized_to_addresses(tmp_path):
    a = _make_adapter(tmp_path)
    _write_identity_map(a, {
        "alex": {
            "aliases": ["u1", "u2"],
            "wrappers": {"imsg": "u1", "talk": "u2"},
        }
    })
    a._load_identity_map()
    assert a._identity_map["alex"] == {
        "addresses": ["imsg~u1", "talk~u2"]
    }
    assert a._lookup_identity("imsg", "u1") == ("alex", True)
    assert a._lookup_identity("talk", "u2") == ("alex", True)
    assert a._resolve_identity("imsg", "u1") == "alex"
    assert a._resolve_identity("talk", "u2") == "alex"


def test_identity_same_raw_id_on_other_bridge_is_not_merged(tmp_path):
    a = _make_adapter(tmp_path)
    a._identity_map = {"alex": {"addresses": ["talk~u2"]}}
    assert a._resolve_identity("imsg", "u2") == "u2"
    assert a._lookup_identity("imsg", "u2") == ("u2", False)
    assert a._lookup_identity("talk", "u2") == ("alex", True)


def test_identity_bare_alias_no_longer_matches(tmp_path, monkeypatch):
    a = _make_adapter(tmp_path)
    _write_identity_map(a, {
        "alex": {"aliases": ["u2"], "wrappers": {"talk": "u2"}}
    })
    warnings = _capture_warnings(monkeypatch)
    a._load_identity_map()
    assert a._lookup_identity("imsg", "u2") == ("u2", False)
    assert a._lookup_identity("talk", "u2") == ("alex", True)
    assert a._identity_map["alex"] == {"addresses": ["talk~u2"]}
    assert any("bare alias" in w for w in warnings)


def test_identity_legacy_list_preserved_not_resolved(tmp_path, monkeypatch):
    a = _make_adapter(tmp_path)
    _write_identity_map(a, {"alex": ["u1", "u2"]})
    warnings = _capture_warnings(monkeypatch)
    a._load_identity_map()
    assert a._lookup_identity("imsg", "u1") == ("u1", False)
    assert a._lookup_identity("talk", "u2") == ("u2", False)
    assert a._resolve_identity("imsg~u1") == "imsg~u1"
    assert any("legacy list" in w for w in warnings)
    a._save_identity_map()
    saved = json.loads((a._bridge_dir / "identity_map.json").read_text("utf-8"))
    assert saved == {"alex": ["u1", "u2"]}


def test_identity_claim_writes_qualified_addresses_only(tmp_path):
    a = _make_adapter(tmp_path)
    a._bridges = ["imsg", "talk"]
    a._load_unified_threads()
    a._load_pending_claims()
    a._load_identity_map()
    a._write_outbox = AsyncMock()
    _write_identity_map(a, {
        "alex": {
            "aliases": ["u1", "talk~u2"],
            "wrappers": {"imsg": "u1"},
        }
    })
    a._load_identity_map()

    asyncio.run(a._cmd_unified_identity_claim(
        "imsg", {"sender": "u1"}, "talk~u2"
    ))
    claim_id = next(iter(a._pending_claims))
    claim = a._pending_claims[claim_id]
    assert claim["source"] == "imsg~u1"
    assert claim["target"] == "talk~u2"
    code = claim["code"]
    result = a._cmd_unified_identity_confirm("talk", {"sender": "u2"}, code)
    assert "confirmed" in result.lower()

    saved = json.loads((a._bridge_dir / "identity_map.json").read_text("utf-8"))
    assert saved == {
        "alex": {"addresses": ["imsg~u1", "talk~u2"]}
    }
    assert "aliases" not in saved["alex"]
    assert "wrappers" not in saved["alex"]
    for addr in saved["alex"]["addresses"]:
        assert "~" in addr

    # Re-confirm the same pair: addresses stay deduplicated.
    asyncio.run(a._cmd_unified_identity_claim(
        "imsg", {"sender": "u1"}, "talk~u2"
    ))
    claim_id = next(iter(a._pending_claims))
    code = a._pending_claims[claim_id]["code"]
    result = a._cmd_unified_identity_confirm("talk", {"sender": "u2"}, code)
    assert "confirmed" in result.lower()
    saved = json.loads((a._bridge_dir / "identity_map.json").read_text("utf-8"))
    assert saved == {
        "alex": {"addresses": ["imsg~u1", "talk~u2"]}
    }


def test_identity_roundtrip_save_load_v2(tmp_path):
    a = _make_adapter(tmp_path)
    a._identity_map = {
        "alex": {"addresses": ["imsg~u1", "talk~u2"]},
        "anja": {"addresses": ["imsg~u2"]},
    }
    a._save_identity_map()
    a._identity_map = {}
    a._load_identity_map()
    assert a._identity_map == {
        "alex": {"addresses": ["imsg~u1", "talk~u2"]},
        "anja": {"addresses": ["imsg~u2"]},
    }
    assert a._resolve_unified_handle("imsg", "u1") == "unified~u1"
    a._usernames = {"alex": "Alex"}
    assert a._resolve_unified_handle("imsg", "u1") == "unified~Alex"
    # Same raw id on a foreign bridge is not the mapped person.
    assert a._resolve_unified_handle("imsg", "u2") == "unified~u2"
