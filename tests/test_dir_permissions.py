"""Adapter-created directories are owner-only (0700).

``mkdir`` without a mode derives its permissions from the process umask.
The adapter must force 0700 on every directory it creates under the
bridge dir, independent of the umask it happens to run under. All tests
here run the whole creation pass under umask 000 (the permissive worst
case): a plain ``mkdir`` would produce 0777 dirs in that state, so a
passing 0700 assertion can only come from the explicit chmod, not from
a lucky umask.
"""
import asyncio
import os
import shutil
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from gateway.config import PlatformConfig

from adapter import BridgeAdapter
from adapter.processing import _standalone_send


def _mode0(p: Path) -> int:
    return p.stat().st_mode & 0o777


@pytest.fixture()
def _permissive_umask():
    """Run the test under umask 000 — see module docstring."""
    old = os.umask(0o000)
    try:
        yield
    finally:
        os.umask(old)


@pytest.fixture()
def _register_platform():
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
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    return BridgeAdapter(
        PlatformConfig(enabled=True, extra={"bridge_dir": str(bridge_dir)}))


def _register_bridge(a, bridge="imsg"):
    """Register a bridge manifest (same pattern as test_sdk_delivery.py)."""
    reg = a._bridge_dir / "registry"
    reg.mkdir(parents=True, exist_ok=True)
    (reg / f"{bridge}.yaml").write_text(
        f"name: {bridge}\ntarget_format: [chat_id]\n", encoding="utf-8")
    a._reconcile_registry_sync()
    a._extra["allow_all"] = "true"


# ── register tree (ingress._register_bridge) ─────────────────────────


def test_register_bridge_tree_is_0700(_permissive_umask, _register_platform,
                                      tmp_path):
    a = _make_adapter(tmp_path)
    _register_bridge(a, "imsg")
    bridge = a._bridge_dir
    for leaf in (
        bridge / "inbox" / "imsg",
        bridge / "outbox" / "imsg",
        bridge / "status" / "imsg",
        bridge / "media" / "imsg" / "incoming",
        bridge / "media" / "imsg" / "outgoing",
    ):
        assert leaf.is_dir(), leaf
        assert _mode0(leaf) == 0o700, leaf


# ── outbox write (delivery._write_outbox) ────────────────────────────


def test_write_outbox_dir_is_0700(_permissive_umask, _register_platform,
                                  tmp_path):
    a = _make_adapter(tmp_path)
    r = asyncio.run(a._write_outbox("imsg", "chat1", "hi"))
    assert r.success
    outbox = tmp_path / "bridge" / "outbox" / "imsg"
    assert outbox.is_dir()
    assert _mode0(outbox) == 0o700


# ── delivery receipts dir (delivery._write_delivery_receipt) ─────────


def test_delivery_receipts_dir_is_0700(_permissive_umask, _register_platform,
                                       tmp_path):
    a = _make_adapter(tmp_path)
    a._write_delivery_receipt(
        "imsg", {"id": "m1", "sender": "x", "text": "hi"},
        a._bridge_dir / "inbox" / "m1.json", delivered=False, reason="probe",
    )
    d = a._bridge_dir / "delivery_receipts"
    assert d.is_dir()
    assert _mode0(d) == 0o700


# ── media target dir (delivery._copy_to_media_dir) ───────────────────


def test_copy_to_media_target_dir_is_0700(_permissive_umask,
                                          _register_platform, tmp_path):
    a = _make_adapter(tmp_path)
    src = a._bridge_dir / "scratch.bin"
    src.write_bytes(b"\x00\x01\x02")
    rel = a._copy_to_media_dir("imsg", str(src), "m1", "outgoing")
    assert rel
    target_dir = a._bridge_dir / "media" / "imsg" / "outgoing"
    assert target_dir.is_dir()
    assert _mode0(target_dir) == 0o700


# ── media dirs on demand (delivery._ensure_media_dirs) ───────────────


def test_ensure_media_dirs_is_0700(_permissive_umask, _register_platform,
                                   tmp_path):
    a = _make_adapter(tmp_path)
    _register_bridge(a)
    media = a._bridge_dir / "media"
    shutil.rmtree(media)  # recreate through the on-demand path
    a._ensure_media_dirs()
    for d in ("incoming", "outgoing"):
        leaf = media / "imsg" / d
        assert leaf.is_dir(), leaf
        assert _mode0(leaf) == 0o700, leaf


# ── standalone send outbox (processing._standalone_send) ─────────────


def test_standalone_send_outbox_is_0700(_permissive_umask, tmp_path):
    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    reg = bridge_dir / "registry"
    reg.mkdir()
    (reg / "imsg.yaml").write_text(
        "name: imsg\ntarget_format: [chat_id]\n", encoding="utf-8")
    cfg = PlatformConfig(enabled=True, extra={"bridge_dir": str(bridge_dir)})
    res = asyncio.run(_standalone_send(cfg, "imsg~chat1", "hello"))
    assert res.get("success"), res
    outbox = bridge_dir / "outbox" / "imsg"
    assert outbox.is_dir()
    assert _mode0(outbox) == 0o700


# ── protokoll artifact dir (unified._cmd_unified_protokoll_close) ────


def test_protokoll_close_dir_is_0700(_permissive_umask, _register_platform,
                                     tmp_path):
    a = _make_adapter(tmp_path)
    a._unified_threads["team"] = {
        "created_by": "x",
        "mode": "protokoll",
        "protokoll": {
            "name": "sitzung-1",
            "opened_at": "t",
            "opened_by": "x",
            "messages": [
                {"ts": "t", "sender": "a", "sender_name": "A", "text": "hi"},
            ],
        },
    }
    a._cmd_unified_protokoll_close("imsg", {"sender": "x"}, "team")
    out_dir = a._protokoll_dir("team")
    assert out_dir.is_dir()
    assert _mode0(out_dir) == 0o700
    assert (out_dir / "sitzung-1.md").exists()


def test_mkdir_private_creates_intermediates_private(tmp_path, _permissive_umask):
    """Every directory the helper CREATES — the leaf and the missing
    intermediates alike — is tightened to 0700: a permissive umask must
    not leave writable parents through which a local user could rename or
    replace the private leaf. Pre-existing directories stay untouched."""
    from adapter.config import _mkdir_private

    target = tmp_path / "root" / "bridge" / "media" / "incoming"
    _mkdir_private(target)
    for d in (tmp_path / "root", tmp_path / "root" / "bridge",
              tmp_path / "root" / "bridge" / "media", target):
        assert _mode0(d) == 0o700, str(d)

    keep = tmp_path / "keep"
    keep.mkdir()
    _mkdir_private(keep / "new" / "deep")
    assert _mode0(keep) == 0o777  # pre-existing parent untouched (umask 000)
    assert _mode0(keep / "new") == 0o700
    assert _mode0(keep / "new" / "deep") == 0o700
