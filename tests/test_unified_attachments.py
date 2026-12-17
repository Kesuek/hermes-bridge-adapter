"""Unified forwarding: LLM gets cache media; other members get bridge copies."""

from __future__ import annotations

import asyncio
import base64
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from adapter import BridgeAdapter  # noqa: E402

PNG = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
)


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


@pytest.fixture
def isolated_cache(tmp_path, monkeypatch):
    import gateway.platforms.base as base

    root = tmp_path / "hermes-cache"
    for const, sub in (
        ("IMAGE_CACHE_DIR", "images"),
        ("AUDIO_CACHE_DIR", "audio"),
        ("VIDEO_CACHE_DIR", "videos"),
        ("DOCUMENT_CACHE_DIR", "documents"),
        ("SCREENSHOT_CACHE_DIR", "screenshots"),
    ):
        monkeypatch.setattr(base, const, str(root / sub))
    return root


def _make_adapter(tmp_path):
    from gateway.config import PlatformConfig

    bridge_dir = tmp_path / "bridge"
    bridge_dir.mkdir()
    a = BridgeAdapter(PlatformConfig(
        enabled=True,
        extra={"bridge_dir": str(bridge_dir), "allow_all": "true"}))
    reg = bridge_dir / "registry"
    reg.mkdir()
    for name in ("imsg", "talk"):
        (reg / f"{name}.yaml").write_text(
            f"name: {name}\ntarget_format: [email]\n", encoding="utf-8")
    a._reconcile_registry_sync()
    a._is_user_allowed = lambda bridge, uid: True
    return a, bridge_dir


def _row(tmp_path, name="row.json"):
    row = tmp_path / "inbox" / "imsg" / name
    row.parent.mkdir(parents=True, exist_ok=True)
    row.write_text("{}", encoding="utf-8")
    return row


def test_unified_forwards_attachment_from_bridge_and_caches_for_llm(
        tmp_path, isolated_cache):
    a, bridge_dir = _make_adapter(tmp_path)
    source = bridge_dir / "media" / "imsg" / "incoming" / "foto.png"
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_bytes(PNG)
    a._adaptive_state("team")
    thread = a._unified_threads["team"]
    thread["mode"] = "participant"
    thread["members"] = {
        "imsg:alice@example.com": {
            "bridge": "imsg", "chat_id": "alice@example.com",
            "user_id": "alice@example.com", "user_name": "Alice",
        },
        "talk:bob@example.com": {
            "bridge": "talk", "chat_id": "bob@example.com",
            "user_id": "bob@example.com", "user_name": "Bob",
        },
    }
    a._save_unified_threads()
    events = []

    async def capture(event):
        events.append(event)

    a.handle_message = capture
    data = {
        "id": "m-photo",
        "sender": "alice@example.com",
        "sender_name": "Alice",
        "chat_id": "alice@example.com",
        "chat_type": "dm",
        "text": "look",
        "attachments": [{
            "type": "image",
            "url": "media/imsg/incoming/foto.png",
            "mime": "image/png",
            "filename": "foto.png",
        }],
    }
    asyncio.run(a._process_incoming("imsg", data, _row(tmp_path)))

    # LLM/agent event: cached copy, original bridge path retained in raw_message.
    assert events
    event = events[0]
    cached = Path(event.media_urls[0])
    assert cached.exists() and cached.is_relative_to(isolated_cache)
    assert cached.read_bytes() == PNG
    assert event.raw_message["attachments"][0]["url"] == "media/imsg/incoming/foto.png"
    assert source.exists()

    # Bob (talk): forwarded outbox points at a copied bridge media file.
    outbox = bridge_dir / "outbox" / "talk"
    rows = [p for p in outbox.glob("*.json") if not p.name.startswith(".")]
    visible = []
    for p in rows:
        row = json.loads(p.read_text("utf-8"))
        if row.get("target") == "talk~bob@example.com":
            visible.append(row)
    assert len(visible) == 1, [p.name for p in rows]
    atts = visible[0]["attachments"]
    assert len(atts) == 1
    assert atts[0]["url"].startswith("media/talk/outgoing/")
    forwarded = bridge_dir / atts[0]["url"]
    assert forwarded.exists() and forwarded.read_bytes() == PNG
    assert atts[0]["mime"] == "image/png"
    assert atts[0]["type"] == "image"
    assert visible[0]["text"].endswith(" wrote: look")
