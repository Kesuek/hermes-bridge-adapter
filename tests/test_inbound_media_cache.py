"""Inbound media: LLM path gets Hermes-cache copies; bridge paths stay intact."""

from __future__ import annotations

import asyncio
import base64
import sys
from pathlib import Path
from unittest.mock import AsyncMock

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
    (reg / "imsg.yaml").write_text(
        "name: imsg\ntarget_format: [email]\n", encoding="utf-8")
    a._reconcile_registry_sync()
    a._is_user_allowed = lambda bridge, uid: True
    return a, bridge_dir


def _row(tmp_path, name="row.json"):
    row = tmp_path / "inbox" / "imsg" / name
    row.parent.mkdir(parents=True, exist_ok=True)
    row.write_text("{}", encoding="utf-8")
    return row


def _data(attachments, mid="m-media"):
    return {
        "id": mid,
        "sender": "alice@example.com",
        "sender_name": "Alice",
        "chat_id": "alice@example.com",
        "chat_type": "dm",
        "text": "look",
        "attachments": attachments,
    }


def test_image_is_cached_for_agent_and_bridge_path_kept(tmp_path, isolated_cache):
    a, bridge_dir = _make_adapter(tmp_path)
    source = bridge_dir / "media" / "imsg" / "incoming" / "photo.png"
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_bytes(PNG)
    events = []

    async def capture(event):
        events.append(event)

    a.handle_message = capture
    data = _data([{
        "type": "image",
        "url": "media/imsg/incoming/photo.png",
        "mime": "image/png",
        "filename": "photo.png",
    }])
    asyncio.run(a._process_incoming("imsg", data, _row(tmp_path)))
    assert events
    event = events[0]
    assert len(event.media_urls) == 1
    cached = Path(event.media_urls[0])
    assert cached.exists() and cached != source
    assert cached.is_relative_to(isolated_cache)
    assert cached.read_bytes() == PNG
    assert event.media_types == ["image/png"]
    # Bridge media stays the canonical copy for forwarding/retry/quarantine.
    assert source.exists() and source.read_bytes() == PNG
    assert event.raw_message["attachments"][0]["url"] == "media/imsg/incoming/photo.png"


def test_document_is_cached_for_agent(tmp_path, isolated_cache):
    a, bridge_dir = _make_adapter(tmp_path)
    source = bridge_dir / "media" / "imsg" / "incoming" / "note.txt"
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_bytes(b"hello document")
    events = []

    async def capture(event):
        events.append(event)

    a.handle_message = capture
    data = _data([{
        "type": "document",
        "url": "media/imsg/incoming/note.txt",
        "mime": "text/plain",
        "filename": "note.txt",
    }], mid="m-doc")
    asyncio.run(a._process_incoming("imsg", data, _row(tmp_path, "doc.json")))
    assert events
    cached = Path(events[0].media_urls[0])
    assert cached.exists() and cached.is_relative_to(isolated_cache)
    assert cached.read_bytes() == b"hello document"
    assert source.exists()


def test_invalid_image_is_skipped_without_failing_turn(tmp_path, isolated_cache):
    a, bridge_dir = _make_adapter(tmp_path)
    source = bridge_dir / "media" / "imsg" / "incoming" / "bad.png"
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_bytes(b"not an image")
    a.handle_message = AsyncMock()
    data = _data([{
        "type": "image",
        "url": "media/imsg/incoming/bad.png",
        "mime": "image/png",
        "filename": "bad.png",
    }], mid="m-bad")
    asyncio.run(a._process_incoming("imsg", data, _row(tmp_path, "bad.json")))
    assert a.handle_message.await_count == 1
    event = a.handle_message.await_args.args[0]
    assert event.media_urls == []
    assert source.exists()


def test_cache_failure_does_not_drop_message(tmp_path, isolated_cache, monkeypatch):
    import gateway.platforms.base as base

    a, bridge_dir = _make_adapter(tmp_path)
    source = bridge_dir / "media" / "imsg" / "incoming" / "photo.png"
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_bytes(PNG)

    async def broken(*args, **kwargs):
        raise ValueError("media too large")

    monkeypatch.setattr(base, "cache_media_bytes_async", broken)
    a.handle_message = AsyncMock()
    data = _data([{
        "type": "image",
        "url": "media/imsg/incoming/photo.png",
        "mime": "image/png",
    }], mid="m-fail")
    asyncio.run(a._process_incoming("imsg", data, _row(tmp_path, "fail.json")))
    assert a.handle_message.await_count == 1
    assert a.handle_message.await_args.args[0].media_urls == []
