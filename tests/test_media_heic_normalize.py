"""HEIC/HEIF inbound image normalization for the agent media cache."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from adapter import media as media_mod  # noqa: E402
from adapter.media import Media, _looks_like_heif, _normalize_agent_image  # noqa: E402

HEIC = b"\x00\x00\x00\x18ftypheic\x00\x00\x00\x00mif1heic"


def test_looks_like_heif_detects_brand():
    assert _looks_like_heif(HEIC)
    assert _looks_like_heif(b"\x00\x00\x00\x18ftypmif1" + b"\x00" * 8)
    assert not _looks_like_heif(b"\x89PNG\r\n\x1a\n" + b"\x00" * 8)
    assert not _looks_like_heif(b"short")


def test_heic_normalized_to_jpeg_name_and_mime(monkeypatch):
    monkeypatch.setattr(media_mod, "_heic_to_jpeg_bytes", lambda blob: b"JPEGDATA")
    blob, name, mime = _normalize_agent_image(
        HEIC, "IMG_0001.jpg", "image/heic", "image")
    assert blob == b"JPEGDATA"
    assert name == "IMG_0001.jpg"
    assert mime == "image/jpeg"


def test_heic_suffix_normalized(monkeypatch):
    monkeypatch.setattr(media_mod, "_heic_to_jpeg_bytes", lambda blob: b"JPEGDATA")
    blob, name, mime = _normalize_agent_image(
        HEIC, "IMG_0002.HEIC", "image/heic", "image")
    assert name == "IMG_0002.jpg"
    assert mime == "image/jpeg"


def test_conversion_failure_keeps_original(monkeypatch):
    monkeypatch.setattr(media_mod, "_heic_to_jpeg_bytes", lambda blob: None)
    blob, name, mime = _normalize_agent_image(
        HEIC, "IMG_0003.jpg", "image/heic", "image")
    assert blob == HEIC
    assert name == "IMG_0003.jpg"
    assert mime == "image/heic"


def test_png_is_not_touched(monkeypatch):
    called = []
    monkeypatch.setattr(media_mod, "_heic_to_jpeg_bytes", lambda blob: called.append(1) or b"x")
    png = b"\x89PNG\r\n\x1a\n" + b"\x00" * 8
    blob, name, mime = _normalize_agent_image(png, "pic.png", "image/png", "image")
    assert blob == png and name == "pic.png" and mime == "image/png"
    assert not called


def test_cache_path_gets_normalized_filename_mime_and_bytes(tmp_path, monkeypatch):
    source = tmp_path / "media" / "imsg" / "incoming" / "photo.jpg"
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_bytes(HEIC)
    monkeypatch.setattr(media_mod, "_heic_to_jpeg_bytes", lambda blob: b"JPEGDATA")
    captured = {}

    async def fake_cache(blob, *, filename="", mime_type="", default_kind=None):
        captured.update(blob=blob, filename=filename, mime_type=mime_type,
                        default_kind=default_kind)
        return SimpleNamespace(path="/hermes/cache/images/img_x.jpg",
                               media_type="image/jpeg")

    from gateway.platforms import base as core_base

    monkeypatch.setattr(core_base, "cache_media_bytes_async", fake_cache)

    class Host:
        _bridge_dir = tmp_path

        def _resolve_media_path(self, raw):
            return tmp_path / raw

    urls, types = asyncio.run(Media(Host()).cache_attachments_for_agent("imsg", [{
        "type": "image",
        "url": "media/imsg/incoming/photo.jpg",
        "mime": "image/heic",
        "filename": "photo.jpg",
    }]))
    assert urls == ["/hermes/cache/images/img_x.jpg"]
    assert types == ["image/jpeg"]
    assert captured == {
        "blob": b"JPEGDATA",
        "filename": "photo.jpg",
        "mime_type": "image/jpeg",
        "default_kind": "image",
    }
