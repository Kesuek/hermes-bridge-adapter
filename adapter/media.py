"""Media module — media tree directories, path resolution/copy, cleanup.

Docking point: constructor takes the host collaborator; public methods
are the module API, private names stay for the compatibility facade.
"""

from __future__ import annotations

import asyncio
import io
import shutil
import time
from pathlib import Path
from .config import MEDIA_CLEANUP_MAX_AGE, OUTBOX_CLEANUP_MAX_AGE
from .log import get_logger
from .storage import mkdir_private as _mkdir_private

_log = get_logger("media")


_HEIF_BRANDS = frozenset({
    b"heic", b"heix", b"hevc", b"hevx", b"mif1", b"msf1", b"heif", b"avif", b"avis",
})


def _looks_like_heif(blob: bytes) -> bool:
    return (
        len(blob) >= 12
        and blob[4:8] == b"ftyp"
        and blob[8:12] in _HEIF_BRANDS
    )


def _heic_to_jpeg_bytes(blob: bytes) -> bytes | None:
    """Convert HEIF/HEIC/AVIF bytes to a display/provider friendly JPEG.

    Returns None when Pillow or the HEIF opener is unavailable or decoding
    fails, so the caller can keep the original bytes.
    """
    try:
        from PIL import Image, ImageOps
    except Exception:  # noqa: BLE001 - optional dependency
        return None
    try:
        with io.BytesIO(blob) as buf:
            try:
                import pillow_heif  # type: ignore
                pillow_heif.register_heif_opener()
            except Exception:  # noqa: BLE001
                pass
            try:
                import pillow_avif  # type: ignore
            except Exception:  # noqa: BLE001
                pass
            with Image.open(buf) as im:
                im = ImageOps.exif_transpose(im)
                if im.mode not in ("RGB", "L"):
                    im = im.convert("RGB")
                if max(im.size) > 2048:
                    im.thumbnail((2048, 2048))
                out = io.BytesIO()
                im.save(out, format="JPEG", quality=85, optimize=True)
                return out.getvalue()
    except Exception as exc:  # noqa: BLE001 - keep original on decode failure
        _log.warning("HEIF image normalization failed: %s", exc)
        return None


def _normalize_agent_image(
    blob: bytes, filename: str, mime_type: str, att_type: str,
) -> tuple[bytes, str, str]:
    """Normalize HEIF/HEIC images for the agent cache.

    Device photos arrive as HEIC named ``.jpg``; the core image path then
    sees the raw bytes, transcode-to-PNG can blow the provider request limit
    and UI previews cannot decode the stored .jpg. Converting to a bounded
    JPEG keeps the cache path displayable and provider-friendly.
    """
    mime = (mime_type or "").lower()
    is_image = att_type in ("image", "sticker") or mime.startswith("image/")
    if not is_image:
        return blob, filename, mime_type
    if not (_looks_like_heif(blob) or mime in ("image/heic", "image/heif", "image/avif")):
        return blob, filename, mime_type
    converted = _heic_to_jpeg_bytes(blob)
    if converted is None:
        return blob, filename, mime_type
    name = Path(filename or "image.jpg")
    return converted, name.with_suffix(".jpg").name, "image/jpeg"


class Media:
    """Media — see module docstring."""

    def __init__(self, host):
        self._host = host

    def _ensure_media_dirs(self) -> None:
        """Create media/ subdirectory structure for all bridges."""
        if not self._host._bridge_dir:
            return
        for bridge in self._host._bridges:
            # S-F3: owner-only, umask-independent (re-tightens pre-existing
            # dirs created by older adapter versions).
            _mkdir_private(self._host._bridge_dir / "media" / bridge / "incoming")
            _mkdir_private(self._host._bridge_dir / "media" / bridge / "outgoing")

    def _resolve_media_path(self, raw_path: str) -> Path | None:
        """Resolve a (possibly relative) attachment path to an absolute path.

        Security: the resolved path is canonicalized and must stay
        under ``bridge_dir``. Absolute paths and ``../``-traversal that escape
        the bridge directory are rejected (return None) so a crafted
        ``attachments.path`` like ``../../etc/passwd`` cannot be read.
        """
        if not self._host._bridge_dir:
            return None
        bridge_root = self._host._bridge_dir.resolve()
        p = Path(raw_path)
        if p.is_absolute():
            resolved = p.resolve()
        else:
            resolved = (self._host._bridge_dir / raw_path).resolve()
        # Reject anything that escapes the bridge directory (traversal,
        # absolute path pointing elsewhere, symlink out of the tree).
        if not resolved.is_relative_to(bridge_root):
            _log.warning(
                "Rejecting attachment path outside bridge dir: %s (resolved: %s)",
                raw_path, resolved,
            )
            return None
        return resolved

    def _copy_to_media_dir(
        self, bridge: str, source_path: str, msg_id: str, direction: str
    ) -> str | None:
        """Copy a file to ``media/<bridge>/<direction>/<msg_id>-<filename>``.

        Returns the **relative** path (from bridge dir) on success, or None
        if the source file doesn't exist or can't be copied.

        Security: the source path is canonicalized and must stay under
        ``bridge_dir`` — a crafted ``source_path`` (e.g. from an outbox
        message) cannot copy arbitrary files from outside the bridge tree.
        """
        if not self._host._bridge_dir:
            return None
        bridge_root = self._host._bridge_dir.resolve()
        source = Path(source_path)
        if source.is_absolute():
            source_resolved = source.resolve()
        else:
            source_resolved = (self._host._bridge_dir / source_path).resolve()
        if not source_resolved.is_relative_to(bridge_root):
            _log.warning(
                "Rejecting copy source outside bridge dir: %s (resolved: %s)",
                source_path, source_resolved,
            )
            return None
        if not source_resolved.exists():
            _log.warning("Cannot copy attachment: %s does not exist", source_path)
            return None

        target_dir = self._host._bridge_dir / "media" / bridge / direction
        _mkdir_private(target_dir)  # S-F3: owner-only, umask-independent

        ext = source_resolved.suffix or ""
        target_name = f"{msg_id}-{source_resolved.stem}{ext}"
        target = target_dir / target_name

        try:
            shutil.copy2(str(source_resolved), str(target))
            rel = target.relative_to(self._host._bridge_dir)
            _log.debug("Copied attachment: %s → %s", source_resolved, target)
            return str(rel)
        except OSError as e:
            _log.error("Failed to copy attachment %s: %s", source_resolved, e)
            return None

    async def cache_attachments_for_agent(self, bridge: str, attachments: list) -> tuple[list[str], list[str]]:
        """Resolve bridge attachments and cache copies for the gateway/agent turn.

        The original bridge files stay untouched (forwarding/retry/quarantine
        keep using them in ``raw_message``); LLM-path ``media_urls`` point at
        validated Hermes-cache copies.
        """
        media_urls: list[str] = []
        media_types: list[str] = []
        try:
            from gateway.platforms.base import cache_media_bytes_async
        except ImportError:  # older core without the unified byte-cache helper
            cache_media_bytes_async = None
        for att in attachments or []:
            if not isinstance(att, dict):
                continue
            raw_path = att.get("url") or att.get("path", "")
            if not raw_path:
                continue
            abs_path = self._host._resolve_media_path(raw_path)
            if abs_path is None or not abs_path.exists():
                _log.warning(
                    "Attachment not found: %s (resolved: %s)", raw_path, abs_path)
                continue
            att_type = str(att.get("type") or "document")
            if cache_media_bytes_async is None:
                media_urls.append(str(abs_path))
                media_types.append(att_type)
                continue
            default_kind = {
                "image": "image", "sticker": "image",
                "audio": "audio", "video": "video",
            }.get(att_type)
            try:
                blob = await asyncio.to_thread(abs_path.read_bytes)
                filename = str(att.get("filename") or att.get("name") or abs_path.name)
                mime_type = str(att.get("mime") or att.get("mime_type") or "")
                blob, filename, mime_type = await asyncio.to_thread(
                    _normalize_agent_image, blob, filename, mime_type, att_type)
                cached = await cache_media_bytes_async(
                    blob,
                    filename=filename,
                    mime_type=mime_type,
                    default_kind=default_kind,
                )
            except Exception as e:  # validation/size/I/O failures skip this attachment
                _log.warning(
                    "Attachment cache failed on bridge %s (type=%s): %s",
                    bridge, att_type, e)
                continue
            if cached is None:
                _log.warning(
                    "Attachment rejected by gateway media cache on bridge %s (type=%s)",
                    bridge, att_type)
                continue
            media_urls.append(cached.path)
            media_types.append(cached.media_type)
        return media_urls, media_types

    async def _run_cleanup(self) -> None:
        """Remove expired claims, old media and stale outbox files.

        The rglob/stat sweep over media/ and outbox/ is blocking I/O — it
        runs in a worker thread via ``asyncio.to_thread`` so the event loop
        is never stalled. The claim sweep itself is dict work on
        already-loaded state plus one atomic JSON write; keeping it in the
        coroutine preserves the exact ordering with concurrent
        ``_save_pending_claims()`` writers.
        """
        now = time.time()
        if not self._host._bridge_dir:
            return

        # Sweep expired pending identity claims. Previously expired
        # claims lingered in the dict (and pending_claims.json) until the
        # next confirm attempt happened to touch them; the periodic cleanup
        # purges them proactively so the persistence file does not grow with
        # dead entries.
        expired = [
            claim_id
            for claim_id, claim in self._host._pending_claims.items()
            if now > claim["expires"]
        ]
        if expired:
            for claim_id in expired:
                del self._host._pending_claims[claim_id]
            self._host._save_pending_claims()
            _log.debug("Purged %d expired identity claims", len(expired))

        await asyncio.to_thread(self._host._run_cleanup_sync)

    def _run_cleanup_sync(self) -> None:
        """Blocking part of the cleanup — runs in a worker thread.

        The rglob/stat/unlink sweep over media/ and outbox/ is identical to
        the former inline ``_run_cleanup`` body; it has no ordering
        dependency
        on the event loop, so running it in a worker thread is equivalent.
        """
        now = time.time()

        # Cleanup media/ files older than MEDIA_CLEANUP_MAX_AGE
        media_root = self._host._bridge_dir / "media"
        if media_root.exists():
            for f in media_root.rglob("*"):
                if f.is_file():
                    age = now - f.stat().st_mtime
                    if age > MEDIA_CLEANUP_MAX_AGE:
                        try:
                            f.unlink()
                            _log.debug("Cleaned up old media: %s", f)
                        except OSError:
                            pass

        # Cleanup stale outbox JSON files (no wrapper reading them)
        outbox_root = self._host._bridge_dir / "outbox"
        if outbox_root.exists():
            for f in outbox_root.rglob("*.json"):
                age = now - f.stat().st_mtime
                if age > OUTBOX_CLEANUP_MAX_AGE:
                    try:
                        f.unlink()
                        _log.debug("Cleaned up stale outbox: %s", f)
                    except OSError:
                        pass

            # Staged entries that never got promoted are invisible to
            # wrappers and to the *.json sweep; retire them once they are
            # older than the outbox max age (never promoted = obsolete).
            staged_suffix = getattr(
                self._host, "OUTBOX_STAGED_SUFFIX", ".staged")
            for f in outbox_root.rglob(f"*{staged_suffix}"):
                age = now - f.stat().st_mtime
                if age > OUTBOX_CLEANUP_MAX_AGE:
                    try:
                        f.unlink()
                        _log.debug(
                            "Cleaned up stale staged outbox: %s", f)
                    except OSError:
                        pass

