"""Storage module — atomic JSON writes, private directories, path guards.

Layer 1 infrastructure: no domain logic. ``JsonStore`` implements the
``AtomicStore`` port from ``contracts.py``. ``os.replace`` is called as a
module attribute (never imported by name) so a test that patches
``adapter.os.replace`` observes every atomic write.
"""

from __future__ import annotations

import json
import os
import uuid
from pathlib import Path
from typing import Any, Callable

from .contracts import AtomicStore
from .log import get_logger

_log = get_logger("store")


def mkdir_private(path: Path) -> None:
    """Create ``path`` with guaranteed owner-only permissions.

    Every directory this helper creates (leaf and missing intermediates) is
    chmod'ed 0700 right away; pre-existing directories keep their mode.
    """
    missing: list[Path] = []
    cur = path
    while True:
        if cur.exists():
            break
        missing.append(cur)
        parent = cur.parent
        if parent == cur:
            break
        cur = parent
    for d in reversed(missing):
        d.mkdir(mode=0o700, exist_ok=True)
        os.chmod(d, 0o700)
    os.chmod(path, 0o700)


def ensure_within(root: Path, candidate: Path) -> Path | None:
    """Return ``candidate`` resolved if it stays under ``root``, else None."""
    try:
        resolved = candidate.resolve()
        root_resolved = root.resolve()
    except OSError:
        return None
    if not resolved.is_relative_to(root_resolved):
        return None
    return resolved


class JsonStore(AtomicStore):
    """Atomic JSON file store implementing the ``AtomicStore`` port."""

    def __init__(self, log=None):
        self._log = log or _log

    def read(self, path: Path) -> Any:
        """Read and parse a JSON file; raises on missing/corrupt input."""
        return json.loads(path.read_text("utf-8"))

    def write_atomic(self, path: Path, value: Any) -> bool:
        """Write JSON atomically: unique temp file + ``os.replace``."""
        tmp = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
        try:
            tmp.write_text(
                json.dumps(value, ensure_ascii=False, indent=2), "utf-8"
            )
            os.replace(tmp, path)
            return True
        except OSError as e:
            self._log.error("Failed to save %s: %s", path, e)
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
            return False

    def create_atomic(
        self,
        path: Path,
        value: Any,
        matches: Callable[[Path, Any], bool] | None = None,
    ) -> bool:
        """Create JSON atomically only if ``path`` does not exist yet.

        A concurrent second writer hits ``FileExistsError`` instead of
        replacing the first entry; the existing entry is then validated
        against ``value`` via ``matches`` (fail-closed on mismatch).
        """
        tmp = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
        try:
            tmp.write_text(
                json.dumps(value, ensure_ascii=False, indent=2), "utf-8"
            )
            try:
                os.link(tmp, path)
            except FileExistsError:
                if matches is not None and not matches(path, value):
                    self._log.error(
                        "Existing outbox entry is damaged or mismatches the "
                        "expected delivery: %s", path)
                    return False
            return True
        except OSError as e:
            self._log.error("Failed to create %s: %s", path, e)
            return False
        finally:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass

    def unlink(self, path: Path) -> None:
        """Remove ``path`` if present."""
        try:
            path.unlink(missing_ok=True)
        except OSError:
            pass


__all__ = ["AtomicStore", "JsonStore", "ensure_within", "mkdir_private"]
