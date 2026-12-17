"""Infobox module — results of commands executed without a bridge reply path.

An agent session (LLM origin) can execute a ``/unified`` command through the
adapter, but it has no bridge sender address to receive a reply on. The
command result is recorded here instead, as an append-only, bounded ring
under ``<bridge_dir>/infobox.json`` with a monotonic ``seq`` so the agent can
pull results with a cursor.

Docking points
--------------
* ``Infobox.record(requester, target, command, ok, result, text="") -> dict``
  — append one executed-command result and return the stored entry.
* ``Infobox.entries(since_seq=0, limit=50) -> list[dict]`` — cursor read for
  the LLM query hook (entries with ``seq`` greater than ``since_seq``).
* ``Infobox.query(text, requester, on_behalf_of=None) -> str`` — the
  operator-gated query: ``list [since <seq>] [limit <n>]`` and
  ``show <seq>``. A non-operator gets the exact denial text and nothing else.

The operator gate runs first in every query; a missing gate fails closed.
The gate is a same-layer peer composed by the host (never imported here).
The file is owned by this module (single writer, atomic replace); entries are
capped at ``MAX_ENTRIES`` and results are truncated to ``MAX_RESULT_CHARS``.
"""

from __future__ import annotations

import threading
from pathlib import Path

from .config import _now_iso
from .log import get_logger
from .storage import JsonStore, mkdir_private

_log = get_logger("infobox")

DENIAL_TEXT = "You are not authorized to use this module."
USAGE_TEXT = "Usage: list [since <seq>] [limit <n>] | show <seq>"
MAX_ENTRIES = 200
MAX_RESULT_CHARS = 4000
INFOBOX_FILE = "infobox.json"


class Infobox:
    """Infobox store and operator-gated query — see module docstring."""

    def __init__(self, host, operator=None):
        self._host = host
        self._store = JsonStore()
        self._lock = threading.Lock()
        # The operator gate is composed by the host (same-layer peer module,
        # never imported here); a missing gate fails closed.
        self._operator = (
            operator if operator is not None
            else getattr(host, "operator", None)
        )

    # ── paths and storage ─────────────────────────────────────────────

    def _path(self) -> Path:
        return self._host._bridge_dir / INFOBOX_FILE

    def _load(self) -> list[dict]:
        path = self._path()
        if not path.exists():
            return []
        try:
            value = self._store.read(path)
        except (OSError, ValueError):
            return []
        if isinstance(value, dict):
            raw = value.get("entries")
        elif isinstance(value, list):
            raw = value
        else:
            raw = []
        if not isinstance(raw, list):
            return []
        return [dict(e) for e in raw if isinstance(e, dict)]

    def _save(self, entries: list[dict]) -> bool:
        path = self._path()
        try:
            mkdir_private(path.parent)
        except OSError as exc:
            _log.warning("infobox directory not creatable (%s): %s",
                         path.parent, exc)
        return self._store.write_atomic(path, {"entries": entries})

    # ── record ────────────────────────────────────────────────────────

    def record(self, *, requester: str, target: str, command: str,
               ok: bool, result: str, text: str = "") -> dict:
        """Append one executed-command result; returns the stored entry."""
        with self._lock:
            entries = self._load()
            seq = max(
                [int(e.get("seq") or 0) for e in entries] + [0]
            ) + 1
            entry = {
                "seq": seq,
                "ts": _now_iso(),
                "requester": str(requester or ""),
                "target": str(target or ""),
                "command": str(command or ""),
                "ok": bool(ok),
                "result": str(result or "")[:MAX_RESULT_CHARS],
            }
            if text:
                entry["text"] = str(text)[:MAX_RESULT_CHARS]
            entries.append(entry)
            entries = entries[-MAX_ENTRIES:]
            if not self._save(entries):
                _log.error("infobox entry not written: %s", self._path())
            _log.info("recorded seq=%s command=%s ok=%s",
                      seq, command, bool(ok))
            return entry

    # ── cursor read ───────────────────────────────────────────────────

    def entries(self, since_seq: int = 0, limit: int = 50) -> list[dict]:
        """Return stored entries with ``seq > since_seq`` (oldest first)."""
        try:
            since = int(since_seq)
        except (TypeError, ValueError):
            since = 0
        try:
            cap = max(1, int(limit))
        except (TypeError, ValueError):
            cap = 50
        out = []
        for entry in self._load():
            try:
                seq = int(entry.get("seq") or 0)
            except (TypeError, ValueError):
                continue
            if seq > since:
                out.append(entry)
        out.sort(key=lambda e: int(e.get("seq") or 0))
        return out[:cap]

    # ── operator-gated query ──────────────────────────────────────────

    def query(self, text, requester, on_behalf_of=None) -> str:
        """Operator-gated read-only query over the infobox."""
        gate_owner = self._operator or getattr(self._host, "operator", None)
        if gate_owner is None:
            return DENIAL_TEXT
        gate = gate_owner.require(requester, on_behalf_of=on_behalf_of)
        if not gate.passed:
            return DENIAL_TEXT
        parts = str(text or "").strip().split()
        if not parts:
            return USAGE_TEXT
        sub = parts[0].lower()
        if sub == "list":
            since = 0
            limit = 50
            i = 1
            while i < len(parts):
                key = parts[i].lower()
                if key in ("since", "limit") and i + 1 < len(parts):
                    try:
                        value = int(parts[i + 1])
                    except ValueError:
                        return USAGE_TEXT
                    if value < 0:
                        return USAGE_TEXT
                    if key == "since":
                        since = value
                    else:
                        limit = value
                    i += 2
                else:
                    return USAGE_TEXT
            if limit == 0:
                return USAGE_TEXT
            return self._format_list(since, limit)
        if sub == "show" and len(parts) == 2:
            try:
                seq = int(parts[1])
            except ValueError:
                return USAGE_TEXT
            return self._format_show(seq)
        return USAGE_TEXT

    def _format_list(self, since: int, limit: int) -> str:
        rows = self.entries(since_seq=since, limit=limit)
        if not rows:
            return "No infobox entries."
        lines = []
        for entry in rows:
            result = " ".join(str(entry.get("result") or "").split())
            lines.append(
                f"seq: {entry.get('seq', '')} | "
                f"ts: {entry.get('ts', '')} | "
                f"requester: {entry.get('requester', '')} | "
                f"target: {entry.get('target', '')} | "
                f"command: {entry.get('command', '')} | "
                f"ok: {str(bool(entry.get('ok'))).lower()} | "
                f"result: {result}"
            )
        return "\n".join(lines)

    def _format_show(self, seq: int) -> str:
        entry = None
        for item in self._load():
            try:
                if int(item.get("seq") or 0) == seq:
                    entry = item
                    break
            except (TypeError, ValueError):
                continue
        if entry is None:
            return f"No infobox entry with seq '{seq}'."
        lines = [
            f"seq: {entry.get('seq', '')}",
            f"ts: {entry.get('ts', '')}",
            f"requester: {entry.get('requester', '')}",
            f"target: {entry.get('target', '')}",
            f"command: {entry.get('command', '')}",
            f"ok: {str(bool(entry.get('ok'))).lower()}",
            f"result: {entry.get('result', '')}",
        ]
        if entry.get("text"):
            lines.append(f"text: {entry.get('text', '')}")
        return "\n".join(lines)
