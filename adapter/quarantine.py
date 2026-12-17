"""Quarantine module — disposition and read-only query for drop classes.

Layer 1 (disposition). A router drop (or a drop-only rules gate) no longer
discards a message silently: the row is archived as one complete entry
(message header, ``reason``, ``detail`` and the row's personal log excerpt)
under ``<bridge_dir>/quarantine/<qid>.json`` and stays analysable.

Docking points
--------------
* ``Quarantine.qid_for(bridge, data) -> str`` — the deterministic, filename
  safe entry id ``<bridge>~<local mid or row hash>``; also the row trace id.
* ``Quarantine.store(bridge, data, envelope, reason, detail, trace_id)`` —
  writes the entry atomically through the storage module and returns the qid.
* ``Quarantine.query(text, requester, on_behalf_of=None) -> str`` — the
  operator-gated query: ``list``, ``show <qid>``, ``log <qid>``. A
  non-operator gets the exact denial text and nothing else.

The operator gate runs first in every query, so non-operators never see
entries or log lines. v1 is read-only analysis. The gate itself is a
same-layer peer composed by the host (never imported here); a missing gate
fails closed.
"""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

from .config import _now_iso, _qualified_user_id
from .contracts import Envelope
from .log import get_logger, trace_excerpt
from .storage import JsonStore, ensure_within, mkdir_private

_log = get_logger("quarantine")

DENIAL_TEXT = "You are not authorized to use this module."
USAGE_TEXT = "Usage: list | show <qid> | log <qid>"
QUARANTINE_DIR_NAME = "quarantine"
EXCERPT_LIMIT = 40

_UNSAFE_QID_RE = re.compile(r"[^A-Za-z0-9._~-]")
_QID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._~-]{0,127}$")


class Quarantine:
    """Quarantine store and operator-gated query — see module docstring."""

    def __init__(self, host, operator=None):
        self._host = host
        self._store = JsonStore()
        # The operator gate is composed by the host (same-layer peer module,
        # never imported here); a missing gate fails closed.
        self._operator = (
            operator if operator is not None
            else getattr(host, "operator", None)
        )

    # ── paths and ids ─────────────────────────────────────────────────

    def _quarantine_dir(self) -> Path:
        return self._host._bridge_dir / QUARANTINE_DIR_NAME

    @staticmethod
    def _sanitize(raw: str) -> str:
        cleaned = _UNSAFE_QID_RE.sub("_", str(raw or "")).strip(".")
        return cleaned or "entry"

    @classmethod
    def qid_for(cls, bridge: str, data) -> str:
        """Deterministic, collision-resistant entry id for one row.

        The readable stem is kept, but the digest covers the qualified
        bridge + message id (or the canonical row) so two different ids that
        sanitize to the same stem (``m@1`` vs ``m#1``) never share a file.
        """
        row = data if isinstance(data, dict) else {}
        mid = str(row.get("id") or row.get("message_id") or "")
        prefix = str(bridge or "unknown")
        if mid:
            stem = cls._sanitize(mid)[:48] or "row"
            material = ["qid1", prefix, mid]
        else:
            stem = "row"
            material = ["qid1", prefix, row]
        canon = json.dumps(
            material, ensure_ascii=False, sort_keys=True,
            separators=(",", ":"), default=str,
        )
        digest = hashlib.sha256(canon.encode("utf-8")).hexdigest()[:24]
        base = cls._sanitize(prefix)
        qid = f"{base}~{stem}-{digest}".replace("..", "_")
        qid = re.sub(r"^[^A-Za-z0-9]+", "_", qid)
        if len(qid) > 128:
            qid = f"{base[:24]}~{stem[:16]}-{digest}"
        return qid

    # ── disposition ───────────────────────────────────────────────────

    def store(self, bridge, data, envelope, reason, detail,
              trace_id=None) -> str:
        """Archive one dropped row as a quarantine entry; returns its qid."""
        row = data if isinstance(data, dict) else {}
        if envelope is None:
            envelope = Envelope.from_wrapper(bridge, row)
        qid = self.qid_for(bridge, row)
        sender = getattr(envelope, "sender", "") or row.get("sender", "") or ""
        header = {
            "bridge": bridge,
            "sender": _qualified_user_id(bridge, sender),
            "chat_id": getattr(envelope, "chat_id", "") or "",
            "chat_type": getattr(envelope, "chat_type", "") or "direct",
            "thread_id": getattr(envelope, "thread_id", None),
            "timestamp": (
                getattr(envelope, "received_at", "")
                or str(row.get("timestamp") or "")
            ),
        }
        excerpt = trace_excerpt(trace_id, limit=EXCERPT_LIMIT) if trace_id else []
        entry = {
            "qid": qid,
            "message_id": str(row.get("id") or row.get("message_id") or ""),
            "header": header,
            "reason": reason or "",
            "detail": detail or "",
            "log_excerpt": list(excerpt),
            "state": "new",
            "stored_at": _now_iso(),
        }
        directory = self._quarantine_dir()
        path = directory / f"{qid}.json"
        text = str(
            getattr(envelope, "text", "")
            or row.get("text", "")
            or ""
        )
        try:
            mkdir_private(directory)
        except OSError as exc:
            _log.error(
                "quarantine archive failed step=mkdir qid=%s path=%s "
                "reason=%s error=%s",
                qid, path, reason, exc,
            )
            _log.debug(
                "quarantine archive failed qid=%s detail=%s", qid, detail)
            self._report_infobox(
                qid=qid, command="quarantine_error", ok=False,
                result=(
                    f"archive failed: mkdir {directory} failed: {exc} "
                    f"(qid={qid}, path={path}, reason={reason}, "
                    f"detail={detail})"
                ),
                text=text,
            )
            return qid
        if not self._store.write_atomic(path, entry):
            _log.error(
                "quarantine archive failed step=write qid=%s path=%s "
                "reason=%s error=atomic write returned False "
                "(check disk space/permissions)",
                qid, path, reason,
            )
            _log.debug(
                "quarantine archive failed qid=%s detail=%s", qid, detail)
            self._report_infobox(
                qid=qid, command="quarantine_error", ok=False,
                result=(
                    f"archive failed: atomic write returned False for {path} "
                    f"(qid={qid}, path={path}, reason={reason}, "
                    f"detail={detail})"
                ),
                text=text,
            )
            return qid
        _log.info("stored %s path=%s reason=%s", qid, path, reason)
        _log.debug("stored %s detail=%s", qid, detail)
        self._report_infobox(
            qid=qid, command="quarantine", ok=True,
            result=(
                f"new quarantine entry {qid}: reason={reason} "
                f"detail={detail}"
            ),
            text=text,
        )
        return qid

    def _report_infobox(self, *, qid, command, ok, result, text):
        """Report a quarantine event/error to the infobox for analysis.

        Reporting is best-effort and must never break the drop disposition:
        failures are logged and the caller still returns the qid.
        """
        infobox = getattr(self._host, "infobox", None)
        if infobox is None:
            return
        try:
            infobox.record(
                requester="quarantine", target=qid, command=command,
                ok=ok, result=result, text=text,
            )
        except Exception as exc:  # noqa: BLE001 - reporting must not break drop
            _log.error(
                "quarantine infobox report failed qid=%s command=%s error=%s",
                qid, command, exc,
            )

    # ── query ─────────────────────────────────────────────────────────

    def _entries(self) -> list[dict]:
        directory = self._quarantine_dir()
        if not directory.exists():
            return []
        entries = []
        for path in sorted(directory.glob("*.json")):
            try:
                value = self._store.read(path)
            except (OSError, ValueError):
                continue
            if isinstance(value, dict):
                entries.append(value)
        entries.sort(
            key=lambda e: (str(e.get("stored_at") or ""), str(e.get("qid") or "")),
            reverse=True,
        )
        return entries

    @staticmethod
    def _valid_qid(qid: str) -> bool:
        return (
            isinstance(qid, str)
            and bool(_QID_RE.match(qid))
            and ".." not in qid
        )

    def _load_entry(self, qid: str) -> dict | None:
        if not self._valid_qid(qid):
            return None
        directory = self._quarantine_dir()
        path = ensure_within(directory, directory / f"{qid}.json")
        if path is None or not path.exists():
            return None
        try:
            value = self._store.read(path)
        except (OSError, ValueError):
            return None
        return value if isinstance(value, dict) else None

    def query(self, text, requester, on_behalf_of=None) -> str:
        """Operator-gated read-only query over the quarantine store."""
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
        if sub == "list" and len(parts) == 1:
            return self._format_list()
        if sub == "show" and len(parts) == 2:
            return self._format_show(parts[1])
        if sub == "log" and len(parts) == 2:
            return self._format_log(parts[1])
        return USAGE_TEXT

    def _format_list(self) -> str:
        entries = self._entries()
        if not entries:
            return "No quarantine entries."
        lines = []
        for entry in entries:
            header = entry.get("header") or {}
            lines.append(
                f"qid: {entry.get('qid', '')} | "
                f"message_id: {entry.get('message_id', '')} | "
                f"sender: {header.get('sender', '')} | "
                f"reason: {entry.get('reason', '')} | "
                f"timestamp: {header.get('timestamp', '')}"
            )
        return "\n".join(lines)

    def _format_show(self, qid: str) -> str:
        entry = self._load_entry(qid)
        if entry is None:
            return f"No quarantine entry with id '{qid}'."
        header = entry.get("header") or {}
        lines = [
            f"qid: {entry.get('qid', '')}",
            f"message_id: {entry.get('message_id', '')}",
            "header:",
            f"  bridge: {header.get('bridge', '')}",
            f"  sender: {header.get('sender', '')}",
            f"  chat_id: {header.get('chat_id', '')}",
            f"  chat_type: {header.get('chat_type', '')}",
            f"  thread_id: {header.get('thread_id') or ''}",
            f"  timestamp: {header.get('timestamp', '')}",
            f"reason: {entry.get('reason', '')}",
            f"detail: {entry.get('detail', '')}",
            "log:",
        ]
        excerpt = entry.get("log_excerpt") or []
        if excerpt:
            lines.extend(f"  {line}" for line in excerpt)
        else:
            lines.append("  (no log excerpt)")
        return "\n".join(lines)

    def _format_log(self, qid: str) -> str:
        entry = self._load_entry(qid)
        if entry is None:
            return f"No quarantine entry with id '{qid}'."
        excerpt = entry.get("log_excerpt") or []
        if not excerpt:
            return "(no log excerpt)"
        return "\n".join(str(line) for line in excerpt)
