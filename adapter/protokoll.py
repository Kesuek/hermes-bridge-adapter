"""Protokoll module — conversation protocol collector and open/close lifecycle.

Docking point: constructor takes the host collaborator; public methods
are the module API, private names stay for the compatibility facade.
"""

from __future__ import annotations

import re
from pathlib import Path
from .config import _now_iso
from .log import get_logger
from .storage import mkdir_private as _mkdir_private

_log = get_logger("protokoll")


class Protokoll:
    """Protokoll — see module docstring."""

    def __init__(self, host):
        self._host = host

    def _safe_protokoll_name(self, raw: str) -> str | None:
        """Filesystem-safe protokoll sitzung/thread leaf name.

        Mirrors :meth:`_resolve_media_path`: the candidate artifact path is
        canonicalized and must stay under ``<bridge_dir>/protokoll``; a
        crafted ``../``-traversal (or absolute path) escapes the bridge
        tree and is rejected (returns ``None``). The returned name is the
        ``Path(raw).name`` basename so nested separators collapse to a
        single leaf — the artifact always lands at
        ``<bridge_dir>/protokoll/<thread>/<basename>.md``.
        """
        if not raw or not self._host._bridge_dir:
            return None
        base = self._host._bridge_dir / "protokoll"
        candidate = (base / f"{raw}.md")
        try:
            resolved = candidate.resolve()
        except (OSError, ValueError):
            return None
        if not resolved.is_relative_to(self._host._bridge_dir.resolve()):
            _log.warning(
                "Rejecting protokoll name escaping bridge dir: %r (resolved: %s)",
                raw, resolved,
            )
            return None
        leaf = Path(raw).name
        if not leaf or leaf in (".", ".."):
            return None
        return leaf

    def _protokoll_dir(self, thread_name: str) -> Path:
        """Directory where protokoll artifacts are stored: <bridge_dir>/protokoll/<thread>/.

    # the thread name is used as a filesystem directory component and
        must never escape the ``protokoll`` root. A crafted name like ``../../evil``
        (or an absolute path) is collapsed to its basename leaf, so the artifact
        always lands under ``<bridge_dir>/protokoll/<basename>/``. Lookup by the
        original thread name is unaffected — this only sanitizes the on-disk dir.
        """
        if not self._host._bridge_dir:
            return Path()
        leaf = Path(thread_name).name
        if not leaf or leaf in (".", ".."):
            return Path()
        return self._host._bridge_dir / "protokoll" / leaf

    def _cmd_unified_protokoll_open(
        self, bridge: str, data: dict, name: str, sitzung: str = ""
    ) -> str:
        """Open a protokoll session (leader-only).

        ``/unified protokoll open <thread> [sitzung]`` — the sender must be
        the thread leader (``created_by``). Records an active ``protokoll``
        state on the thread that the inbound path appends messages to.
        The session name defaults to the thread name.
        """
        thread = self._host._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        sender = data.get("sender", "")
        if sender != thread.get("created_by", ""):
            return "Protokoll is leader-only. Only the thread creator can open a session."
        # sanitize the sitzung name BEFORE storing it. A malicious
        # name like `../../evil` would otherwise escape the protokoll dir
        # when the artifact is written on close.
        raw_sitzung = sitzung or name
        sitzung_name = self._host._safe_protokoll_name(raw_sitzung)
        if sitzung_name is None:
            return (
                f"Invalid protokoll session name '{raw_sitzung}': name must "
                f"not escape the protokoll directory."
            )
        had_prot = "protokoll" in thread
        previous_prot = thread.get("protokoll")
        previous_mode = thread.get("mode")
        thread["protokoll"] = {
            "name": sitzung_name,
            "opened_at": _now_iso(),
            "opened_by": sender,
            "messages": [],
        }
        thread["mode"] = "protokoll"
        if not self._host._save_unified_threads():
            # a failed state write must not report a successful open: roll
            # the in-RAM mutation back (the disk truth is the old state)
            if had_prot:
                thread["protokoll"] = previous_prot
            else:
                thread.pop("protokoll", None)
            if previous_mode is None:
                thread.pop("mode", None)
            else:
                thread["mode"] = previous_mode
            return (
                f"Failed to persist protokoll open for '{name}' — the "
                f"state write failed; the session is NOT open."
            )
        return (
            f"Protokoll session '{sitzung_name}' opened for '{name}'. "
            f"Incoming messages are collected; close with "
            f"/unified protokoll close {name}."
        )

    def _cmd_unified_protokoll_close(
        self, bridge: str, data: dict, name: str
    ) -> str:
        """Close the protokoll session and write the artifact (leader-only).

        Renders the collected messages as Markdown under
        ``<bridge_dir>/protokoll/<thread>/<sitzung>.md`` and clears the
        live ``protokoll`` state. If no session is open, replies with a
        hint instead.
        """
        thread = self._host._unified_threads.get(name)
        if not thread:
            return f"Unified thread '{name}' not found."
        sender = data.get("sender", "")
        if sender != thread.get("created_by", ""):
            return "Protokoll is leader-only. Only the thread creator can close a session."
        prot = thread.get("protokoll")
        if not prot:
            return (
                f"No open protokoll session for '{name}'. "
                f"Open one with /unified protokoll open {name}."
            )
        # re-sanitize the stored sitzung name (defence-in-depth —
        # an older adapter version may have accepted a traversal name, or
        # the persistence file may have been tampered with). The artifact
        # path is built from this name; refuse to write if it escapes.
        raw_sitzung = prot.get("name", name)
        sitzung_name = self._host._safe_protokoll_name(raw_sitzung)
        if sitzung_name is None:
            _log.warning(
                "Rejecting protokoll close with unsafe stored name %r (thread=%s)",
                raw_sitzung, name,
            )
            return (
                f"Invalid protokoll session name '{raw_sitzung}': name "
                f"escapes the protokoll directory. Artifact not written."
            )
        out_dir = self._host._protokoll_dir(name)
        try:
            _mkdir_private(out_dir)  # owner-only, umask-independent
        except OSError as e:
            return f"Failed to create protokoll dir: {e}"
        lines = [
            f"# Protokoll: {sitzung_name}",
            "",
            f"- Thread: {name}",
            f"- Opened: {prot.get('opened_at', '')}",
            f"- Closed: {_now_iso()}",
            f"- Leader: {prot.get('opened_by', sender)}",
            "",
            "## Verlauf",
            "",
        ]
        msgs = prot.get("messages", [])
        if not msgs:
            lines.append("_Keine Nachrichten gesammelt._")
            lines.append("")
            lines.append(
                "> Hinweis: Diese Sitzung wurde nachträglich angelegt. Die "
                "Zusammenfassung der Historie übernimmt der Agent auf Anforderung."
            )
            lines.append("")
        else:
            for m in msgs:
                ts = m.get("ts", "")
                who = m.get("sender_name") or m.get("sender", "")
                lines.append(f"### {ts} — {who}")
                lines.append("")
                lines.append(m.get("text", ""))
                lines.append("")
        artifact = out_dir / f"{sitzung_name}.md"
        try:
            artifact.write_text("\n".join(lines), "utf-8")
        except OSError as e:
            return f"Failed to write protokoll artifact: {e}"
        # Clear the live state and revert to participant mode.
        previous_prot = prot
        previous_mode = thread.get("mode")
        thread["protokoll"] = None
        thread["mode"] = "participant"
        if not self._host._save_unified_threads():
            # the artifact landed, but the state write did not: report the
            # failure instead of a successful close and keep the session
            # open in RAM (the disk truth is still the open session)
            thread["protokoll"] = previous_prot
            if previous_mode is None:
                thread.pop("mode", None)
            else:
                thread["mode"] = previous_mode
            return (
                f"Failed to persist protokoll close for '{name}' — the "
                f"state write failed; the session is still open (artifact "
                f"was written to {artifact})."
            )
        return (
            f"Protokoll session '{sitzung_name}' closed. "
            f"Artifact: {artifact}"
        )

