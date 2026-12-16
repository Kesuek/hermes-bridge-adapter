"""Delivery module — delivery evidence (receipts) and reply correlation (reply map).

Docking point: constructor takes the host collaborator; public methods
are the module API, private names stay for the compatibility facade.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from .config import _now_iso
from .log import get_logger
from .storage import mkdir_private as _mkdir_private

_log = get_logger("delivery")


class Receipts:
    """Receipts — see module docstring."""

    DELIVERY_RECEIPT_CAP = 500
    def __init__(self, host):
        self._host = host

    def delivery_receipts_path(self, bridge: str) -> Path:
        """Path to the per-bridge delivery receipt JSONL file."""
        return (
            self._host._bridge_dir / "delivery_receipts" / f"{bridge}.jsonl"
            if self._host._bridge_dir else Path()
        )

    def _write_delivery_receipt(
        self, bridge: str, data: dict, filepath: Path, *,
        delivered: bool, reason: str | None = None,
        dedupe_key: str = "", quarantine_id: str = "",
    ) -> dict:
        """Append one receipt line to ``delivery_receipts/<bridge>.jsonl``.

        Best-effort (a receipt failure must never break dispatch) and
        bounded (keeps the last ``DELIVERY_RECEIPT_CAP`` lines). Returns
        the receipt dict — this is the Task-Result shape the wrapper side
        (and callers of ``_process_incoming``) see. A drop disposition
        carries its ``quarantine_id`` (the archived entry of this row).
        """
        receipt = {
            "ts": _now_iso(),
            "bridge": bridge,
            "file": filepath.name,
            "message_id": data.get("id") or data.get("message_id") or "",
            "dedupe_key": dedupe_key or self._host._inbound_dedupe_key(data),
            "delivered_to_agent": bool(delivered),
            "drop_reason": reason,
        }
        if quarantine_id:
            receipt["quarantine_id"] = quarantine_id
        p = self._host.delivery_receipts_path(bridge)
        if p:
            lines: list[str] = []
            try:
                if p.exists():
                    lines = p.read_text("utf-8").splitlines()
            except OSError:
                lines = []
            lines.append(json.dumps(receipt, ensure_ascii=False))
            del lines[:-self._host.DELIVERY_RECEIPT_CAP]
            try:
                _mkdir_private(p.parent)  # S-F3: owner-only, umask-independent
                tmp = p.with_suffix(".jsonl.tmp")
                tmp.write_text(
                    "\n".join(lines) + "\n", encoding="utf-8")
                os.replace(tmp, p)
            except OSError as e:
                _log.warning(
                    "Delivery receipt write failed for %s: %s", p, e)
        return receipt



class ReplyMap:
    """ReplyMap — see module docstring."""

    REPLY_MAP_TTL = 7 * 86400  # 7 days
    REPLY_MAP_CAP = 5000
    def __init__(self, host):
        self._host = host
        host._reply_map = {}

    def _reply_map_path(self) -> Path:
        """Path to the ``reply_map.json`` persistence file."""
        return self._host._bridge_dir / "reply_map.json" if self._host._bridge_dir else Path()

    def _load_reply_map(self) -> None:
        """Load the gateway→local reply map from ``reply_map.json`` (best-effort).

        Missing or unreadable files reset ``_reply_map`` to an empty dict
        so the adapter keeps running instead of crashing on a bad file.
        """
        self._host._reply_map = {}
        p = self._host._reply_map_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
            if isinstance(data, dict):
                self._host._reply_map = data
        except (json.JSONDecodeError, OSError) as e:
            _log.warning("Bad reply_map.json: %s", e)

    def _save_reply_map(self) -> None:
        """Persist the reply map to ``reply_map.json`` (atomic write).

        prune entries older than ``REPLY_MAP_TTL`` (default 7 days)
        so the map doesn't grow unbounded — each inbound appends an entry
        and each save rewrites the whole file, so an unbounded map is
        O(n²) over time. A hard cap (``REPLY_MAP_CAP``) drops the oldest
        entries if the map still exceeds the cap after pruning (defence
        in depth: a flood of inbound within the TTL can't exhaust memory).
        """
        p = self._host._reply_map_path()
        if not p:
            return
        now = time.time()
        ttl = self._host.REPLY_MAP_TTL
        # Prune entries older than the TTL. Entries without a ``ts``
        # stamp (legacy data written before the TTL prune) are kept as-is —
        # pruning them would silently drop pre-existing reply chains. New
        # inbound
        # registrations always stamp ``ts`` (see _process_incoming).
        pruned = {
            k: v for k, v in self._host._reply_map.items()
            if "ts" not in v or now - float(v.get("ts", 0)) < ttl
        }
        # Hard cap: if still over the limit, keep the newest CAP entries.
        cap = self._host.REPLY_MAP_CAP
        if len(pruned) > cap:
            kept = sorted(
                pruned.items(),
                key=lambda kv: float(kv[1].get("ts", 0)),
                reverse=True,
            )[:cap]
            pruned = dict(kept)
        self._host._reply_map = pruned
        self._host._atomic_write_json(p, self._host._reply_map)

    def _resolve_reply_to(self, reply_to: str | None) -> str | None:
        """Resolve a gateway_msg_id reply_to to the bridge-local id.

        If ``reply_to`` is a known gateway_msg_id in the reply map, return
        the stored ``local_msg_id`` (the bridge-local message id the wrapper
        understands). Otherwise return ``reply_to`` unchanged so
        bridge-local reply chains still work transparently.
        """
        if reply_to and reply_to in self._host._reply_map:
            return self._host._reply_map[reply_to]["local_msg_id"]
        return reply_to

