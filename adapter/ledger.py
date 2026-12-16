"""Ledger module — inbound dedup ledger (seen keys, pending ids, command markers).

Docking point: constructor takes the host collaborator; public methods
are the module API, private names stay for the compatibility facade.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import time
from pathlib import Path
from .log import get_logger

_log = get_logger("ledger")


class Ledger:
    """Ledger — see module docstring."""

    DEDUP_TTL = 7 * 86400  # 7 days
    DEDUP_CAP = 5000
    DEDUP_KEY_PREFIX = "dk~"
    DEDUP_PENDING_PREFIX = "pk~"
    DEDUP_ID_PENDING_PREFIX = "pi~"
    COMMAND_EXEC_PREFIX = "cx~"
    def __init__(self, host):
        self._host = host
        host._dedup_map = {}
        host._dedup_corrupt = False

    def _dedup_map_path(self) -> Path:
        """Path to the ``dedup_map.json`` persistence file."""
        return self._host._bridge_dir / "dedup_map.json" if self._host._bridge_dir else Path()

    def _load_dedup_map(self) -> None:
        """Load seen inbound message ids from ``dedup_map.json`` (W3).

        A missing file reads as an empty ledger. Unreadable bytes or a
        schema violation (wrong root type, non-object entry, non-numeric
        or non-finite ``ts``) mark the ledger CORRUPT: the bytes are
        preserved, the in-memory map stays empty and every write/unlink
        path refuses until an operator repairs or removes the file.
        """
        self._host._dedup_map: dict[str, dict] = {}
        self._host._dedup_corrupt = False
        p = self._host._dedup_map_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
        except (json.JSONDecodeError, OSError, UnicodeDecodeError) as e:
            self._host._dedup_corrupt = True
            _log.error(
                "dedup_map.json unreadable — ledger writes refused until "
                "repaired: %s", e)
            return
        if not self._host._ledger_doc_ok(data):
            self._host._dedup_corrupt = True
            _log.error(
                "dedup_map.json schema mismatch — ledger writes refused "
                "until repaired")
            return
        self._host._dedup_map = data

    @staticmethod
    def _ledger_doc_ok(data) -> bool:
        """The whole ledger document validates before it is adopted (F05)."""
        if not isinstance(data, dict):
            return False
        for key, value in data.items():
            if not isinstance(key, str) or not isinstance(value, dict):
                return False
            ts = value.get("ts")
            if isinstance(ts, bool) or not isinstance(ts, (int, float)):
                return False
            try:
                if not math.isfinite(float(ts)):
                    return False
            except (OverflowError, ValueError):
                return False
        return True

    def _record_dispatched_id(self, bridge: str, local_id: str) -> bool:
        """Pre-stamp a dispatched inbound message id as PENDING.

        Mirrors the reply-map persistence pattern: prune entries older than
        ``DEDUP_TTL`` on save, hard cap as second safety net. The dedup key
        is ``bridge~local_id`` — local ids are only unique per bridge.

        Two-phase ledger (round-10): the pending entry does NOT suppress
        across a restart — only the confirmation (``_promote_dispatched_id``
        after the pipeline completed) drops later copies. A crash between
        the pre-stamp and the turn retries the file instead of consuming
        it; loop-breaking still holds because the promotion happens between
        two sequential poll files.

        Returns ``True`` when the pending record is durable. A failed
        pre-stamp is reported but not fatal: pending records suppress
        nothing (L1), so the confirmation write is the one that must land.
        """
        if not local_id:
            return False
        if not self._host._record_seen_key(
                self._host.DEDUP_ID_PENDING_PREFIX + f"{bridge}~{local_id}"):
            _log.warning(
                "dispatched id %s~%s not recorded pending — the ledger is "
                "the broken surface, the confirmation still has to land",
                bridge, local_id)
            return False
        return True

    def _promote_dispatched_id(self, raw_key: str) -> bool:
        """Confirm a pending dispatched id: handled without exception.

        One atomic CHECKED write (W2/L6): on failure the in-memory map rolls
        back to the pending record, so RAM never claims a confirmation the
        ledger does not hold. Returns ``True`` when the confirmation is
        durable.
        """
        if not raw_key:
            return True
        previous = self._host._dedup_map
        self._host._dedup_map = {
            k: v for k, v in previous.items()
            if k != self._host.DEDUP_ID_PENDING_PREFIX + raw_key}
        if not self._host._record_seen_key(raw_key):
            self._host._dedup_map = previous
            _log.warning(
                "cannot confirm dispatched id %r — the pending record stays "
                "and the row is kept for the retry", raw_key)
            return False
        return True

    def _record_seen_key(self, raw_key: str) -> bool:
        """Record one seen-dedup key with TTL prune + cap + persist.

        Shared ledger writer for both namespaces in ``dedup_map.json``
        (seen ids ``bridge~local_id``; mirror keys ``dk~<dedupe_key>``).

        ONE checked write (W2): the new map is installed in RAM first so a
        failure can roll it back — RAM never runs ahead of the ledger.

        Retention (L7): pending records (``pk~``/``pi~``) are NEVER pruned
        by TTL or cap while their row can still be retried, so the TTL
        filter and the cap only ever evict CONFIRMED records (oldest first
        under cap pressure). A pending record therefore outlives any TTL
        horizon and is only ever completed by its own promotion (or
        released by an abort).
        """
        if getattr(self._host, "_dedup_corrupt", False):
            _log.error(
                "ledger record %r refused — dedup_map.json is corrupt", raw_key)
            return False
        previous = self._host._dedup_map
        now = time.time()
        ttl = self._host.DEDUP_TTL
        pruned = {
            k: v for k, v in previous.items()
            if (self._host._is_pending_key(k) or self._host._is_command_marker(k)
                or now - self._host._ledger_ts(v) < ttl)
        }
        pruned[raw_key] = {"ts": now}
        cap = self._host.DEDUP_CAP
        if len(pruned) > cap:
            # F04: the confirmations of the transaction in flight are
            # protected like pending records — a cap prune for the second
            # confirmation must never evict the key confirmation of the
            # same transaction (the row would be kept while its key
            # confirmation vanishes from the durable ledger)
            protected = set(getattr(self._host, "_txn_protected", ()) or ())
            pending = {k: v for k, v in pruned.items()
                       if (self._host._is_pending_key(k)
                           or k in protected)
                       or self._host._is_command_marker(k)}
            confirmed = sorted(
                ((k, v) for k, v in pruned.items()
                 if not self._host._is_pending_key(k) and k != raw_key
                 and k not in protected
                 and not self._host._is_command_marker(k)),
                key=lambda kv: self._host._ledger_ts(kv[1]),
                reverse=True,
            )
            if self._host._is_pending_key(raw_key):
                # Pending records are never pruned by cap (L7).
                room = max(0, cap - len(pending))
                kept = dict(confirmed[:room])
                kept.update(pending)
            else:
                # N5: the confirmed record being written is NEVER evicted
                # by its own cap prune — a True return promises the
                # confirmation is durable. Reserved first, then the oldest
                # confirmed records make room; pending records stay (L7),
                # so when pendings already fill the cap the ledger holds
                # them plus this one new confirmation.
                room = max(0, cap - len(pending) - 1)
                kept = dict(confirmed[:room])
                kept[raw_key] = pruned[raw_key]
                kept.update(pending)
            pruned = kept
        if raw_key not in pruned:
            # Defensive: never claim success for a key the write would not
            # carry; the caller keeps the row for the retry.
            _log.warning(
                "ledger record %r cannot be retained under the cap — "
                "nothing written", raw_key)
            return False
        self._host._dedup_map = pruned
        if self._host._write_ledger():
            return True
        self._host._dedup_map = previous
        return False

    @staticmethod
    def _ledger_ts(entry) -> float:
        """The ``ts`` of one ledger record as a float (0.0 when unusable)."""
        try:
            return float((entry or {}).get("ts", 0) or 0)
        except (AttributeError, TypeError, ValueError):
            return 0.0

    def _is_pending_key(self, key: str) -> bool:
        """Is this ledger key an UNCONFIRMED record (``pk~`` / ``pi~``)?"""
        return key.startswith(self._host.DEDUP_PENDING_PREFIX) or key.startswith(
            self._host.DEDUP_ID_PENDING_PREFIX)

    def _is_command_marker(self, key: str) -> bool:
        """Is this ledger key a durable command-execution marker (``cx~``)?

        Pinned like pending records: TTL and cap pruning must never evict
        the proof that a command's side effects already ran — losing it
        would let a confirmation retry execute the command a second time.
        """
        return str(key).startswith(self._host.COMMAND_EXEC_PREFIX)

    def _write_ledger(self) -> bool:
        """Persist the in-memory ledger (checked; the caller rolls back).

        Without a bridge directory there is no durable ledger at all, so
        there is nothing to check and nothing to lose.
        """
        p = self._host._dedup_map_path() if self._host._bridge_dir else None
        if not p:
            return True
        if getattr(self._host, "_dedup_corrupt", False):
            _log.error(
                "refusing to write dedup_map.json — the existing file is "
                "unreadable or corrupt; repair or remove it first")
            return False
        return bool(self._host._atomic_write_json(p, self._host._dedup_map))

    def _is_duplicate(self, bridge: str, data: dict) -> bool:
        """True if this inbound message was already dispatched.

        Only messages carrying a wrapper-provided stable id (``id`` or
        ``message_id``) can be deduped; without one the adapter stays
        at-least-once (dispatch, then unlink) exactly as before.
        """
        local_id = data.get("id") or data.get("message_id") or ""
        if not local_id:
            return False
        key = f"{bridge}~{local_id}"
        if key in self._host._dedup_map:
            return True
        return False

    @staticmethod
    def _mint_dedupe_key(gateway_msg_id: str) -> str:
        """Stable per-dispatch identity: hash of the gateway_msg_id."""
        digest = hashlib.sha256(str(gateway_msg_id).encode("utf-8")).hexdigest()
        return f"bdk1-{digest[:16]}"

    @staticmethod
    def _inbound_dedupe_key(data: dict) -> str:
        """Extract ``metadata.dedupe_key`` from an inbound inbox JSON (or '')."""
        meta = data.get("metadata")
        if isinstance(meta, dict):
            key = meta.get("dedupe_key")
            if isinstance(key, str) and key.strip():
                return key.strip()
        return ""

    def _is_seen_dedupe_key(self, key: str) -> bool:
        """True if this dedupe_key was already CONFIRMED handled.

        Pending keys (recorded but the turn never completed) do NOT count:
        a crash between the pre-stamp and the turn must retry the message
        instead of silently consuming it (two-phase ledger).
        """
        return bool(key) and (self._host.DEDUP_KEY_PREFIX + key) in self._host._dedup_map

    def _command_exec_marker(self, bridge: str, filepath, data: dict) -> str:
        """Durable occurrence identity for a ``/unified`` command row.

        The dedupe_key when the sender supplied one; else a hash over the
        row identity (bridge, inbox filename, sender, raw text) — stable
        across retries of the same row, distinct for a new message that
        happens to reuse the filename.
        """
        key = self._host._inbound_dedupe_key(data)
        if key:
            return key
        try:
            stamp = str(filepath.stat().st_mtime_ns)
        except OSError:
            stamp = ""
        basis = "\x00".join([bridge, getattr(filepath, "name", ""),
                              stamp,
                              str(data.get("sender") or ""),
                              str(data.get("text") or "")])
        return "row-" + hashlib.sha256(basis.encode("utf-8")).hexdigest()[:32]

    def _command_executed(self, marker: str) -> bool:
        """True if this command's effect already happened durably."""
        return bool(marker) and (self._host.COMMAND_EXEC_PREFIX + marker) in self._host._dedup_map

    def _mark_command_executed(self, marker: str) -> bool:
        """Durably record that the command's side effects have run."""
        if not marker:
            return False
        return self._host._record_seen_key(self._host.COMMAND_EXEC_PREFIX + marker)

    def _record_dedupe_key(self, key: str) -> bool:
        """Pre-stamp a dedupe_key as PENDING (handled-never-yet).

        The pending entry suppresses nothing across a restart: only the
        confirmed ``dk~`` entry (written by :meth:`_promote_dedupe_key`
        when the pipeline completed) drops later copies. Loop-breaking
        still holds, because the promotion happens between two sequential
        poll files — a same-run loop-back copy sees the confirmed key.
        """
        if not key:
            return False
        if not self._host._record_seen_key(self._host.DEDUP_PENDING_PREFIX + key):
            _log.warning(
                "dedupe key %r not recorded pending — the ledger is the "
                "broken surface, the confirmation still has to land", key)
            return False
        return True

    def _promote_dedupe_key(self, key: str) -> bool:
        """Confirm a pending key: handled without exception.

        One atomic CHECKED write (W2/L6): a failure rolls the in-memory map
        back to the pending record and returns ``False``, so the funnel can
        keep the row instead of unlinking a row whose bookkeeping is not
        durable.
        """
        if not key:
            return True
        previous = self._host._dedup_map
        self._host._dedup_map = {
            k: v for k, v in previous.items()
            if k != self._host.DEDUP_PENDING_PREFIX + key}
        if not self._host._record_seen_key(self._host.DEDUP_KEY_PREFIX + key):
            self._host._dedup_map = previous
            _log.warning(
                "cannot confirm dedupe key %r — the pending record stays and "
                "the row is kept for the retry", key)
            return False
        return True

    def _release_pending_dedupe_key(self, key: str) -> bool:
        """Drop a pending key after a pipeline exception: the retry
        re-stamps it (at-least-once across the crash)."""
        if not key:
            return True
        return self._host._drop_pending(self._host.DEDUP_PENDING_PREFIX + key)

    def _release_dispatched_id(self, raw_key: str) -> bool:
        """Release a pending dispatched id after a pipeline exception (the
        retry re-stamps it — no-loss mirror of the two-phase dedupe key)."""
        if not raw_key:
            return True
        return self._host._drop_pending(self._host.DEDUP_ID_PENDING_PREFIX + raw_key)

    def _drop_pending(self, pending_key: str) -> bool:
        """Remove ONE pending record with a checked write + RAM rollback.

        A failed release keeps the record in RAM *and* on disk (pending
        suppresses nothing, so the retry path is unaffected either way).
        """
        previous = self._host._dedup_map
        if pending_key not in previous:
            return True
        self._host._dedup_map = {k: v for k, v in previous.items()
                           if k != pending_key}
        if self._host._write_ledger():
            return True
        self._host._dedup_map = previous
        _log.warning(
            "pending record %r could not be released — it stays pending and "
            "suppresses nothing", pending_key)
        return False

    def _warn_unreadable_state(self) -> None:
        """Rate-limited warning for the halted ingress (F03)."""
        import time as _time
        now = _time.monotonic()
        last = getattr(self._host, "_unreadable_warn_ts", 0.0)
        if now - last >= 60.0:
            self._host._unreadable_warn_ts = now
            _log.warning(
                "ingress halted: unified_threads.json is unreadable or "
                "corrupt — inbox rows stay untouched until the state is "
                "repaired and reloaded")

