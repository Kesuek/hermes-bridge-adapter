"""Ingress mixin: registry discovery, inbox polling, dedupe ledger.

Carries the IngressMixin methods (registry scan/reconcile, poll loop
with parse quarantine + inbound_rules, ledger bookkeeping) and the
module-level ``scan_registry``. Pure mixin — all state stays in
``BridgeAdapter.__init__`` (processing.py).
"""



import asyncio
import errno
import hashlib
import json
import logging
import math
import os
import shutil
import time
from pathlib import Path
from .config import (
    BridgeConfig,
    BridgeManifest,
    REGISTRY_POLL_INTERVAL,
    _mkdir_private,
    read_manifest,
)




# Pinned channel: the split modules share the former flat-module
# logger name so log records keep the ``adapter`` identity.
logger = logging.getLogger("adapter")

class IngressMixin:
    # ── Registry: runtime discovery ────────────────────────────────────

    async def _registry_loop(self) -> None:
        """Periodically scan ``registry/`` and reconcile bridges.

        New manifests → register (create dirs, add to ``_bridges``).
        Removed manifests → unregister (cleanup dirs, drop from ``_bridges``).
        The poll/status/cleanup loops iterate over ``self._bridges`` directly,
        so changes here take effect on their next cycle without a restart.
        """
        while self._running:
            try:
                await self._reconcile_registry()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.warning("Registry reconcile error: %s", e)
            await asyncio.sleep(REGISTRY_POLL_INTERVAL)

    async def _reconcile_registry(self) -> None:
        """Async wrapper around :meth:`_reconcile_registry_sync`.

        Kept async so the registry loop can ``await`` it; the work itself is
        synchronous (file I/O + in-memory bookkeeping).
        """
        self._reconcile_registry_sync()

    def _reconcile_registry_sync(self) -> None:
        """Diff the current registry against ``self._bridges`` and apply changes."""
        if not self._registry_dir:
            return
        manifests = scan_registry(self._registry_dir)

        # New bridges: register any manifest not yet known.
        for name, m in manifests.items():
            if name not in self._bridges:
                self._register_bridge(name, m)
                logger.info("Bridge '%s' registered (registry)", name)
                continue
            cached = self._manifests.get(name)
            if cached is not m and (cached is None or vars(cached) != vars(m)):
                # Manifest edited on disk — restart-free updates are the
                # documented contract (e.g. edited inbound_rules or
                # agent_instructions take effect on the next reconcile).
                # The bridges/config caches swap in place; directories are
                # left alone (no unregister/re-register churn).
                self._manifests[name] = m
                self._bridge_configs[name] = BridgeConfig(name, self._extra, manifest=m)
                logger.info("Bridge '%s' manifest refreshed (registry edit)", name)

        # Removed bridges: drop any known bridge no longer in the registry.
        for name in list(self._bridges):
            if name not in manifests:
                self._unregister_bridge(name)
                logger.info("Bridge '%s' unregistered (registry rm)", name)

    def _register_bridge(self, name: str, manifest: BridgeManifest) -> None:
        """Register a new bridge: track it and create its directory tree."""
        self._bridges.append(name)
        self._manifests[name] = manifest
        self._bridge_configs[name] = BridgeConfig(name, self._extra, manifest=manifest)
        if not self._bridge_dir:
            return
        # Create the per-bridge directory tree so the next poll cycle can
        # use it immediately. inbox/outbox are created on demand by the
        # wrapper/adapter, but pre-creating avoids first-cycle races.
        # adapter-created dirs carry no explicit mode — under a
        # permissive umask they would be group/world-accessible. Force
        # owner-only on every leaf (umask-independent, also re-tightens
        # dirs created by older adapter versions).
        for leaf in (
            self._bridge_dir / "inbox" / name,
            self._bridge_dir / "outbox" / name,
            self._bridge_dir / "status" / name,
            self._bridge_dir / "media" / name / "incoming",
            self._bridge_dir / "media" / name / "outgoing",
        ):
            _mkdir_private(leaf)

    def _unregister_bridge(self, name: str) -> None:
        """Unregister a bridge: drop it and clean up its status/media dirs.

        inbox/outbox are left in place (they may still contain in-flight
        files the wrapper needs to drain); only status/ and media/ are
        removed, since a re-registration would recreate them anyway.
        """
        if name in self._bridges:
            self._bridges.remove(name)
        self._manifests.pop(name, None)
        self._bridge_configs.pop(name, None)
        if not self._bridge_dir:
            return
        for sub in ("status", "media"):
            d = self._bridge_dir / sub / name
            if d.exists():
                shutil.rmtree(d, ignore_errors=True)

    # Inbound dedup. The delivery contract is at-least-once: a crash
    # between ``handle_message`` and ``_unlink_inbox_file`` leaves the file
    # on disk and it is dispatched again on the next poll (or after a
    # restart — ``_seen_files`` is in-memory). Wrappers that carry a stable
    # per-message id (``id``/``message_id``) let the adapter close that gap:
    # seen ids are recorded here and duplicates are dropped before dispatch.
    DEDUP_TTL = 7 * 86400  # 7 days
    DEDUP_CAP = 5000

    def _dedup_map_path(self) -> Path:
        """Path to the ``dedup_map.json`` persistence file."""
        return self._bridge_dir / "dedup_map.json" if self._bridge_dir else Path()

    def _load_dedup_map(self) -> None:
        """Load seen inbound message ids from ``dedup_map.json`` (W3).

        A missing file reads as an empty ledger. Unreadable bytes or a
        schema violation (wrong root type, non-object entry, non-numeric
        or non-finite ``ts``) mark the ledger CORRUPT: the bytes are
        preserved, the in-memory map stays empty and every write/unlink
        path refuses until an operator repairs or removes the file.
        """
        self._dedup_map: dict[str, dict] = {}
        self._dedup_corrupt = False
        p = self._dedup_map_path()
        if not p or not p.exists():
            return
        try:
            data = json.loads(p.read_text("utf-8"))
        except (json.JSONDecodeError, OSError, UnicodeDecodeError) as e:
            self._dedup_corrupt = True
            logger.error(
                "dedup_map.json unreadable — ledger writes refused until "
                "repaired: %s", e)
            return
        if not self._ledger_doc_ok(data):
            self._dedup_corrupt = True
            logger.error(
                "dedup_map.json schema mismatch — ledger writes refused "
                "until repaired")
            return
        self._dedup_map = data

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
        if not self._record_seen_key(
                self.DEDUP_ID_PENDING_PREFIX + f"{bridge}~{local_id}"):
            logger.warning(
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
        previous = self._dedup_map
        self._dedup_map = {
            k: v for k, v in previous.items()
            if k != self.DEDUP_ID_PENDING_PREFIX + raw_key}
        if not self._record_seen_key(raw_key):
            self._dedup_map = previous
            logger.warning(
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
        if getattr(self, "_dedup_corrupt", False):
            logger.error(
                "ledger record %r refused — dedup_map.json is corrupt", raw_key)
            return False
        previous = self._dedup_map
        now = time.time()
        ttl = self.DEDUP_TTL
        pruned = {
            k: v for k, v in previous.items()
            if (self._is_pending_key(k) or self._is_command_marker(k)
                or now - self._ledger_ts(v) < ttl)
        }
        pruned[raw_key] = {"ts": now}
        cap = self.DEDUP_CAP
        if len(pruned) > cap:
            # F04: the confirmations of the transaction in flight are
            # protected like pending records — a cap prune for the second
            # confirmation must never evict the key confirmation of the
            # same transaction (the row would be kept while its key
            # confirmation vanishes from the durable ledger)
            protected = set(getattr(self, "_txn_protected", ()) or ())
            pending = {k: v for k, v in pruned.items()
                       if (self._is_pending_key(k)
                           or k in protected)
                       or self._is_command_marker(k)}
            confirmed = sorted(
                ((k, v) for k, v in pruned.items()
                 if not self._is_pending_key(k) and k != raw_key
                 and k not in protected
                 and not self._is_command_marker(k)),
                key=lambda kv: self._ledger_ts(kv[1]),
                reverse=True,
            )
            if self._is_pending_key(raw_key):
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
            logger.warning(
                "ledger record %r cannot be retained under the cap — "
                "nothing written", raw_key)
            return False
        self._dedup_map = pruned
        if self._write_ledger():
            return True
        self._dedup_map = previous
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
        return key.startswith(self.DEDUP_PENDING_PREFIX) or key.startswith(
            self.DEDUP_ID_PENDING_PREFIX)

    def _is_command_marker(self, key: str) -> bool:
        """Is this ledger key a durable command-execution marker (``cx~``)?

        Pinned like pending records: TTL and cap pruning must never evict
        the proof that a command's side effects already ran — losing it
        would let a confirmation retry execute the command a second time.
        """
        return str(key).startswith(self.COMMAND_EXEC_PREFIX)

    def _write_ledger(self) -> bool:
        """Persist the in-memory ledger (checked; the caller rolls back).

        Without a bridge directory there is no durable ledger at all, so
        there is nothing to check and nothing to lose.
        """
        p = self._dedup_map_path() if self._bridge_dir else None
        if not p:
            return True
        if getattr(self, "_dedup_corrupt", False):
            logger.error(
                "refusing to write dedup_map.json — the existing file is "
                "unreadable or corrupt; repair or remove it first")
            return False
        return bool(self._atomic_write_json(p, self._dedup_map))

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
        if key in self._dedup_map:
            return True
        return False

    # ── Mirror dedupe_key ─────────────────────────────────
    #
    # Unified-thread mirror copies identify the LOGICAL message they carry
    # via ``metadata.dedupe_key`` instead of the transport-local id. a2a
    # wrappers mint a fresh request/file id per hop, so a copy that loops
    # back through the relay chain carries a NEW ``id`` every hop (the live
    # P2 finding: triple-mirrored messages in a thread whose members are all
    # a2a peers). The dedupe_key is minted once by the FIRST dispatch of the
    # logical message and propagated verbatim by every mirror; a copy coming
    # back with a seen key is dropped before any turn or relay. Keys live in
    # the same ``dedup_map.json`` ledger as the id dedup, namespaced ``dk~``.
    DEDUP_KEY_PREFIX = "dk~"
    DEDUP_PENDING_PREFIX = "pk~"
    DEDUP_ID_PENDING_PREFIX = "pi~"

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
        return bool(key) and (self.DEDUP_KEY_PREFIX + key) in self._dedup_map

    COMMAND_EXEC_PREFIX = "cx~"

    def _command_exec_marker(self, bridge: str, filepath, data: dict) -> str:
        """Durable occurrence identity for a ``/unified`` command row.

        The dedupe_key when the sender supplied one; else a hash over the
        row identity (bridge, inbox filename, sender, raw text) — stable
        across retries of the same row, distinct for a new message that
        happens to reuse the filename.
        """
        key = self._inbound_dedupe_key(data)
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
        return bool(marker) and (self.COMMAND_EXEC_PREFIX + marker) in self._dedup_map

    def _mark_command_executed(self, marker: str) -> bool:
        """Durably record that the command's side effects have run."""
        if not marker:
            return False
        return self._record_seen_key(self.COMMAND_EXEC_PREFIX + marker)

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
        if not self._record_seen_key(self.DEDUP_PENDING_PREFIX + key):
            logger.warning(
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
        previous = self._dedup_map
        self._dedup_map = {
            k: v for k, v in previous.items()
            if k != self.DEDUP_PENDING_PREFIX + key}
        if not self._record_seen_key(self.DEDUP_KEY_PREFIX + key):
            self._dedup_map = previous
            logger.warning(
                "cannot confirm dedupe key %r — the pending record stays and "
                "the row is kept for the retry", key)
            return False
        return True

    def _release_pending_dedupe_key(self, key: str) -> bool:
        """Drop a pending key after a pipeline exception: the retry
        re-stamps it (at-least-once across the crash)."""
        if not key:
            return True
        return self._drop_pending(self.DEDUP_PENDING_PREFIX + key)

    def _release_dispatched_id(self, raw_key: str) -> bool:
        """Release a pending dispatched id after a pipeline exception (the
        retry re-stamps it — no-loss mirror of the two-phase dedupe key)."""
        if not raw_key:
            return True
        return self._drop_pending(self.DEDUP_ID_PENDING_PREFIX + raw_key)

    def _drop_pending(self, pending_key: str) -> bool:
        """Remove ONE pending record with a checked write + RAM rollback.

        A failed release keeps the record in RAM *and* on disk (pending
        suppresses nothing, so the retry path is unaffected either way).
        """
        previous = self._dedup_map
        if pending_key not in previous:
            return True
        self._dedup_map = {k: v for k, v in previous.items()
                           if k != pending_key}
        if self._write_ledger():
            return True
        self._dedup_map = previous
        logger.warning(
            "pending record %r could not be released — it stays pending and "
            "suppresses nothing", pending_key)
        return False

    # ── Polling ─────────────────────────────────────────────────────

    def _warn_unreadable_state(self) -> None:
        """Rate-limited warning for the halted ingress (F03)."""
        import time as _time
        now = _time.monotonic()
        last = getattr(self, "_unreadable_warn_ts", 0.0)
        if now - last >= 60.0:
            self._unreadable_warn_ts = now
            logger.warning(
                "ingress halted: unified_threads.json is unreadable or "
                "corrupt — inbox rows stay untouched until the state is "
                "repaired and reloaded")

    def _unlink_inbox_file(self, filepath: Path) -> None:
        """Remove a processed inbox file and its seen-marker.

        Wraps the plain unlink in OSError-quiet (like every caller did) and
        additionally discards the path from ``_seen_files``: previously the
        set only ever grew, so entries for already-deleted files accumulated
        for the whole process lifetime. With the discard the set stays
        proportional to the number of in-flight files.
        """
        try:
            filepath.unlink()
        except OSError:
            pass
        self._seen_files.discard(str(filepath.absolute()))

    async def _poll_loop(self) -> None:
        """Poll all bridge inbox directories continuously."""
        while self._running:
            try:
                await self._poll_all()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.warning("Poll error: %s", e)
            await asyncio.sleep(self._poll_interval)

    async def _poll_all(self) -> None:
        """Check each bridge's inbox for new files."""
        if (getattr(self, "_unified_state_unreadable", False)
                or getattr(self, "_unified_replay_failed", False)):
            # F03: the unified state file is unreadable (or a failed replay
            # left the journal unconverged) — ingress is halted
            # before any side effect. Processing a row would run the gates
            # on an empty thread map (direct dispatch instead of the
            # message's real mode) and then consume the inbox file. The
            # bytes stay, no seen-marker is written, no receipt is emitted;
            # only a rate-limited warning reports the halt.
            self._warn_unreadable_state()
            return
        for bridge in self._bridges:
            inbox_dir = self._bridge_dir / "inbox" / bridge
            if not inbox_dir.exists():
                continue
            try:
                files = sorted(inbox_dir.iterdir(), key=lambda p: p.stat().st_mtime)
            except OSError:
                continue

            for filepath in files:
                if not filepath.suffix == ".json":
                    continue
                # Reject symlinks in the inbox. The inbox is a
                # drop-point that the wrapper writes real files to; a
                # symlink could point at /etc/passwd or another bridge's
                # state file, letting a malicious or compromised wrapper
                # read arbitrary files through the adapter. Reject (skip
                # + mark seen) without following the link.
                if filepath.is_symlink():
                    logger.warning(
                        "Rejecting symlink in inbox: %s", filepath
                    )
                    self._seen_files.add(str(filepath.absolute()))
                    continue
                key = str(filepath.absolute())
                if key in self._seen_files:
                    continue

                # the is_symlink() check above races this read
                # (TOCTOU): a wrapper with inbox write access can swap a
                # symlink into the path between the check and the open, and
                # ``read_text`` would follow it. Open with O_NOFOLLOW instead
                # — the open itself refuses a symlinked final component
                # (ELOOP), so nothing swapped in after the check can be
                # read through.
                try:
                    try:
                        fd = os.open(filepath, os.O_RDONLY | os.O_NOFOLLOW)
                    except OSError as e:
                        if e.errno == errno.ELOOP:
                            logger.warning(
                                "Rejecting symlink in inbox (race): %s",
                                filepath,
                            )
                            self._seen_files.add(key)
                            continue
                        # Any other OSError (e.g. the file vanished between
                        # the scan and the open) goes through the
                        # retry/quarantine path below, like before.
                        raise
                    with os.fdopen(fd, "r", encoding="utf-8") as fh:
                        raw = fh.read()
                    data = json.loads(raw)
                except (json.JSONDecodeError, OSError, UnicodeDecodeError) as e:
                    # do NOT mark seen — the file may be a torn read
                    # of a concurrent atomic write, or recover
                    # later. Retried on the next poll — up to
                    # PARSE_FAILURE_LIMIT attempts, after which the
                    # file is quarantined as *.corrupt (renamed, not
                    # deleted — content stays available for forensics) so
                    # the *.json glob no longer picks it up. An invalid
                    # UTF-8 payload (UnicodeDecodeError) is a decode
                    # failure like any other: it lands in the same bounded
                    # retry/quarantine path instead of aborting the whole
                    # poll cycle before later, valid files are reached.
                    n = self._parse_failures.get(key, 0) + 1
                    if n >= self.PARSE_FAILURE_LIMIT:
                        corrupt = filepath.with_suffix(
                            filepath.suffix + ".corrupt"
                        )
                        # an existing quarantine file must keep its
                        # content: pick a free sibling name instead of
                        # overwriting the previous forensic copy
                        bump = 1
                        while corrupt.exists():
                            corrupt = filepath.with_suffix(
                                filepath.suffix + f".corrupt.{bump}")
                            bump += 1
                        renamed = False
                        try:
                            filepath.rename(corrupt)
                            renamed = True
                        except OSError:
                            pass  # retried next poll
                        if not renamed:
                            # the quota is reached but the rename failed:
                            # keep the counter and try again next poll —
                            # the row is NOT marked done before its bytes
                            # are safely parked
                            self._parse_failures[key] = n
                            logger.warning(
                                "Quarantine rename failed — retrying next "
                                "poll: %s", filepath)
                            continue
                        self._parse_failures.pop(key, None)
                        self._seen_files.add(key)
                        logger.error(
                            "Quarantined inbox file after %d failed parses"
                            " (quarantine): %s -> %s (%s)",
                            n, filepath, corrupt, e,
                        )
                    else:
                        self._parse_failures[key] = n
                        logger.warning("Invalid JSON in %s (will retry): %s",
                                       filepath, e)
                    continue
                # Parse succeeded: reset the failure counter (a torn read
                # that later succeeds must not accumulate toward quarantine).
                self._parse_failures.pop(key, None)
                self._seen_files.add(key)

                # a transient processing failure must not turn the
                # just-added seen-entry into a tombstone. An exception
                # escaping _process_incoming (e.g. from handle_message)
                # previously killed this file until a restart reset the
                # in-memory set: it stayed on disk, was skipped by the
                # seen-check above and produced no receipt. Discard the
                # entry so the next poll retries the file. No receipt is
                # written for the failed attempt — the turn state is
                # unknown and the successful retry writes the normal
                # receipt (a processing_error receipt here would double up
                # on the wrapper's receipt accounting). The wrapper-id
                # pre-stamp inside _process_incoming is deliberately
                # untouched: that stays the documented at-least-once
                # tradeoff.
                try:
                    await self._process_incoming(bridge, data, filepath)
                except asyncio.CancelledError:
                    # Loop shutdown is not a transient failure — propagate
                    # so _poll_loop breaks instead of retrying the file.
                    raise
                except Exception as e:
                    self._seen_files.discard(key)
                    logger.error(
                        "Inbox processing failed — entry un-marked seen, "
                        "file stays on disk for retry next poll: %s (%s)",
                        filepath, e,
                    )
                    continue
                else:
                    # N4: a normal return is NOT necessarily a completed
                    # disposition — the funnel keeps the row on disk when a
                    # checked P4/P5 write failed (mark or confirmation) and
                    # returns with the row retained (§9.4 rows 4/6a/6b/6c).
                    # The in-memory seen-marker must not tombstone such a
                    # row: discard it so the next poll cycle retries.
                    if filepath.exists():
                        self._seen_files.discard(key)
                        logger.warning(
                            "Inbox row retained after processing — entry "
                            "un-marked seen, retry next poll: %s", filepath)

    def _apply_inbound_rules(
        self, bridge: str, data: dict, text: str
    ) -> tuple[str | None, str]:
        """Apply the manifest's ``inbound_rules``. Drop-only.

        Returns ``(drop_reason, effective_text)``: a reason string when the
        message must be dropped (caller unlinks the inbox file and writes
        the receipt), or ``None`` when it flows on. ``effective_text`` is
        the possibly marker-stripped text to use downstream.

        Rules (all fail-closed — a wrong rule deletes messages, it never
        grants anything):
        - ``echo_marker``: text starting with the marker is an echo copy of
          a previously piped message. Empty payload → drop
          (``echo_marker_empty``); real payload → marker stripped, flows on.
        - ``drop_empty_from``: a pure-ack turn (empty text, no attachments)
          from the declared service → drop (``echo_ack_dropped``). Media-only
          messages (empty text + attachments) pass untouched.
        - ``drop_own_sender``: a message whose raw sender id is in the
          declared own-identity list → drop (``echo_own_sender``).

        No authorization rule exists here by design (trust boundary:
        a wrapper may only narrow its own stream; the gateway gates decide
        what is authorized).
        """
        manifest = self._manifests.get(bridge)
        rules = getattr(manifest, "inbound_rules", None) if manifest else None
        if not rules:
            return None, text
        marker = rules.get("echo_marker")
        if marker and text.strip().startswith(marker):
            payload = text.strip()[len(marker):].strip()
            if not payload:
                return "echo_marker_empty", text
            # Strip the marker but KEEP evaluating the remaining rules:
            # an own-identity sender must not ride a marker-prefixed
            # payload past ``drop_own_sender`` (no guard bypass).
            text = payload
        empty_from = rules.get("drop_empty_from")
        if (
            empty_from
            and getattr(manifest, "service", None) == empty_from
            and not text.strip()
            and not data.get("attachments")
        ):
            return "echo_ack_dropped", text
        own_senders = rules.get("drop_own_sender")
        if own_senders:
            sender = str(data.get("sender", "")).strip()
            if sender and sender in own_senders:
                return "echo_own_sender", text
        return None, text


def scan_registry(registry_dir: Path) -> dict:
    """Return ``{bridge_name: BridgeManifest}`` from ``*.yaml`` files in ``registry_dir``.

    Missing directory → empty dict. Bad manifests (unreadable, invalid) are
    skipped with a warning rather than aborting the whole scan, so one
    broken manifest cannot take down all bridges.
    """
    result: dict[str, BridgeManifest] = {}
    if not registry_dir.exists():
        return result
    for f in sorted(registry_dir.glob("*.yaml")):
        try:
            m = read_manifest(f)
        except (OSError, ValueError) as e:
            logger.warning("Bad manifest %s: %s", f, e)
            continue
        result[m.name] = m
    return result

