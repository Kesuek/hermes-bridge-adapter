"""Poll module — inbox polling loop, file parsing, parse retry/quarantine, seen set.

Docking point: constructor takes the host collaborator; public methods
are the module API, private names stay for the compatibility facade.
"""

from __future__ import annotations

import asyncio
import errno
import json
import os
from pathlib import Path
from .contracts import Envelope
from .log import get_logger

_log = get_logger("poll")


class Poller:
    """Poller — see module docstring."""

    def __init__(self, host):
        self._host = host
        host._seen_files = set()
        host._parse_failures = {}

    async def _poll_loop(self) -> None:
        """Poll all bridge inbox directories continuously."""
        while self._host._running:
            try:
                await self._host._poll_all()
            except asyncio.CancelledError:
                break
            except Exception as e:
                _log.warning("Poll error: %s", e)
            await asyncio.sleep(self._host._poll_interval)

    async def _poll_all(self) -> None:
        """Check each bridge's inbox for new files."""
        if (getattr(self._host, "_unified_state_unreadable", False)
                or getattr(self._host, "_unified_replay_failed", False)):
            # F03: the unified state file is unreadable (or a failed replay
            # left the journal unconverged) — ingress is halted
            # before any side effect. Processing a row would run the gates
            # on an empty thread map (direct dispatch instead of the
            # message's real mode) and then consume the inbox file. The
            # bytes stay, no seen-marker is written, no receipt is emitted;
            # only a rate-limited warning reports the halt.
            self._host._warn_unreadable_state()
            return
        for bridge in self._host._bridges:
            inbox_dir = self._host._bridge_dir / "inbox" / bridge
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
                    _log.warning(
                        "Rejecting symlink in inbox: %s", filepath
                    )
                    self._host._seen_files.add(str(filepath.absolute()))
                    continue
                key = str(filepath.absolute())
                if key in self._host._seen_files:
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
                            _log.warning(
                                "Rejecting symlink in inbox (race): %s",
                                filepath,
                            )
                            self._host._seen_files.add(key)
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
                    n = self._host._parse_failures.get(key, 0) + 1
                    if n >= self._host.PARSE_FAILURE_LIMIT:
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
                            self._host._parse_failures[key] = n
                            _log.warning(
                                "Quarantine rename failed — retrying next "
                                "poll: %s", filepath)
                            continue
                        self._host._parse_failures.pop(key, None)
                        self._host._seen_files.add(key)
                        _log.error(
                            "Quarantined inbox file after %d failed parses"
                            " (quarantine): %s -> %s (%s)",
                            n, filepath, corrupt, e,
                        )
                    else:
                        self._host._parse_failures[key] = n
                        _log.warning("Invalid JSON in %s (will retry): %s",
                                       filepath, e)
                    continue
                # Parse succeeded: reset the failure counter (a torn read
                # that later succeeds must not accumulate toward quarantine).
                self._host._parse_failures.pop(key, None)
                self._host._seen_files.add(key)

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
                    await self._host._process_incoming(
                        bridge, Envelope.from_wrapper(bridge, data), filepath)
                except asyncio.CancelledError:
                    # Loop shutdown is not a transient failure — propagate
                    # so _poll_loop breaks instead of retrying the file.
                    raise
                except Exception as e:
                    self._host._seen_files.discard(key)
                    _log.error(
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
                        self._host._seen_files.discard(key)
                        _log.warning(
                            "Inbox row retained after processing — entry "
                            "un-marked seen, retry next poll: %s", filepath)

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
        self._host._seen_files.discard(str(filepath.absolute()))

