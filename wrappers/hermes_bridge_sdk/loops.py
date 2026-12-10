"""Loop-level helpers: outbox polling, status heartbeat.

Extracted from imsg-wrapper / talk-wrapper (T-090). Both wrappers ran the
same outbox loop (mtime-sorted glob, typing-skip, separator-strip, unlink
after send) and the same heartbeat thread pattern (T-052).
"""

import json
import logging
import time
from pathlib import Path

from .files import bridge_dir, strip_bridge_prefix

logger = logging.getLogger("hermes_bridge_sdk")


def drain_outbox_once(
    bridge: str,
    send,  # callable(target: str, text: str, attachments: list | None) -> None
    poll_interval: float = 1.0,
    once: bool = False,
    outbox_dir: Path | None = None,
) -> None:
    """Poll outbox/<bridge>/ and send pending messages via ``send``.

    Contract preserved from the original wrappers: ``typing`` markers are
    consumed without sending, separator-strip, files are unlinked only
    after a successful send (T-095, at-least-once — a failed send leaves
    the file in place and it is retried on the next sweep; the adapter's
    OUTBOX_CLEANUP_MAX_AGE / 1h cleanup bounds the retry window). Files
    that fail to parse are KEPT (T-095): with atomic writes (T-094) a
    parse failure is almost certainly a torn read of a concurrent write,
    which resolves on the next poll. Deleting it would destroy the
    message. ``once=True`` processes a single sweep and returns (used by
    tests and one-shot commands like test-wrapper drain).
    """
    outbox_dir = outbox_dir or bridge_dir() / "outbox" / bridge
    while True:
        try:
            for f in sorted(outbox_dir.glob("*.json"), key=lambda p: p.stat().st_mtime):
                try:
                    data = json.loads(f.read_text("utf-8"))
                except (json.JSONDecodeError, OSError) as e:
                    # T-095: keep the file — with atomic writes (T-094) a
                    # parse failure is almost certainly a torn read of a
                    # concurrent write; deleting it destroys the message.
                    logger.warning("Invalid outbox JSON %s: %s", f, e)
                    continue

                if data.get("typing"):
                    f.unlink(missing_ok=True)
                    continue

                target = strip_bridge_prefix(data.get("target", ""), bridge)
                text = data.get("text", "")
                try:
                    if target or text:
                        # Send contract: an explicit ``False`` return means
                        # the delivery failed — keep the row for the next
                        # sweep (at-least-once; the max-age cleanup bounds
                        # the retry window). ``None`` is the legacy
                        # fire-and-forget return of older wrappers and is
                        # treated as delivered; raising keeps the row too.
                        sent = send(target, text, data.get("attachments"))
                        if sent is False:
                            logger.error(
                                "Send reported failure for %s (kept for retry)",
                                f.name,
                            )
                            continue
                    else:
                        logger.warning("Outbox %s: empty target+text, skipped", f.name)
                    f.unlink(missing_ok=True)
                except Exception as e:
                    # at-least-once — leave the file for the next
                    # sweep; the 1h cleanup bounds the retry window.
                    logger.error("Send failed for %s (kept for retry): %s", f.name, e)
        except Exception as e:
            logger.error("Outbox poll error: %s", e)
        if once:
            return
        time.sleep(poll_interval)


def outbox_loop(bridge: str, send, poll_interval: float = 1.0,
                outbox_dir: Path | None = None) -> None:
    """Backwards-compatible name for the infinite outbox loop."""
    drain_outbox_once(bridge, send, poll_interval, once=False, outbox_dir=outbox_dir)


def heartbeat_loop(bridge: str, interval: float = 60.0, stop_event=None) -> None:
    """Refresh status.json on a timer so last_seen stays fresh even when
    no messages arrive (T-052: a stream's read loop blocks on stdin, so the
    heartbeat needs its OWN thread)."""
    from .files import write_status

    while not (stop_event and stop_event.is_set()):
        write_status(bridge, connected=True)
        stop_event.wait(interval) if stop_event else time.sleep(interval)