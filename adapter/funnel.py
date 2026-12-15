"""The ONE inbox funnel transaction (BUFFER_LIFECYCLE_SPEC §6).

Every inbox row that reaches the pipeline is one transaction. The pipeline
phases only REPORT what the row did — stamp a pending dedupe key, note a
pending dispatched id, stage the rendered flush batch the row consumed —
and this module is the single place that ORDERS the durable writes:

-------  -----------------------------------------------------
P0       pending ledger records (``pk~`` key, ``pi~`` ids)
P1-P2    the flush batch (journal write → emptied state persist)
P3       the dispatch handoff — the only await / cancellation point
P4-P7    the disposition: mark → confirm → unlink → pop
-------  -----------------------------------------------------

Three dispositions exist (§6):

* **F1 success** — after a positive handoff (``handle_message`` returned
  without exception, §9.2): durably MARK the batch delivered (J4: the
  point of no return; a failed mark does not undo the delivery) → promote
  the pending dedupe key, then the pending dispatched ids (L6 fixed
  order, key first, each an atomic checked write) → unlink the inbox row
  (F5: never before the outcome and its confirmations) → drop the
  delivered batch record.
* **F2 exception / cancellation before the handoff** — release every
  pending record of the call, re-arm the flush batch (merge back,
  checked persist, pop only after that persist succeeded), then re-raise
  so the row stays for the retry (L3).
* **F3 terminal drop** — a deterministic gate that dropped the assembled
  bundle after the flush consumed the buffer completes the ROW's
  bookkeeping (the drop is an intentional durable outcome, L2) and
  re-arms the batch instead of marking it delivered.

Nothing about the transaction itself is persisted: all durable evidence
lives in the ledger (D), the thread state (S) and the journal batch (J),
so a restart owns whatever it finds (J10). The transaction is one plain
in-process object per call — the adapter keeps no per-call flags.
"""

import asyncio
import logging
import time
from pathlib import Path

from gateway.platforms.base import BasePlatformAdapter
from .journal import DEFAULT_WINDOW
from .state import _merge_by_euid

logger = logging.getLogger("adapter")


def _handed_off(receipt) -> bool:
    """True when the call reached a positive handoff (§9.2).

    A message receipt reports it explicitly (``delivered_to_agent``); a
    ``None`` receipt (reaction, ``/unified`` command) is a non-message
    terminal with its own ack semantics and never carried a bundle.
    """
    if isinstance(receipt, dict):
        return bool(receipt.get("delivered_to_agent", True))
    return True


def gateway_accepted(owner, event) -> bool:
    """Did the REAL gateway accept the handoff of this event (§9.2)?

    ``handle_message`` returning normally is only a positive handoff when
    the gateway actually took the event. The gateway's own
    ``handle_message`` publishes that explicitly: it starts
    ``event._gateway_accepted = False`` and only sets it ``True`` once a
    session processing task owns the turn — the no-installed-handler branch
    (and every other early decline) returns WITHOUT setting it, after
    logging the dropped inbound. Returning normally must therefore never be
    read as a handoff on that path (spec §9.4 row 18: no handler is not a
    positive handoff).

    Any other callable (a test double, a replacement handler) publishes no
    acceptance flag, so the plain §9.2 rule applies: returning without an
    exception is the handoff.
    """
    func = getattr(owner.handle_message, "__func__", None)
    if func is not BasePlatformAdapter.handle_message:
        return True
    return getattr(event, "_gateway_accepted", False) is True


class InboxTransaction:
    """One inbox row's ordered ledger and journal disposition."""

    #: Bounded inline retries of a P4/P5 checked write (§9.1 P4/P5).
    WRITE_RETRIES = 3

    def __init__(self, owner, bridge, filepath):
        self._owner = owner
        self.bridge = bridge
        self.filepath = filepath
        # P0: the pending ledger records of this call. Promoted or released
        # as ONE unit; no pipeline phase touches them afterwards.
        self.pending_key: "str | None" = None
        self.pending_ids: "list[str]" = []
        # P1/P2: the rendered batch this call consumed (flush-on-entry).
        self.flush: "dict | None" = None
        # F02: a /unified command row — its side effects are gated on the
        # durable confirmation and the funnel owns its unlink.
        self.command_row: bool = False
        # F11: (thread, euid) of a frequency ledger copy persisted before
        # the gateway accepted the turn — an abort takes exactly that
        # occurrence back.
        self.dispatch_undo = None

    # ── P0: pending ledger stamps ─────────────────────────────────────

    def stamp_key(self, key) -> None:
        """Record the row's pending mirror dedupe key (already in D)."""
        if key:
            self.pending_key = str(key)

    def stamp_id(self, key) -> None:
        """Record one pending dispatched id (``<bridge>~<local id>``)."""
        if key and key not in self.pending_ids:
            self.pending_ids.append(str(key))

    # ── P1/P2: flush context staging ──────────────────────────────────

    def arm_flush(self, name, bid, pre, window) -> None:
        """Stage the re-arm context of a flush-on-entry (§7 G4).

        The PRE-note buffer only: the current row rides the rendered
        bundle and its own row ledger record, so re-arming it would count
        it twice.
        """
        self.flush = {
            "name": str(name),
            "bid": bid,
            "entries": [dict(e) for e in (pre.get("buffer") or [])],
            "window": float(window),
        }

    # ── dispositions ──────────────────────────────────────────────────

    def settle(self, receipt) -> None:
        """F1/F3: one ordered disposition of a completed call (P4–P7).

        Every checked write failure stops the tail at its own boundary
        (§9.4 rows 4–7): the row is NOT unlinked, the batch is kept, and
        the ownership transfers so the resolution owner (the next flush
        attempt or the periodic sweep) can converge it. Nothing is ever
        reported as confirmed that the ledger/journal does not hold.
        """
        if receipt is None:
            # Non-message terminal (reaction, /unified command).
            if self.command_row:
                # F02: the command row's unlink belongs to the funnel and
                # happens only after the durable confirmation landed
                # (the command gate already promoted or refused earlier).
                if self._confirm():
                    self._unlink()
            else:
                # its handler owns the row; only this call's ledger
                # records are the funnel's business
                self._confirm()
            if self.flush is not None:   # defensive: no bundle without a receipt
                if self._mark_delivered():
                    self._pop()
                else:
                    self._transfer()
            return
        if not _handed_off(receipt):
            self._terminal_drop()
            return
        if self.flush is not None:
            if not self._mark_delivered():
                # P4 failed after the bounded retries (§9.4 rows 4/5): the
                # handoff happened, the batch stays UNMARKED, the row stays
                # put — the pending records suppress nothing (L1), so the
                # row re-polls and the transferred batch is resolved by
                # euid re-merge (never by repeating a mark).
                logger.warning(
                    "delivered mark stayed unwritten for batch %s — row and "
                    "batch kept, ownership transferred to the resolution "
                    "owner", (self.flush or {}).get("bid"))
                self._transfer()
                return
            self._supersede()        # J8 — delivered coverage retires copies
        if not self._confirm():
            # P5 failed (rows 6a/6b/6c): the row is not unlinked and the
            # batch keeps its (now durable) mark; the re-poll completes the
            # bookkeeping or re-dispatches per the confirmed-record rule.
            self._transfer()
            return
        self._unlink()               # P6 — row after the outcome + confirms
        if self.flush is not None:
            self._pop()              # P7 — delivered record is disk hygiene

    def abort(self) -> None:
        """F2: release the call's pendings, re-arm the batch, re-raise."""
        self._release()
        self._undo_dispatch()
        self._rearm()

    def _undo_dispatch(self) -> None:
        """F11: take back the pre-handoff frequency ledger copy of this row.

        Scoped to the exact euid (never a full snapshot over interim
        entries): the failed turn does not count toward the frequency and
        leaves no ``dispatched: true`` record behind. A failed persist
        rolls RAM back — the retry reconciles via the ledger copy then.
        """
        info, self.dispatch_undo = self.dispatch_undo, None
        if not info:
            return
        name, euid = info
        owner = self._owner
        if not euid or name not in owner._unified_threads:
            return
        st = owner._adaptive_state(name)
        buf = st.get("buffer") or []
        remaining = [
            m for m in buf
            if not (isinstance(m, dict) and m.get("euid") == euid
                    and m.get("dispatched") is True)
        ]
        if len(remaining) == len(buf):
            return
        st["buffer"] = remaining
        if not owner._save_unified_threads():
            st["buffer"] = buf
            pending = getattr(owner, "_pending_dispatch_undos", None)
            if pending is None:
                pending = owner._pending_dispatch_undos = []
            if (name, euid) not in pending:
                pending.append((name, euid))
            logger.warning(
                "frequency ledger copy %s could not be taken back — "
                "retried before the next attempt", euid)

    # ── P5: ordered confirmations ─────────────────────────────────────

    def abandon_pending(self) -> None:
        """F02: release this row's pending records WITHOUT confirming them.

        Used when the command is refused (unauthorized): the pending dedupe
        key must not become a durable confirmation — a later allowed
        message carrying the same key would be dropped as "seen".
        """
        self._release()

    def confirm_now(self) -> bool:
        """F02: the command gate's explicit confirmation before any side
        effect (reply, state change). ``True`` = the row's ledger records
        are durable; ``False`` = the caller must not execute the command
        and keep the row for the retry."""
        return self._confirm()

    def _confirm(self) -> bool:
        """L6: key first, then the ids — each its own CHECKED write.

        §9.1: every promotion write is retried inline a bounded number of
        times (``WRITE_RETRIES``, like the P4 mark). Stops at the first
        write whose retries are exhausted: the ordered sequence breaks
        where the durable state broke, the remaining pending records stay
        pending (they suppress nothing, L1) and the caller keeps the row.
        """
        owner = self._owner
        # F04: every confirmation belonging to this transaction is
        # protected across the ordered promotion writes — the cap prune
        # of a later write must not evict the key/id confirmation a
        # previous write of the same transaction just landed.
        protected = set()
        if self.pending_key:
            protected.add(owner.DEDUP_KEY_PREFIX + self.pending_key)
        protected.update(self.pending_ids)
        previous_protected = getattr(owner, "_txn_protected", None)
        owner._txn_protected = protected
        try:
            return self._confirm_steps(owner)
        finally:
            owner._txn_protected = previous_protected

    def _confirm_steps(self, owner) -> bool:
        """The ordered P5 writes behind :meth:`_confirm`."""
        if self.pending_key:
            key = self.pending_key
            if not self._retry_promote(
                    lambda: owner._promote_dedupe_key(key),
                    f"dedupe key {key!r}"):
                logger.warning(
                    "row bookkeeping incomplete: dedupe key %r not confirmed "
                    "— row kept for the retry", self.pending_key)
                return False
            self.pending_key = None
        while self.pending_ids:
            key = self.pending_ids[0]
            if not self._retry_promote(
                    lambda k=key: owner._promote_dispatched_id(k),
                    f"dispatched id {key!r}"):
                logger.warning(
                    "row bookkeeping incomplete: dispatched id %r not "
                    "confirmed — row kept for the retry", key)
                return False
            self.pending_ids.pop(0)
        return True

    def _retry_promote(self, promote, label: str) -> bool:
        """Bounded inline retries of one P5 confirmation write (§9.1)."""
        for attempt in range(1, self.WRITE_RETRIES + 1):
            if promote():
                return True
            logger.warning(
                "row bookkeeping: %s not durable (attempt %d/%d)",
                label, attempt, self.WRITE_RETRIES)
        return False

    def _release(self) -> None:
        owner = self._owner
        if self.pending_key:
            owner._release_pending_dedupe_key(self.pending_key)
            self.pending_key = None
        for key in self.pending_ids:
            owner._release_dispatched_id(key)
        self.pending_ids.clear()

    # ── P4/P7: the batch ──────────────────────────────────────────────

    def _mark_delivered(self) -> bool:
        """P4: the durable point of no return, with bounded inline retries.

        §9.1 P4/§9.4 rows 4–5: the mark is retried inline a bounded number
        of times; when every attempt fails the batch stays UNMARKED and no
        caller may pretend it is delivered (the mark is never repeated by a
        foreign owner either — an orphan carries no handoff proof).
        """
        bid = (self.flush or {}).get("bid")
        if not bid:
            return True
        for attempt in range(1, self.WRITE_RETRIES + 1):
            if self._owner._journal_mark_delivered(bid):
                return True
            logger.warning(
                "flush batch %s: delivered mark not durable (attempt %d/%d)",
                bid, attempt, self.WRITE_RETRIES)
        return False

    def _supersede(self) -> None:
        """J8: the confirmed delivery retires the batches it fully covers."""
        bid = (self.flush or {}).get("bid")
        if bid:
            self._owner._journal_supersede(bid)

    def _pop(self) -> None:
        self._owner._journal_pop((self.flush or {}).get("bid"))

    def _transfer(self) -> None:
        """Hand the retained batch to the resolution owner (§9.1)."""
        self._owner._journal_transfer((self.flush or {}).get("bid"))

    def _unlink(self) -> None:
        self._owner._unlink_inbox_file(self.filepath)

    # ── F3: terminal drop ─────────────────────────────────────────────

    def _terminal_drop(self) -> None:
        """The row is consumed deterministically, the assembled bundle is not.

        L6's bookkeeping owner: the row's ledger records are promoted in
        front of the unlink. A failed promotion keeps the row (the drop is
        deterministic, so the next re-poll retries it) and the batch.
        """
        logger.info(
            "terminal drop after the flush consumed the buffer — re-arming "
            "the batch instead of marking it delivered")
        if not self._confirm():
            logger.warning(
                "terminal drop: row bookkeeping not durable — row and batch "
                "kept for the retry")
            self._transfer()
            return
        self._unlink()
        self._rearm()

    # ── F2/F3: the re-arm ─────────────────────────────────────────────

    def _rearm(self) -> None:
        """Merge the consumed entries back into S, persist, then pop.

        One retirement rule (J4): the batch retires exactly when its
        content is durably represented elsewhere — here by the successfully
        persisted re-arm. A failed persist keeps the batch: it is then the
        sole durable copy (J7 empty-state case) and the next resolution
        owner merges it again. The merge is by ``euid`` only (I2/J11): a
        same-content entry is a distinct occurrence, never a copy.
        """
        ctx, self.flush = self.flush, None
        if not ctx:
            return
        name = ctx.get("name") or ""
        owner = self._owner
        if name not in owner._unified_threads:
            logger.warning(
                "entry-flush re-arm: thread %r gone — entries stay in the "
                "flush journal for the restart replay", name)
            owner._journal_transfer(ctx.get("bid"))
            return
        st = owner._adaptive_state(name)
        merged = _merge_by_euid(
            st.get("buffer") or [], ctx.get("entries") or [])
        st["buffer"] = merged
        st["state"] = "digesting"
        st["digest_until"] = time.time() + float(
            ctx.get("window") or DEFAULT_WINDOW)
        if owner._save_unified_threads():
            owner._journal_pop(ctx.get("bid"))
            logger.warning(
                "entry-flush re-armed %d entries for %r (durable)",
                len(merged), name)
        else:
            logger.warning(
                "entry-flush re-arm persist failed for %r — the batch stays "
                "in the flush journal (sole durable copy)", name)
            # Ownership transfer (§9.1): the retained batch is resolved by
            # the thread's next flush attempt or the periodic sweep.
            owner._journal_transfer(ctx.get("bid"))


class FunnelMixin:
    """THE inbox funnel (F4: exactly one place orders these writes)."""

    def _txn(self) -> InboxTransaction:
        """The active transaction of the row currently in the pipeline."""
        txn = getattr(self, "_active_txn", None)
        if txn is None:
            raise RuntimeError(
                "pipeline phase ran outside the funnel transaction")
        return txn

    async def _process_incoming(
        self, bridge: str, data: dict, filepath: Path
    ) -> dict | None:
        """One ordered transaction per inbox row (F1/F2/F3).

        The phases report into the transaction; this wrapper decides the
        disposition. An exception or cancellation BEFORE the handoff takes
        F2 (release + re-arm) and propagates — the row stays for the retry.
        A hard interpreter stop (KeyboardInterrupt/SystemExit) deliberately
        takes no disposition: the journal batch plus the restart replay own
        the content then, exactly like a process crash.
        """
        txn = InboxTransaction(self, bridge, filepath)
        previous = getattr(self, "_active_txn", None)
        self._active_txn = txn
        if (getattr(self, "_unified_state_unreadable", False)
                or getattr(self, "_unified_replay_failed", False)):
            # F03: fail before the first side effect — no ledger stamp, no
            # dispatch, no seen-marker, no row consumption while the state
            # file is unreadable or the journal has not converged (the
            # gates would run on an empty thread map and free the row)
            self._active_txn = previous
            raise RuntimeError(
                "unified state unreadable — ingress halted, row stays")
        if getattr(self, "_dedup_corrupt", False):
            # F05: a corrupt dedupe ledger blocks ALL dependent deliveries
            # before the first effect — nothing dispatches or gets acked
            # while the ledger cannot record what happened
            self._active_txn = previous
            raise RuntimeError(
                "dedup ledger corrupt — ingress halted, row stays")
        try:
            try:
                receipt = await self._process_incoming_impl(
                    bridge, data, filepath)
            except asyncio.CancelledError:
                txn.abort()          # F2 — release, then re-arm, then stop
                raise
            except Exception:
                txn.abort()          # F2 — row stays on disk for the retry
                raise
            txn.settle(receipt)      # F1 / F3
            return receipt
        finally:
            self._active_txn = previous
