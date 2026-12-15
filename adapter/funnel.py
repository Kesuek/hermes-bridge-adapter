"""The ONE inbox funnel transaction (BUFFER_LIFECYCLE_SPEC §6).

Every inbox row that reaches the pipeline is one transaction. The pipeline
phases only REPORT what the row did — stamp a pending dedupe key, note a
pending dispatched id, stage the rendered flush batch the row consumed —
and this module is the single place that ORDERS the durable writes:

=======  =====================================================
P0       pending ledger records (``pk~`` key, ``pi~`` ids)
P1-P2    the flush batch (journal write → emptied state persist)
P3       the dispatch handoff — the only await / cancellation point
P4-P7    the disposition: mark → confirm → unlink → pop
=======  =====================================================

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

from .journal import DEFAULT_WINDOW, _full_identity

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


class InboxTransaction:
    """One inbox row's ordered ledger and journal disposition."""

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
        """F1/F3: one ordered disposition of a completed call (P4–P7)."""
        if receipt is None:
            # Non-message terminal (reaction, /unified command): its
            # handler owns the row. Only this call's ledger records are
            # the funnel's business.
            self._confirm()
            if self.flush is not None:   # defensive: no bundle without a receipt
                self._mark_delivered()
                self._pop()
            return
        if not _handed_off(receipt):
            self._terminal_drop()
            return
        if self.flush is not None:
            self._mark_delivered()   # P4 — the durable point of no return
        self._confirm()              # P5 — key first, then the ids
        self._unlink()               # P6 — row after the outcome + confirms
        if self.flush is not None:
            self._pop()              # P7 — delivered record is disk hygiene

    def abort(self) -> None:
        """F2: release the call's pendings, re-arm the batch, re-raise."""
        self._release()
        self._rearm()

    # ── P5: ordered confirmations ─────────────────────────────────────

    def _confirm(self) -> None:
        owner = self._owner
        if self.pending_key:
            owner._promote_dedupe_key(self.pending_key)   # L6: key first
            self.pending_key = None
        for key in self.pending_ids:                      # then the ids
            owner._promote_dispatched_id(key)
        self.pending_ids.clear()

    def _release(self) -> None:
        owner = self._owner
        if self.pending_key:
            owner._release_pending_dedupe_key(self.pending_key)
            self.pending_key = None
        for key in self.pending_ids:
            owner._release_dispatched_id(key)
        self.pending_ids.clear()

    # ── P4/P7: the batch ──────────────────────────────────────────────

    def _mark_delivered(self) -> None:
        bid = (self.flush or {}).get("bid")
        if bid and not self._owner._journal_mark_delivered(bid):
            # J4: a failed mark does not undo the handoff — but the batch
            # stays unmarked, so a restart must resolve it by re-merge
            # instead of trusting a mark nobody wrote (W-A window).
            logger.warning(
                "flush batch %s: delivered mark not durable — the handoff "
                "happened, the batch stays unmarked for the resolution "
                "owner (W-A window)", bid)

    def _pop(self) -> None:
        self._owner._journal_pop((self.flush or {}).get("bid"))

    def _unlink(self) -> None:
        self._owner._unlink_inbox_file(self.filepath)

    # ── F3: terminal drop ─────────────────────────────────────────────

    def _terminal_drop(self) -> None:
        """The row is consumed deterministically, the assembled bundle is not."""
        logger.info(
            "terminal drop after the flush consumed the buffer — re-arming "
            "the batch instead of marking it delivered")
        self._confirm()
        self._unlink()
        self._rearm()

    # ── F2/F3: the re-arm ─────────────────────────────────────────────

    def _rearm(self) -> None:
        """Merge the consumed entries back into S, persist, then pop.

        One retirement rule (J4): the batch retires exactly when its
        content is durably represented elsewhere — here by the successfully
        persisted re-arm. A failed persist keeps the batch: it is then the
        sole durable copy (J7 empty-state case) and the next resolution
        owner merges it again.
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
            return
        st = owner._adaptive_state(name)
        existing = {
            _full_identity(e) for e in (st.get("buffer") or [])
            if isinstance(e, dict)
        }
        merged = [
            dict(e) for e in (ctx.get("entries") or [])
            if isinstance(e, dict) and _full_identity(e) not in existing
        ]
        st.setdefault("buffer", [])[:0] = merged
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
