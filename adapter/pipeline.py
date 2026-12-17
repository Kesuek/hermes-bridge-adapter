"""Pipeline module — inbound workflow gates over RowContext plus funnel wrapper.

Docking point: constructor takes the host collaborator; public methods
are the module API, private names stay for the compatibility facade.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
import uuid
from pathlib import Path
try:
    from gateway.platforms.event import MessageEvent, MessageType
except ImportError:  # older Hermes cores without the leaf event module
    from gateway.platforms.base import MessageEvent, MessageType
from .config import A2A_AGENT_SERVICE, _now_iso, _qualified_user_id, _raw_mid
from .contracts import Envelope
from .state import _adaptive_restore, _adaptive_snapshot, _messages_restore, _messages_snapshot
from .funnel import InboxTransaction
from .log import bind_trace, clear_trace, current_trace, get_logger

_log = get_logger("pipeline")

# Pipeline sentinel: /unified commands are handled inside the gate phase;
# the caller returns None without a receipt for them.
_UNIFIED_CMD_HANDLED = object()


class Pipeline:
    """Pipeline — see module docstring."""

    def __init__(self, host):
        self._host = host
        host._active_txn = None

    def _txn(self) -> InboxTransaction:
        """The active transaction of the row currently in the pipeline."""
        txn = getattr(self._host, "_active_txn", None)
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
        txn = InboxTransaction(self._host, bridge, filepath)
        previous = getattr(self._host, "_active_txn", None)
        self._host._active_txn = txn
        row_data = data.raw if isinstance(data, Envelope) else data
        bind_trace(
            f"{self._host.quarantine.qid_for(bridge, row_data)}"
            f":{uuid.uuid4().hex[:12]}")
        try:
            if (getattr(self._host, "_unified_state_unreadable", False)
                    or getattr(self._host, "_unified_replay_failed", False)):
                # F03: fail before the first side effect — no ledger stamp, no
                # dispatch, no seen-marker, no row consumption while the state
                # file is unreadable or the journal has not converged (the
                # gates would run on an empty thread map and free the row)
                raise RuntimeError(
                    "unified state unreadable — ingress halted, row stays")
            if getattr(self._host, "_dedup_corrupt", False):
                # F05: a corrupt dedupe ledger blocks ALL dependent deliveries
                # before the first effect — nothing dispatches or gets acked
                # while the ledger cannot record what happened
                raise RuntimeError(
                    "dedup ledger corrupt — ingress halted, row stays")
            try:
                receipt = await self._host._process_incoming_impl(
                    bridge, data, filepath)
            except asyncio.CancelledError:
                txn.abort()      # F2 — release, then re-arm, then stop
                raise
            except Exception:
                txn.abort()      # F2 — row stays on disk for the retry
                raise
            txn.settle(receipt)  # F1 / F3
            return receipt
        finally:
            self._host._active_txn = previous
            clear_trace()

    async def _process_incoming_impl(
        self, bridge: str, data: dict, filepath: Path
    ) -> dict | None:
        """Parse an inbox JSON file and dispatch as MessageEvent or reaction.

        This is the row pipeline INSIDE the funnel transaction: every phase
        reports what the row did (pending ledger stamps, the flush batch it
        consumed) into ``self._host._txn()`` and returns a terminal receipt or
        threads its outputs forward. No phase promotes, releases, unlinks or
        pops on its own — the funnel orders those writes (spec §6 F4).

        Returns the deliver receipt for message paths —
        ``{"delivered_to_agent": bool, "drop_reason": str | None}`` — or
        ``None`` for reactions and ``/unified`` commands (their own ack
        semantics, no receipt).

        Inbound pipeline (module split, phase A): the former monolithic
        body lives on byte-identical in the named ``_pi_*`` phase methods
        right below. Each phase returns either a terminal receipt (the
        caller returns it unchanged), the ``_UNIFIED_CMD_HANDLED``
        sentinel, or its outputs threaded forward — dispatch contract
        (unlinks, receipts, ledger stamps, relay order) is unchanged.
        """
        if isinstance(data, Envelope):
            envelope = data
            data = envelope.raw
        else:
            envelope = Envelope.from_wrapper(bridge, data)
        # Check for reaction events
        if data.get("type") == "reaction":
            await self._host._process_reaction(bridge, data, filepath)
            return None

        # Validate required fields
        sender = data.get("sender", "")
        text = data.get("text", "")
        chat = data.get("chat", {})
        chat_id = chat.get("id", "") or sender
        chat_type = chat.get("type", "direct")
        chat_name = chat.get("name")

        # Phase: missing-sender gate (receipt + unlink — the row cannot
        # be acted on, so leaving it would re-poll forever).
        receipt = self._host._pi_missing_sender(bridge, data, filepath)
        if receipt:
            return receipt

        # Authorization signal — bridge-origin messages only. Unauthorized
        # senders are NOT dropped here: they fall through to the core
        # gateway, whose gate decides (pairing / decline). The signal gates
        # every side-effect path below (commands, unified relay, protocol
        # collection, buffering), never the normal message path.
        auth_gate = self._host.auth.check(envelope)
        if not auth_gate.passed:
            _log.warn(
                "unauthorized bridge sender on %s — side effects gated, "
                "message falls through to the gateway", bridge)
            _log.debug(
                "unauthorized bridge sender %s on %s — side effects gated, "
                "message falls through to the gateway", sender, bridge)

        # Phase: dedupe gates — keyed mirror copies first (the loop
        # breaker), then wrapper-id duplicates; first-sighting keys are
        # recorded here (crash-safe once-only for mirrored traffic).
        receipt, inbound_dedupe_key = self._host._pi_dedupe_gates(bridge, data, filepath)
        if receipt:
            return receipt

        # Phase: manifest-declared echo rules (drop-only narrowing).
        receipt, text = self._host._pi_apply_inbound_rules_gate(
            bridge, data, filepath, text,
        )
        if receipt:
            return receipt

        # Phase: /unified commands are adapter commands with outbound
        # side effects — gated on the qualified sender id, never seen by
        # the agent. Truthy sentinel = handled, return without receipt.
        if await self._host._pi_unified_command_gate(bridge, data, filepath, text):
            return None

        # Phase: system-module target (bridge-origin). A leading
        # ``system~<module>`` address resolves through the router to the
        # system scope; unauthorized senders fall through untouched.
        system_receipt = await self._host._pi_system_target_gate(
            bridge, data, envelope, filepath, text)
        if system_receipt is not None:
            return system_receipt

        # ── Stable gateway message_id ───────────────────────────
        # The framework does not auto-assign a message_id for plugin-emitted
        # events (only in the text-debounce path), so ``event.message_id``
        # would stay ``None`` and the reply map would be keyed by a throwaway
        # uuid4 that no later ``reply_to`` can ever match. We mint a stable,
        # per-inbound-message id and set it on the event below (so
        # ``_reply_anchor_for_event(event)`` returns it) and register the
        # reply map under that same value.
        # Minted BEFORE the unified mapping so the relay can stamp a
        # dedupe_key derived from it into every mirror copy .
        gateway_msg_id = str(uuid.uuid4())
        # Receipt identity: set by the unified branch when a mirror key is
        # minted/propagated; plain non-thread messages carry no key.
        receipt_key = ""

        # Build session source. The session chat_id MUST be the routable
        # address (<bridge>~<target>,) so the gateway can route a
        # session reply back to the bridge. The raw identity stays as the
        # chat_name for display.
        thread_id = data.get("thread_id") or data.get("thread_root")

        # Unified thread mapping : if {bridge}:{chat_id} is a member of
        # a unified thread, map the session onto the shared virtual thread so
        # all members share one agent session (chat_type="thread",
        # chat_id="unified~<name>", thread_id=<name>). Replies go to
        # unified~<name>.
        #
        # CRITICAL: the session chat_id MUST be the routable address
        # "unified~<name>", NOT the bare "unified" slot. When the agent
        # replies *through the session* (not by explicitly addressing
        # unified~<name>), the gateway sends to the session chat_id. If that
        # is "unified", _resolve_bridge_or_none finds no "~" prefix and the
        # reply fails with "bridge prefix unknown". Using "unified~<name>"
        # triggers the multicast branch in send(). All members map to the
        # same "unified~<name>", so the shared session is preserved.
        unified_name = self._host._pi_resolve_unified_target(bridge, sender, chat_id)

        # Universal target check: every message resolves one target and one
        # destination class before any delivery branch runs.
        target_raw = f"unified~{unified_name}" if unified_name else ""
        target = self._host.router.resolve(target_raw)
        decision = self._host.router.decide(target)
        if decision.kind == "drop":
            return self._host._pi_drop_receipt(
                bridge, data, envelope, filepath,
                decision.drop_reason or "invalid_target",
                decision.detail or "",
            )

        if unified_name:
            source, routing_ctx, receipt_key, text, terminal = \
                await self._host._pi_unified_phase(
                    bridge, data, sender, text, unified_name,
                    gateway_msg_id, inbound_dedupe_key, filepath,
                )
            if terminal:
                return terminal
        else:
            source, routing_ctx = self._host._pi_direct_phase(
                bridge, data, sender, chat_id, chat_type, chat_name, thread_id,
            )
            # Direct LLM path runs through the adaptive buffer as well;
            # user-addressed copies never enter this path.
            dm_name = f"llm~{bridge}~{chat_id}"
            if dm_name not in self._host._unified_threads:
                self._host._unified_threads[dm_name] = {"_llm_direct": True}
            text, terminal = self._host._pi_buffer_gate(
                bridge, data, sender, text, dm_name, filepath,
                self._host._buffer_profile_frequency(bridge),
                label="llm direct",
                buffered_reason=lambda detail: (
                    "adaptive_frequency_buffered"
                    if detail == "flip"
                    else "adaptive_digest_buffered"
                ),
            )
            if terminal:
                return terminal

        effective_text = f"{text}\n\n[{routing_ctx}]" if text else f"[{routing_ctx}]"

        # manifest agent_instructions ride ONLY on the normal
        # per-bridge path — unified threads are exempt (operator decision 2026-12-08):
        # in a unified thread the agent speaks as one member, and a
        # per-message operation-mode banner would skew member behavior.
        # unified_name was fully resolved (incl. pause/active-switch) well
        # above the routing_ctx branches, so checking it here covers both
        # footer variants.
        if not unified_name:
            instr_line = self._host._agent_instructions_footer(bridge)
            if instr_line:
                effective_text = f"{effective_text}\n{instr_line}"

        event = self._host._pi_build_event(
            bridge, data, effective_text, source, gateway_msg_id,
        )

        # Phase: group mention gate (drops silent group traffic AFTER the
        # event exists but BEFORE any turn — mirrors the is_user_allowed
        # path which also unlinks).
        receipt = self._host._pi_group_mention_gate(
            bridge, data, filepath, text, chat_type,
        )
        if receipt:
            return receipt

        # Phase: pre-stamp the wrapper-local id BEFORE dispatch (a crash
        # between here and the unlink must read as duplicate, not replay).
        local_mid = data.get("id") or data.get("message_id") or ""
        self._host._record_dispatched_id(bridge, local_mid)
        if local_mid:
            self._host._txn().stamp_id(f"{bridge}~{local_mid}")

        self._host._begin_gateway_handoff()
        try:
            await self._host.handle_message(event)
        finally:
            self._host._end_gateway_handoff()

        if getattr(event, "gateway_status", None) == "DROP":
            self._host._txn().gateway_dropped = True
            return self._host._write_delivery_receipt(
                bridge, data, filepath, delivered=False,
                reason=event.gateway_drop_reason or "gateway_refused",
                dedupe_key=receipt_key,
            )
        if not self._host._gateway_accepted(event):
            # §9.2/§9.4 row 18: a gateway that returns WITHOUT accepting the
            # event (no installed message handler, early decline) is not a
            # positive handoff. Re-arm the consumed flush batch and keep the
            # row: the retry is the row's next poll cycle (F2).
            raise RuntimeError(
                "gateway did not accept the event — no positive handoff, "
                "row kept and flush batch re-armed")

        # The event passed every adapter-level gate and was accepted by the
        # gateway for an agent turn. The row is unlinked by the funnel AFTER
        # the handoff's ordered writes (F1/F5: mark → confirms → unlink →
        # pop) — never here.
        return self._host._write_delivery_receipt(
            bridge, data, filepath, delivered=True, reason=None,
            dedupe_key=receipt_key,
        )

    def _pi_drop_receipt(
        self, bridge: str, data: dict, envelope, filepath: Path,
        reason: str, detail: str = "",
    ) -> dict:
        """Deterministic drop disposition: quarantine first, then receipt.

        The dropped row is archived as one complete quarantine entry (its
        bound trace excerpt included) before the receipt is written; the
        receipt carries the ``quarantine_id``. The row still settles F1
        (unlink, no retry).
        """
        qid = self._host.quarantine.store(
            bridge, data, envelope, reason, detail, current_trace())
        return self._host._write_delivery_receipt(
            bridge, data, filepath, delivered=False, reason=reason,
            quarantine_id=qid,
        )

    async def _pi_system_target_gate(
        self, bridge: str, data: dict, envelope, filepath: Path, text: str,
    ) -> dict | None:
        """Bridge-origin ``system~<module>`` query gate.

        Returns the terminal receipt when the row was answered (or dropped
        as an invalid system target), ``None`` when the row continues on
        the normal path. An unauthorized sender is never answered here:
        it falls through to the gateway like any unauthorized message.
        """
        stripped = (text or "").strip()
        if not stripped.startswith("system~"):
            return None
        target_raw, _, query = stripped.partition(" ")
        target = self._host.router.resolve(target_raw)
        decision = self._host.router.decide(target)
        if decision.kind == "drop":
            return self._host._pi_drop_receipt(
                bridge, data, envelope, filepath,
                decision.drop_reason or "invalid_target",
                decision.detail or "",
            )
        if decision.kind != "system":
            return None
        sender = data.get("sender", "") or ""
        if not self._host.auth.is_allowed(bridge, sender):
            _log.warn(
                "system target refused: sender not allowed on %s — "
                "message falls through to the gateway", bridge)
            _log.debug(
                "system target %r refused: sender %s not allowed on %s — "
                "message falls through to the gateway",
                target_raw, sender, bridge)
            return None
        requester = _qualified_user_id(bridge, sender)
        module = decision.target or ""
        services = {
            "quarantine": getattr(self._host, "quarantine", None),
            "infobox": getattr(self._host, "infobox", None),
        }
        service = services.get(module)
        if service is None:
            return self._host._pi_drop_receipt(
                bridge, data, envelope, filepath, "invalid_target",
                f"Target '{target_raw}' has no system handler.",
            )
        answer = service.query(
            query.strip(), requester=requester, on_behalf_of=sender)
        reply_target = self._host.router.resolve(requester)
        reply_decision = self._host.router.decide(reply_target)
        if reply_decision.kind != "user":
            raise RuntimeError(
                f"system reply target {requester!r} not routable: "
                f"{reply_decision.drop_reason}")
        local_mid = data.get("id") or data.get("message_id") or ""
        if local_mid:
            self._host._record_dispatched_id(bridge, local_mid)
            txn = getattr(self._host, "_active_txn", None)
            if txn is not None:
                txn.stamp_id(f"{bridge}~{local_mid}")
        result = await self._host.send_api.send(reply_target, answer)
        if getattr(result, "success", False) is not True:
            raise RuntimeError(
                f"system reply to {requester!r} not written: "
                f"{getattr(result, 'error', '')}")
        return self._host._write_delivery_receipt(
            bridge, data, filepath, delivered=False, reason=None)

    def _pi_missing_sender(
        self, bridge: str, data: dict, filepath: Path
    ) -> dict | None:
        """Terminal when the row carries no ``sender`` (unlink + receipt)."""
        sender = data.get("sender", "")
        if not sender:
            _log.warning("Inbox message missing 'sender', skipping %s", filepath)
            # Terminal AND reported: leaving the file in place would re-poll
            # it forever (the row has no sender identity to act on) and
            # re-emit a receipt on every restart sweep. The funnel unlinks
            # the row after the ledger confirmations (F5).
            return self._host._write_delivery_receipt(
                bridge, data, filepath, delivered=False,
                reason="missing_sender",
            )
        return None

    def _pi_dedupe_gates(
        self, bridge: str, data: dict, filepath: Path
    ) -> tuple:
        """Keyed mirror-copy gate, then wrapper-id duplicate gate.

        Returns ``(terminal_receipt_or_None, inbound_dedupe_key)``; the
        first-sighting key is recorded as PENDING here — the funnel
        promotes it once the pipeline completed, so a crash between
        pre-stamp and turn retries the file (two-phase ledger).

        Both drop paths are DETERMINISTIC drops (L2) and therefore the named
        owner of the row's identity bookkeeping (L6): the row's dispatched
        id is stamped into the transaction so the funnel promotes it in
        front of the unlink — a pending id never outlives its dropped row.
        """
        # drop a mirrored copy whose dedupe_key is already in the
        # persisted ledger BEFORE any turn, relay or command parsing (the
        # loop-breaking gate; transport ids are fresh per hop and cannot
        # catch re-id-ing wrapper chains). A first-sighting key is recorded
        # as pending immediately; the funnel promotes it once the file
        # finished without an exception — crash-safety now falls on the
        # two-phase ledger instead of silently consuming the message.
        inbound_dedupe_key = self._host._inbound_dedupe_key(data)
        if self._host._is_seen_dedupe_key(inbound_dedupe_key):
            _log.info(
                "Mirror copy suppressed: dedupe_key=%s bridge=%s",
                inbound_dedupe_key, bridge,
            )
            self._host._stamp_row_id_for_drop(bridge, data)
            receipt = self._host._write_delivery_receipt(
                bridge, data, filepath, delivered=False,
                reason="dedupe_key_seen", dedupe_key=inbound_dedupe_key,
            )
            return receipt, inbound_dedupe_key
        if inbound_dedupe_key:
            self._host._txn().stamp_key(inbound_dedupe_key)
            self._host._record_dedupe_key(inbound_dedupe_key)

        # drop wrapper-id duplicates before any dispatch (a crash
        # between dispatch and unlink, or a wrapper retry, must not send
        # the same message to the agent twice). Id-less messages stay
        # at-least-once as documented.
        if self._host._is_duplicate(bridge, data):
            _log.info(
                "Duplicate inbound message suppressed: %s %s",
                bridge, data.get("id") or data.get("message_id"),
            )
            self._host._stamp_row_id_for_drop(bridge, data)
            receipt = self._host._write_delivery_receipt(
                bridge, data, filepath, delivered=False,
                reason="duplicate_id",
            )
            return receipt, inbound_dedupe_key
        return None, inbound_dedupe_key

    def _stamp_row_id_for_drop(self, bridge: str, data: dict) -> None:
        """Stage the dropped row's dispatched id for its pre-unlink confirm.

        L6's bookkeeping rule for the deterministic gate drop: the pending
        ``pi~`` record of this row (left behind by an interrupted earlier
        attempt) is promoted by the funnel's ordered tail before the unlink.
        The staging itself writes nothing — the funnel owns the write.
        """
        local_id = data.get("id") or data.get("message_id") or ""
        if local_id:
            self._host._txn().stamp_id(f"{bridge}~{local_id}")

    def _pi_apply_inbound_rules_gate(
        self, bridge: str, data: dict, filepath: Path, text: str
    ) -> tuple:
        """Manifest echo rules (drop-only). Returns ``(terminal, text)``."""
        # ── inbound_rules echo hook : manifest-declared, drop-only ──
        # The echo copy mechanism (, observed on live relay traffic 2026-11-01)
        # is generic now: the wrapper declares its own echo policy in the
        # manifest. The rules can only NARROW what reaches the core (drop
        # echo copies / ack turns / the wrapper's own echoes). There is no
        # authorization rule and there never will be one here: grant rights
        # stay operator-owned at the core gates. A manifest without rules
        # behaves exactly like before. Sits BEFORE the /unified handling so
        # dropped echoes never enter thread bookkeeping.
        rule_env = Envelope.from_wrapper(bridge, {**data, "text": text})
        gate = self._host.rules.apply(rule_env)
        if not gate.passed:
            drop_reason = gate.drop_reason
            _log.info(
                "Dropped by inbound_rules (reason=%s, bridge '%s'): %s",
                drop_reason, bridge, filepath,
            )
            receipt = self._host._pi_drop_receipt(
                bridge, data, rule_env, filepath, drop_reason, "",
            )
            return receipt, text
        if gate.text is not None:
            text = gate.text
        return None, text

    async def _pi_unified_command_gate(
        self, bridge: str, data: dict, filepath: Path, text: str
    ):
        """Intercept ``/unified`` (and ``/u``) commands.

        Returns the ``_UNIFIED_CMD_HANDLED`` sentinel when the message
        was an authorized command (handled here — the caller returns
        ``None`` with no receipt), ``None`` to continue the normal
        pipeline (non-commands, and commands refused for an unauthorized
        sender: refused commands are never executed or answered, but the
        text falls through to the gateway like any unauthorized message).
        """
        # /unified commands : treat as adapter command, not a normal
        # message. Parsed and dispatched here so they never reach the agent.
        # Alias: /u <sub> is shorthand for /unified <sub> .
        from .commands import parse
        stripped = text.strip()
        command = parse(stripped)
        if command is not None:
            # the handler parses from ``data["text"]`` — feed it the
            # marker-stripped effective text, not the raw row copy
            data = dict(data)
            data["text"] = stripped
            # /unified commands have OUTBOUND side effects
            # (identity claim sends a code to an arbitrary target; protokoll
            # writes artifacts). Unlike plain messages (the DM pairing flow
            # must reach the gateway before any authz decision — see the
            # comment below), these commands must NEVER run for an
            # unauthorized sender: they would let an unapproved user push
            # outbound traffic to any target. Gate here, before dispatch.
            # the gate compares the QUALIFIED sender id (same-exact
            # semantics as the core gateway gate) so ``<bridge>~<sender>``
            # entries only authorize their own bridge.
            sender_id = data.get("sender", "")
            txn = getattr(self._host, "_active_txn", None)
            allowed = self._host.auth.is_allowed(bridge, sender_id)
            if not allowed:
                # A refused command "lights up red" at the gate (nothing is
                # executed, no reply, no side effects) — but the adapter
                # does not swallow the row: the text continues as a normal
                # message through router → buffer (which declines for
                # unauthorized senders) → gateway, whose core gate decides
                # pairing/decline. The row keeps its usual message
                # settlement, never the command-row shortcut.
                _log.warn(
                    "Rejecting /unified command from unauthorized sender "
                    "(bridge=%s)", bridge,
                )
                _log.debug(
                    "Rejecting /unified command from unauthorized sender %s "
                    "(bridge=%s)", sender_id, bridge,
                )
                # F02 key poisoning: a refused command must NOT confirm its
                # dedupe key durably (a later allowed message with the same
                # key would be dropped as seen) — drop the pending record;
                # the row then falls through as a normal message.
                if txn is not None:
                    txn.abandon_pending()
                return None
            if txn is not None:
                txn.command_row = True
            # F02: durable execution status. The command's occurrence
            # identity (dedupe_key or row hash) is marked EXECUTED right
            # after the handler ran and BEFORE the durable confirmation:
            #  * failure before the effect -> no marker, retry re-executes
            #    (no lost command — the key is never confirmed upfront)
            #  * failure after the effect -> retry sees the marker and only
            #    confirms, no duplicate effect
            marker = self._host._command_exec_marker(bridge, filepath, data)
            if self._host._command_executed(marker):
                _log.info(
                    "command %r already executed durably — confirming only",
                    marker)
            else:
                await self._host._handle_unified_command(bridge, data, filepath)
                if marker and not self._host._mark_command_executed(marker):
                    _log.warning(
                        "command execution marker %r not durable — a retry "
                        "after a confirmation failure could repeat the effect",
                        marker)
            if txn is not None and not txn.confirm_now():
                raise RuntimeError(
                    "command confirmation not durable — row stays for the "
                    "retry (effect marker recorded)")
            return _UNIFIED_CMD_HANDLED
        return None

    def _pi_resolve_unified_target(
        self, bridge: str, sender: str, chat_id: str
    ) -> str | None:
        """Unified-thread name for ``{bridge}:{chat_id}`` (pause/switch-aware)."""
        unified_name = self._host._find_unified_for_member(bridge, chat_id)
        # if the user exited (paused) this thread, do NOT route the
        # message into the unified thread — they stay a member but write a
        # normal DM with the agent (own session, not the shared one). The
        # membership lookup above would still match, so we skip it here.
        if unified_name:
            person_for_pause = self._host._resolve_identity(bridge, sender)
            if person_for_pause in self._host._paused_threads and \
               unified_name in self._host._paused_threads[person_for_pause]:
                unified_name = None
        if not unified_name:
            # if the user has an active thread, map onto it. This
            # covers the case where the user is a member via a different
            # bridge/address (or joined then switched) — the membership
            # lookup above misses, but the user's explicit "switch" tells
            # us where they want their messages to go.
            person = self._host._resolve_identity(bridge, sender)
            active = self._host._active_threads.get(person)
            if active and active in self._host._unified_threads:
                unified_name = active
        return unified_name

    async def _pi_unified_phase(
        self, bridge: str, data: dict, sender: str, text: str,
        unified_name: str, gateway_msg_id: str, inbound_dedupe_key: str,
        filepath: Path,
    ) -> tuple:
        """Unified-thread dispatch (source build, relay, mode gates).

        Returns ``(source, routing_ctx, receipt_key, text, terminal)``
        where ``terminal`` is a receipt when a deterministic mode
        (reactive/off/silent-buffered/protokoll/adaptive-buffered)
        consumed the message, else ``None``; ``text`` may carry the
        silent-flush bundle override.
        """
        thread = self._host._unified_threads[unified_name]
        # The thread's mode dispatches every member message  — read
        # it once here; the deterministic branches below AND the
        # adaptive-digest participant branch depend on it.
        mode = thread.get("mode", "participant")
        unified_chat_id = f"unified~{unified_name}"
        # The user's unified handle  is used for BOTH the session
        # user_name (the [display-name] prefix the gateway shows) AND the
        # routing context. The thread is decoupled from raw bridge
        # identities — the sender's display name is the unified handle,
        # not the talk/imsg sender_name.
        from_handle = self._host._resolve_unified_handle(bridge, sender)
        display_handle = from_handle[len("unified~"):] if from_handle.startswith("unified~") else from_handle
        source = self._host.build_source(
            chat_id=unified_chat_id,
            chat_name=unified_name,
            chat_type="thread",
            user_id=_qualified_user_id(bridge, sender),
            user_name=display_handle,
            thread_id=unified_name,
        )
        # Routing context for the AGENT (what it sees on an inbound
        # message). Names the unified handle AND the source bridge so the
        # agent knows where the message came from: "Message from <display name>
        # over talk~, unified thread 'Team1', reply to unified~Team1".
        routing_ctx = (
            f"Message from {display_handle} over {bridge}~, "
            f"unified thread '{unified_name}', "
            f"reply to unified~{unified_name}"
        )
        # Message relay : mirror the message to the other member
        # bridges so all participants see the full conversation. Runs in
        # ALL modes — the mode controls how the AGENT reacts, not whether
        # the humans see the message. Placed BEFORE the adaptive buffer
        # check so the humans see the message immediately even while the
        # agent is digesting. The agent still gets the original below.
        # Use the user's unified handle  so the relay shows the display name
        # not the raw bridge identity. Strip the "unified~" prefix for
        # display — in a unified thread everything is unified, so
        # "[display name]" reads cleaner than "[unified~<display name>]".
        relay_name = self._host._resolve_unified_handle(bridge, sender)
        if relay_name.startswith("unified~"):
            relay_name = relay_name[len("unified~"):]
        # Author label for the forwarded copy: the display name when a
        # username is set, else the qualified origin address (resolved in
        # the unified store from the origin chat/sender).
        origin_chat_id = str((data.get("chat") or {}).get("id") or sender or "")
        origin_person = self._host._resolve_identity(bridge, sender)
        display_name = (getattr(self._host, "_usernames", None) or {}).get(
            origin_person)
        origin_label = str(display_name) if display_name else None
        # F10 fix 3: the relay occurrence identity is stable per inbox row
        # (the inbound dedupe_key when the row carries one, else a canonical
        # JSON-tuple hash of bridge + inbox filename). No mtime/content/sender
        # in the key: rewriting the same row keeps the identity, and the
        # JSON tuple is unambiguous for arbitrary names (no `|` join). The
        # gateway id is a fresh uuid per attempt and must never leak in.
        relay_progress_key = inbound_dedupe_key or (
            "row-" + hashlib.sha256(json.dumps(
                ["row", bridge, filepath.name],
                ensure_ascii=False, separators=(",", ":")
            ).encode("utf-8")).hexdigest()[:16])
        # the logical message identity for this dispatch. A
        # first-sighting copy that already carries a dedupe_key (a hop
        # of a mirrored message) propagates ITS key so every further
        # hop stays the same logical message; a fresh inbound derives
        # one from the stable occurrence key. Every mirror copy carries
        # it — and the ledger saw/notes it, so a later loop-back hop is
        # dropped. A retry of the same row yields the same key.
        mirror_key = inbound_dedupe_key or self._host._mint_dedupe_key(
            relay_progress_key)
        receipt_key = mirror_key
        if self._host.auth.is_allowed(bridge, sender):
            relay_failed = await self._host._relay_to_other_members(
                unified_name, bridge, relay_name, text, dedupe_key=mirror_key,
                progress_key=relay_progress_key, row_path=str(filepath),
                sender_identity=f"{bridge}~{sender}",
                origin_chat_id=origin_chat_id, label=origin_label,
            )
            if relay_failed:
                raise RuntimeError(
                    f"relay mirror incomplete for {unified_name!r} — row "
                    "kept for retry (served targets are skipped)")
        else:
            # F09: an unauthorized sender must not reach the other members
            # through the relay either — authorization comes BEFORE the
            # human mirror, not only before the protocol collection
            _log.warn("relay skipped: sender is not allowed on %s", bridge)
            _log.debug(
                "relay skipped: sender %s is not allowed on %s",
                sender, bridge)
        # Unified thread modes : the thread's ``mode`` field controls
        # the dispatch behavior of all member messages. ``participant`` (the
        # default) falls through to the normal dispatch path below — the
        # agent decides whether to reply. The other three modes are
        # deterministic, enforced here BEFORE the gateway sees the message.
        # (The call site only enters this phase with a truthy unified_name,
        # so no per-branch presence guard is needed.)
        if mode == "reactive" and not self._host._is_mentioned(text, bridge):
            # Mention-gating like a group chat: drop the message (the funnel
            # unlinks the row after the ledger confirmations — F5).
            terminal = self._host._write_delivery_receipt(
                bridge, data, filepath, delivered=False,
                reason="mode_reactive_no_mention",
            )
            return source, routing_ctx, receipt_key, text, terminal
        if mode == "off":
            # Off: the agent gets nothing — no context, no turn. (Distinct
            # from `silent`, which is the mute switch: the agent reads along
            # via digest but never replies.)
            terminal = self._host._write_delivery_receipt(
                bridge, data, filepath, delivered=False,
                reason="mode_off",
            )
            return source, routing_ctx, receipt_key, text, terminal
        if mode == "silent":
            # Silent (mute switch): the agent reads along but never
            # replies. EVERY message is collected into a per-thread
            # buffer and flushed periodically (digest_interval) as one
            # bundled turn, so the agent keeps context without
            # responding. Unlike the adaptive digest (which only bundles
            # under high frequency), silent always buffers — it's a mute
            # switch, not a load-shedder. (Distinct from `off`, which
            # drops messages entirely.)
            # silent mode runs on the ONE generic buffer machine
            # (trigger="always", marker marks each flushed bundle
            # read-only). The gate handles the unauthorized case (never
            # buffered — machine-wide rule, v2.0.1) by falling through to
            # the normal path where the core gate decides.
            text, terminal = self._host._pi_buffer_gate(
                bridge, data, sender, text, unified_name, filepath,
                self._host._buffer_profile_always(bridge),
                label="silent digest",
                buffered_reason=lambda detail: "silent_buffered",
            )
            if terminal:
                return source, routing_ctx, receipt_key, text, terminal
            # Fall through to dispatch (the agent reads the digest but
            # is instructed not to reply).
        if mode == "protokoll":
            # Protocol mode: collect the message into the live session
            # (if one is open) instead of dispatching it. If no session
            # is open, fall through to normal dispatch so a stray
            # mode=protokoll without /unified protokoll open doesn't
            # silently swallow messages.
            prot = self._host._unified_threads[unified_name].get("protokoll")
            if prot is not None and not self._host.auth.is_allowed(bridge, sender):
                # an unauthorized sender may never contribute to the
                # protocol: no message append, no collection receipt — the
                # row falls through to the normal (gateway-gated) dispatch
                _log.warn(
                    "protokoll: sender is not allowed on %s — "
                    "contribution refused (no session message, no "
                    "collection receipt)", bridge)
                _log.debug(
                    "protokoll: sender %s is not allowed on %s — "
                    "contribution refused (no session message, no "
                    "collection receipt)", sender, bridge)
                prot = None
            if prot is not None:
                mid = str(data.get("id") or data.get("message_id") or "")
                qualified_mid = _raw_mid(bridge, mid)
                if qualified_mid and self._host._mid_evidence(
                        prot.get("messages") or [], qualified_mid,
                        unified_name, bridge):
                    # already collected (crash between save and unlink) —
                    # confirm + drop, never double-log. The drop completes
                    # the row's id bookkeeping in front of its unlink (L6).
                    self._host._txn().stamp_id(qualified_mid)
                    terminal = self._host._write_delivery_receipt(
                        bridge, data, filepath, delivered=False,
                        reason="protokoll_collected",
                    )
                    return source, routing_ctx, receipt_key, text, terminal
                pre_messages = _messages_snapshot(prot)
                prot.setdefault("messages", []).append({
                    "ts": _now_iso(),
                    "sender": sender,
                    "sender_name": data.get("sender_name") or sender,
                    "text": text,
                    "mid": qualified_mid,
                    "euid": uuid.uuid4().hex,
                })
                if not self._host._save_unified_threads():
                    # failed persist rolls the in-RAM append back + raise
                    # so the poll loop un-sees the row for a retry — the
                    # state stays clean for the retry
                    _messages_restore(prot, pre_messages)
                    raise RuntimeError(
                        f"protokoll state persist failed ({unified_name}) — "
                        "row stays for retry")
                self._host._record_dispatched_id(bridge, mid)
                # the collected entry is durable — stage the confirmation
                # so the funnel promotes it in front of the row's unlink
                # (L4/L6: the id is confirmed right after the persist).
                self._host._txn().stamp_id(qualified_mid)
                terminal = self._host._write_delivery_receipt(
                    bridge, data, filepath, delivered=False,
                    reason="protokoll_collected",
                )
                return source, routing_ctx, receipt_key, text, terminal

        # Adaptive digest : if the thread is in ``digesting`` state,
        # buffer the message instead of dispatching. Only applies in
        # participant mode — the agent decides whether to reply. The other
        # modes (reactive/silent/protokoll) are deterministic and handled
        # above, so they're unaffected by adaptive bundling.
        #
        # When ``digest_until`` has elapsed, the buffer is flushed as one
        # bundled turn (a single MessageEvent whose text is a ``[System: N
        # messages from M users]`` header followed by the buffered lines).
        # The current message joins the bundle so the flush isn't a
        # separate turn.
        #
        # this runs on the ONE generic buffer machine
        # (trigger="frequency"). The gate handles the unauthorized case
        # (never buffered — machine-wide rule, v2.0.1): it falls through to
        # the normal path where the gateway gate decides.
        if mode == "participant":
            text, terminal = self._host._pi_buffer_gate(
                bridge, data, sender, text, unified_name, filepath,
                self._host._buffer_profile_frequency(bridge),
                label="adaptive digest",
                # "flip": the message opened the window (threshold met);
                # "wait"/"cool": the window was already open (deferred —
                # cooldown or unelapsed window).
                buffered_reason=lambda detail: (
                    "adaptive_frequency_buffered"
                    if detail == "flip"
                    else "adaptive_digest_buffered"
                ),
            )
            if terminal:
                return source, routing_ctx, receipt_key, text, terminal
            # act == "dispatch": fall through to the normal path.
        return source, routing_ctx, receipt_key, text, None

    def _pi_buffer_gate(
        self, bridge: str, data: dict, sender: str, text: str,
        unified_name: str, filepath: Path, profile: dict,
        label: str, buffered_reason: callable,
    ) -> tuple:
        """THE buffered gate shared by the silent and participant modes.

        One ordered sequence instead of per-mode copies: authorization →
        already-buffered probe (state-carried qualified mid) → buffer note →
        journal (only on a flush) → checked state persist → consume the row.

        Returns ``(text, terminal)``: ``terminal`` is the delivery receipt
        when this gate consumed the row (buffered, or dropped as
        already-buffered); ``None`` means the caller continues on the normal
        dispatch path, with ``text`` carrying the bundle on a
        flush-on-entry.

        Every abort path rolls the in-RAM transition back to the disk truth
        (``_adaptive_restore``) before it raises: the row stays for the
        retry and the disk state is the authoritative copy. A journal batch
        queued by the aborted transition is redundant evidence then and is
        dropped instead of being stranded until the next restart.
        """
        if not self._host.auth.is_allowed(bridge, sender):
            _log.warn(
                "%s: unauthorized sender on %s — skipping buffer "
                "(falls through to the gateway gate)", label, bridge,
            )
            _log.debug(
                "%s: unauthorized sender %s on %s — skipping buffer "
                "(falls through to the gateway gate)", label, sender, bridge,
            )
            return text, None
        if self._host._quarantine_blocks_flush(unified_name):
            # F08: a decided quarantine record still owns the thread's
            # entries — the entry-driven flush path is blocked exactly
            # like the timer path until the decision is settled
            raise RuntimeError(
                f"quarantine decision pending for {unified_name!r} — "
                "flush path blocked, row stays for retry")
        st = self._host._adaptive_state(unified_name)
        mid = str(data.get("id") or data.get("message_id") or "")
        qualified_mid = _raw_mid(bridge, mid)
        if self._host._buffered_mid_evidence(st, qualified_mid, unified_name, bridge):
            # already buffered: the durable buffer entry IS the evidence,
            # so the crash-window retry of the same row drops instead of
            # buffering it a second time. The drop completes the row's id
            # bookkeeping in front of its unlink (L6).
            self._host._txn().stamp_id(qualified_mid)
            return text, self._host._write_delivery_receipt(
                bridge, data, filepath, delivered=False,
                reason="already_buffered",
            )
        # Resolution step first (§9.1): the thread's unowned unresolved
        # batches land in the state before this attempt notes its row and
        # journals any new material. A failed resolution aborts the attempt
        # (the row stays for retry); the snapshot below therefore covers the
        # resolved buffer, not the pre-resolution one, and the state
        # reference is taken afresh after the step (a rollback restores the
        # state in place and never leaves this caller on a detached dict).
        if not self._host._resolve_unowned_batches(unified_name):
            _log.warning(
                "unified resolution failed — %r stays un-buffered "
                "(row saved for retry)", unified_name)
            raise RuntimeError(
                f"unified resolution failed ({unified_name}) — "
                "row stays for retry")
        self._host._retry_pending_dispatch_undos()
        if any(n == unified_name for n, _ in
               (getattr(self._host, "_pending_dispatch_undos", None) or [])):
            raise RuntimeError(
                f"pending dispatch undo for {unified_name!r} not settled — "
                "no further dispatch until the frequency ledger is clean")
        st = self._host._adaptive_state(unified_name)
        pre = _adaptive_snapshot(st)
        act, detail = self._host._buffer_note(
            st, sender, text, profile, peer=unified_name, mid=qualified_mid,
        )
        bid = None
        if act == "flush":
            # Journal BEFORE the (emptying) persist: a crash leaves either
            # the disk-old buffer (save not happened) or an empty state plus
            # a pending batch — the restart replay merges both without
            # duplication. A failed journal write blocks the commit.
            bid = self._host._journal_flush(
                unified_name,
                [dict(e) for e in (pre.get("buffer") or [])],
                float(profile["digest_window"]),
                bridge,
            )
            if bid is None:
                _adaptive_restore(st, pre)
                raise RuntimeError(
                    "flush journal write failed — buffered batch "
                    "stays in state for retry")
        if not self._host._save_unified_threads():
            # The disk state was never modified, so it stays authoritative
            # with its entries: restore RAM to it, drop the now-redundant
            # batch and raise so the poll loop un-sees the row and retries
            # once the disk heals. Never ack a buffered message whose only
            # copy lives in RAM, and never dispatch the raw text from a
            # buffering mode (silent is a read-only contract).
            _adaptive_restore(st, pre)
            self._host._journal_pop(bid)
            _log.warning(
                "unified state persist failed — %r stays un-buffered "
                "(row saved for retry)", unified_name)
            raise RuntimeError(
                f"unified state persist failed ({unified_name}) — "
                "row stays for retry")
        if act == "flush":
            # Flush-on-entry: the bundle (including THIS message) rides the
            # current dispatch = ONE turn, so the message text is swapped
            # for the bundle. The re-arm context (and the journal batch)
            # carries the PRE-note buffer only — the current row's own retry
            # re-delivers its text, never twice through the bundle.
            self._host._txn().arm_flush(
                unified_name, bid, pre, profile["digest_window"])
            return detail, None
        if act == "dispatch":
            # F11: the frequency ledger copy (dispatched: true) was
            # persisted BEFORE the gateway accepts the turn. Remember its
            # euid so an abort takes back exactly this occurrence (never a
            # full old snapshot over interim entries) — a failed turn must
            # not count toward the frequency.
            undo_euid = None
            prev_euids = {m.get("euid") for m in (pre.get("buffer") or [])
                          if isinstance(m, dict)}
            for m in reversed(st.get("buffer") or []):
                if (isinstance(m, dict) and m.get("dispatched") is True
                        and m.get("euid") not in prev_euids):
                    undo_euid = m.get("euid")
                    break
            if undo_euid:
                self._host._txn().dispatch_undo = (unified_name, undo_euid)
            return text, None
        # act == "buffer": the buffered copy is DURABLE once this checked
        # persist succeeded — stage the id confirmation in front of the
        # unlink, so a crash in between reads as a duplicate drop instead of
        # a double buffer (L4/L6).
        self._host._record_dispatched_id(bridge, mid)
        self._host._txn().stamp_id(qualified_mid)
        return text, self._host._write_delivery_receipt(
            bridge, data, filepath, delivered=False,
            reason=buffered_reason(detail),
        )

    def _pi_direct_phase(
        self, bridge: str, data: dict, sender: str, chat_id: str,
        chat_type: str, chat_name: str, thread_id: str,
    ) -> tuple:
        """Normal per-bridge session source + routing ctx. Returns both."""
        routable_chat_id = f"{bridge}~{chat_id}"
        source = self._host.build_source(
            chat_id=routable_chat_id,
            chat_name=chat_name or chat_id,
            chat_type=chat_type,
            user_id=_qualified_user_id(bridge, sender),
            user_name=data.get("sender_name") or sender,
            thread_id=thread_id,
        )

        # Append a compact routing context line so the agent knows exactly
        # which bridge this message came from and where to reply. This is
        # stable for the duration of the message (no prompt-cache invalidation),
        # and lets the agent address replies as <bridge>~<target> without
        # digging into raw_message. (Bridge-target separator is ``~`` —.)
        routing_ctx = f"Message from {sender}, bridge {bridge}, reply to {routable_chat_id}"
        if data.get("reply_to"):
            routing_ctx += f" (reply_to {data.get('reply_to')})"
        return source, routing_ctx

    def _pi_build_event(
        self, bridge: str, data: dict, effective_text: str, source,
        gateway_msg_id: str,
    ):
        """Message type, media resolution, event build + reply-map entry."""
        # Determine message type
        attachments = data.get("attachments", [])
        if attachments:
            att_type = attachments[0].get("type", "document")
            if att_type == "image":
                msg_type = MessageType.PHOTO
            elif att_type == "video":
                msg_type = MessageType.VIDEO
            elif att_type == "audio":
                msg_type = MessageType.AUDIO
            elif att_type == "sticker":
                msg_type = MessageType.STICKER
            else:
                msg_type = MessageType.DOCUMENT
        else:
            msg_type = MessageType.TEXT

        # Resolve attachment paths
        media_urls = []
        media_types = []
        for att in attachments:
            raw_path = att.get("url") or att.get("path", "")
            if raw_path:
                abs_path = self._host._resolve_media_path(raw_path)
                if abs_path and abs_path.exists():
                    media_urls.append(str(abs_path))
                    media_types.append(att.get("type", "document"))
                else:
                    _log.warning(
                        "Attachment not found: %s (resolved: %s)", raw_path, abs_path
                    )

        # ── Stable gateway message_id ───────────────────────────
        # ``gateway_msg_id`` was minted above (before the unified mapping)
        # so the relay below could stamp ``metadata.dedupe_key`` — a hash of
        # it — into every mirror copy . The event carries the SAME
        # id, so ``_reply_anchor_for_event(event)`` returns it and the reply
        # map is registered under that same value.

        # retained: agent-to-agent transports (service match, not the
        # echo rules — shaping and transport semantics are separate concerns)
        # keep reply_expected=False so intentional silence stays legitimate.
        manifest_t = self._host._manifests.get(bridge)
        agent_transport = bool(
            manifest_t and getattr(manifest_t, "service", None) == A2A_AGENT_SERVICE
        )

        event = MessageEvent(
            text=effective_text,
            message_type=msg_type,
            source=source,
            raw_message=data,
            media_urls=media_urls,
            media_types=media_types,
            reply_to_message_id=data.get("reply_to"),
            message_id=gateway_msg_id,
            # agent-to-agent transports — intentional silence
            # (NO_REPLY) is legitimate; the peer's loop guard handles absent
            # replies. Without this the gateway rejects the silence marker
            # and sends an auto notice, which the a2a-service echoes back
            # (loop fuel).
            reply_expected=False if agent_transport else None,
        )

        # Register the gateway_msg_id → {bridge, local_msg_id} mapping so
        # cross-bridge reply chains resolve . The key is the SAME
        # gateway_msg_id set on the event above, so a downstream
        # ``reply_to=event.message_id`` resolves to the bridge-local id.
        local_id = data.get("id") or data.get("message_id") or ""
        if local_id:
            # stamp the entry with ``ts`` so _save_reply_map can
            # prune entries older than REPLY_MAP_TTL (the map would otherwise
            # grow unbounded — each inbound appends, each save rewrites all).
            self._host._reply_map[gateway_msg_id] = {
                "bridge": bridge, "local_msg_id": local_id, "ts": time.time(),
            }
            self._host._save_reply_map()
        return event

    def _pi_group_mention_gate(
        self, bridge: str, data: dict, filepath: Path, text: str,
        chat_type: str,
    ) -> dict | None:
        """Terminal receipt when non-direct and not mentioned."""
        # Mention gating for group chats
        if chat_type != "direct" and not self._host._is_mentioned(text, bridge):
            _log.debug("Not mentioned in group chat, skipping: %s", filepath)
            # The row is terminal. Without the funnel's unlink it would stay
            # in the inbox AND in _seen_files → never processed again until
            # the gateway restarts (the "needs a restart" bug); the funnel
            # does it after the ledger confirmations (F5).
            return self._host._write_delivery_receipt(
                bridge, data, filepath, delivered=False,
                reason="group_no_mention",
            )
        return None

    async def run_inbound(self, ctx):
        """Docking point: run one inbound row through the full gate pipeline."""
        from .contracts import GateDecision
        receipt = await self._process_incoming_impl(
            ctx.bridge, ctx.data, ctx.filepath)
        if receipt is None:
            return GateDecision(receipt=None, text=ctx.text)
        return GateDecision(drop_reason=receipt.get("reason"),
                            receipt=receipt, text=ctx.text)

