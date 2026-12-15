"""Buffer mixin: the generic adaptive buffer machine.

Carries the BuffersMixin methods: adaptive state machine, the ONE
buffer machine (note/render/flush + profiles) and the idle flush loop.
Pure mixin — state stays in ``BridgeAdapter.__init__``.
"""



import json
import asyncio
import logging
import math
import time
import uuid
from gateway.config import Platform
from gateway.platforms.base import MessageEvent, MessageType
from gateway.session import SessionSource
from .config import BridgeConfig, _qualified_user_id
from .funnel import gateway_accepted
from .state import _adaptive_restore, _adaptive_snapshot, _merge_by_euid




# Pinned channel: the split modules share the former flat-module
# logger name so log records keep the ``adapter`` identity.
logger = logging.getLogger("adapter")

class BuffersMixin:
    # ── Adaptive state machine ──────────────────────────────────────────

    # Per-thread state machine: idle → active → digesting. Under high
    # message frequency (3 messages in 30s, or 5 in 60s) the thread
    # transitions to ``digesting`` and buffers messages instead of
    # dispatching them one-by-one. After ``digest_interval`` (60s) the
    # buffer is flushed as a single bundled turn. State + buffer persist
    # in ``unified_threads.json`` so a gateway restart doesn't lose the
    # in-flight digest window.

    ADAPTIVE_WINDOW_30 = 30  # seconds
    ADAPTIVE_WINDOW_60 = 60  # seconds
    ADAPTIVE_THRESHOLD_30 = 3  # messages in 30s → digest
    ADAPTIVE_THRESHOLD_60 = 5  # messages in 60s → digest
    ADAPTIVE_DIGEST_INTERVAL = 60  # seconds — flush after this
    PARSE_FAILURE_LIMIT = 3  # failed inbox parses before quarantine
    ADAPTIVE_COOLDOWN = 10  # seconds post-flush cooldown
    # Since 2.5.0 the a2a digest moved into the a2a WRAPPER — the core no
    # longer coalesces a2a peer traffic and the A2A_DIGEST_BRIDGES env /
    # A2A_* class constants are gone (opt-in = running the wrapper).

    def _adaptive_state(self, name: str) -> dict:
        """Return the adaptive state dict for a thread, initialising it.

        The state lives under the thread's ``_adaptive`` key so it
        persists with the rest of the thread in ``unified_threads.json``.
        """
        thread = self._unified_threads.get(name)
        if thread is None:
            # Defensive: callers guard with a real thread, but don't crash
            # if a message arrives for a since-deleted thread.
            thread = {}
            self._unified_threads[name] = thread
        st = thread.setdefault("_adaptive", {
            "state": "idle",
            "buffer": [],
            "last_msg_ts": 0.0,
            "digest_until": 0.0,
            "cooldown_until": 0.0,
        })
        return st

    def _buffered_mid_evidence(self, st: dict, qualified_mid: str,
                               name: str = "", bridge: str = "") -> bool:
        """Is this qualified message id carried by a LIVE buffer entry?

        The already-buffered probe (G2) matches the state-carried
        bridge-qualified id: the buffer entry is the durable evidence of a
        message that was buffered but not yet delivered. Ledger copies
        (``dispatched: true``) are messages the agent already received as
        single turns — they never make a retry look already-buffered (L5).
        """
        return self._mid_evidence(
            st.get("buffer") or [], qualified_mid, name, bridge)

    def _mid_evidence(self, entries, qualified_mid: str, name: str = "",
                      bridge: str = "") -> bool:
        """Is ``qualified_mid`` carried by one of these durable entries?

        The stored id is compared in its bridge-qualified form (I1). An
        entry that still carries a pre-revision BARE id is adopted only
        when that id is attributable to ``bridge`` unambiguously: a local
        id is unique per bridge, so a thread that spans bridges makes the
        bare id ambiguous — and an ambiguous id is never suppression
        evidence (a wrong drop would lose a message, a missed drop only
        repeats one).
        """
        if not qualified_mid:
            return False
        # the local id is what follows the FIRST bridge separator (the
        # local id may contain '~': ``imsg~part~1`` has local ``part~1``;
        # rpartition would compare only ``1`` and a legacy bare ``1`` would
        # suppress an unrelated new message)
        local = qualified_mid.split("~", 1)[1] if "~" in qualified_mid else ""
        for entry in entries:
            if not isinstance(entry, dict) or entry.get("dispatched") is True:
                continue
            stored = entry.get("mid")
            if not isinstance(stored, str) or not stored:
                continue
            if stored == qualified_mid:
                return True
            if ("~" not in stored and local and stored == local
                    and self._legacy_mid_bridge(
                        name, entry.get("sender") or "") == bridge):
                return True
        return False

    @staticmethod
    def _member_bridges(member: dict) -> set:
        """Every bridge a member record reaches: primary + merged addresses."""
        bridges = {str(member.get("bridge") or "")}
        for addr in member.get("addresses") or []:
            if isinstance(addr, dict):
                bridges.add(str(addr.get("bridge") or ""))
        bridges.discard("")
        return bridges

    def _legacy_mid_bridge(self, name: str, sender: str) -> str:
        """The ONE bridge an unqualified legacy mid can be attributed to.

        Returns ``""`` when the attribution is ambiguous (a unified thread
        spans bridges and a local id is only unique per bridge, I1). The
        sender's own member entry is the primary evidence; a single-bridge
        thread needs none. A member's merged ``addresses`` count as the
        same member's bridge reach (``_find_unified_for_member`` routes
        them here), so a merged second bridge makes the bare id ambiguous
        too — a wrong drop would lose a distinct message.
        """
        thread = self._unified_threads.get(name) or {}
        members = [m for m in (thread.get("members") or {}).values()
                   if isinstance(m, dict)]
        bridges = set()
        for member in members:
            bridges |= self._member_bridges(member)
        if len(bridges) == 1:
            return next(iter(bridges))
        sender_bridges = set()
        for member in members:
            addresses = [a for a in (member.get("addresses") or [])
                         if isinstance(a, dict)]
            if str(member.get("user_id") or "") == str(sender):
                sender_bridges |= self._member_bridges(member)
                continue
            for addr in addresses:
                if str(addr.get("user_id") or "") == str(sender):
                    sender_bridges.add(str(addr.get("bridge") or ""))
        sender_bridges.discard("")
        return next(iter(sender_bridges)) if len(sender_bridges) == 1 else ""

    def _migrate_legacy_mids(self) -> None:
        """Qualify pre-revision bare buffer/protocol ids (I1 migration).

        Only attributable ids are rewritten; an ambiguous one stays bare
        (and stays non-evidence). The rewrite is persisted with the next
        state write.
        """
        for name, thread in self._unified_threads.items():
            buckets = []
            st = thread.get("_adaptive") if isinstance(thread, dict) else None
            if isinstance(st, dict):
                buckets.append(st.get("buffer") or [])
            prot = thread.get("protokoll") if isinstance(thread, dict) else None
            if isinstance(prot, dict):
                buckets.append(prot.get("messages") or [])
            for entries in buckets:
                for entry in entries:
                    mid = entry.get("mid") if isinstance(entry, dict) else None
                    if not isinstance(mid, str) or not mid or "~" in mid:
                        continue
                    owner = self._legacy_mid_bridge(
                        name, entry.get("sender") or "")
                    if owner:
                        entry["mid"] = f"{owner}~{mid}"

    # ── Generic adaptive buffer machine ───────────────────────────────
    #
    # ONE machine for the adaptive buffering regimes (unified adaptive,
    # silent mode) instead of scattered hand-rolled reducers. The a2a
    # wrapper (SDK engine ``a2a_digest.py``); this machine now serves the
    # unified-thread regimes. Each call site hands the machine a profile
    # dict (see ``_buffer_profile_*`` below) and its own state dict; the
    # machine owns the state transitions, the window/burst/cooldown
    # decisions and the ONE-turn bundle rendering:
    #
    #   trigger:
    #     "frequency" — ``threshold_30`` messages within ``window_30`` (or
    #                   ``threshold_60`` within ``window_60``) flip the
    #                   thread to digesting. The buffer doubles
    #                   as the recent-message ledger for the counts.
    #     "always"    — every message is buffered (mute switch).
    #     "series"    — a message arriving <= ``serie_gap`` after the
    #                   previous inbound opens the digest window (generic
    #                   series capability; no in-core caller — legacy mode
    #                   kept for v2.0.1 parity, pinned by tests via
    #                   hand-built profiles).
    #   window:   ``digest_until`` — flush once elapsed; sliding profiles
    #             re-arm the window on every buffered message,
    #             fixed for series profiles.
    #   burst:    flush immediately at ``burst_cap`` messages (0 = off,
    #             v2.0.1 keeps unified buffers burst-free).
    #   cooldown: post-flush cooldown defers the NEXT flush only
    #             — interactive single messages are never gated.
    #   header/marker: bundle rendering — "[System: …]" for threads,
    #             the read-only marker for silent flushes. Message text
    #             is interpolated raw: a sender can forge a "[System: …]"
    #             line — accepted surface in the local trust domain.
    #
    # Flows stay: inbox → auth → adaptive buffer → session. The machine
    # NEVER persists (caller saves its store) and NEVER authorizes
    # (callers gate unauthorized senders BEFORE buffering — unauthorized
    # content is never buffered, v2.0.1 behavior).

    def _buffer_param(self, bridge: str, key: str, default: float) -> float:
        """Resolve one adaptive-buffer knob, v2.0.1 pattern.

        Order: bridge config ``bridge_<name>_<key>`` / ``<key>``, then
        the ``BRIDGE_<KEY>`` env, then the given default — the same
        precedence as ``BridgeConfig._get_opt``. Keys carry the instance
        family (``buffer_*`` for the unified-thread machine; the a2a
        digest resolves its own ``A2A_*`` envs wrapper-side since
        2.5.0). Lets different bridges run different windows without code
        changes.

        Example: bridge ``imsg`` knob ``buffer_window_60`` resolves as
        ``bridge_imsg_buffer_window_60`` in the manifest extra, else env
        ``BRIDGE_BUFFER_WINDOW_60``, else the given default.
        """
        bc = self._bridge_configs.get(bridge) if bridge else None
        extra = getattr(self, "_extra", {}) or {}
        if bc is None:
            # Same fallback as _is_user_allowed: honor .env-style setup
            # without a registered manifest.
            bc = BridgeConfig(bridge or "", extra)
        raw = bc._get_opt(
            extra, f"bridge_{bridge}_", key, f"BRIDGE_{key.upper()}",
            fallback=str(default),
        )
        try:
            v = float(raw)
        except (TypeError, ValueError):
            logger.warning("Bad buffer param %s=%r for bridge %r — using default %s",
                           key, raw, bridge, default)
            return float(default)
        if not math.isfinite(v):
            logger.warning("Non-finite buffer param %s=%r for bridge %r — using default %s",
                           key, raw, bridge, default)
            return float(default)
        return v

    def _buffer_profile_frequency(self, bridge: str) -> dict:
        """Unified-thread adaptive profile.

        Knobs (new ``buffer_*`` family, defaults = the former class
        constants): window_30/window_60 + threshold_30/threshold_60 open
        the window, ``buffer_digest_window`` is the sliding flush window,
        ``buffer_burst_cap`` (0 = off — v2.0.1 unified semantics) and
        ``buffer_cooldown`` the post-flush cooldown. The bridge argument
        is the bridge the arriving message came in on (a unified thread
        spans bridges, so each message resolves against its own bridge).
        """
        # Knobs are clamped: thresholds >= 1, windows/digest_window >= 1s,
        # cooldown >= 0, burst_cap >= 0 (0 = off) — a misconfigured
        # ``buffer_threshold_30=0`` must not flip every message."
        return {
            "trigger": "frequency",
            "ts_key": "last_msg_ts",
            "window_30": max(1.0, self._buffer_param(
                bridge, "buffer_window_30", float(self.ADAPTIVE_WINDOW_30))),
            "window_60": max(1.0, self._buffer_param(
                bridge, "buffer_window_60", float(self.ADAPTIVE_WINDOW_60))),
            "threshold_30": max(1, int(self._buffer_param(
                bridge, "buffer_threshold_30", self.ADAPTIVE_THRESHOLD_30))),
            "threshold_60": max(1, int(self._buffer_param(
                bridge, "buffer_threshold_60", self.ADAPTIVE_THRESHOLD_60))),
            "digest_window": max(1.0, self._buffer_param(
                bridge, "buffer_digest_window", float(self.ADAPTIVE_DIGEST_INTERVAL))),
            "burst_cap": max(0, int(self._buffer_param(bridge, "buffer_burst_cap", 0))),
            "cooldown": max(0.0, self._buffer_param(
                bridge, "buffer_cooldown", self.ADAPTIVE_COOLDOWN)),
            "sliding": True,
            "serie_gap": 0.0,
            "header": "[System: {n} messages from {users} users]",
            "marker": "",
        }

    def _buffer_profile_always(self, bridge: str) -> dict:
        """Silent-mode profile: buffer everything, flush as ONE
        read-only turn — the marker tells the agent never to reply."""
        p = self._buffer_profile_frequency(bridge)
        p["trigger"] = "always"
        p["marker"] = "\n\n[Silent digest — read only, do not reply]"
        return p

    def _buffer_note(
        self, st: dict, sender: str, text: str, p: dict, peer: str = "",
        mid: str = "",
    ) -> tuple:
        """THE decision machine behind every adaptive buffer.

        Mutates the state dict ``st`` in place. Persists NOTHING — the
        caller owns the store (``_save_unified_threads`` for both unified
        regimes; the a2a digest runs wrapper-side since 2.5.0).

        Returns ``(action, detail)``:
          ("dispatch", "")        deliver this message as a normal turn
          ("buffer", "flip")      message opened the digest window
          ("buffer", "wait")      window open, window/burst not due yet
          ("buffer", "cool")      window/burst due, but the post-flush
                                  cooldown is still active
          ("flush", bundle_text)  flush-on-entry — the bundle text for
                                  ONE turn that includes THIS message;
                                  the caller dispatches it on the
                                  current message's path.

        Timestamps: the machine reads ``p["ts_key"]`` (the key existing
        states already carry — ``last_inbound_ts`` for series/legacy
        states, ``last_msg_ts`` for unified threads) and writes BOTH keys, so
        pre-machine persisted states keep working and states round-trip
        across versions (versionless schema extension).
        """
        # Wall-clock by design: the state persists in unified_threads.json
        # and must round-trip across restarts, which a monotonic clock
        # cannot do. Clock jumps reschedule windows — accepted trade-off.
        now = time.time()
        prev_ts = float(st.get(p["ts_key"], 0.0) or 0.0)
        st["last_msg_ts"] = now
        st["last_inbound_ts"] = now
        # The durable occurrence id is assigned HERE, before the entry is
        # ever acknowledged, persisted or journalled (I2): two occurrences
        # with identical sender/text/timestamp stay two messages, and the
        # identity survives the state, the journal and every replay.
        entry = {"ts": now, "sender": sender, "text": text,
                 "euid": uuid.uuid4().hex}
        if mid:
            # bridge-qualified state-carried id (the crash-window dedupe
            # probe compares the same qualified form)
            entry["mid"] = mid
        buffer = st.setdefault("buffer", [])
        if st.get("state") != "digesting":
            open_window = False
            if p["trigger"] == "always":
                open_window = True
            elif p["trigger"] == "series":
                # Gap against the PREVIOUS inbound (read before the
                # timestamp write above).
                open_window = (now - prev_ts) <= float(p["serie_gap"])
            else:  # frequency
                # Prune ledger entries that left both counting windows
                # first: they count nothing anywhere, they must not grow
                # the persisted state without bound and they must never
                # re-appear in a later bundle (duplicated delivery).
                keep = max(float(p["window_30"]), float(p["window_60"]))
                buffer[:] = [m for m in buffer if now - m.get("ts", 0.0) < keep]
                n30 = sum(1 for m in buffer if now - m.get("ts", 0.0) < p["window_30"])
                n60 = sum(1 for m in buffer if now - m.get("ts", 0.0) < p["window_60"])
                open_window = (
                    n30 >= p["threshold_30"] or n60 >= p["threshold_60"]
                )
            if open_window:
                st["state"] = "digesting"
                buffer.append(entry)
                st["digest_until"] = now + float(p["digest_window"])
                # Immediate flush at the burst cap: the window-opening
                # entry counts too ('flush at N'), deferred only by the
                # post-flush cooldown — same rule as the digesting path.
                burst = int(p.get("burst_cap") or 0)
                pending_open = sum(1 for m in buffer if not m.get("dispatched"))
                if (burst and pending_open >= burst
                        and now >= float(st.get("cooldown_until", 0.0) or 0.0)):
                    return "flush", self._buffer_render(st, p, peer=peer)[0]
                return "buffer", "flip"
            st["state"] = "active"
            if p["trigger"] != "series":
                # Ledger semantics (inherited from pre-2.5.0): dispatched
                # entries stay until a flush prunes them, they feed the
                # window counts, and they carry the ``dispatched`` flag so
                # a later bundle can never replay them as fresh material.
                buffer.append({**entry, "dispatched": True})
            return "dispatch", ""
        # digesting: a post-flush cooldown defers flushes;
        # window and burst cap decide the flush otherwise.
        buffer.append(entry)
        cooldown_ok = now >= float(st.get("cooldown_until", 0.0) or 0.0)
        window_due = now >= float(st.get("digest_until", 0.0) or 0.0)
        burst = int(p.get("burst_cap") or 0)
        # Ledger copies (already delivered as singles) do not advance the
        # burst counter — the cap bounds the actual bundle size.
        pending = sum(1 for m in buffer if not m.get("dispatched"))
        burst_due = bool(burst) and pending >= burst
        if cooldown_ok and (window_due or burst_due):
            return "flush", self._buffer_render(st, p, peer=peer)[0]
        if p["sliding"]:
            # Sliding window: every buffered message re-arms the
            # flush deadline; fixed-window profiles (series) keep a hard
            # deadline instead.
            st["digest_until"] = now + float(p["digest_window"])
        return "buffer", ("cool" if not cooldown_ok else "wait")

    def _buffer_render(self, st: dict, p: dict, peer: str = "") -> tuple:
        """Empty the buffer into ONE bundle text; reset state + cooldown
        (the flush primitive of the machine).

        Entries flagged ``dispatched`` are ledger copies of messages the
        agent already received as single turns — they are skipped here so
        a bundle never replays them. Returns ``(bundle_text, entries)``
        with the entries that went into the bundle, so the dispatcher can
        re-arm them when the dispatch fails (at-least-once)."""
        now = time.time()
        buf = [m for m in (st.get("buffer") or []) if not m.get("dispatched")]
        users = {str(m.get("sender", "")) for m in buf}
        lines = "\n".join(
            f"[{time.strftime('%H:%M', time.localtime(m['ts']))}] "
            f"[{m['sender']}] {m['text']}" for m in buf
        )
        text = (
            p["header"].format(n=len(buf), users=len(users), peer=peer)
            + "\n" + lines + p.get("marker", "")
        )
        st["buffer"] = []
        st["state"] = "active"
        st["cooldown_until"] = now + float(p["cooldown"])
        return text, buf

    def _buffer_flush(self, st: dict, p: dict, peer: str = "") -> tuple | None:
        """Timer side of the machine: flush one due open window.

        Returns ``None`` when nothing is due (cooldown deferral or
        window not elapsed — no change), ``("", [])`` when the buffer was
        empty (state reset to ``active``, caller persists), or
        ``(bundle_text, entries)`` to dispatch as one turn (entries for
        the at-least-once re-arm when the dispatch fails).
        """
        now = time.time()
        if st.get("state") != "digesting":
            return None
        if now < float(st.get("cooldown_until", 0.0) or 0.0):
            return None
        if now < float(st.get("digest_until", 0.0) or 0.0):
            return None
        if not st.get("buffer"):
            st["state"] = "active"
            return "", []
        return self._buffer_render(st, p, peer=peer)

    # ── Adaptive buffer flush timer ────────────────────────────────────

    async def _buffer_flush_loop(self) -> None:
        """Idle flush for the adaptive buffers.

        One merged task (formerly the silent flush loop and the a2a flush
        loop — the a2a digest moved wrapper-side) ticking every 5 s:
        flushes every open silent-window whose digest_until has elapsed.
        Cooldown defers each flush (post-flush cooldown semantics). The
        tick is intentionally shorter than the
        old silent loop: a due window now flushes within seconds of
        elapsing instead of up to a full digest interval, while the
        machine's own gating guarantees a window flushes no earlier than
        before. Participant-mode adaptive windows deliberately
        stay entry-triggered (v2.0.1 semantics): their flush rides the
        next inbound message.
        """
        while self._running:
            try:
                await asyncio.sleep(5.0)
                await self._flush_due_silent_digests()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.warning("Adaptive buffer flush error: %s", e)

    # ── durable flush journal (crash-safe pending batch) ───────────────
    #
    # A rendered batch is removed from the buffer state BEFORE the agent
    # turn completes. In-process failures re-arm (funnel/timer), but a hard
    # crash during the dispatch leaves neither RAM nor disk. The journal
    # persists the pending batch the moment the buffer is consumed and is
    # cleared only after the confirmed delivery (success path) or the
    # re-arm's own persist (failure path) — the restart replays it.
    #
    # The record itself lives in :class:`adapter.journal.FlushJournal`; the
    # mixin keeps thin delegating accessors so the funnel and the timer
    # share ONE journal implementation.

    def _journal(self):
        """The owning adapter's journal object (created on first use)."""
        journal = self.__dict__.get("_flush_journal_obj")
        if journal is None:
            from .journal import FlushJournal
            journal = FlushJournal(self)
            self._flush_journal_obj = journal
        return journal

    def _flush_journal_path(self):
        return self._journal().path()

    def _flush_journal(self) -> dict:
        return self._journal().read()

    def _journal_flush(self, name: str, entries: list, window: float, bridge: str):
        """Durably record ONE rendered batch; returns its id or ``None``
        when the checked write failed (the caller must not commit the
        emptied state).

        A recorded batch is CLAIMED by the flushing attempt here, at P1 and
        synchronously (§9.1): ownership is a RAM registry entry that keeps
        every other task — the thread's next flush attempt, the periodic
        sweep, J8 supersession — off a bid that is still awaiting its
        dispatch.
        """
        bid = self._journal().add(name, entries, window, bridge)
        if bid:
            self._journal_claim(bid)
        return bid

    def _journal_pop(self, bid: "str | None") -> None:
        """Drop ONE consumed/confirmed batch by id (checked, best effort).

        A successful disposition ends the owner chain here, so the claim is
        released with it.
        """
        self._journal().pop(bid)
        self._journal_transfer(bid)

    def _journal_mark_delivered(self, bid: "str | None") -> bool:
        """Durably mark a handed-off batch before its record is removed."""
        return self._journal().mark_delivered(bid)

    def _journal_supersede(self, bid: "str | None") -> bool:
        """J8: retire the unowned batches this delivered batch covers."""
        if not bid:
            return False
        return self._journal().supersede(
            bid, skip=self._journal_claims_snapshot())

    # ── per-bid ownership (spec §9.1/§11) ─────────────────────────────

    def _journal_claims(self) -> dict:
        """The RAM claim registry ``bid → owner token`` (created lazily)."""
        claims = self.__dict__.get("_flush_journal_claims")
        if claims is None:
            claims = {}
            self._flush_journal_claims = claims
        return claims

    def _journal_claim(self, bid: "str | None") -> None:
        """Claim a freshly journalled batch for this attempt (no await)."""
        if bid:
            self._journal_claims()[bid] = object()

    def _journal_transfer(self, bid: "str | None") -> None:
        """Release the claim: the batch becomes resolvable by anyone."""
        if bid:
            self._journal_claims().pop(bid, None)

    def _journal_claims_snapshot(self) -> set:
        """The currently owned bids (a live bid is untouchable)."""
        return set(self._journal_claims())

    def _resolve_unowned_batches(self, name: "str | None" = None) -> bool:
        """Resolution step/sweep: resolve UNOWNED batches into the state.

        ``name`` limits the pass to one thread (the resolution step every
        flush attempt runs before it journals new material); ``None`` is
        the periodic sweep over every thread in the journal, in journal
        order, regardless of the thread's machine state.
        """
        owned = self._journal_claims_snapshot()
        try:
            batches = self._journal().batches()
        except Exception:                       # noqa: BLE001 - best effort read
            batches = []
        scoped = [b for b in batches
                  if b.get("bid") not in owned
                  and (name is None or str(b.get("name") or "") == str(name))]
        if not scoped:
            return True
        logger.warning(
            "resolving %d unowned flush batch(es)%s", len(scoped),
            "" if name is None else f" of thread {name!r}")
        return self._journal().resolve(name, skip=owned)

    def _pending_undo_path(self):
        return (self._bridge_dir / "dispatch_undo_pending.json"
                if self._bridge_dir else None)

    def _pending_undo_load(self) -> list:
        """Durable pending-undo entries (thread, euid); tolerant read."""
        p = self._pending_undo_path()
        if not p or not p.exists():
            return []
        try:
            data = json.loads(p.read_text("utf-8"))
        except (OSError, ValueError):
            return []
        out = []
        for item in data if isinstance(data, list) else []:
            if (isinstance(item, list) and len(item) == 2
                    and all(isinstance(x, str) for x in item)):
                out.append((item[0], item[1]))
        return out

    def _pending_undo_store(self, items) -> None:
        p = self._pending_undo_path()
        if not p:
            return
        try:
            self._atomic_write_json(p, [list(x) for x in items])
        except Exception:                       # noqa: BLE001 - best effort
            logger.warning("could not persist pending dispatch undos")

    def _note_pending_undo(self, name: str, euid: str) -> None:
        pending = getattr(self, "_pending_dispatch_undos", None)
        if pending is None:
            pending = self._pending_dispatch_undos = []
        if (name, euid) not in pending:
            pending.append((name, euid))
            self._pending_undo_store(pending)

    def _resolution_sweep(self) -> bool:
        """First duty of the buffer-flush tick (§9.1): converge orphans."""
        if not self._resolve_unowned_batches(None):
            self._unified_replay_failed = True
            return False
        # the replay gate opens only when the journal file itself is
        # readable — a corrupt journal reads as empty batches for the
        # sweep, and the sweep alone must never lift the gate
        try:
            self._journal().load()
        except Exception as e:                  # noqa: BLE001 - fail closed
            logger.warning(
                "flush journal still unreadable after resolution sweep — "
                "ingress and timer stay halted: %s", e)
            self._unified_replay_failed = True
            return False
        self._unified_replay_failed = False
        return True

    def _journal_quarantine(self):
        """The JQ sidecar of the legacy-overlap quarantine."""
        return self._journal().quarantine()

    def _journal_quarantine_decide(self, qid: str, outcome: str,
                                   note: str = "") -> bool:
        """Record one operator decision (applied by the next replay)."""
        return self._journal_quarantine().decide(qid, outcome, note)

    def _journal_quarantine_records(self) -> list:
        """The quarantine records on disk (diagnostics/tests)."""
        return self._journal_quarantine().read().get("quarantined") or []

    def _quarantine_blocks_flush(self, name: str) -> bool:
        """F08: a decided quarantine record whose apply/retire has not
        completed still owns its entries — the state must not consume them
        (the flush that would hand them off) until the decision is fully
        settled. Retries the pending decisions first; while one remains for
        this thread, the flush is skipped for this pass."""
        journal = self._journal()
        pending = journal.pending_decided_records(name)
        if pending is None:
            return True             # quarantined store unreadable: fail closed
        if not pending:
            return False
        store = self._journal_quarantine()
        try:
            records = store.load()["quarantined"]
        except Exception:                       # noqa: BLE001 - fail closed
            return True
        journal._apply_decisions(store, records)
        remaining = journal.pending_decided_records(name)
        return remaining is None or bool(remaining)

    def _replay_flush_journal(self) -> bool:
        """Restart replay: merge pending batches, persist, then clear.

        Returns the replay outcome; a failed replay keeps the ingress/timer
        gates closed (``_unified_replay_failed``) until the journal
        converges (a successful replay or resolution sweep clears it).
        """
        ok = bool(self._journal().replay())
        if ok:
            self._unified_replay_failed = False
        else:
            self._unified_replay_failed = True
            logger.warning(
                "flush-journal replay did not complete — ingress and timer "
                "stay halted until it converges")
        return ok


    async def _flush_due_silent_digests(self) -> None:
        """Flush any silent-mode thread whose digest window has elapsed.

        First duty of the tick (§9.1): the resolution sweep. An orphaned
        batch — a positive handoff whose mark never landed, or a re-arm
        whose persist kept failing — must converge in-process without new
        input and without a restart, so every tick resolves the UNOWNED
        unresolved batches of every thread in the journal before any
        due-window work. Owned bids (a live attempt's dispatch await) are
        never touched.
        """
        self._resolution_sweep()
        if (getattr(self, "_unified_state_unreadable", False)
                or getattr(self, "_unified_replay_failed", False)):
            # F03: no dispatch work against an unreadable state (the
            # emptied buffer could never be persisted; the row stays)
            return
        for name, thread in list(self._unified_threads.items()):
            if thread.get("mode") != "silent":
                continue
            st = thread.get("_adaptive")
            if not st or st.get("state") != "digesting":
                continue
            if self._quarantine_blocks_flush(name):
                continue
            # Machine timer pass: flush-on-idle with the read-only marker.
            # The profile resolves against the thread's BRIDGE (its first
            # member) so per-bridge knobs — the cooldown in particular —
            # govern timer flushes exactly like entry flushes.
            first_member = next(iter(thread.get("members", {}).values()), {}) or {}
            member_bridge = str(first_member.get("bridge") or "")
            p_always = self._buffer_profile_always(member_bridge)
            # Resolution step of THIS attempt, before it journals material
            # (§9.1): the thread's own unowned batches land in S first. A
            # failed resolution aborts this pass; the state reference is
            # re-acquired afterwards (rollbacks restore in place, never a
            # detached dict).
            if not self._resolve_unowned_batches(name):
                logger.warning(
                    "silent digest resolution failed for %r — pass skipped",
                    name)
                continue
            st = self._adaptive_state(name)
            # Snapshot the whole machine blob so every abort path restores
            # the exact pre-flush state (ledger copies included — render
            # prunes them with the rest of the buffer).
            pre = _adaptive_snapshot(st)
            due = self._buffer_flush(st, p_always)
            if due is None:
                continue

            # Journal BEFORE the (emptying) state persist: a crash after the
            # journal leaves disk-truth old buffer + pending batch — the
            # restart replay merges both signatures (no duplication). A
            # failed journal write blocks the commit: restore the buffer in
            # RAM (disk never changed) and SKIP this pass.
            bid = None
            if due[0]:
                bid = self._journal_flush(name, due[1], p_always["digest_window"], member_bridge)
                if bid is None:
                    _adaptive_restore(st, pre)
                    continue
            if not self._save_unified_threads():
                # The emptying persist failed: the disk state was never
                # modified and remains the authoritative copy with the
                # entries. Restore RAM to it, drop the now-redundant batch
                # and retry on a later tick.
                _adaptive_restore(st, pre)
                if bid:
                    self._journal_pop(bid)
                logger.warning(
                    "silent digest persist failed for %r — pass skipped, "
                    "buffer kept on disk", name)
                continue
            if not due[0]:
                continue
            # Dispatch the digest to the shared session so the agent reads
            # along. Build a MessageEvent from the thread's first member.
            try:
                delivered = await self._dispatch_silent_digest(name, due[0])
            except asyncio.CancelledError:
                # Cancellation is BaseException — the generic re-arm below
                # misses it; without this the shutdown window loses the
                # batch (round-8 review). Re-arm, persist, THEN propagate.
                self._silent_rearm(st, name, due[1], p_always, bid)
                raise
            except Exception:
                # At-least-once: put the bundle entries back into the
                # state, re-arm the window and persist — the next timer
                # pass retries after the new deadline instead of losing
                # the bundle to a failed dispatch. One thread's dispatch
                # failure must not end the sweep: the remaining due
                # threads of this pass still dispatch (F18).
                self._silent_rearm(st, name, due[1], p_always, bid)
                continue
            if not delivered:
                # No thread/recipient/handler is NOT a positive handoff
                # (§9.2/§9.4 row 18): the batch re-arms with a warning
                # instead of being consumed as if it had been delivered.
                self._silent_rearm(st, name, due[1], p_always, bid)
                continue
            # confirmed delivery: mark first (the durable point of no
            # return), then the J8 supersession, then remove the batch.
            if not self._journal_mark_delivered_checked(bid):
                # §9.4 row 5: the handoff happened, the mark did not land.
                # The batch stays UNMARKED and ownership transfers — the
                # resolution owner re-merges it by euid into S (a repeated
                # mark would be delivery evidence without a handoff).
                self._journal_transfer(bid)
                logger.warning(
                    "silent digest of %r handed off but unmarked — batch "
                    "%s kept for the resolution sweep", name, bid)
                continue
            self._journal_supersede(bid)
            self._journal_pop(bid)

    JOURNAL_WRITE_RETRIES = 3

    def _journal_mark_delivered_checked(self, bid: "str | None") -> bool:
        """Bounded inline retries of the TF delivered mark (§9.1 P4)."""
        if not bid:
            return True
        for attempt in range(1, self.JOURNAL_WRITE_RETRIES + 1):
            if self._journal_mark_delivered(bid):
                return True
            logger.warning(
                "delivered mark for batch %s not durable (attempt %d/%d)",
                bid, attempt, self.JOURNAL_WRITE_RETRIES)
        return False


    def _silent_rearm(self, st: dict, name: str, entries: list, p: dict,
                      bid: str = "") -> None:
        """At-least-once for a rendered silent batch: entries back into the
        state (merge by ``euid``, in-flight buffering carries the same
        right), window re-armed and persisted; the journal batch clears
        ONLY after a confirmed persist — a failed save keeps it for the
        resolution owner (the next tick's sweep; the replay after a
        restart)."""
        logger.warning(
            "Silent digest dispatch failed for %r — re-arming %d entries",
            name, len(entries), exc_info=True)
        st["buffer"] = _merge_by_euid(st.get("buffer") or [], entries)
        st["state"] = "digesting"
        st["digest_until"] = time.time() + float(p["digest_window"])
        if self._save_unified_threads():
            self._journal_pop(bid)
        else:
            self._journal_transfer(bid)

    async def _dispatch_silent_digest(self, name: str, bundle_text: str) -> bool:
        """Dispatch a silent digest as a MessageEvent on the shared session.

        Returns ``True`` only when the event was actually taken by the
        gateway (a positive handoff, §9.2). A missing thread or member set
        is NOT a handoff, and neither is a gateway that returns without
        accepting the event (no installed message handler): the caller
        re-arms the batch instead of consuming it.
        """
        thread = self._unified_threads.get(name)
        if not thread:
            return False
        members = thread.get("members", {})
        if not members:
            return False
        # Use the first member's identity for the session source.
        first = next(iter(members.values()))
        source = SessionSource(
            platform=Platform("bridge-adapter"),
            chat_id=f"unified~{name}",
            chat_name=name,
            chat_type="thread",
            user_id=_qualified_user_id(str(first.get("bridge") or ""), str(first.get("user_id") or "")),
            user_name=first.get("user_name", ""),
            thread_id=name,
        )
        event = MessageEvent(
            text=bundle_text,
            message_type=MessageType.TEXT,
            source=source,
            raw_message={},
        )
        await self.handle_message(event)
        return gateway_accepted(self, event)

