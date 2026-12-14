"""Buffer mixin: the generic adaptive buffer machine.

Carries the BuffersMixin methods: adaptive state machine, the ONE
buffer machine (note/render/flush + profiles) and the idle flush loop.
Pure mixin — state stays in ``BridgeAdapter.__init__``.
"""



import asyncio
import json
import logging
import math
import time
from gateway.config import Platform
from gateway.platforms.base import MessageEvent, MessageType
from gateway.session import SessionSource
from .config import BridgeConfig, _qualified_user_id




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
        entry = {"ts": now, "sender": sender, "text": text}
        if mid:
            entry["mid"] = mid  # state-carried id (crash-window dedupe)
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

    def _flush_journal_path(self):
        p = self._unified_path()
        return p.with_name("unified_flush_journal.json") if p else None

    def _flush_journal(self) -> dict:
        p = self._flush_journal_path()
        if not p or not p.exists():
            return {}
        try:
            data = json.loads(p.read_text("utf-8"))
            return data if isinstance(data, dict) else {}
        except (json.JSONDecodeError, OSError) as e:
            logger.warning("Bad unified_flush_journal.json: %s", e)
            return {}

    def _journal_flush(self, name: str, entries: list, window: float, bridge: str):
        """Durably record ONE rendered batch (round-9 review). Parallel
        flushes of the same thread append SEPARATE id-stamped batches — an
        overwrite would strand the in-flight one on a crash. Returns the
        batch id, or ``None`` when the durable write FAILED (the caller
        must not then commit the emptied state)."""
        p = self._flush_journal_path()
        if not p:
            return None
        import uuid as _uuid
        journal = self._flush_journal()
        batches = journal.get("batches") if isinstance(journal.get("batches"), list) else []
        bid = _uuid.uuid4().hex
        batches.append({
            "bid": bid,
            "name": name,
            "entries": [dict(e) for e in entries],
            "window": float(window),
            "bridge": bridge,
            "ts": time.time(),
        })
        if not self._atomic_write_json(p, {"batches": batches}):
            return None          # caller decides: rollback, no commit
        return bid

    def _journal_pop(self, bid: str) -> None:
        """Drop ONE consumed/confirmed batch by id (best effort)."""
        if not bid:
            return
        p = self._flush_journal_path()
        if not p or not p.exists():
            return
        journal = self._flush_journal()
        batches = [bt for bt in journal.get("batches", []) if bt.get("bid") != bid]
        if len(batches) == len(journal.get("batches", [])):
            return
        if batches:
            self._atomic_write_json(p, {"batches": batches})
        else:
            try:
                p.unlink()   # empty journal — remove the file outright
            except OSError as e:
                logger.warning("flush journal unlink failed: %s", e)

    def _replay_flush_journal(self) -> None:
        """Restart replay (round-11/12): merge each pending batch back into
        its thread state (FULL-identity dedupe — sender/text/timestamp; the
        same text with a different timestamp is a legitimate new message),
        re-arm the window, PERSIST the state and only then clear the
        journal — a failed save keeps the journal for the next replay."""
        journal = self._flush_journal()
        batches = journal.get("batches") if isinstance(journal.get("batches"), list) else []
        if not batches:
            return
        touched = False
        for item in batches:
            if not isinstance(item, dict) or not isinstance(item.get("entries"), list):
                continue
            entries = [e for e in item["entries"] if isinstance(e, dict)]
            if not entries:
                continue
            name = str(item.get("name") or "")
            st = self._adaptive_state(name)
            existing = {
                (str(m.get("sender") or ""), str(m.get("text") or ""),
                 repr(float(m.get("ts") or 0.0)))
                for m in (st.get("buffer") or [])
            }
            merged = [dict(e) for e in entries
                      if (str(e.get("sender") or ""), str(e.get("text") or ""),
                          repr(float(e.get("ts") or 0.0))) not in existing]
            st.setdefault("buffer", [])[:0] = merged
            st["state"] = "digesting"
            st["digest_until"] = time.time() + float(item.get("window") or 25.0)
            touched = True
            logger.info(
                "flush journal replay: %d entries restaged for %r",
                len(merged), name)
        if not touched:
            return
        if self._save_unified_threads():
            jp = self._flush_journal_path()
            if jp and jp.exists():
                try:
                    jp.unlink()  # state carried the batches — clear journal
                except OSError as e:
                    logger.warning("flush journal replay unlink failed: %s", e)
        else:
            logger.warning(
                "flush journal replay persist failed — journal kept for the "
                "next replay")

    async def _flush_due_silent_digests(self) -> None:
        """Flush any silent-mode thread whose digest window has elapsed."""
        for name, thread in list(self._unified_threads.items()):
            if thread.get("mode") != "silent":
                continue
            st = thread.get("_adaptive")
            if not st or st.get("state") != "digesting":
                continue
            # Machine timer pass: flush-on-idle with the read-only marker.
            # The profile resolves against the thread's BRIDGE (its first
            # member) so per-bridge knobs — the cooldown in particular —
            # govern timer flushes exactly like entry flushes.
            first_member = next(iter(thread.get("members", {}).values()), {}) or {}
            member_bridge = str(first_member.get("bridge") or "")
            p_always = self._buffer_profile_always(member_bridge)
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
                    st["buffer"] = list(due[1]) + list(st.get("buffer") or [])
                    st["state"] = "digesting"
                    continue
            self._save_unified_threads()
            if not due[0]:
                continue
            # Dispatch the digest to the shared session so the agent reads
            # along. Build a MessageEvent from the thread's first member.
            try:
                await self._dispatch_silent_digest(name, due[0])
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
                # the bundle to a failed dispatch.
                self._silent_rearm(st, name, due[1], p_always, bid)
                return
            # confirmed delivery: the durable pending batch is consumed
            self._journal_pop(bid)

    def _silent_rearm(self, st: dict, name: str, entries: list, p: dict,
                      bid: str = "") -> None:
        """At-least-once for a rendered silent batch: entries back into the
        state (merge, in-flight buffering carries the same right), window
        re-armed and persisted; the journal batch clears ONLY after a
        confirmed persist — a failed save keeps it for the restart replay."""
        logger.warning(
            "Silent digest dispatch failed for %r — re-arming %d entries",
            name, len(entries), exc_info=True)
        st["buffer"] = list(entries) + list(st.get("buffer") or [])
        st["state"] = "digesting"
        st["digest_until"] = time.time() + float(p["digest_window"])
        if self._save_unified_threads():
            self._journal_pop(bid)

    async def _dispatch_silent_digest(self, name: str, bundle_text: str) -> None:
        """Dispatch a silent digest as a MessageEvent on the shared session."""
        thread = self._unified_threads.get(name)
        if not thread:
            return
        members = thread.get("members", {})
        if not members:
            return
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

