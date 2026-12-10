"""Buffer mixin: the generic adaptive buffer machine.

Carries the BuffersMixin methods: adaptive state machine, the ONE
buffer machine (note/render/flush + profiles) and the idle flush loop.
Pure mixin — state stays in ``BridgeAdapter.__init__``.
"""



import asyncio
import logging
import time
from typing import Optional
from gateway.config import Platform
from gateway.platforms.base import MessageEvent, MessageType
from gateway.session import SessionSource
from .config import BridgeConfig, _qualified_user_id




# Pinned channel: the split modules share the former flat-module
# logger name so log records keep the ``adapter`` identity.
logger = logging.getLogger("adapter")

class BuffersMixin:
    # ── Adaptive state machine (T-061) ──────────────────────────────────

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
    PARSE_FAILURE_LIMIT = 3  # failed inbox parses before quarantine (T-098)
    ADAPTIVE_COOLDOWN = 10  # seconds post-flush cooldown
    # T-183 P3: the a2a digest (T-061E) moved into the a2a WRAPPER — the
    # core no longer coalesces a2a peer traffic and the A2A_DIGEST_BRIDGES
    # env / A2A_* class constants are gone (opt-in = running the wrapper).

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

    def _adaptive_note_message(self, name: str, sender: str, text: str) -> str:
        """Record a message for the adaptive state machine.

        Returns ``"dispatch"`` if the message should be dispatched
        normally (thread is in ``active`` state, frequency is low) or
        ``"buffer"`` if the thread has flipped to ``digesting`` and the
        message was appended to the buffer instead.

        T-183 P2: thin shell over the ONE generic buffer machine
        (trigger="frequency", sliding window). Kept for unit tests and
        non-ingress callers; ``_process_incoming`` talks to the machine
        directly (bridge-scoped profile + flush-on-entry translation).
        """
        st = self._adaptive_state(name)
        act, detail = self._buffer_note(
            st, sender, text, self._buffer_profile_frequency(""), peer=name,
        )
        self._save_unified_threads()
        if act == "flush":
            # Unreachable for the legacy entry (a flush-on-entry needs the
            # state ALREADY digesting and a due window — normal callers
            # guard); hard-fail rather than silently swallow the bundle.
            raise RuntimeError(
                "adaptive flush via legacy entry — call the generic "
                "machine paths (_buffer_note) instead"
            )
        return act

    # ── Generic adaptive buffer machine (T-183 P2) ────────────────────
    #
    # ONE machine for the adaptive buffering regimes (T-061 unified
    # adaptive, T-059 silent mode) instead of scattered hand-rolled
    # reducers. Since T-183 P3 the a2a digest (T-061E) runs in the a2a
    # wrapper (SDK engine ``a2a_digest.py``); this machine now serves the
    # unified-thread regimes. Each call site hands the machine a profile
    # dict (see ``_buffer_profile_*`` below) and its own state dict; the
    # machine owns the state transitions, the window/burst/cooldown
    # decisions and the ONE-turn bundle rendering:
    #
    #   trigger:
    #     "frequency" — ``threshold_30`` messages within ``window_30`` (or
    #                   ``threshold_60`` within ``window_60``) flip the
    #                   thread to digesting (T-061). The buffer doubles
    #                   as the recent-message ledger for the counts.
    #     "always"    — every message is buffered (T-059 mute switch).
    #     "series"    — a message arriving <= ``serie_gap`` after the
    #                   previous inbound opens the digest window (generic
    #                   series capability; no in-core caller since P3 —
    #                   pinned by tests via hand-built profiles).
    #   window:   ``digest_until`` — flush once elapsed; sliding profiles
    #             re-arm the window on every buffered message (T-061),
    #             fixed for series profiles.
    #   burst:    flush immediately at ``burst_cap`` messages (0 = off,
    #             v2.0.1 keeps unified buffers burst-free).
    #   cooldown: post-flush cooldown defers the NEXT flush only (T-080)
    #             — interactive single messages are never gated.
    #   header/marker: bundle rendering — "[System: …]" for threads,
    #             the read-only marker for silent flushes.
    #
    # Flows stay: inbox → auth → adaptive buffer → session. The machine
    # NEVER persists (caller saves its store) and NEVER authorizes
    # (callers gate unauthorized senders BEFORE buffering — unauthorized
    # content is never buffered, v2.0.1 behavior).

    def _buffer_param(self, bridge: str, key: str, default: float) -> float:
        """Resolve one adaptive-buffer knob (T-183 P2), v2.0.1 pattern.

        Order: bridge config ``bridge_<name>_<key>`` / ``<key>``, then
        the ``BRIDGE_<KEY>`` env, then the given default — the same
        precedence as ``BridgeConfig._get_opt``. Keys carry the instance
        family (``buffer_*`` for the unified-thread machine; the a2a
        digest resolves its own ``A2A_*`` envs wrapper-side since T-183
        P3). Lets different bridges run different windows without code
        changes.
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
            return float(raw)
        except (TypeError, ValueError):
            logger.warning("Bad buffer param %s=%r for bridge %r — using default %s",
                           key, raw, bridge, default)
            return float(default)

    def _buffer_profile_frequency(self, bridge: str) -> dict:
        """Unified-thread adaptive profile (T-061).

        Knobs (new ``buffer_*`` family, defaults = the former class
        constants): window_30/window_60 + threshold_30/threshold_60 open
        the window, ``buffer_digest_window`` is the sliding flush window,
        ``buffer_burst_cap`` (0 = off — v2.0.1 unified semantics) and
        ``buffer_cooldown`` the post-flush cooldown. The bridge argument
        is the bridge the arriving message came in on (a unified thread
        spans bridges, so each message resolves against its own bridge).
        """
        return {
            "trigger": "frequency",
            "ts_key": "last_msg_ts",
            "window_30": self._buffer_param(
                bridge, "buffer_window_30", float(self.ADAPTIVE_WINDOW_30)),
            "window_60": self._buffer_param(
                bridge, "buffer_window_60", float(self.ADAPTIVE_WINDOW_60)),
            "threshold_30": int(self._buffer_param(
                bridge, "buffer_threshold_30", self.ADAPTIVE_THRESHOLD_30)),
            "threshold_60": int(self._buffer_param(
                bridge, "buffer_threshold_60", self.ADAPTIVE_THRESHOLD_60)),
            "digest_window": self._buffer_param(
                bridge, "buffer_digest_window", float(self.ADAPTIVE_DIGEST_INTERVAL)),
            "burst_cap": int(self._buffer_param(bridge, "buffer_burst_cap", 0)),
            "cooldown": self._buffer_param(
                bridge, "buffer_cooldown", self.ADAPTIVE_COOLDOWN),
            "sliding": True,
            "serie_gap": 0.0,
            "header": "[System: {n} messages from {users} users]",
            "marker": "",
        }

    def _buffer_profile_always(self, bridge: str) -> dict:
        """Silent-mode profile (T-059): buffer everything, flush as ONE
        read-only turn — the marker tells the agent never to reply."""
        p = self._buffer_profile_frequency(bridge)
        p["trigger"] = "always"
        p["marker"] = "\n\n[Silent digest — read only, do not reply]"
        return p

    def _buffer_note(
        self, st: dict, sender: str, text: str, p: dict, peer: str = "",
    ) -> tuple:
        """THE decision machine behind every adaptive buffer (T-183 P2).

        Mutates the state dict ``st`` in place. Persists NOTHING — the
        caller owns the store (``_save_unified_threads`` for both unified
        regimes; the a2a digest runs wrapper-side since T-183 P3).

        Returns ``(action, detail)``:
          ("dispatch", "")        deliver this message as a normal turn
          ("buffer", "flip")      message opened the digest window
          ("buffer", "wait")      window open, window/burst not due yet
          ("buffer", "cool")      window/burst due, but the post-flush
                                  cooldown is still active (T-080)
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
        now = time.time()
        prev_ts = float(st.get(p["ts_key"], 0.0) or 0.0)
        st["last_msg_ts"] = now
        st["last_inbound_ts"] = now
        entry = {"ts": now, "sender": sender, "text": text}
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
                n30 = sum(1 for m in buffer if now - m.get("ts", 0.0) < p["window_30"])
                n60 = sum(1 for m in buffer if now - m.get("ts", 0.0) < p["window_60"])
                open_window = (
                    n30 >= p["threshold_30"] or n60 >= p["threshold_60"]
                )
            if open_window:
                st["state"] = "digesting"
                buffer.append(entry)
                st["digest_until"] = now + float(p["digest_window"])
                return "buffer", "flip"
            st["state"] = "active"
            if p["trigger"] != "series":
                # In frequency/always mode the buffer doubles as the
                # recent-message ledger (T-061 semantics): entries stay
                # until a flush clears them, they feed the window counts.
                buffer.append(entry)
            return "dispatch", ""
        # digesting: a post-flush cooldown defers flushes (T-080);
        # window and burst cap decide the flush otherwise.
        buffer.append(entry)
        cooldown_ok = now >= float(st.get("cooldown_until", 0.0) or 0.0)
        window_due = now >= float(st.get("digest_until", 0.0) or 0.0)
        burst = int(p.get("burst_cap") or 0)
        burst_due = bool(burst) and len(buffer) >= burst
        if cooldown_ok and (window_due or burst_due):
            return "flush", self._buffer_render(st, p, peer=peer)
        if p["sliding"]:
            # Sliding window (T-061): every buffered message re-arms the
            # flush deadline; fixed-window profiles (series) keep a hard
            # deadline instead.
            st["digest_until"] = now + float(p["digest_window"])
        return "buffer", ("cool" if not cooldown_ok else "wait")

    def _buffer_render(self, st: dict, p: dict, peer: str = "") -> str:
        """Empty the buffer into ONE bundle text; reset state + cooldown
        (the flush primitive of the machine, T-183 P2)."""
        now = time.time()
        buf = st.get("buffer") or []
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
        return text

    def _buffer_flush(self, st: dict, p: dict, peer: str = "") -> Optional[str]:
        """Timer side of the machine: flush one due open window.

        Returns ``None`` when nothing is due (cooldown deferral or
        window not elapsed — no change), ``""`` when the buffer was
        empty (state reset to ``active``, caller persists), or the
        bundle text to dispatch as one turn.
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
            return ""
        return self._buffer_render(st, p, peer=peer)

    # ── Adaptive buffer flush timer (T-183 P2) ────────────────────────

    async def _buffer_flush_loop(self) -> None:
        """Idle flush for the adaptive buffers (T-183 P2).

        One merged task (formerly the silent flush loop, T-059, and the
        a2a flush loop, T-061E/F — the a2a digest moved wrapper-side in
        T-183 P3) ticking every 5 s: flushes every open silent-window
        whose digest_until has elapsed. Cooldown defers each flush
        (T-080 semantics). The tick is intentionally shorter than the
        old silent loop: a due window now flushes within seconds of
        elapsing instead of up to a full digest interval, while the
        machine's own gating guarantees a window flushes no earlier than
        before. Participant-mode adaptive windows (T-061) deliberately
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

    async def _flush_due_silent_digests(self) -> None:
        """Flush any silent-mode thread whose digest window has elapsed."""
        for name, thread in list(self._unified_threads.items()):
            if thread.get("mode") != "silent":
                continue
            st = thread.get("_adaptive")
            if not st or st.get("state") != "digesting":
                continue
            # Machine timer pass (T-183 P2): flush-on-idle with the
            # read-only marker; the silent profile resolves bridge-agnostic
            # knobs here ("" — no manifest context on the timer side).
            due = self._buffer_flush(st, self._buffer_profile_always(""))
            if due is None:
                continue
            self._save_unified_threads()
            if not due:
                continue
            # Dispatch the digest to the shared session so the agent reads
            # along. Build a MessageEvent from the thread's first member.
            await self._dispatch_silent_digest(name, due)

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

