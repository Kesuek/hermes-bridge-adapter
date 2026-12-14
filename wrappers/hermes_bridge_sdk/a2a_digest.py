"""A2A digest engine — adaptive coalesce on the wrapper side.

The a2a digest lives in the WRAPPER, not the adapter core:
requests are coalesced BEFORE the inbox write, so the core receives only
single-message or bundle files and has no a2a digest code paths of its own
(``A2A_DIGEST_BRIDGES`` env and the ``a2a_*`` knob family are gone).

State machine (v2.0.1 semantics, defaults 20/25/8):

  trigger  "series" — the first message of a quiet channel dispatches
                     immediately; a message arriving <= ``serie_gap`` after
                     the previous inbound opens the digest window.
  window   once open, buffered messages flush as ONE bundled turn when the
           window elapses (``digest_window``, fixed — not sliding).
  burst    flush immediately when ``burst_cap`` messages are buffered.
  cooldown post-flush cooldown defers the NEXT flush only; never
           the interactive single message.

The bundle is written as ONE ordinary inbox JSON file, so the core needs no
a2a knowledge at all: the deterministic bundle id (``a2a_digest_<sha256>``
over peer + rendered text) makes a crash-race re-write collapse into the
same file, and the core's wrapper-id dedupe suppresses a bundle that
was already consumed (at-least-once delivery with idempotent ids).

State file (SDK pattern): ``<bridge_dir>/state/
a2a_digest_states.json`` — atomic ``write_private`` (tmp + os.replace,
0600), tolerant load (a corrupt file starts fresh, never crashes). The
state carries BOTH timestamp keys (``last_msg_ts`` + ``last_inbound_ts``,
mirrored — the versionless schema extension the core machine
established) plus a bounded ``_recent_ids`` ring so an ack-retry of a
request whose message was already dispatched or buffered stays idempotent
(stable request ids).

Strict mode (v2.0.1 rule "unauthorized traffic is never buffered" — the
core machine's rule, which the wrapper-side digest must keep): set
``A2A_DIGEST_ALLOWLIST`` to a csv of node ids and ONLY those peers are
coalesced; every other peer passes through one-by-one (no digest state,
no bundling) and the core gate decides per file. Unset = coalesce every
peer (opt-in = running the wrapper; the core gate + pairing flow still
decide per delivered file — an unauthorized sender never gets a turn,
only its flush may arrive as one bundled file that the gate rejects).

Legacy migration: if the state file does not exist yet but the pre-P3
core's ``<bridge_dir>/a2a_digest_states.json`` does, its in-flight buffers
are adopted per-peer (read-only — the legacy file is left untouched). The
pre-P3 core's crash-safe outbox ``a2a_pending_bundles.json`` is recovered by
:meth:`A2aDigest.take_legacy_pending` (file renamed ``*.recovered`` on take,
entries returned for the wrapper to re-write as bundle inbox files —
at-least-once, deterministic ids).
"""

import hashlib
import json
import logging
import os
import time
from pathlib import Path
from typing import Optional

from .files import load_last_seen, write_inbox_private, write_private

logger = logging.getLogger("hermes_bridge_sdk.a2a_digest")

# v2.0.1 a2a digest defaults (formerly the core's class constants
# A2A_SERIE_GAP / A2A_DIGEST_WINDOW / A2A_BURST_CAP + ADAPTIVE_COOLDOWN):
# overridable per deployment via the wrapper's A2A_* environment variables.
DIGEST_SERIE_GAP = 20.0    # s — series detection
DIGEST_WINDOW = 25.0       # s — window lifetime once open, then flush
DIGEST_BURST_CAP = 8       # messages — flush regardless when reached
DIGEST_COOLDOWN = 10.0     # s — post-flush cooldown (never gates singles)

# v2.0.1 rule "unauthorized traffic is never buffered", wrapper-side:
# the wrapper has no core-allowlist access, so a deployment that needs the
# strict form enforces it here — only the listed peers (csv of node ids)
# are ever coalesced; everyone else passes through one-by-one and the core
# gate decides per file. Unset = coalesce every peer (opt-in = the wrapper
# runs; the core gate + pairing flow still decide per delivered file —
# never a turn for unauthorized traffic, only a delayed, bundled one).
ALLOWLIST_ENV = "A2A_DIGEST_ALLOWLIST"

STATE_FILE_NAME = "a2a_digest_states.json"
STATE_DIR_NAME = "state"
LEGACY_CORE_STATE_FILE_NAME = "a2a_digest_states.json"
LEGACY_CORE_PENDING_FILE_NAME = "a2a_pending_bundles.json"

RECENT_IDS_LIMIT = 256  # bounded idempotency/disposition rings
EMISSIONS_FILE_NAME = "a2a_digest_emissions.json"
EMISSIONS_LIMIT = 50  # bounded ledger: the last N emitted bundle records

_HEADER = "[a2a digest: {n} messages from {peer}]"


def _env_float(name: str, default: float) -> float:
    """One digest knob: the ``A2A_<NAME>`` env if set and numeric, else default."""
    raw = (os.getenv(name) or "").strip()
    if not raw:
        return default
    try:
        return float(raw)
    except (TypeError, ValueError):
        logger.warning("Bad %s=%r — using default %s", name, raw, default)
        return default


def _fresh_peer_state() -> dict:
    """The initial per-peer digest state (same shape the core machine used)."""
    return {
        "state": "active",
        "buffer": [],
        "last_msg_ts": 0.0,
        "last_inbound_ts": 0.0,
        "digest_until": 0.0,
        "cooldown_until": 0.0,
    }


def _render_bundle_text(buffer: list, peer: str) -> str:
    """One-turn bundle text — byte-identical to the core machine's render
    (``[a2a digest: N messages from PEER]`` header + ``[HH:MM] [sender]
    text`` lines). Deterministic per buffer content, so the bundle id below
    is stable across crash-race re-renders."""
    lines = "\n".join(
        f"[{time.strftime('%H:%M', time.localtime(m['ts']))}] "
        f"[{m['sender']}] {m['text']}" for m in buffer
    )
    return f"{_HEADER.format(n=len(buffer), peer=peer)}\n{lines}"


def _bundle_id(peer: str, text: str, basis: str = "") -> str:
    """Deterministic bundle id: hash over peer + rendered text plus a
    disambiguation basis of the buffered entries (request ids + full
    timestamps) when provided. Stable for the same buffered series — a
    crash-race rewrite produces the SAME file name and the core's id
    dedupe collapses any redelivery — while distinct series with
    byte-identical DISPLAYED text stay distinct (minute-level display
    resolution alone is not enough)."""
    digest = hashlib.sha256(f"{peer}|{text}|{basis}".encode("utf-8")).hexdigest()
    return f"a2a_digest_{digest[:12]}"


def _entry_recovery_id(entry: dict) -> str:
    """Stable recovery identity for a legacy pending entry: its explicit
    id, or — for the pre-P3 format that carries none — the same
    deterministic bundle hash the re-write mints (peer+text)."" only when
    the entry is not recoverable at all (no peer/text)."""
    entry_id = str(entry.get("id") or "").strip()
    if entry_id:
        return entry_id
    peer = str(entry.get("peer") or "").strip()
    text = str(entry.get("text") or "").strip()
    if peer and text:
        return _bundle_id(peer, text)
    return ""

def _entry_sig(e: dict) -> tuple:
    """Comparable signature of one buffer entry (id, full ts, sender, text)."""
    return (str(e.get("id") or ""), repr(float(e.get("ts") or 0.0)),
            str(e.get("sender") or ""), str(e.get("text") or ""))


def _bundle_id_basis(buffer: list) -> str:
    """Disambiguation basis for a bundle id: request ids, full timestamps
    and entry texts of the buffered composition (stable per composition,
    immune to the minute-resolution collision of the rendered text)."""
    items = [
        [str(e.get("id") or ""), repr(float(e.get("ts") or 0.0)),
         str(e.get("text") or "")]
        for e in buffer
    ]
    return json.dumps(items, sort_keys=True, ensure_ascii=False)


class A2aDigest:
    """Wrapper-side a2a digest: coalesce requests before the inbox
    write; the core receives only single-or-bundle files."""

    def __init__(self, bridge_dir: Path, bridge: str = "a2a"):
        if bridge_dir is None or (isinstance(bridge_dir, str) and not bridge_dir.strip()):
            raise ValueError(
                "A2aDigest requires a bridge directory — a no-dir engine "
                "would ack buffered traffic it can never recover")
        self._bridge = bridge
        self._bridge_dir = Path(bridge_dir)
        self._states: Optional[dict] = None
        self._bundled_ids: Optional[list] = None  # disposition ring (lazy)
        self._stale_resets: set = set()  # peers whose reset failed to persist
        self._state_path: Optional[Path] = None
        if self._bridge_dir is not None:
            self._state_path = self._state_file()

    # ── knobs ────────────────────────────────────────────────────────

    @property
    def serie_gap(self) -> float:
        return _env_float("A2A_SERIE_GAP", DIGEST_SERIE_GAP)

    @property
    def digest_window(self) -> float:
        return _env_float("A2A_DIGEST_WINDOW", DIGEST_WINDOW)

    @property
    def burst_cap(self) -> int:
        return max(0, int(_env_float("A2A_BURST_CAP", DIGEST_BURST_CAP)))

    @property
    def cooldown(self) -> float:
        return _env_float("A2A_COOLDOWN", DIGEST_COOLDOWN)

    @property
    def allowlist(self) -> frozenset:
        """Optional strict-mode peer list: only these peers are coalesced
        (unauthorized traffic passes through one-by-one — never buffered)."""
        raw = (os.getenv(ALLOWLIST_ENV) or "").strip()
        if not raw:
            return frozenset()
        return frozenset(p.strip() for p in raw.split(",") if p.strip())

    # ── state file (SDK pattern: atomic write, tolerant load) ────────

    def _state_file(self) -> Path:
        """Per-bridge state path: digest engines of different bridges must
        never share one state file (shared buffers/rings would overwrite
        each other and a restart could flush a foreign bridge's buffers
        into the wrong inbox). The deployed DEFAULT digest bridge (``a2a``)
        keeps the canonical path — its live state survives the sweep
        unchanged; every other bridge gets its own namespaced file."""
        base = (self._bridge_dir or Path()) / STATE_DIR_NAME
        if self._bridge == "a2a":
            return base / STATE_FILE_NAME
        return base / f"{self._bridge}_{STATE_FILE_NAME}"

    def _load(self) -> dict:
        """Load the digest state; recover per the SDK state pattern.

        Tolerant: a missing/unreadable file yields ``{}``. On first load
        with only a legacy pre-P3 core state file present, adopt its
        per-peer entries (in-flight buffers survive the hand-over; the
        legacy file itself is left untouched — read-only adoption).
        """
        data: dict = {}
        legacy_adopted = False
        if self._state_path is not None:
            data = load_last_seen(self._state_path)
            if not isinstance(data, dict) or not data:
                legacy_adopted = True  # no own state yet → try the legacy file
        if legacy_adopted and self._bridge != "a2a":
            # Adoption stance: the legacy core state is PEER-keyed without
            # bridge attribution (deployed format: buffer/window fields
            # only) — a namespaced engine cannot pick its own peers out of
            # it and must not adopt another bridge's session. Multi-digest
            # legacy migrations stay manual (operator decision per bridge).
            legacy_adopted = False
        if legacy_adopted and self._bridge_dir is not None:
            legacy = load_last_seen(
                self._bridge_dir / LEGACY_CORE_STATE_FILE_NAME
            )
            if isinstance(legacy, dict) and legacy:
                logger.info(
                    "a2a digest: adopted legacy core state file %s (%d peer(s))",
                    self._bridge_dir / LEGACY_CORE_STATE_FILE_NAME, len(legacy),
                )
                data = self._normalize_legacy_states(legacy)
            # defensive bridge attribution: files that DO carry a bridge
            # field (hand-edited or future legacy shapes) must not leak
            # foreign peers into this engine's session — the owning engine
            # adopts them.
            data = {
                peer: v for peer, v in data.items()
                if not isinstance(v, dict)
                or not str(v.get("bridge") or "").strip()
                or str(v.get("bridge")).strip() == self._bridge
            }
        if not isinstance(data, dict):
            data = {}
        return data

    @staticmethod
    def _normalize_legacy_states(legacy: dict) -> dict:
        """Adopt pre-P3 core state entries: mirror the timestamp keys, fill
        missing machine fields, keep unknown keys (harmless provenance)."""
        out: dict = {}
        for peer, st in legacy.items():
            if peer.startswith("_") or not isinstance(st, dict):
                continue
            merged = _fresh_peer_state()
            merged.update(st)
            merged["last_msg_ts"] = float(
                st.get("last_msg_ts", st.get("last_inbound_ts", 0.0)) or 0.0
            )
            merged["last_inbound_ts"] = float(
                st.get("last_inbound_ts", 0.0) or 0.0
            )
            merged.setdefault("buffer", [])
            out[peer] = merged
        return out

    def _save(self) -> bool:
        """Persist the state; ``False`` on failure — callers fail safe
        (an unpersisted buffered entry is never acknowledged)."""
        if self._state_path is None:
            return True
        states = self._all_states()
        payload = dict(states)
        # the idempotency + disposition rings persist WITH the state
        # (retry protection must survive a restart, not only a tick)
        payload["_recent_ids"] = list(self._recent_ids)
        payload["_bundled_ids"] = list(self._bundled())
        try:
            self._state_path.parent.mkdir(parents=True, exist_ok=True)
            write_private(
                self._state_path,
                json.dumps(payload, ensure_ascii=False, indent=2),
            )
            self._stale_resets.clear()  # disk == memory for every peer
            return True
        except OSError as e:
            logger.warning("a2a digest: state save failed: %s", e)
            return False

    def _all_states(self) -> dict:
        if self._states is None:
            self._states = self._load()
            self._recent_ids = list(self._states.pop("_recent_ids", []) or [])
            self._bundled_ids = list(self._states.pop("_bundled_ids", []) or [])
        return self._states

    def _recent(self) -> list:
        self._all_states()  # ensures _recent_ids is initialized
        return self._recent_ids

    # ── the decision machine (mirrors the core's series profile) ─────

    def state(self, peer: str) -> dict:
        """Read-copy of one peer's digest state (auto-initialized)."""
        states = self._all_states()
        st = states.get(peer)
        if not isinstance(st, dict):
            st = _fresh_peer_state()
            states[peer] = st
        return st

    def note(self, peer: str, sender: str, text: str, msg_id: str = "") -> str:
        """One inbound request against the digest machine.

        Returns ``"dispatch"`` (quiet-channel message — the wrapper writes
        the single inbox file), ``"buffer"`` (swallowed into the open
        window, or suppressed because this request already rode a flushed
        bundle — NO inbox write, the request is acked) or ``"flush"`` (the
        bundle — including THIS message — was already written to the
        inbox as ONE file by this engine). A failed state persist never
        yields ``"buffer"``: the caller is told to deliver standalone.

        Idempotent per ``msg_id``: an ack-retry of an already dispatched
        or buffered request re-evaluates WITHOUT appending.
        """
        # Crash-safety first: fold any still-ledgered emission into the
        # state so fresh requests never join a stale reloaded buffer.
        blocked, queued_ids = self._reconcile_emissions()
        if peer in blocked and peer:
            # an unresolved emission record holds this peer's stale window —
            # fresh (never-emitted) requests go out standalone; ids that rode
            # a recovered bundle or still sit in a queued record are
            # suppressed (their content is already emitted or will be)
            if msg_id and (msg_id in self._bundled() or msg_id in queued_ids):
                return "buffer"
            self._remember(msg_id, self._recent())
            if not self._save():
                logger.warning(
                    "a2a digest: state save failed while peer %r blocked — best effort", peer)
            return "dispatch"
        # Strict mode: peers outside the optional allowlist are never
        # coalesced — their messages pass through one-by-one and the core
        # gate decides per file ("unauthorized is never buffered", v2.0.1).
        # Checked BEFORE the peer's state materializes: an unlisted peer
        # leaves NO entry in the digest state at all.
        allow = self.allowlist
        if allow and peer.strip() not in allow:
            return "dispatch"
        st = self.state(peer)
        now = time.time()
        prev_ts = float(st.get("last_inbound_ts", 0.0) or 0.0)
        entry = {"ts": now, "sender": sender, "text": text, "id": msg_id}
        buffer = st.setdefault("buffer", [])
        recent = self._recent()

        # A request id that rode a flushed bundle is suppressed: its
        # content already reached the core inside the bundle file — a
        # standalone retry would deliver it twice (a request id never
        # collides with the bundle id in the core's dedupe ledger).
        if msg_id and msg_id in self._bundled():
            return "buffer"
        # A stable request id seen before must never double-count.
        if msg_id and (msg_id in recent or any(e.get("id") == msg_id for e in buffer)):
            if st.get("state") == "digesting" and any(
                    e.get("id") == msg_id for e in buffer):
                # the request still rides the open window — evaluate the
                # flush and coalesce the retry alongside it
                self._maybe_flush_entry(peer, st, now)
                return "buffer"
            # Known but NOT buffered: its original single/bundle write may
            # have failed — re-dispatch instead of acknowledging into
            # nothing (at-least-once wins over dedupe politeness).
            return "dispatch"

        st["last_msg_ts"] = now
        st["last_inbound_ts"] = now
        if st.get("state") != "digesting":
            open_window = (now - prev_ts) <= self.serie_gap
            if open_window:
                st["state"] = "digesting"
                buffer.append(entry)
                st["digest_until"] = now + self.digest_window
                if not self._save():
                    # The window never persisted — do not acknowledge a
                    # state a restart will lose: deliver this request as
                    # its own row and drop the in-memory entry so a later
                    # flush cannot replay it (at-least-once wins).
                    buffer.pop()
                    st["state"] = "active"
                    logger.warning(
                        "a2a digest: state save failed — dispatching %r standalone",
                        msg_id or "<no id>")
                    return "dispatch"
                # Persisted — the idempotency ring rides the same payload,
                # so remembering only after a SUCCESSFUL save keeps memory
                # and disk consistent on the failure path.
                self._remember(msg_id, recent)
                # Immediate flush at the burst cap: the window-opening
                # entry counts too (the cap means flush at N); the
                # post-flush cooldown defers it, as on the digesting path.
                burst = self.burst_cap
                if (burst and len(buffer) >= burst
                        and now >= float(st.get("cooldown_until", 0.0) or 0.0)):
                    if self._flush_peer(peer, st, now, len(buffer)) is None:
                        # publish blocked (ledger write failed) — nothing
                        # went out; the entry reports as still buffered
                        return "buffer"
                    return "flush"
                return "buffer"
            st["state"] = "active"
            self._remember(msg_id, recent)
            if not self._save():
                # Delivery is unaffected (the wrapper writes the row
                # regardless) — flag the divergence: id ring and timestamps
                # stay in memory until the next successful save.
                logger.warning(
                    "a2a digest: state save failed on dispatch — state may diverge from disk")
            return "dispatch"
        # digesting: window/burst decide the flush; cooldown defers it.
        buffer.append(entry)
        if not self._save():
            # Same fail-safe as on the open path: never acknowledge an
            # entry whose persistence failed.
            buffer.pop()
            logger.warning(
                "a2a digest: state save failed — dispatching %r standalone",
                msg_id or "<no id>")
            return "dispatch"
        self._remember(msg_id, recent)
        flushed = self._maybe_flush_entry(peer, st, now)
        return "flush" if flushed else "buffer"

    def _remember(self, msg_id: str, recent: list) -> None:
        """Record a processed message id in the bounded idempotency ring."""
        if msg_id:
            recent.append(msg_id)
            del recent[:-RECENT_IDS_LIMIT]

    def _bundled(self) -> list:
        """Disposition ring: request ids whose content was already flushed
        inside a bundle (lazy-loaded alongside the state)."""
        if self._bundled_ids is None:
            self._all_states()
        return self._bundled_ids

    def _remember_bundled(self, buffer: list) -> None:
        """Record the request ids present in a flushed bundle so an ack
        retry of any of them can never re-dispatch standalone."""
        ids = [str(e.get("id") or "").strip() for e in buffer if e.get("id")]
        if not ids:
            return
        ring = self._bundled()
        ring.extend(ids)
        del ring[:-RECENT_IDS_LIMIT]
        self._mark_tombstone_recovered(ids)

    def _mark_tombstone_recovered(self, ids: list) -> None:
        """Persist recovery progress INSIDE the legacy tombstone: the
        disposition ring is bounded (256) and re-shuffles on longer
        recoveries; entries confirmed as re-written must stay marked or a
        300-entry recovery never finishes. Corrupt tombstones stay
        untouched (they are data, not an empty list)."""
        if not ids or self._bridge_dir is None:
            return
        tomb = (self._bridge_dir / LEGACY_CORE_PENDING_FILE_NAME).with_name(
            LEGACY_CORE_PENDING_FILE_NAME + ".recovered")
        parsed = self._parse_pending_file(tomb) if tomb.exists() else None
        if not parsed:
            return  # absent or corrupt: nothing durable to advance
        bundles, rec = parsed
        bundle_ids = {_entry_recovery_id(b) for b in bundles}
        new = [i for i in ids if i and i in bundle_ids and i not in rec]
        if not new:
            return
        rec.extend(new)
        try:
            write_private(tomb, json.dumps(
                {"bundles": bundles, "recovered": rec}, ensure_ascii=False))
        except OSError as e:
            logger.warning(
                "a2a digest: tombstone progress write failed (%s) — "
                "keeps the older progress, take retries", e)

    def _maybe_flush_entry(self, peer: str, st: dict, now: float) -> bool:
        """Flush-on-entry evaluation for an open window (cooldown defers).
        Returns True when a bundle file was written."""
        buffer = st.get("buffer") or []
        cooldown_ok = now >= float(st.get("cooldown_until", 0.0) or 0.0)
        window_due = now >= float(st.get("digest_until", 0.0) or 0.0)
        burst = self.burst_cap
        burst_due = bool(burst) and len(buffer) >= burst
        if cooldown_ok and (window_due or burst_due) and buffer:
            if self._flush_peer(peer, st, now, len(buffer)) is None:
                return False  # publish blocked — entries stay queued
            return True
        self._save()
        return False

    def _flush_peer(self, peer: str, st: dict, now: float, n: int) -> str:
        """Render the buffer and emit it crash-safe in THIS order:
        1. persist the emission record (peer, deterministic bundle id,
           entries, chat type) in the ledger,
        2. write the bundle inbox file (deterministic id — an identical
           replay collapses in the core's dedupe ledger),
        3. persist the bundled request ids + the state reset.
        A crash in steps 2 or 3 leaves a stale digesting state whose
        reloaded buffer must never get re-embedded under a NEW id — the
        emissions reconciliation (on the next note/flush) re-writes the
        bundle from the ledger entry and clears exactly those entries.
        A crash in step 1 (before the record) is the pre-ledger world: the
        identical-buffer replay path still dedupes by the unchanged id.
        Returns the bundle text."""
        buffer = st.get("buffer") or []
        text = _render_bundle_text(buffer, peer)
        basis = _bundle_id_basis(buffer)
        bundle_id = _bundle_id(peer, text, basis)
        chat_type = str(st.get("chat_type") or "direct")
        try:
            self._record_emission(peer, buffer, bundle_id, chat_type)
        except OSError as e:
            # Publish-abort: a bundle without its recovery record would
            # reopen the redelivery window this ledger exists to close.
            logger.warning(
                "a2a digest: emissions ledger write failed (%s) — flush "
                "aborted before publishing; %d entries stay queued", e, n)
            return None
        self._write_bundle_file(peer, text, n, msg_id=bundle_id, chat_type=chat_type)
        self._remember_bundled(buffer)
        st["buffer"] = []
        st["state"] = "active"
        st["cooldown_until"] = now + self.cooldown
        if not self._save():
            self._stale_resets.add(peer)  # disk still holds the emitted buffer
        return text

    def _write_bundle_file(
        self, peer: str, text: str, n: int,
        *, msg_id: Optional[str] = None, extra_meta: Optional[dict] = None,
        basis: str = "", chat_type: str = "direct",
    ) -> Path:
        """Write the bundle as ONE ordinary inbox JSON (the core receives it
        on the generic path; the a2a-service manifest shaping keeps
        reply_expected=False for the whole bridge). The deterministic
        bundle id doubles as the ``metadata.dedupe_key``: the core
        records it at ingest and drops a redelivered copy as
        ``dedupe_key_seen`` — at-least-once without duplicate turns; the
        id derives from the buffered composition (request ids + full
        timestamps) beyond the displayed minute resolution, so identical
        displayed text never collapses two distinct series."""
        msg_id = msg_id or _bundle_id(peer, text, basis)
        msg = {
            "id": msg_id,
            "type": "message",
            "sender": peer,
            "text": text,
            "chat": {"id": peer, "type": chat_type, "name": peer},
            "attachments": [],
            "reply_to": None,
            "metadata": {
                "a2a_digest": True, "a2a_digest_count": n,
                "dedupe_key": msg_id,
            },
        }
        if extra_meta:
            msg["metadata"].update(extra_meta)
        inbox_dir = (self._bridge_dir or Path()) / "inbox" / self._bridge
        path = write_inbox_private(self._bridge, msg, inbox_dir=inbox_dir)
        logger.info("a2a digest: bundle %s written (%d msgs) for peer %s",
                    path.name, n, peer)
        return path

    def write_legacy_bundle(self, entry: dict) -> Optional[Path]:
        """Re-write one recovered legacy pending-bundle entry (pre-P3 core
        crash-safe outbox) as a bundle inbox file. The id derives from the
        entry id (or the bundle text when id-less) so a re-delivery of an
        already-dispatched bundle collides with the core's ledger/dedupe —
        at-least-once recovery without duplicate turns. Returns ``None``
        for entries without peer or text."""
        peer = str(entry.get("peer") or "").strip()
        text = str(entry.get("text") or "").strip()
        if not (peer and text):
            return None
        entry_bridge = str(entry.get("bridge") or "").strip()
        if entry_bridge and entry_bridge != self._bridge:
            logger.warning(
                "a2a digest: recovered pending bundle for foreign bridge %r — skipped "
                "(rewriting it here would change its session and qualified sender; "
                "the owning engine handles it)", entry_bridge)
            return None
        entry_id = str(entry.get("id") or "").strip()
        msg_id = f"a2a_digest_recovered_{entry_id}" if entry_id else _bundle_id(peer, text)
        chat_type = str(entry.get("chat_type") or "").strip() or "direct"
        lines = max(0, len(text.splitlines()) - 1)  # header line + N entries
        path = self._write_bundle_file(
            peer, text, lines or 1, msg_id=msg_id, chat_type=chat_type,
            extra_meta={"a2a_digest_recovered": True},
        )
        if path is not None:
            # disposition: this entry is confirmed re-written — take()
            # never returns it again. Id-less entries stamp their
            # deterministic synthetic identity (the one the take filter
            # computes), so they complete recovery too.
            self._remember_bundled([{"id": _entry_recovery_id(entry)}])
        return path

    # ── emissions ledger (crash recovery for the emit/flush window) ──

    def _emissions_path(self) -> Path:
        """Ledger path, namespaced under the same bridge rules as the
        state file."""
        base = (self._bridge_dir or Path()) / STATE_DIR_NAME
        if self._bridge == "a2a":
            return base / EMISSIONS_FILE_NAME
        return base / f"{self._bridge}_{EMISSIONS_FILE_NAME}"

    @staticmethod
    def _read_emission_records(path: Path) -> list:
        try:
            raw = path.read_text("utf-8")
        except FileNotFoundError:
            return []                 # no ledger yet — a fresh engine
        except (OSError, UnicodeDecodeError) as e:
            raise OSError(f"emissions ledger unreadable — refuse to overwrite ({e})")
        try:
            parsed = json.loads(raw)
        except (json.JSONDecodeError, ValueError) as e:
            # Fail-Closed: a corrupt ledger cannot be overwritten by guessing —
            # unresolved records would be lost. Raising aborts publishing until
            # the file is repaired.
            raise OSError(f"emissions ledger corrupt — refuse to overwrite ({e})")
        records = parsed.get("records") if isinstance(parsed, dict) else parsed
        if not isinstance(records, list) or any(
                not isinstance(r, dict) for r in records):
            # Valid JSON with a wrong schema (dict "records", null, stray
            # scalar entries…) is corrupt, not filterable — filtering would
            # silently shrink the ledger and the next append overwrites it.
            raise OSError("emissions ledger schema mismatch — refuse to overwrite")
        for r in records:
            # Full required-field validation (round-9 review): the recovery
            # needs peer/ts/entries (+ typed entries) — a record missing
            # them never matches a state and would be silently retired as
            # obsolete at reconcile, losing its content.
            peer = r.get("peer")
            ts = r.get("ts")
            entries = r.get("entries")
            if (not isinstance(peer, str) or not peer.strip()
                    or not isinstance(ts, (int, float))
                    or not isinstance(entries, list)):
                raise OSError(
                    "emissions record schema mismatch — refuse to overwrite")
            for e in entries:
                if (not isinstance(e, dict)
                        or not isinstance(e.get("text"), str)
                        or not e.get("text")
                        or not isinstance(e.get("sender"), str)
                        or not isinstance(e.get("ts"), (int, float))):
                    raise OSError(
                        "emissions entry schema mismatch — refuse to overwrite")
        return records

    def _read_emissions(self) -> list:
        if self._bridge_dir is None:
            return []
        return self._read_emission_records(self._emissions_path())

    def _write_emissions(self, records: list) -> None:
        """Persist the ledger; raises OSError so callers can decide whether
        publishing may proceed without a recovery record (it must not)."""
        self._emissions_path().parent.mkdir(parents=True, exist_ok=True)
        write_private(
            self._emissions_path(),
            json.dumps({"records": records[-EMISSIONS_LIMIT:]}, ensure_ascii=False))

    def _record_emission(self, peer: str, entries: list, bundle_id: str, chat_type: str) -> None:
        """Persist a record BEFORE the bundle file exists: a crash later
        leaves a recoverable trace (deterministic re-write on reconcile).
        The cap is a backstop, not a trim of unresolved records — with the
        ledger full, publishing stops (OSError → flush abort) until
        reconciliation frees space; entries would otherwise be lost by the
        oldest-first trim while still unaccounted."""
        records = self._read_emissions()
        if len(records) >= EMISSIONS_LIMIT:
            raise OSError("emissions ledger full — unresolved records would be trimmed")
        records.append({
            "peer": peer, "bundle_id": bundle_id, "chat_type": chat_type,
            "ts": time.time(), "entries": [dict(e) for e in entries],
        })
        self._write_emissions(records)

    def _reconcile_emissions(self) -> None:
        """Fold emitted-but-not-yet-accounted bundles back into the state.

        Per record: the bundle is re-written from the ledger entries with
        its deterministic id (at-least-once — a replay of an already
        consumed copy collapses in the core's dedupe ledger), the stale
        buffer prefix is cleared, and the record retires. A record whose
        entries never match the reloaded buffer is obsolete (a later reset
        survived) and retires as well."""
        if self._bridge_dir is None:
            return set(), set()
        try:
            records = self._read_emissions()
        except OSError as e:
            # The ledger cannot be read → no recovery decisions on guesswork:
            # nothing retires and publishing stays blocked (record writes
            # fail-closed as well) until the ledger is repaired.
            logger.warning(
                "a2a digest: emissions ledger unreadable (%s) — fail-closed, "
                "publishing blocked until repaired", e)
            return set(), set()
        if not records:
            return set(), set()
        states = self._all_states()
        remaining: list = []
        changed = False
        trimmed: list = []
        for rec in sorted(records, key=lambda r: float(r.get("ts") or 0.0)):
            peer = str(rec.get("peer") or "")
            entries = [e for e in (rec.get("entries") or []) if isinstance(e, dict)]
            if peer and peer in self._stale_resets:
                # the emitted buffer is still un-persisted on disk: retry the
                # reset persist on this periodic pass — once it lands the
                # record retires below without waiting for new traffic
                self._save()
                if peer in self._stale_resets:  # still failing
                    remaining.append(rec)
                    continue
            st = states.get(peer)
            buffer = (st.get("buffer") or []) if isinstance(st, dict) else []
            if not entries or len(buffer) < len(entries) or any(
                    _entry_sig(a) != _entry_sig(b)
                    for a, b in zip(buffer[:len(entries)], entries)):
                continue  # obsolete → retire: the state moved past the emitted set
            try:
                self._write_bundle_file(
                    peer, _render_bundle_text(entries, peer), len(entries),
                    msg_id=str(rec.get("bundle_id") or ""),
                    chat_type=str(rec.get("chat_type") or "direct"),
                )
            except OSError as e:
                remaining.append(rec)  # retried on the next pass
                logger.warning(
                    "a2a digest: recovery re-write failed (%s) — record kept", e)
                continue
            # disposition first: the recovered request ids never
            # re-dispatch standalone (even when the reset persist later
            # fails, their content already went out in this bundle)
            self._remember_bundled(entries)
            del buffer[:len(entries)]
            trimmed.append((peer, list(entries)))
            changed = True
            logger.info(
                "a2a digest: reconciled emitted bundle %s for peer %s (%d entries)",
                rec.get("bundle_id"), peer, len(entries))
        # Retire only after the reconciled state persisted — and roll back
        # the RAM trims when the persist fails so a second pass re-matches
        # the records instead of retiring them (RAM == disk discipline).
        saved_ok = True
        if changed:
            saved_ok = self._save()
            if not saved_ok:
                for peer, entries in trimmed:
                    st = states.get(peer)
                    if isinstance(st, dict):
                        st.setdefault("buffer", [])[:0] = list(entries)
        if saved_ok:
            try:
                self._write_emissions(remaining)
            except OSError as e:
                logger.warning(
                    "a2a digest: ledger rewrite failed (%s) — stale records "
                    "stay on disk and reconcile again", e)
        else:
            # nothing retires: every record (and only these) blocks its peer
            remaining = list(records)
            logger.warning(
                "a2a digest: reconciled persist failed — ledger records kept "
                "for recovery")
        blocked = {str(r.get("peer") or "") for r in remaining if r.get("peer")}
        queued = {
            str(e.get("id") or "")
            for r in remaining for e in (r.get("entries") or [])
            if isinstance(e, dict) and e.get("id")
        }
        return blocked, queued

    # ── timer side ────────────────────────────────────────────────────

    def flush_due(self) -> dict:
        """Flush every open window whose deadline elapsed (cooldown defers).
        Returns ``{peer: bundle_text}`` for the bundles written this pass."""
        written: dict = {}
        now = time.time()
        blocked, _queued = self._reconcile_emissions()
        states = self._all_states()
        for peer, st in list(states.items()):
            if peer.startswith("_") or not isinstance(st, dict):
                continue
            if peer in blocked or st.get("state") != "digesting":
                continue
            if now < float(st.get("cooldown_until", 0.0) or 0.0):
                continue
            if now < float(st.get("digest_until", 0.0) or 0.0):
                continue
            if not st.get("buffer"):
                st["state"] = "active"
                self._save()
                continue
            text = self._flush_peer(peer, st, now, len(st["buffer"]))
            if text is not None:
                written[peer] = text  # aborted flushes stay queued
        return written

    # ── legacy pending-bundles recovery (pre-P3 core crash outbox) ───

    def take_legacy_pending(self) -> list:
        """Recover undelivered bundles from the pre-P3 core's pending
        outbox (``a2a_pending_bundles.json``). The main file is renamed
        ``*.recovered`` on take (the pre-P3 core only reads it at connect,
        so a rename during the deploy window hands recovery to THIS
        engine); entries are returned for the wrapper to re-write as
        bundle inbox files with stable ids (at-least-once).

        Restart-safe: the renamed tombstone is re-read on every take, so
        a crash between the rename and the re-writes strands nothing;
        entries whose re-write was confirmed (their entry id rides the
        disposition ring) are filtered out, and the tombstone is retired
        once every entry was confirmed."""
        if self._bridge_dir is None:
            return []
        main = self._bridge_dir / LEGACY_CORE_PENDING_FILE_NAME
        tomb = main.with_name(LEGACY_CORE_PENDING_FILE_NAME + ".recovered")
        if not main.exists() and not tomb.exists():
            return []
        bundles: list = []
        tomb_recovered: set = set()
        corrupt_sources: list = []
        if main.exists():
            parsed = self._parse_pending_file(main)
            if parsed is None:
                corrupt_sources.append(main)
            else:
                bundles.extend(parsed[0])
        if tomb.exists():
            parsed = self._parse_pending_file(tomb)
            if parsed is None:
                corrupt_sources.append(tomb)
            else:
                bundles.extend(parsed[0])
                tomb_recovered.update(parsed[1])
        # a partial prior hand-over can duplicate an entry across both files
        seen: set = set()
        merged: list = []
        for b in bundles:
            bid = str(b.get("id") or "").strip()
            if bid and bid in seen:
                continue
            if bid:
                seen.add(bid)
            merged.append(b)
        # confirmed re-writes never come back: the disposition ring AND the
        # tombstone's durable "recovered" progress both count as confirmed.
        # Entries WITHOUT an id get the same deterministic identity the
        # re-write mints (hash of peer+text) — legacy id-less rows progress
        # instead of being re-offered forever.
        unconfirmed = [
            b for b in merged
            if not (_entry_recovery_id(b)
                    and (_entry_recovery_id(b) in self._bundled()
                         or _entry_recovery_id(b) in tomb_recovered))
        ]
        if corrupt_sources:
            # Fail-safe ordering: NEVER merge/rename/unlink while a corrupt
            # source sits in play — the merge would overwrite the corrupt
            # tombstone and unlink its main, destroying unknown data that
            # the log above promises to keep. The main entries re-offer on
            # the next take (the core's dedupe collapses the retry).
            return unconfirmed
        if main.exists():
            if tomb.exists():
                # Persist the MERGED set under the tombstone BEFORE retiring
                # the main file — a rename over the tombstone would destroy
                # entries that only exist there (a crash between the merge
                # and the re-writes would permanently lose them). Sources
                # stay untouched on failure; the next take retries.
                try:
                    tomb.parent.mkdir(parents=True, exist_ok=True)
                    write_private(tomb, json.dumps(
                        {"bundles": merged,
                         # carried over: durable recovery progress must
                         # survive the merge (a reset would re-deliver the
                         # already-confirmed entries)
                         "recovered": sorted(tomb_recovered)},
                        ensure_ascii=False))
                    main.unlink()
                except OSError as e:
                    logger.warning(
                        "a2a digest: tombstone merge failed (%s) — sources "
                        "kept, take retries on the next pass", e)
                    return unconfirmed
            else:
                try:
                    main.rename(tomb)
                except OSError as e:
                    logger.warning("a2a digest: legacy pending rename failed: %s", e)
                    return []
        if corrupt_sources:
            logger.warning(
                "a2a digest: pending recovery skipped corrupt sources (%s) — "
                "kept on disk unchanged, never retired", corrupt_sources)
        if bundles:
            logger.info(
                "a2a digest: pending-bundle recovery: %d entries (%d unconfirmed)",
                len(merged), len(unconfirmed),
            )
        if (not unconfirmed and not main.exists() and tomb.exists()
                and not corrupt_sources):
            # every recovered entry was re-written and confirmed → retire;
            # a corrupt tombstone NEVER retires (it holds unknown data)
            try:
                tomb.unlink()
                logger.info("a2a digest: pending-bundle recovery retired")
            except OSError as e:
                logger.warning("a2a digest: recovery retire failed: %s", e)
        return unconfirmed

    @staticmethod
    def _parse_pending_file(path: Path) -> Optional[tuple]:
        """Parse one pending-bundles file (dict-with-bundles or bare list).

        Returns ``(bundles, recovered_ids)`` on success, ``None`` when the
        file is unreadable, corrupt or schema-wrong — a CORRUPT source is
        data (fail-safe): callers keep it on disk untouched and never
        retire it. Only an ABSENT file parses as empty."""
        try:
            raw = path.read_text("utf-8")
        except FileNotFoundError:
            return ([], [])
        except (OSError, UnicodeDecodeError) as e:
            logger.warning(
                "a2a digest: pending file unreadable (%s) — kept unchanged", e)
            return None
        try:
            parsed = json.loads(raw)
        except (json.JSONDecodeError, ValueError) as e:
            logger.warning(
                "a2a digest: pending bundles unreadable (%s) — kept "
                "unchanged", e
            )
            return None
        if isinstance(parsed, dict) and isinstance(parsed.get("bundles"), list):
            bundles = parsed["bundles"]
            if any(not isinstance(b, dict) for b in bundles):
                # A non-dict in the bundles list is CORRUPT data, not a
                # filterable entry — dropping it would retire real content.
                logger.warning(
                    "a2a digest: pending file bundles schema mismatch — "
                    "kept unchanged")
                return None
            rec = parsed.get("recovered")
            if rec is None:
                rec = []  # legacy tombstone without the field
            if not isinstance(rec, list) or any(
                    not isinstance(x, str) for x in rec):
                logger.warning(
                    "a2a digest: pending file progress schema mismatch — "
                    "kept unchanged")
                return None
            return bundles, rec
        if isinstance(parsed, list):
            if any(not isinstance(b, dict) for b in parsed):
                logger.warning(
                    "a2a digest: pending file bundles schema mismatch — "
                    "kept unchanged")
                return None
            return parsed, []
        logger.warning("a2a digest: pending file schema mismatch — kept unchanged")
        return None
