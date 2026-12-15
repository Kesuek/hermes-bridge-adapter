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
0600). The load is schema-strict (W3): a MISSING file is a fresh engine,
while a present file that does not parse or violates the E1 schema is
kept byte-for-byte and blocks every persist — a corrupt state holds the
only copy of the buffered entries, so a tolerant ``{}`` fallback would
destroy it. The state carries BOTH timestamp keys (``last_msg_ts`` +
``last_inbound_ts``, mirrored — the versionless schema extension the
core machine established) plus a bounded ``_recent_ids`` ring so an
ack-retry of a request whose message was already dispatched or buffered
stays idempotent (stable request ids).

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
:meth:`A2aDigest.take_legacy_pending`: the outbox is absorbed into the
``*.recovered`` tombstone in one atomic write (each entry stamped with its
durable recovery identity and BOTH sources' progress carried over) and only
then unlinked, so a crash at any point converges on the next take; entries
are returned for the wrapper to re-write as bundle inbox files (at-least-once,
deterministic ids). Retirement is proof-based: only the tombstone's durable
``recovered`` list confirms an entry, so a failed progress write re-offers the
entry instead of pretending it was recovered, and nothing is ever stamped
while a corrupt source or a changed main head blocks the merge.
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

# Recovery identities. ``a2a_digest_`` prefixes both the live bundle id and
# the DEPRECATED single-hash progress id of the pre-revision re-write; the
# synthetic per-entry id carries its source scope and 1-based file ordinal.
LEGACY_PROGRESS_PREFIX = "a2a_digest_"
SYN_ID_PREFIX = "syn"
MAIN_SCOPE = "main"
TOMB_SCOPE = "tomb"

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
    return f"{LEGACY_PROGRESS_PREFIX}{digest[:12]}"


def _is_number(value) -> bool:
    """A JSON number (``bool`` is one to Python but not to the schema)."""
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _peer_state_ok(st: dict) -> bool:
    """Nested E1 peer-state schema: the fields the engine reads and writes.

    Validated at any depth (W3): a mangled-but-parseable state must block
    instead of being silently replaced by a fresh shape on the next persist.
    Required fields are REQUIRED (never validated only when present): the
    machine state dict (state, buffer + both numeric ts ledger keys and the
    window/cooldown bounds) and every buffer entry's ``ts``/``sender``/``text``.
    """
    if st.get("state") not in ("active", "digesting"):
        # the A2A machine uses exactly these two states (the
        # ``_fresh_peer_state`` writer set); any other string — ``broken``
        # included — is a schema violation, never a state the machine
        # could ever leave
        return False
    for key in ("last_msg_ts", "last_inbound_ts", "digest_until",
                "cooldown_until"):
        if not _is_number(st.get(key)):
            return False
    if not isinstance(st.get("buffer"), list):
        return False
    for entry in st["buffer"]:
        if not isinstance(entry, dict):
            return False
        if not _is_number(entry.get("ts")):
            return False
        if not isinstance(entry.get("sender"), str):
            return False
        if not isinstance(entry.get("text"), str):
            return False
        if entry.get("id") is not None and not isinstance(entry["id"], str):
            return False
    return True


def _legacy_progress_id(peer, text) -> str:
    """The DEPRECATED single-hash recovery identity, computed exactly as the
    stock re-write computed it: ``a2a_digest_`` plus the first 12 hex
    characters of SHA-256 over the UTF-8 bytes of ``peer|text|`` — the
    trailing separator is always part of the hashed string — with both
    fields run through ``str(...).strip()`` first. A stripped-empty peer or
    text derives NO id (the stock identity is undefined there), so such an
    entry can never match old progress and stays unconfirmed."""
    peer = str(peer or "").strip()
    text = str(text or "").strip()
    if not peer or not text:
        return ""
    digest = hashlib.sha256(f"{peer}|{text}|".encode("utf-8")).hexdigest()
    return f"{LEGACY_PROGRESS_PREFIX}{digest[:12]}"


def _syn_identity(scope: str, ordinal: int, entry: dict) -> str:
    """Per-entry synthetic recovery id for a legacy entry that carries none:
    ``syn:<ordinal>:<sha256(scope|peer|text)[:16]>``. ``ordinal`` is the
    entry's 1-based position in its SOURCE file, whose order is frozen (the
    engine never rewrites a source), so the id survives every restart — two
    id-less twins at different ordinals are two occurrences, not one."""
    payload = (f"{scope}|{str(entry.get('peer') or '')}"
               f"|{str(entry.get('text') or '')}")
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]
    return f"{SYN_ID_PREFIX}:{ordinal}:{digest}"


def _entry_identity(entry: dict, scope: str, ordinal: int) -> str:
    """Recovery identity of one stored bundle: its explicit id (which an
    earlier merge may have stamped) or the synthetic per-entry id."""
    explicit = str(entry.get("id") or "").strip()
    return explicit or _syn_identity(scope, ordinal, entry)


def _syn_stamp_parts(identity) -> Optional[tuple]:
    """``(ordinal, hash)`` of our synthetic identity form, else ``None``."""
    parts = str(identity).split(":")
    if (len(parts) != 3 or parts[0] != SYN_ID_PREFIX
            or not parts[1].isdigit()):
        return None
    return int(parts[1]), parts[2]


def _syn_identity_consistent(identity: str, entry: dict, *,
                             ordinal: Optional[int] = None,
                             scope: Optional[str] = None) -> bool:
    """A stamped synthetic id must describe its entry's content in the
    entry's SOURCE FILE (I3): the hash covers the source scope and the
    ordinal is the entry's frozen 1-based position in that file. An entry
    edited in place, a stamp whose scope does not match the file, or two
    entries collapsed onto one ordinal make the source corrupt (W3) — the
    engine blocks recovery instead of shipping changed data or collapsing
    two occurrences into one delivery.

    Without a ``scope`` only the hash/content relation is checked (the
    legacy helper call shape)."""
    parts = _syn_stamp_parts(identity)
    if parts is None:
        return True  # not one of our synthetic ids
    stored_ordinal, stored_hash = parts
    matching = [s for s in (MAIN_SCOPE, TOMB_SCOPE)
                if stored_hash == _syn_identity(s, 0, entry).rsplit(":", 1)[1]]
    if not matching:
        return False
    if scope is None:
        return True
    if scope == MAIN_SCOPE:
        # main is never rewritten by the engine: a main entry's stamp must
        # be main-scope and its ordinal must equal its main-file position.
        return (MAIN_SCOPE in matching and ordinal is not None
                and stored_ordinal == ordinal)
    # tombstone file: tomb-scope stamps are positional; entries absorbed
    # from main keep their main ordinal (uniqueness + head bound checked
    # by the caller).
    if TOMB_SCOPE in matching and ordinal is not None and stored_ordinal == ordinal:
        return True
    return MAIN_SCOPE in matching and stored_ordinal >= 1


def _entry_recovery_id(entry: dict) -> str:
    """Recovery identity carried by an entry dict the wrapper hands back:
    its explicit id, else the DEPRECATED single content hash (a bare entry
    that never went through a merge has no scope/ordinal to stamp against)."""
    entry_id = str(entry.get("id") or "").strip()
    if entry_id:
        return entry_id
    return _legacy_progress_id(entry.get("peer"), entry.get("text"))


def _head_digest(entries: list) -> str:
    """sha256 over the canonical serialization of the absorbed main prefix:
    the E7 head record. Stable across restarts because the file order and
    the entry bytes are frozen (the engine never writes main)."""
    canonical = json.dumps(entries, sort_keys=True, ensure_ascii=False,
                           separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


_FILE_SAFE_CHARS = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_.")
_FILE_ESCAPE = "~"
_RECOVERED_PREFIX = f"{LEGACY_PROGRESS_PREFIX}recovered_"
# NAME_MAX (255 bytes) minus the recovered prefix, ".json", and
# write_private's tmp suffix (".<32 hex>.tmp" = 37 bytes) — the stem budget.
_MAX_STEM_CHARS = 255 - len(_RECOVERED_PREFIX) - len(".json") - 37
_HASH_ESCAPE = "~h"


def _legacy_file_safe(value: str) -> str:
    """The pre-revision LOSSY stem mapping (unsafe char → ``_``). Kept ONLY
    to recognise files an earlier run wrote before the upgrade: their ids
    are adopted instead of re-publishing the same occurrence under a new
    id (spec §10 row 8). Never use it for new writes — it collapses legal
    ids (``a:b``/``a_b``) onto one file."""
    return "".join(c if (c.isalnum() or c in "-_.") else "_" for c in value)


def _file_safe(value: str) -> str:
    """Filesystem-safe, INJECTIVE and BOUNDED form of an identity for an
    inbox file name. A synthetic identity carries colons
    (``syn:<ordinal>:<hash>``) and a legacy id may carry any character, so
    the stem cannot be the raw identity.

    A lossy mapping (every unsafe character → ``_``) made ``a:b`` and ``a_b``
    share one stem, one inbox file and one core id: the second recovery
    silently replaced the first and both entries counted as delivered. The
    mapping therefore distinguishes identities exactly:

    * an identity made only of ``[A-Za-z0-9._-]`` keeps its historical stem —
      compatibility with every file an earlier run wrote under this scheme
      (as long as the name stays within the filesystem limit);
    * anything else is UTF-8 percent-escaped behind a leading ``~``. The
      historical mapping could never produce a leading ``~`` (it rewrote
      ``~`` to ``_``), so the escaped namespace is disjoint from the legacy
      one, and two escaped values are equal exactly when their inputs are;
    * when the escaped form would exceed the recovered-name budget
      (percent-escaping a long unicode id grows every 1-character 2-byte
      code point into six ASCII characters and overflowed NAME_MAX including
      the tmp suffix → errno 36, blocking recovery), the stem falls back to
      ``~h<sha256(value)>`` — bounded (66 chars) and collision-safe.
      The hash namespace is disjoint from the escape namespace (an escaped
      stem always contains ``%``, the hash stem does not).

    The payload id and the file stem stay ONE value (I5), so the core's
    dedupe ledger always sees the same stable id for the same identity.

    Compatibility note: a pre-revision run wrote an entry's identity under
    its lossy stem. :meth:`A2aDigest._recovered_message_id` adopts that
    existing id when its file is still present, so a failed progress write
    across the upgrade re-publishes under the SAME id (spec §10 row 8);
    only an id with no pre-upgrade file gets the new stem.
    """
    value = str(value or "")
    if (value and len(value) <= _MAX_STEM_CHARS
            and all(c in _FILE_SAFE_CHARS for c in value)):
        return value
    out = [_FILE_ESCAPE]
    for char in value:
        if char in _FILE_SAFE_CHARS:
            out.append(char)
        else:
            out.extend(f"%{byte:02x}" for byte in char.encode("utf-8"))
    escaped = "".join(out)
    if len(escaped) <= _MAX_STEM_CHARS:
        return escaped
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()
    return f"{_HASH_ESCAPE}{digest}"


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
        self._state_unreadable = False  # corrupt E1: bytes kept, no persist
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

        Only a MISSING file reads as empty (W3). A present file that does not
        parse or violates the E1 schema is DATA, not a fresh start: the engine
        flags the state unreadable, keeps every byte and refuses each later
        persist, so the tolerant ``{}`` fallback can never overwrite the only
        copy of the engine's buffers. On first load with only a legacy pre-P3
        core state file present, adopt its per-peer entries (in-flight buffers
        survive the hand-over; the legacy file itself is left untouched —
        read-only adoption).
        """
        data: dict = {}
        legacy_adopted = False
        if self._state_path is not None:
            present, data, valid = self._read_state_doc(self._state_path)
            if present and not valid:
                self._state_unreadable = True
                logger.warning(
                    "a2a digest: state file %s is unreadable or schema-wrong — "
                    "kept unchanged, nothing is persisted until it is repaired",
                    self._state_path)
                return {}
            if not present or not data:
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

    @staticmethod
    def _read_state_doc(path: Path) -> tuple:
        """Read E1 fail-closed: ``(present, data, valid)``.

        A missing file is ``(False, {}, True)`` — the fresh-engine case. An
        unreadable file, invalid JSON or any schema violation is
        ``(True, {}, False)``: the caller keeps the bytes and refuses to
        write. Nested validation is what turns a truncated-but-parseable or
        hand-mangled state into a block instead of a fresh start.
        """
        try:
            raw = path.read_text("utf-8")
        except FileNotFoundError:
            return False, {}, True
        except (OSError, UnicodeDecodeError) as e:
            logger.warning("a2a digest: state file unreadable (%s)", e)
            return True, {}, False
        try:
            parsed = json.loads(raw)
        except (json.JSONDecodeError, ValueError) as e:
            logger.warning("a2a digest: state file corrupt (%s)", e)
            return True, {}, False
        if not isinstance(parsed, dict):
            logger.warning("a2a digest: state file schema mismatch — kept unchanged")
            return True, {}, False
        for key, value in parsed.items():
            if key in ("_recent_ids", "_bundled_ids"):
                # both rings persist beside the peers and must stay string lists
                if (not isinstance(value, list)
                        or any(not isinstance(x, str) for x in value)):
                    logger.warning(
                        "a2a digest: state ring schema mismatch — kept unchanged")
                    return True, {}, False
                continue
            # every other key is a peer state (a peer id may collide with the
            # reserved underscore shape: the engine already never flushes such
            # a peer, but its state is still engine_thread_state, not junk)
            if not isinstance(value, dict) or not _peer_state_ok(value):
                logger.warning(
                    "a2a digest: state peer schema mismatch — kept unchanged")
                return True, {}, False
        return True, parsed, True

    def _save(self) -> bool:
        """Persist the state; ``False`` on failure — callers fail safe
        (an unpersisted buffered entry is never acknowledged)."""
        if self._state_path is None:
            return True
        states = self._all_states()
        if self._state_unreadable:
            # W3: the file on disk is the only copy of data this engine could
            # not parse — nothing is written over it, not even a fresh state.
            # (The flag is set by the load above, hence the check after it.)
            logger.warning(
                "a2a digest: state file is corrupt/unreadable — refusing to "
                "overwrite it (repair the file, then restart)")
            return False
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
        retry of any of them can never re-dispatch standalone.

        Live-request namespace only: this ring is RAM-backed policy with a
        cap of ``RECENT_IDS_LIMIT`` and must never be read as recovery
        progress — a recovery confirmation lives in the tombstone's
        ``recovered`` list (see ``_mark_tombstone_recovered``).
        """
        ids = [str(e.get("id") or "").strip() for e in buffer if e.get("id")]
        if not ids:
            return
        ring = self._bundled()
        ring.extend(ids)
        del ring[:-RECENT_IDS_LIMIT]

    def _mark_tombstone_recovered(self, ids: list) -> None:
        """Persist recovery progress INSIDE the legacy tombstone — the ONLY
        durable confirmation a recovered entry has. The disposition ring is
        bounded (256), of a different namespace (live request ids) and
        re-shuffles on longer recoveries; entries confirmed as re-written must
        stay marked or a 300-entry recovery never finishes. Corrupt tombstones
        stay untouched (they are data, not an empty list).

        Nothing is stamped while the main→tombstone merge is BLOCKED (corrupt
        source, changed absorbed head): a blocked merge is operator repair,
        not a licence to advance progress, so the durable side keeps
        re-offering with its read-time identities instead.
        """
        if not ids or self._bridge_dir is None:
            return
        if self._pending_merge_blocked():
            logger.warning(
                "a2a digest: recovery progress deferred — the legacy "
                "main→tombstone merge is blocked (corrupt source or changed "
                "head); nothing is stamped until the source is repaired")
            return
        _main, tomb = self._pending_paths()
        if not tomb.exists():
            return  # absent or corrupt: nothing durable to advance
        doc = self._read_pending_doc(tomb)
        if doc is None:
            return
        identities = {
            _entry_identity(bundle, TOMB_SCOPE, ordinal)
            for ordinal, bundle in enumerate(doc["bundles"], start=1)
        }
        confirmed = set(doc["recovered"])
        new = [i for i in ids if i and i in identities and i not in confirmed]
        if not new:
            return
        doc["recovered"] = self._migrate_progress(
            doc["recovered"] + new, doc["bundles"])
        try:
            self._write_pending_doc(tomb, doc)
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

    def _recovered_message_id(self, entry_id: str, peer: str, text: str) -> str:
        """The inbox id for a recovered legacy entry (I5: file stem ==
        payload id == dedupe key).

        EXPLICIT UPGRADE MIGRATION: a pre-revision run wrote the identity
        under its LOSSY stem (``syn:1:…`` → ``syn_1_…``). When that file is
        still in the inbox and its payload is this entry, its id is adopted —
        so a progress write that failed before the upgrade re-publishes under
        the SAME id (spec §10 row 8; W-C never gets a second dedupe key).
        Only an identity with no pre-upgrade file gets the new injective
        (and bounded, see :func:`_file_safe`) stem. A new stem whose path is
        already occupied by a DIFFERENT legacy file (the lossy ``a:b`` /
        ``a_b`` overlap) takes the disjoint ``~c`` fallback instead of
        overwriting that other occurrence.
        """
        inbox_dir = (self._bridge_dir or Path()) / "inbox" / self._bridge
        registry = self._load_recovery_ids()
        if registry is None:
            return ""            # registry unreadable: publishing is refused
        allocated = registry.get(entry_id)
        if allocated:
            return allocated     # reserved once — stable forever
        taken = set(registry.values())
        legacy_stem = _legacy_file_safe(entry_id)
        legacy_id = f"{_RECOVERED_PREFIX}{legacy_stem}"
        # Ambiguity screen: another known recovery identity may collapse
        # onto the SAME lossy stem (``a:b`` / ``a_b``). Then neither may
        # claim the legacy file — a payload match cannot tell them apart
        # when their texts are equal — so both take the injective stem.
        known = self._recovery_identities()
        ambiguous = any(
            other != entry_id and _legacy_file_safe(other) == legacy_stem
            for other in known)
        if not ambiguous and legacy_id not in taken \
                and self._legacy_name_fits(legacy_id):
            # Upgrade-stable identity: a pre-revision run wrote every
            # recovery entry under its lossy stem, so the legacy id is the
            # dedupe key that may already sit in the core ledger. Adopting
            # it for the (unambiguous) identity — whether or not the
            # pre-upgrade inbox file still exists — keeps the key stable
            # across the upgrade. The reservation is durable BEFORE the
            # publish, so a later identity on the same lossy stem (even
            # after this file was consumed and the source cleaned up) can
            # never claim it again.
            if not self._reserve_recovery_id(entry_id, legacy_id, registry):
                return ""            # reservation not durable: refuse publish
            return legacy_id
        stem = _file_safe(entry_id)
        msg_id = f"{_RECOVERED_PREFIX}{stem}"
        target = inbox_dir / f"{msg_id}.json"
        if msg_id in taken or (target.exists() and not self._inbox_payload_matches(
                target, msg_id, peer, text)):
            # a reserved or occupied stem belongs to another occurrence:
            # take the hash fallback (disjoint from both the legacy namespace
            # — its mapper rewrites ``~`` — and the percent-escape namespace)
            msg_id = (f"{_RECOVERED_PREFIX}{_HASH_ESCAPE}"
                      + hashlib.sha256(entry_id.encode("utf-8")).hexdigest())
        if not self._reserve_recovery_id(entry_id, msg_id, registry):
            return ""                # reservation not durable: refuse publish
        return msg_id

    def _recovery_ids_path(self) -> Optional[Path]:
        """Durable allocation registry: stable identity -> inbox id (F15)."""
        base = (self._bridge_dir or Path()) / STATE_DIR_NAME
        if self._bridge == "a2a":
            return base / "a2a_digest_recovery_ids.json"
        return base / f"{self._bridge}_a2a_digest_recovery_ids.json"

    def _load_recovery_ids(self) -> Optional[dict]:
        """Read the allocation registry; ``None`` = unreadable/corrupt (W3)."""
        path = self._recovery_ids_path()
        try:
            raw = path.read_text("utf-8")
        except FileNotFoundError:
            return {}
        except (OSError, UnicodeDecodeError) as e:
            logger.warning(
                "a2a digest: recovery id registry unreadable (%s) — "
                "publishing refused", e)
            return None
        try:
            data = json.loads(raw)
        except ValueError as e:
            logger.warning(
                "a2a digest: recovery id registry corrupt (%s) — "
                "publishing refused", e)
            return None
        if not isinstance(data, dict) or any(
                not isinstance(k, str) or not isinstance(v, str)
                for k, v in data.items()):
            logger.warning(
                "a2a digest: recovery id registry schema mismatch — "
                "publishing refused")
            return None
        return data

    def _reserve_recovery_id(self, entry_id: str, msg_id: str,
                             registry: dict) -> bool:
        """Durably reserve one identity -> inbox id BEFORE the publish."""
        updated = dict(registry)
        updated[entry_id] = msg_id
        path = self._recovery_ids_path()
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            write_private(path, json.dumps(
                updated, ensure_ascii=False, sort_keys=True))
        except OSError as e:
            logger.warning(
                "a2a digest: recovery id registry write failed (%s) — the "
                "allocation stays in process memory only", e)
            return False
        return True

    def _recovery_identities(self) -> set:
        """All recovery identities reachable in the pending sources.

        Used by the ambiguity screen of the legacy-stem adoption: two
        identities that share one lossy stem may never collapse onto one
        inbox file (equal texts hide which one a payload match belongs to).
        """
        ids = set()
        if self._bridge_dir is None:
            return ids
        main, tomb = self._pending_paths()
        for path, scope in ((main, MAIN_SCOPE), (tomb, TOMB_SCOPE)):
            if not path.exists():
                continue
            doc = self._read_pending_doc(path, scope)
            if not doc:
                continue
            for ordinal, bundle in enumerate(doc.get("bundles") or [], 1):
                if isinstance(bundle, dict):
                    ident = _entry_identity(bundle, scope, ordinal)
                    if ident:
                        ids.add(ident)
        return ids

    @staticmethod
    def _legacy_name_fits(legacy_id: str) -> bool:
        """True when the legacy id leaves room for the tmp suffix."""
        full = f"{legacy_id}.json." + "0" * 32 + ".tmp"
        return len(full.encode("utf-8")) < 256

    @staticmethod
    def _inbox_payload_matches(path: Path, msg_id: str, peer: str,
                               text: str) -> bool:
        """True when an inbox file IS the bundle for this entry/id (its
        payload sender/text match) — an occupied path for a different
        occurrence is never mistaken for this one."""
        try:
            payload = json.loads(path.read_text("utf-8"))
        except (OSError, ValueError):
            return False
        return (isinstance(payload, dict) and payload.get("id") == msg_id
                and payload.get("sender") == peer
                and payload.get("text") == text)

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
        # a stamped synthetic identity carries colons; the inbox file stem is
        # the payload id, so it has to stay filesystem-safe and stable
        if entry_id:
            msg_id = self._recovered_message_id(entry_id, peer, text)
            if not msg_id:
                logger.warning(
                    "a2a digest: recovery id unavailable for %r — publish "
                    "refused", entry_id)
                return None
        else:
            msg_id = _bundle_id(peer, text)
        chat_type = str(entry.get("chat_type") or "").strip() or "direct"
        lines = max(0, len(text.splitlines()) - 1)  # header line + N entries
        path = self._write_bundle_file(
            peer, text, lines or 1, msg_id=msg_id, chat_type=chat_type,
            extra_meta={"a2a_digest_recovered": True},
        )
        if path is not None:
            # disposition: this entry is confirmed re-written through its
            # DURABLE per-entry progress id. Id-less entries stamp the
            # read-time synthetic identity the take filter computed (which the
            # returned entry carries in ``id``), so they complete recovery
            # too. A failed progress write is NOT a success in RAM: the entry
            # stays unconfirmed and re-offers on the next take (same id, the
            # core ledger collapses the repeat within its horizon).
            identity = _entry_recovery_id(entry)
            if identity:
                self._mark_tombstone_recovered([identity])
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
    def _validate_emission_record(record) -> None:
        """One emissions record, nested-strict (E2/E3): raises ``OSError`` on
        ANY violation so the caller fails closed instead of overwriting a
        ledger whose unresolved records it cannot fully read. A record the
        recovery cannot replay is data loss, not a filterable row."""
        if not isinstance(record, dict):
            raise OSError("emissions record schema mismatch — refuse to overwrite")
        peer = record.get("peer")
        bundle_id = record.get("bundle_id")
        ts = record.get("ts")
        entries = record.get("entries")
        chat_type = record.get("chat_type")
        # peer/bundle_id are the recovery KEY (a record without them can
        # never be matched to a state or re-published under its original
        # id), so both are required non-empty strings.
        if not isinstance(peer, str) or not peer.strip():
            raise OSError("emissions record schema mismatch — refuse to overwrite")
        if not isinstance(bundle_id, str) or not bundle_id.strip():
            raise OSError(
                "emissions record without a usable bundle_id — refuse to overwrite")
        if not _is_number(ts):
            raise OSError("emissions record schema mismatch — refuse to overwrite")
        if not isinstance(entries, list):
            raise OSError("emissions record schema mismatch — refuse to overwrite")
        # absent chat_type reads as direct; a present non-string (an explicit
        # null included) is a schema violation like every consumed field
        if "chat_type" in record and not isinstance(chat_type, str):
            raise OSError("emissions record schema mismatch — refuse to overwrite")
        for entry in entries:
            if not isinstance(entry, dict):
                raise OSError(
                    "emissions entry schema mismatch — refuse to overwrite")
            if (not isinstance(entry.get("text"), str)
                    or not isinstance(entry.get("sender"), str)
                    or not _is_number(entry.get("ts"))):
                raise OSError(
                    "emissions entry schema mismatch — refuse to overwrite")
            if entry.get("id") is not None and not isinstance(entry["id"], str):
                raise OSError(
                    "emissions entry schema mismatch — refuse to overwrite")

    @classmethod
    def _read_emission_records(cls, path: Path) -> list:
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
        if not isinstance(records, list):
            # Valid JSON with a wrong schema (dict "records", null, stray
            # scalar…) is corrupt, not filterable — filtering would silently
            # shrink the ledger and the next append overwrites it.
            raise OSError("emissions ledger schema mismatch — refuse to overwrite")
        for record in records:
            cls._validate_emission_record(record)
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

    def _reconcile_emissions(self) -> tuple:
        """Fold emitted-but-not-yet-accounted bundles back into the state.

        Per record: the bundle is re-written from the ledger entries with
        its deterministic id (at-least-once — a replay of an already
        consumed copy collapses in the core's dedupe ledger), the stale
        buffer prefix is cleared, and the record retires. A record whose
        entries never match the reloaded buffer is obsolete (a later reset
        survived) and retires as well.

        Returns ``(blocked_peers, queued_ids)``: the peers an unretired (or
        unreadable-ledger) record still blocks, and the request ids those
        records will deliver — both feed the caller's suppression decision.
        """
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
        state_missing = (self._state_path is not None
                         and not self._state_path.exists())
        if getattr(self, "_state_unreadable", False) or (
                state_missing and not states):
            # F17: the state file is unreadable OR the ledger holds
            # emissions while the state file is absent altogether — the
            # loaded "empty" state is NOT truth, and an empty buffer would
            # make every record look obsolete and retire the only readable
            # copy of the bundle entries. Keep the ledger byte-identical
            # and block the affected peers until the state is repaired.
            logger.warning(
                "a2a digest: state file unreadable — emission records kept "
                "unchanged, affected peers blocked until repaired")
            blocked = {str(r.get("peer") or "") for r in records
                       if r.get("peer")}
            queued = {str(e.get("id") or "") for r in records
                      for e in (r.get("entries") or [])}
            return blocked, queued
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
        outbox (``a2a_pending_bundles.json``).

        The main file is absorbed into the ``*.recovered`` tombstone and only
        afterwards unlinked; entries are returned with their durable
        per-entry recovery identity (explicit id, or a stamped ``syn:`` id)
        for the wrapper to re-write as bundle inbox files — at-least-once
        with stable ids, so a re-delivery collapses in the core's dedupe.

        Restart-safe at every point: a crash between the tombstone write and
        the unlink converges on the next take (absorbed markers plus a
        validated main head), a crash after the unlink resumes from the
        tombstone, and a CORRUPT source blocks the merge entirely — nothing
        is written, stamped, renamed or unlinked and its bytes stay intact.
        """
        if self._bridge_dir is None:
            return []
        main, tomb = self._pending_paths()
        main_exists, tomb_exists = main.exists(), tomb.exists()
        if not main_exists and not tomb_exists:
            return []
        main_doc = (self._read_pending_doc(main, MAIN_SCOPE)
                    if main_exists else None)
        tomb_doc = self._read_pending_doc(tomb) if tomb_exists else None
        main_corrupt = main_exists and main_doc is None
        tomb_corrupt = tomb_exists and tomb_doc is None
        empty_doc = {"bundles": [], "recovered": [],
                     "absorbed_main": [], "main_head": None}
        main_doc = main_doc if main_doc is not None else dict(empty_doc)
        tomb_doc = tomb_doc if tomb_doc is not None else dict(empty_doc)
        tomb_items = self._pending_items(tomb_doc, TOMB_SCOPE)
        if main_corrupt or tomb_corrupt:
            # W3: never merge/rename/unlink while a corrupt source is in play —
            # the parseable side still re-offers with read-time identities and
            # nothing is stamped durably while the repair is pending.
            logger.warning(
                "a2a digest: pending recovery blocked by a corrupt source "
                "(main %s, tombstone %s) — kept unchanged, never retired",
                "corrupt" if main_corrupt else "ok",
                "corrupt" if tomb_corrupt else "ok")
            offered = self._dedupe_items(
                tomb_items + self._pending_items(main_doc, MAIN_SCOPE))
            return self._unconfirmed(offered, self._confirmed(tomb_doc))
        if main_exists:
            merged_doc, refusal = self._merge_pending_sources(
                main, tomb, main_doc, tomb_doc)
            if refusal is None:
                tomb_doc = merged_doc
            elif refusal == "head":
                # E7/row 11: a changed absorbed head is operator repair, not a
                # merge retry. The absorbed tombstone generation stays the only
                # offerable truth — the changed main generation is NEVER
                # offered beside it (double-offer of one occurrence), and
                # nothing is written, stamped, renamed or unlinked meanwhile.
                logger.warning(
                    "a2a digest: legacy main head no longer matches its "
                    "absorbed digest — offering the durable tombstone "
                    "generation only; operator repair required")
                return self._unconfirmed(
                    self._dedupe_items(tomb_items), self._confirmed(tomb_doc))
            else:
                # a failed merge WRITE keeps both sources unchanged. The
                # computed merged view (never persisted) carries the
                # per-source progress of BOTH documents, so an entry the
                # main file already durably confirmed is not re-offered —
                # only the genuinely open occurrences are returned.
                offered = self._dedupe_items(
                    self._pending_items(merged_doc, TOMB_SCOPE))
                return self._unconfirmed(offered, self._confirmed(merged_doc))
        if not main_exists and tomb_doc["recovered"]:
            # a tombstone the legacy code already merged has no main left, so
            # the progress migration needs its own first write here — otherwise
            # a deprecated hash id would re-deliver its entry forever
            tomb_doc = self._migrate_tombstone_progress(tomb, tomb_doc)
        items = self._dedupe_items(self._pending_items(tomb_doc, TOMB_SCOPE))
        unconfirmed = self._unconfirmed(items, self._confirmed(tomb_doc))
        if unconfirmed:
            logger.info(
                "a2a digest: pending-bundle recovery: %d unconfirmed of %d",
                len(unconfirmed), len(items))
        elif tomb.exists() and not main.exists():
            # every identity confirmed and no main left → retire. A corrupt
            # tombstone never reaches this path (it holds unknown data); a
            # main file still present means the unlink failed and the next
            # take owns the convergence.
            self._retire_tombstone(tomb)
        return unconfirmed

    def _merge_pending_sources(self, main: Path, tomb: Path,
                               main_doc: dict, tomb_doc: dict) -> tuple:
        """Absorb the main outbox into the tombstone, restartable.

        The tombstone is written FIRST — one atomic write carrying the merged
        bundles (each with its per-entry identity stamped into ``id``), the
        migrated progress of BOTH sources, the absorbed-main markers and the
        head record — then main is unlinked. Progress from the main document is
        as durable as tombstone progress (the legacy code confirmed entries in
        whichever file it was writing) and is carried over in the same atomic
        write, so a merged main entry that was already recovered never
        re-delivers. A crash after the write converges on the next take:
        absorbed identities skip, appended main entries join with their own
        stamped ids and continue after the recorded head. A main head that no
        longer matches its recorded digest (reorder, rewrite, shrink, in-place
        edit) REFUSES the merge fail-closed — a changed head could silently
        turn an already-absorbed ordinal into different content.

        Returns ``(doc, refusal)``: ``(doc, None)`` on success (main unlinked
        unless that unlink failed, which the absorbed markers converge),
        ``(None, "head")`` for a refused merge on a changed head (operator
        repair; the caller must not offer the changed main generation), and
        ``(doc, "write")`` when the tombstone write failed — the computed
        merged view (NEVER persisted; both sources stay untouched) still
        carries both sources' progress so the caller offers only the entries
        that remain genuinely unconfirmed.
        """
        main_entries = list(main_doc["bundles"])
        absorbed = list(tomb_doc["absorbed_main"])
        head = tomb_doc["main_head"]
        if head and head["count"]:
            recorded = int(head["count"])
            if (len(main_entries) < recorded
                    or _head_digest(main_entries[:recorded]) != head["digest"]):
                logger.warning(
                    "a2a digest: legacy main head changed (%d entries now, %d "
                    "absorbed, digest mismatch) — merge refused fail-closed, "
                    "sources kept for operator repair",
                    len(main_entries), recorded)
                return None, "head"
        merged = list(tomb_doc["bundles"])
        taken = {_entry_identity(bundle, TOMB_SCOPE, ordinal)
                 for ordinal, bundle in enumerate(merged, start=1)}
        new_absorbed = list(absorbed)
        for ordinal, bundle in enumerate(main_entries, start=1):
            identity = _entry_identity(bundle, MAIN_SCOPE, ordinal)
            if identity and identity not in new_absorbed:
                # the marker records EVERY absorbed main entry, including the
                # copies a partial legacy hand-over already put in the
                # tombstone — "included to date" must stay complete
                new_absorbed.append(identity)
            if identity in absorbed or identity in taken:
                continue
            entry = dict(bundle)
            entry["id"] = identity
            merged.append(entry)
            taken.add(identity)
        doc = {
            "bundles": merged,
            "recovered": self._migrate_progress(
                list(tomb_doc["recovered"]) + list(main_doc["recovered"]),
                merged),
            "absorbed_main": new_absorbed,
            "main_head": {"count": len(main_entries),
                          "digest": _head_digest(main_entries)},
        }
        try:
            self._write_pending_doc(tomb, doc)
        except OSError as e:
            logger.warning(
                "a2a digest: tombstone merge write failed (%s) — sources kept, "
                "the next take retries", e)
            return doc, "write"
        try:
            main.unlink()
        except OSError as e:
            logger.warning(
                "a2a digest: legacy main unlink failed (%s) — both sources kept; "
                "the absorbed markers make the next take converge", e)
        return doc, None

    # ── legacy pending-recovery file schema (both on-disk forms) ──────

    def _pending_paths(self) -> tuple:
        """The main outbox and its hand-over tombstone."""
        main = self._bridge_dir / LEGACY_CORE_PENDING_FILE_NAME  # type: ignore[operator]
        return main, main.with_name(LEGACY_CORE_PENDING_FILE_NAME + ".recovered")

    @staticmethod
    def _read_pending_doc(path: Path, scope: str = TOMB_SCOPE) -> Optional[dict]:
        """Parse one pending-recovery file fail-closed (W3, both legacy forms).

        Returns ``{"bundles", "recovered", "absorbed_main", "main_head"}``, or
        ``None`` when the file is missing, unreadable, corrupt or schema-wrong.
        A CORRUPT source is data: callers keep its bytes untouched and never
        retire it — only an ABSENT file reads as empty.

        A bundle must carry string ``peer``/``text`` fields (an empty value is
        legal but can never match progress) and, when present, a string
        ``id``; the remaining optional fields are passthrough. A stamped
        synthetic id must describe its entry AND its position in ``scope``
        (I3): the hash covers the entry content for its source scope, a
        tomb-scope ordinal equals the entry's frozen position in the
        tombstone, a main-scope ordinal is a unique, increasing main-file
        ordinal bounded by the recorded absorbed ``main_head`` count, and
        two entries may never share one stamp. Any violation (edited in
        place, wrong source scope, collapsed/duplicate ordinal) is corrupt —
        the source blocks recovery until repaired.
        """
        try:
            raw = path.read_text("utf-8")
        except FileNotFoundError:
            return None
        except (OSError, UnicodeDecodeError) as e:
            logger.warning(
                "a2a digest: pending file unreadable (%s) — kept unchanged", e)
            return None
        try:
            parsed = json.loads(raw)
        except (json.JSONDecodeError, ValueError) as e:
            logger.warning(
                "a2a digest: pending bundles unreadable (%s) — kept "
                "unchanged", e)
            return None
        if isinstance(parsed, dict):
            if "bundles" not in parsed:
                logger.warning(
                    "a2a digest: pending file schema mismatch — kept unchanged")
                return None
            bundles = parsed["bundles"]
            # progress and absorbed markers are optional; an explicit null is
            # a wrong type (absent = empty, null = corrupt)
            recovered = parsed["recovered"] if "recovered" in parsed else []
            absorbed = parsed["absorbed_main"] if "absorbed_main" in parsed else []
            head = parsed["main_head"] if "main_head" in parsed else None
            if head is not None and (
                    not isinstance(head, dict)
                    or not isinstance(head.get("count"), int)
                    or isinstance(head.get("count"), bool)
                    or head["count"] < 0
                    or not isinstance(head.get("digest"), str)):
                logger.warning(
                    "a2a digest: pending file head schema mismatch — "
                    "kept unchanged")
                return None
        elif isinstance(parsed, list):
            # bare-list form: a renamed main file IS a possible tombstone, and
            # it carries NO progress — every entry re-derives as unconfirmed
            bundles, recovered, absorbed, head = parsed, [], [], None
        else:
            logger.warning(
                "a2a digest: pending file schema mismatch — kept unchanged")
            return None
        if not isinstance(bundles, list):
            logger.warning(
                "a2a digest: pending file bundles schema mismatch — kept unchanged")
            return None
        if (not isinstance(recovered, list)
                or any(not isinstance(x, str) for x in recovered)
                or not isinstance(absorbed, list)
                or any(not isinstance(x, str) for x in absorbed)):
            logger.warning(
                "a2a digest: pending file progress schema mismatch — kept unchanged")
            return None
        seen_stamps: set = set()
        main_stamp_ordinals: list = []
        for ordinal, bundle in enumerate(bundles, start=1):
            if (not isinstance(bundle, dict)
                    or not isinstance(bundle.get("peer"), str)
                    or not isinstance(bundle.get("text"), str)):
                logger.warning(
                    "a2a digest: pending file bundles schema mismatch — "
                    "kept unchanged")
                return None
            stamp = bundle.get("id")
            if stamp is not None and not isinstance(stamp, str):
                logger.warning(
                    "a2a digest: pending entry id schema mismatch — kept unchanged")
                return None
            if stamp and not _syn_identity_consistent(
                    stamp, bundle, ordinal=ordinal, scope=scope):
                logger.warning(
                    "a2a digest: pending entry %d no longer matches its stamped "
                    "id — kept unchanged", ordinal)
                return None
            parts = _syn_stamp_parts(stamp) if stamp else None
            if parts is not None:
                if stamp in seen_stamps:
                    logger.warning(
                        "a2a digest: pending entry %d duplicates a stamped "
                        "synthetic id — kept unchanged", ordinal)
                    return None
                seen_stamps.add(stamp)
                stored_ordinal, stored_hash = parts
                tomb_hash = _syn_identity(
                    TOMB_SCOPE, 0, bundle).rsplit(":", 1)[1]
                if (scope == TOMB_SCOPE and stored_hash == tomb_hash):
                    pass  # positional check already done above
                else:
                    main_stamp_ordinals.append(stored_ordinal)
            # the OPTIONAL fields are validated deeply as well: a string
            # ``ts`` or a non-string ``sender``/``chat_type`` would otherwise
            # be accepted as data, re-persisted into the tombstone and only
            # fail much later (W3 requires the read itself to fail closed,
            # with the source's bytes preserved)
            if "ts" in bundle and not _is_number(bundle["ts"]):
                logger.warning(
                    "a2a digest: pending entry %d ts schema mismatch — kept "
                    "unchanged", ordinal)
                return None
            for field in ("sender", "chat_type"):
                if field in bundle and not isinstance(bundle[field], str):
                    logger.warning(
                        "a2a digest: pending entry %d %s schema mismatch — "
                        "kept unchanged", ordinal, field)
                    return None
        if main_stamp_ordinals:
            # main-absorbed entries keep their main-file ordinal: they must
            # be unique and increasing in tombstone order and bounded by the
            # recorded absorbed head count (a stamp outside that range can
            # never have come from the frozen main source).
            if (any(b <= a for a, b in zip(main_stamp_ordinals,
                                           main_stamp_ordinals[1:]))
                    or head is None
                    or max(main_stamp_ordinals) > head["count"]):
                logger.warning(
                    "a2a digest: pending entry main ordinals inconsistent "
                    "with the recorded head — kept unchanged")
                return None
        return {
            "bundles": bundles,
            "recovered": list(recovered),
            "absorbed_main": list(absorbed),
            "main_head": head,
        }

    def _write_pending_doc(self, path: Path, doc: dict) -> None:
        """One atomic, schema-checked tombstone write (W1/W3).

        The merged payload is validated against the target schema BEFORE the
        persist: a migration that cannot produce a valid target leaves the
        bytes untouched and aborts.
        """
        payload: dict = {
            "bundles": list(doc["bundles"]),
            "recovered": list(doc["recovered"]),
            "absorbed_main": list(doc["absorbed_main"]),
        }
        head = doc.get("main_head")
        if head is not None:
            payload["main_head"] = {"count": int(head["count"]),
                                    "digest": str(head["digest"])}
        for bundle in payload["bundles"]:
            stamp = bundle.get("id") if isinstance(bundle, dict) else None
            if (not isinstance(bundle, dict)
                    or not isinstance(bundle.get("peer"), str)
                    or not isinstance(bundle.get("text"), str)
                    or (stamp is not None and not isinstance(stamp, str))):
                raise OSError("tombstone payload invalid — refusing to persist")
        path.parent.mkdir(parents=True, exist_ok=True)
        write_private(path, json.dumps(payload, ensure_ascii=False))

    def _migrate_tombstone_progress(self, tomb: Path, doc: dict) -> dict:
        """Migrate legacy progress ids on a tombstone that has no main source.

        The migration normally rides the merge write; a tombstone the legacy
        code already merged has no main left, so the take performs the single
        migrating write itself. Idempotent: once every id is a per-entry
        identity the payload is unchanged and nothing is written.
        """
        migrated = self._migrate_progress(doc["recovered"], doc["bundles"])
        if migrated == doc["recovered"]:
            return doc
        updated = dict(doc)
        updated["recovered"] = migrated
        try:
            self._write_pending_doc(tomb, updated)
        except OSError as e:
            logger.warning(
                "a2a digest: progress migration write failed (%s) — legacy ids "
                "stay on disk, the next take retries", e)
            return doc
        return updated

    def _migrate_progress(self, recovered: list, bundles: list) -> list:
        """Map deprecated single-hash progress ids onto per-entry identities.

        An id that already IS an identity passes through. A deprecated content
        hash matching EXACTLY ONE merged entry converts to that entry's
        identity; one shared by several entries (identical twins) is REFUSED —
        the id is dropped and every twin stays unconfirmed (a re-delivery under
        the horizon, never a guess about which twin was recovered). An
        unmatched id is carried forward verbatim: it may belong to an entry a
        later merge adds. Idempotent and restart-safe (it rides the atomic
        tombstone write).
        """
        identities = {
            _entry_identity(bundle, TOMB_SCOPE, ordinal)
            for ordinal, bundle in enumerate(bundles, start=1)
        }
        legacy: dict = {}
        for ordinal, bundle in enumerate(bundles, start=1):
            legacy_id = _legacy_progress_id(bundle.get("peer"), bundle.get("text"))
            if legacy_id:
                legacy.setdefault(legacy_id, []).append(ordinal)
        out: list = []
        seen: set = set()
        for raw in recovered:
            identity = str(raw)
            if identity in identities:
                candidates = [identity]
            else:
                matches = legacy.get(identity) or []
                if len(matches) == 1:
                    candidates = [_entry_identity(
                        bundles[matches[0] - 1], TOMB_SCOPE, matches[0])]
                    logger.info(
                        "a2a digest: migrated a legacy progress id onto entry %d",
                        matches[0])
                elif matches:
                    logger.warning(
                        "a2a digest: a legacy progress id matches %d entries — "
                        "migration refused, all of them stay unconfirmed",
                        len(matches))
                    candidates = []
                else:
                    # unmatched: carried verbatim, a later merge may add it
                    candidates = [identity]
            for candidate in candidates:
                if candidate in seen:
                    # progress is a SET of identities: a re-merge of the same
                    # unchanged sources (unlink still failing) must not grow
                    # the list with a duplicate of an already-confirmed entry
                    continue
                seen.add(candidate)
                out.append(candidate)
        return out

    @staticmethod
    def _pending_items(doc: Optional[dict], scope: str) -> list:
        """``(identity, entry)`` per bundle of one source, as READ-TIME COPIES.

        Nothing on disk is mutated: an entry without an id carries its derived
        identity only in the returned copy, which is what the wrapper hands
        back. A merge is what stamps ids durably.
        """
        items: list = []
        for ordinal, bundle in enumerate((doc or {}).get("bundles") or [], start=1):
            identity = _entry_identity(bundle, scope, ordinal)
            entry = dict(bundle)
            if identity and not str(entry.get("id") or "").strip():
                entry["id"] = identity
            items.append((identity, entry))
        return items

    def _confirmed(self, doc: Optional[dict]) -> set:
        """Confirmed recovery identities — the DURABLE tombstone progress and
        nothing else.

        The request-id disposition ring is a different namespace (live request
        ids that rode an emitted bundle, capped at 256) and never confirms a
        recovery. Reading it as confirmation made a FAILED progress write look
        like success — the entry was never re-written, yet the take returned
        nothing and retired the tombstone — and let a same-named live request
        id suppress a legacy occurrence that was never recovered.
        """
        return {str(x) for x in ((doc or {}).get("recovered") or [])}

    @staticmethod
    def _unconfirmed(items: list, confirmed: set) -> list:
        """The entries still owed a re-write."""
        return [entry for identity, entry in items
                if not (identity and identity in confirmed)]

    @staticmethod
    def _dedupe_items(items: list) -> list:
        """One offer per identity: a partial hand-over can copy an entry into
        both sources, and that copy is the same occurrence."""
        seen: set = set()
        out: list = []
        for identity, entry in items:
            if identity and identity in seen:
                continue
            if identity:
                seen.add(identity)
            out.append((identity, entry))
        return out

    def _pending_merge_blocked(self) -> bool:
        """True while a main→tombstone merge cannot land (matrix rows 4/5/11).

        A corrupt main or tombstone, or a main whose absorbed head no longer
        matches the recorded digest, blocks the merge fail-closed — and with it
        every durable progress write: while the merge is blocked the durable
        side keeps re-offering with its read-time identities and nothing is
        stamped until an operator repairs the source.
        """
        if self._bridge_dir is None:
            return False
        main, tomb = self._pending_paths()
        if not main.exists():
            return False
        main_doc = self._read_pending_doc(main, MAIN_SCOPE)
        if main_doc is None:
            return True
        if not tomb.exists():
            return False
        tomb_doc = self._read_pending_doc(tomb)
        if tomb_doc is None:
            return True
        head = tomb_doc.get("main_head")
        if head and head.get("count"):
            entries = main_doc["bundles"]
            recorded = int(head["count"])
            if (len(entries) < recorded
                    or _head_digest(entries[:recorded]) != head["digest"]):
                return True
        return False

    def _retire_tombstone(self, tomb: Path) -> None:
        """Every identity confirmed and no main left → retire the tombstone."""
        try:
            tomb.unlink()
            logger.info("a2a digest: pending-bundle recovery retired")
        except OSError as e:
            logger.warning("a2a digest: recovery retire failed: %s", e)
