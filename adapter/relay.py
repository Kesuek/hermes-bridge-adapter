"""Relay module — member mirror relay, progress/handoff/markers and GC.

Docking point: constructor takes the host collaborator; public methods
are the module API, private names stay for the compatibility facade.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import time
import uuid
from pathlib import Path
from .log import get_logger

_log = get_logger("relay")


class Relay:
    """Relay — see module docstring."""

    RELAY_PROGRESS_FILE = "relay_progress.json"
    RELAY_HANDOFF_DIR = "relay_handoff"
    RELAY_HANDOFF_MAX = 500
    RELAY_ROWLESS_RETENTION = 7 * 24 * 3600
    def __init__(self, host):
        self._host = host

    async def _relay_to_other_members(
        self, unified_name: str, source_bridge: str, sender_name: str, text: str,
        dedupe_key: str = "", progress_key: str = "",
        row_path: str | None = None,
    ) -> bool:
        """Mirror an inbound unified-thread message to the OTHER member bridges.

        Every member bridge except the source gets a copy prefixed with the
        sender name (``[Name] text``), so all participants see the full
        conversation across messenger boundaries. The original message is
        still dispatched to the agent (it stays in context); this relay is
        for the humans.

        Loop-safe: the relay copy goes only to the outbox (the wrapper sends
        it over the platform API); it never re-enters the inbox, so it can't
        be re-dispatched as an inbound message. Targets are deduped by
        ``(bridge, chat_id)`` — the same address is never written twice.

        Each copy carries ``metadata.dedupe_key``: the LOGICAL
        message identity, stable across hops. When the copy loops back into
        an inbox through a wrapper chain, ``_process_incoming`` drops it
        against the persisted ``dk~`` ledger.
        """
        thread = self._host._unified_threads.get(unified_name)
        if not thread:
            return False
        members = thread.get("members", {})
        # Collect the target addresses: every member bridge except the
        # source. Each member contributes its primary (bridge, chat_id) plus
        # any additional addresses it merged in.
        targets: set[tuple[str, str]] = set()
        for m in members.values():
            addrs = [(m.get("bridge"), m.get("chat_id"))]
            for addr in m.get("addresses", []):
                addrs.append((addr.get("bridge"), addr.get("chat_id")))
            for mb, mc in addrs:
                if mb and mc and mb != source_bridge:
                    targets.add((mb, mc))
        if not targets:
            return False
        relay_text = f"[{sender_name}] {text}"
        meta = {"dedupe_key": dedupe_key} if dedupe_key else None
        # F10 fix 3: the outbox key is derived from the stable per-row
        # occurrence identity (progress_key). The hand-off state store is a
        # set of write-once marker files (no shared-map RMW), and the visible
        # outbox entry is only materialized AFTER the durable created marker
        # landed (staged file -> created -> atomic rename). The per-identity
        # asyncio lock serializes overlapping coroutines of this adapter.
        pkey = str(progress_key or dedupe_key)
        identity = pkey or self._host._relay_content_identity(sender_name, text)
        if not pkey:
            pkey = identity
        failed = False
        async with self._host._relay_key_lock(identity):
            for mb, mc in targets:
                if await self._host._relay_one_target(
                        mb, mc, sender_name, text, relay_text, meta,
                        dedupe_key, progress_key, pkey, identity, row_path):
                    failed = True
        return failed

    async def _relay_one_target(
        self, mb: str, mc: str, sender_name: str, text: str,
        relay_text: str, meta: dict | None, dedupe_key: str,
        progress_key: str, pkey: str, identity: str,
        row_path: str | None,
    ) -> bool:
        """Hand off one relay target (F-STAGE protocol). Returns failed."""
        target = f"{mb}~{mc}"
        idempotency_key = json.dumps(
            ["relay", mb, mc, identity],
            ensure_ascii=False, separators=(",", ":"))
        visible = self._host._outbox_idempotency_path(mb, idempotency_key)
        staged = self._host._outbox_staged_path(mb, idempotency_key)
        expected, _ = self._host._build_outbox_entry(
            mb, target, text=relay_text, metadata=meta,
            idempotency_key=idempotency_key)
        # 25e2e7a legacy key format: relay|<target>|<dedupe_key or
        # progress_key or content identity> (adoption only; see design D2).
        legacy_idem = self._host._legacy_relay_key(
            target, dedupe_key, progress_key, sender_name, text)
        legacy_path = self._host._outbox_idempotency_path(mb, legacy_idem)
        legacy_expected, _ = self._host._build_outbox_entry(
            mb, target, text=relay_text, metadata=meta,
            idempotency_key=legacy_idem)
        state = self._host._relay_progress_state(pkey, target)

        # 1. A visible entry already exists: validate / adopt it.
        if visible.exists():
            if not self._host._outbox_entry_matches(visible, expected):
                _log.warning(
                    "relay mirror to %s: existing outbox entry is damaged "
                    "or mismatches — fail closed", target)
                return True
            if legacy_path.exists():
                # both formats present (upgrade reconciliation): keep the
                # new one, drop the verified legacy duplicate so the wrapper
                # cannot send twice
                if not self._host._outbox_entry_matches(legacy_path, legacy_expected):
                    _log.warning(
                        "relay mirror to %s: legacy outbox entry mismatches "
                        "— fail closed", target)
                    return True
                try:
                    legacy_path.unlink()
                    _log.warning(
                        "relay mirror to %s: reconciled duplicate legacy "
                        "outbox entry %s", target, legacy_path.name)
                except OSError as e:
                    _log.warning(
                        "relay mirror to %s: legacy duplicate unlink failed: "
                        "%s", target, e)
                    return True
            if state != "created" and not self._host._relay_progress_set(
                    pkey, target, "created", row=row_path,
                    bridge=mb, chat=mc):
                _log.warning(
                    "relay hand-off state for %s/%s not durable — row "
                    "retry kept", pkey, target)
                return True
            if not self._host._relay_progress_note(pkey, target):
                _log.warning(
                    "relay progress note for %s/%s not durable — "
                    "hand-off state stays authoritative", pkey, target)
                return True
            return False

        # 2. Legacy-format entry without a visible entry: adopt it by moving
        #    it out of the wrapper-visible glob into our staged path.
        if legacy_path.exists():
            if not self._host._outbox_entry_matches(legacy_path, legacy_expected):
                _log.warning(
                    "relay mirror to %s: legacy outbox entry mismatches — "
                    "fail closed", target)
                return True
            if staged.exists():
                if not self._host._outbox_entry_matches(staged, expected):
                    _log.warning(
                        "relay mirror to %s: staged entry mismatches — "
                        "fail closed", target)
                    return True
                try:
                    legacy_path.unlink()
                except OSError as e:
                    _log.warning(
                        "relay mirror to %s: legacy duplicate unlink failed: "
                        "%s", target, e)
                    return True
            else:
                try:
                    os.replace(legacy_path, staged)
                except OSError as e:
                    _log.warning(
                        "relay mirror to %s: legacy entry adoption failed: %s",
                        target, e)
                    return True

        # 2b. A staged entry may still carry the legacy payload (renamed old
        #     entry, or crash between adoption and normalization): normalize
        #     it to the new-format expected payload while it is invisible.
        if staged.exists() and not self._host._outbox_entry_matches(staged, expected):
            if self._host._outbox_entry_matches(staged, legacy_expected):
                if not self._host._atomic_write_json(staged, expected):
                    _log.warning(
                        "relay mirror to %s: staged normalization failed",
                        target)
                    return True
            else:
                _log.warning(
                    "relay mirror to %s: staged entry mismatches — fail closed",
                    target)
                return True

        # 3. Durable created marker with no visible entry: either the wrapper
        #    already drained it (staged absent -> hand-off done, skip) or a
        #    crash hit between created and promote (staged present -> finish).
        if state == "created":
            if staged.exists():
                if not self._host._promote_staged_outbox(
                        mb, target, relay_text, meta, idempotency_key):
                    _log.warning(
                        "relay mirror to %s: staged promote failed after "
                        "created marker — retry kept", target)
                    return True
                if not self._host._relay_progress_note(pkey, target):
                    _log.warning(
                        "relay progress note for %s/%s not durable — "
                        "hand-off state stays authoritative", pkey, target)
                    return True
            return False

        # 4. Fresh/intent delivery: durable intent before any staging exists.
        if state != "intent":
            if not self._host._relay_progress_set(
                    pkey, target, "intent", row=row_path,
                    bridge=mb, chat=mc):
                _log.warning(
                    "relay hand-off intent for %s/%s not durable — "
                    "no outbox entry created", pkey, target)
                return True
        # 5. Ensure the staged (invisible) entry exists.
        if not staged.exists():
            result = await self._host._write_outbox(
                mb, target, text=relay_text, metadata=meta,
                idempotency_key=idempotency_key, staged=True,
            )
            ok = getattr(result, "success", result)
            if ok is not True:
                _log.warning(
                    "relay mirror to %s: staged outbox write failed — target "
                    "stays unserved for the retry", target)
                return True
        # 6. Durable created marker BEFORE the entry becomes visible.
        if not self._host._relay_progress_set(
                pkey, target, "created", row=row_path, bridge=mb, chat=mc):
            _log.warning(
                "relay hand-off state for %s/%s not durable — staged entry "
                "kept invisible for the retry", pkey, target)
            return True
        # 7. Atomic promotion staged -> visible (wrapper-visible *.json).
        if not self._host._promote_staged_outbox(
                mb, target, relay_text, meta, idempotency_key):
            _log.warning(
                "relay mirror to %s: staged promote failed — retry kept",
                target)
            return True
        if not self._host._relay_progress_note(pkey, target):
            # a failed progress note is NOT success: the row retries,
            # but the durable created record (and the visible entry)
            # means the retry will not mirror a second visible copy
            _log.warning(
                "relay progress note for %s/%s not durable — "
                "hand-off state stays authoritative", pkey, target)
            return True
        return False

    def _relay_key_lock(self, identity: str) -> asyncio.Lock:
        """Per-identity lock scoped to the current event loop."""
        loop = asyncio.get_running_loop()
        if getattr(self._host, "_relay_lock_loop", None) is not loop:
            self._host._relay_lock_loop = loop
            self._host._relay_locks = {}
        lock = self._host._relay_locks.get(identity)
        if lock is None:
            lock = self._host._relay_locks[identity] = asyncio.Lock()
        return lock

    @staticmethod
    def _relay_content_identity(sender_name: str, text: str) -> str:
        return "content-" + hashlib.sha256(
            f"{sender_name}|{text}".encode("utf-8")).hexdigest()[:16]

    @staticmethod
    def _legacy_relay_key(target: str, dedupe_key: str, progress_key: str,
                          sender_name: str, text: str) -> str:
        """25e2e7a outbox idempotency key: relay|<target>|<identity>."""
        legacy_identity = (
            dedupe_key or progress_key
            or Relay._relay_content_identity(sender_name, text))
        return f"relay|{target}|{legacy_identity}"

    def _relay_progress_path(self):
        return (self._host._bridge_dir / self._host.RELAY_PROGRESS_FILE
                if self._host._bridge_dir else None)

    def _relay_handoff_dir(self):
        return (self._host._bridge_dir / self._host.RELAY_HANDOFF_DIR
                if self._host._bridge_dir else None)

    @staticmethod
    def _relay_state_digest(key: str, target: str) -> str:
        canon = json.dumps(
            ["relay_state", key, target],
            ensure_ascii=False, separators=(",", ":"))
        return hashlib.sha256(canon.encode("utf-8")).hexdigest()

    def _relay_marker_paths(self, key: str, target: str):
        d = self._host._relay_handoff_dir()
        if not d:
            return None, None
        digest = self._host._relay_state_digest(key, target)
        return (d / f"{digest}.intent.json",
                d / f"{digest}.created.json")

    def _relay_marker_write(self, path: Path, data: dict) -> bool:
        """Create-once marker file (atomic link; existing marker = success)."""
        if path.exists():
            return True
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
        except OSError as e:
            _log.warning("Cannot create relay handoff dir: %s", e)
            return False
        tmp = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
        try:
            tmp.write_text(
                json.dumps(data, ensure_ascii=False, indent=2), "utf-8")
            try:
                os.link(tmp, path)
            except FileExistsError:
                pass
            except OSError as e:
                _log.warning("Cannot write relay marker %s: %s", path, e)
                return False
            return True
        except OSError as e:
            _log.warning("Cannot write relay marker %s: %s", path, e)
            return False
        finally:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass

    def _relay_handoff_records(self) -> dict:
        """Read all v2 marker files -> {digest: record}."""
        d = self._host._relay_handoff_dir()
        if not d or not d.exists():
            return {}
        records = {}
        for path in sorted(d.glob("*.json")):
            name = path.name
            if name.endswith(".created.json"):
                kind = "created"
            elif name.endswith(".intent.json"):
                kind = "intent"
            else:
                continue
            base = name.rsplit(".", 2)[0]
            try:
                data = json.loads(path.read_text("utf-8"))
            except (OSError, ValueError):
                _log.warning("Unreadable relay handoff marker: %s", path)
                continue
            if not isinstance(data, dict):
                continue
            key = data.get("key")
            target = data.get("target")
            if not isinstance(key, str) or not isinstance(target, str):
                continue
            rec = records.setdefault(base, {
                "key": key, "target": target, "state": "",
                "row": None, "bridge": "", "chat": "", "ts": 0.0,
            })
            if data.get("row"):
                rec["row"] = data["row"]
            if data.get("bridge"):
                rec["bridge"] = data["bridge"]
            if data.get("chat"):
                rec["chat"] = data["chat"]
            try:
                rec["ts"] = max(rec["ts"], float(data.get("ts") or 0))
            except (TypeError, ValueError):
                pass
            if kind == "created":
                rec["state"] = "created"
            elif rec["state"] != "created":
                rec["state"] = "intent"
        return records

    def _relay_handoff_gc(self) -> None:
        """Eligibility-gated retention: never evict active evidence."""
        d = self._host._relay_handoff_dir()
        if not d or not d.exists():
            return
        records = self._host._relay_handoff_records()
        count = len(records)
        if count <= self._host.RELAY_HANDOFF_MAX:
            return
        now = time.time()
        for base, rec in sorted(records.items(),
                                key=lambda kv: kv[1].get("ts", 0.0)):
            if count <= self._host.RELAY_HANDOFF_MAX:
                break
            key, target = rec["key"], rec["target"]
            bridge, chat = rec.get("bridge", ""), rec.get("chat", "")
            if not bridge or not chat:
                continue  # cannot verify outbox absence -> keep
            idem = json.dumps(
                ["relay", bridge, chat, key],
                ensure_ascii=False, separators=(",", ":"))
            try:
                if (self._host._outbox_idempotency_path(bridge, idem).exists()
                        or self._host._outbox_staged_path(bridge, idem).exists()):
                    continue
            except OSError:
                continue
            row = rec.get("row")
            if row:
                try:
                    if Path(row).exists():
                        continue
                except OSError:
                    continue
            elif now - rec.get("ts", 0.0) < self._host.RELAY_ROWLESS_RETENTION:
                continue
            for suffix in (".created.json", ".intent.json"):
                try:
                    (d / f"{base}{suffix}").unlink(missing_ok=True)
                except OSError:
                    pass
            count -= 1
        if count > self._host.RELAY_HANDOFF_MAX:
            _log.warning(
                "relay handoff store above cap (%d > %d): active evidence "
                "retained", count, self._host.RELAY_HANDOFF_MAX)

    def _relay_progress_load(self) -> dict:
        """Durable per-(key, target) hand-off state.

        Mapping ``key -> target -> {"state": "intent" | "created", ...}``.
        v2 marker files are merged with the legacy ``relay_progress.json``
        (read-only; list values and dict records read back, ``created`` wins).
        """
        data = {}
        for rec in self._host._relay_handoff_records().values():
            entry = {"state": rec["state"], "ts": rec.get("ts", 0.0)}
            if rec.get("row"):
                entry["row"] = rec["row"]
            data.setdefault(rec["key"], {})[rec["target"]] = entry
        p = self._host._relay_progress_path()
        if not p or not p.exists():
            return data
        try:
            raw = json.loads(p.read_text("utf-8"))
        except (OSError, ValueError):
            return data
        if not isinstance(raw, dict):
            return data
        for key, value in raw.items():
            recs = data.setdefault(key, {})
            if isinstance(value, list):
                for t in value:
                    if isinstance(t, str):
                        recs[str(t)] = {"state": "created"}
            elif isinstance(value, dict):
                for target, rec in value.items():
                    if (isinstance(rec, dict)
                            and rec.get("state") in ("intent", "created")):
                        existing = recs.get(str(target))
                        if not (isinstance(existing, dict)
                                and existing.get("state") == "created"):
                            recs[str(target)] = {"state": rec["state"]}
        return data

    def _relay_progress_state(self, key: str, target: str) -> str:
        """Current durable hand-off state for one (key, target), or ''."""
        rec = self._host._relay_progress_load().get(key, {}).get(target)
        return str(rec.get("state", "")) if isinstance(rec, dict) else ""

    def _relay_progress_set(
        self, key: str, target: str, state: str,
        *, row: str | None = None, bridge: str = "", chat: str = "",
    ) -> bool:
        """Durably record one hand-off state transition (create-once marker).

        Monotone: ``created`` is terminal, ``intent`` never overwrites it.
        No shared-map read-modify-write, so concurrent writers cannot lose
        each other's transitions. Returns False only when the marker could
        not be made durable.
        """
        if state not in ("intent", "created"):
            return False
        intent_path, created_path = self._host._relay_marker_paths(key, target)
        if not intent_path:
            return True
        if created_path.exists():
            return True
        if state == "intent":
            if intent_path.exists():
                return True
            path = intent_path
        else:
            path = created_path
        record = {
            "key": key,
            "target": target,
            "state": state,
            "row": row,
            "bridge": bridge,
            "chat": chat,
            "ts": time.time(),
        }
        if not self._host._relay_marker_write(path, record):
            return False
        if state == "created":
            self._host._relay_handoff_gc()
        return True

    def _relay_progress_reset(self) -> None:
        """Clear all relay hand-off evidence (legacy file + v2 markers)."""
        d = self._host._relay_handoff_dir()
        if d and d.exists():
            for f in d.glob("*.json"):
                try:
                    f.unlink(missing_ok=True)
                except OSError:
                    pass
        p = self._host._relay_progress_path()
        if p:
            try:
                p.unlink(missing_ok=True)
            except OSError:
                pass

    def _relay_progress_note(self, dedupe_key: str, target: str) -> bool:
        """Legacy note hook: the durable created record is the evidence."""
        return self._host._relay_progress_state(dedupe_key, target) == "created"

