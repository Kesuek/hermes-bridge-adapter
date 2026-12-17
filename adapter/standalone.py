"""Standalone module — out-of-process entry point for cron/system messages.

Docking point: ``Standalone(...).deliver(chat_id, message, ...)``.

Cron builds an internal ``Envelope(origin="cron", ...)``, runs the shared
command parser, and otherwise resolves the destination through the router:
user -> outbox, unified -> fan-out copies (user copies to the outbox), llm ->
fail-closed because a running adapter (with its durable buffer) is required.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
from pathlib import Path

from .commands import Commands, parse
from .config import _safe_manifest_field
from .contracts import Envelope
from .identity import Identity
from .log import get_logger
from .router import Router
from .state import StateCorrupt, load_unified_state
from .storage import JsonStore, mkdir_private
from .unified import expand_thread

_log = get_logger("standalone")


class _StandaloneContext:
    """Minimal host-shaped state used when no adapter process is running."""

    def __init__(self, bridge_dir: Path, extra: dict | None = None):
        from .registry import scan_registry

        self._bridge_dir = Path(bridge_dir)
        self._extra = dict(extra or {})
        self._store = JsonStore()
        self._manifests = scan_registry(self._bridge_dir / "registry")
        self._bridges = list(self._manifests)
        self._agent_handle = (
            self._extra.get("agent_handle")
            or "hermes"
        )
        self._unified_threads = self._load_unified()
        self._active_threads = self._load_json("active_threads.json", {})
        paused = self._load_json("paused_threads.json", {})
        self._paused_threads = {
            k: set(v) if isinstance(v, list) else set()
            for k, v in paused.items()
        }
        self.identity = Identity(self)
        self.identity._load_identity_map()
        self.identity._load_pending_claims()
        self.identity._load_usernames()
        self.router = Router(self)
        self.commands = Commands(self)

    # ── persistence helpers ───────────────────────────────────────────

    def _load_unified(self):
        p = self._bridge_dir / "unified_threads.json"
        try:
            return load_unified_state(p)
        except StateCorrupt as e:
            _log.warning("unified state unreadable in standalone: %s", e)
            return {}

    def _load_json(self, name: str, default):
        p = self._bridge_dir / name
        if not p.exists():
            return default
        try:
            data = json.loads(p.read_text("utf-8"))
        except (OSError, ValueError):
            return default
        return data if isinstance(data, type(default)) else default

    def _atomic_write_json(self, path: Path, data: dict) -> bool:
        return self._store.write_atomic(path, data)

    def _unified_path(self):
        return self._bridge_dir / "unified_threads.json"

    def _active_threads_path(self):
        return self._bridge_dir / "active_threads.json"

    def _paused_threads_path(self):
        return self._bridge_dir / "paused_threads.json"

    def _identity_map_path(self):
        return self._bridge_dir / "identity_map.json"

    def _pending_claims_path(self):
        return self._bridge_dir / "pending_claims.json"

    def _usernames_path(self):
        return self._bridge_dir / "usernames.json"

    def _save_unified_threads(self) -> bool:
        return self._atomic_write_json(
            self._unified_path(), self._unified_threads)

    def _save_active_threads(self):
        self._atomic_write_json(self._active_threads_path(), self._active_threads)

    def _save_paused_threads(self):
        self._atomic_write_json(
            self._paused_threads_path(),
            {k: sorted(v) for k, v in self._paused_threads.items()},
        )

    def _save_identity_map(self):
        self._atomic_write_json(self._identity_map_path(), self._identity_map)

    def _save_pending_claims(self):
        self._atomic_write_json(self._pending_claims_path(), self._pending_claims)

    def _save_usernames(self):
        self._atomic_write_json(self._usernames_path(), self._usernames)

    # ── membership/identity helpers Commands relies on ────────────────

    def _resolve_identity(self, bridge, user_id=None):
        return self.identity._resolve_identity(bridge, user_id)

    def _resolve_unified_handle(self, bridge, user_id):
        return self.identity._resolve_unified_handle(bridge, user_id)

    @staticmethod
    def _unified_member_key(bridge, data):
        chat_id = (data.get("chat", {}) or {}).get("id", "") or data.get("sender", "")
        return f"{bridge}:{chat_id}"

    def _unified_member_record(self, bridge, data):
        from .config import _now_iso

        chat_id = (data.get("chat", {}) or {}).get("id", "") or data.get("sender", "")
        user_id = data.get("sender", "")
        return {
            "bridge": bridge,
            "chat_id": chat_id,
            "user_id": user_id,
            "user_name": data.get("sender_name") or user_id,
            "person": self._resolve_identity(bridge, user_id),
            "joined_at": _now_iso(),
            "addresses": [{"bridge": bridge, "chat_id": chat_id,
                           "user_id": user_id}],
        }

    def _find_unified_for_member(self, bridge, chat_id):
        key = f"{bridge}:{chat_id}"
        for name, thread in self._unified_threads.items():
            if not isinstance(thread, dict) or thread.get("_llm_direct"):
                continue
            members = thread.get("members", {})
            if key in members:
                return name
            for member in members.values():
                for addr in member.get("addresses", []):
                    if addr.get("bridge") == bridge and addr.get("chat_id") == chat_id:
                        return name
        return None

    # ── outbound helpers ──────────────────────────────────────────────

    async def _write_outbox(self, bridge, chat_id, text="", attachments=None,
                            typing=False, reply_to=None, thread_id=None,
                            metadata=None, idempotency_key=None,
                            staged=False):
        from gateway.platforms.base import SendResult

        outbox_dir = self._bridge_dir / "outbox" / bridge
        mkdir_private(outbox_dir)
        if idempotency_key:
            digest = hashlib.sha256(
                idempotency_key.encode("utf-8")).hexdigest()
            filepath = outbox_dir / f"relay-{digest}.json"
            entry_id = f"out_{digest[:8]}"
            if filepath.exists():
                return SendResult(success=True, message_id=entry_id)
        else:
            msg_id = str(uuid.uuid4())
            entry_id = f"out_{msg_id[:8]}"
            filepath = outbox_dir / f"{msg_id}.json"
        entry = {
            "bridge": bridge,
            "id": entry_id,
            "target": chat_id,
            "text": text,
            "attachments": attachments or [],
            "typing": bool(typing),
            "reply_to": reply_to,
            "thread_id": thread_id,
            "metadata": dict(metadata or {}),
        }
        if not self._atomic_write_json(filepath, entry):
            return SendResult(success=False, message_id="",
                              error=f"bridge standalone send: outbox row not written: {filepath}")
        return SendResult(success=True, message_id=entry["id"])

    async def send(self, chat_id, content, reply_to=None, metadata=None):
        from gateway.platforms.base import SendResult

        if isinstance(content, list):
            text = " ".join(str(c) for c in content if c)
        else:
            text = str(content)
        target = self.router.resolve(chat_id)
        decision = self.router.decide(target)
        if decision.kind == "drop":
            return SendResult(
                success=False, message_id="",
                error=target.detail or target.drop_reason or "invalid target",
                error_kind="routing")
        if decision.kind == "user":
            return await self._write_outbox(target.bridge, target.session,
                                            text=text, reply_to=reply_to)
        if decision.kind == "unified":
            thread = self._unified_threads.get(target.thread)
            if not thread:
                return SendResult(
                    success=False, message_id="",
                    error=f"Unified thread '{target.thread}' not found",
                    error_kind="routing")
            copies = expand_thread(
                self, thread, "llm",
                envelope=Envelope(origin="llm", sender="llm", text=text))
            results = []
            for copy in copies:
                cdec = self.router.decide(copy)
                if cdec.kind == "user":
                    results.append(await self._write_outbox(
                        cdec.bridge, cdec.target, text=copy.envelope.text))
                elif cdec.kind == "llm":
                    return SendResult(
                        success=False, message_id="",
                        error="bridge standalone send: llm target requires a running adapter",
                        error_kind="routing")
            ok = bool(results) and all(r.success for r in results)
            return SendResult(
                success=ok,
                message_id=",".join(r.message_id for r in results if r.message_id),
                error="" if ok else "one or more member sends failed")
        return SendResult(
            success=False, message_id="",
            error="bridge standalone send: llm target requires a running adapter (fail-closed)",
            error_kind="routing")

    def __getattr__(self, name):
        commands = self.__dict__.get("commands")
        if commands is not None and hasattr(commands, name):
            return getattr(commands, name)
        raise AttributeError(name)


class Standalone:
    """Out-of-process cron/system ingress (no adapter process required)."""

    def __init__(self, bridge_dir_or_host, extra: dict | None = None):
        if hasattr(bridge_dir_or_host, "_bridge_dir"):
            self._host = bridge_dir_or_host
        else:
            self._host = _StandaloneContext(Path(bridge_dir_or_host), extra)

    async def deliver(self, chat_id, message, thread_id=None,
                      media_files=None, force_document=False,
                      idempotency_key: str | None = None) -> dict:
        """Deliver one cron/system message through the shared router."""
        text = str(message)
        if not chat_id:
            return {"error": "bridge standalone send: empty chat_id"}

        # Validate a bridge-looking prefix with the manifest-name family
        # before any path is built from it.
        if "~" in chat_id:
            prefix = chat_id.partition("~")[0]
            if prefix not in ("unified", "llm", ""):
                try:
                    _safe_manifest_field(prefix, "name")
                except ValueError as e:
                    return {"error": f"bridge standalone send: invalid bridge name: {e}"}
        elif chat_id not in ("llm",):
            try:
                _safe_manifest_field(chat_id, "name")
            except ValueError as e:
                return {"error": f"bridge standalone send: invalid bridge name: {e}"}

        envelope = Envelope(
            id=str(uuid.uuid4()), origin="cron", chat_id=chat_id,
            sender="cron", sender_name="cron", text=text,
            thread_id=thread_id,
        )

        command = parse(text)
        if command is not None:
            if command.name != "create":
                # Out-of-process (cron/system) may only create a unified
                # thread; every other command touches adapter-owned session
                # state and belongs to the running adapter.
                return {
                    "error": (
                        "bridge standalone send: command "
                        f"'/unified {command.name}' is not supported "
                        "out-of-process (only /unified create and plain "
                        "messages are allowed)"
                    ),
                }
            data = {
                "sender": "cron",
                "sender_name": "cron",
                "chat": {"id": chat_id, "type": "direct"},
                "text": text,
                "_system_origin": True,
            }
            bridge = ""
            handler = getattr(
                self._host.commands, f"_run_{command.name}", None)
            if handler is None:
                result = f"Unknown /unified command '{command.name}'. Try /unified help."
            else:
                result = await handler(bridge, data, list(command.args))
            return {
                "success": True,
                "platform": "bridge-adapter",
                "chat_id": chat_id,
                "command": command.name,
                "result": result,
            }

        target = self._host.router.resolve(chat_id)
        decision = self._host.router.decide(target)
        if decision.kind == "drop":
            return {
                "error": (
                    target.detail or "bridge standalone send: invalid target"
                ),
            }
        if decision.kind == "user":
            result = await self._host._write_outbox(
                target.bridge, target.recipient, text=text,
                thread_id=thread_id,
                **({"idempotency_key": idempotency_key}
                   if idempotency_key else {}),
            )
            if getattr(result, "success", result) is not True:
                return {"error": getattr(result, "error", None)
                        or "bridge standalone send: write failed"}
            return {
                "success": True, "platform": "bridge-adapter",
                "chat_id": chat_id, "message_id": result.message_id,
            }
        if decision.kind == "unified":
            thread_name = target.thread
            thread = self._host._unified_threads.get(thread_name)
            if not thread:
                return {
                    "error": (
                        f"bridge standalone send: Unified thread "
                        f"'{thread_name}' not found"
                    ),
                }
            if not thread.get("members", {}):
                return {
                    "error": (
                        f"bridge standalone send: Unified thread "
                        f"'{thread_name}' has no members"
                    ),
                }
            copies = expand_thread(
                self._host, thread, "cron",
                occurrence_key=idempotency_key or envelope.id,
                text=text, envelope=envelope,
            )
            return await self._deliver_copies(
                copies, chat_id, idempotency_key=idempotency_key)
        return {
            "error": (
                "bridge standalone send: llm target requires a running "
                "adapter (fail-closed)"
            ),
        }

    async def _deliver_copies(self, copies, chat_id,
                              idempotency_key=None) -> dict:
        errors = []
        delivered = 0

        async def _one(copy):
            decision = self._host.router.decide(copy)
            if decision.kind == "user":
                result = await self._host._write_outbox(
                    decision.bridge, decision.target,
                    text=copy.envelope.text,
                    **({"idempotency_key":
                        f"{idempotency_key}:{copy.copy_key}"}
                       if idempotency_key else {}),
                )
                if getattr(result, "success", result) is not True:
                    return False, getattr(result, "error", None) or "write failed"
                return True, None
            if decision.kind == "llm":
                return False, (
                    "bridge standalone send: llm copy requires a running "
                    "adapter (fail-closed)"
                )
            return False, (
                copy.target.detail or "bridge standalone send: copy dropped"
            )

        dropped = 0
        results = await asyncio.gather(
            *(_one(c) for c in copies), return_exceptions=True)
        for result in results:
            if isinstance(result, Exception):
                errors.append(str(result))
            else:
                ok, error = result
                if ok:
                    delivered += 1
                else:
                    errors.append(error)
        if errors and delivered == 0:
            return {
                "error": "; ".join(str(e) for e in errors if e),
                "delivered": delivered,
            }
        out = {
            "success": True, "platform": "bridge-adapter",
            "chat_id": chat_id, "delivered": delivered,
        }
        if errors:
            out["dropped"] = len(errors)
        return out
